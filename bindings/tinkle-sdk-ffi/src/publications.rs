use crate::{
    attachments::{prepared_sources, PreparedVisualMedia},
    FfiError, FfiSendError, TinkleClient,
};
use prost::{
    encoding::{decode_key, decode_varint, skip_field, WireType},
    Message,
};
use std::{
    future::{poll_fn, Future},
    pin::Pin,
    sync::{Arc, Mutex, MutexGuard},
    task::{Poll, Waker},
};
use tinkle_sdk::publications::{Command, DraftChange, Item, Kind};
use tinkle_sdk_schema::{methods::UNARY_REQUEST_LIMIT, proto as p};

#[derive(uniffi::Enum)]
pub enum PublicationKind {
    Daily,
    Post,
}

/// Required on initial submission. Only Selected accepts account IDs.
#[derive(uniffi::Enum)]
pub enum PublicationAudience {
    Contacts,
    Selected { user_ids: Vec<i64> },
    Everyone,
}

impl From<PublicationAudience> for p::SocialAudience {
    fn from(value: PublicationAudience) -> Self {
        use p::SocialAudienceMode as Mode;
        let (mode, user_ids) = match value {
            PublicationAudience::Contacts => (Mode::Contacts, vec![]),
            PublicationAudience::Selected { user_ids } => (Mode::Selected, user_ids),
            PublicationAudience::Everyone => (Mode::Everyone, vec![]),
        };
        Self {
            mode: mode.into(),
            user_ids,
        }
    }
}

/// One viewer's live stop signal. The last reference drops the registration.
#[derive(uniffi::Object)]
pub struct PublicationInvalidationWatch {
    armed: Mutex<Option<Armed>>,
}

struct Armed {
    signal: Pin<Box<dyn Future<Output = ()> + Send>>,
    waiter: Option<Waker>,
}

impl PublicationInvalidationWatch {
    fn new(signal: impl Future<Output = ()> + Send + 'static) -> Self {
        Self {
            armed: Mutex::new(Some(Armed {
                signal: Box::pin(signal),
                waiter: None,
            })),
        }
    }

    fn lock(&self) -> MutexGuard<'_, Option<Armed>> {
        self.armed.lock().unwrap_or_else(|e| e.into_inner())
    }
}

// Cancelling a polled wait must detach even if the host retains the handle.
struct WaitGuard<'a>(&'a PublicationInvalidationWatch);

impl Drop for WaitGuard<'_> {
    fn drop(&mut self) {
        let _armed = self.0.lock().take();
    }
}

#[uniffi::export(async_runtime = "tokio")]
impl PublicationInvalidationWatch {
    /// Wait once. Invalidation or stop completes this and all later waits immediately.
    /// A concurrent second wait fails without disturbing the first.
    pub async fn wait(&self) -> Result<(), FfiError> {
        let mut guard = None;
        poll_fn(|cx| {
            // Keep the signal in the handle between polls so stop can release it
            // without waiting for the foreign executor to poll again.
            let mut slot = self.lock();
            let Some(armed) = slot.as_mut() else {
                return Poll::Ready(Ok(()));
            };
            if guard.is_none() {
                if armed.waiter.is_some() {
                    return Poll::Ready(Err(FfiError::Sync(
                        "publication wait already pending".into(),
                    )));
                }
                guard = Some(WaitGuard(self));
            }
            armed.waiter = Some(cx.waker().clone());
            armed.signal.as_mut().poll(cx).map(Ok)
        })
        .await
    }

    /// Idempotently detach only this viewer and wake its pending wait.
    pub fn stop(&self) {
        let armed = self.lock().take();
        if let Some(Armed { signal, waiter }) = armed {
            drop(signal);
            if let Some(waker) = waiter {
                waker.wake();
            }
        }
    }
}

#[derive(uniffi::Record)]
pub struct PublicationInput {
    pub handle: String,
    pub source: Vec<u8>,
}
#[derive(uniffi::Record)]
pub struct PublicationItem {
    pub handle: String,
    pub video: bool,
}
#[derive(uniffi::Record)]
pub struct PublicationReceipt {
    pub request_id: String,
    pub daily_id: Option<i64>,
    pub post_id: Option<i64>,
}
impl From<tinkle_sdk::publications::Receipt> for PublicationReceipt {
    fn from(r: tinkle_sdk::publications::Receipt) -> Self {
        Self {
            request_id: r.request_id,
            daily_id: r.daily_id,
            post_id: r.post_id,
        }
    }
}
#[derive(uniffi::Record)]
pub struct PublicationDraft {
    pub basis: String,
    pub items: Vec<PublicationItem>,
    pub pending: bool,
    pub receipt: Option<PublishedIds>,
}

#[derive(uniffi::Record)]
pub struct PublishedIds {
    pub daily_id: Option<i64>,
    pub post_id: Option<i64>,
}

impl From<tinkle_sdk::publications::Receipt> for PublishedIds {
    fn from(value: tinkle_sdk::publications::Receipt) -> Self {
        Self {
            daily_id: value.daily_id,
            post_id: value.post_id,
        }
    }
}

#[derive(uniffi::Record)]
pub struct PublicationSubmission {
    pub order: Vec<String>,
    pub caption: Option<String>,
    pub audience: PublicationAudience,
    pub also_post: bool,
}

#[derive(uniffi::Record)]
pub struct PublicationSnapshot {
    pub items: Vec<PublicationItem>,
    pub pending: bool,
    pub receipt: Option<PublicationReceipt>,
}
#[derive(uniffi::Enum)]
pub enum PublicationAction {
    Inspect,
    Stage {
        items: Vec<PublicationInput>,
    },
    Remove {
        handle: String,
    },
    Submit {
        order: Vec<String>,
        caption: Option<String>,
        audience: Vec<u8>,
        also_post: bool,
    },
    Retry,
    ImportLegacy {
        items: Vec<PublicationInput>,
        original: Option<Vec<u8>>,
    },
}
// A prepared MediaSource and a legacy SocialMediaSource use different video tags.
// Check the single selector before prost can merge or replace it.
fn decode_source<T: Message + Default>(bytes: &[u8], video_tag: u32) -> Result<T, FfiSendError> {
    let mut wire = bytes;
    let invalid = |_| FfiSendError::InvalidRequest;
    let (tag, kind) = decode_key(&mut wire).map_err(invalid)?;
    if (tag != 1 && tag != video_tag)
        || kind != WireType::LengthDelimited
        || prost::decode_length_delimiter(&mut wire).map_err(invalid)? != wire.len()
    {
        return Err(FfiSendError::InvalidRequest);
    }
    let source = T::decode(bytes).map_err(invalid)?;
    // Don't stage a normalized replacement for unknown or duplicate nested fields.
    if source.encode_to_vec() != bytes {
        return Err(FfiSendError::InvalidRequest);
    }
    Ok(source)
}

fn decode_audience(bytes: &[u8]) -> Result<p::SocialAudience, FfiSendError> {
    if bytes.len() > UNARY_REQUEST_LIMIT {
        return Err(FfiSendError::InvalidRequest);
    }
    let mut wire = bytes;
    let mut seen_mode = false;
    let invalid = |_| FfiSendError::InvalidRequest;
    while !wire.is_empty() {
        match decode_key(&mut wire).map_err(invalid)? {
            (1, WireType::Varint) if !seen_mode => {
                // Check the full varint before narrowing to the enum's i32.
                if !matches!(decode_varint(&mut wire).map_err(invalid)?, 1..=3) {
                    return Err(FfiSendError::InvalidRequest);
                }
                seen_mode = true;
            }
            (2, kind @ (WireType::Varint | WireType::LengthDelimited)) => {
                skip_field(kind, 2, &mut wire, Default::default()).map_err(invalid)?;
            }
            _ => return Err(FfiSendError::InvalidRequest),
        }
    }
    if !seen_mode {
        return Err(FfiSendError::InvalidRequest);
    }
    p::SocialAudience::decode(bytes).map_err(invalid)
}
#[uniffi::export(async_runtime = "tokio")]
impl TinkleClient {
    /// Arm synchronously before GetDaily/GetPost or file reads. On error or wait
    /// completion discard pending results, media and references. Silence does not
    /// grant access or extend expiry. Call stop on teardown, including during wait.
    pub fn watch_publication_invalidation(
        &self,
        owner: i64,
        kind: PublicationKind,
        id: i64,
    ) -> Result<Arc<PublicationInvalidationWatch>, FfiError> {
        let signal = self
            .core_client()
            .watch_publication_invalidation(owner, kind.into(), id)?;
        Ok(Arc::new(PublicationInvalidationWatch::new(signal)))
    }

    /// Retain the whole selection without sending. One upload for Daily, 1–10 for Post.
    pub async fn stage_prepared_publication(
        &self,
        owner: i64,
        kind: PublicationKind,
        items: Vec<PreparedVisualMedia>,
    ) -> Result<(), FfiSendError> {
        Ok(self
            .core_client()
            .stage_prepared_publication(owner, kind.into(), prepared_sources(items, 1..=10)?)
            .await?)
    }

    /// Submit the staged selection in the supplied order. Daily's optional Post
    /// inherits its audience. Inspect after interruption; retry only the frozen intent.
    pub async fn submit_prepared_publication(
        &self,
        owner: i64,
        kind: PublicationKind,
        items: Vec<PreparedVisualMedia>,
        caption: Option<String>,
        audience: PublicationAudience,
        also_post: bool,
    ) -> Result<PublicationReceipt, FfiSendError> {
        Ok(self
            .core_client()
            .submit_prepared_publication(
                owner,
                kind.into(),
                prepared_sources(items, 1..=10)?,
                caption,
                audience.into(),
                also_post,
            )
            .await?
            .into())
    }

    pub async fn local_publication_draft(
        &self,
        owner: i64,
        kind: PublicationKind,
    ) -> Result<PublicationDraft, FfiSendError> {
        let draft = self
            .core_client()
            .local_publication_draft(owner, kind.into())
            .await?;
        let snapshot = draft.snapshot;
        Ok(PublicationDraft {
            basis: draft.basis,
            items: snapshot
                .items
                .into_iter()
                .map(|item| {
                    Ok(PublicationItem {
                        video: item.video()?,
                        handle: item.handle,
                    })
                })
                .collect::<Result<_, FfiSendError>>()?,
            pending: snapshot.pending,
            receipt: snapshot.receipt.map(Into::into),
        })
    }

    pub async fn stage_publication_selection(
        &self,
        owner: i64,
        kind: PublicationKind,
        basis: String,
        handles: Vec<String>,
        preparations: Vec<String>,
    ) -> Result<(), FfiSendError> {
        self.core_client()
            .change_publication_draft(
                owner,
                kind.into(),
                basis,
                DraftChange::Stage {
                    handles,
                    preparations,
                },
            )
            .await?;
        Ok(())
    }

    pub async fn remove_publication_item(
        &self,
        owner: i64,
        kind: PublicationKind,
        basis: String,
        handle: String,
    ) -> Result<(), FfiSendError> {
        self.core_client()
            .change_publication_draft(owner, kind.into(), basis, DraftChange::Remove { handle })
            .await?;
        Ok(())
    }

    pub async fn submit_publication_draft(
        &self,
        owner: i64,
        kind: PublicationKind,
        basis: String,
        input: PublicationSubmission,
    ) -> Result<PublishedIds, FfiSendError> {
        let change = DraftChange::Submit {
            order: input.order,
            caption: input.caption,
            audience: input.audience.into(),
            also_post: input.also_post,
        };
        Ok(self
            .core_client()
            .change_publication_draft(owner, kind.into(), basis, change)
            .await?
            .receipt
            .ok_or(FfiSendError::InvalidRequest)?
            .into())
    }

    pub async fn retry_publication_draft(
        &self,
        owner: i64,
        kind: PublicationKind,
        basis: String,
    ) -> Result<PublishedIds, FfiSendError> {
        Ok(self
            .core_client()
            .change_publication_draft(owner, kind.into(), basis, DraftChange::Retry)
            .await?
            .receipt
            .ok_or(FfiSendError::InvalidRequest)?
            .into())
    }

    pub async fn publication_command(
        &self,
        owner: i64,
        kind: PublicationKind,
        action: PublicationAction,
    ) -> Result<PublicationSnapshot, FfiSendError> {
        use PublicationAction::{ImportLegacy, Stage};

        let kind = match kind {
            PublicationKind::Daily => Kind::Daily,
            PublicationKind::Post => Kind::Post,
        };
        // Bound the whole descriptor batch before decoding even the first source.
        if let Stage { items } | ImportLegacy { items, .. } = &action {
            let limit = if kind == Kind::Daily { 1 } else { 10 };
            if items.len() > limit
                || items
                    .iter()
                    .try_fold(0usize, |n, item| n.checked_add(item.source.len()))
                    .is_none_or(|n| n > UNARY_REQUEST_LIMIT)
            {
                return Err(FfiSendError::InvalidRequest);
            }
        }
        let command = match action {
            PublicationAction::Inspect => Command::Inspect,
            PublicationAction::Retry => Command::Retry,
            PublicationAction::Remove { handle } => Command::Remove(handle),
            Stage { items } => Command::Stage(
                items
                    .into_iter()
                    .map(|i| {
                        Ok(Item::prepared(
                            i.handle,
                            decode_source::<p::MediaSource>(&i.source, 6)?,
                        )?)
                    })
                    .collect::<Result<_, FfiSendError>>()?,
            ),
            PublicationAction::Submit {
                order,
                caption,
                audience,
                also_post,
            } => Command::Submit {
                order,
                caption,
                audience: decode_audience(&audience)?,
                also_post,
            },
            ImportLegacy { items, original } => Command::Import {
                items: items
                    .into_iter()
                    .map(|i| {
                        Ok(Item {
                            handle: i.handle,
                            source: Some(decode_source(&i.source, 2)?),
                        })
                    })
                    .collect::<Result<_, FfiSendError>>()?,
                original,
            },
        };
        let s = self.core_client().publication(owner, kind, command).await?;
        Ok(PublicationSnapshot {
            items: s
                .items
                .into_iter()
                .map(|item| {
                    Ok(PublicationItem {
                        video: item.video()?,
                        handle: item.handle,
                    })
                })
                .collect::<Result<_, FfiSendError>>()?,
            pending: s.pending,
            receipt: s.receipt.map(Into::into),
        })
    }
}

#[cfg(test)]
mod tests;
