use crate::{FfiError, FfiSendError, TinkleClient};
use prost::Message;
use std::{
    future::{poll_fn, Future},
    pin::Pin,
    sync::{Arc, Mutex, MutexGuard},
    task::{Poll, Waker},
};
use tinkle_sdk::publications::{Command, Item, Kind};
use tinkle_sdk_schema::{methods::UNARY_REQUEST_LIMIT, proto as p};

#[derive(uniffi::Enum)]
pub enum PublicationKind {
    Daily,
    Post,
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
fn decode<T: Message + Default>(bytes: &[u8]) -> Result<T, FfiSendError> {
    if bytes.len() > UNARY_REQUEST_LIMIT {
        return Err(tinkle_sdk::SendError::InvalidRequest.into());
    }
    T::decode(bytes).map_err(|_| tinkle_sdk::SendError::InvalidRequest.into())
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
                            decode::<p::MediaSource>(&i.source)?,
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
                audience: decode(&audience)?,
                also_post,
            },
            ImportLegacy { items, original } => Command::Import {
                items: items
                    .into_iter()
                    .map(|i| {
                        Ok(Item {
                            handle: i.handle,
                            source: Some(decode(&i.source)?),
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
            receipt: s.receipt.map(|r| PublicationReceipt {
                request_id: r.request_id,
                daily_id: r.daily_id,
                post_id: r.post_id,
            }),
        })
    }
}

#[cfg(test)]
mod tests;
