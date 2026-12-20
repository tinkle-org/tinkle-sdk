//! Original publications have no server status or cancellation method. Inspection is local;
//! only Submit and explicit Retry may dispatch the exact durable command.
use crate::{sending::Scope, Client, SendError as E, TinkleError};
use prost::Message;
use rand::RngCore;
use std::{collections::HashSet, future::Future};
use tinkle_sdk_schema::{
    methods::{socialservice, UNARY_REQUEST_LIMIT},
    proto as p,
};

#[derive(Clone, Copy, PartialEq, Eq)]
pub enum Kind {
    Daily = 1,
    Post = 2,
}
impl Kind {
    fn limit(self) -> usize {
        if self == Self::Daily {
            1
        } else {
            10
        }
    }
}

#[derive(Clone, PartialEq, Message)]
pub struct Item {
    #[prost(string, tag = "1")]
    pub handle: String,
    #[prost(message, optional, tag = "2")]
    pub source: Option<p::SocialMediaSource>,
}
fn social_source(source: p::MediaSource) -> Result<p::SocialMediaSource, E> {
    use p::{media_source::Media as Input, social_media_source::Media as Output};
    let media = match source.media {
        Some(Input::Photo(photo)) => Output::Photo(photo),
        Some(Input::Video(video)) => Output::Video(video),
        _ => return Err(E::InvalidRequest),
    };
    Ok(p::SocialMediaSource { media: Some(media) })
}
impl Item {
    pub fn prepared(handle: String, source: p::MediaSource) -> Result<Self, E> {
        Ok(Self {
            handle,
            source: Some(social_source(source)?),
        })
    }
    pub fn video(&self) -> Result<bool, E> {
        if self.handle.is_empty() || self.handle.len() > 128 {
            return Err(E::InvalidRequest);
        }
        match self.source.as_ref().and_then(|s| s.media.as_ref()) {
            Some(p::social_media_source::Media::Photo(p)) if p.file_id > 0 => Ok(false),
            Some(p::social_media_source::Media::Video(v)) if v.file_id > 0 => Ok(true),
            _ => Err(E::InvalidRequest),
        }
    }
}
#[derive(Clone, PartialEq, Message)]
pub struct Receipt {
    #[prost(string, tag = "1")]
    pub request_id: String,
    #[prost(int64, optional, tag = "2")]
    pub daily_id: Option<i64>,
    #[prost(int64, optional, tag = "3")]
    pub post_id: Option<i64>,
}
#[derive(Clone, PartialEq, Message)]
struct Slot {
    #[prost(message, repeated, tag = "1")]
    items: Vec<Item>,
    #[prost(bytes = "vec", optional, tag = "2")]
    original: Option<Vec<u8>>,
    #[prost(message, optional, tag = "3")]
    receipt: Option<Receipt>,
}
pub struct Snapshot {
    pub items: Vec<Item>,
    pub pending: bool,
    pub receipt: Option<Receipt>,
}
pub enum Command {
    Inspect,
    Stage(Vec<Item>),
    Remove(String),
    Submit {
        order: Vec<String>,
        caption: Option<String>,
        audience: p::SocialAudience,
        also_post: bool,
    },
    Retry,
    /// Atomic, no-dispatch adoption; repeatable if the host lost its migration acknowledgement.
    Import {
        items: Vec<Item>,
        original: Option<Vec<u8>>,
    },
}
pub(crate) fn valid_policy(owner: i64, a: &p::SocialAudience) -> bool {
    let ids = &a.user_ids;
    match a.mode {
        1 | 3 => ids.is_empty(),
        2 => {
            !ids.is_empty()
                && ids.iter().all(|id| *id > 0 && *id != owner)
                && ids.iter().collect::<HashSet<_>>().len() == ids.len()
        }
        _ => false,
    }
}
pub(crate) fn key() -> Result<String, E> {
    let mut b = [0u8; 16];
    rand::rngs::OsRng
        .try_fill_bytes(&mut b)
        .map_err(|_| E::Random)?;
    b[6] = b[6] & 15 | 64;
    b[8] = b[8] & 63 | 128;
    let hex = format!("{:032x}", u128::from_be_bytes(b));
    Ok(format!(
        "{}-{}-{}-{}-{}",
        &hex[..8],
        &hex[8..12],
        &hex[12..16],
        &hex[16..20],
        &hex[20..]
    ))
}
impl Slot {
    // The old Swift encoder emitted a header followed by media. Permit that exact form
    // and canonical protobuf, not unknown fields or duplicate/ambiguous oneof selectors.
    fn verify_legacy_wire(kind: Kind, bytes: &[u8]) -> Result<(), E> {
        let (header, tail) = match kind {
            Kind::Daily => {
                let mut r = p::PublishDailyRequest::decode(bytes).map_err(|_| E::InvalidRequest)?;
                if r.encode_to_vec() == bytes {
                    return Ok(());
                }
                let media = r.media.take();
                (
                    r.encode_to_vec(),
                    p::PublishDailyRequest {
                        media,
                        ..Default::default()
                    }
                    .encode_to_vec(),
                )
            }
            Kind::Post => {
                let mut r = p::PublishPostRequest::decode(bytes).map_err(|_| E::InvalidRequest)?;
                if r.encode_to_vec() == bytes {
                    return Ok(());
                }
                let media = std::mem::take(&mut r.media);
                (
                    r.encode_to_vec(),
                    p::PublishPostRequest {
                        media,
                        ..Default::default()
                    }
                    .encode_to_vec(),
                )
            }
        };
        if bytes.strip_prefix(header.as_slice()) != Some(tail.as_slice()) {
            return Err(E::InvalidRequest);
        }
        Ok(())
    }
    fn stage(&mut self, kind: Kind, items: Vec<Item>) -> Result<(), E> {
        if items.is_empty() || items.len() > kind.limit() || self.original.is_some() {
            return Err(E::Conflict);
        }
        let mut handles = HashSet::new();
        for item in items {
            item.video()?;
            if !handles.insert(item.handle.clone()) {
                return Err(E::InvalidRequest);
            }
            if let Some(prior) = self.items.iter().find(|i| i.handle == item.handle) {
                if prior != &item {
                    return Err(E::Conflict);
                }
            } else {
                self.items.push(item)
            }
        }
        // Separate Stage calls can accumulate more media than any one input batch.
        if self.items.len() > kind.limit()
            || self
                .items
                .iter()
                .try_fold(0usize, |n, item| {
                    n.checked_add(item.source.as_ref()?.encoded_len())
                })
                .is_none_or(|n| n > UNARY_REQUEST_LIMIT)
        {
            return Err(E::InvalidRequest);
        }
        self.receipt = None;
        Ok(())
    }
    fn freeze(
        &mut self,
        owner: i64,
        kind: Kind,
        order: Vec<String>,
        caption: Option<String>,
        audience: p::SocialAudience,
        also_post: bool,
    ) -> Result<(), E> {
        if self.original.is_some() || self.receipt.is_some() {
            return Err(E::Conflict);
        }
        if !valid_policy(owner, &audience)
            || order.is_empty()
            || order.len() > kind.limit()
            || order.len() != self.items.len()
            || order.iter().collect::<HashSet<_>>().len() != order.len()
            || caption.as_ref().is_some_and(|s| s.len() >= 65536)
        {
            return Err(E::InvalidRequest);
        }
        let mut media = order
            .iter()
            .map(|h| {
                self.items
                    .iter()
                    .find(|i| &i.handle == h)
                    .and_then(|i| i.source.clone())
                    .ok_or(E::InvalidRequest)
            })
            .collect::<Result<Vec<_>, _>>()?;
        let request_id = key()?;
        let audience = Some(audience);
        let caption = caption.map(|text| p::SocialCaption {
            text,
            ..Default::default()
        });
        let bytes = match kind {
            Kind::Daily => p::PublishDailyRequest {
                request_id,
                media: media.pop(),
                audience,
                caption,
                also_publish_post: also_post,
                post_audience: None,
            }
            .encode_to_vec(),
            Kind::Post if !also_post => p::PublishPostRequest {
                request_id,
                media,
                audience,
                caption,
            }
            .encode_to_vec(),
            _ => return Err(E::InvalidRequest),
        };
        if bytes.len() > UNARY_REQUEST_LIMIT {
            return Err(E::InvalidRequest);
        }
        self.original = Some(bytes);
        Ok(())
    }
    // Never re-encode an imported command. Match every original media item (including repeated
    // sources) to the retained material; Post wire order can differ from picker order.
    fn binding(&self, owner: i64, kind: Kind) -> Result<(String, bool), E> {
        let bytes = self.original.as_deref().ok_or(E::NotFound)?;
        if bytes.len() > UNARY_REQUEST_LIMIT {
            return Err(E::InvalidRequest);
        }
        let (key, media, policy, dual, caption) = match kind {
            Kind::Daily => {
                let r = p::PublishDailyRequest::decode(bytes).map_err(|_| E::InvalidRequest)?;
                if r.post_audience.is_some() {
                    return Err(E::InvalidRequest);
                }
                (
                    r.request_id,
                    vec![r.media.ok_or(E::InvalidRequest)?],
                    r.audience,
                    r.also_publish_post,
                    r.caption,
                )
            }
            Kind::Post => {
                let r = p::PublishPostRequest::decode(bytes).map_err(|_| E::InvalidRequest)?;
                (r.request_id, r.media, r.audience, false, r.caption)
            }
        };
        if !crate::enrollment::uuid(&key)
            || key != key.to_ascii_lowercase()
            || !policy.as_ref().is_some_and(|a| valid_policy(owner, a))
            || media.is_empty()
            || media.len() > kind.limit()
            || caption.is_some_and(|c| !c.entities.is_empty() || c.text.len() >= 65536)
        {
            return Err(E::InvalidRequest);
        }
        self.media_order(&media)?;
        Self::verify_legacy_wire(kind, bytes)?;
        Ok((key, dual))
    }

    // Match every occurrence once, including repeated uploads in reordered Posts.
    fn media_order(&self, media: &[p::SocialMediaSource]) -> Result<Vec<String>, E> {
        if media.len() != self.items.len() {
            return Err(E::InvalidRequest);
        }
        let mut remaining: Vec<_> = self.items.iter().collect();
        media
            .iter()
            .map(|source| {
                let pos = remaining
                    .iter()
                    .position(|item| item.source.as_ref() == Some(source))
                    .ok_or(E::InvalidRequest)?;
                Ok(remaining.swap_remove(pos).handle.clone())
            })
            .collect()
    }
    fn confirm(
        &mut self,
        kind: Kind,
        request_id: String,
        dual: bool,
        bytes: &[u8],
    ) -> Result<(), E> {
        let (daily_id, post_id) = match kind {
            Kind::Daily => {
                let r = p::PublishDailyResponse::decode(bytes).map_err(|_| E::InvalidRequest)?;
                if dual != r.post_id.is_some() {
                    return Err(E::InvalidRequest);
                }
                (Some(r.daily_id), r.post_id)
            }
            Kind::Post => (
                None,
                Some(
                    p::PublishPostResponse::decode(bytes)
                        .map_err(|_| E::InvalidRequest)?
                        .post_id,
                ),
            ),
        };
        if daily_id.into_iter().chain(post_id).any(|id| id <= 0) {
            return Err(E::InvalidRequest);
        }
        self.original = None;
        self.items.clear();
        self.receipt = Some(Receipt {
            request_id,
            daily_id,
            post_id,
        });
        Ok(())
    }
}

fn prepared_media(
    kind: Kind,
    sources: Vec<p::MediaSource>,
) -> Result<Vec<p::SocialMediaSource>, E> {
    if !(1..=kind.limit()).contains(&sources.len()) {
        return Err(E::InvalidRequest);
    }
    sources
        .into_iter()
        .map(|source| {
            crate::services::validate_media(Some(&source)).map_err(|_| E::InvalidRequest)?;
            social_source(source)
        })
        .collect()
}

fn publication_active(client: &Client) -> bool {
    client
        .bound_transfer_generation()
        .is_some_and(|g| client.session_state.active_on(g))
        && !client.is_locally_suspended()
        && !client.retirement.has_pending_loss()
}

impl Slot {
    // Resolve both handle-based and prepared selections within one scope and CAS revision.
    async fn publication(
        client: &Client,
        owner: i64,
        kind: Kind,
        require_active: bool,
        resolve: impl FnOnce(&Slot) -> Result<Command, E>,
    ) -> Result<Snapshot, E> {
        let client = client.own_dialog_scope(owner).await?;
        let active = || {
            if require_active && !publication_active(&client) {
                return Err(E::ScopeChanged);
            }
            Ok(())
        };
        active()?;
        let scope = Scope::capture(&client).await?;
        // Capture may have suspended across an account switch. The durable slot must
        // have the same authority as the fenced client that will dispatch the RPC.
        client.transfer_application_fence()?;
        active()?;
        let row = scope
            .store(move |db, p, s| db.publication_slot(p, s, kind as i32))
            .await?;
        active()?;
        let (mut rev, mut slot) = match row {
            Some((v, b)) => (v, Slot::decode(&*b).map_err(|_| E::Storage)?),
            None => (0, Slot::default()),
        };
        let save = |rev, slot: &Slot, admission: bool| {
            let bytes = slot.encode_to_vec();
            let caller = client.background_clone();
            scope.store(move |db, p, s| {
                // A queued write may acquire the store gates after a denial. Settlement
                // of an already dispatched request still belongs to this scoped slot.
                if admission && require_active && !publication_active(&caller) {
                    return Err(tinkle_sdk_storage::StorageError::CacheScopeChanged);
                }
                db.write_publication_slot(p, s, kind as i32, rev, &bytes)
            })
        };
        let command = resolve(&slot)?;
        let first = matches!(command, Command::Submit { .. });
        let dispatch = matches!(command, Command::Retry | Command::Submit { .. });
        match command {
            Command::Inspect => (),
            Command::Stage(items) => {
                slot.stage(kind, items)?;
                save(rev, &slot, true).await?
            }
            Command::Remove(handle) => {
                if slot.original.is_some() {
                    return Err(E::Conflict);
                }
                slot.items.retain(|i| i.handle != handle);
                save(rev, &slot, true).await?
            }
            Command::Import { items, original } => {
                let mut imported = Slot::default();
                if !items.is_empty() {
                    imported.stage(kind, items)?
                }
                imported.original = original;
                if imported.original.is_some() {
                    imported.binding(owner, kind)?;
                }
                if rev == 0 {
                    save(rev, &imported, true).await?;
                    slot = imported
                } else if slot != imported {
                    return Err(E::Conflict);
                }
            }
            Command::Submit {
                order,
                caption,
                audience,
                also_post,
            } => slot.freeze(owner, kind, order, caption, audience, also_post)?,
            Command::Retry => (),
        }
        if dispatch && slot.receipt.is_none() {
            let (id, dual) = slot.binding(owner, kind)?;
            save(rev, &slot, true).await?;
            rev += 1;
            let method = match kind {
                Kind::Daily => socialservice::PUBLISH_DAILY,
                Kind::Post => socialservice::PUBLISH_POST,
            };
            // Guard every poll, including a wake after waiting for InitConnect. A
            // denial produced by this call itself must retain its sanitized code.
            let response = {
                let mut call = std::pin::pin!(client.call_raw(
                    method,
                    slot.original.clone().ok_or(E::NotFound)?,
                    30_000,
                ));
                std::future::poll_fn(|cx| {
                    active()?;
                    call.as_mut().poll(cx).map(Ok::<_, E>)
                })
                .await?
            };
            match response {
                Ok(bytes) => {
                    active()?;
                    slot.confirm(kind, id, dual, &bytes)?;
                }
                Err(mut e) => {
                    if let TinkleError::Syntra(syntra_core::SyntraError::Rpc { message, .. }) =
                        &mut e
                    {
                        *message = "publication request failed".into();
                    }
                    if first
                        && matches!(&e, TinkleError::Syntra(rpc) if !rpc.is_unknown_outcome() && matches!(rpc.code(), syntra_core::ErrorCode::InvalidArgument | syntra_core::ErrorCode::PermissionDenied))
                    {
                        slot.original = None;
                        save(rev, &slot, false).await?;
                    }
                    return Err(e.into());
                }
            }
            save(rev, &slot, false).await?;
        }
        scope.check()?;
        active()?;
        Ok(Snapshot {
            items: slot.items,
            pending: slot.original.is_some(),
            receipt: slot.receipt,
        })
    }
}

impl Client {
    /// Inspect, edit or dispatch the current owner's durable publication slot.
    pub async fn publication(
        &self,
        owner: i64,
        kind: Kind,
        command: Command,
    ) -> Result<Snapshot, E> {
        let dispatch = matches!(command, Command::Submit { .. } | Command::Retry);
        Slot::publication(self, owner, kind, dispatch, |_| Ok(command)).await
    }

    /// Stage one complete native selection locally. Never append to a different draft.
    pub async fn stage_prepared_publication(
        &self,
        owner: i64,
        kind: Kind,
        sources: Vec<p::MediaSource>,
    ) -> Result<(), E> {
        let media = prepared_media(kind, sources)?;
        Slot::publication(self, owner, kind, true, move |slot| {
            if slot.original.is_some() {
                return Err(E::Conflict);
            }
            if !slot.items.is_empty() {
                return if slot
                    .items
                    .iter()
                    .map(|i| i.source.as_ref())
                    .eq(media.iter().map(Some))
                {
                    Ok(Command::Inspect)
                } else {
                    Err(E::Conflict)
                };
            }
            let items = media
                .into_iter()
                .map(|source| {
                    Ok(Item {
                        handle: key()?,
                        source: Some(source),
                    })
                })
                .collect::<Result<_, E>>()?;
            Ok(Command::Stage(items))
        })
        .await?;
        Ok(())
    }

    /// Submit exactly the staged media, in display order. A pending slot requires Retry.
    pub async fn submit_prepared_publication(
        &self,
        owner: i64,
        kind: Kind,
        sources: Vec<p::MediaSource>,
        caption: Option<String>,
        audience: p::SocialAudience,
        also_post: bool,
    ) -> Result<Receipt, E> {
        let media = prepared_media(kind, sources)?;
        if (kind == Kind::Post && also_post)
            || caption.as_ref().is_some_and(|s| s.len() >= 65536)
            || audience.user_ids.len() > UNARY_REQUEST_LIMIT
            || audience.encoded_len() > UNARY_REQUEST_LIMIT
            || !valid_policy(owner, &audience)
        {
            return Err(E::InvalidRequest);
        }
        Slot::publication(self, owner, kind, true, move |slot| {
            Ok(Command::Submit {
                order: slot.media_order(&media).map_err(|_| E::Conflict)?,
                caption,
                audience,
                also_post,
            })
        })
        .await?
        .receipt
        .ok_or(E::InvalidRequest)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn repeated_staging_bounds_the_combined_media_without_double_counting_replays() {
        let item = Item::prepared(
            "a".into(),
            p::MediaSource {
                media: Some(p::media_source::Media::Photo(p::PhotoSource {
                    file_id: 1,
                    inline_preview: Some(p::InlinePreview {
                        jpeg: vec![0; UNARY_REQUEST_LIMIT / 2].into(),
                        ..Default::default()
                    }),
                    ..Default::default()
                })),
            },
        )
        .unwrap();
        let mut slot = Slot::default();
        slot.stage(Kind::Post, vec![item.clone()]).unwrap();
        slot.stage(Kind::Post, vec![item.clone()]).unwrap();
        let other = Item {
            handle: "b".into(),
            ..item
        };
        assert!(matches!(
            slot.stage(Kind::Post, vec![other]),
            Err(E::InvalidRequest)
        ));
    }

    #[test]
    fn publication_validation_never_widens_or_confirms_partial_dual_receipts() {
        for (mode, user_ids) in [
            (0, vec![]),
            (4, vec![]),
            (1, vec![7]),
            (2, vec![]),
            (2, vec![7, 7]),
            (2, vec![-1]),
            (2, vec![42]),
            (3, vec![7]),
        ] {
            assert!(!valid_policy(42, &p::SocialAudience { mode, user_ids }));
        }
        let item = Item::prepared(
            "one".into(),
            p::MediaSource {
                media: Some(p::media_source::Media::Video(p::VideoSource {
                    file_id: 9,
                    ..Default::default()
                })),
            },
        )
        .unwrap();
        let mut slot = Slot::default();
        slot.stage(Kind::Daily, vec![item]).unwrap();
        let a = p::SocialAudience {
            mode: 2,
            user_ids: vec![7],
        };
        assert!(slot
            .freeze(
                42,
                Kind::Daily,
                vec!["missing".into()],
                None,
                a.clone(),
                true
            )
            .is_err());
        slot.freeze(
            42,
            Kind::Daily,
            vec!["one".into()],
            Some(String::new()),
            a,
            true,
        )
        .unwrap();
        let original = slot.original.clone().unwrap();
        let request = p::PublishDailyRequest::decode(original.as_slice()).unwrap();
        assert_eq!(request.caption.unwrap().text, "");
        assert!(
            matches!(request.media.unwrap().media,Some(p::social_media_source::Media::Video(v)) if v.file_id==9)
        );
        let key = request.request_id;
        let partial = p::PublishDailyResponse {
            daily_id: 10,
            ..Default::default()
        }
        .encode_to_vec();
        assert!(slot.confirm(Kind::Daily, key, true, &partial).is_err());
        assert_eq!(slot.original.as_ref(), Some(&original));
        assert!(slot.receipt.is_none());
        for extra in [&[0x38, 1][..], &[0x22, 2, 8, 2], &[0x12, 2, 18, 0]] {
            slot.original = Some([original.as_slice(), extra].concat());
            assert!(matches!(
                slot.binding(42, Kind::Daily),
                Err(E::InvalidRequest)
            ));
        }
    }

    async fn fixture(listener: &tokio::net::TcpListener) -> (Client, tempfile::TempDir) {
        use crate::session_review_tests::support;
        use std::sync::Arc;

        let dir = tempfile::tempdir().unwrap();
        let db = Arc::new(crate::Storage::open(dir.path().join("db").to_str().unwrap()).unwrap());
        let mut enrollment = crate::Enrollment::new([9; 32], [8; 8], 1).unwrap();
        enrollment.active_user_id = Some(42);
        let client = Client::new_sqlite(
            support::config(listener.local_addr().unwrap()),
            crate::TrustSource::Returning {
                trust: support::trust(),
                enrollment,
            },
            db,
        );
        client.set_principal_user_id(42).await;
        (client, dir)
    }

    async fn connected() -> (Client, syntra_net::tcp::HostHandle, tempfile::TempDir) {
        use crate::session_review_tests::accept_returning;
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let (client, dir) = fixture(&listener).await;
        let (connected, host) = tokio::join!(client.connect(), accept_returning(&listener));
        connected.unwrap();
        (client, host, dir)
    }

    fn uploads() -> Vec<p::MediaSource> {
        vec![p::MediaSource {
            media: Some(p::media_source::Media::Photo(p::PhotoSource {
                file_id: 17,
                ..Default::default()
            })),
        }]
    }

    #[tokio::test]
    async fn withdrawal_during_capture_blocks_album_and_publication_before_write() {
        use crate::sending::attachments::{Command as Attachment, Lane};
        let (client, host, _dir) = connected().await;
        let sending = client.sending();
        let target = p::Target {
            kind: Some(p::target::Kind::UserId(7)),
        };
        let gate = client.checkpoint_save.lock().await;
        let mut stage = Box::pin(client.stage_prepared_publication(42, Kind::Daily, uploads()));
        let album = || sending.send_chat_media(42, target, [uploads(), uploads()].concat());
        let mut send = Box::pin(album());
        assert!(futures_util::poll!(&mut stage).is_pending());
        assert!(futures_util::poll!(&mut send).is_pending());
        client
            .session_state
            .denial(client.session_generation().unwrap());
        drop(gate);
        assert!(client.is_connected().await);
        assert!(matches!(stage.await, Err(E::ScopeChanged)));
        assert!(matches!(send.await, Err(E::ScopeChanged)));
        assert!(matches!(album().await, Err(E::ScopeChanged)));
        assert!(sending.jobs().await.unwrap().is_empty());
        assert!(sending
            .chat_attachment(42, target, Lane::Media, Attachment::Inspect)
            .await
            .unwrap()
            .is_none());
        assert!(client
            .publication(42, Kind::Daily, Command::Inspect)
            .await
            .unwrap()
            .items
            .is_empty());
        client.close().await;
        host.close().await;
    }

    #[tokio::test]
    async fn offline_album_cannot_borrow_a_later_socket_or_retry_after_denial() {
        use crate::sending::attachments::{Command as Attachment, Lane};
        use crate::session_review_tests::accept_returning;
        use crate::OutgoingState::ActionPrepared;
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let (client, _dir) = fixture(&listener).await;
        let sending = client.sending();
        let target = p::Target {
            kind: Some(p::target::Kind::UserId(7)),
        };
        // Poll once offline and do not advance the attachment send until Returning is live.
        let mut send =
            Box::pin(sending.send_chat_media(42, target, [uploads(), uploads()].concat()));
        assert!(futures_util::poll!(&mut send).is_pending());
        let (connected, host) = tokio::join!(client.connect(), accept_returning(&listener));
        connected.unwrap();
        assert_eq!(send.await.unwrap(), ActionPrepared);
        client
            .session_state
            .denial(client.session_generation().unwrap());
        let command = |action| sending.chat_attachment(42, target, Lane::Media, action);
        assert!(matches!(
            command(Attachment::Retry).await,
            Err(E::ScopeChanged)
        ));
        assert_eq!(
            command(Attachment::Inspect).await.unwrap(),
            Some(ActionPrepared)
        );
        client.close().await;
        host.close().await;
    }

    #[tokio::test]
    async fn publication_denial_preserves_code_and_fences_an_inflight_post_and_retry() {
        use crate::session_review_tests::support;
        use std::{sync::Arc, time::Duration};
        use syntra_core::{
            proto::{frame, rpc_result::Outcome, Frame, RpcError, RpcResult},
            secure_channel::{self, Mode, Secret32},
        };
        use tokio::{sync::Notify, time::timeout};

        struct Keys;
        impl secure_channel::KeyStore for Keys {
            fn lookup(
                &self,
                _: &secure_channel::Context,
            ) -> Result<Secret32, secure_channel::Error> {
                Ok(Secret32::new([9; 32]))
            }
        }

        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let (client, _dir) = fixture(&listener).await;
        let mut security = support::server_security();
        security.mode = Mode::Returning;
        security.store = Some(Arc::new(Keys));
        let arrived = Arc::new(Notify::new());
        let release = Arc::new(Notify::new());
        let signals = (arrived.clone(), release.clone());
        let code = crate::ErrorCode::PermissionDenied;
        let accept = async move {
            support::accept_with_security(
                listener.accept().await.unwrap().0,
                security,
                move |r, _| {
                    let signals = signals.clone();
                    async move {
                        let outcome = match r.method.as_str() {
                            tinkle_sdk_schema::methods::accountservice::GET_SESSIONS => {
                                Outcome::Payload(vec![])
                            }
                            socialservice::PUBLISH_DAILY => Outcome::Error(RpcError {
                                code: code as i32,
                                message: "private denial".into(),
                            }),
                            socialservice::PUBLISH_POST => {
                                signals.0.notify_one();
                                signals.1.notified().await;
                                Outcome::Payload(
                                    p::PublishPostResponse {
                                        post_id: 7,
                                        ..Default::default()
                                    }
                                    .encode_to_vec(),
                                )
                            }
                            _ => panic!("unexpected RPC"),
                        };
                        Frame {
                            version: 1,
                            request_id: 1,
                            body: Some(frame::Body::Result(RpcResult {
                                outcome: Some(outcome),
                            })),
                        }
                    }
                },
            )
            .await
            .unwrap()
        };
        let (connected, host) = tokio::join!(client.connect(), accept);
        connected.unwrap();
        // The held post must not own InitConnect and block the concurrent denial.
        client.account().get_sessions().await.unwrap();
        for kind in [Kind::Daily, Kind::Post] {
            client
                .stage_prepared_publication(42, kind, uploads())
                .await
                .unwrap();
        }
        let submit = |kind| {
            client.submit_prepared_publication(
                42,
                kind,
                uploads(),
                None,
                p::SocialAudience {
                    mode: 1,
                    user_ids: vec![],
                },
                false,
            )
        };
        let mut post = Box::pin(submit(Kind::Post));
        let wait = Duration::from_secs(5);
        tokio::select! {
            _ = arrived.notified() => (),
            _ = &mut post => panic!("premature completion"),
            _ = tokio::time::sleep(wait) => panic!("no post"),
        }
        let db = client.sqlite_storage().unwrap();
        let read_post = || {
            db.publication_slot(
                "user:42",
                &support::trust().outbox_namespace(),
                Kind::Post as i32,
            )
            .unwrap()
            .unwrap()
        };
        let frozen = read_post();
        let denied = timeout(wait, submit(Kind::Daily))
            .await
            .unwrap()
            .unwrap_err();
        assert!(
            matches!(denied, E::Rpc(TinkleError::Syntra(syntra_core::SyntraError::Rpc {
                code: crate::ErrorCode::PermissionDenied, message, ..
            })) if message == "publication request failed")
        );
        assert!(client.is_connected().await);
        release.notify_one();
        assert!(matches!(
            timeout(wait, post).await,
            Ok(Err(E::ScopeChanged))
        ));
        assert!(matches!(submit(Kind::Daily).await, Err(E::ScopeChanged)));
        assert!(matches!(
            timeout(wait, client.publication(42, Kind::Post, Command::Retry)).await,
            Ok(Err(E::ScopeChanged))
        ));
        assert_eq!(read_post(), frozen);
        for kind in [Kind::Daily, Kind::Post] {
            let slot = client
                .publication(42, kind, Command::Inspect)
                .await
                .unwrap();
            assert_eq!(slot.pending, kind == Kind::Post);
            assert!(slot.receipt.is_none());
        }
        client.close().await;
        host.close().await;
    }

    #[tokio::test]
    async fn prepared_publications_bind_owner_order_and_retry_only_frozen_media() {
        use crate::session_review_tests::support;
        use p::media_source::Media;
        let (client, host, _dir) = connected().await;
        let db = client.sqlite_storage().unwrap();
        let namespace = support::trust().outbox_namespace();
        let photo = p::MediaSource {
            media: Some(Media::Photo(p::PhotoSource {
                file_id: i64::MAX,
                ..Default::default()
            })),
        };
        let video = p::MediaSource {
            media: Some(Media::Video(p::VideoSource {
                file_id: 7,
                thumbnail: Some(p::ThumbnailSource {
                    file_id: 8,
                    width: 320,
                    height: 90,
                }),
                ..Default::default()
            })),
        };
        let policy = p::SocialAudience {
            mode: 2,
            user_ids: vec![i64::MAX, 9],
        };
        let refused = |error| {
            assert!(
                matches!(error, E::Rpc(TinkleError::Syntra(syntra_core::SyntraError::Rpc {
                    code: crate::ErrorCode::Unimplemented, message, ..
                })) if message == "publication request failed")
            );
        };
        for kind in [Kind::Daily, Kind::Post] {
            let mut sources = vec![video.clone()];
            if kind == Kind::Post {
                sources.extend([photo.clone(), photo.clone()]);
            }
            let read = || {
                db.publication_slot("user:42", &namespace, kind as i32)
                    .unwrap()
            };
            let stage = |owner| client.stage_prepared_publication(owner, kind, sources.clone());
            let submit = |owner, items| {
                client.submit_prepared_publication(
                    owner,
                    kind,
                    items,
                    Some(String::new()),
                    policy.clone(),
                    kind == Kind::Daily,
                )
            };
            let mut order = sources.clone();
            order.reverse();
            assert!(matches!(
                stage(43).await,
                Err(E::Rpc(TinkleError::SignedOut))
            ));
            assert!(matches!(submit(42, order.clone()).await, Err(E::Conflict)));
            assert!(read().is_none());
            stage(42).await.unwrap();
            let staged = read();
            stage(42).await.unwrap();
            assert!(matches!(
                submit(43, order.clone()).await,
                Err(E::Rpc(TinkleError::SignedOut))
            ));
            let changed = vec![photo.clone(); order.len()];
            assert!(matches!(submit(42, changed).await, Err(E::Conflict)));
            assert_eq!(read(), staged);

            refused(submit(42, order.clone()).await.unwrap_err());
            let (rev, body) = read().unwrap();
            let slot = Slot::decode(body.as_slice()).unwrap();
            let bytes = slot.original.as_deref().unwrap();
            let (media, audience, caption) = match kind {
                Kind::Daily => {
                    let r = p::PublishDailyRequest::decode(bytes).unwrap();
                    assert!(r.also_publish_post && r.post_audience.is_none());
                    (vec![r.media.unwrap()], r.audience, r.caption)
                }
                Kind::Post => {
                    let r = p::PublishPostRequest::decode(bytes).unwrap();
                    (r.media, r.audience, r.caption)
                }
            };
            let expected = order
                .iter()
                .map(|source| match source.media.clone().unwrap() {
                    Media::Photo(p) => p::social_media_source::Media::Photo(p),
                    Media::Video(v) => p::social_media_source::Media::Video(v),
                    _ => panic!("unexpected media"),
                })
                .map(|media| p::SocialMediaSource { media: Some(media) })
                .collect::<Vec<_>>();
            assert_eq!(media, expected);
            assert_eq!(audience.as_ref(), Some(&policy));
            assert_eq!(caption.unwrap().text, "");
            assert!(matches!(stage(42).await, Err(E::Conflict)));
            assert!(matches!(submit(42, order).await, Err(E::Conflict)));
            let inspect = client
                .publication(42, kind, Command::Inspect)
                .await
                .unwrap();
            assert!(inspect.pending);
            let retry = client.publication(42, kind, Command::Retry).await;
            refused(retry.err().unwrap());
            assert_eq!(read(), Some((rev + 1, body)));
        }
        client.close().await;
        host.close().await;
    }

    #[tokio::test]
    async fn retry_rejects_ambiguous_retained_wire_before_save_and_redacts_rpc_errors() {
        use crate::session_review_tests::support;
        let (client, host, _dir) = connected().await;
        let db = client.sqlite_storage().unwrap();

        let item = |handle: &str, file_id| Item {
            handle: handle.into(),
            source: Some(p::SocialMediaSource::decode(&[10, 2, 8, file_id][..]).unwrap()),
        };
        let mut original = p::PublishPostRequest {
            request_id: key().unwrap(),
            audience: Some(p::SocialAudience {
                mode: 3,
                user_ids: vec![],
            }),
            ..Default::default()
        }
        .encode_to_vec();
        // Swift header first, then two photos in reverse picker order.
        original.extend([18, 4, 10, 2, 8, 2, 18, 4, 10, 2, 8, 1]);
        let mut slot = Slot {
            items: vec![item("a", 1), item("b", 2)],
            original: Some(original),
            receipt: None,
        };
        let clean = slot.encode_to_vec();
        // A second audience merges to the same policy under ordinary prost decoding.
        slot.original.as_mut().unwrap().extend([34, 2, 8, 3]);
        let corrupted = slot.encode_to_vec();
        let namespace = support::trust().outbox_namespace();
        let write = |rev, body: &[u8]| {
            db.write_publication_slot("user:42", &namespace, Kind::Post as i32, rev, body)
                .unwrap()
        };
        let read = || {
            db.publication_slot("user:42", &namespace, Kind::Post as i32)
                .unwrap()
                .unwrap()
        };
        write(0, &corrupted);
        let retry = || client.publication(42, Kind::Post, Command::Retry);
        assert!(matches!(retry().await, Err(E::InvalidRequest)));
        assert!(read() == (1, corrupted));

        // The fixture refuses valid dispatches. Keep the code, not the peer's text.
        write(1, &clean);
        assert!(matches!(retry().await,
            Err(E::Rpc(TinkleError::Syntra(syntra_core::SyntraError::Rpc {
                code: crate::ErrorCode::Unimplemented, message, ..
            }))) if message == "publication request failed"
        ));
        assert!(read() == (3, clean));
        client.close().await;
        host.close().await;
    }
}
