//! Original publications have no server status or cancellation method. Inspection is local;
//! only Submit and explicit Retry may dispatch the exact durable command.
use crate::{sending::Scope, Client, SendError as E};
use prost::Message;
use rand::RngCore;
use std::collections::HashSet;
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
impl Item {
    pub fn prepared(handle: String, source: p::MediaSource) -> Result<Self, E> {
        use p::{media_source::Media as Input, social_media_source::Media as Output};
        let media = match source.media {
            Some(Input::Photo(photo)) => Output::Photo(photo),
            Some(Input::Video(video)) => Output::Video(video),
            _ => return Err(E::InvalidRequest),
        };
        Ok(Self {
            handle,
            source: Some(p::SocialMediaSource { media: Some(media) }),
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
        let (canonical, header, tail) = match kind {
            Kind::Daily => {
                let mut r = p::PublishDailyRequest::decode(bytes).map_err(|_| E::InvalidRequest)?;
                let canonical = r.encode_to_vec();
                let media = r.media.take();
                (
                    canonical,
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
                let canonical = r.encode_to_vec();
                let media = std::mem::take(&mut r.media);
                (
                    canonical,
                    r.encode_to_vec(),
                    p::PublishPostRequest {
                        media,
                        ..Default::default()
                    }
                    .encode_to_vec(),
                )
            }
        };
        if canonical != bytes && bytes.strip_prefix(header.as_slice()) != Some(tail.as_slice()) {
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
            || self.items.len() != media.len()
            || caption.is_some_and(|c| !c.entities.is_empty() || c.text.len() >= 65536)
        {
            return Err(E::InvalidRequest);
        }
        let mut sources = self
            .items
            .iter()
            .map(|i| i.source.as_ref())
            .collect::<Vec<_>>();
        for m in &media {
            let idx = sources
                .iter()
                .position(|s| *s == Some(m))
                .ok_or(E::InvalidRequest)?;
            sources.swap_remove(idx);
        }
        Ok((key, dual))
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

impl Client {
    pub async fn publication(
        &self,
        owner: i64,
        kind: Kind,
        command: Command,
    ) -> Result<Snapshot, E> {
        let client = self.own_dialog_scope(owner).await?;
        let scope = Scope::capture(&client).await?;
        // Capture may have suspended across an account switch. The durable slot must
        // have the same authority as the fenced client that will dispatch the RPC.
        client.transfer_application_fence()?;
        let row = scope
            .store(move |db, p, s| db.publication_slot(p, s, kind as i32))
            .await?;
        let (mut rev, mut slot) = match row {
            Some((v, b)) => (v, Slot::decode(&*b).map_err(|_| E::Storage)?),
            None => (0, Slot::default()),
        };
        let save = |rev, slot: &Slot| {
            let bytes = slot.encode_to_vec();
            scope.store(move |db, p, s| db.write_publication_slot(p, s, kind as i32, rev, &bytes))
        };
        let first = matches!(command, Command::Submit { .. });
        let dispatch = matches!(command, Command::Retry | Command::Submit { .. });
        match command {
            Command::Inspect => (),
            Command::Stage(items) => {
                slot.stage(kind, items)?;
                save(rev, &slot).await?
            }
            Command::Remove(handle) => {
                if slot.original.is_some() {
                    return Err(E::Conflict);
                }
                slot.items.retain(|i| i.handle != handle);
                save(rev, &slot).await?
            }
            Command::Import { items, original } => {
                let mut imported = Slot::default();
                if !items.is_empty() {
                    imported.stage(kind, items)?
                }
                imported.original = original;
                if let Some(bytes) = &imported.original {
                    imported.binding(owner, kind)?;
                    Slot::verify_legacy_wire(kind, bytes)?;
                }
                if rev == 0 {
                    save(rev, &imported).await?;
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
            save(rev, &slot).await?;
            rev += 1;
            let method = match kind {
                Kind::Daily => socialservice::PUBLISH_DAILY,
                Kind::Post => socialservice::PUBLISH_POST,
            };
            let response = client
                .call_raw(method, slot.original.clone().ok_or(E::NotFound)?, 30_000)
                .await;
            match response {
                Ok(bytes) => slot.confirm(kind, id, dual, &bytes)?,
                Err(e) => {
                    if first
                        && matches!(&e, crate::TinkleError::Syntra(rpc) if !rpc.is_unknown_outcome() && matches!(rpc.code(), syntra_core::ErrorCode::InvalidArgument | syntra_core::ErrorCode::PermissionDenied))
                    {
                        slot.original = None;
                        save(rev, &slot).await?;
                    }
                    return Err(e.into());
                }
            }
            save(rev, &slot).await?;
        }
        scope.check()?;
        Ok(Snapshot {
            items: slot.items,
            pending: slot.original.is_some(),
            receipt: slot.receipt,
        })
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
        let mut extra = original;
        extra.extend_from_slice(&[0x38, 1]);
        assert!(Slot::verify_legacy_wire(Kind::Daily, &extra).is_err());
    }
}
