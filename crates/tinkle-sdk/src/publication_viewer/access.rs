//! An explicit download reads the exact publication. Neither stored revision
//! evidence nor a quiet watcher can authorize a new read.
use super::*;
use crate::service_catalog::mutation_response::exact_fields;
use sha2::{Digest, Sha256};
use std::{
    pin::Pin,
    time::{Duration, SystemTime},
};
use tinkle_sdk_storage::updates::publications::FileAccess;

/// Keep this proof with the outstanding download, never in the shared artifact.
pub(crate) struct PublicationFile {
    pub(crate) revision: u64,
    /// Unix seconds. An already archived author read has no active-view expiry.
    pub(crate) expires_at: Option<i64>,
    /// Monotonic upper bound for this grant, even if the wall clock moves back.
    pub(crate) deadline: Option<tokio::time::Instant>,
    /// A video thumbnail is an image, not a playable main.
    pub(crate) video: bool,
    owner: i64,
    caller: Client,
    inbox: Inbox,
    evidence: FileAccess,
    stop: Option<Pin<Box<dyn Future<Output = ()> + Send>>>,
}

impl PublicationFile {
    pub(crate) async fn invalidated(&mut self) {
        if let Some(stop) = self.stop.as_mut() {
            if let Some(deadline) = self.deadline {
                tokio::select! {
                    _ = stop => {},
                    _ = tokio::time::sleep_until(deadline) => {},
                }
            } else {
                stop.await;
            }
        }
        self.stop = None;
    }

    /// Local only. A failed check retires this proof permanently.
    pub(crate) async fn check(&mut self) -> Result<(), TinkleError> {
        self.verify(false).await
    }

    async fn verify(&mut self, exact: bool) -> Result<(), TinkleError> {
        let mut stop = self.stop.take().ok_or_else(unavailable)?;
        let owner = self.owner;
        let caller = self.caller.background_clone();
        let evidence = self.evidence.clone();
        tokio::select! {
            biased;
            _ = &mut stop => return Err(unavailable()),
            result = self.caller.cloud_db(move |db| {
                db.check_publication_file(&evidence, exact, || caller.check_owner_read(Some(owner)).is_ok())
            }) => result?,
        }
        self.caller.check_owner_read(Some(owner))?;
        if self.inbox.fenced(self.evidence.scope)
            || self
                .deadline
                .is_some_and(|t| tokio::time::Instant::now() >= t)
            || self
                .expires_at
                .is_some_and(|deadline| !now().is_ok_and(|t| (t.as_secs() as i64) < deadline))
        {
            return Err(unavailable());
        }
        self.stop = Some(stop);
        Ok(())
    }
}

impl Client {
    /// Explicit protected-download intent. Arm before any await, and keep the
    /// original owner, cache and Returning socket throughout lookup and delivery.
    pub(crate) async fn publication_file(
        &self,
        owner: i64,
        kind: Kind,
        item: i64,
        file_id: i64,
    ) -> Result<PublicationFile, TinkleError> {
        let (caller, inbox, stop) = self.arm_publication(owner, kind, item)?;
        let incarnation = inbox.cache.ok_or_else(unavailable)?;
        if file_id <= 0 || inbox.fenced(scope(kind, item)) {
            return Err(unavailable());
        }
        let mut stop = Box::pin(stop);
        let deployment = caller.recipient_deployment().await?;
        let (method, payload) = match kind {
            Kind::Daily => (
                socialservice::GET_DAILY,
                p::GetDailyRequest { daily_id: item }.encode_to_vec(),
            ),
            Kind::Post => (
                socialservice::GET_POST,
                p::GetPostRequest { post_id: item }.encode_to_vec(),
            ),
        };
        let progress = super::super::CallProgress {
            expected_owner: Some(owner),
            ..Default::default()
        };
        let token = super::super::CancelToken::new();
        let result = tokio::select! {
            biased;
            _ = &mut stop => return Err(unavailable()),
            result = caller.call_initialized_tracked(method, payload, 5000, &token, Some(&progress)) => result,
        };
        caller.check_owner_read(Some(owner))?;
        let body = result.and_then(|wire| disclosure(&wire, owner, kind, item, file_id));
        let Ok(body) = body else {
            // A denial is not a versioned removal, but it ends outstanding uses.
            if let Some(g) = caller.bound_transfer_generation() {
                g.daily_revision
                    .fetch_add(1, std::sync::atomic::Ordering::SeqCst);
            }
            caller.stop_publication_viewer(kind, item).await;
            return Err(unavailable());
        };
        let deadline = match body.expires_at {
            Some(seconds) => {
                let start = tokio::time::Instant::now();
                let remaining = Duration::from_secs(seconds as u64)
                    .checked_sub(now()?)
                    .ok_or_else(unavailable)?;
                Some(start.checked_add(remaining).ok_or_else(unavailable)?)
            }
            None => None,
        };
        let mut file = PublicationFile {
            revision: body.revision,
            expires_at: body.expires_at,
            deadline,
            video: body.video,
            owner,
            caller,
            inbox,
            evidence: FileAccess {
                principal: format!("user:{owner}"),
                deployment,
                incarnation,
                scope: scope(kind, item),
                author: body.author,
                published: body.published,
                revision: body.revision,
                digest: body.digest,
                legacy_seen_digest: body.legacy_seen_digest,
                media: body.media,
                expires_at: body.expires_at,
            },
            stop: Some(stop),
        };
        file.verify(true).await?;
        Ok(file)
    }
}

fn now() -> Result<Duration, TinkleError> {
    SystemTime::now()
        .duration_since(SystemTime::UNIX_EPOCH)
        .map_err(|_| unavailable())
}

struct Disclosure {
    author: i64,
    published: i64,
    revision: u64,
    expires_at: Option<i64>,
    video: bool,
    digest: [u8; 32],
    legacy_seen_digest: Option<[u8; 32]>,
    media: [u8; 32],
}

fn disclosure(
    wire: &[u8],
    owner: i64,
    kind: Kind,
    item: i64,
    file_id: i64,
) -> Result<Disclosure, TinkleError> {
    if wire.len() > 256 * 1024 {
        return Err(unavailable());
    }
    let now = now()?;
    let time = (now.as_secs() as i64, now.subsec_nanos() as i32);
    let (author, policy, published, expires, revision, media, digest, legacy_seen_digest) =
        match kind {
            Kind::Daily => {
                exact_fields(".tinkle.v1.GetDailyResponse", wire)?;
                let mut v = p::GetDailyResponse::decode(wire)
                    .map_err(|_| unavailable())?
                    .daily
                    .filter(|v| v.daily_id == item)
                    .ok_or_else(unavailable)?;
                // Match recipient equality evidence: the independent seen marker is monotone.
                v.seen = true;
                let legacy = Sha256::digest(v.encode_to_vec()).into();
                v.seen = false;
                let digest = Sha256::digest(v.encode_to_vec()).into();
                (
                    v.author_id,
                    v.audience,
                    v.published_at,
                    Some(v.expires_at.ok_or_else(unavailable)?),
                    v.revision,
                    vec![v.media.ok_or_else(unavailable)?],
                    digest,
                    Some(legacy),
                )
            }
            Kind::Post => {
                exact_fields(".tinkle.v1.GetPostResponse", wire)?;
                let v = p::GetPostResponse::decode(wire)
                    .map_err(|_| unavailable())?
                    .post
                    .filter(|v| v.post_id == item && !(v.liked_by_me && v.like_count == 0))
                    .ok_or_else(unavailable)?;
                let digest = Sha256::digest(v.encode_to_vec()).into();
                (
                    v.author_id,
                    v.audience,
                    v.published_at,
                    None,
                    v.revision,
                    v.media,
                    digest,
                    None,
                )
            }
        };
    let published = published
        .filter(|v| {
            v.seconds > 0 && (v.seconds, v.nanos) <= time && (0..1_000_000_000).contains(&v.nanos)
        })
        .ok_or_else(unavailable)?;
    if revision == 0
        || author <= 0
        || !(1..=10).contains(&media.len())
        || match policy {
            Some(a) => {
                author != owner
                    || a.user_ids.len() > 1024
                    || !crate::publications::valid_policy(owner, &a)
            }
            None => author == owner,
        }
    {
        return Err(unavailable());
    }
    let expires_at = match expires {
        None => None,
        Some(t) if t.seconds != published.seconds + 86400 || t.nanos != published.nanos => {
            return Err(unavailable())
        }
        Some(t) if time < (t.seconds, t.nanos) => Some(t.seconds),
        Some(_) if author == owner => None,
        Some(_) => return Err(unavailable()),
    };
    let mut immutable = Sha256::new();
    immutable.update(author.to_be_bytes());
    immutable.update(published.encode_length_delimited_to_vec());
    let mut video = None;
    for entry in media {
        let main_video = validate_media(&entry)?;
        immutable.update(entry.encode_length_delimited_to_vec());
        let candidate = if entry.file_id == file_id {
            main_video
        } else if entry.thumbnail.is_some_and(|v| v.file_id == file_id) {
            false
        } else {
            continue;
        };
        if video
            .replace(candidate)
            .is_some_and(|prior| prior != candidate)
        {
            return Err(unavailable());
        }
    }
    Ok(Disclosure {
        author,
        published: published.seconds,
        revision,
        expires_at,
        video: video.ok_or_else(unavailable)?,
        digest,
        legacy_seen_digest,
        media: immutable.finalize().into(),
    })
}

pub(in crate::client) fn validate_media(entry: &p::SocialMedia) -> Result<bool, TinkleError> {
    use p::social_media::Kind;
    if entry.file_id <= 0 {
        return Err(unavailable());
    }
    tinkle_sdk_schema::representations::validate_thumbnail(entry.file_id, entry.thumbnail.as_ref())
        .map_err(|_| unavailable())?;
    match &entry.kind {
        Some(Kind::Photo(v))
            if (1..=10000).contains(&v.width)
                && (1..=10000).contains(&v.height)
                && (v.format == 2 || v.format == 1 && !v.animated)
                && v.validation
                    .is_some_and(|m| m.profile == 2 && m.version == 1) =>
        {
            Ok(false)
        }
        Some(Kind::Video(v))
            if v.width.max(v.height) <= 1920
                && (1..=1080).contains(&v.width.min(v.height))
                && v.duration_ms > 0
                && v.codec.as_deref() == Some("h264")
                && v.validation
                    .is_some_and(|m| m.profile == 3 && m.version == 1) =>
        {
            Ok(true)
        }
        _ => Err(unavailable()),
    }
}
