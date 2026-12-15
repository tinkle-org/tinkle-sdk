//! Pull-driven local windows. A slow reader receives one complete replacement, never a delta.
use crate::liveness::LiveGeneration;
use crate::{CancelToken, Client, Storage, TinkleError};
use sha2::{Digest, Sha256};
use std::{
    collections::{HashMap, HashSet},
    sync::Arc,
    time::Duration,
};
use tinkle_sdk_schema::proto as p;
use tinkle_sdk_storage::{views::WindowSpec, DialogRow, OutgoingJobSummary, StorageError};
use tokio::sync::{watch, Mutex, Semaphore};

mod chat;
mod remote;
mod revisions;
mod snapshots;
pub use chat::{Chat, ChatId, MessageThread};
pub use remote::*;
pub use revisions::{ChatRevision, ChatRevisionSubscription};
pub use snapshots::*;

type Peer = (String, i64);
type Stamp = (std::sync::Weak<LiveGeneration>, u64);

/// One unfiltered scan. Only the next token needs to survive in plaintext.
#[derive(Clone, Default)]
pub(crate) struct DialogScan {
    cursor: Option<String>,
    seen: HashSet<[u8; 32]>,
}

impl DialogScan {
    pub(crate) fn request(&self, limit: i32) -> p::GetDialogsRequest {
        p::GetDialogsRequest {
            cursor: self.cursor.clone(),
            limit: Some(limit),
            ..Default::default()
        }
    }

    pub(crate) fn more(&self) -> bool {
        self.cursor.is_some()
    }

    /// Validate before using even a matching row. Missing/empty alone means exhaustion.
    pub(crate) fn advance(&mut self, page: &p::GetDialogsResponse) -> Result<bool, TinkleError> {
        let Some(next) = page.next_cursor.as_ref().filter(|c| !c.is_empty()) else {
            self.cursor = None;
            return Ok(false);
        };
        if !self.seen.insert(Sha256::digest(next).into()) {
            return Err(TinkleError::Codec(
                "invalid dialog continuation; refresh".into(),
            ));
        }
        if self.seen.len() >= 256 {
            return Err(TinkleError::Codec(
                "dialog page budget exhausted; refresh".into(),
            ));
        }
        self.cursor = Some(next.clone());
        Ok(true)
    }
}

#[derive(Clone, Default)]
struct DialogWindow {
    scan: DialogScan,
    targets: HashSet<p::Target>,
}

#[test]
fn dialog_scan_accepts_terminal_page_at_budget_but_not_another_token() {
    let mut scan = DialogScan::default();
    let mut page = p::GetDialogsResponse::default();
    for index in 1..256 {
        page.next_cursor = Some(index.to_string());
        assert!(scan.advance(&page).unwrap());
    }
    page.next_cursor = Some("256".into());
    assert!(matches!(
        scan.clone().advance(&page),
        Err(TinkleError::Codec(_))
    ));
    page.next_cursor = None;
    assert!(!scan.advance(&page).unwrap());
}

#[derive(Default)]
pub(crate) struct DialogDemand {
    state: watch::Sender<(u64, HashSet<Peer>)>,
    heads: Mutex<HashMap<u32, (u64, Page)>>,
}
impl DialogDemand {
    pub(crate) fn hint(&self, removed: &[p::Target]) {
        self.state.send_modify(|(revision, pending)| {
            *revision = revision.wrapping_add(1);
            for t in removed {
                if pending.len() < 256 {
                    if let Some(key) = peer(*t) {
                        pending.insert(key);
                    }
                }
            }
        });
    }
    pub(crate) fn revision(&self) -> u64 {
        self.state.borrow().0
    }
    pub(crate) fn with_revision<T>(
        &self,
        rev: u64,
        f: impl FnOnce() -> Result<T, TinkleError>,
    ) -> Result<T, TinkleError> {
        let guard = self.state.borrow();
        if guard.0 != rev {
            return Err(closed());
        }
        f()
    }
}
pub(crate) fn peer(t: p::Target) -> Option<Peer> {
    match t.kind? {
        p::target::Kind::ChatId(id) if id > 0 => Some(("room".into(), id)),
        p::target::Kind::UserId(id) if id > 0 => Some(("user".into(), id)),
        _ => None,
    }
}

fn matches_stamp(stamp: &Option<Stamp>, g: &Arc<LiveGeneration>) -> bool {
    stamp
        .as_ref()
        .is_some_and(|(w, r)| w.ptr_eq(&Arc::downgrade(g)) && *r == g.dialogs.revision())
}

static WORKERS: Semaphore = Semaphore::const_new(8);
pub(crate) async fn read_db<T: Send + 'static>(
    f: impl FnOnce() -> Result<T, StorageError> + Send + 'static,
) -> Result<T, TinkleError> {
    let permit = WORKERS.acquire().await.map_err(|_| closed())?;
    tokio::task::spawn_blocking(move || {
        let _permit = permit;
        f()
    })
    .await
    .map_err(|_| TinkleError::CursorStore("view worker failed".into()))?
    .map_err(|e| match e {
        StorageError::CacheScopeChanged => closed(),
        _ => TinkleError::CursorStore("view read failed".into()),
    })
}
fn closed() -> TinkleError {
    TinkleError::Sync("view scope changed".into())
}

pub(crate) async fn check_publication(
    db: Arc<Storage>,
    principal: String,
    incarnation: u64,
    revision: Option<i64>,
) -> Result<bool, TinkleError> {
    read_db(move || db.view_still_current(&principal, incarnation, revision)).await
}
pub(crate) fn decode_rows<T: prost::Message + Default>(
    rows: Vec<Vec<u8>>,
) -> Result<Vec<T>, TinkleError> {
    rows.into_iter()
        .map(|p| {
            T::decode(p.as_slice())
                .map_err(|_| TinkleError::Codec("invalid cached projection".into()))
        })
        .collect()
}

/// One replacement from a single durable revision. Body order is oldest first in a conversation.
pub struct Reset {
    pub can_load_older: bool,
    pub revision: i64,
    pub before_id: Option<i64>,
    pub dialogs: Vec<Dialog>,
    pub messages: Vec<Body>,
    pub outbox: Vec<OutgoingJobSummary>,
}

/// Only fields used to render one row. Never retain a dialog draft, chat photo or profile blob.
pub struct Dialog {
    pub title: String,
    pub room_type: i32,
    pub member_count: Option<i32>,
    pub muted: bool,
    pub space_id: i64,
    pub unread_mention_count: Option<i64>,
    pub unread_reaction_count: Option<i64>,
    pub peer_kind: String,
    pub peer_id: i64,
    pub top_message: i64,
    pub unread_count: i32,
    pub read_inbox_max_id: i64,
    pub read_outbox_max_id: i64,
    pub pinned: bool,
    pub read_state_pending: bool,
}
impl Dialog {
    fn project(
        d: DialogRow,
        names: &HashMap<i64, String>,
        rooms: &HashMap<i64, p::Chat>,
    ) -> Result<Self, TinkleError> {
        use prost::Message as _;
        let room = (d.peer_kind != "user")
            .then(|| rooms.get(&d.peer_id))
            .flatten();
        let stored = p::Dialog::decode(d.proto.as_slice())
            .map_err(|_| TinkleError::Codec("invalid cached dialog".into()))?;
        let name = if d.peer_kind == "user" {
            names.get(&d.peer_id)
        } else {
            room.map(|c| &c.title)
        };
        let (title, muted) = dialog_presentation(&stored, d.peer_id, name);
        Ok(Self {
            space_id: stored.space_id,
            unread_mention_count: stored.unread_mention_count,
            unread_reaction_count: stored.unread_reaction_count,
            title,
            muted,
            room_type: room.map_or(0, |c| c.chat_type),
            member_count: room.map(|c| c.participants_count),
            peer_kind: d.peer_kind,
            peer_id: d.peer_id,
            top_message: d.top_message,
            unread_count: d.unread_count,
            read_inbox_max_id: d.read_inbox_max_id,
            read_outbox_max_id: d.read_outbox_max_id,
            pinned: d.pinned,
            read_state_pending: d.read_state_pending,
        })
    }
}

fn dialog_presentation(stored: &p::Dialog, id: i64, name: Option<&String>) -> (String, bool) {
    let muted = stored
        .notification_settings
        .as_ref()
        .is_some_and(|s| s.enabled == Some(false));
    let title = name
        .filter(|s| !s.is_empty())
        .cloned()
        .unwrap_or_else(|| id.to_string());
    (title, muted)
}

fn user_label(user: p::User) -> Option<(i64, String)> {
    let p::user::UserType::Data(d) = user.user_type? else {
        return None;
    };
    let label = d
        .name
        .filter(|n| !n.is_empty())
        .or(d.username)
        .unwrap_or_else(|| d.id.to_string());
    Some((d.id, label))
}

/// Text/caption and attachment identity; rendering does not require decoding a wire response.
pub struct Body {
    pub sender_name: String,
    order_seq: i64,
    pub sticker_emoji: Option<String>,
    pub date_nanos: i32,
    pub target_key: String,
    pub message_id: i64,
    pub from_id: i64,
    pub text: String,
    pub kind: String,
    pub file_id: Option<i64>,
    pub date_seconds: Option<i64>,
    pub body_revision: Option<i64>,
}

/// Classify a cached document for display, not for validation or file access.
fn document_presentation(d: p::Document) -> (ChatMessageKind, Option<i64>, Option<String>) {
    use p::media_attribute::Kind;
    use ChatMessageKind::*;
    let file = Some(d.file_id);
    match d.attributes.as_slice() {
        [] => (Document, file, None),
        [attr] => match &attr.kind {
            Some(Kind::Image(_)) => (Document, file, None),
            Some(Kind::Sticker(s)) => (Sticker, file, Some(s.emoji.clone())),
            Some(Kind::Video(_)) => (Video, file, None),
            Some(Kind::Audio(a)) if a.voice_message => (Voice, file, None),
            Some(Kind::Audio(_)) => (Audio, file, None),
            None => (Unknown, None, None),
        },
        // Don't resolve duplicate or conflicting purposes by attribute order.
        _ => (Unknown, None, None),
    }
}

fn project(target_key: String, m: p::Message) -> ChatMessage {
    use p::media::Media;
    use ChatMessageKind::*;
    let mut text = m.message;
    let (kind, file_id, sticker_emoji) = match (m.media, m.call_summary) {
        (None, None) => (Text, None, None),
        (None, Some(_)) => (Call, None, None),
        (Some(_), Some(_)) => (Unknown, None, None),
        (Some(media), None) => match media.media {
            Some(Media::Photo(v)) => (Photo, Some(v.file_id), None),
            Some(Media::Document(v)) => document_presentation(v),
            Some(Media::Contact(_)) => (Contact, None, None),
            Some(Media::Poll(p)) => {
                text = p.question;
                (Poll, None, None)
            }
            Some(Media::Geo(_)) => (Location, None, None),
            None => (Unknown, None, None),
        },
    };
    ChatMessage {
        album_id: m.album_id,
        edited: m.edit_date.is_some(),
        pinned: m.pinned,
        sender_name: m.from_id.to_string(),
        accept_seq: m.accept_seq.unwrap_or(0),
        target_key,
        message_id: m.message_id,
        from_id: m.from_id,
        text,
        sticker_emoji,
        date_nanos: m.date.map_or(0, |t| t.nanos),
        kind,
        file_id: file_id.filter(|id| *id > 0),
        date_seconds: m.date.map(|t| t.seconds),
        body_revision: m.body_revision,
    }
}

impl Body {
    fn classic(m: ChatMessage) -> Self {
        use ChatMessageKind::*;
        let kind = match m.kind {
            Text => "text",
            Photo => "photo",
            Document => "document",
            Sticker => "sticker",
            Video => "video",
            Audio => "audio",
            Voice => "voice",
            Contact => "contact",
            Poll => "poll",
            Location => "location",
            Call => "call",
            Unknown => "unknown",
        };
        Self {
            sender_name: m.sender_name,
            order_seq: m.accept_seq,
            target_key: m.target_key,
            message_id: m.message_id,
            from_id: m.from_id,
            text: m.text,
            sticker_emoji: m.sticker_emoji,
            date_nanos: m.date_nanos,
            kind: kind.into(),
            file_id: m.file_id,
            date_seconds: m.date_seconds,
            body_revision: m.body_revision,
        }
    }
}

#[derive(Clone, Default)]
struct Page {
    stamp: Option<Stamp>,
    before_seq: Option<i64>,
    visible_limit: Option<u32>,
    generation: u64,
    before: Option<i64>,
    peers: Option<Vec<(String, i64)>>,
    continuation: Option<Arc<DialogWindow>>,
    history_offset: Option<i64>,
    history_anchors: Arc<HashSet<i64>>,
    more: Option<bool>,
}

/// Independent reader with one last-delivered revision and one bounded page anchor.
pub struct AppViewSubscription {
    client: Client,
    db: Arc<Storage>,
    principal: String,
    source: String,
    incarnation: u64,
    spec: WindowSpec,
    anchor: watch::Sender<Page>,
    close: watch::Receiver<()>,
    stop: CancelToken,
    delivered: Mutex<Option<(u64, i64)>>,
    command: Mutex<()>,
}
impl Client {
    /// Open the current account's local dialogs. No network work is started.
    pub async fn open_dialogs_view(
        &self,
        principal: String,
        limit: u32,
    ) -> Result<AppViewSubscription, TinkleError> {
        self.open_view(principal, None, limit).await
    }
    /// Open one canonical conversation; the supplied principal is an assertion, not authority.
    pub async fn open_conversation_view(
        &self,
        principal: String,
        target_key: String,
        limit: u32,
    ) -> Result<AppViewSubscription, TinkleError> {
        snapshots::canonical(&target_key)?;
        self.open_view(principal, Some(target_key), limit).await
    }
    async fn open_view(
        &self,
        principal: String,
        target: Option<String>,
        limit: u32,
    ) -> Result<AppViewSubscription, TinkleError> {
        if !(1..=if target.is_some() { 200 } else { 100 }).contains(&limit) {
            return Err(TinkleError::Codec("view limit out of range".into()));
        }
        let close = self.view_close.subscribe();
        let (epoch, revision) = self.transfer_application_fence()?;
        let _guard = self.checkpoint_save.lock().await;
        if principal == crate::sync::UNKNOWN_PRINCIPAL || self.principal().await != principal {
            return Err(closed());
        }
        let source = self.enrollment_trust().await.outbox_namespace();
        let db = self
            .sqlite_storage()
            .ok_or_else(|| TinkleError::CursorStore("view requires native cache".into()))?;
        let store = db.clone();
        let p = principal.clone();
        let incarnation = read_db(move || store.cache_principal_incarnation(&p)).await?;
        let mut initial = Page::default();
        if target.is_none() {
            initial.stamp = self
                .session_generation()
                .ok()
                .map(|g| (Arc::downgrade(&g), 0));
        }
        let view = AppViewSubscription {
            client: self.for_view_scope(epoch, revision),
            db,
            principal,
            source,
            incarnation,
            spec: WindowSpec {
                before_seq: None,
                target,
                before: None,
                limit,
            },
            anchor: watch::channel(initial).0,
            close,
            stop: CancelToken::new(),
            delivered: Mutex::default(),
            command: Mutex::default(),
        };
        view.check()?;
        Ok(view)
    }
}
impl AppViewSubscription {
    fn check(&self) -> Result<(), TinkleError> {
        if self.stop.is_cancelled()
            || self.close.has_changed().unwrap_or(true)
            || self.client.owner_gone().is_cancelled()
        {
            return Err(closed());
        }
        self.client.transfer_application_fence().map(|_| ())
    }
    async fn read(&self, page: Page, seen: Option<i64>) -> Result<Option<Reset>, TinkleError> {
        self.check()?;
        let db = self.db.clone();
        let p = self.principal.clone();
        let source = self.source.clone();
        let i = self.incarnation;
        let mut spec = self.spec.clone();
        let before = page.before;
        spec.before = before;
        spec.before_seq = page.before_seq;
        spec.limit = page.visible_limit.unwrap_or(spec.limit);
        let result =
            read_db(move || db.view_page(&p, &source, i, &spec, seen, page.peers.as_deref()))
                .await?;
        let result = result
            .map(|w| -> Result<Reset, TinkleError> {
                let mut messages: Vec<Body> = w
                    .bodies
                    .into_iter()
                    .map(|(target, proto)| {
                        use prost::Message as _;
                        let m = p::Message::decode(proto.as_slice())
                            .map_err(|_| TinkleError::Codec("invalid cached message".into()))?;
                        Ok(Body::classic(project(target, m)))
                    })
                    .collect::<Result<_, TinkleError>>()?;
                let names: HashMap<_, _> = decode_rows::<p::User>(w.users)?
                    .into_iter()
                    .filter_map(user_label)
                    .collect();
                let rooms = decode_rows::<p::Chat>(w.chats)?
                    .into_iter()
                    .map(|c| (c.chat_id, c))
                    .collect();
                for m in &mut messages {
                    if let Some(name) = names.get(&m.from_id) {
                        m.sender_name.clone_from(name);
                    }
                }
                Ok(Reset {
                    can_load_older: page
                        .more
                        .unwrap_or(!messages.is_empty() && self.spec.target.is_some()),
                    revision: w.revision,
                    before_id: before,
                    dialogs: w
                        .dialogs
                        .into_iter()
                        .map(|d| Dialog::project(d, &names, &rooms))
                        .collect::<Result<_, _>>()?,
                    messages,
                    outbox: w.outbox,
                })
            })
            .transpose()?;
        // A wipe on a different connection can finish while the first snapshot is being lowered.
        if let Some(reset) = &result {
            if !check_publication(
                self.db.clone(),
                self.principal.clone(),
                i,
                Some(reset.revision),
            )
            .await?
            {
                return Ok(None);
            }
        }
        self.check()?;
        Ok(result)
    }
    /// Consume a complete replacement. Cancelling a pending next does not consume its revision.
    pub async fn next(&self) -> Result<Option<Reset>, TinkleError> {
        let mut close = self.close.clone();
        let gone = self.client.owner_gone();
        tokio::select! {biased; _=self.stop.cancelled()=>Ok(None),_=gone.cancelled()=>Ok(None),_=close.changed()=>Ok(None),res=self.next_inner()=>res}
    }
    async fn next_inner(&self) -> Result<Option<Reset>, TinkleError> {
        let mut last = self.delivered.lock().await;
        let mut wake = self.db.view_wakes();
        let mut anchor = self.anchor.subscribe();
        loop {
            wake.borrow_and_update();
            let page = anchor.borrow_and_update().clone();
            // Committed mode owns recovery even while this pull is cancelled or detached.
            let live = if self.client.committed_sync_enabled() {
                None
            } else {
                self.dialog_generation().await
            };
            let mut demand = live.as_ref().map(|g| g.dialogs.state.subscribe());
            if let Some(g) = &live {
                if !matches_stamp(&page.stamp, g) {
                    // Serialize with explicit pagination; coalesce identical windows across readers.
                    if let Err(e) = self.update_head(g).await {
                        self.check()?;
                        if let Err(TinkleError::Sync(_)) = check_publication(
                            self.db.clone(),
                            self.principal.clone(),
                            self.incarnation,
                            None,
                        )
                        .await
                        {
                            self.stop();
                            return Ok(None);
                        }
                        if !matches!(e, TinkleError::Sync(_))
                            && e.recovery_decision() != crate::RecoveryDecision::Retry
                        {
                            return Err(e);
                        }
                        tokio::time::sleep(Duration::from_millis(250)).await;
                    }
                    continue;
                }
            }
            let stamp = page.stamp.clone();
            let generation = page.generation;
            let seen = last.filter(|(g, _)| *g == generation).map(|(_, r)| r);
            match self.read(page, seen).await {
                Err(TinkleError::Sync(_) | TinkleError::SignedOut) => {
                    self.stop();
                    return Ok(None);
                }
                Err(e) => return Err(e),
                Ok(Some(reset)) => {
                    if anchor.has_changed().unwrap_or(true)
                        || live.as_ref().is_some_and(|g| {
                            !matches_stamp(&stamp, g) || !self.client.session_state.active_on(g)
                        })
                    {
                        continue;
                    }
                    *last = Some((generation, reset.revision));
                    return Ok(Some(reset));
                }
                Ok(None) => {}
            }
            // Same-handle hints are retained from before the read. Other handles/processes
            // need no shared registry: probe the durable revision while a reader is waiting.
            tokio::select! {_=async {match demand.as_mut(){Some(d)=>{let _=d.changed().await;},None=>std::future::pending().await}}=>{},_=wake.changed()=>{},_=anchor.changed()=>{},_=tokio::time::sleep(Duration::from_millis(250))=>{}}
        }
    }
    /// Return to the newest window, following empty dialog pages to the first visible row.
    pub async fn refresh(&self) -> Result<(), TinkleError> {
        self.run_command(false).await
    }
    /// Replace, rather than append to, the bounded conversation window. Prefer cached history.
    pub async fn load_older(&self) -> Result<(), TinkleError> {
        self.run_command(true).await
    }
    async fn run_command(&self, older: bool) -> Result<(), TinkleError> {
        let mut close = self.close.clone();
        let gone = self.client.owner_gone();
        tokio::select! {biased;_=self.stop.cancelled()=>Err(closed()),_=close.changed()=>Err(closed()),_=gone.cancelled()=>Err(closed()),r=self.page(older)=>r}
    }
    async fn page(&self, older: bool) -> Result<(), TinkleError> {
        let _command = self
            .command
            .try_lock()
            .map_err(|_| TinkleError::Sync("view command in progress".into()))?;
        self.check()?;
        let current = self.anchor.borrow().clone();
        if older && current.more == Some(false) {
            return Ok(());
        }
        let mut next = Page {
            generation: current.generation + 1,
            stamp: current.stamp.clone(),
            ..Default::default()
        };
        if let Some(t) = &self.spec.target {
            let mut rpc_offset = None;
            let mut batch = self.spec.limit.min(100);
            next.visible_limit = Some(batch);
            if older {
                let window = self.read(current.clone(), None).await?;
                let edge = window
                    .as_ref()
                    .and_then(|w| w.messages.first())
                    .map(|m| (m.order_seq, m.message_id));
                rpc_offset = current.history_offset.or_else(|| edge.map(|(_, id)| id));
                if rpc_offset.is_none() {
                    return Ok(());
                }
                let size = current.visible_limit.unwrap_or(self.spec.limit);
                if size < self.spec.limit {
                    batch = batch.min(self.spec.limit - size);
                    next.before = current.before;
                    next.before_seq = current.before_seq;
                    next.visible_limit = Some((size + batch).min(self.spec.limit));
                } else if let Some((seq, id)) = edge {
                    next.before_seq = Some(seq);
                    next.before = Some(id);
                } else {
                    next.before_seq = current.before_seq;
                    next.before = current.before;
                }
                if current.more.is_none()
                    && self
                        .read(next.clone(), None)
                        .await?
                        .is_some_and(|w| !w.messages.is_empty())
                {
                    self.anchor.send_replace(next);
                    return Ok(());
                }
            }
            if older {
                next.history_anchors = current.history_anchors;
            }
            let resp = self
                .client
                .load_history_pages(
                    p::GetHistoryRequest {
                        target: Some(crate::client::parse_target_key(t)?),
                        limit: batch as i32,
                        offset_id: rpc_offset,
                        ..Default::default()
                    },
                    1,
                    Some(self.incarnation),
                    Arc::make_mut(&mut next.history_anchors),
                )
                .await?;
            next.history_offset = resp.offset_id_offset;
            next.more = Some(resp.more_available != Some(false) && next.history_offset.is_some());
        } else {
            let g = self.dialog_generation().await.ok_or_else(|| {
                TinkleError::NotConnected("active dialog connection required".into())
            })?;
            let rev = g.dialogs.revision();
            if older && current.more.is_some() && !matches_stamp(&current.stamp, &g) {
                return Err(TinkleError::Sync("stale dialog continuation".into()));
            }
            let bound = self.client.for_session_generation(g.clone());
            let continuation = if older { current.continuation } else { None };
            let result = self
                .dialog_window(&bound, &g, rev, continuation.as_deref(), false)
                .await;
            if let Err(e) = &result {
                // A rejected chain can only be replaced by a fresh head, not replayed.
                if current.more == Some(true)
                    && e.recovery_decision() != crate::RecoveryDecision::Retry
                {
                    self.anchor.send_modify(|p| {
                        p.continuation = None;
                        p.more = Some(false);
                        p.generation = p.generation.wrapping_add(1);
                    });
                }
            }
            return self.publish_dialog_window(&g, rev, result?);
        }
        self.check()?;
        self.anchor.send_replace(next);
        Ok(())
    }
    /// Idempotently end this consumer and release waiting pulls. No protocol action.
    pub fn stop(&self) {
        self.stop.cancel();
    }

    async fn dialog_generation(&self) -> Option<Arc<LiveGeneration>> {
        if self.spec.target.is_some() {
            return None;
        }
        let g = self.client.session_generation().ok()?;
        let (epoch, rev) = self.client.transfer_application_fence().ok()?;
        self.client
            .for_session_generation(g.clone())
            .live_mgr()
            .await
            .ok()?
            .calls
            .as_ref()?
            .current(epoch, rev)
            .then_some(g)
    }

    /// Explicit commands stop at a usable page; shared live heads fill the bounded window.
    async fn dialog_window(
        &self,
        bound: &Client,
        g: &Arc<LiveGeneration>,
        rev: u64,
        continuation: Option<&DialogWindow>,
        fill: bool,
    ) -> Result<Page, TinkleError> {
        if continuation.is_none() && !bound.committed_sync_enabled() {
            bound
                .reconcile_dialog_removals(g, &self.principal, self.incarnation)
                .await?;
        }
        let mut window = continuation.cloned().unwrap_or_default();
        let mut peers = Vec::new();
        loop {
            self.check()?;
            if !bound.session_state.active_on(g) || rev != g.dialogs.revision() {
                return Err(closed());
            }
            let limit = self.spec.limit as i32 - peers.len() as i32;
            let resp = bound
                .load_dialogs_at_revision(&mut window.scan, limit, Some(self.incarnation), rev)
                .await?;
            let more = window.scan.more();
            for target in resp.dialogs.into_iter().filter_map(|d| d.target) {
                if window.targets.insert(target) {
                    peers.push(peer(target).ok_or_else(closed)?);
                }
            }
            if !more || peers.len() == self.spec.limit as usize || (!fill && !peers.is_empty()) {
                return Ok(Page {
                    stamp: Some((Arc::downgrade(g), rev)),
                    peers: Some(peers),
                    more: Some(more),
                    continuation: more.then(|| Arc::new(window)),
                    ..Default::default()
                });
            }
        }
    }

    async fn update_head(&self, g: &Arc<LiveGeneration>) -> Result<(), TinkleError> {
        let _command = self.command.lock().await;
        self.check()?;
        if matches_stamp(&self.anchor.borrow().stamp, g) {
            return Ok(());
        }
        let bound = self.client.for_session_generation(g.clone());
        let mut cache = g.dialogs.heads.lock().await;
        let rev = g.dialogs.revision();
        let head = if let Some((_, page)) = cache
            .get(&self.spec.limit)
            .filter(|(inc, p)| *inc == self.incarnation && matches_stamp(&p.stamp, g))
        {
            page.clone()
        } else {
            let next = self.dialog_window(&bound, g, rev, None, true).await?;
            cache.insert(self.spec.limit, (self.incarnation, next.clone()));
            next
        };
        self.publish_dialog_window(g, rev, head)
    }

    fn publish_dialog_window(
        &self,
        g: &Arc<LiveGeneration>,
        rev: u64,
        mut head: Page,
    ) -> Result<(), TinkleError> {
        self.check()?;
        g.dialogs.with_revision(rev, || {
            if !self.client.session_state.active_on(g) {
                return Err(closed());
            }
            head.generation = self.anchor.borrow().generation.wrapping_add(1);
            self.anchor.send_replace(head);
            Ok(())
        })
    }
}

impl Client {
    /// A foreground supervisor drains the same removal demand without a view reader.
    pub(crate) async fn reconcile_dialog_removals(
        &self,
        g: &Arc<LiveGeneration>,
        principal: &str,
        incarnation: u64,
    ) -> Result<(), TinkleError> {
        let (rev, absent) = g.dialogs.state.borrow().clone();
        if absent.is_empty() {
            return Ok(());
        }
        let db = self.sqlite_storage().ok_or_else(closed)?;
        let principal = principal.to_owned();
        let p = principal.clone();
        let proof = read_db(move || db.capture_dialog_scope(&p)).await?;
        if proof.incarnation() != incarnation {
            return Err(closed());
        }
        let absent = confirmed_absences(self, g, rev, absent).await?;
        let g2 = g.clone();
        self.cloud_db(move |db| {
            let demand = g2.dialogs.state.borrow();
            if demand.0 != rev {
                return Err(StorageError::CacheScopeChanged);
            }
            db.confirm_dialog_absences(&principal, &absent, &proof)
        })
        .await?;
        g.dialogs.state.send_if_modified(|(r, set)| {
            if *r == rev {
                set.clear();
            }
            false
        });
        Ok(())
    }
}

/// Check only explicitly removed memberships. The caller must fence the whole scan at commit.
pub(crate) async fn confirmed_absences(
    c: &Client,
    g: &LiveGeneration,
    rev: u64,
    mut absent: HashSet<Peer>,
) -> Result<Vec<Peer>, TinkleError> {
    let mut scan = DialogScan::default();
    loop {
        if rev != g.dialogs.revision() {
            return Err(closed());
        }
        let page = c.load_dialogs_network_only(scan.request(100)).await?;
        if rev != g.dialogs.revision() {
            return Err(closed());
        }
        let more = scan.advance(&page)?;
        for d in page.dialogs {
            absent.remove(&d.target.and_then(peer).ok_or_else(closed)?);
        }
        if absent.is_empty() || !more {
            return Ok(absent.into_iter().collect());
        }
    }
}
impl Drop for AppViewSubscription {
    fn drop(&mut self) {
        self.stop();
    }
}
