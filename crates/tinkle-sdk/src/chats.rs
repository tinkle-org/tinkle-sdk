//! Local chat queries, revision observation and synchronization helpers.
use crate::cache_read::{closed, read_db};
use crate::liveness::LiveGeneration;
use crate::{CancelToken, Client, Storage, TinkleError};
use sha2::{Digest, Sha256};
use std::{collections::HashSet, sync::Arc};
use tinkle_sdk_schema::proto as p;
use tinkle_sdk_storage::StorageError;
use tokio::sync::watch;

mod activity;
pub mod analytics;
pub use activity::*;
mod bot_settings;
pub(crate) use bot_settings::BotDemand;
pub use bot_settings::*;
mod boost_status;
pub(crate) use boost_status::{
    selector as boost_selector, BoostProjection, RoomBacklog, RoomStatuses,
};
pub use boost_status::{LocalBoostContributors, LocalBoostStatus};
mod chat;
pub(crate) mod engagement;
pub use engagement::*;
mod history_deletion;
mod list;
mod messages;
mod mutations;
mod pagination;
pub(crate) mod participants;
pub use participants::{LocalReactorPage, LocalVoterPage, Reactor};
mod remote;
mod revisions;
mod room;
pub use room::*;
mod room_commands;
pub(crate) use room_commands::RoomDispatch;
pub use room_commands::{ChannelIdentity, ParticipantHistoryDeletion, RoomInvitation};
mod snapshots;
mod sticker_commands;
mod sticker_packs;
pub use sticker_commands::{CreatedStickerPack, StickerPackKind, StickerPin};
mod social;
pub use social::*;
mod threads;
mod unread;
mod writers;
pub use chat::{Chat, ChatId, MessageThread};
pub use history_deletion::*;
pub use list::*;
pub use messages::*;
pub(crate) use mutations::is_channel;
pub use mutations::*;
pub use pagination::LocalCoverage;
pub(crate) use pagination::LocalPages;
pub(crate) use remote::{channel_page, history_ops};
pub(crate) use revisions::ChatScope;
pub use revisions::{ChatRevision, ChatRevisionSubscription};
pub use snapshots::*;
pub use sticker_packs::*;
pub use threads::*;
#[cfg(test)]
pub(crate) use unread::RESERVED;
pub(crate) use unread::{validate_read_state, visible_unread};
pub use unread::{LocalReadState, LocalUnreadPage};
pub use writers::AuthoredLane;

type Peer = (String, i64);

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
    pub(crate) async fn changed_since(&self, revision: u64) {
        let mut changes = self.state.subscribe();
        let _ = changes.wait_for(|(r, _)| *r != revision).await;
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

pub(crate) async fn check_publication(
    db: Arc<Storage>,
    principal: String,
    incarnation: u64,
    revision: Option<i64>,
) -> Result<bool, TinkleError> {
    read_db(move || db.chat_still_current(&principal, incarnation, revision)).await
}

/// A newer cached body may win over the validated history or dialog response.
pub(crate) fn decode_messages(
    principal: &str,
    rows: Vec<Vec<u8>>,
) -> Result<Vec<p::Message>, TinkleError> {
    let messages = decode_rows(rows)?;
    if messages.iter().any(|m| !valid_dm_sender(principal, m)) {
        return Err(TinkleError::Codec("invalid cached message sender".into()));
    }
    Ok(messages)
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

fn dialog_title_and_mute(stored: &p::Dialog, id: i64, name: Option<&String>) -> (String, bool) {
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

/// Classifying a cached document does not validate it or grant file access.
fn classify_document(d: p::Document) -> (ChatMessageKind, Option<i64>, Option<String>) {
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
    let summary = engagement::terminal_summary(&m, 0);
    let mut text = m.message;
    let (kind, file_id, sticker_emoji) = match (m.media, m.call_summary) {
        (None, None) => (Text, None, None),
        (None, Some(_)) if summary.is_some() => (Call, None, None),
        (None, Some(_)) => (Unknown, None, None),
        (Some(_), Some(_)) => (Unknown, None, None),
        (Some(media), None) => match media.media {
            Some(Media::Photo(v)) => (Photo, Some(v.file_id), None),
            Some(Media::Document(v)) => classify_document(v),
            Some(Media::Contact(_)) => (Contact, None, None),
            Some(Media::Poll(p)) => {
                text = p.question;
                (Poll, None, None)
            }
            Some(Media::Geo(_)) => (Location, None, None),
            None => (Unknown, None, None),
        },
    };
    // Don't flatten a spoiler or guess an unknown caption.
    if matches!(kind, Unknown | Call | Contact | Location)
        || (!m.entities.is_empty() && kind != Poll)
    {
        text = String::new();
    }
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

impl Client {
    /// Drain only the explicit removals present at the start of this scan.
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
