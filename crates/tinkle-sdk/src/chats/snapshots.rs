//! One-shot chat snapshots. No subscription, history offset, or recovery demand.
use super::{closed, dialog_title_and_mute, project, read_db, revisions::ChatScope, user_label};
use crate::group_membership::directory::{Display, LocalCallInvitations, LocalRoomCalls};
use crate::{
    client::{parse_target_key, target_key_of},
    Client, Storage, TinkleError,
};
use prost::Message;
use std::collections::HashMap;
use tinkle_sdk_schema::{methods::messagesservice as rpc, proto as p};
pub use tinkle_sdk_storage::billing_summary::{
    LocalBillingDetails, LocalBillingSummary, LocalPayment, LocalPremiumCoverage,
    LocalPremiumSource, LocalSettlement,
};
pub use tinkle_sdk_storage::call_lists::{LocalActiveCall, LocalCallHistoryEntry, LocalCallLists};
pub use tinkle_sdk_storage::daily_tray::{LocalDailyBadge, LocalDailyTray};
pub use tinkle_sdk_storage::updates::{LocalSticker, LocalStickerLibrary, LocalStickerPack};
use tinkle_sdk_storage::{LocalDialogHead, OutgoingState, StorageError};

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum ChatMessageKind {
    Text,
    Photo,
    Document,
    Sticker,
    Video,
    Audio,
    Voice,
    Contact,
    Poll,
    Location,
    Call,
    Unknown,
}

/// Accepted message or exact head preview. File identifiers don't grant access.
pub struct ChatMessage {
    pub target_key: String,
    pub message_id: i64,
    pub accept_seq: i64,
    pub body_revision: Option<i64>,
    pub from_id: i64,
    pub sender_name: String,
    pub date_seconds: Option<i64>,
    pub date_nanos: i32,
    pub kind: ChatMessageKind,
    pub text: String,
    pub file_id: Option<i64>,
    pub sticker_emoji: Option<String>,
    pub album_id: Option<i64>,
    pub edited: bool,
    pub pinned: bool,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum ChatKind {
    User,
    Group,
    Channel,
    Broadcast,
    UnknownRoom,
}

pub struct ChatListItem {
    pub target_key: String,
    pub peer_id: i64,
    pub kind: ChatKind,
    pub title: String,
    pub member_count: Option<i32>,
    pub muted: bool,
    pub pinned: bool,
    pub space_id: i64,
    pub unread_count: i32,
    pub unread_mention_count: Option<i64>,
    pub unread_reaction_count: Option<i64>,
    pub read_inbox_max_id: i64,
    pub read_outbox_max_id: Option<i64>,
    pub read_state_pending: bool,
    pub top_message: i64,
    pub preview: Option<ChatMessage>,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum ChatOperation {
    SendMessage,
    SendMedia,
    SendAlbum,
}

/// Retained status only. Neither a local echo nor authority to retry.
pub struct ChatOutboxSummary {
    pub operation_id: String,
    pub target_key: String,
    pub operation: ChatOperation,
    pub state: OutgoingState,
    pub revision: i64,
}

/// Replace the entire list. Revision is principal-local, not a sync checkpoint.
pub struct ChatListSnapshot {
    pub revision: i64,
    pub chats: Vec<ChatListItem>,
    pub outbox: Vec<ChatOutboxSummary>,
}

/// Last committed display policy. It grants neither a slot nor permission to pin.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct LocalBoostPolicy {
    /// Local chat revision, not a command precondition.
    pub revision: i64,
    /// Unknown until confirmed. The allowance applies at most once per room.
    pub extra_shared_pins: Option<u32>,
}

/// A slot is usable only before its exclusive deadline. Neither an assignment
/// nor its absence proves what happened to an earlier command.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum BoostInventoryState {
    Unknown,
    Ineligible {
        owner_revision: u64,
    },
    Available {
        owner_revision: u64,
        expires_at: i64,
    },
    Assigned {
        owner_revision: u64,
        expires_at: i64,
        room: BoostRoom,
    },
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum BoostRoom {
    Group(i64),
    Channel(i64),
}

/// Original owner intent, not a statement of current eligibility or room access.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct BoostChange {
    pub owner_revision: u64,
    pub destination: Option<BoostRoom>,
}

pub struct LocalBoostChange {
    pub revision: i64,
    pub pending: Option<BoostChange>,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct LocalBoostInventory {
    /// Principal-local observation clock, never an assignment precondition.
    pub revision: i64,
    pub state: BoostInventoryState,
}

impl Client {
    /// Private LAB history and coverage, never billing or fulfillment authority.
    /// A missing owner observation or ledger is unknown, not an empty account.
    pub async fn local_billing_summary(&self) -> Result<LocalBillingSummary, TinkleError> {
        Ok(self.local_billing_details().await?.summary)
    }

    /// The same lease and observation revision cover history and settlement times.
    pub async fn local_billing_details(&self) -> Result<LocalBillingDetails, TinkleError> {
        use tinkle_sdk_schema::methods::paymentsservice::LIST_PAYMENTS;
        let owner = self.chat_owner()?;
        let scope = ChatScope::capture(self, owner, LIST_PAYMENTS)?;
        let source = scope.check(self)?;
        let account = self
            .local_collection_account(owner)?
            .ok_or(TinkleError::SecureStore)?;
        let deployment = self.recipient_deployment().await?;
        let lease = || {
            let socket = self.session_generation().ok()?;
            let session = self.session_state.preference_epoch(&socket)?.0;
            socket
                .billing_basis(session)
                .map(|basis| (session, basis.serial))
        };
        let current = lease();
        let expected = account.clone();
        let summary = self
            .chat_snapshot(owner, LIST_PAYMENTS, move |cache, revision| {
                cache.db.local_billing_details(
                    cache.principal,
                    &deployment,
                    &expected,
                    current,
                    revision,
                )
            })
            .await?;
        if scope.check(self)? != source
            || current != lease()
            || self.local_collection_account(owner)?.as_ref() != Some(&account)
        {
            return Err(closed());
        }
        Ok(summary)
    }

    /// Current ordered author groups. No Daily body, viewer grant or media
    /// permission is inferred from an author or from an absent badge.
    pub async fn local_daily_tray(&self) -> Result<LocalDailyTray, TinkleError> {
        use tinkle_sdk_schema::methods::socialservice::LIST_DAILY_FEED;
        let owner = self.chat_owner()?;
        let scope = ChatScope::capture(self, owner, LIST_DAILY_FEED)?;
        let source = scope.check(self)?;
        let account = self
            .local_collection_account(owner)?
            .ok_or(TinkleError::SecureStore)?;
        let deployment = self.recipient_deployment().await?;
        let lease = || {
            let g = self.session_generation().ok()?;
            let session = self.session_state.preference_epoch(&g)?.0;
            (!g.daily_pending()).then(|| {
                (
                    session,
                    g.daily_revision.load(std::sync::atomic::Ordering::SeqCst),
                )
            })
        };
        let current = lease();
        let expected = account.clone();
        let tray = self
            .chat_snapshot(owner, LIST_DAILY_FEED, move |cache, revision| {
                cache.db.local_daily_tray(
                    cache.principal,
                    &deployment,
                    &expected,
                    current.map(|v| v.0),
                    revision,
                )
            })
            .await?;
        if scope.check(self)? != source
            || current != lease()
            || self.local_collection_account(owner)?.as_ref() != Some(&account)
        {
            return Err(closed());
        }
        Ok(tray)
    }

    /// Terminal history can be read offline. Never reuse the active snapshot
    /// after losing the socket that supplied it, including same-owner restore.
    pub async fn local_call_lists(&self) -> Result<LocalCallLists, TinkleError> {
        use tinkle_sdk_schema::methods::callsservice::LIST_CALL_HISTORY;
        let owner = self.chat_owner()?;
        let scope = ChatScope::capture(self, owner, LIST_CALL_HISTORY)?;
        let source = scope.check(self)?;
        let account = self
            .local_collection_account(owner)?
            .ok_or(TinkleError::SecureStore)?;
        let lease = || {
            let socket = self.session_generation().ok()?;
            self.session_state
                .preference_epoch(&socket)
                .map(|(key, _)| (key, socket.call_visibility.list_epoch()))
        };
        let before = lease();
        let deployment = self.recipient_deployment().await?;
        let expected = account.clone();
        let snapshot = self
            .chat_snapshot(owner, LIST_CALL_HISTORY, move |cache, revision| {
                cache.db.local_call_lists(
                    cache.principal,
                    &deployment,
                    &expected,
                    before.map(|v| v.0),
                    revision,
                )
            })
            .await?;
        if scope.check(self)? != source
            || before != lease()
            || self.local_collection_account(owner)?.as_ref() != Some(&account)
        {
            return Err(closed());
        }
        Ok(snapshot)
    }

    async fn group_directory(&self, source: i64) -> Result<(i64, Option<Display>), TinkleError> {
        let owner = self.chat_owner()?;
        let method = if source == 0 {
            tinkle_sdk_schema::methods::callsservice::LIST_GROUP_CALL_INVITATIONS
        } else {
            tinkle_sdk_schema::methods::callsservice::LIST_GROUP_CALLS
        };
        let scope = ChatScope::capture(self, owner, method)?;
        let identity = scope.check(self)?;
        let account = self
            .local_collection_account(owner)?
            .ok_or(TinkleError::SecureStore)?;
        let expected = account.clone();
        let lease = || {
            self.session_generation().ok().map(|g| {
                (
                    g.call_visibility.group_epoch(),
                    g.call_visibility.access.pending(),
                    self.session_state.preference_epoch(&g).map(|s| s.0),
                )
            })
        };
        let before = lease();
        let deployment = self.recipient_deployment().await?;
        let (revision, body) = self
            .chat_snapshot(owner, method, move |cache, revision| {
                Ok((
                    revision,
                    cache.db.local_group_directory(
                        cache.principal,
                        &deployment,
                        &expected,
                        source,
                        revision,
                    )?,
                ))
            })
            .await?;
        if scope.check(self)? != identity
            || self.local_collection_account(owner)?.as_ref() != Some(&account)
            || before != lease()
        {
            return Err(closed());
        }
        if before.is_some_and(|v| v.1) {
            return Ok((revision, None));
        }
        Ok((
            revision,
            body.map(|b| {
                Display::decode(b.as_slice())
                    .map_err(|_| closed())?
                    .checked(owner, source)
            })
            .transpose()?,
        ))
    }

    pub async fn local_room_calls(
        &self,
        room_id: i64,
        channel: bool,
    ) -> Result<LocalRoomCalls, TinkleError> {
        if room_id <= 0 {
            return Err(closed());
        }
        let (revision, body) = self
            .group_directory(if channel { -room_id } else { room_id })
            .await?;
        Ok(LocalRoomCalls {
            revision,
            calls: body
                .map(|b| {
                    b.calls
                        .into_iter()
                        .map(TryInto::try_into)
                        .collect::<Result<_, _>>()
                })
                .transpose()?,
        })
    }

    pub async fn local_call_invitations(&self) -> Result<LocalCallInvitations, TinkleError> {
        let (revision, body) = self.group_directory(0).await?;
        Ok(LocalCallInvitations {
            revision,
            invitations: body.map(Display::pending).transpose()?,
        })
    }

    /// Committed collections for this installation, in display order. Neither
    /// a cache miss nor a preview-only pack schedules retrieval or media access.
    pub async fn local_sticker_library(&self) -> Result<LocalStickerLibrary, TinkleError> {
        use tinkle_sdk_schema::methods::stickersservice::GET_INSTALLED_PACKS;
        let owner = self.chat_owner()?;
        let scope = ChatScope::capture(self, owner, GET_INSTALLED_PACKS)?;
        let source = scope.check(self)?;
        let account = self.local_collection_account(owner)?;
        let deployment = self.recipient_deployment().await?;
        let expected = account.clone();
        let library = self
            .chat_snapshot(owner, GET_INSTALLED_PACKS, move |cache, revision| {
                cache.db.local_sticker_library(
                    cache.principal,
                    &deployment,
                    expected.as_deref(),
                    revision,
                )
            })
            .await?;
        if scope.check(self)? != source || account != self.local_collection_account(owner)? {
            return Err(closed());
        }
        Ok(library)
    }

    /// Read the original retry selection without retrieving inventory or sending.
    pub async fn local_boost_change(&self) -> Result<LocalBoostChange, TinkleError> {
        use p::{apply_boosts_request::Assignment, room_query_target::Room};
        self.chat_snapshot(
            self.chat_owner()?,
            tinkle_sdk_schema::methods::boostsservice::GET_MY_BOOSTS,
            |cache, revision| {
                let original =
                    cache
                        .db
                        .pending_boost(cache.principal, cache.source, cache.incarnation)?;
                let pending = original
                    .map(|(key, bytes)| {
                        let request = p::ApplyBoostsRequest::decode(bytes.as_slice())
                            .map_err(|_| StorageError::IntentConflict)?;
                        if !crate::community::valid_operation_key(&key)
                            || request.request_id != key
                            || request.expected_revision == 0
                            || request.encode_to_vec() != bytes
                        {
                            return Err(StorageError::IntentConflict);
                        }
                        let destination = match request.assignment {
                            Some(Assignment::Release(())) => None,
                            Some(Assignment::Target(target)) => Some(match target.room {
                                Some(Room::ChatId(id @ 1..)) => BoostRoom::Group(id),
                                Some(Room::ChannelId(id @ 1..)) => BoostRoom::Channel(id),
                                _ => return Err(StorageError::IntentConflict),
                            }),
                            None => return Err(StorageError::IntentConflict),
                        };
                        Ok(BoostChange {
                            owner_revision: request.expected_revision,
                            destination,
                        })
                    })
                    .transpose()?;
                Ok(LocalBoostChange { revision, pending })
            },
        )
        .await
    }

    /// Read only committed owner data. Missing and expired slots are unknown
    /// unless a current owner response explicitly confirms no eligibility.
    pub async fn local_boost_inventory(&self) -> Result<LocalBoostInventory, TinkleError> {
        use tinkle_sdk_storage::boosts::Room;
        use BoostInventoryState::*;
        self.chat_snapshot(
            self.chat_owner()?,
            tinkle_sdk_schema::methods::boostsservice::GET_MY_BOOSTS,
            |cache, revision| {
                let row = cache
                    .db
                    .local_boost_inventory(cache.principal, cache.source)?;
                let state = match row {
                    None => Unknown,
                    Some(row) => {
                        let owner_revision = row.revision;
                        match row.slot {
                            None => Ineligible { owner_revision },
                            Some(slot) => {
                                let expires_at = slot.expires_at;
                                match slot.target {
                                    None => Available {
                                        owner_revision,
                                        expires_at,
                                    },
                                    Some(target) => Assigned {
                                        owner_revision,
                                        expires_at,
                                        room: match target {
                                            Room::Group(id) => BoostRoom::Group(id),
                                            Room::Channel(id) => BoostRoom::Channel(id),
                                        },
                                    },
                                }
                            }
                        }
                    }
                };
                Ok(LocalBoostInventory { revision, state })
            },
        )
        .await
    }

    /// Read the admitted account's offline policy. Observe changes with
    /// `subscribe_chat_revisions`; neither operation requests a refresh.
    pub async fn local_boost_policy(&self) -> Result<LocalBoostPolicy, TinkleError> {
        self.chat_snapshot(
            self.chat_owner()?,
            tinkle_sdk_schema::methods::boostsservice::GET_BOOST_CONFIGURATION,
            |cache, revision| {
                Ok(LocalBoostPolicy {
                    revision,
                    extra_shared_pins: cache
                        .db
                        .local_boost_allowance(cache.principal, cache.source)?,
                })
            },
        )
        .await
    }
}

/// Newest cached messages in ascending acceptance order, possibly incomplete.
pub struct ChatHistorySnapshot {
    pub revision: i64,
    pub target_key: String,
    pub messages: Vec<ChatMessage>,
    pub outbox: Vec<ChatOutboxSummary>,
}

fn corrupt() -> StorageError {
    StorageError::Corrupt("invalid chat projection".into())
}

pub(super) fn canonical(key: &str) -> Result<p::Target, TinkleError> {
    let target = parse_target_key(key)?;
    if target_key_of(&target)? != key {
        return Err(TinkleError::Codec("noncanonical target".into()));
    }
    Ok(target)
}

impl Client {
    /// Read 1–100 logical heads in local list order. Missing previews stay absent.
    pub async fn chat_list_snapshot(
        &self,
        owner: i64,
        limit: u32,
    ) -> Result<ChatListSnapshot, TinkleError> {
        if !(1..=100).contains(&limit) {
            return Err(TinkleError::Codec("chat list limit must be 1..=100".into()));
        }
        self.chat_snapshot(owner, rpc::GET_DIALOGS, move |cache, revision| {
            let chats = cache.chats(limit)?;
            let outbox = cache.outbox(None, limit)?;
            Ok(ChatListSnapshot {
                revision,
                chats,
                outbox,
            })
        })
        .await
    }

    /// Read 1–200 accepted candidates for a canonical conversation, oldest first.
    pub async fn chat_history_snapshot(
        &self,
        owner: i64,
        target_key: String,
        limit: u32,
    ) -> Result<ChatHistorySnapshot, TinkleError> {
        if !(1..=200).contains(&limit) {
            return Err(TinkleError::Codec(
                "chat history limit must be 1..=200".into(),
            ));
        }
        let target = canonical(&target_key)?;
        self.chat_snapshot(owner, rpc::GET_HISTORY, move |cache, revision| {
            let messages = cache.history(&target_key, target, limit)?;
            let outbox = cache.outbox(Some(&target_key), limit)?;
            Ok(ChatHistorySnapshot {
                revision,
                target_key,
                messages,
                outbox,
            })
        })
        .await
    }

    pub(super) async fn chat_snapshot<T: Send + 'static>(
        &self,
        owner: i64,
        method: &'static str,
        select: impl FnOnce(&mut Cache<'_>, i64) -> Result<T, StorageError> + Send + 'static,
    ) -> Result<T, TinkleError> {
        let scope = ChatScope::capture(self, owner, method)?;
        let source = scope.check(self)?;
        let db = self
            .sqlite_storage()
            .ok_or_else(|| TinkleError::CursorStore("chat snapshots require SQLite".into()))?;
        let store = db.clone();
        let p = scope.principal.clone();
        let admission = scope.admission();
        let pages = self.local_pages.clone();
        let (proof, revision, source, result) = read_db(move || {
            let proof = store.capture_dialog_scope(&p)?;
            let revision = store
                .chat_revision(&p, proof.incarnation(), None)?
                .ok_or(StorageError::CacheScopeChanged)?;
            let mut cache = Cache {
                incarnation: proof.incarnation(),
                pages: super::pagination::PageScope::new(pages, admission, &proof),
                db: &store,
                principal: &p,
                source: &source,
                remaining: 2 * 1024 * 1024,
                names: HashMap::new(),
            };
            let result = select(&mut cache, revision)?;
            Ok((proof, revision, source, result))
        })
        .await?;
        #[cfg(test)]
        tests::after_selection().await;
        // The proof covers every contributing read, including outbox and labels,
        // and changes even if a concurrent writer restores identical contents.
        let p = scope.principal.clone();
        read_db(move || {
            if db.capture_dialog_scope(&p)? != proof
                || (matches!(
                    method,
                    tinkle_sdk_schema::methods::boostsservice::GET_BOOST_CONFIGURATION
                        | tinkle_sdk_schema::methods::boostsservice::GET_MY_BOOSTS
                        | tinkle_sdk_schema::methods::boostsservice::GET_BOOST_STATUS
                        | tinkle_sdk_schema::methods::boostsservice::LIST_BOOSTS
                        | tinkle_sdk_schema::methods::stickersservice::GET_INSTALLED_PACKS
                        | tinkle_sdk_schema::methods::stickersservice::GET_OWNED_PACKS
                        | tinkle_sdk_schema::methods::stickersservice::GET_ARCHIVED_PACKS
                        | tinkle_sdk_schema::methods::stickersservice::GET_PACK
                        | tinkle_sdk_schema::methods::stickersservice::GET_STICKER_ASSETS
                        | tinkle_sdk_schema::methods::stickersservice::SEARCH_PACKS
                        | tinkle_sdk_schema::methods::callsservice::LIST_CALL_HISTORY
                        | tinkle_sdk_schema::methods::socialservice::LIST_DAILY_FEED
                        | tinkle_sdk_schema::methods::paymentsservice::LIST_PAYMENTS
                ) && db
                    .chat_revision(&p, proof.incarnation(), Some(revision))?
                    .is_some())
            {
                return Err(StorageError::CacheScopeChanged);
            }
            Ok(())
        })
        .await?;
        if scope.check(self)? != source {
            return Err(closed());
        }
        Ok(result)
    }
}

pub(super) struct Cache<'a> {
    incarnation: u64,
    pub(super) pages: super::pagination::PageScope<'a>,
    pub(super) db: &'a Storage,
    pub(super) principal: &'a str,
    pub(super) source: &'a str,
    pub(super) remaining: usize,
    names: HashMap<i64, String>,
}

impl Cache<'_> {
    pub(super) fn charge(&mut self, size: usize) -> Result<(), StorageError> {
        self.remaining = self.remaining.checked_sub(size).ok_or_else(|| {
            StorageError::InvalidInput("chat snapshot exceeds byte budget".into())
        })?;
        Ok(())
    }

    pub(super) fn decode<T: Message + Default>(&mut self, bytes: &[u8]) -> Result<T, StorageError> {
        self.charge(bytes.len())?;
        T::decode(bytes).map_err(|_| corrupt())
    }

    fn name(&mut self, id: i64) -> Result<&String, StorageError> {
        if let Some(label) = self.names.get(&id) {
            // Each repeat is another owned string on the application boundary.
            self.charge(label.len())?;
        } else {
            let label = if let Some(row) = self.db.get_user(self.principal, id)? {
                let user = self.decode::<p::User>(&row.proto)?;
                if crate::files::user_entity_id(&user) != id {
                    return Err(corrupt());
                }
                user_label(user)
                    .map(|(_, name)| name)
                    .filter(|s| !s.is_empty())
            } else {
                None
            };
            self.names
                .insert(id, label.unwrap_or_else(|| id.to_string()));
        }
        self.names.get(&id).ok_or_else(corrupt)
    }

    pub(super) fn message(
        &mut self,
        key: &str,
        target: p::Target,
        id: i64,
        sender: i64,
        seq: Option<i64>,
        bytes: &[u8],
    ) -> Result<Option<ChatMessage>, StorageError> {
        self.visible_message(target, id, sender, seq, bytes)?
            .map(|m| self.project_message(key, m))
            .transpose()
    }

    pub(super) fn visible_message(
        &mut self,
        target: p::Target,
        id: i64,
        sender: i64,
        seq: Option<i64>,
        bytes: &[u8],
    ) -> Result<Option<p::Message>, StorageError> {
        let m = self.decode::<p::Message>(bytes)?;
        if m.target != Some(target)
            || m.message_id != id
            || m.from_id != sender
            || m.accept_seq != seq
            || sender <= 0
            || m.body_revision.is_some_and(|r| r <= 0)
        {
            return Err(corrupt());
        }
        if !visible_for(self.principal, &m) {
            return Ok(None);
        }
        Ok(Some(m))
    }

    pub(super) fn project_message(
        &mut self,
        key: &str,
        m: p::Message,
    ) -> Result<ChatMessage, StorageError> {
        let mut body = project(key.to_owned(), m);
        body.sender_name.clone_from(self.name(body.from_id)?);
        Ok(body)
    }

    pub(super) fn exact_message(
        &mut self,
        key: &str,
        target: p::Target,
        id: i64,
    ) -> Result<Option<ChatMessage>, StorageError> {
        let Some(row) = self
            .db
            .local_message_candidate(self.principal, key, id, self.remaining)?
        else {
            return Ok(None);
        };
        self.message(
            key,
            target,
            id,
            row.sender_id,
            Some(row.accept_seq),
            &row.proto,
        )
    }

    fn chats(&mut self, limit: u32) -> Result<Vec<ChatListItem>, StorageError> {
        self.project_heads(self.db.local_dialog_heads(self.principal, limit)?, |_| true)
    }

    pub(super) fn project_heads(
        &mut self,
        heads: Vec<LocalDialogHead>,
        disclosed: impl Fn(&str) -> bool,
    ) -> Result<Vec<ChatListItem>, StorageError> {
        let mut chats = Vec::new();
        for head in heads {
            let key = head.target_key;
            let d = self.decode::<p::Dialog>(&head.proto)?;
            super::validate_read_state(&d).map_err(|_| corrupt())?;
            let target = canonical(&key).map_err(|_| corrupt())?;
            if d.target != Some(target) || head.top_message < 0 || d.top_message != head.top_message
            {
                return Err(corrupt());
            }
            if !self.db.stream_state(self.principal, &key)?.valid {
                continue;
            }
            let (peer_id, kind, member_count, title, muted) =
                match target.kind.ok_or_else(corrupt)? {
                    p::target::Kind::UserId(id) => {
                        let (title, muted) = dialog_title_and_mute(&d, id, Some(self.name(id)?));
                        (id, ChatKind::User, None, title, muted)
                    }
                    p::target::Kind::ChatId(id) => {
                        let room = self
                            .db
                            .get_chat(self.principal, id)?
                            .map(|row| self.decode::<p::Chat>(&row.proto))
                            .transpose()?;
                        if room.as_ref().is_some_and(|r| r.chat_id != id) {
                            return Err(corrupt());
                        }
                        let kind = match room.as_ref().map(p::Chat::chat_type) {
                            Some(p::ChatType::Group) => ChatKind::Group,
                            Some(p::ChatType::Channel) => ChatKind::Channel,
                            Some(p::ChatType::Broadcast) => ChatKind::Broadcast,
                            _ => ChatKind::UnknownRoom,
                        };
                        let (title, muted) =
                            dialog_title_and_mute(&d, id, room.as_ref().map(|r| &r.title));
                        (id, kind, room.map(|r| r.participants_count), title, muted)
                    }
                };
            let top = head.top_message;
            let preview = if top > 0 && disclosed(&key) {
                self.exact_message(&key, target, top)?
            } else {
                None
            };
            chats.push(ChatListItem {
                target_key: key,
                peer_id,
                kind,
                title,
                member_count,
                muted,
                pinned: d.pinned,
                space_id: d.space_id,
                unread_count: d.unread_count,
                unread_mention_count: d.unread_mention_count,
                unread_reaction_count: d.unread_reaction_count,
                read_inbox_max_id: d.read_inbox_max_id,
                read_outbox_max_id: d.read_outbox_max_id,
                read_state_pending: head.read_state_pending,
                top_message: top,
                preview,
            });
        }
        Ok(chats)
    }

    fn history(
        &mut self,
        key: &str,
        target: p::Target,
        mut left: u32,
    ) -> Result<Vec<ChatMessage>, StorageError> {
        let snapshot = self.db.capture_search_snapshot(self.principal)?;
        let mut after = None;
        let mut messages = Vec::new();
        while left > 0 {
            let batch = self.db.search_candidates(
                &snapshot,
                Some(key),
                after.as_ref(),
                false,
                left.min(16),
            )?;
            if batch.is_empty() {
                break;
            }
            for row in batch {
                left -= 1;
                after = Some(row.position);
                if let Some(m) = self.message(
                    key,
                    target,
                    row.message_id,
                    row.sender_id,
                    Some(row.accept_seq),
                    &row.proto,
                )? {
                    messages.push(m);
                }
            }
        }
        messages.reverse();
        Ok(messages)
    }

    pub(super) fn outbox(
        &self,
        target: Option<&str>,
        limit: u32,
    ) -> Result<Vec<ChatOutboxSummary>, StorageError> {
        let mut result = Vec::new();
        // Storage caps the entire retained inventory at 256 summaries (no payloads).
        // Apply the smaller snapshot limit only after target, method and visibility.
        for job in self.db.list_outgoing(self.principal, self.source)? {
            if target.is_some_and(|key| key != job.target_key) {
                continue;
            }
            let operation = match job.method.as_str() {
                rpc::SEND_MESSAGE => ChatOperation::SendMessage,
                rpc::SEND_MEDIA => ChatOperation::SendMedia,
                rpc::SEND_ALBUM => ChatOperation::SendAlbum,
                _ => continue,
            };
            canonical(&job.target_key).map_err(|_| corrupt())?;
            if !self.db.stream_state(self.principal, &job.target_key)?.valid {
                continue;
            }
            if !(1..=256).contains(&job.job_id.len()) || job.revision < 0 {
                return Err(corrupt());
            }
            result.push(ChatOutboxSummary {
                operation_id: job.job_id,
                target_key: job.target_key,
                operation,
                state: job.state,
                revision: job.revision,
            });
            if result.len() == limit as usize {
                break;
            }
        }
        Ok(result)
    }
}

pub(crate) fn visible_for(principal: &str, m: &p::Message) -> bool {
    eligible_message(m) && valid_dm_sender(principal, m)
}

/// A DM is keyed by the other participant, including for outgoing messages.
pub(crate) fn valid_dm_sender(principal: &str, m: &p::Message) -> bool {
    match m.target.and_then(|t| t.kind) {
        Some(p::target::Kind::UserId(peer)) => {
            m.from_id == peer || principal == format!("user:{}", m.from_id)
        }
        _ => true,
    }
}

pub(super) fn eligible_message(m: &p::Message) -> bool {
    use p::MessageScheduledState::{NotScheduled, Sent, Unspecified};
    matches!(m.accept_seq, Some(1..))
        && m.ttl_period == 0
        && matches!(
            p::MessageScheduledState::try_from(m.scheduled_state),
            Ok(Unspecified | NotScheduled | Sent)
        )
}

#[cfg(test)]
pub(super) mod tests;
