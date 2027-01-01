//! Target-changes sync helpers for `tinkle.v1`.
//!
//! Sync reconciles per-conversation mutation journals with unary
//! `MessagesService/ListMessageChanges` pages and fetches bodies with unary
//! `MessagesService/GetMessages` independently of cross-domain catch-up.
//!
//! This module owns method names and response validation. It never owns
//! transport framing or connection lifecycle.

/// Fetch specific messages in one conversation (unary).
pub const GET_MESSAGES_METHOD: &str = "/tinkle.v1.MessagesService/GetMessages";
/// List retained conversation mutations strictly after one accept position
/// (unary).
pub const LIST_MESSAGE_CHANGES_METHOD: &str = "/tinkle.v1.MessagesService/ListMessageChanges";
/// Fetch conversation history windows (unary).
pub const GET_HISTORY_METHOD: &str = "/tinkle.v1.MessagesService/GetHistory";

/// Max message IDs per `GetMessages` request: larger batches are rejected
/// rather than truncated, so callers must chunk.
pub const MAX_MESSAGE_IDS_PER_REQUEST: usize = 100;
/// Max `limit` per `ListMessageChanges` request (`1..500`; zero selects the
/// deployment default).
pub const MAX_TARGET_CHANGES_LIMIT: i32 = 500;

use prost::Message as _;
use thiserror::Error;

mod recipient;
mod selectors;
pub use recipient::{recipient_policy, RecipientPolicy};

use crate::proto::{
    target, ListMessageChangesResponse, Message as TinkleMessage, Target, TargetChange,
    TargetChangeKind,
};

#[derive(Debug, Error, Clone, PartialEq, Eq)]
pub enum SyncError {
    #[error("malformed payload: {0}")]
    Malformed(String),
    #[error("invalid sync data: {0}")]
    InvalidUpdate(String),
}

/// Exact application notification binding; transport framing stays opaque to this crate.
pub enum Notification {
    /// Explicit current dialog/message binding, including a typed leaf carried in Any.
    DialogUpdate(Box<crate::proto::Update>),
    /// An obsolete binding does not select a current message type or reconciliation hint.
    UnselectedUpdate,
    /// Revalidate retained projections and reconciliation targets.
    ReconciliationRequired,
    /// Refetch both Help configurations; contains no values or authority.
    ConfigurationChanged,
    /// One explicitly modern call-domain update; never decoded from the legacy Any URL.
    CallUpdate(Box<crate::proto::Update>),
    /// Actor-private send status hint, not an authoritative receipt.
    #[cfg(tinkle_async_actions)]
    SendStatusChanged(crate::proto::SendStatusChanged),
    #[cfg(tinkle_async_actions)]
    ChatPhotoUpdateChanged(crate::proto::ChatPhotoUpdateChanged),
    #[cfg(tinkle_async_actions)]
    ChannelPhotoUpdateChanged(crate::proto::ChannelPhotoUpdateChanged),
    #[cfg(tinkle_async_actions)]
    ProfilePhotoUpdateChanged(crate::proto::ProfilePhotoUpdateChanged),
    #[cfg(tinkle_async_actions)]
    AssetChangeChanged(crate::proto::AssetChangeChanged),
    #[cfg(tinkle_async_actions)]
    ProfilePhotoRepresentationChanged(crate::proto::ProfilePhotoRepresentationChanged),
    #[cfg(tinkle_async_actions)]
    ChatPhotoRepresentationChanged(crate::proto::ChatPhotoRepresentationChanged),
    #[cfg(tinkle_async_actions)]
    StickerAssetRepresentationChanged(crate::proto::StickerAssetRepresentationChanged),
    /// Validated session refresh hint, not an authoritative session projection.
    SessionChanged(crate::proto::SessionChanged),
    /// Body-free message reconciliation hint, with independently validated optional presentation.
    MessageChanged(crate::proto::MessageChanged),
    /// Existing opaque conversation reconciliation hint.
    Hint,
}

/// Syntra application binding for one current call-domain Update, not a replay feed.
pub const CALL_UPDATE_URL: &str = "type.tinkle.org/syntra/call-updates/v2/tinkle.v1.Update";

/// SDK application binding, not a replacement interpretation of the legacy Any URL.
pub const DIALOG_UPDATE_URL: &str = "type.tinkle.org/syntra/dialog-updates/v2/tinkle.v1.Update";

/// Check a single raw Update before decoding can merge its selectors. A lone
/// unknown change is opaque; admission and typed validation remain with the caller.
#[doc(hidden)]
pub fn validate_update_selectors(bytes: &[u8]) -> Result<(), SyncError> {
    selectors::check(selectors::Shape::Update, bytes)
}

/// Check a native query or cancellation selector before decoding can combine
/// separate keys or targets. Field order is not part of selector identity.
#[doc(hidden)]
pub fn validate_action_selector(method: &str, bytes: &[u8]) -> Result<(), SyncError> {
    let rpc = crate::methods::RPC_INVENTORY
        .iter()
        .find(|rpc| rpc.path == method)
        .ok_or_else(|| SyncError::Malformed("unknown action selector".into()))?;
    crate::wire::validate_message(rpc.input_type, bytes)?;
    selectors::check(selectors::Shape::Leaf(rpc.input_type), bytes)
}

/// Keep the original marker bytes available until optional presentation is isolated.
fn live_update(bytes: &[u8]) -> Result<crate::proto::Update, SyncError> {
    if let Some(raw) = selectors::checked_update_marker(bytes)? {
        return Ok(crate::proto::Update {
            change: Some(crate::proto::update::Change::MessageChanged(
                selectors::decode_marker(raw)?,
            )),
        });
    }
    crate::proto::Update::decode(bytes)
        .map_err(|_| SyncError::Malformed("invalid live update".into()))
}

/// Dispatch by exact Any type URL, never by trying unrelated protobuf decoders.
pub fn notification(payload: &[u8]) -> Result<Notification, SyncError> {
    let Ok(any) = prost_types::Any::decode(payload) else {
        return Ok(Notification::Hint);
    };
    use selectors::{check, Shape};
    check(Shape::Any, payload)?;
    let check_leaf = |name| check(Shape::Leaf(name), &any.value);
    #[cfg(tinkle_async_actions)]
    macro_rules! hint {
        ($ty:ident, $valid:expr) => {{
            check_leaf(concat!(".tinkle.v1.", stringify!($ty)))?;
            let value = crate::proto::$ty::decode(any.value.as_slice())
                .map_err(|_| SyncError::Malformed("invalid action hint".into()))?;
            if !($valid)(&value) {
                return Err(SyncError::InvalidUpdate("invalid action hint".into()));
            }
            Ok(Notification::$ty(value))
        }};
    }
    macro_rules! leaf {
        ($ty:ident) => {{
            check_leaf(concat!(".tinkle.v1.", stringify!($ty)))?;
            crate::proto::$ty::decode(any.value.as_slice())
                .map(|leaf| {
                    Notification::DialogUpdate(Box::new(crate::proto::Update {
                        change: Some(crate::proto::update::Change::$ty(leaf)),
                    }))
                })
                .map_err(|_| SyncError::Malformed(concat!("invalid ", stringify!($ty)).into()))
        }};
    }
    match any.type_url.as_str() {
        "type.googleapis.com/tinkle.v1.Update"
        | "type.googleapis.com/tinkle.v1.ConnectivityChanged" => Ok(Notification::UnselectedUpdate),
        DIALOG_UPDATE_URL => {
            let update = live_update(&any.value)?;
            crate::activity::validate_live(&update, &any.value)?;
            Ok(Notification::DialogUpdate(Box::new(update)))
        }
        "type.googleapis.com/tinkle.v1.TypingChanged" => crate::activity::typing(&any.value),
        "type.googleapis.com/tinkle.v1.RoomOnlineCountChanged" => {
            crate::activity::online(&any.value)
        }
        "type.googleapis.com/tinkle.v1.ChatAdded" => leaf!(ChatAdded),
        "type.googleapis.com/tinkle.v1.ChatChanged" => leaf!(ChatChanged),
        "type.googleapis.com/tinkle.v1.ChatRemoved" => leaf!(ChatRemoved),
        "type.googleapis.com/tinkle.v1.ChatMembersChanged" => leaf!(ChatMembersChanged),
        "type.googleapis.com/tinkle.v1.ChatMemberPermissionsChanged" => {
            leaf!(ChatMemberPermissionsChanged)
        }
        "type.googleapis.com/tinkle.v1.ChatSettingsChanged" => leaf!(ChatSettingsChanged),
        "type.googleapis.com/tinkle.v1.JoinRequestsChanged" => leaf!(JoinRequestsChanged),
        "type.googleapis.com/tinkle.v1.BotCommandsChanged" => leaf!(BotCommandsChanged),
        "type.googleapis.com/tinkle.v1.BotLaunchTargetChanged" => leaf!(BotLaunchTargetChanged),
        "type.googleapis.com/tinkle.v1.BotChanged" => leaf!(BotChanged),
        "type.googleapis.com/tinkle.v1.BotPermissionsChanged" => leaf!(BotPermissionsChanged),
        "type.googleapis.com/tinkle.v1.InstalledPacksChanged" => leaf!(InstalledPacksChanged),
        "type.googleapis.com/tinkle.v1.StickerPackChanged" => leaf!(StickerPackChanged),
        "type.googleapis.com/tinkle.v1.StickerAssetChanged" => leaf!(StickerAssetChanged),
        "type.googleapis.com/tinkle.v1.RecentStickersChanged" => leaf!(RecentStickersChanged),
        "type.googleapis.com/tinkle.v1.FavoriteStickersChanged" => leaf!(FavoriteStickersChanged),
        "type.googleapis.com/tinkle.v1.DialogChanged" => leaf!(DialogChanged),
        "type.googleapis.com/tinkle.v1.UserChanged" => leaf!(UserChanged),
        "type.googleapis.com/tinkle.v1.ContactsChanged" => leaf!(ContactsChanged),
        "type.googleapis.com/tinkle.v1.PeerBlockChanged" => leaf!(PeerBlockChanged),
        "type.googleapis.com/tinkle.v1.PrivacyChanged" => leaf!(PrivacyChanged),
        "type.googleapis.com/tinkle.v1.NotificationSettingsChanged" => {
            leaf!(NotificationSettingsChanged)
        }
        "type.googleapis.com/tinkle.v1.ContentSettingsChanged" => leaf!(ContentSettingsChanged),
        "type.googleapis.com/tinkle.v1.ProfilePhotosChanged" => leaf!(ProfilePhotosChanged),
        "type.googleapis.com/tinkle.v1.ReconciliationRequired" => {
            check_leaf(".tinkle.v1.ReconciliationRequired")?;
            Ok(Notification::ReconciliationRequired)
        }
        "type.googleapis.com/tinkle.v1.DialogRemoved" => leaf!(DialogRemoved),
        "type.googleapis.com/tinkle.v1.DraftChanged" => leaf!(DraftChanged),
        "type.googleapis.com/tinkle.v1.ReadStateChanged" => leaf!(ReadStateChanged),
        "type.googleapis.com/tinkle.v1.UnreadMentionsChanged" => leaf!(UnreadMentionsChanged),
        "type.googleapis.com/tinkle.v1.UnreadReactionsChanged" => leaf!(UnreadReactionsChanged),
        "type.googleapis.com/tinkle.v1.MessageAdded" => leaf!(MessageAdded),
        "type.googleapis.com/tinkle.v1.MessageAccepted" => leaf!(MessageAccepted),
        "type.googleapis.com/tinkle.v1.ThreadChanged" => leaf!(ThreadChanged),
        "type.googleapis.com/tinkle.v1.MessageEdited" => leaf!(MessageEdited),
        "type.googleapis.com/tinkle.v1.MessagesRemoved" => leaf!(MessagesRemoved),
        "type.googleapis.com/tinkle.v1.HistoryChanged" => leaf!(HistoryChanged),
        "type.googleapis.com/tinkle.v1.ConversationAccessChanged" => {
            leaf!(ConversationAccessChanged)
        }
        "type.googleapis.com/tinkle.v1.PollChanged" => leaf!(PollChanged),
        "type.googleapis.com/tinkle.v1.MessageReactionsChanged" => {
            leaf!(MessageReactionsChanged)
        }
        "type.googleapis.com/tinkle.v1.MessagePinsChanged" => leaf!(MessagePinsChanged),
        "type.googleapis.com/tinkle.v1.ConfigurationChanged" => {
            check_leaf(".tinkle.v1.ConfigurationChanged")?;
            Ok(Notification::ConfigurationChanged)
        }
        CALL_UPDATE_URL => {
            if any.value.len() > 16 * 1024 {
                return Err(SyncError::Malformed("oversize call update".into()));
            }
            Ok(Notification::CallUpdate(Box::new(live_update(&any.value)?)))
        }
        #[cfg(tinkle_async_actions)]
        "type.googleapis.com/tinkle.v1.SendStatusChanged" => {
            hint!(SendStatusChanged, |v: &crate::proto::SendStatusChanged| v
                .revision
                > 0
                && v.idempotency_key != 0
                && matches!(
                    v.target.and_then(|t| t.kind),
                    Some(target::Kind::UserId(1..) | target::Kind::ChatId(1..))
                ))
        }
        #[cfg(tinkle_async_actions)]
        "type.googleapis.com/tinkle.v1.ChatPhotoUpdateChanged" => hint!(
            ChatPhotoUpdateChanged,
            |v: &crate::proto::ChatPhotoUpdateChanged| v.revision > 0
                && v.chat_id > 0
                && v.operation_id > 0
        ),
        #[cfg(tinkle_async_actions)]
        "type.googleapis.com/tinkle.v1.ChannelPhotoUpdateChanged" => hint!(
            ChannelPhotoUpdateChanged,
            |v: &crate::proto::ChannelPhotoUpdateChanged| v.revision > 0
                && v.channel_id > 0
                && session_id(&v.request_id)
        ),
        #[cfg(tinkle_async_actions)]
        "type.googleapis.com/tinkle.v1.ProfilePhotoUpdateChanged" => hint!(
            ProfilePhotoUpdateChanged,
            |v: &crate::proto::ProfilePhotoUpdateChanged| v.revision > 0
                && session_id(&v.request_id)
        ),
        #[cfg(tinkle_async_actions)]
        "type.googleapis.com/tinkle.v1.AssetChangeChanged" => hint!(
            AssetChangeChanged,
            |v: &crate::proto::AssetChangeChanged| v.revision > 0
                && session_id(&v.request_id)
                && v.asset_id.is_none_or(|id| id > 0)
        ),
        #[cfg(tinkle_async_actions)]
        "type.googleapis.com/tinkle.v1.ProfilePhotoRepresentationChanged" => hint!(
            ProfilePhotoRepresentationChanged,
            |v: &crate::proto::ProfilePhotoRepresentationChanged| v.user_id > 0
                && v.photo_id > 0
                && v.main_file_id > 0
                && v.representation_revision > 0
        ),
        #[cfg(tinkle_async_actions)]
        "type.googleapis.com/tinkle.v1.ChatPhotoRepresentationChanged" => hint!(
            ChatPhotoRepresentationChanged,
            |v: &crate::proto::ChatPhotoRepresentationChanged| v.chat_id > 0
                && v.photo_id > 0
                && v.main_file_id > 0
                && v.representation_revision > 0
        ),
        #[cfg(tinkle_async_actions)]
        "type.googleapis.com/tinkle.v1.StickerAssetRepresentationChanged" => hint!(
            StickerAssetRepresentationChanged,
            |v: &crate::proto::StickerAssetRepresentationChanged| v
                .asset
                .as_ref()
                .is_some_and(|a| a.asset_id > 0 && a.asset_version > 0)
                && v.main_file_id > 0
                && v.representation_revision > 0
        ),
        "type.googleapis.com/tinkle.v1.MessageChanged" => {
            check_leaf(".tinkle.v1.MessageChanged")?;
            let value = selectors::decode_marker(&any.value)?;
            let kind = TargetChangeKind::try_from(value.change_kind)
                .map_err(|_| SyncError::InvalidUpdate("invalid message hint kind".into()))?;
            #[cfg(tinkle_async_actions)]
            validate_representation_marker(value.change_kind, value.representation_revision)?;
            if value.message_id <= 0
                || value.body_revision <= 0
                || !matches!(
                    value.target.as_ref().and_then(|t| t.kind.as_ref()),
                    Some(target::Kind::UserId(1..) | target::Kind::ChatId(1..))
                )
                || kind == TargetChangeKind::Unspecified
                || (value.body_invalidated
                    && matches!(kind, TargetChangeKind::Deleted | TargetChangeKind::Revoked))
            {
                return Err(SyncError::InvalidUpdate(
                    "invalid message hint identity".into(),
                ));
            }
            Ok(Notification::MessageChanged(value))
        }
        "type.googleapis.com/tinkle.v1.SessionChanged" => {
            check_leaf(".tinkle.v1.SessionChanged")?;
            let value = crate::proto::SessionChanged::decode(any.value.as_slice())
                .map_err(|_| SyncError::Malformed("invalid SessionChanged".into()))?;
            if !session_id(&value.session_id) {
                return Err(SyncError::InvalidUpdate(
                    "invalid session hint identifier".into(),
                ));
            }
            Ok(Notification::SessionChanged(value))
        }
        url if url.starts_with("type.tinkle.org/syntra/call-updates/")
            || url.starts_with("type.tinkle.org/syntra/dialog-updates/") =>
        {
            Ok(Notification::UnselectedUpdate)
        }
        _ => Ok(Notification::Hint),
    }
}

/// Validate bounded, exact effect identities without a clock or catalog lookup. Runtime admission
/// separately checks the original expiry window. Presentation never changes body/journal evidence.
pub fn valid_reaction_effect(effect: &crate::proto::ReactionEffect) -> bool {
    if effect.actor_id <= 0
        || !session_id(&effect.operation_id)
        || !(1..=8).contains(&effect.reactions.len())
        || !effect.expires_at.as_ref().is_some_and(|t| {
            (0..=253_402_300_799).contains(&t.seconds) && (0..1_000_000_000).contains(&t.nanos)
        })
    {
        return false;
    }
    let mut choices = std::collections::HashSet::new();
    effect.reactions.iter().all(|r| {
        r.custom_emoji_id >= 0
            && !r.emoticon.is_empty()
            && r.emoticon.len() <= 64
            && if r.custom_emoji_id > 0 {
                r.asset_version.is_some_and(|v| v > 0)
                    && choices.insert((r.custom_emoji_id, r.asset_version, ""))
            } else {
                r.asset_version.is_none() && choices.insert((0, None, r.emoticon.as_str()))
            }
    })
}

/// Canonical nonzero neutral session UUID, not an enrollment handle or credential.
pub fn session_id(value: &str) -> bool {
    value.len() == 36
        && value != "00000000-0000-0000-0000-000000000000"
        && value.bytes().enumerate().all(|(i, b)| {
            if matches!(i, 8 | 13 | 18 | 23) {
                b == b'-'
            } else {
                b.is_ascii_digit() || (b'a'..=b'f').contains(&b)
            }
        })
}

/// Whether a `ListMessageChanges` page reports continuation beyond
/// `last_accept_seq`.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum PageMore {
    /// Server confirms a next page exists; continue with `after_accept_seq`
    /// equal to `last_accept_seq`.
    Yes,
    /// Server confirms the caller is caught up to the retained head.
    No,
    /// The page carries no continuation report: unknown, never read as
    /// caught up.
    Unknown,
}

/// A validated `ListMessageChanges` page: changes ordered strictly ascending
/// by `accept_seq`, with the cursor to continue from.
#[derive(Debug, Clone)]
pub struct ValidatedChangesPage {
    pub changes: Vec<TargetChange>,
    pub last_accept_seq: i64,
    pub more: PageMore,
}

/// Validate one `ListMessageChanges` page against the requesting cursor.
///
/// Enforces: every change `accept_seq` is strictly ascending and strictly
/// greater than `after_accept_seq`; `last_accept_seq` never moves backward
/// and covers all returned markers. Filtered pages may advance the stable
/// processed horizon without a marker. Body/metadata changes carry current
/// bodies unless explicitly body-invalidated; removals carry identity only.
/// Invalidation requires a positive nonterminal revision and no body.
/// Continuation always requires progress.
pub fn validate_changes_page(
    after_accept_seq: i64,
    resp: &ListMessageChangesResponse,
) -> Result<ValidatedChangesPage, SyncError> {
    if after_accept_seq < 0 {
        return Err(SyncError::InvalidUpdate(format!(
            "after_accept_seq must be non-negative, got {after_accept_seq}"
        )));
    }
    if resp.last_accept_seq < after_accept_seq {
        return Err(SyncError::InvalidUpdate(format!(
            "last_accept_seq {} below after_accept_seq {after_accept_seq}",
            resp.last_accept_seq
        )));
    }
    if resp.changes.is_empty() {
        let more = match resp.more_available {
            Some(true) if resp.last_accept_seq == after_accept_seq => {
                return Err(SyncError::InvalidUpdate(
                    "empty page must not report more_available".into(),
                ));
            }
            Some(true) => PageMore::Yes,
            Some(false) => PageMore::No,
            None => PageMore::Unknown,
        };
        return Ok(ValidatedChangesPage {
            changes: Vec::new(),
            last_accept_seq: resp.last_accept_seq,
            more,
        });
    }
    let mut prev = after_accept_seq;
    for change in &resp.changes {
        if change.message_id <= 0 || change.message_revision.is_some_and(|v| v <= 0) {
            return Err(SyncError::InvalidUpdate(
                "invalid message identity/revision".into(),
            ));
        }
        if change.accept_seq <= prev {
            return Err(SyncError::InvalidUpdate(format!(
                "changes must ascend strictly above {after_accept_seq}, got {}",
                change.accept_seq
            )));
        }
        prev = change.accept_seq;
        let kind = TargetChangeKind::try_from(change.kind).map_err(|_| {
            SyncError::InvalidUpdate(format!("unknown target change kind {}", change.kind))
        })?;
        #[cfg(tinkle_async_actions)]
        validate_representation_marker(change.kind, change.representation_revision)?;
        let kind = semantic_change_kind(kind);
        if change.body_invalidated {
            if change.message.is_some()
                || change.message_revision.is_none()
                || matches!(
                    kind,
                    TargetChangeKind::Deleted
                        | TargetChangeKind::Revoked
                        | TargetChangeKind::Unspecified
                )
            {
                return Err(SyncError::InvalidUpdate(
                    "body invalidation requires a versioned body-free nonterminal identity".into(),
                ));
            }
            continue;
        }
        match kind {
            TargetChangeKind::Edited
            | TargetChangeKind::Pin
            | TargetChangeKind::Reaction
            | TargetChangeKind::Poll
            | TargetChangeKind::Ack => match &change.message {
                None => {
                    return Err(SyncError::InvalidUpdate(format!(
                        "edited change for message {} must carry the current body",
                        change.message_id
                    )));
                }
                Some(body) if body.message_id != change.message_id => {
                    return Err(SyncError::InvalidUpdate(format!(
                        "edited body id {} must match change {}",
                        body.message_id, change.message_id
                    )));
                }
                Some(body) => {
                    if body.body_revision.is_some_and(|v| v <= 0)
                        || matches!((change.message_revision,body.body_revision),(Some(event),Some(body)) if body<event)
                    {
                        return Err(SyncError::InvalidUpdate(
                            "hydrated body revision predates its marker".into(),
                        ));
                    }
                }
            },
            TargetChangeKind::Deleted | TargetChangeKind::Revoked => {
                if change.message.is_some() {
                    return Err(SyncError::InvalidUpdate(format!(
                        "deleted/revoked change for message {} must not carry a body",
                        change.message_id
                    )));
                }
            }
            _ => {
                return Err(SyncError::InvalidUpdate(format!(
                    "change for message {} has unspecified kind",
                    change.message_id
                )));
            }
        }
    }
    if resp.last_accept_seq < prev {
        return Err(SyncError::InvalidUpdate(format!(
            "last_accept_seq {} must cover last change accept_seq {prev}",
            resp.last_accept_seq
        )));
    }
    let more = match resp.more_available {
        Some(true) => PageMore::Yes,
        Some(false) => PageMore::No,
        None => PageMore::Unknown,
    };
    Ok(ValidatedChangesPage {
        changes: resp.changes.clone(),
        last_accept_seq: resp.last_accept_seq,
        more,
    })
}

/// Ordering of a message `accept_seq` token against the applied one.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum AcceptSeqDecision {
    /// The fetched token is strictly newer than the applied one.
    Newer,
    /// The fetched token is strictly below the applied one.
    DuplicateOrStale,
    /// No ranking from tokens alone: either side is absent, or the tokens
    /// tie (stable across edits). Callers fall back to `edit_date`
    /// (`fresher_body`); absent tokens never vote on dedup.
    UnknownOrder,
}

/// Rank message acceptance positions within one conversation. This does not rank copies of
/// the same body: use `fresher_body` for revisions/date fallback, regardless of these tokens.
pub fn accept_seq_decision(applied: Option<i64>, got: Option<i64>) -> AcceptSeqDecision {
    match (applied, got) {
        (_, None) => AcceptSeqDecision::UnknownOrder,
        (None, Some(_)) => AcceptSeqDecision::UnknownOrder,
        (Some(a), Some(g)) => {
            if g > a {
                AcceptSeqDecision::Newer
            } else if g == a {
                AcceptSeqDecision::UnknownOrder
            } else {
                AcceptSeqDecision::DuplicateOrStale
            }
        }
    }
}

/// Split message IDs into request batches of at most
/// [`MAX_MESSAGE_IDS_PER_REQUEST`], preserving order.
pub fn chunk_message_ids(ids: &[i64]) -> Vec<Vec<i64>> {
    ids.chunks(MAX_MESSAGE_IDS_PER_REQUEST)
        .map(|chunk| chunk.to_vec())
        .collect()
}

/// Whether body `b` is fresher than body `a` for the same message ID: keep
/// the strictly greater body revision when both report it, otherwise the later
/// edit_date. Equal revisions/dates never replace a cached copy.
/// In v2, true means `b` itself is safe to install without losing either clock. Use
/// `representations::merge_message` for a hybrid body; merge errors never authorize replacement.
pub fn fresher_body(a: &TinkleMessage, b: &TinkleMessage) -> bool {
    #[cfg(tinkle_async_actions)]
    {
        crate::representations::merge_message(a, b).is_ok_and(|merged| merged == *b && merged != *a)
    }
    #[cfg(not(tinkle_async_actions))]
    {
        if let (Some(a), Some(b)) = (a.body_revision, b.body_revision) {
            return a > 0 && b > a;
        }
        match (&a.edit_date, &b.edit_date) {
            (_, None) => false,
            (None, Some(_)) => true,
            (Some(x), Some(y)) => (y.seconds, y.nanos) > (x.seconds, x.nanos),
        }
    }
}

/// Representation changes hydrate through the existing body path, without inventing edit dates.
pub fn semantic_change_kind(kind: TargetChangeKind) -> TargetChangeKind {
    #[cfg(tinkle_async_actions)]
    if kind == TargetChangeKind::Representation {
        return TargetChangeKind::Edited;
    }
    kind
}

/// Only representation markers may report a positive independent representation revision.
#[cfg(tinkle_async_actions)]
fn validate_representation_marker(kind: i32, revision: Option<u64>) -> Result<(), SyncError> {
    if (kind == TargetChangeKind::Representation as i32) != revision.is_some()
        || revision == Some(0)
    {
        return Err(SyncError::InvalidUpdate(
            "invalid representation marker".into(),
        ));
    }
    Ok(())
}

/// Canonical storage key for a conversation target.
pub fn target_key_for(kind: &target::Kind) -> String {
    match kind {
        target::Kind::UserId(id) => format!("target:user:{id}"),
        target::Kind::ChatId(id) => format!("target:room:{id}"),
    }
}

/// Build a `Target` from a kind name and ID. Accepts `"user"` for direct
/// messages and `"room"`/`"chat"` for group conversations; IDs must be
/// positive.
pub fn target_from_parts(kind_str: &str, id: i64) -> Result<Target, SyncError> {
    if id <= 0 {
        return Err(SyncError::InvalidUpdate(format!(
            "target id must be positive, got {id}"
        )));
    }
    let kind = match kind_str {
        "user" => target::Kind::UserId(id),
        "room" | "chat" => target::Kind::ChatId(id),
        other => {
            return Err(SyncError::InvalidUpdate(format!(
                "unknown target kind '{other}'"
            )));
        }
    };
    Ok(Target { kind: Some(kind) })
}
