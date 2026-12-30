//! Consumer recovery obligations, independent of live notification handling.
use crate::proto::update::Change;

/// The handling required for a change, not authority to disclose or apply it.
/// Even a replayable variant still needs selector and domain validation.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum RecipientPolicy {
    Project,
    Reread,
    Receipt,
    Withdraw,
    Quarantine,
    LiveOnly,
    Restricted,
}

/// Exhaustive so that a new schema case cannot silently become replayable.
pub fn recipient_policy(change: &Change) -> RecipientPolicy {
    use Change::*;
    use RecipientPolicy::*;
    match change {
        TypingChanged(_) | RoomOnlineCountChanged(_) | CallSignalsAvailable(_) => LiveOnly,
        WorkforceUserInfoChanged(_) | CallConnectionRefreshRequired(_) => Restricted,
        ConversationAccessChanged(_) => Quarantine,
        MessageAccepted(_) => Receipt,
        ChatRemoved(_) | GroupCallAccessChanged(_) | DailyRemoved(_) | PostRemoved(_) => Withdraw,
        MessageAdded(_)
        | MessageEdited(_)
        | MessagesRemoved(_)
        | MessageReactionsChanged(_)
        | PollChanged(_)
        | DailyChanged(_)
        | DailySeenChanged(_)
        | PostChanged(_) => Project,
        HistoryChanged(_)
        | MessagePinsChanged(_)
        | ThreadChanged(_)
        | ScheduledMessagesChanged(_)
        | RecentReactionsChanged(_)
        | MessageChanged(_)
        | SendStatusChanged(_)
        | DialogChanged(_)
        | DialogRemoved(_)
        | ReadStateChanged(_)
        | DraftChanged(_)
        | UnreadMentionsChanged(_)
        | UnreadReactionsChanged(_)
        | ChatAdded(_)
        | ChatChanged(_)
        | ChatMembersChanged(_)
        | ChatMemberPermissionsChanged(_)
        | ChatSettingsChanged(_)
        | JoinRequestsChanged(_)
        | UserChanged(_)
        | ContactsChanged(_)
        | PeerBlockChanged(_)
        | PrivacyChanged(_)
        | NotificationSettingsChanged(_)
        | ContentSettingsChanged(_)
        | ProfilePhotosChanged(_)
        | SessionChanged(_)
        | InstalledPacksChanged(_)
        | StickerPackChanged(_)
        | StickerAssetChanged(_)
        | RecentStickersChanged(_)
        | FavoriteStickersChanged(_)
        | ChatPhotoUpdateChanged(_)
        | ChannelPhotoUpdateChanged(_)
        | ProfilePhotoUpdateChanged(_)
        | AssetChangeChanged(_)
        | ChatPhotoRepresentationChanged(_)
        | ProfilePhotoRepresentationChanged(_)
        | StickerAssetRepresentationChanged(_)
        | BotCommandsChanged(_)
        | BotLaunchTargetChanged(_)
        | BotChanged(_)
        | BotPermissionsChanged(_)
        | ConfigurationChanged(_)
        | ReconciliationRequired(_)
        | CallChanged(_)
        | GroupCallChanged(_)
        | GroupCallParticipantsChanged(_)
        | GroupCallInvitationChanged(_)
        | GroupCallStartReminderChanged(_)
        | CallPresentationChanged(_)
        | CallHistoryChanged(_)
        | DailyAvailabilityChanged(_)
        | PostLikesChanged(_)
        | PaymentChanged(_)
        | RefundChanged(_)
        | MyEntitlementsChanged(_)
        | MyBoostsChanged(_)
        | BoostStatusChanged(_) => Reread,
    }
}
