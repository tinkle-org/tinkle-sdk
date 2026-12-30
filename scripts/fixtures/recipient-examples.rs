// Pure data for isolated pages, not a sequence of events. The runner supplies
// the existing engagement, call and publication constructors in this module.
pub(super) const ROOM: &str = "target:room:7";
pub(super) const UUID: &str = "11111111-2222-4333-8444-555555555555";

pub(super) fn example(tag: u32) -> Change {
    macro_rules! hint {
        ($name:ident { $($fields:tt)* }) => {
            Change::$name(p::$name { $($fields)* })
        };
    }
    let target = Some(parse_target_key(ROOM).unwrap());
    let room = Some(p::RoomQueryTarget {
        room: Some(p::room_query_target::Room::ChatId(7)),
    });
    match tag {
        1 => hint!(MessageAdded { message: Some(body(1, 1)) }),
        2 => hint!(MessageEdited { message: Some(body(1, 2)) }),
        3 => hint!(MessagesRemoved {
            target,
            removals: vec![p::MessageRemoval {
                message_id: 1, scope: 1, message_revision: Some(2),
            }],
        }),
        4 => hint!(HistoryChanged { target }),
        5 => hint!(MessageAccepted { target, idempotency_key: 9, message_id: 1 }),
        6 => hint!(MessagePinsChanged { target, thread_root_id: None, message_ids: vec![1] }),
        7 => hint!(MessageReactionsChanged { message: Some(reacted(2)) }),
        8 => hint!(PollChanged { message: Some(poll_body(2, false, &[0], false)) }),
        9 => hint!(ThreadChanged { target, thread_root_id: 1 }),
        10 => hint!(ScheduledMessagesChanged { target, message_ids: vec![1] }),
        11 => hint!(RecentReactionsChanged {}),
        12 => hint!(MessageChanged {
            target, message_id: 1, body_revision: 2,
            change_kind: p::TargetChangeKind::Edited as i32,
            ..Default::default()
        }),
        13 => hint!(SendStatusChanged { target, idempotency_key: 9, revision: 2 }),
        14 => hint!(DialogChanged { target }),
        15 => hint!(DialogRemoved { target }),
        16 => hint!(ReadStateChanged {
            target, scope: p::ReadScope::Inbox as i32, max_message_id: 1,
            ..Default::default()
        }),
        17 => hint!(DraftChanged { target, draft_dialog_id: 8, draft_revision: 2, draft: None }),
        18 => hint!(UnreadMentionsChanged { target, thread_root_id: None }),
        19 => hint!(UnreadReactionsChanged { target, thread_root_id: None }),
        20 => hint!(ChatAdded {
            chat: Some(p::Chat {
                chat_id: 7, chat_type: p::ChatType::Group as i32, ..Default::default()
            }),
        }),
        21 => hint!(ChatChanged { chat_id: 7 }),
        22 => hint!(ChatRemoved { chat_id: 7 }),
        23 => hint!(ChatMembersChanged { chat_id: 7, user_ids: vec![8] }),
        24 => hint!(ChatMemberPermissionsChanged { chat_id: 7, user_id: 8 }),
        25 => hint!(ChatSettingsChanged { chat_id: 7 }),
        26 => hint!(JoinRequestsChanged { chat_id: 7 }),
        27 => hint!(ConversationAccessChanged { target }),
        28 => hint!(UserChanged { user_id: 42 }),
        29 => hint!(ContactsChanged {}),
        30 => hint!(PeerBlockChanged { user_id: 8, blocked: true }),
        31 => hint!(PrivacyChanged { kind: 2 }),
        32 => hint!(NotificationSettingsChanged { scopes: vec![1, 3] }),
        33 => hint!(ContentSettingsChanged {}),
        34 => hint!(ProfilePhotosChanged { user_id: 42 }),
        35 => hint!(SessionChanged { session_id: UUID.into() }),
        36 => hint!(InstalledPacksChanged { kind: 1 }),
        37 => hint!(StickerPackChanged { pack_id: 8, pack_revision: Some(2) }),
        38 => hint!(StickerAssetChanged { asset_id: 9, asset_version: Some(2) }),
        39 => hint!(RecentStickersChanged {}),
        40 => hint!(FavoriteStickersChanged {}),
        41 => hint!(ChatPhotoUpdateChanged { chat_id: 7, operation_id: 8, revision: 2 }),
        42 => hint!(ChannelPhotoUpdateChanged { channel_id: 7, request_id: UUID.into(), revision: 2 }),
        43 => hint!(ProfilePhotoUpdateChanged { request_id: UUID.into(), revision: 2 }),
        44 => hint!(AssetChangeChanged { request_id: UUID.into(), asset_id: Some(9), revision: 2 }),
        45 => hint!(ChatPhotoRepresentationChanged {
            chat_id: 7, photo_id: 8, main_file_id: 10, representation_revision: 2,
        }),
        46 => hint!(ProfilePhotoRepresentationChanged {
            user_id: 42, photo_id: 8, main_file_id: 10, representation_revision: 2,
        }),
        47 => hint!(StickerAssetRepresentationChanged {
            asset: Some(p::AssetReference { asset_id: 9, asset_version: 3 }),
            main_file_id: 10, representation_revision: 2,
        }),
        48 => hint!(BotCommandsChanged {
            bot_id: 8,
            scope: Some(p::BotCommandScope {
                scope: Some(p::bot_command_scope::Scope::Fallback(Default::default())),
            }),
            language_tag: "en".into(),
        }),
        49 => hint!(BotLaunchTargetChanged { bot_id: 8, user_id: 42 }),
        50 => hint!(BotChanged { bot_id: 8, language_tag: Some("en".into()) }),
        51 => hint!(BotPermissionsChanged { bot_id: 8 }),
        52 => hint!(TypingChanged {
            target, actor_id: 8, action: p::TypingAction::Typing as i32,
            expires_at: at(105), thread_root_id: None,
        }),
        53 => hint!(RoomOnlineCountChanged {
            target: room, sample: Some(p::RoomOnlineCountSample { count: 2, sampled_at: at(100) }),
        }),
        54 => hint!(ConfigurationChanged {}),
        55 => hint!(WorkforceUserInfoChanged { user_id: 8 }),
        56 => hint!(ReconciliationRequired {}),
        57 => hint!(CallChanged { call: Some(direct()) }),
        58 => hint!(CallSignalsAvailable { call_id: 7, generation: 2 }),
        59 => hint!(CallConnectionRefreshRequired { call_id: 7, generation: 2 }),
        60 => hint!(GroupCallChanged { group_call: Some(group()) }),
        61 => hint!(GroupCallParticipantsChanged { group_call_id: 7, participants_revision: 21 }),
        62 => hint!(GroupCallInvitationChanged { invitation: Some(invite()) }),
        63 => hint!(GroupCallStartReminderChanged { group_call_id: 7, revision: 2 }),
        64 => hint!(CallPresentationChanged {
            call: Some(p::CallReference { kind: Some(p::call_reference::Kind::GroupCallId(7)) }),
            revision: 2,
        }),
        65 => hint!(CallHistoryChanged {}),
        66 => hint!(GroupCallAccessChanged { group_call_id: 7 }),
        67 => daily(1_700_000_000, 2).change.unwrap(),
        68 => hint!(DailyRemoved { daily_id: 7, revision: 3 }),
        69 => hint!(DailyAvailabilityChanged { user_id: 8 }),
        70 => hint!(DailySeenChanged { daily_id: 7 }),
        71 => hint!(PostChanged { post: Some(viewed(2)) }),
        72 => hint!(PostRemoved { post_id: 7, revision: 3 }),
        73 => hint!(PostLikesChanged { post_id: 7 }),
        74 => hint!(PaymentChanged { payment_id: "payment".into(), revision: 2 }),
        75 => hint!(RefundChanged { refund_id: "refund".into(), revision: 2 }),
        76 => hint!(MyEntitlementsChanged { revision: 2 }),
        77 => hint!(MyBoostsChanged { revision: 2 }),
        78 => hint!(BoostStatusChanged { target: room, revision: 2 }),
        _ => unreachable!(),
    }
}
