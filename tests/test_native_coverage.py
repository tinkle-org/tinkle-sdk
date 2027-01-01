"""Exercise the native source join without requiring either mobile toolchain."""

import os
from pathlib import Path
import runpy
import unittest
from unittest.mock import patch

ROOT = Path(__file__).resolve().parents[1]
audit = runpy.run_path(str(ROOT / 'scripts/native-coverage.py'))
graph = audit['GRAPH']

SWIFT = '''public protocol ChatProtocol: AnyObject, Sendable {
    func load(action: Command) async throws  -> [Page?]
}
open func load(action: Command)async throws  -> [Page?] {
    uniffi_tinkle_sdk_ffi_fn_method_chat_load()
    errorHandler: FfiConverterTypeReadError_lift
}
public struct Page {
    public var payload: Data?
    public var next: Page?
}
public enum Command {
    case load
    case send(values: [Page]
    )
}
public
enum ReadError: Swift.Error {
    case Client(error: Detail)
}
public struct Detail {
    public var diagnostic: String
}
'''
KOTLIN = '''public interface ChatInterface {
    suspend fun `load`(`action`: Command): List<Page?>
}
override suspend fun `load`(`action`: Command): List<Page?> {
    UniffiLib.uniffi_tinkle_sdk_ffi_fn_method_chat_load()
    ReadException.ErrorHandler,
}
data class Page (var `payload`: kotlin.ByteArray?, var `next`: Page?)
sealed class Command {
    object Load : Command()
    data class Send(val `values`: List<Page>) : Command()
}
sealed class ReadException: kotlin.Exception() {
    class Client(val `error`: Detail) : ReadException()
}
data class Detail (var `diagnostic`: kotlin.String)
'''


class NativeCoverageTests(unittest.TestCase):
    def test_archived_exports_are_exact_and_preserve_selected_cases(self):
        archived = audit['archived_path']
        for current, original in [
            ('sendAlbum', 'composerSendAlbum'), ('sendSticker', 'composerSendSticker'),
            ('queryAttachment', 'composerQueryAttachment'), ('cancelAttachment', 'composerCancelAttachment'),
            ('sendMedia', 'composerSendMedia'), ('retryAttachment:Media', 'composerRetryAttachment:Media'),
            ('GroupManagement.confirm:ConfirmCancel', 'GroupManagementView.confirm:ConfirmCancel'),
            ('sendMediaPreview', 'sendMediaPreview'), ('Chat.sendAlbum', 'Chat.sendAlbum'),
        ]:
            self.assertEqual(archived(current), original)
        graph = {'records': {}, 'handles': [], 'enums': {'Lane': {'media': {}}}, 'operations': {
            'TinkleClient.composerRetryAttachment': {'inputs': {'lane': 'Lane'}, 'result': None, 'error': None},
        }}
        key = 'Messages/SendAlbum'
        row = {'mixed_path': archived(audit['MIXED'][key]), 'mixed_surface': {'bytes': ['sources[]']}}
        audit['review_mixed'](graph, key, row)
        self.assertEqual(row['retry_only'], 'composerRetryAttachment:Media')
        self.assertEqual(row['retry_surface']['selected'], {'lane': 'media'})

    def test_current_source_candidates_are_not_the_historical_pair(self):
        ledger = audit['SDK']['check']()
        result = audit['source_audit'](ledger)
        paths = result['candidates']
        self.assertEqual((result['mobile'], result['managed'], result['local'], result['compatibility_only']), (179, 90, 1, 0))
        self.assertEqual(result['local_query'], 'Messages/Search')
        self.assertFalse(result['ledger_joined'])
        self.assertEqual(result['compatibility_execution'], {})
        self.assertEqual((result['typed'], result['encoded_alternatives'], result['typed_with_encoded'], result['mixed_only']),
                          (179, 12, 12, 0))
        self.assertEqual(result['encoded_reads'], {'Messages/GetDialogs': 'loadDialogs', 'Messages/GetHistory': 'loadHistory',
                                                  'Messages/GetMessages': 'getMessages'})
        self.assertNotIn('checksums', result)
        self.assertNotIn('graph', result)
        base = {f'{s}/{m}': path for s, group in audit['BASE_CANDIDATES'].items() for m, path in group.items()}
        self.assertEqual((len(base), len(paths), len(audit['MIXED'])), (81, 179, 15))
        self.assertTrue(audit['MIXED'].keys() <= base.keys())
        self.assertEqual(base.pop('Messages/GetDialogs'), 'loadChats')
        self.assertEqual(base.pop('Messages/GetHistory'), 'Chat.loadMessages')
        self.assertEqual(base.pop('Messages/GetMessages'), 'Chat.lookupMessages')
        self.assertEqual(base.pop('Messages/GetRecentReactions'), 'loadRecentReactions')
        self.assertEqual(base.pop('Boosts/ApplyBoosts'), 'changeBoostAssignment')
        for key in ('Account/GetContentSettings', 'Account/GetSessions', 'Calls/ListActiveCalls',
                    'Contacts/GetContacts', 'Contacts/GetSaved', 'Contacts/GetBlocked',
                    'Users/GetUsers', 'Users/GetUserComplete'):
            self.assertIn(key, result['workers'])
            self.assertTrue(base.pop(key))
            self.assertNotIn(key, paths)
        self.assertEqual(paths['Messages/SendAlbum'], 'sendAlbum')
        self.assertEqual(paths['Calls/CreateGroupCall'], 'GroupManagement.confirm:Create')
        self.assertEqual(paths, {**base,
            'Account/SetContentSetting': 'changeSensitiveContent', 'Account/GetProfilePhotos': 'openMedia:ProfilePhoto',
            'Account/RegisterPush': 'updateApns', 'Account/UnregisterPush': 'updateApns',
            'Calls/StartCall': 'dialDirectCall', 'Calls/AcceptCall': 'acceptDirectCall',
            'Calls/DeclineCall': 'declineDirectCall', 'Calls/CancelCall': 'cancelDirectCall',
            'Calls/EndCall': 'hangUpDirectCall',
            'Analytics/GetAnalyticsAccess': 'requestAnalyticsAccess',
            'Analytics/GetAnalyticsSeries': 'requestAnalyticsSeries',
            'Analytics/GetGroupStats': 'requestAnalyticsSummary:Group',
            'Analytics/GetChannelStats': 'requestAnalyticsSummary:Channel',
            'Analytics/GetMessageStats': 'requestAnalyticsSummary:Message',
            'Analytics/GetPollStats': 'requestAnalyticsSummary:Poll',
            'Analytics/GetDailyStats': 'requestAnalyticsSummary:Daily',
            'Analytics/GetPostStats': 'requestAnalyticsSummary:Post',
            'Calls/DeleteCallHistory': 'removeCallEntry', 'Calls/SetCallRating': 'rateCall',
            'Calls/SubmitCallDiagnostics': 'shareCallQuality',
            'Calls/SetGroupCallStartReminder': 'setRoomCallReminder',
            'Calls/DeclineGroupCallInvitation': 'declineRoomInvitation',
            'Calls/SetGroupCallTitle': 'setRoomCallTitle', 'Calls/UpdateGroupCallSettings': 'setRoomCallSettings',
            'Calls/SetGroupCallMediaState': 'GroupMembershipEndpoint.reportMedia',
            'Calls/SetGroupCallParticipantRole': 'GroupMembershipEndpoint.changeParticipant:Role',
            'Calls/SetGroupCallParticipantRestrictions': 'GroupMembershipEndpoint.changeParticipant:Restrictions',
            'Calls/SetGroupCallHandRaised': 'GroupMembershipEndpoint.changeParticipant:Hand',
            'Calls/RemoveGroupCallParticipant': 'GroupMembershipEndpoint.changeParticipant:Remove',
            'Calls/StartCallPresentation': 'GroupMembershipEndpoint.startPresentation',
            'Calls/StopCallPresentation': 'GroupMembershipEndpoint.stopPresentation',
            'Payments/GetInvoice': 'lookupInvoice', 'Payments/CreateInvoice': 'reservePremium',
            'Payments/ClaimStoreCheckout': 'buyPremium', 'Payments/GetPayment': 'restorePremium:Recover',
            'Payments/GetPaymentReceipt': 'reviewRefund', 'Payments/GetRefund': 'reviewRefund:Lookup',
            'Payments/CreateRefund': 'confirmRefund',
            'Files/GetFileInfo': 'openMedia', 'Files/DownloadPart': 'openMedia',
            'Files/GetUploadStatus': 'checkFileUpload', 'Files/AbortUpload': 'abortFileUpload',
            'Social/GetDaily': 'openMedia:Daily', 'Social/GetPost': 'openMedia:Post',
            'Stickers/GetStickerAssets': 'Chat.sendSticker',
            'Stickers/GetPack': 'requestStickerPack', 'Stickers/GetPackByShortName': 'requestStickerPackByShortName',
            'Stickers/SearchPacks': 'requestStickerPackSearch',
            'Stickers/InstallPack': 'installStickerPack', 'Stickers/UninstallPack': 'uninstallStickerPack',
            'Stickers/ReorderPacks': 'reorderStickerPacks', 'Stickers/ToggleFavoriteSticker': 'setStickerFavorite',
            'Stickers/ClearRecentStickers': 'clearRecentStickers', 'Stickers/DeleteStickerAsset': 'deleteStickerAsset',
            'Stickers/CreatePack': 'createStickerPack', 'Stickers/UpdatePack': 'renameStickerPack',
            'Stickers/DeletePack': 'deleteStickerPack', 'Stickers/AddPackAsset': 'addStickerToPack',
            'Stickers/RemovePackAsset': 'removeStickerFromPack', 'Stickers/ReorderPackAssets': 'reorderPackStickers',
            'Stickers/PublishPack': 'publishStickerPack', 'Stickers/UnpublishPack': 'unpublishStickerPack',
            'Account/GetProfilePhotoUpdate': 'ProfilePhotoIntent.check',
            'Account/CancelProfilePhotoUpdate': 'ProfilePhotoIntent.cancel',
            'Channels/GetPhotoUpdate': 'VisualJobIntent.check:Channel',
            'Channels/CancelPhotoUpdate': 'VisualJobIntent.cancel:Channel',
            'Stickers/GetAssetChange': 'VisualJobIntent.check:UpdateSticker',
            'Stickers/CancelAssetChange': 'VisualJobIntent.cancel:UpdateSticker',
            'Messages/GetChatPhotoUpdate': 'VisualJobIntent.check:Room',
            'Messages/CancelChatPhotoUpdate': 'VisualJobIntent.cancel:Room',
            'Messages/GetScheduledMessages': 'scheduleLookup', 'Messages/CancelScheduledMessages': 'scheduleCancel',
            'Boosts/ListBoosts': 'Chat.requestBoostContributors',
            'Boosts/ApplyBoosts': 'submitBoostAssignment',
            'Boosts/GetUserBoosts': 'Chat.requestBoostLookup',
            'Messages/GetMessages': 'wakePush',
            'Messages/SetDialogPin': 'ownDialog:Pin', 'Messages/MoveDialogToSpace': 'ownDialog:MoveToSpace',
            'Messages/EditMessage': 'Chat.editMessage', 'Messages/DeleteMessages': 'Chat.deleteMessages',
            'Messages/SetMessagePin': 'Chat.setMessagePin', 'Messages/UnpinAllMessages': 'Chat.clearSharedPins',
            'Messages/SendVote': 'Chat.votePoll', 'Messages/ClosePoll': 'Chat.closePoll',
            'Messages/SetTyping': 'Chat.sendActivity',
            'Channels/ReadChannelHistory': 'Chat.readChannelThrough',
            'Channels/DeleteChannelMessages': 'Chat.deleteChannelMessages',
            'Channels/DeleteChannelHistory': 'Chat.clearChannelHistory',
            'Channels/CreateChannel': 'createChannel', 'Channels/JoinChannel': 'joinChannel',
            'Channels/EditAdmin': 'Chat.setChannelAdmin', 'Channels/EditBanned': 'Chat.setChannelRestrictions',
            'Channels/EditTitle': 'Chat.renameRoom', 'Channels/LeaveChannel': 'Chat.leaveChannel',
            'Channels/DeleteChannel': 'Chat.deleteChannel', 'Channels/InviteToChannel': 'Chat.inviteToChannel',
            'Channels/ToggleParticipantsHidden': 'Chat.setParticipantsHidden',
            'Channels/TogglePreHistoryHidden': 'Chat.setPreHistoryHidden',
            'Channels/ToggleJoinRequest': 'Chat.setJoinApproval', 'Channels/ToggleSlowMode': 'Chat.setSlowMode',
            'Channels/HideJoinRequest': 'Chat.reviewJoinRequest', 'Channels/HideAllJoinRequests': 'Chat.reviewAllJoinRequests',
            'Channels/DeleteParticipantHistory': 'Chat.deleteParticipantHistory',
            'Channels/CheckUsername': 'Chat.checkChannelUsername',
            'Messages/EditChatTitle': 'Chat.renameRoom', 'Messages/UpdateChatDescription': 'Chat.setGroupDescription',
            'Messages/EditChatAdmin': 'Chat.setGroupAdmin', 'Messages/EditChatRestrictedScopes': 'Chat.setGroupRestrictions',
            'Messages/AddChatParticipant': 'Chat.addGroupMember', 'Messages/RemoveChatParticipant': 'Chat.removeGroupMember',
            'Messages/SetHistoryTTL': 'Chat.setHistoryTtl',
            'Bots/SetCommands': 'setBotCommands', 'Bots/ClearCommands': 'clearBotCommands',
            'Bots/SetLaunchTarget': 'setBotLaunchTarget', 'Bots/UpdateBotProfile': 'editBotProfile',
            'Bots/SetRequestedGroupScopes': 'setBotGroupRights', 'Bots/SetRequestedBroadcastScopes': 'setBotBroadcastRights',
            'Bots/SetUsernameActive': 'setBotUsernameActive', 'Bots/SetUsernameOrder': 'setBotUsernameOrder',
            'Bots/AllowMessagesFrom': 'allowBotMessages',
        })
        self.assertEqual(result['chat_exports'], {
            'publication': 'submitPublicationDraft',
            'analytics': ['localAnalytics', 'requestAnalyticsAccess', 'requestAnalyticsSummary',
                          'requestAnalyticsSeries', 'resumeAnalyticsSeries'],
            'transfers': 'subscribeTransfers', 'media': 'openMedia', 'schedule': 'scheduleInspect',
            'visual_job': 'VisualJobIntent.check', 'authored': 'Chat.localAuthoredSend', 'attachments': 'Chat.localAttachment',
            'direct_messages': ['startDirectMessageRecovery', 'subscribeDirectMessageRecovery', 'acceptDirectMessageGap'],
            'thread_command': 'MessageThread.sendActivity', 'local_lookup': 'Chat.localMessagesById',
            'observers': ['Chat.observeActivity', 'MessageThread.observeActivity', 'Chat.observeOnlineCount'],
            'scope_test': 'src/chats/channel.rs::channel_history_scopes_are_distinct_and_round_trip',
            'delivery_test': 'src/chats/activity.rs::activity_delivery_checks_accept_owned_snapshots_synchronously',
            'delivery_checks': ['ChatActivitySubscription.isCurrent', 'ChatOnlineCountSubscription.isCurrent'],
            'local_search': 'searchLocalMessages', 'local_thread': 'MessageThread.localMessages', 'recents': 'localRecentReactions',
            'boost_policy': 'localBoostPolicy',
            'sticker_library': 'localStickerLibrary',
            'sticker_pack_pages': 'localStickerPacks',
            'call_lists': 'localCallLists',
            'call_page': 'localCallPage', 'call_summary': 'Chat.localCallSummary', 'quality_available': 'hasCallQuality',
            'room_calls': ['localRoomCalls', 'localCallInvitations', 'localJoinedRoom'],
            'daily_tray': 'localDailyTray',
            'billing_summary': 'localBillingSummary',
            'boost_inventory': 'localBoostInventory',
            'boost_change': 'localBoostChange',
            'boost_status': 'Chat.localBoostStatus',
            'boost_contributors': 'Chat.localBoostContributors',
            'rooms': ['Chat.localRoomDetails', 'Chat.localRoomMember', 'Chat.localRoomMembers', 'Chat.localJoinRequests'],
            'bot_settings': ['localOwnedBots', 'localBotSettings', 'requestBotSettings'],
        })
        self.assertNotIn('Channels/GetChannelMessages', paths)
        self.assertNotIn('Messages/GetRoomOnlineCount', paths)
        self.assertNotIn('Messages/ListMessageChanges', paths)
        with patch.dict(ledger['rpcs']['/tinkle.v1.MessagesService/ListMessageChanges'], application='open'):
            with self.assertRaisesRegex(ValueError, 'managed journal trigger'):
                audit['source_audit'](ledger)
        with patch.dict(audit['CANDIDATES']['Analytics'], GetPollStats='requestAnalyticsSummary:Message'):
            with self.assertRaisesRegex(ValueError, 'wrong report delegate: GetPollStats'):
                audit['source_audit'](ledger)
        with patch.dict(audit['CANDIDATES']['Payments'], ClaimStoreCheckout='restorePremium'):
            with self.assertRaisesRegex(ValueError, 'wrong billing workflow: Payments/ClaimStoreCheckout'):
                audit['source_audit'](ledger)
        self.assertEqual(audit['MIXED'].keys() - paths.keys(),
                         {'Messages/GetHistory', 'Messages/GetDialogs', 'Calls/ListActiveCalls'})
        self.assertEqual(result['workers']['Calls/ListActiveCalls'], 'updates/calls/lists::display_lists')
        for field in ('wake_test', 'local_media_test'):
            with patch.dict(ledger['rpcs']['/tinkle.v1.MessagesService/GetMessages'], {field: None}):
                with self.assertRaisesRegex(ValueError, 'independent wake and viewer'):
                    audit['source_audit'](ledger)
        for key in paths:
            self.assertIn('/tinkle.v1.' + key.replace('/', 'Service/'), ledger['rpcs'])
        for method in ('GetUnreadMentions', 'GetUnreadReactions', 'BatchGetMessageReactions',
                       'ListMessageReactions', 'GetPollVotes', 'GetPollResults', 'ListThreadMessages'):
            self.assertNotIn('Messages/' + method, paths)

        read = Path.read_text
        for file, old in [('own_dialog', 'Command::MoveToSpace { space_id }'),
                          ('publications', 'audience: input.audience.into()'),
                          ('publications/tests/connected', 'assert_eq!(call.payload, original.payload)'),
                          ('mobile_push', '.mobile_open(owner, &hint.0, &Platform(platform))'),
                          ('client', '.load_dialogs_network_only(req)'), ('client', '.load_history(req)'),
                          ('client', '.get_messages(target, message_ids)'),
                          ('client', 'self.inner.reconcile_now()'),
                          ('own_dialog', 'OwnDialogAction::Pin { pinned }'),
                          ('chats/mutations', 'pub async fn edit_message('),
                          ('chats/mutations', '.clear_shared_pins(token(control)?)'),
                          ('chats/engagement', '.vote_poll(message_id, handles)'),
                          ('chats/mutations', 'mod channel;'), ('chats', 'pub mod activity;'),
                          ('chats/channel', 'ForEveryone,'), ('chats/channel', 'assert_eq!(lifted, scope)'),
                          ('chats/channel', 'self.inner.read_channel_through(message_id)'),
                          ('chats/channel', 'delete_channel_messages(message_ids, token(control)?)'),
                          ('chats/channel', 'clear_channel_history(max_id, scope, token(control)?)'),
                          ('preferences', '.local_privacy_preference(owner, topic.into())'),
                          ('preferences', '.local_notification_preference(owner, category.into())'),
                          ('preferences', '.local_sensitive_content(owner)'),
                          ('preferences', '.local_session_summaries(owner)'),
                          ('preferences', '.change_sensitive_content(owner, desired)'),
                          ('account', '.subscribe_session_state()'),
                          ('directory', '.local_contacts(owner, text, offset, limit)'),
                          ('directory', '.local_saved_contacts(owner, text, offset, limit)'),
                          ('directory', '.local_blocked_peers(owner, offset, limit)'),
                          ('directory', '.local_user_profile(owner, user_id)'),
                          ('directory', '.local_users(owner, ids)'),
                          ('chats/local', 'self.inner.local_message(id)'),
                          ('chats/local', 'self.inner.local_messages_by_id(ids)'),
                          ('chats/local', '.search_local_messages(query, cursor, limit)'),
                          ('chats/local', 'self.inner.local_messages(cursor, limit)'),
                          ('chats/engagement', 'self.core_client().local_recent_reactions()'),
                          ('chats/engagement', 'self.core_client().local_sticker_library()'),
                          ('chats/sticker_commands', '.publish_sticker_pack(pack_id, pack_revision)'),
                          ('chats/engagement', 'self.core_client().local_call_lists()'),
                          ('chats/call_history', 'self.core_client().local_call_page(page)'),
                          ('chats/call_history', 'self.core_client().rate_call(owner, call, stars)'),
                          ('chats/call_history', '.share_call_quality(owner, call, consent)'),
                          ('chats/engagement', 'self.core_client().local_daily_tray()'),
                          ('chats/engagement', 'authors: Option<Vec<LocalDailyBadge>>'),
                          ('chats/engagement', 'self.core_client().local_billing_summary()'),
                          ('community', 'self.core_client().local_boost_change()'),
                          ('community', 'BoostSelection::Channel { id } => Some(BoostRoom::Channel(id))'),
                          ('community', 'owner_revision: change.pending.map(|item| item.owner_revision)'),
                          ('billing/workflow', 'self.core_client().local_billing_details()'),
                          ('billing/workflow', '.buy_premium(owner, reserved_invoice_id.as_deref(), &*device)'),
                          ('billing/workflow', '.confirm_refund('),
                          ('chats/engagement', 'payments: Option<Vec<LocalPayment>>'),
                          ('chats/engagement', 'can_request_checkout: bool'),
                          ('chats/engagement', 'minor_units: Option<i64>'),
                          ('chats/engagement', 'refund_revision: Option<u64>'),
                          ('chats/engagement', 'active: Option<Vec<LocalActiveCall>>'),
                          ('chats/engagement', 'history: Option<Vec<LocalCallHistoryEntry>>'),
                          ('chats/engagement', 'relay_supported: bool'),
                          ('chats/engagement', 'favorites: Option<Vec<LocalSticker>>'),
                          ('chats/engagement', 'stickers: Option<Vec<LocalSticker>>'),
                          ('chats/activity', 'self.0.is_current(&snapshot)'),
                          ('chats/activity', 'snapshot: ChatOnlineCountSnapshot) -> bool'),
                          ('chats/activity', 'assert_eq!(lifted, row)'),
                          ('chats/activity', 'impl MessageThread {'), ('chats/activity', 'impl Chat {'),
                          ('chats/activity', 'self.inner.send_activity(action)'),
                          ('chats/activity', 'self.inner.observe_online_count()'),
                          ('chats/activity', 'self.inner.observe_activity()'),
                          ('chats/activity', 'sample: Option<ChatOnlineCountSample>'),
                          ('chats/activity', 'thread_root_id: Option<i64>'),
                          ('chats/activity', 'Result<Option<ChatOnlineCountSnapshot>, FfiError>'),
                          ('chats/activity', 'self.0.stop();'), ('chats/activity', 'self.0.next().await?')]:
            target = ROOT / f'bindings/tinkle-sdk-ffi/src/{file}.rs'
            self.assertIn(old, read(target))

            def changed(path):
                text = read(path)
                return text.replace(old, f'/* {old} */ other', 1) if path == target else text

            with self.subTest(file=file, old=old), patch.object(Path, 'read_text', changed):
                with self.assertRaises(ValueError):
                    audit['source_audit'](ledger)

    def test_direct_message_recovery_requires_reviewed_ffi_shapes(self):
        ledger = audit['SDK']['check']()
        read = Path.read_text
        target = ROOT / 'bindings/tinkle-sdk-ffi/src/client.rs'
        for name, old, new in [
            ('DirectMessageStart', 'NewConsumer,\n    Resume,', 'NewConsumer,\n    Reset,\n    Resume,'),
            ('DirectMessageStart', 'NewConsumer,\n    Resume,', 'Resume,\n    NewConsumer,'),
            ('FfiDirectMessageRecoveryState', 'CatchingUp,\n    Ready,', 'CatchingUp,\n    Ready { data: Vec<u8> },'),
            ('FfiDirectMessageRecoveryState', 'Ready,\n    Gap,', 'Ready,'),
            ('FfiDirectMessageRecoveryStatus',
             'Copy, uniffi::Record)]\npub struct FfiDirectMessageRecoveryStatus',
             'Copy)]\npub struct FfiDirectMessageRecoveryStatus'),
        ]:
            self.assertEqual(read(target).count(old), 1)

            def changed(path):
                text = read(path)
                return text.replace(old, new, 1) if path == target else text

            with (self.subTest(name=name, mutation=new), patch.object(Path, 'read_text', changed),
                  self.assertRaisesRegex(ValueError, f'review direct message recovery shape: {name}')):
                audit['source_audit'](ledger)

    def test_community_candidates_must_dispatch_their_ledger_rpc(self):
        ledger = audit['SDK']['check']()
        for service, changes in [
            ('Channels', {'ToggleParticipantsHidden': 'Chat.setPreHistoryHidden',
                          'TogglePreHistoryHidden': 'Chat.setParticipantsHidden'}),
            ('Channels', {'EditTitle': 'Chat.setGroupDescription'}),
            ('Bots', {'SetCommands': 'clearBotCommands', 'ClearCommands': 'setBotCommands'}),
        ]:
            methods = '|'.join(changes)
            with (self.subTest(service=service, methods=methods),
                  patch.dict(audit['ROOM_COMMANDS'][service], changes),
                  patch.dict(audit['CANDIDATES'][service], changes),
                  self.assertRaisesRegex(ValueError, f'wrong community delegate: {service}/(?:{methods}) ->')):
                audit['source_audit'](ledger)

        # renameRoom still delegates correctly through FFI, but loses its channel dispatch.
        read = Path.read_text
        target = ROOT / 'crates/tinkle-sdk/src/chats/room_commands.rs'
        original = '.edit_title(p::EditTitleRequest {\n                channel_id: id,\n                title,\n            })'
        self.assertIn(original, read(target))

        def changed(path):
            text = read(path)
            return text.replace(original, '.leave_channel(p::LeaveChannelRequest { channel_id: id })', 1) if path == target else text

        with patch.object(Path, 'read_text', changed):
            with self.assertRaisesRegex(ValueError, 'wrong community delegate: Channels/EditTitle'):
                audit['source_audit'](ledger)

    def test_retired_page_exports_and_historical_graph_are_independent(self):
        read = Path.read_text
        target = ROOT / 'bindings/tinkle-sdk-ffi/src/chats.rs'
        for operation in ('load_chats', 'load_messages', 'lookup_messages', 'load_thread_messages'):
            def changed(path):
                return read(path) + (f'\npub async fn {operation}() {{}}' if path == target else '')

            with self.subTest(operation=operation), patch.object(Path, 'read_text', changed):
                with self.assertRaisesRegex(ValueError, 'retired page exports'):
                    audit['check_encoded_reads']()
        with patch.object(Path, 'read_text', side_effect=AssertionError('current Rust source')):
            for key in audit['ENCODED_READS']:
                surface = {'bytes': ['$result'], 'strings': ['$error.Rpc.diagnostic']}
                self.assertEqual(audit['chat_evidence'](key, surface)['scope'], 'historical reference')
                with self.assertRaisesRegex(ValueError, 'chat payload'):
                    audit['chat_evidence'](key, dict(surface, bytes=[]))

    def test_service_rows_match_current_source_scope(self):
        checker = runpy.run_path(str(ROOT / 'scripts/check-plan.py'))
        ledger = audit['SDK']['check']()
        rows = {path.removeprefix('/tinkle.v1.').replace('Service/', '/'): row
                for path, row in ledger['rpcs'].items()}
        mobile = audit['mobile_keys'](rows)
        scoped = {key: dict(row, scope='Mobile' if key in mobile else '') for key, row in rows.items()}
        document = (ROOT / 'docs/sdk-coverage.md').read_text()
        checker['service_counts'](document.split('## RPC ownership and execution')[0], scoped)
        paths = audit['source_audit'](ledger)['candidates']
        for key in ('Channels/GetChannelMessages', 'Channels/ReadChannelHistory', 'Channels/DeleteChannelMessages',
                    'Channels/DeleteChannelHistory', 'Messages/SetTyping', 'Messages/GetRoomOnlineCount'):
            self.assertEqual(key in mobile, key not in ('Channels/GetChannelMessages', 'Messages/GetRoomOnlineCount'))
            trigger = f'`{paths[key]}`' if key in paths else '—'
            self.assertIn(f'| `{key}` | {trigger} |', document)
        for service, method, wrong in [('Boosts', 'ApplyBoosts', 'localBoostChange'),
                                       ('Channels', 'GetChannelMessages', 'Chat.localMessagesById'),
                                        ('Account', 'GetPrivacy', 'localPrivacyPreference'),
                                        ('Account', 'GetNotificationSettings', 'localNotificationPreference'),
                                        ('Account', 'GetSessions', 'getSessions'),
                                        ('Contacts', 'GetContacts', 'localContacts'),
                                        ('Users', 'GetUsers', 'loadUsers'),
                                        ('Calls', 'ListActiveCalls', 'discoverDirectCallSummary'),
                                        ('Calls', 'StartCall', 'directIntent:Start'),
                                        ('Files', 'AbortUpload', 'checkFileUpload'),
                                        ('Messages', 'GetMessages', 'openMedia:Message'),
                                        ('Messages', 'Search', 'searchLocalMessages'),
                                        ('Channels', 'GetParticipants', 'Chat.localRoomMembers'),
                                        ('Channels', 'CheckUsername', 'Chat.setChannelAdmin'),
                                        ('Bots', 'ListOwnedBots', 'localOwnedBots'),
                                        ('Bots', 'AllowMessagesFrom', 'startPrivateBot'),
                                       ('Messages', 'GetDialogs', 'loadChats'), ('Messages', 'GetHistory', 'Chat.loadMessages'),
                                       ('Messages', 'GetMessages', 'Chat.lookupMessages'),
                                       ('Messages', 'GetRoomOnlineCount', 'Chat.observeOnlineCount'),
                                       ('Messages', 'SetTyping', 'MessageThread.sendActivity')]:
            with self.subTest(method=method), patch.dict(audit['CANDIDATES'][service], {method: wrong}), self.assertRaises(ValueError):
                audit['source_audit'](ledger)

    def test_trigger_join_preserves_distinct_current_and_archived_scopes(self):
        ledger = audit['SDK']['check']()
        rpcs = ledger['rpcs']
        workers = {'Boosts/GetBoostConfiguration', 'Boosts/GetMyBoosts', 'Boosts/GetBoostStatus', 'Channels/GetChannelMessages'} | {'Messages/' + method for method in (
            'GetDialogs', 'GetHistory', 'GetRoomOnlineCount', 'GetRecentReactions', 'ListThreadMessages', 'GetPollVotes', 'GetPollResults',
            'BatchGetMessageReactions', 'ListMessageReactions', 'GetUnreadMentions', 'GetUnreadReactions')}
        workers.update({'Stickers/GetInstalledPacks', 'Stickers/GetRecentStickers', 'Stickers/GetFavoriteStickers'})
        workers.update({'Stickers/GetOwnedPacks', 'Stickers/GetArchivedPacks'})
        workers.update({'Account/GetNotificationSettings', 'Account/GetPrivacy', 'Account/GetContentSettings',
                        'Account/GetSessions', 'Contacts/GetContacts', 'Contacts/GetSaved', 'Contacts/GetBlocked',
                        'Users/GetUsers', 'Users/GetUserComplete'})
        workers.update({'Calls/ListCallHistory', 'Calls/ListActiveCalls'})
        workers.update({'Help/GetUpdateInfo', 'Help/GetSupport', 'Help/GetInviteText', 'Help/GetCountryList',
                        'Help/GetTimezoneList', 'Help/GetTermsOfServiceUpdate'})
        workers.update({'Calls/ListGroupCalls', 'Calls/GetGroupCall', 'Calls/ListGroupCallInvitations'})
        workers.update({'Social/ListDailyFeed', 'Social/BatchGetDailyAvailability'})
        workers.update({'Social/ListDailies', 'Social/ListDailyArchive', 'Social/ListPosts', 'Social/ListPostFeed'})
        workers.update({'Payments/GetMyEntitlements', 'Payments/ListPayments'})
        workers.update({'Messages/GetChats', 'Messages/GetChatDetails', 'Messages/GetRoomMembers',
                        'Channels/GetChannels', 'Channels/GetFullChannel', 'Channels/GetParticipant',
                        'Channels/GetParticipants', 'Channels/GetJoinRequests', 'Bots/GetCommands',
                        'Bots/GetLaunchTarget', 'Bots/GetBotProfile', 'Bots/ListOwnedBots', 'Bots/CanMessageMe'})
        self.assertEqual(set(audit['WORKERS']), workers)
        self.assertEqual(set(audit['MANAGED']) - set(audit['ARCHIVED_MANAGED']),
                         workers - {'Channels/GetChannels'} | {'Calls/GetGroupCallParticipants',
                             'Calls/NegotiateGroupCallConnection', 'Calls/ListCallPresentations',
                             'Payments/VerifyStorePurchase'})
        self.assertNotIn('Files/AbortUpload', audit['MANAGED'])
        self.assertEqual(set(audit['ARCHIVED_MANAGED']) - set(audit['MANAGED']), {'Files/GetUploadStatus'})
        self.assertEqual(audit['MANAGED']['Channels/GetChannels'], 'updates/room_state::confirm_route')
        self.assertEqual(audit['ARCHIVED_MANAGED']['Channels/GetChannels'], 'mediaRefreshRepresentation')

        def fixture(historical):
            hosts = audit['ARCHIVED_HOST_MANAGED' if historical else 'HOST_MANAGED']
            managed = audit['ARCHIVED_MANAGED' if historical else 'MANAGED'].keys() | hosts
            if historical:
                managed |= audit['ADAPTER_ONLY']
            local = 'Messages/ListThreadMessages' if historical else 'Messages/Search'
            lines = ['# Method coverage at BSR `95f17503ad84`']
            remaining = 186
            for path, row in rpcs.items():
                key = path.removeprefix('/tinkle.v1.').replace('Service/', '/')
                scope = 'Local' if key == local else 'Managed' if key in managed else 'Mobile'
                if key in audit['PROTECTED']:
                    scope = audit['PROTECTED'][key][0]
                elif key in audit['GAPS']:
                    scope = 'Gap'
                rn = remaining > 0 and key not in audit['PROTECTED'] and key not in audit['GAPS']
                remaining -= rn
                lines.append(f"| {path} | {row['route']}{'+RN' if rn else ''} | {scope}: {key} | [ref] |")
            return '\n'.join(lines)

        current, old = fixture(False), fixture(True)
        self.assertTrue(audit['source_audit'](ledger, current)['ledger_joined'])
        archived = audit['mobile_rows'](rpcs, old, historical=True)
        self.assertEqual(sum(r['scope'] == 'Mobile' for r in archived.values()), 238)
        self.assertEqual(sum(r['scope'] == 'Managed' for r in archived.values()), 31)
        with self.assertRaises(ValueError):
            audit['mobile_rows'](rpcs, current, historical=True)
        with self.assertRaises(ValueError):
            audit['mobile_rows'](rpcs, old)
        for key in workers:
            swapped = current.replace(f'Managed: {key} |', f'Mobile: {key} |').replace(
                'Mobile: Channels/CheckUsername', 'Managed: Channels/CheckUsername')
            with self.subTest(key=key), self.assertRaisesRegex(ValueError, 'managed scope drift'):
                audit['mobile_rows'](rpcs, swapped)

    def test_exception_suffix_alone_does_not_make_a_record_an_error(self):
        self.assertEqual(graph['kotlin_type']('List<PrivacyException>?', {'PrivacyException'}),
                         '[PrivacyException]?')
        self.assertEqual(graph['kotlin_type']('FfiException'), 'FfiError')

    def test_duplicate_and_missing_checksums_are_errors(self):
        for pairs in ([], [('check', 1), ('check', 1)]):
            with self.assertRaises(ValueError):
                audit['unique'](pairs, 'checksum')

    def test_missing_mask_or_checksum_mismatch_fails(self):
        prefix = 'bindings_contract_version = 30\n'
        swift = prefix + 'if (uniffi_tinkle_sdk_ffi_checksum_a() != 1)'
        kotlin = prefix + 'if ((lib.uniffi_tinkle_sdk_ffi_checksum_a() and 0xFFFF) != 1)'
        for change in (kotlin.replace(' and 0xFFFF', ''), kotlin.replace('!= 1', '!= 2')):
            with self.assertRaisesRegex(ValueError, 'checksum'):
                audit['bindings'](swift, change)

    def test_selected_case_preserves_result_and_nested_error(self):
        _, result = graph['compare'](SWIFT, KOTLIN, {'method_chat_load': '1'})
        read = audit['review_path'](result, 'Chat.load:Load')
        self.assertEqual(read['bytes'], ['$result[].payload'])
        self.assertEqual(read['strings'], ['$error.Client.error.diagnostic'])
        self.assertEqual(result['operations']['Chat.load']['bytes'],
                         ['action.send.values[].payload', '$result[].payload'])
        for choice in ('Unknown', 'Load:Send'):
            with self.assertRaisesRegex(ValueError, 'case'):
                audit['review_path'](result, 'Chat.load:' + choice)

    def test_rejects_drift_even_when_checksum_names_match(self):
        for old, new in [('ChatInterface', 'OtherInterface'), ('suspend fun', 'fun'),
                         ('List<Page?>', 'List<Page>'), ('ByteArray?', 'ByteArray'),
                         ('List<Page>', 'List<kotlin.Long>'), ('object Load', 'object Other'),
                         ('`diagnostic`', '`detail`'), ('ReadException.ErrorHandler', 'OtherException.ErrorHandler'),
                         ('method_chat_load', 'method_chat_fetch')]:
            with self.subTest(old=old), self.assertRaises(ValueError):
                graph['compare'](SWIFT, KOTLIN.replace(old, new, 1), {'method_chat_load': '1'})

    def test_unknown_type_and_duplicate_field_fail_closed(self):
        with self.assertRaisesRegex(ValueError, 'unknown native type'):
            graph['exposure']({'input': 'Missing?'}, {}, {}, [])
        with self.assertRaisesRegex(ValueError, 'duplicate field'):
            graph['fields']('value: Data, value: String')

    def test_matching_error_text_on_both_platforms_still_needs_review(self):
        _, result = graph['compare'](SWIFT, KOTLIN, {'method_chat_load': '1'})
        with self.assertRaisesRegex(ValueError, 'review native error payload: ReadError'):
            audit['check_diagnostics'](result)

    def test_wire_signature_with_control_and_drift(self):
        swift = '(request: Data, control: TransferControl) async throws  -> Data'
        kotlin = '(`request`: kotlin.ByteArray, `control`: TransferControl): kotlin.ByteArray'
        self.assertEqual(audit['wire_methods']({'aB': (swift, kotlin)}), {'ab': 'aB'})
        with self.assertRaisesRegex(ValueError, 'signature drift'):
            audit['wire_methods']({'aB': (swift, kotlin.replace('ByteArray', 'Long'))})

    def test_protected_or_incorrect_mobile_trigger(self):
        header = '# Method coverage at BSR `95f17503ad84`\n'
        key = '/tinkle.v1.BotsService/GetBotSessions'
        for scope in ['Managed+RN | Managed', 'Managed | Mobile', 'Unary | Managed']:
            with self.assertRaisesRegex(ValueError, 'route drift|restricted scope'):
                audit['mobile_rows']({key: {'route': 'Managed'}}, header + f'| {key} | {scope}: read | [ref] |')

    def test_refusal_is_not_a_missing_export(self):
        refused = audit['refused']()
        self.assertEqual(len(refused), 27)
        self.assertTrue({'channelsupdateusername', 'channelstoggleusername', 'helpedituserinfo',
                         'paymentsvalidatepaymentdetails', 'paymentssubmitpayment'} <= refused)
        self.assertTrue({'messagesstartbot', 'socialsetpostlike', 'callsjoingroupcall', 'boostsapplyboosts'} <= refused)

    def test_managed_trigger_inventory_cannot_swap_two_scopes(self):
        keys = audit['MANAGED'].keys() | audit['HOST_MANAGED']
        rows = {'/tinkle.v1.' + key.replace('/', 'Service/'): {'scope': 'Managed'} for key in keys}
        audit['managed_paths'](rows)
        rows['/tinkle.v1.FilesService/AbortUpload'] = {'scope': 'Managed'}
        rows['/tinkle.v1.CallsService/ListActiveCalls']['scope'] = 'Mobile'
        with self.assertRaisesRegex(ValueError, 'managed scope'):
            audit['managed_paths'](rows)

    def test_unreviewed_sources_rejected_before_parsing(self):
        with patch.object(Path, 'read_bytes', return_value=b'changed'):
            with self.assertRaisesRegex(ValueError, 'unreviewed generated'):
                audit['reviewed_sources'](ROOT)

    @unittest.skipUnless(os.getenv('TINKLE_HOST_BINDINGS') and os.getenv('TINKLE_METHOD_LEDGER'),
                         'requires generated host sources and the mobile method ledger')
    def test_full_join(self):
        result = audit['audit'](Path(os.environ['TINKLE_METHOD_LEDGER']).read_text(),
                                Path(os.environ['TINKLE_HOST_BINDINGS']))
        self.assertEqual(result['mapping'], 'historical-pair')
        self.assertEqual([result[k] for k in ('checksums', 'client_methods', 'wire_methods', 'refusals')],
                         [600, 453, 261, 19])
        rows = result['rpcs']
        exports = result['graph']['operations']
        self.assertEqual(len(exports), 600)
        self.assertEqual(exports['TinkleClient.subscribeAccountRevisions']['result'], 'AccountRevisionSubscription')
        self.assertIn('PhoneChangeChallenge.submitCode', exports)
        self.assertEqual(exports['TinkleClient.localSelfProfile']['result'], 'SelfProfile?')
        self.assertEqual(exports['TinkleClient.subscribeSelfProfile']['result'], 'SelfProfileSubscription')
        self.assertEqual(exports['SelfProfileSubscription.next']['result'], 'Int64?')
        self.assertIn('SelfProfileSubscription.stop', exports)
        self.assertEqual(exports['TinkleClient.verifySignIn']['error'], 'SignInError')
        self.assertEqual(exports['TinkleClient.verifySignIn']['handles'], ['store:FfiSecureEnrollmentStore'])
        self.assertEqual(exports['ProtectedEnrollmentRecord.fromSecureStorage']['bytes'], ['bytes'])
        self.assertEqual(exports['FfiSecureEnrollmentStore.commitCurrent']['result'], 'String?')
        self.assertIn('$error.Client.error.Rpc.diagnostic', exports['MessageThread.loadMessages']['strings'])
        self.assertEqual(exports['TinkleClient.directIntent']['bytes'], ['command.importLegacy.dial'])
        self.assertEqual(rows['/tinkle.v1.CallsService/StartCall']['surface']['bytes'], [])
        self.assertEqual(rows['/tinkle.v1.SocialService/PublishDaily']['mixed_surface']['selected'],
                         {'kind': 'daily', 'action': 'submit'})
        self.assertEqual(rows['/tinkle.v1.SocialService/PublishDaily']['surface']['selected'], {'kind': 'daily'})
        self.assertEqual(sum('preparation_surface' in row for row in rows.values()), 7)
        for row in rows.values():
            if row['mixed_path']:
                self.assertTrue(row['mixed_surface']['bytes'])
                self.assertEqual(row['surface']['bytes'], [])
            if 'preparation_surface' in row:
                self.assertEqual(row['preparation_surface']['selected'], row['surface']['selected'])
                self.assertEqual(row['preparation_surface']['bytes'], [])
        self.assertEqual(rows['/tinkle.v1.CallsService/EndCall']['native_path'], 'finishDirectCall:End')
        self.assertEqual(rows['/tinkle.v1.ChannelsService/EditPhoto']['surface']['selected'],
                         {'command': 'editChannelPhoto'})
        self.assertEqual(sum('retry_only' in row for row in rows.values()), 3)
        self.assertEqual(sum('dispatch_surface' in row for row in rows.values()), 5)
        album = rows['/tinkle.v1.MessagesService/SendAlbum']
        self.assertEqual(album['native_path'], 'composerSendAlbum')
        self.assertEqual(album['mixed_path'], 'composerSendMedia')
        self.assertEqual(album['retry_only'], 'composerRetryAttachment:Media')
        self.assertEqual(rows['/tinkle.v1.StickersService/SaveRecentSticker']['managed_entry'], 'composerSendSticker')
        self.assertEqual(rows['/tinkle.v1.CallsService/CreateGroupCall']['native_path'], 'GroupManagementView.confirm:Create')
        self.assertEqual(album['retry_surface']['selected'], {'lane': 'media'})
        self.assertEqual(album['retry_surface']['bytes'], [])
        with self.assertRaisesRegex(ValueError, 'mixed path'):
            audit['review_mixed'](result['graph'], 'Messages/SendAlbum',
                                  dict(album, mixed_surface={'bytes': ['unreviewed']}))
        for method, entry in [('GetDialogs', 'loadChats'), ('GetHistory', 'Chat.loadMessages'),
                              ('GetMessages', 'Chat.lookupMessages')]:
            row = rows['/tinkle.v1.MessagesService/' + method]
            self.assertEqual(row['mixed_surface']['bytes'], ['$result'])
            self.assertIn('$error.Rpc.diagnostic', row['surface']['strings'])
            self.assertEqual(row['native_path'], entry)
            self.assertTrue(row['chat_read']['boundary_test'])
            self.assertNotIn('application_owner', row)
        managed = [r for r in rows.values() if r['scope'] == 'Managed']
        self.assertEqual(len(managed), 31)
        self.assertTrue(all(r['surface']['operation'] in exports and not r['native_path'] for r in managed))
        restart = rows['/tinkle.v1.CallsService/RestartGroupCallConnection']
        self.assertTrue(restart['refused'])
        self.assertEqual(restart['managed_entry'], 'GroupMembershipEndpoint.restart')
        self.assertEqual(rows['/tinkle.v1.FilesService/AbortUpload']['managed_owner'], 'adapter-only')
        self.assertEqual(rows['/tinkle.v1.PaymentsService/VerifyStorePurchase']['managed_owner'], 'host')
        self.assertEqual(len(rows), 285)
        self.assertEqual(sum(bool(r['native_path']) for r in rows.values()), 81)
        self.assertEqual(sum(bool(r['mixed_path']) for r in rows.values()), 15)
        sign_in = rows['/tinkle.v1.AuthService/SignIn']
        self.assertEqual((sign_in['native_path'], sign_in['native_scope'], sign_in['nested_bytes']),
                         ('verifySignIn', 'protected-host', []))
        self.assertFalse(sign_in['catalog'])
        sources = audit['reviewed_sources'](Path(os.environ['TINKLE_HOST_BINDINGS']))
        swift, kotlin = sources[audit['SWIFT']], sources[audit['KOTLIN']]
        with self.assertRaisesRegex(ValueError, 'receipt'):
            audit['check_sign_in'](swift.replace('public var isNewUser: Bool', 'public var payload: Data'), kotlin)
        with self.assertRaisesRegex(ValueError, 'receipt'):
            audit['check_sign_in'](swift, kotlin.replace('var `userId`: kotlin.Long', 'var `userId`: kotlin.Double'))
        self.assertTrue(rows['/tinkle.v1.CallsService/JoinGroupCall']['refused'])
        thread = rows['/tinkle.v1.MessagesService/ListThreadMessages']
        self.assertEqual(thread['scope'], 'Local')
        self.assertIsNone(thread['native_path'])
        self.assertNotIn('local_query', thread)
        self.assertEqual(thread['historical_remote']['operation'], 'MessageThread.loadMessages')
        self.assertIsNone(rows['/tinkle.v1.UpdatesService/ListUpdates']['byte_adapter'])
