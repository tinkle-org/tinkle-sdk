"""Audit current SDK candidates or reproduce the historical paired host mapping."""

import argparse
from collections import Counter
import hashlib
import json
from pathlib import Path
import re
import runpy

SDK = runpy.run_path(str(Path(__file__).with_name('sdk-coverage.py')))
GRAPH = runpy.run_path(str(Path(__file__).with_name('native_graph.py')))
require = SDK['require']
ROOT = SDK['ROOT']
SWIFT = 'TinkleSDK.swift'
KOTLIN = 'com/tinkle/sdk/tinkle_sdk_ffi.kt'
# Review full generated sources, including callback, enum and record definitions.
REVIEW = {
    SWIFT: '30d33ba38f14dc4fdaef6b7ff806dfce97303c13fb472fed4a383a7b807f19ee',
    KOTLIN: 'dffccbb08e5f101af8b19e217375480710d57958426332217fe25d4ec245f6bc',
}

# One concrete example per path, not a claim about every input or delivery route.
# Unqualified names are TinkleClient methods. A suffix identifies the selected action.
BASE_CANDIDATES = {
    'Account': {
        'UpdateProfile': 'patchProfile', 'ValidateUsername': 'checkUsername',
        'UpdateUsername': 'changeUsername', 'SendChangePhoneCode': 'beginPhoneChange',
        'ChangePhoneNumber': 'PhoneChangeChallenge.submitCode',
        'SelectProfilePhoto': 'selectOwnerPhoto', 'DeleteProfilePhoto': 'deleteOwnerPhoto',
        'SetPrivacy': 'changePrivacyPreference',
        'UpdateNotificationSetting': 'changeNotificationPreference',
        'ResetNotificationSettings': 'resetNotificationPreferences',
        'SetProfilePhoto': 'sendingDispatchVisualAction:SetProfilePhoto',
        'GetContentSettings': 'loadSensitiveContent', 'SetContentSetting': 'setSensitiveContent',
        'GetProfilePhotos': 'ownerPhotoGallery', 'DeleteAccount': 'accountDeleteAccount',
        'GetSessions': 'getSessions', 'ConfirmSession': 'confirmSession',
        'RevokeSession': 'revokeSession', 'RevokeSessions': 'revokeOtherSessions',
        'RegisterPush': 'registerPush', 'UnregisterPush': 'unregisterPush', 'Logout': 'logout',
    },
    'Auth': {'SendCode': 'sendCode', 'SignIn': 'verifySignIn'},
    'Boosts': {'ApplyBoosts': 'changeBoostAssignment'},
    'Calls': {
        'ListActiveCalls': 'discoverDirectCallSummary', 'CancelCall': 'finishDirectCall:Cancel',
        'DeclineCall': 'finishDirectCall:Decline', 'EndCall': 'finishDirectCall:End',
        'StartCall': 'directIntent:Start', 'AcceptCall': 'directIntent:Answer',
        'SetCallMediaState': 'DirectSignalLane.reportMedia',
        'CreateGroupCall': 'GroupManagement.confirm:Create',
        'InviteGroupCallParticipants': 'GroupManagement.confirm:Invite',
        'StartScheduledGroupCall': 'GroupManagement.confirm:Start',
        'CancelScheduledGroupCall': 'GroupManagement.confirm:ConfirmCancel',
        'JoinGroupCall': 'GroupMembershipCoordinator.join', 'LeaveGroupCall': 'GroupMembershipEndpoint.leave',
    },
    'Channels': {'EditPhoto': 'sendingDispatchVisualAction:EditChannelPhoto'},
    'Contacts': {
        'GetContacts': 'loadContacts', 'GetSaved': 'loadSavedContacts', 'GetBlocked': 'loadBlockedPeers',
        'Block': 'blockUser', 'Unblock': 'unblockUser', 'ImportContacts': 'importContacts',
        'AddContact': 'addContact', 'DeleteContacts': 'deleteContacts',
        'DeleteByPhones': 'deleteSavedContacts', 'ResetSaved': 'clearSavedContacts',
    },
    'Messages': {
        'GetDialogs': 'loadChats', 'GetHistory': 'Chat.loadMessages', 'GetMessages': 'Chat.lookupMessages',
        'SendAlbum': 'sendAlbum', 'EditChatPhoto': 'sendingDispatchVisualAction:EditChatPhoto',
        'SetDraft': 'ownDialog:Save', 'MarkHistoryRead': 'ownDialog:History',
        'ReadThread': 'ownDialog:Thread', 'ReadMentions': 'ownDialog:Mentions',
        'ReadReactions': 'ownDialog:Reactions', 'DeleteHistory': 'deleteOwnHistory',
        'CreateChat': 'createOwnedGroup', 'StartBot': 'startPrivateBot',
        'SendReaction': 'setMessageReaction', 'GetRecentReactions': 'loadRecentReactions',
        'SendMessage': 'authoredSendRetry',
        'SendMedia': 'sendSticker', 'GetSendStatus': 'queryAttachment',
        'CancelSend': 'cancelAttachment',
    },
    'Social': {
        'PublishDaily': 'submitPreparedPublication:Daily', 'PublishPost': 'submitPreparedPublication:Post',
        'EditDaily': 'editOwnedPublication:Daily', 'DeleteDaily': 'deleteOwnedPublication:Daily',
        'EditPost': 'editOwnedPublication:Post', 'DeletePost': 'deleteOwnedPublication:Post',
        'SaveDailyAsPost': 'saveOwnedDaily', 'SetPostLike': 'setPublicationLike',
        'MarkDailySeen': 'markViewedDaily',
    },
    'Stickers': {'CreateStickerAsset': 'sendingDispatchVisualAction:CreateStickerAsset',
                 'UpdateStickerAsset': 'sendingDispatchVisualAction:UpdateStickerAsset'},
    'Users': {'GetUsers': 'loadUsers', 'GetUserComplete': 'loadUserProfile'},
}

# Source review only. The pinned pair predates these exports and action cases.
CHAT_COMMANDS = {
    'SetDialogPin': 'ownDialog:Pin', 'MoveDialogToSpace': 'ownDialog:MoveToSpace',
    'EditMessage': 'Chat.editMessage', 'DeleteMessages': 'Chat.deleteMessages',
    'SetMessagePin': 'Chat.setMessagePin', 'UnpinAllMessages': 'Chat.clearSharedPins',
    'SendVote': 'Chat.votePoll', 'ClosePoll': 'Chat.closePoll',
    'SetTyping': 'Chat.sendActivity',
}
CHANNEL_COMMANDS = {
    'ReadChannelHistory': 'Chat.readChannelThrough',
    'DeleteChannelMessages': 'Chat.deleteChannelMessages',
    'DeleteChannelHistory': 'Chat.clearChannelHistory',
}
ROOM_COMMANDS = {
    'Messages': {
        'EditChatTitle': 'Chat.renameRoom', 'UpdateChatDescription': 'Chat.setGroupDescription',
        'AddChatParticipant': 'Chat.addGroupMember', 'RemoveChatParticipant': 'Chat.removeGroupMember',
        'EditChatAdmin': 'Chat.setGroupAdmin', 'EditChatRestrictedScopes': 'Chat.setGroupRestrictions',
        'SetHistoryTTL': 'Chat.setHistoryTtl',
    },
    'Channels': {
        'CreateChannel': 'createChannel', 'JoinChannel': 'joinChannel', 'LeaveChannel': 'Chat.leaveChannel',
        'DeleteChannel': 'Chat.deleteChannel', 'EditTitle': 'Chat.renameRoom', 'EditAdmin': 'Chat.setChannelAdmin',
        'EditBanned': 'Chat.setChannelRestrictions', 'DeleteParticipantHistory': 'Chat.deleteParticipantHistory',
        'InviteToChannel': 'Chat.inviteToChannel', 'ToggleParticipantsHidden': 'Chat.setParticipantsHidden',
        'TogglePreHistoryHidden': 'Chat.setPreHistoryHidden', 'ToggleSlowMode': 'Chat.setSlowMode',
        'ToggleJoinRequest': 'Chat.setJoinApproval', 'HideJoinRequest': 'Chat.reviewJoinRequest',
        'HideAllJoinRequests': 'Chat.reviewAllJoinRequests', 'CheckUsername': 'Chat.checkChannelUsername',
    },
    'Bots': {
        'SetCommands': 'setBotCommands', 'ClearCommands': 'clearBotCommands', 'SetLaunchTarget': 'setBotLaunchTarget',
        'SetRequestedGroupScopes': 'setBotGroupRights', 'SetRequestedBroadcastScopes': 'setBotBroadcastRights',
        'UpdateBotProfile': 'editBotProfile', 'SetUsernameActive': 'setBotUsernameActive',
        'SetUsernameOrder': 'setBotUsernameOrder', 'AllowMessagesFrom': 'allowBotMessages',
    },
}
# These legacy adapters return bytes. The push route is not a page reader.
ENCODED_READS = {'Messages/GetDialogs': 'loadDialogs', 'Messages/GetHistory': 'loadHistory',
                 'Messages/GetMessages': 'getMessages'}
CURRENT_MESSAGES = {k: v for k, v in BASE_CANDIDATES['Messages'].items()
                    if k != 'GetRecentReactions' and 'Messages/' + k not in ENCODED_READS}
CANDIDATES = {**BASE_CANDIDATES, 'Messages': {**CURRENT_MESSAGES, **CHAT_COMMANDS, **ROOM_COMMANDS['Messages'], 'GetMessages': 'wakePush'},
              'Account': {**BASE_CANDIDATES['Account'], 'SetContentSetting': 'changeSensitiveContent',
                          'RegisterPush': 'updateApns', 'UnregisterPush': 'updateApns'},
              'Calls': {**BASE_CANDIDATES['Calls'], 'StartCall': 'dialDirectCall', 'AcceptCall': 'acceptDirectCall',
                        'DeclineCall': 'declineDirectCall', 'CancelCall': 'cancelDirectCall',
                        'EndCall': 'hangUpDirectCall', 'DeleteCallHistory': 'removeCallEntry',
                        'SetCallRating': 'rateCall', 'SubmitCallDiagnostics': 'shareCallQuality'},
              'Payments': {'GetInvoice': 'lookupInvoice', 'CreateInvoice': 'reservePremium',
                           'ClaimStoreCheckout': 'buyPremium', 'GetPayment': 'restorePremium:Recover',
                           'GetPaymentReceipt': 'reviewRefund', 'GetRefund': 'reviewRefund:Lookup',
                           'CreateRefund': 'confirmRefund'},
              'Stickers': {**BASE_CANDIDATES['Stickers'], **SDK['STICKER_COMMANDS']},
              'Analytics': {'GetAnalyticsAccess': 'requestAnalyticsAccess', 'GetAnalyticsSeries': 'requestAnalyticsSeries',
                            **{f'Get{kind}Stats': f'requestAnalyticsSummary:{kind}'
                               for kind in ('Group', 'Channel', 'Message', 'Poll', 'Daily', 'Post')}},
              'Boosts': {'ApplyBoosts': 'submitBoostAssignment', 'ListBoosts': 'Chat.requestBoostContributors',
                         'GetUserBoosts': 'Chat.requestBoostLookup'},
              'Channels': {**BASE_CANDIDATES['Channels'], **CHANNEL_COMMANDS, **ROOM_COMMANDS['Channels']},
              'Bots': ROOM_COMMANDS['Bots'].copy()}

MEDIA_PATHS = {
    'Files': {'GetFileInfo': 'openMedia', 'DownloadPart': 'openMedia',
              'GetUploadStatus': 'checkFileUpload', 'AbortUpload': 'abortFileUpload'},
    'Account': {'GetProfilePhotos': 'openMedia:ProfilePhoto', 'GetProfilePhotoUpdate': 'ProfilePhotoIntent.check',
                'CancelProfilePhotoUpdate': 'ProfilePhotoIntent.cancel'},
    'Channels': {'GetPhotoUpdate': 'VisualJobIntent.check:Channel', 'CancelPhotoUpdate': 'VisualJobIntent.cancel:Channel'},
    'Social': {'GetDaily': 'openMedia:Daily', 'GetPost': 'openMedia:Post'},
    'Stickers': {'GetAssetChange': 'VisualJobIntent.check:UpdateSticker', 'CancelAssetChange': 'VisualJobIntent.cancel:UpdateSticker',
                 'GetStickerAssets': 'Chat.sendSticker'},
    'Messages': {'GetChatPhotoUpdate': 'VisualJobIntent.check:Room', 'CancelChatPhotoUpdate': 'VisualJobIntent.cancel:Room',
                 'GetScheduledMessages': 'scheduleLookup', 'CancelScheduledMessages': 'scheduleCancel'},
}
for service, paths in MEDIA_PATHS.items():
    CANDIDATES[service] = CANDIDATES.get(service, {}) | paths
STICKER_DISCOVERY = {'GetPack': 'requestStickerPack', 'GetPackByShortName': 'requestStickerPackByShortName',
                     'SearchPacks': 'requestStickerPackSearch'}
CANDIDATES['Stickers'].update(STICKER_DISCOVERY)

CANDIDATES['Calls'] = CANDIDATES['Calls'] | {
    'SetGroupCallStartReminder': 'setRoomCallReminder', 'DeclineGroupCallInvitation': 'declineRoomInvitation',
    'SetGroupCallTitle': 'setRoomCallTitle', 'UpdateGroupCallSettings': 'setRoomCallSettings',
    'SetGroupCallMediaState': 'GroupMembershipEndpoint.reportMedia',
    'SetGroupCallParticipantRole': 'GroupMembershipEndpoint.changeParticipant:Role',
    'SetGroupCallParticipantRestrictions': 'GroupMembershipEndpoint.changeParticipant:Restrictions',
    'SetGroupCallHandRaised': 'GroupMembershipEndpoint.changeParticipant:Hand',
    'RemoveGroupCallParticipant': 'GroupMembershipEndpoint.changeParticipant:Remove',
    'StartCallPresentation': 'GroupMembershipEndpoint.startPresentation',
    'StopCallPresentation': 'GroupMembershipEndpoint.stopPresentation',
}

# Only the pair pinned in REVIEW uses these names. Match the entire operation,
# not a prefix, and pass the original case selectors to the graph unchanged.
ARCHIVED_NAMES = {
    'sendAlbum': 'composerSendAlbum',
    'sendMedia': 'composerSendMedia',
    'sendSticker': 'composerSendSticker',
    'queryAttachment': 'composerQueryAttachment',
    'cancelAttachment': 'composerCancelAttachment',
    'retryAttachment': 'composerRetryAttachment',
    'GroupManagement.confirm': 'GroupManagementView.confirm',
}

# These workflows still carry wire data. They are not additional typed candidates.
MIXED = {
    'Messages/GetDialogs': 'loadDialogs', 'Messages/GetHistory': 'loadHistory',
    'Messages/GetMessages': 'getMessages', 'Messages/SendAlbum': 'sendMedia',
    'Social/PublishDaily': 'publicationCommand:Daily:Submit', 'Social/PublishPost': 'publicationCommand:Post:Submit',
    'Channels/EditPhoto': 'sendingEnqueueChannelPhoto', 'Account/SetProfilePhoto': 'sendingEnqueueProfilePhoto',
    'Messages/EditChatPhoto': 'sendingEnqueueChatPhoto', 'Stickers/CreateStickerAsset': 'sendingEnqueueCreateAsset',
    'Stickers/UpdateStickerAsset': 'sendingEnqueueUpdateAsset', 'Calls/ListActiveCalls': 'discoverDirectCall',
    'Calls/CancelCall': 'finishDirect:Cancel', 'Calls/EndCall': 'finishDirect:End', 'Calls/DeclineCall': 'finishDirect:Decline',
}

RETRY_ONLY = {
    'Messages/SendAlbum': 'retryAttachment:Media',
    'Social/PublishDaily': 'publicationCommand:Daily:Retry',
    'Social/PublishPost': 'publicationCommand:Post:Retry',
}

# A workflow can dispatch several RPCs, or none if its preconditions fail.
ARCHIVED_MANAGED = {
    'Auth/ResumeEnrollment': 'resumeEnrollment',
    'Auth/ActivateEnrollment': 'activateEnrollment',
    'Auth/RotateEnrollment': 'rotateEnrollment',
    'Auth/GetEnrollmentDisposition': 'restoreActiveEnrollment',
    'Calls/GetCallConfiguration': 'directIntent:Start',
    'Calls/AcknowledgeIncomingCall': 'directIntent:Answer',
    'Calls/GetCall': 'discoverDirectCallSummary',
    'Calls/GetCallConnection': 'directSignalLane',
    'Calls/SendCallSignal': 'DirectSignalLane.sendSignal',
    'Calls/ListCallSignals': 'DirectSignalLane.nextEffect',
    'Calls/AcknowledgeCallSignals': 'DirectSignalLane.acceptEffect',
    'Calls/RestartCallConnection': 'directSignalLane',
    'Calls/ReportCallConnectionState': 'DirectSignalLane.observeConnection',
    'Calls/ListGroupCallParticipants': 'GroupMembershipEndpoint.refresh',
    'Calls/GetGroupCallConnection': 'GroupMembershipCoordinator.recover',
    'Calls/RestartGroupCallConnection': 'GroupMembershipEndpoint.restart',
    'Channels/GetChannels': 'mediaRefreshRepresentation',
    'Connection/InitConnect': 'sendCode',
    'Connection/KeepAlive': 'connect',
    'Files/BeginUpload': 'filesUploadPath',
    'Files/UploadPart': 'filesUploadPath',
    'Files/GetUploadStatus': 'filesUploadPath',
    'Files/CompleteUpload': 'filesUploadPath',
    'Help/GetConfig': 'startForegroundSync',
    'Help/GetAppConfig': 'startForegroundSync',
    'Messages/ListMessageChanges': 'reconcileNow',
    'Stickers/SaveRecentSticker': 'sendSticker',
}
ARCHIVED_HOST_MANAGED = {'Calls/NegotiateGroupCallConnection', 'Calls/ListCallPresentations',
                         'Payments/VerifyStorePurchase'}
HOST_MANAGED = set()
ADAPTER_ONLY = {'Files/AbortUpload'}
ARCHIVED_LOCAL = 'Messages/ListThreadMessages'
LOCAL = 'Messages/Search'
# Rust owners, not generated operations. A supervisor has no per-query FFI trigger.
WORKERS = {
    **{'Help/' + name: 'cloud_config/reference::refresh_help' for name in (
        'GetUpdateInfo', 'GetSupport', 'GetInviteText', 'GetCountryList', 'GetTimezoneList', 'GetTermsOfServiceUpdate')},
    'Messages/GetDialogs': 'cloud::repair_dialogs',
    'Account/GetNotificationSettings': 'preferences::refresh',
    'Account/GetPrivacy': 'preferences::refresh',
    'Account/GetContentSettings': 'preferences::refresh',
    'Account/GetSessions': 'session::review_loop',
    'Contacts/GetContacts': 'directory/refresh::turn',
    'Contacts/GetSaved': 'directory/refresh::turn',
    'Contacts/GetBlocked': 'directory/refresh::scan_blocks',
    'Users/GetUsers': 'directory/refresh::refresh_basic',
    'Users/GetUserComplete': 'directory/refresh::refresh_extended',
    'Bots/ListOwnedBots': 'updates/bots::owned',
    'Bots/GetCommands': 'updates/bots::commands',
    'Bots/GetLaunchTarget': 'updates/bots::launch',
    'Bots/GetBotProfile': 'updates/bots::profile',
    'Bots/CanMessageMe': 'updates/bots/display::maintain',
    'Boosts/GetBoostConfiguration': 'cloud_config::refresh_boost_policy',
    'Boosts/GetMyBoosts': 'boost_inventory::refresh_inventory',
    'Boosts/GetBoostStatus': 'chats/boost_status::refresh_boost_status',
    'Calls/ListCallHistory': 'updates/calls/lists::display_lists',
    'Calls/ListActiveCalls': 'updates/calls/lists::display_lists',
    'Calls/ListGroupCalls': 'updates/calls/groups::room_directory',
    'Calls/ListGroupCallInvitations': 'updates/calls/groups::private_inbox',
    'Calls/GetGroupCall': 'updates/calls/groups::exact_group',
    'Channels/GetChannelMessages': 'updates/channel::refresh_channel',
    'Channels/GetChannels': 'updates/room_state::confirm_route',
    'Channels/GetFullChannel': 'updates/room_state::details',
    'Channels/GetParticipant': 'updates/room_state::participant',
    'Channels/GetParticipants': 'updates/room_state/pages::offset',
    'Channels/GetJoinRequests': 'updates/room_state/pages::offset',
    'Messages/GetChats': 'updates/room_state::confirm_route',
    'Messages/GetChatDetails': 'updates/room_state::details',
    'Messages/GetRoomMembers': 'updates/room_state/pages::group_members',
    'Messages/GetHistory': 'cloud::cloud_history',
    'Messages/GetRoomOnlineCount': 'chats/activity/sampling::sample',
    'Messages/GetRecentReactions': 'updates/engagement::refresh_engagement',
    'Messages/GetUnreadMentions': 'updates/unread::unread_wire',
    'Messages/GetUnreadReactions': 'updates/unread::unread_wire',
    'Messages/ListThreadMessages': 'updates/unread::fetch_unread',
    'Messages/GetPollResults': 'updates/engagement::refresh_engagement',
    'Messages/GetPollVotes': 'updates/participants::participant_lists',
    'Messages/ListMessageReactions': 'updates/participants::participant_lists',
    'Messages/BatchGetMessageReactions': 'updates/participants::repair_participants',
    'Payments/GetMyEntitlements': 'boost_inventory::refresh_inventory',
    'Payments/ListPayments': 'updates/ledger::collect',
    'Social/ListDailyFeed': 'updates/daily_tray::collect',
    'Social/ListDailies': 'updates/social::collect',
    'Social/ListDailyArchive': 'updates/social::collect',
    'Social/ListPosts': 'updates/social::collect',
    'Social/ListPostFeed': 'updates/social::collect',
    'Social/BatchGetDailyAvailability': 'updates/daily_tray::collect',
    'Stickers/GetInstalledPacks': 'updates/stickers::read',
    'Stickers/GetOwnedPacks': 'updates/stickers/lists::page',
    'Stickers/GetArchivedPacks': 'updates/stickers/lists::page',
    'Stickers/GetRecentStickers': 'updates/stickers::read',
    'Stickers/GetFavoriteStickers': 'updates/stickers::read',
}
# A callable FFI reader alone does not establish an independent mobile trigger.
CANDIDATES = {service: {name: path for name, path in entries.items() if f'{service}/{name}' not in WORKERS}
              for service, entries in CANDIDATES.items()}
MANAGED = {key: path for key, path in ARCHIVED_MANAGED.items() if key != 'Files/GetUploadStatus'} | WORKERS | {
    'Calls/GetCallConfiguration': 'dialDirectCall', 'Calls/AcknowledgeIncomingCall': 'acceptDirectCall',
    'Calls/GetCall': 'resumeDirectCall',
    'Payments/VerifyStorePurchase': 'buyPremium:Purchased',
    'Calls/NegotiateGroupCallConnection': 'GroupMembershipEndpoint.negotiate',
    'Calls/ListCallPresentations': 'GroupMembershipEndpoint.listPresentations',
    'Calls/GetGroupCallParticipants': 'GroupMembershipEndpoint.changeParticipant'}

PROTECTED = {
    'Auth/SignInBot': ('Managed', 'Bot host'), 'Bots/GetBotSessions': ('Managed', 'Bot host'),
    'Bots/RevokeBotSession': ('Managed', 'Bot host'), 'Calls/EndGroupCall': ('Retired', 'Desktop'),
    'Help/AcceptTermsOfService': ('Retired', 'Desktop'), 'Updates/GetUpdateState': ('Unavailable', 'Sync'),
    'Updates/ListUpdates': ('Unavailable', 'Sync'),
}
GAPS = {'Channels/UpdateUsername', 'Channels/ToggleUsername', 'Help/SaveAppLog',
        'Help/GetUserInfo', 'Help/EditUserInfo', 'Payments/GetPaymentForm',
        'Payments/ValidatePaymentDetails', 'Payments/SubmitPayment'}


def unique(pairs, label):
    result = GRAPH['checked'](pairs, label)
    require(result, f'missing {label}')
    return result


def mobile_rows(rpcs, document, *, historical=False):
    require(document.startswith('# Method coverage at BSR `95f17503ad84`\n'), 'mobile schema drift')
    rows = {}
    for line in document.splitlines():
        if not line.startswith('| /'):
            continue
        match = re.fullmatch(r'\| (/tinkle\.v1\.(\w+)Service/(\w+)) \| (\w+)(\+RN)? \| '
                             r'(Mobile|Managed|Unavailable|Retired|Gap|Local): ([^|]+) \| ([^|]+) \|', line)
        if not match:
            raise ValueError(f'invalid trigger: {line}')
        path, service, method, route, rn, scope, trigger, refs = match.groups()
        require(path not in rows and path in rpcs and rpcs[path]['route'] == route, f'route drift: {path}')
        key = f'{service}/{method}'
        require((scope == 'Local') == (key == (ARCHIVED_LOCAL if historical else LOCAL)), f'local query drift: {key}')
        require((key in GAPS) == (scope == 'Gap'), f'policy drift: {key}')
        if key in PROTECTED:
            expected, scope_override = PROTECTED[key]
            require(scope == expected and not rn, f'wrong restricted scope: {key}')
            scope = scope_override
        require(not rn or scope in ('Mobile', 'Managed', 'Local'), f'restricted RN route: {path}')
        rows[path] = dict(rpcs[path], scope=scope, trigger=trigger, mobile_refs=refs, catalog=bool(rn))
    require(rows.keys() == rpcs.keys(), 'missing mobile paths')
    mobile, managed = (238, 31) if historical else (179, 90)
    require(Counter(r['scope'] for r in rows.values()) == {
        'Mobile': mobile, 'Local': 1, 'Managed': managed, 'Desktop': 2, 'Bot host': 3, 'Gap': 8, 'Sync': 2,
    } and sum(r['catalog'] for r in rows.values()) == 186, 'review mobile scope')
    managed_paths(rows, historical=historical)
    return rows


def bindings(swift, kotlin):
    for source in (swift, kotlin):
        require(re.findall(r'bindings_contract_version = (\d+)', source) == ['30'], 'contract version drift')
    symbol = r'uniffi_tinkle_sdk_ffi_checksum_(\w+)\(\)'
    s = unique(re.findall(r'if \(' + symbol + r' != (\d+)\)', swift), 'Swift checksum')
    k = unique(re.findall(r'if \(\(lib\.' + symbol + r' and 0xFFFF\) != (\d+)\)', kotlin), 'Kotlin checksum')
    require(s == k, 'native checksum mismatch')
    return GRAPH['compare'](swift, kotlin, s)


def wire_methods(methods):
    names = {}
    for name, (swift, kotlin) in methods.items():
        left = bool(re.fullmatch(r'\(request: Data(?:, control: TransferControl)?\) async throws +-> Data', swift))
        right = bool(re.fullmatch(r'\(`request`: kotlin.ByteArray(?:, `control`: TransferControl)?\): kotlin.ByteArray', kotlin))
        require(left == right, f'byte signature drift: {name}')
        if left:
            require(name.lower() not in names, f'ambiguous wire method: {name}')
            names[name.lower()] = name
    return names


def archived_path(path):
    operation, separator, cases = path.partition(':')
    return ARCHIVED_NAMES.get(operation, operation) + separator + cases


def review_path(graph, operation):
    name, *actions = operation.split(':')
    key = name if '.' in name else 'TinkleClient.' + name
    return GRAPH['operation_paths'](graph, key, actions)


def review_mixed(graph, key, row):
    name = row['mixed_path'].partition(':')[0]
    if name.startswith('sendingEnqueue'):
        expected = ['request', '$result.request', '$result.response']
        resume = review_path(graph, 'sendingResume')
        require(resume['bytes'] == expected[1:], f'review dispatch result: {key}')
        row['dispatch_surface'] = resume
    elif name == 'composerSendMedia':
        expected = ['sources[]']
    elif name == 'publicationCommand':
        expected = ['action.submit.audience']
    else:
        expected = ['$result']
    require(row['mixed_surface']['bytes'] == expected, f'review mixed path: {key}')
    if key in RETRY_ONLY:
        entry = archived_path(RETRY_ONLY[key])
        retry = review_path(graph, entry)
        require(not retry['bytes'] and not retry['handles'], f'review retained retry: {key}')
        row.update(retry_only=entry, retry_surface=retry)


def check_diagnostics(graph):
    # Review every declared string carrier, including errors nested in other errors.
    strings = {'$error.Rpc.diagnostic'} | {f'$error.{case}.v1' for case in
               ('Network', 'Sync', 'Codec', 'Storage', 'Internal', 'Auth', 'Retryable')}
    for error in graph['errors']:
        paths = GRAPH['exposure']({'$error': error}, graph['records'], graph['enums'], graph['handles'])
        expected = set()
        if error == 'FfiError':
            expected = strings
        elif error in ('ContactBlockError', 'ContactReadError', 'ContactWriteError', 'ThreadReadError', 'UserReadError'):
            expected = {s.replace('$error.', '$error.Client.error.') for s in strings}
        elif error == 'FfiSendError':
            expected = {s.replace('$error.', '$error.Rpc.error.') for s in strings}
        require(set(paths['strings']) == expected and not paths['bytes'] and not paths['handles'],
                f'review native error payload: {error}')


def managed_paths(rows, *, historical=False):
    managed = ARCHIVED_MANAGED if historical else MANAGED
    hosts = ARCHIVED_HOST_MANAGED if historical else HOST_MANAGED
    adapters = ADAPTER_ONLY if historical else set()
    keys = {p.removeprefix('/tinkle.v1.').replace('Service/', '/')
            for p, row in rows.items() if row['scope'] == 'Managed'}
    require(keys == managed.keys() | hosts | adapters and
            len(keys) == len(managed) + len(hosts) + len(adapters), 'managed scope drift')


CHAT_READS = {
        'Messages/GetDialogs': ('load_dialogs', '.load_dialogs_network_only(req)',
            'dialog_cursor_preserves_space_and_excludes_legacy_offsets', SDK['CHAT']),
        'Messages/GetHistory': ('load_history', '.load_history(req)',
            'history_preserves_signed_shift_and_wide_anchor',
            'tests/cache_safety_regressions.rs::delayed_history_is_fenced_before_fetch_and_cannot_resurrect_removed_bodies'),
        'Messages/GetMessages': ('get_messages', '.get_messages(target,message_ids)',
            'lookup_rejects_invalid_later_chunk_before_first_dispatch',
            'tests/client_integration.rs::get_messages_chunks_to_100'),
}


def chat_evidence(key, surface):
    operation, _, boundary, test = CHAT_READS[key]
    require(surface['bytes'] == ['$result'] and '$error.Rpc.diagnostic' in surface['strings'],
            f'review chat payload: {key}')
    return dict(review='docs/native-chat-reads.md', ffi_owner=f'client::{operation}',
                boundary_test=boundary, fixture=test, scope='historical reference')


def check_encoded_reads():
    ffi = ROOT / 'bindings/tinkle-sdk-ffi'
    source = SDK['flow_source']((ffi / 'src/client.rs').read_text())
    block = source.partition('#[uniffi::export(async_runtime = "tokio")]\nimpl TinkleClient {')[2].partition('\n}')[0]
    for key, (operation, call, boundary, test) in CHAT_READS.items():
        require(SDK['snake'](ENCODED_READS[key]) == operation, f'wrong encoded read: {key}')
        SDK['check_function'](block, operation, 'pubasyncfn' + operation + '(', call, 'Result<Vec<u8>,FfiError>', '.encode_to_vec()')
        SDK['test_anchor'](ffi, 'src/client.rs::' + boundary, 'Err(FfiError::Codec(')
        SDK['test_anchor'](ROOT / 'crates/tinkle-sdk', test)
    for module in ('client', 'chats', 'chats/local', 'thread_messages'):
        text = SDK['RUST_TOKENS'].sub(' ', (ffi / f'src/{module}.rs').read_text())
        require(not re.search(r'\bfn\s+(?:load_chats|load_messages|lookup_messages|load_thread_messages|'
                              r'subscribe_dialog_pages|subscribe_history_pages)\s*\(', text),
                f'review retired page exports: {module}')


# The pinned pair cannot establish the current implementation of a refusal.
ARCHIVED_REFUSALS = set('''boostsapplyboosts callscancelscheduledgroupcall callscreategroupcall
    callsinvitegroupcallparticipants callsjoingroupcall callsleavegroupcall callsrestartgroupcallconnection
    callsstartscheduledgroupcall messagescreatechat messagesdeletehistory messagessendreaction messagesstartbot
    socialdeletedaily socialdeletepost socialeditdaily socialeditpost socialmarkdailyseen socialsavedailyaspost
    socialsetpostlike'''.split())


def refused():
    ffi = ROOT / 'bindings/tinkle-sdk-ffi/src'
    catalog = (ffi / 'service_catalog.rs').read_text().split('#[cfg(test)]')[0]
    facade = (ffi / 'services.rs').read_text()
    names = set(re.findall(r'messages_(\w+)', facade.partition('community_only!(')[2].partition(');')[0]))
    require(len(names) == 4 and 'Err(crate::community::scoped_only())' in facade, 'review scoped message refusals')
    result = {'messages' + n.replace('_', '') for n in names}
    for guard in ('group_management_only', 'community_only'):
        require(f'if {guard}(methods::$module::$constant) {{\n                    return Err(' in catalog,
                f'missing guard: {guard}')
        block = catalog.partition(f'fn {guard}(')[2].partition('matches!(')[2].partition(')')[0]
        for item in block.split(',')[1].split('|'):
            family = 'calls' if guard == 'group_management_only' else 'boosts' if item.strip() == 'APPLY_BOOSTS' else 'social'
            result.add(family + item.strip().lower().replace('_', ''))
    require(len(result) == 19, 'review scoped refusals')
    require('if external_only(methods::$module::$constant) {\n                    return Err(' in catalog,
            'missing restricted native admission')
    restricted = SDK['flow_source'](catalog).partition('fn external_only(')[2].partition('\n}')[0]
    families = {'ch': 'channels', 'help': 'help', 'pay': 'payments'}
    blocked = {families[service] + method.lower().replace('_', '')
               for service, method in re.findall(r'\b(ch|help|pay)::([A-Z_]+)', restricted)}
    require(blocked == {key.replace('/', '').lower() for key in GAPS}, 'review external native restrictions')
    result.update(blocked)
    return result


def reviewed_sources(directory):
    sources = {}
    for file, expected in REVIEW.items():
        data = (directory / file).read_bytes()
        require(hashlib.sha256(data).hexdigest() == expected, f'unreviewed generated file: {file}')
        sources[file] = data.decode('utf-8')
    return sources


def check_sign_in(swift, kotlin):
    # These native receipts are not the public Profile. Check both layouts, not just checksum names.
    for name, fields in {
        'EnrollmentSignInResult': [('isNewUser', 'Bool', 'kotlin.Boolean'), ('enrollment', 'StoredEnrollment', 'StoredEnrollment')],
        'SignInAdmission': [('userId', 'Int64', 'kotlin.Long'), ('operationId', 'String', 'kotlin.String')],
    }.items():
        left = re.findall(rf'^public struct {name}\b[^\n]*\{{(.*?)^\}}', swift, re.S | re.M)
        right = re.findall(rf'^data class {name}\s*\(([^)]*)\)', kotlin, re.M)
        require(len(left) == len(right) == 1, f'missing native receipt: {name}')
        require(re.findall(r'^    public var (.*)$', left[0], re.M) == [f'{n}: {s}' for n, s, _ in fields]
                and [f.strip() for f in right[0].split(',')] == [f'var `{n}`: {k}' for n, _, k in fields],
                f'review native receipt: {name}')


def chat_exports(ffi, ledger):
    # A local lookup or subscription is not the entry point that sends a supervised RPC.
    compact = SDK['compact']

    def source(module):
        return SDK['flow_source']((ffi / (module + '.rs')).read_text())

    def exported(text, owner, *methods):
        block = text.partition(f'#[uniffi::export(async_runtime = "tokio")]\nimpl {owner} {{')[2].partition('\n}')[0]
        code = compact(SDK['RUST_TOKENS'].sub(' ', block))
        for method in methods:
            require(compact(method) in code, f'review exported {owner}: {method}')

    chats = compact(source('chats'))
    lib = compact(source('lib'))
    client = source('client')
    exported(client, 'TinkleClient',
             'pub async fn start_direct_message_recovery(&self,owner:i64,start:DirectMessageStart,)',
             'self.inner.start_direct_message_recovery(owner,start).await.map_err(FfiError::from)',
             'inner:self.inner.subscribe_direct_message_recovery(owner).await?',
             'Ok(self.inner.accept_direct_message_gap(owner,gap_id).await?)')
    exported(client, 'DirectMessageRecoverySubscription',
             'pub async fn next(&self)->Result<Option<FfiDirectMessageRecoveryStatus>,FfiError>'
             '{Ok(self.inner.next().await?.map(Into::into))}', 'pub fn stop(&self){self.inner.stop();}')
    client_code = compact(SDK['RUST_TOKENS'].sub(' ', client))
    for derive, kind, name, fields in [
        ('Enum', 'enum', 'DirectMessageStart', 'NewConsumer,Resume,'),
        ('Enum', 'enum', 'FfiDirectMessageRecoveryState', 'Unavailable,Connecting,CatchingUp,Ready,Gap,Failed,'),
        ('Record', 'struct', 'FfiDirectMessageRecoveryStatus',
         'pubstate:FfiDirectMessageRecoveryState,pubgap_id:Option<i64>,'),
    ]:
        require(f'#[derive(Debug,Clone,Copy,uniffi::{derive})]pub{kind}{name}{{{fields}}}' in client_code,
                f'review direct message recovery shape: {name}')
    require('pubusechats::activity::*;' in lib and 'pubusechats::ChannelHistoryScope;' in lib and
            all(f'mod{name};' in chats for name in ('activity', 'local', 'mutations')) and
            '#[path="channel.rs"]modchannel;pubusechannel::ChannelHistoryScope;' in compact(source('chats/mutations')),
            'missing chat exports')
    channel = source('chats/channel')
    require('#[uniffi::remote(Enum)]enumChannelHistoryScope{ForMe,ForEveryone,}' in compact(channel),
            'review channel history scopes')
    scope_test = SDK['test_anchor'](ffi.parent, 'src/chats/channel.rs::channel_history_scopes_are_distinct_and_round_trip',
        calls=('for scope in [ChannelHistoryScope::ForMe, ChannelHistoryScope::ForEveryone]',
               '<ChannelHistoryScope as Lower<Tag>>::lower(scope)', '<ChannelHistoryScope as Lift<Tag>>::try_lift(bytes)',
               'assert_eq!(lifted, scope)'))
    exported(channel, 'Chat',
             'pub async fn read_channel_through(&self,message_id:i64)->Result<bool,FfiError>{Ok(self.inner.read_channel_through(message_id).await?)}',
             'pub async fn delete_channel_messages(&self,message_ids:Vec<i64>,control:Option<Arc<MessageMutationControl>>,)'
             '->Result<u32,FfiError>{Ok(self.inner.delete_channel_messages(message_ids,token(control)?).await?)}',
             'pub async fn clear_channel_history(&self,max_id:i64,scope:ChannelHistoryScope,control:Option<Arc<MessageMutationControl>>,)'
             '->Result<bool,FfiError>{Ok(self.inner.clear_channel_history(max_id,scope,token(control)?).await?)}')
    for kind, key in [('notification', 'category'), ('privacy', 'topic')]:
        name = f'local_{kind}_preference'
        exported(source('preferences'), 'TinkleClient', f'pub async fn {name}(',
                 f'.core_client().account().{name}(owner,{key}.into()).await?.map(|r|Local{kind.title()}Preference'
                 '{fresh:r.fresh,value:r.value.into(),})')
    exported(source('preferences'), 'TinkleClient',
             '.core_client().account().local_sensitive_content(owner).await?',
             '.core_client().account().local_session_summaries(owner).await?',
             '.core_client().account().change_sensitive_content(owner,desired).await?')
    SDK['check_function'](source('account'), 'subscribe_session_state',
                          'self.core_client().subscribe_session_state().await')
    directory = source('directory')
    for name, args in [('local_contacts', 'text,offset,limit'), ('local_saved_contacts', 'text,offset,limit'),
                       ('local_blocked_peers', 'offset,limit'), ('local_users', 'ids'), ('local_user_profile', 'user_id')]:
        exported(directory, 'TinkleClient', f'pub async fn {name}(')
        SDK['check_function'](directory, name, f'.core_client().{name}(owner,{args}).await?')
    exported(source('chats/local'), 'Chat',
             'pub async fn local_message(&self,id:i64)->Result<LocalMessageLookup,FfiError>{Ok(self.inner.local_message(id).await?)}',
             'pub async fn local_messages_by_id(&self,ids:Vec<i64>,)'
             '->Result<LocalMessageLookup,FfiError>{Ok(self.inner.local_messages_by_id(ids).await?)}')
    exported(source('chats/local'), 'TinkleClient', 'pub async fn search_local_messages(&self,query:LocalMessageSearch,'
             'cursor:Option<String>,limit:u32,)->Result<LocalMessagePage,FfiError>'
             '{Ok(self.core_client().search_local_messages(query,cursor,limit).await?)}')
    exported(source('chats/local'), 'MessageThread', 'pub async fn local_messages(&self,cursor:Option<String>,limit:u32,)'
             '->Result<LocalThreadPage,FfiError>{Ok(self.inner.local_messages(cursor,limit).await?)}')
    exported(source('chats/engagement'), 'TinkleClient', 'pub async fn local_recent_reactions(&self)'
             '->Result<LocalRecentReactions,FfiError>{let recent=self.core_client().local_recent_reactions().await?;')
    exported(source('chats/engagement'), 'TinkleClient', 'pub async fn local_sticker_library(&self)'
             '->Result<LocalStickerLibrary,FfiError>{Ok(self.core_client().local_sticker_library().await?)}')
    exported(source('chats/sticker_packs'), 'TinkleClient',
             'pub async fn local_sticker_packs(&self,collection:StickerPackCollection,filter:StickerPackFilter,'
             'cursor:Option<String>,limit:u32,)->Result<LocalStickerPackPage,FfiError>'
             '{Ok(self.core_client().local_sticker_packs(collection,filter,cursor,limit).await?)}')
    pack_source = source('chats/sticker_packs')
    require('pubmodsticker_packs;' in chats, 'missing sticker pack exports')
    for operation in [*STICKER_DISCOVERY.values(), 'localStickerPack', 'searchLocalStickerPacks',
                      'localOwnedSticker', 'requestOwnedSticker']:
        name = SDK['snake'](operation)
        exported(pack_source, 'TinkleClient', f'pub async fn {name}(')
        SDK['check_function'](pack_source, name, f'self.core_client().{name}(', '.await?', forbidden=('Vec<u8>',))
    for key in STICKER_DISCOVERY:
        require(ledger['rpcs'][f'/tinkle.v1.StickersService/{key}']['application'] == 'focused',
                f'missing sticker discovery workflow: {key}')
    exported(source('chats/engagement'), 'TinkleClient', 'pub async fn local_call_lists(&self)'
             '->Result<LocalCallLists,FfiError>{Ok(self.core_client().local_call_lists().await?)}')
    require('pubmodcall_history;' in chats, 'missing call feedback module')
    exported(source('chats/call_history'), 'TinkleClient',
             'Ok(self.core_client().local_call_page(page).await?)',
             'Ok(self.core_client().remove_call_entry(owner,call).await?)',
             'Ok(self.core_client().rate_call(owner,call,stars).await?)',
             'Ok(self.core_client().has_call_quality(call).await?)',
             'Ok(self.core_client().share_call_quality(owner,call,consent).await?)')
    exported(source('chats/call_history'), 'Chat', 'Ok(self.inner.local_call_summary(message_id).await?)')
    exported(source('chats/engagement'), 'TinkleClient', 'pub async fn local_daily_tray(&self)'
             '->Result<LocalDailyTray,FfiError>{Ok(self.core_client().local_daily_tray().await?)}')
    for name in ('local_dailies', 'local_daily_archive', 'local_posts', 'local_post_feed'):
        scoped = name in ('local_dailies', 'local_posts')
        args = 'author:i64,' if scoped else ''
        call = 'author,' if scoped else ''
        exported(source('social'), 'TinkleClient', f'pub async fn {name}(&self,{args}cursor:Option<String>,limit:u32,)'
                 f'->Result<LocalPublications,FfiError>{{Ok(self.core_client().{name}({call}cursor,limit).await?)}}')
    exported(source('chats/engagement'), 'TinkleClient', 'pub async fn local_billing_summary(&self)'
             '->Result<LocalBillingSummary,FfiError>{Ok(self.core_client().local_billing_summary().await?)}')
    billing = re.sub(r'}\s*,\s*\)', '})', source('billing/workflow'))
    exported(billing, 'TinkleClient',
             'pub async fn local_billing_details(&self)->Result<LocalBillingDetails,FfiError>{Ok(self.core_client().local_billing_details().await?)}',
             'letclient=self.core_client().clone();controlled(control,asyncmove{client.lookup_invoice(owner,invoice_id).await}).await',
             'pub fn install_lab_billing(', 'pub fn retire_lab_billing(',
             'letdevice=self.billing_device(owner)?;controlled(None,asyncmove{client.redeliver_purchase(owner,&*device,evidence).await}).await')
    for method in ('reserve_premium', 'buy_premium', 'restore_premium', 'review_refund', 'confirm_refund'):
        args = ('payment_id,revision,' if method.endswith('_refund') else
                'reserved_invoice_id.as_deref(),' if method == 'buy_premium' else '')
        exported(billing, 'TinkleClient',
                 'letclient=self.core_client().clone();letdevice=self.billing_device(owner)?;'
                 f'controlled(control,asyncmove{{client.{method}(owner,{args}&*device).await}}).await')
    for record, fields in [
        ('LocalBillingSummary', 'revision:i64,coverage:Option<LocalPremiumCoverage>,payments:Option<Vec<LocalPayment>>'),
        ('LocalPremiumCoverage', 'revision:u64,premium_until:Option<i64>,checkout_unresolved:bool,reserved_store:Option<i32>,'
                                 'reservation_expires_at:Option<i64>,can_request_checkout:bool,sources:Vec<LocalPremiumSource>'),
        ('LocalPremiumSource', 'origin:i32,product_id:String,state:i32,covered_until:Option<i64>,auto_renews:Option<bool>'),
        ('LocalPayment', 'payment_id:String,revision:u64,origin:i32,product_id:String,state:i32,currency:Option<String>,'
                         'minor_units:Option<i64>,invoice_id:Option<String>,billing_source_id:Option<String>,refund_id:Option<String>,'
                         'refund_revision:Option<u64>,refund_state:Option<i32>'),
        ('LocalDailyBadge', 'user_id:i64,unseen:bool,expires_at_millis:i64'),
        ('LocalDailyTray', 'revision:i64,authors:Option<Vec<LocalDailyBadge>>'),
        ('LocalCallHistoryEntry', 'id:i64,group:bool,peer_id:i64,event:String,ended_at_millis:i64,duration_seconds:Option<u32>'),
        ('LocalActiveCall', 'id:i64,peer_id:i64,incoming:bool,state:String,expires_at_millis:Option<i64>,video:bool,relay_supported:bool'),
        ('LocalCallLists', 'revision:i64,history:Option<Vec<LocalCallHistoryEntry>>,active:Option<Vec<LocalActiveCall>>'),
    ]:
        require(f'#[uniffi::remote(Record)]struct{record}{{{fields},}}' in compact(source('chats/engagement')),
                f'review local snapshot shape: {record}')
    for record, fields in [
        ('LocalSticker', 'id:i64,version:u64,file:i64,emoji:String'),
        ('LocalStickerPack', 'id:i64,owner_id:i64,pack_revision:u64,kind:i32,name:String,stickers:Option<Vec<LocalSticker>>'),
        ('LocalStickerLibrary', 'revision:i64,installed:Option<Vec<LocalStickerPack>>,recent:Option<Vec<LocalSticker>>,'
                                'favorites:Option<Vec<LocalSticker>>'),
    ]:
        require(f'#[uniffi::remote(Record)]struct{record}{{{fields},}}' in compact(source('chats/engagement')),
                f'review local sticker shape: {record}')
    exported(source('chats/engagement'), 'TinkleClient', 'pub async fn local_boost_policy(&self)'
             '->Result<LocalBoostPolicy,FfiError>{Ok(self.core_client().local_boost_policy().await?)}')
    require('#[uniffi::remote(Record)]structLocalBoostPolicy{revision:i64,extra_shared_pins:Option<u32>,}'
            in compact(source('chats/engagement')), 'review local boost policy')
    exported(source('chats/engagement'), 'TinkleClient', 'pub async fn local_boost_inventory(&self)'
             '->Result<LocalBoostInventory,FfiError>{Ok(self.core_client().local_boost_inventory().await?.into())}')
    require(CANDIDATES['Boosts'] == {'ApplyBoosts': 'submitBoostAssignment',
                                     'ListBoosts': 'Chat.requestBoostContributors',
                                     'GetUserBoosts': 'Chat.requestBoostLookup'}, 'boost command mapping drift')
    exported(source('community'), 'TinkleClient',
             'pub async fn local_boost_change(&self)->Result<LocalBoostChange,crate::FfiError>',
             'let change=self.core_client().local_boost_change().await?;',
             'Some(BoostRoom::Group(id))=>(Some(id),None)', 'Some(BoostRoom::Channel(id))=>(None,Some(id))',
             'owner_revision:change.pending.map(|item|item.owner_revision)',
             'pub async fn submit_boost_assignment(&self,owner:i64,owner_revision:u64,selection:BoostSelection,retry:bool,)'
             '->Result<(),FfiSendError>', 'BoostSelection::Release=>None',
             'BoostSelection::Group{id}=>Some(BoostRoom::Group(id))', 'BoostSelection::Channel{id}=>Some(BoostRoom::Channel(id))',
             'self.core_client().submit_boost_assignment(owner,owner_revision,destination,retry).await?')
    require('#[derive(uniffi::Record)]pubstructLocalBoostChange{pubrevision:i64,pubowner_revision:Option<u64>,'
            'pubgroup_id:Option<i64>,pubchannel_id:Option<i64>,}' in compact(source('community')), 'review boost change')
    exported(source('chats/engagement'), 'Chat', 'pub async fn local_boost_status(&self,channel:bool)'
             '->Result<LocalBoostStatus,FfiError>{Ok(self.inner.local_boost_status(channel).await?)}')
    exported(source('chats/engagement'), 'Chat',
             'pub async fn local_boost_contributors(&self,channel:bool,)->Result<LocalBoostContributors,FfiError>'
             '{Ok(self.inner.local_boost_contributors(channel).await?)}',
             'pub async fn request_boost_contributors(&self,channel:bool,after:Option<i64>,)->Result<(),FfiError>'
             '{Ok(self.inner.request_boost_contributors(channel,after).await?)}',
             'pub async fn request_boost_lookup(&self,channel:bool,user_id:i64)->Result<(),FfiError>'
             '{Ok(self.inner.request_boost_lookup(channel,user_id).await?)}')
    require('#[uniffi::remote(Record)]structLocalBoostContributors{revision:i64,room_revision:Option<u64>,'
            'page_basis:Option<i64>,user_ids:Vec<i64>,has_more:bool,user_id:Option<i64>,boosting:Option<bool>,}'
            in compact(source('chats/engagement')), 'review local contributor disclosure')
    require('#[uniffi::remote(Record)]structLocalBoostStatus{revision:i64,room_revision:Option<u64>,'
            'active_boost_count:Option<u64>,shared_pin_limit:Option<u32>,}'
            in compact(source('chats/engagement')), 'review local room boost status')
    require('#[derive(uniffi::Record)]pubstructLocalBoostInventory{pubrevision:i64,pubowner_revision:Option<u64>,'
            'pubexpires_at:Option<i64>,pubgroup_id:Option<i64>,pubchannel_id:Option<i64>,}'
            in compact(source('chats/engagement')), 'review local boost inventory')
    activity = source('chats/activity')
    declarations = compact(activity)
    require('#[uniffi::remote(Enum)]enumChatActivityAction{Typing,RecordAudio,UploadPhoto,UploadDocument,'
            'RecordVideo,UploadVideo,RecordRound,UploadRound,ChooseSticker,Cancel,}' in declarations, 'review activity actions')
    for record, fields in [
        ('ChatActivity', 'actor_id:i64,action:ChatActivityAction,expires_at_seconds:i64,expires_at_nanos:i32'),
        ('ChatActivitySnapshot', 'owner:i64,target_key:String,thread_root_id:Option<i64>,activities:Vec<ChatActivity>'),
        ('ChatOnlineCountSample', 'count:i32,sampled_at_seconds:i64,sampled_at_nanos:i32'),
        ('ChatOnlineCountSnapshot', 'owner:i64,target_key:String,kind:ChatKind,sample:Option<ChatOnlineCountSample>'),
    ]:
        require(f'#[uniffi::remote(Record)]struct{record}{{{fields},}}' in declarations, f'review activity shape: {record}')
    for owner in ('Chat', 'MessageThread'):
        exported(activity, owner, 'pub async fn send_activity(&self,action:ChatActivityAction)->Result<bool,FfiError>'
                 '{Ok(self.inner.send_activity(action).await?)}')
    for kind, operation in [('ChatActivity', 'observe_activity'), ('ChatOnlineCount', 'observe_online_count')]:
        handle = kind + 'Subscription'
        require(f'#[derive(uniffi::Object)]pubstruct{handle}(core::{handle});' in declarations, handle)
        for owner in (('Chat', 'MessageThread') if kind == 'ChatActivity' else ('Chat',)):
            exported(activity, owner, f'pub async fn {operation}(&self)->Result<Arc<{handle}>,FfiError>'
                     f'{{Ok(Arc::new({handle}(self.inner.{operation}().await?,)))}}')
        exported(activity, handle, f'pub fn is_current(&self,snapshot:{kind}Snapshot)->bool{{self.0.is_current(&snapshot)}}',
                 f'pub async fn next(&self)->Result<Option<{kind}Snapshot>,FfiError>'
                 '{Ok(self.0.next().await?)}', 'pub fn stop(&self){self.0.stop();}')
    delivery = SDK['test_anchor'](ffi.parent, 'src/chats/activity.rs::activity_delivery_checks_accept_owned_snapshots_synchronously',
        calls=('fn(&ChatActivitySubscription, ChatActivitySnapshot) -> bool = ChatActivitySubscription::is_current',
               'fn(&ChatOnlineCountSubscription, ChatOnlineCountSnapshot) -> bool = ChatOnlineCountSubscription::is_current',
               'thread_root_id: Some(i64::MAX - 1)', 'assert_eq!(lifted, snapshot)',
               'for sample in [ None, Some(ChatOnlineCountSample { count: 0', 'assert_eq!(lifted, row)'))
    for key, worker, reader in [
        ('ChannelsService/GetChannelMessages', 'updates/channel::refresh_channel', 'chats/messages::local_messages_by_id'),
        ('MessagesService/GetRoomOnlineCount', 'chats/activity/sampling::sample', 'chats/activity::observe_online_count'),
    ]:
        row = ledger['rpcs']['/tinkle.v1.' + key]
        require(row['application'] == row['execution'] == 'focused' and row['execution_owner'] == worker
                and row['application_owner'] == reader, f'review supervised reader: {key}')
    return dict(scope_test=scope_test, delivery_test=delivery, thread_command='MessageThread.sendActivity',
                direct_messages=['startDirectMessageRecovery', 'subscribeDirectMessageRecovery', 'acceptDirectMessageGap'],
                delivery_checks=['ChatActivitySubscription.isCurrent', 'ChatOnlineCountSubscription.isCurrent'],
                local_search='searchLocalMessages', local_thread='MessageThread.localMessages', recents='localRecentReactions',
                sticker_library='localStickerLibrary', call_lists='localCallLists', call_page='localCallPage',
                call_summary='Chat.localCallSummary', quality_available='hasCallQuality', daily_tray='localDailyTray',
                sticker_pack_pages='localStickerPacks',
                billing_summary='localBillingSummary',
                boost_policy='localBoostPolicy', boost_inventory='localBoostInventory',
                boost_change='localBoostChange',
                boost_status='Chat.localBoostStatus',
                boost_contributors='Chat.localBoostContributors',
                local_lookup='Chat.localMessagesById', observers=['Chat.observeActivity', 'MessageThread.observeActivity',
                                                                  'Chat.observeOnlineCount'])


def check_commands(ffi, ledger, service, commands):
    require(not commands.keys() & BASE_CANDIDATES[service].keys(), 'duplicate chat candidate')
    base = {**CURRENT_MESSAGES, 'GetMessages': 'wakePush'} if service == 'Messages' else BASE_CANDIDATES[service]
    require(CANDIDATES[service] == {**base, **commands, **ROOM_COMMANDS[service], **MEDIA_PATHS[service]},
            f'candidate drift: {service}')
    for method, path in commands.items():
        row = ledger['rpcs'][f'/tinkle.v1.{service}Service/' + method]
        require(row['execution'] == row['application'] == 'focused' and row['execution_owner'] == row['application_owner'],
                f'expected direct command: {method}')
        module, operation = row['application_owner'].split('::')
        if service == 'Channels':
            require(module == 'chats/mutations/channel', f'wrong channel owner: {method}')
            module = 'chats/channel'
        source = SDK['flow_source']((ffi / (module + '.rs')).read_text())
        name, _, case = path.partition(':')
        owner = 'TinkleClient' if case else 'Chat'
        block = source.partition(f'#[uniffi::export(async_runtime = "tokio")]\nimpl {owner} {{')[2].partition('\n}')[0]
        export = 'own_dialog' if case else operation
        require(f'pub async fn {export}(' in block, f'missing exported {path}')
        if case:
            field = {'Pin': 'pinned', 'MoveToSpace': 'space_id'}[case]
            require(name == 'ownDialog' and operation == 'own_dialog_command', f'wrong dialog entry: {method}')
            SDK['check_function'](block, export, f'OwnDialogAction::{case}{{{field}}}=>Command::{case}{{{field}}}',
                                  'c.own_dialog_command(owner,peer,cmd).await?')
        else:
            require(name.startswith('Chat.') and SDK['snake'](name[5:]) == operation, f'wrong chat entry: {method}')
            SDK['check_function'](block, operation, f'self.inner.{operation}(', '.await?')


def community_exports(ffi, ledger):
    """Check the typed calling boundary separately from the method's receipt owner."""
    require(CANDIDATES['Bots'] == ROOM_COMMANDS['Bots'], 'bot command mapping drift')
    exports = {}
    modules = SDK['flow_source']((ffi / 'chats.rs').read_text())
    for module, core_module, services, reads in [
        ('rooms', 'chats/room_commands', ('Messages', 'Channels'), ['Chat.localRoomDetails', 'Chat.localRoomMember',
                                                                    'Chat.localRoomMembers', 'Chat.localJoinRequests']),
        ('bot_settings', 'chats/bot_settings', ('Bots',), ['localOwnedBots', 'localBotSettings', 'requestBotSettings']),
    ]:
        code = SDK['flow_source']((ffi / 'chats' / f'{module}.rs').read_text())
        core = (ROOT / 'crates/tinkle-sdk/src' / f'{core_module}.rs').read_text()
        require(f'pub mod {module};' in modules, f'missing community module: {module}')
        exports[module] = reads

        def check_export(name):
            chat = name.startswith('Chat.')
            owner, receiver = ('Chat', 'self.inner') if chat else ('TinkleClient', 'self.core_client()')
            block = code.partition(f'#[uniffi::export(async_runtime = "tokio")]\nimpl {owner} {{')[2].partition('\n}')[0]
            operation = SDK['snake'](name.removeprefix('Chat.'))
            require(f'pub async fn {operation}(' in block, f'missing exported {name}')
            SDK['check_function'](block, operation, f'{receiver}.{operation}(', '.await?', forbidden=('Vec<u8>',))
            return operation

        for name in reads:
            check_export(name)
        for service in services:
            for method, name in ROOM_COMMANDS[service].items():
                key = f'{service}/{method}'
                row = ledger['rpcs'][f'/tinkle.v1.{service}Service/{method}']
                require(row['execution'] == row['application'] == 'focused', f'missing community evidence: {key}')
                operation = check_export(name)
                adapter = row['adapter']
                if key == 'Channels/CheckUsername':
                    owner = f'{core_module}::{operation}'
                    dispatch = f'.call_initialized(channel::{adapter.upper()},'
                else:
                    # Shared receipt evidence cannot distinguish RPCs; check each typed call, even for renameRoom.
                    owner = 'sending/direct::call'
                    receiver = 'api' if service == 'Channels' and name.startswith('Chat.') else service.lower()
                    request = row['request'].replace('TTL', 'Ttl')
                    dispatch = f'.{receiver}().{adapter}(p::{request}{{'
                require(row['execution_owner'] == row['application_owner'] == owner,
                        f'wrong community delegate: {key} -> {name}: expected ledger owner {owner}')
                try:
                    SDK['check_function'](core, operation, dispatch)
                except ValueError as error:
                    raise ValueError(f'wrong community delegate: {key} -> {name}: {error}') from error
    SDK['test_anchor'](ffi.parent, 'src/chats/rooms.rs::room_members_preserve_private_fields_and_full_width_ids',
                       calls=('<LocalRoomMembers as Lift<Tag>>::try_lift(wire)',
                              '<ParticipantHistoryDeletion as Lift<Tag>>::try_lift(wire)'))
    SDK['test_anchor'](ffi.parent, 'src/chats/bot_settings.rs::bot_audiences_and_withheld_values_survive_round_trip',
                       calls=('<BotSettingKey as Lift<Tag>>::try_lift(wire)', 'Some(BotAudience::ChatParticipant)',
                              '<LocalBotSettings as Lift<Tag>>::try_lift(wire)', 'assert_eq!(value.can_send, can_send)'))
    return exports


def mobile_keys(rpcs):
    # Derive the Mobile complement from the same fixed exclusions as mobile_rows/managed_paths.
    excluded = MANAGED.keys() | HOST_MANAGED | PROTECTED.keys() | GAPS | {LOCAL}
    mobile = rpcs.keys() - excluded
    require(excluded <= rpcs.keys() and len(mobile) == 179, 'review SDK scope inventory')
    return mobile


def media_exports(ffi, ledger):
    for service, paths in MEDIA_PATHS.items():
        for method, name in paths.items():
            row = ledger['rpcs'][f'/tinkle.v1.{service}Service/{method}']
            require(row['application'] == 'focused' and CANDIDATES[service][method] == name,
                    f'missing media path: {service}/{method}')
    for module, class_name, methods in [
        ('transfers/viewer', 'TinkleClient', {'open_media': '.open_media(owner,reference.into(),control.token())',
                                             'download_media': '.download_media(owner,reference.into(),control.token())'}),
        ('transfers/progress', 'TinkleClient', {'local_transfers': '.local_transfers(owner)',
                                               'subscribe_transfers': '.subscribe_transfers(owner)',
                                               'check_file_upload': '.check_file_upload(owner,id)',
                                               'abort_file_upload': '.abort_file_upload(owner,id,revision)'}),
        ('schedules', 'TinkleClient', {f'schedule_{op}': f'.schedule_{op}(owner,target(peer)?,operation_id'
                                      for op in ('lookup', 'cancel', 'reschedule', 'inspect', 'dismiss')}),
        ('transfers/upload_origin', 'TinkleClient', {'adopt_upload': '.adopt_upload(origin,checkpoint)'}),
        ('photo_replacement/operation', 'ProfilePhotoIntent', {'check': 'self.take()?.check()', 'cancel': 'self.take()?.cancel()',
                                                               'discard': 'self.take()?.discard()', 'dismiss': 'self.take()?.dismiss()'}),
        ('photo_replacement/visual_job', 'VisualJobIntent', {'check': 'self.take()?.check()', 'cancel': 'self.take()?.cancel()',
                                                           'attempt': 'self.take()?.attempt()', 'discard': 'self.take()?.discard()',
                                                           'dismiss': 'self.take()?.dismiss()'}),
        ('photo_replacement/visual_job', 'TinkleClient', {'verify_empty_visual_slot': '.verify_empty_visual_slot(origin,slot)',
            'prepare_room_photo': '.prepare_room_photo(owner,room_id,channel,preparation)',
            'upload_sticker_image': '.upload_sticker_image(owner,key,bytes,control.token())',
            'prepare_visual_job': '.prepare_visual_job(owner,command.into())',
            'adopt_visual_job': '.restore_visual_job(record,Some(progress))',
            'reopen_visual_job': '.restore_visual_job(record,None)'}),
        ('attachments', 'TinkleClient', {'admit_attachment_writer': '.admit_attachment_writer('}),
        ('publications', 'TinkleClient', {
            'stage_prepared_publication': '.stage_prepared_publication(owner,kind.into(),prepared_sources(items,1..=10)?)',
            'submit_prepared_publication': '.submit_prepared_publication(owner,kind.into(),prepared_sources(items,1..=10)?',
            'local_publication_draft': '.local_publication_draft(owner,kind.into())',
            'stage_publication_selection': 'DraftChange::Stage{handles,preparations,}',
            'remove_publication_item': 'DraftChange::Remove{handle}',
            'submit_publication_draft': 'DraftChange::Submit{order:input.order,caption:input.caption,audience:input.audience.into()',
            'retry_publication_draft': '.change_publication_draft(owner,kind.into(),basis,DraftChange::Retry)'}),
        ('chats/attachments', 'Chat', {'local_attachment': '.local_attachment(lane(sticker))',
            'send_attachments': '.send_attachments(handles)', 'send_sticker': '.send_sticker(asset_id,version)',
            **{f'{name}_attachment': f'.attachment_action(lane(sticker),operation_id,revision,Command::{action})'
               for name, action in [('check', 'Query'), ('retry', 'Retry'), ('cancel', 'Cancel')]}}),
        ('chats/writers', 'Chat', {'send_text': 'self.inner.send_text(text)', 'send_reply': 'AuthoredSendInput::Reply',
                                   'pending_text': '.pending_text()', 'resume_text': '.resume_text(operation_id)',
                                   'send_poll': 'AuthoredSendInput::Poll', 'send_daily_reply': '.send_daily_reply(text,daily_id)'}),
    ]:
        source = SDK['flow_source']((ffi / (module + '.rs')).read_text())
        block = source.partition(f'#[uniffi::export(async_runtime = "tokio")]\nimpl {class_name} {{')[2].partition('\n}')[0]
        for operation, call in methods.items():
            SDK['check_function'](block, operation, 'pubasyncfn' + operation, call, '.await')
    for module, parameters, checks, names in [
        ('attachments/tests', 'case',
         ('client.send_album(', 'assert_eq!(item.media,Some(expected.try_into().unwrap()))',
          'assert!(!keys.contains(&item.idempotency_key))', 'client.cancel_attachment(',
          'assert_eq!(job.request,held.request)'),
         ('album_preserves_order_and_settles_commit_or_explicit_cancel',
          'album_denial_unavailability_and_reordered_receipts_never_confirm_delivery')),
        ('actions/tests/visual', 'method,command.clone(),case',
         ('client.sending_dispatch_visual_action(', 'assert_eq!(call.payload,original.request)',
          'assert_eq!(call.payload,expected.selector)', 'assert_eq!(job.request,original.request)'),
         ('visual_first_dispatch_and_cancel_settle_the_original_job',
          'visual_first_dispatch_retains_unconfirmed_failures_without_replay')),
    ]:
        require('mod connected;' in SDK['flow_source']((ffi / f'{module}.rs').read_text()),
                f'missing connected {module} fixtures')
        tests = (ffi / module / 'connected.rs').read_text()
        SDK['check_function'](tests, 'exchange', 'peer.hold(&mutattempt)', *checks)
        for name, cases in zip(names, ['Commit,Case::CancelPending,Case::DropWaiter',
                                       'Denied,Case::Unavailable,Case::Malformed']):
            SDK['check_function'](tests, name, f'forcasein[Case::{cases}]', f'bounded(exchange({parameters})).await')
    require('mod connected;' in SDK['flow_source']((ffi / 'publications/tests.rs').read_text()),
            'missing prepared publication peer')
    tests = (ffi / 'publications/tests/connected.rs').read_text()
    SDK['check_function'](tests, 'initial', 'client.stage_prepared_publication(', 'client.submit_prepared_publication(',
                          'peer.hold(&mutattempt)', 'rpc::PUBLISH_DAILY', 'rpc::PUBLISH_POST',
                          'assert_eq!(receipt.request_id,key)', 'assert_eq!(receipt.daily_id,(!post).then_some(20))',
                          'assert_eq!(receipt.post_id,(dual||post).then_some(21))')
    SDK['check_function'](tests, 'first_prepared_daily_dual_and_ordered_posts_commit_exact_ids',
                          '(false,false,1),(false,true,1),(true,false,1),(true,false,10)', 'bounded(initial(post,dual,count))')
    SDK['check_function'](tests, 'displayed_draft_retries_only_the_frozen_request', 'client.submit_publication_draft(',
                          'drop(attempt)', 'client.retry_publication_draft(', 'assert_eq!(call.payload,original.payload)')
    return dict(publication='submitPublicationDraft', transfers='subscribeTransfers', media='openMedia', schedule='scheduleInspect', attachments='Chat.localAttachment',
                visual_job='VisualJobIntent.check', authored='Chat.localAuthoredSend')


def group_call_exports(ffi):
    for module, receiver, checks in [
        ('group_membership/directory', 'TinkleClient', {
            'local_room_calls': '.local_room_calls(room_id,channel)',
            'local_call_invitations': '.local_call_invitations()',
            'local_joined_room': '.local_joined_room(owner,call_id,participant_id)',
            'decline_room_invitation': '.decline_invitation(call_id,invitation_id,invite_revision)',
            'set_room_call_title': 'Edit::Title(title)',
            'set_room_call_reminder': 'Edit::Reminder{revision:reminder_revision,enabled,}',
            'set_room_call_settings': 'Edit::Settings{join_as_listener,allow_presentation,}',
        }),
        ('group_membership/media', 'GroupMembershipEndpoint', {
            'change_participant': '.change_participant(target,revision,actor_revision,change)',
            'media_plan': '.media_plan(microphone,camera,screen)', 'negotiate': '.negotiate(offer,tracks)',
            'report_media': '.report_media(mids)', 'list_presentations': '.list_presentations()',
            'start_presentation': '.start_presentation(consent)', 'stop_presentation': '.stop_presentation(id)',
        }),
        ('direct_calls', 'DirectSignalLane', {
            'list_presentations': '.list_presentations()', 'start_presentation': '.start_presentation(consent)',
            'stop_presentation': '.stop_presentation(id)',
        }),
    ]:
        source = SDK['flow_source']((ffi / (module + '.rs')).read_text())
        block = source.partition(f'#[uniffi::export(async_runtime = "tokio")]\nimpl {receiver} {{')[2].partition('\n}')[0]
        for name, call in checks.items():
            SDK['check_function'](block, name, 'pubasyncfn' + name, call, forbidden=('call_raw(', 'Vec<u8>'))
    return dict(room_calls=['localRoomCalls', 'localCallInvitations', 'localJoinedRoom'])


def source_audit(ledger, document=None) -> dict:
    """Check new RPC entry points against the SDK and exported Rust, without a generated graph."""
    ffi = ROOT / 'bindings/tinkle-sdk-ffi/src'
    exports = chat_exports(ffi, ledger)
    help_source = SDK['flow_source']((ffi / 'help.rs').read_text())
    SDK['check_function'](help_source, 'local_help', 'self.core_client().local_help(owner,&language).await?')
    SDK['check_function'](help_source, 'subscribe_help_revisions', '.subscribe_help_revisions(owner).await?')
    SDK['check_function'](help_source, 'next', 'self.inner.next().await?')
    SDK['check_function'](help_source, 'stop', 'self.inner.stop()', sync=True)
    exports.update(group_call_exports(ffi))
    check_encoded_reads()
    require(refused() == ARCHIVED_REFUSALS | {key.replace('/', '').lower() for key in GAPS},
            'review current refusal inventory')
    check_commands(ffi, ledger, 'Channels', CHANNEL_COMMANDS)
    check_commands(ffi, ledger, 'Messages', CHAT_COMMANDS)
    stickers = SDK['flow_source']((ffi / 'chats/sticker_commands.rs').read_text())
    SDK['test_anchor'](ffi.parent, 'src/chats/sticker_commands.rs::sticker_command_values_round_trip_in_display_order',
                       calls=('<StickerPackKind as Lift<Tag>>::try_lift(wire)',
                              '<CreatedStickerPack as Lift<Tag>>::try_lift(wire)',
                              '<Vec<StickerPin> as Lift<Tag>>::try_lift(wire)'))
    block = stickers.partition('#[uniffi::export(async_runtime = "tokio")]\nimpl TinkleClient {')[2].partition('\n}')[0]
    require(CANDIDATES['Stickers'] == BASE_CANDIDATES['Stickers'] | SDK['STICKER_COMMANDS']
            | MEDIA_PATHS['Stickers'] | STICKER_DISCOVERY,
            'sticker command mapping drift')
    for method, name in SDK['STICKER_COMMANDS'].items():
        row = ledger['rpcs']['/tinkle.v1.StickersService/' + method]
        require(row['application_scope'] == 'sticker-withdrawal' and row['execution'] == 'focused', name)
        op = SDK['snake'](name)
        SDK['check_function'](block, op, 'pubasyncfn' + op, 'self.core_client().' + op + '(', '.await?')
    exports.update(community_exports(ffi, ledger))
    reports = SDK['flow_source']((ffi / 'analytics.rs').read_text())
    require('mod analytics;' in SDK['flow_source']((ffi / 'lib.rs').read_text()), 'missing analytics module')
    block = reports.partition('#[uniffi::export(async_runtime = "tokio")]\nimpl TinkleClient {')[2].partition('\n}')[0]
    exports['analytics'] = ['localAnalytics', 'requestAnalyticsAccess', 'requestAnalyticsSummary',
                            'requestAnalyticsSeries', 'resumeAnalyticsSeries']
    SDK['check_function'](block, 'analytics_current', 'self.core_client().analytics_current(owner,revision)', sync=True)
    SDK['test_anchor'](ffi.parent, 'src/analytics.rs::analytics_control_cancels_before_dispatch_and_during_wait',
                       calls=('control.cancel()', 'cancel.cancel()', 'Err(FfiError::Cancelled)'))
    for name in exports['analytics']:
        operation = SDK['snake'](name)
        SDK['check_function'](block, operation, 'letclient=self.core_client().clone();', 'controlled(control,asyncmove{',
                              f'client.{operation}(owner,query', '.await',
                              forbidden=('Vec<u8>', 'pending_token'))
    for method in ('GetAnalyticsAccess', 'GetAnalyticsSeries', 'GetChannelStats', 'GetGroupStats',
                   'GetMessageStats', 'GetPollStats', 'GetDailyStats', 'GetPostStats'):
        row = ledger['rpcs'][f'/tinkle.v1.AnalyticsService/{method}']
        expected = {'GetAnalyticsAccess': 'requestAnalyticsAccess', 'GetAnalyticsSeries': 'requestAnalyticsSeries'}.get(
            method, 'requestAnalyticsSummary:' + method.removeprefix('Get').removesuffix('Stats'))
        require(CANDIDATES['Analytics'][method] == expected, f'wrong report delegate: {method}')
        require(row['application'] == row['execution'] == 'focused' and
                row['execution_owner'].startswith('chats/analytics'), f'missing report evidence: {method}')
    exports.update(media_exports(ffi, ledger))
    paths = {f'{s}/{m}': path for s, group in CANDIDATES.items() for m, path in group.items()}
    rpcs = {p.removeprefix('/tinkle.v1.').replace('Service/', '/'): row for p, row in ledger['rpcs'].items()}
    # Verification follows the provider callback. Only an original lookup can run
    # during recovery; it neither requests another quote nor grants a checkout.
    for path, entry in (
        ('GetInvoice', 'lookupInvoice'), ('CreateInvoice', 'reservePremium'),
        ('ClaimStoreCheckout', 'buyPremium'), ('GetPayment', 'restorePremium:Recover'),
        ('GetPaymentReceipt', 'reviewRefund'), ('GetRefund', 'reviewRefund:Lookup'),
        ('CreateRefund', 'confirmRefund'), ('VerifyStorePurchase', 'buyPremium:Purchased'),
    ):
        key = 'Payments/' + path
        row = rpcs[key]
        require((MANAGED if path == 'VerifyStorePurchase' else paths).get(key) == entry
                and row['application'] == row['execution'] == 'focused'
                and row['application_scope'] == 'private-ledger-result', f'wrong billing workflow: {key}')
    direct = SDK['flow_source']((ffi / 'direct_calls.rs').read_text())
    controls = direct.partition('#[uniffi::export(async_runtime = "tokio")]\nimpl TinkleClient {')[2].partition('\n}')[0]
    for method, name, operation in [('StartCall', 'dial', 'dial_summary(peer,video)'),
                                    ('AcceptCall', 'accept', 'answer_summary(call)'),
                                    ('CancelCall', 'cancel', 'finish(call,Terminal::Cancel,None)'),
                                    ('DeclineCall', 'decline', 'finish(call,Terminal::Decline,None)'),
                                    ('EndCall', 'hang_up', 'hang_up(call)'), ('GetCall', 'resume', 'resume_selected()')]:
        key = 'Calls/' + method
        require(SDK['snake']((MANAGED if method == 'GetCall' else paths).get(key, '')) == name + '_direct_call',
                f'wrong direct control: {key}')
        invocation = 'cmd.' + operation + '.await?' if name == 'accept' else 'cmd.while_active(cmd.' + operation + ')'
        SDK['check_function'](controls, name + '_direct_call', 'self.core_client().direct_commands(owner).await?',
                              invocation, 'DirectCallResult::project(owner,')
    SDK['owner_operation'](ROOT / 'crates/tinkle-sdk', 'direct_calls/control::answer_summary',
                           'self.answer(id).await?', 'self.while_active(self.exact(id)).await?', 'self.check_active()?')
    for name in ('GetCallConfiguration GetCall ListActiveCalls StartCall AcknowledgeIncomingCall AcceptCall '
                 'CancelCall DeclineCall EndCall GetCallConnection RestartCallConnection SendCallSignal '
                 'ListCallSignals AcknowledgeCallSignals ReportCallConnectionState SetCallMediaState').split():
        row = rpcs['Calls/' + name]
        require(row['execution'] == row['application'] == 'focused', f'missing direct call evidence: {name}')
    journal = rpcs['Messages/ListMessageChanges']
    require(MANAGED.get('Messages/ListMessageChanges') == 'reconcileNow' and journal['application'] == 'focused'
            and journal.get('application_owner') == 'client::reconcile_target_inner'
            and journal.get('application_scope') == 'target-journal-to-local', 'review managed journal trigger')
    client = SDK['flow_source']((ffi / 'client.rs').read_text())
    block = client.partition('#[uniffi::export(async_runtime = "tokio")]\nimpl TinkleClient {')[2].partition('\n}')[0]
    SDK['check_function'](block, 'reconcile_now', 'pubasyncfnreconcile_now(&self)->Result<(),FfiError>',
                          'self.inner.reconcile_now().await.map_err(FfiError::from)')
    dialogs = rpcs['Messages/GetDialogs']
    require(dialogs.get('local_push_owner') == 'mobile_push::mobile_open' and dialogs.get('local_push_test') == SDK['TOKEN']
            and 'Messages/GetDialogs' not in paths, 'missing local-only push route evidence')
    lookup = rpcs['Messages/GetMessages']
    require(lookup.get('wake_owner') == 'mobile_push::mobile_wake' and lookup.get('wake_test')
            and lookup.get('local_media_owner') == 'chats/messages::media_message' and lookup.get('local_media_test')
            and paths.get('Messages/GetMessages') == 'wakePush', 'missing independent wake and viewer evidence')
    push = SDK['flow_source']((ffi / 'mobile_push.rs').read_text())
    block = push.partition('#[uniffi::export(async_runtime = "tokio")]\nimpl TinkleClient {')[2].partition('\n}')[0]
    SDK['check_function'](block, 'open_push', 'pubasyncfnopen_push(&self,owner:i64,hint:Arc<PushHint>,platform:Arc<dynPushPlatform>,)',
                          'Result<Option<PushRoute>,FfiError>', '.mobile_open(owner,&hint.0,&Platform(platform)).await?',
                          '.map(|r|PushRoute{id:r.id,kind:r.kind,title:r.title,})')
    SDK['check_function'](block, 'wake_push', '.mobile_wake(owner,&hint.0,&Platform(platform),Duration::from_millis(budget_ms),)')
    SDK['check_function'](block, 'update_apns', '.mobile_apns(owner,device,language,&Platform(platform))')
    mobile = mobile_keys(rpcs)
    if document is not None:
        joined = mobile_rows(ledger['rpcs'], document)
        require(mobile == {p.removeprefix('/tinkle.v1.').replace('Service/', '/') for p, row in joined.items()
                           if row['scope'] == 'Mobile'}, 'mobile source join drift')
    for key, worker in WORKERS.items():
        row = rpcs[key]
        require(row.get('repair_owner', row.get('execution_owner')) == worker and row['execution'] == 'focused',
                f'missing supervised source: {key}')
    mixed = MIXED.keys() - WORKERS.keys()
    require((paths.keys() | mixed) <= mobile, 'wrong SDK candidate scope')
    require(not mixed - paths.keys() and
            all(MIXED[k] == v for k, v in ENCODED_READS.items()), 'review encoded-only reads')
    require(not paths.keys() & {'Channels/GetChannelMessages', 'Messages/GetRoomOnlineCount'}, 'supervised RPC as command')
    remaining = mobile - paths.keys() - mixed
    return dict(mapping='SDK source only', candidates=paths, chat_exports=exports, typed=len(paths), encoded_alternatives=len(mixed),
                 mixed_only=len(mixed - paths.keys()), encoded_reads=ENCODED_READS, typed_with_encoded=len(paths.keys() & mixed),
                 mobile=len(mobile), managed=len(MANAGED) + len(HOST_MANAGED),
                 workers=WORKERS, local=1, local_query=LOCAL, ledger_joined=document is not None, compatibility_only=len(remaining),
                compatibility_execution=Counter(rpcs[key]['execution'] for key in remaining))


def audit(document, directory) -> dict:
    # Join only pinned catalog facts; current Rust fixtures are not historical evidence.
    catalog = {'/tinkle.v1.' + key.replace('/', 'Service/'): {'route': row['route']}
               for key, row in SDK['inventory'](ROOT).items()}
    rows = mobile_rows(catalog, document, historical=True)
    sources = reviewed_sources(directory)
    methods, graph = bindings(sources[SWIFT], sources[KOTLIN])
    check_diagnostics(graph)
    check_sign_in(sources[SWIFT], sources[KOTLIN])
    wire = wire_methods(methods)
    denied = ARCHIVED_REFUSALS
    require((len(graph['operations']), sum('.' not in n for n in methods), len(wire), len(denied)) == (600, 453, 261, 19),
            'historical graph inventory drift')
    require(denied <= wire.keys(), 'missing compatibility refusals')
    mapped = {f'{s}/{m}': archived_path(path) for s, group in BASE_CANDIDATES.items() for m, path in group.items()}
    require(len(mapped) == 81 and len(MIXED) == 15 and MIXED.keys() <= mapped.keys(), 'historical mapping drift')
    matched = set()
    for path, row in rows.items():
        key = path.removeprefix('/tinkle.v1.').replace('Service/', '/')
        direct = key.replace('/', '').lower()
        adapter = wire.get(direct)
        if adapter:
            require(key not in PROTECTED and direct not in matched, f'unexpected wire method: {key}')
            matched.add(direct)
        typed = mapped.pop(key, None)
        mixed = archived_path(MIXED[key]) if key in MIXED else None
        row.update(native_path=typed, mixed_path=mixed, byte_adapter=adapter, refused=direct in denied)
        if row['scope'] == 'Local':
            require(not typed and not mixed, f'local query listed as RPC trigger: {key}')
            remote = review_path(graph, 'MessageThread.loadMessages')
            require(not remote['bytes'], f'unreviewed historical thread bytes: {key}')
            row['historical_remote'] = remote
            continue
        if row['scope'] == 'Managed':
            require(not typed and not mixed, f'managed trigger listed as mobile: {key}')
            if key in ARCHIVED_MANAGED:
                owner, entry = 'rust', archived_path(ARCHIVED_MANAGED[key])
                require(entry not in wire.values(), f'raw adapter as coordinator: {key}')
            else:
                require(adapter and not row['refused'], f'missing managed adapter: {key}')
                owner, entry = ('host' if key in ARCHIVED_HOST_MANAGED else 'adapter-only'), adapter
            row.update(managed_owner=owner, managed_entry=entry, surface=review_path(graph, entry))
            if key.startswith('Auth/') or entry == 'sendCode':
                row['native_scope'] = 'protected-host'
            continue
        if not typed:
            continue
        name, _, action = typed.partition(':')
        require(row['scope'] == 'Mobile' and name in methods, f'wrong native path: {key}')
        swift, kotlin = methods[name]
        surface = review_path(graph, typed)
        row.update(swift=swift, kotlin=kotlin, nested_bytes=surface['nested_bytes'], surface=surface)
        allowed = {'loadUsers': ['$result[].data.profile.photo.inlinePreview.jpeg'],
                   'loadUserProfile': ['$result.photo.inlinePreview.jpeg']}
        require(surface['bytes'] == allowed.get(name, []), f'unreviewed bytes: {key}')
        if name in ('sendingDispatchVisualAction', 'submitPreparedPublication'):
            prepare = ('sendingEnqueueVisualAction' if name == 'sendingDispatchVisualAction'
                       else 'stagePreparedPublication')
            stage = review_path(graph, prepare + ':' + action)
            require(stage['selected'] == surface['selected'] and not stage['bytes'] and not stage['handles'],
                    f'unreviewed preparation: {key}')
            row['preparation_surface'] = stage
        if mixed:
            row['mixed_surface'] = review_path(graph, mixed)
            review_mixed(graph, key, row)
        if key in ('Messages/GetDialogs', 'Messages/GetHistory', 'Messages/GetMessages'):
            row['chat_read'] = chat_evidence(key, row['mixed_surface'])
        if key in ('Auth/SignIn', 'Auth/SendCode'):
            row['native_scope'] = 'protected-host'
    require(not mapped and set(MIXED) <= {k.split('.')[2].replace('Service/', '/') for k in rows}, 'unmatched mapping')
    require(matched == wire.keys(), 'unmatched wire adapters')
    return dict(schema=SDK['VERSION'], mapping='historical-pair', rpcs=rows, graph=graph, checksums=len(graph['operations']), sources=REVIEW, wire_methods=len(wire),
                refusals=len(denied), client_methods=sum('.' not in n for n in methods))


if __name__ == '__main__':
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--source-only', action='store_true', help='current SDK candidates without a paired join')
    parser.add_argument('--mobile-ledger', type=Path, help='check current trigger labels with --source-only')
    parser.add_argument('bindings', type=Path, nargs='?', help='historical reviewed host generation directory')
    parser.add_argument('ledger', type=Path, nargs='?', help='reviewed mobile docs/contract/methods.md')
    parser.add_argument('--json', action='store_true')
    args = parser.parse_args()
    result: dict
    try:
        if args.source_only:
            if args.bindings or args.ledger:
                parser.error('--source-only takes no paired inputs')
            result = source_audit(SDK['check'](), args.mobile_ledger.read_text() if args.mobile_ledger else None)
        else:
            if args.mobile_ledger:
                parser.error('--mobile-ledger requires --source-only')
            if not args.bindings or not args.ledger:
                parser.error('supply both paired inputs or --source-only')
            result = audit(args.ledger.read_text(), args.bindings)
    except (OSError, ValueError, KeyError, IndexError) as error:
        parser.error(str(error))
    if args.json:
        print(json.dumps(result, indent=2, sort_keys=True))
    elif args.source_only:
        print('SDK source only. No paired join.')
        print({k: v for k, v in result.items() if k not in ('mapping', 'candidates')})
    else:
        print('Historical paired mapping. No native execution or acceptance.')
        print({k: result[k] for k in ('client_methods', 'checksums', 'wire_methods', 'refusals')})
        print('Scopes:', dict(Counter(r['scope'] for r in result['rpcs'].values())))
        graph = result['graph']
        print('Graph:', {k: len(v) for k, v in graph.items()})
        print('Exports with bytes:', sum(bool(o['bytes']) for o in graph['operations'].values()),
              'with error text:', sum(any(p.startswith('$error.') for p in o['strings'])
                                      for o in graph['operations'].values()))
        print('Managed:', dict(Counter(r['managed_owner'] for r in result['rpcs'].values() if r['scope'] == 'Managed')))
        mobile = [r for r in result['rpcs'].values() if r['scope'] == 'Mobile']
        print('Mobile triggers:', len(mobile), 'candidate typed paths:', sum(bool(r['native_path']) for r in mobile),
              'encoded alternatives:', sum(bool(r['mixed_path']) for r in mobile),
              'compatibility only:', sum(not r['native_path'] and not r['mixed_path'] for r in mobile))
