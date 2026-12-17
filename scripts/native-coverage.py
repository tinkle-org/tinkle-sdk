"""Join the SDK audit to reviewed host bindings and a caller-supplied mobile ledger."""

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
CANDIDATES = {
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
        'CreateGroupCall': 'GroupManagementView.confirm:Create',
        'InviteGroupCallParticipants': 'GroupManagementView.confirm:Invite',
        'StartScheduledGroupCall': 'GroupManagementView.confirm:Start',
        'CancelScheduledGroupCall': 'GroupManagementView.confirm:ConfirmCancel',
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
        'SendAlbum': 'composerSendAlbum', 'EditChatPhoto': 'sendingDispatchVisualAction:EditChatPhoto',
        'SetDraft': 'ownDialog:Save', 'MarkHistoryRead': 'ownDialog:History',
        'ReadThread': 'ownDialog:Thread', 'ReadMentions': 'ownDialog:Mentions',
        'ReadReactions': 'ownDialog:Reactions', 'DeleteHistory': 'deleteOwnHistory',
        'CreateChat': 'createOwnedGroup', 'StartBot': 'startPrivateBot',
        'SendReaction': 'setMessageReaction', 'GetRecentReactions': 'loadRecentReactions',
        'ListThreadMessages': 'MessageThread.loadMessages', 'SendMessage': 'authoredSendRetry',
        'SendMedia': 'composerSendSticker', 'GetSendStatus': 'composerQueryAttachment',
        'CancelSend': 'composerCancelAttachment',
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

# These workflows still carry wire data. They are not additional typed candidates.
MIXED = {
    'Messages/GetDialogs': 'loadDialogs', 'Messages/GetHistory': 'loadHistory',
    'Messages/GetMessages': 'getMessages', 'Messages/SendAlbum': 'composerSendMedia',
    'Social/PublishDaily': 'publicationCommand:Daily:Submit', 'Social/PublishPost': 'publicationCommand:Post:Submit',
    'Channels/EditPhoto': 'sendingEnqueueChannelPhoto', 'Account/SetProfilePhoto': 'sendingEnqueueProfilePhoto',
    'Messages/EditChatPhoto': 'sendingEnqueueChatPhoto', 'Stickers/CreateStickerAsset': 'sendingEnqueueCreateAsset',
    'Stickers/UpdateStickerAsset': 'sendingEnqueueUpdateAsset', 'Calls/ListActiveCalls': 'discoverDirectCall',
    'Calls/CancelCall': 'finishDirect:Cancel', 'Calls/EndCall': 'finishDirect:End', 'Calls/DeclineCall': 'finishDirect:Decline',
}

RETRY_ONLY = {
    'Messages/SendAlbum': 'composerRetryAttachment:Media',
    'Social/PublishDaily': 'publicationCommand:Daily:Retry',
    'Social/PublishPost': 'publicationCommand:Post:Retry',
}

# A workflow can dispatch several RPCs, or none if its preconditions fail.
MANAGED = {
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
    'Stickers/SaveRecentSticker': 'composerSendSticker',
}
HOST_MANAGED = {'Calls/NegotiateGroupCallConnection', 'Calls/ListCallPresentations',
                'Payments/VerifyStorePurchase'}
ADAPTER_ONLY = {'Files/AbortUpload'}

PROTECTED = {
    'Auth/SignInBot': ('Unavailable', 'Bot host'), 'Bots/GetBotSessions': ('Managed', 'Bot host'),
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


def mobile_rows(rpcs, document):
    require(document.startswith('# Method coverage at BSR `95f17503ad84`\n'), 'mobile schema drift')
    rows = {}
    for line in document.splitlines():
        if not line.startswith('| /'):
            continue
        match = re.fullmatch(r'\| (/tinkle\.v1\.(\w+)Service/(\w+)) \| (\w+)(\+RN)? \| '
                             r'(Mobile|Managed|Unavailable|Retired|Gap): ([^|]+) \| ([^|]+) \|', line)
        if not match:
            raise ValueError(f'invalid trigger: {line}')
        path, service, method, route, rn, scope, trigger, refs = match.groups()
        require(path not in rows and path in rpcs and rpcs[path]['route'] == route, f'route drift: {path}')
        key = f'{service}/{method}'
        require((key in GAPS) == (scope == 'Gap'), f'policy drift: {key}')
        if key in PROTECTED:
            expected, scope_override = PROTECTED[key]
            require(scope == expected and not rn, f'wrong restricted scope: {key}')
            scope = scope_override
        require(not rn or scope in ('Mobile', 'Managed'), f'restricted RN route: {path}')
        rows[path] = dict(rpcs[path], scope=scope, trigger=trigger, mobile_refs=refs, catalog=bool(rn))
    require(rows.keys() == rpcs.keys(), 'missing mobile paths')
    require(Counter(r['scope'] for r in rows.values()) == {
        'Mobile': 239, 'Managed': 31, 'Desktop': 2, 'Bot host': 3, 'Gap': 8, 'Sync': 2,
    } and sum(r['catalog'] for r in rows.values()) == 186, 'review mobile scope')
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
        retry = review_path(graph, RETRY_ONLY[key])
        require(not retry['bytes'] and not retry['handles'], f'review retained retry: {key}')
        row.update(retry_only=RETRY_ONLY[key], retry_surface=retry)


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


def managed_paths(rows):
    keys = {p.removeprefix('/tinkle.v1.').replace('Service/', '/')
            for p, row in rows.items() if row['scope'] == 'Managed'}
    require(keys == MANAGED.keys() | HOST_MANAGED | ADAPTER_ONLY and
            len(keys) == len(MANAGED) + len(HOST_MANAGED) + len(ADAPTER_ONLY), 'managed scope drift')


def chat_evidence(key, surface):
    evidence = {
        'Messages/GetDialogs': ('load_dialogs', '.load_dialogs_network_only(req)',
            'dialog_cursor_preserves_space_and_excludes_legacy_offsets', SDK['CHAT']),
        'Messages/GetHistory': ('load_history', '.load_history(req)',
            'history_preserves_signed_shift_and_wide_anchor',
            'tests/cache_safety_regressions.rs::delayed_history_is_fenced_before_fetch_and_cannot_resurrect_removed_bodies'),
        'Messages/GetMessages': ('get_messages', '.get_messages(target,message_ids)',
            'lookup_rejects_invalid_later_chunk_before_first_dispatch',
            'tests/client_integration.rs::get_messages_chunks_to_100'),
    }
    operation, call, boundary, test = evidence[key]
    require(surface['bytes'] == ['$result'] and '$error.Rpc.diagnostic' in surface['strings'],
            f'review chat payload: {key}')
    ffi = ROOT / 'bindings/tinkle-sdk-ffi'
    source = (ffi / 'src/client.rs').read_text()
    SDK['check_function'](source, operation, call, 'Result<Vec<u8>,FfiError>', '.encode_to_vec()')
    SDK['test_anchor'](ffi, 'src/client.rs::' + boundary, 'Err(FfiError::Codec(')
    return dict(review='docs/native-chat-reads.md', ffi_owner=f'client::{operation}',
                boundary_test=boundary, fixture=SDK['test_anchor'](ROOT / 'crates/tinkle-sdk', test))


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


def audit(ledger, document, directory) -> dict:
    rows = mobile_rows(ledger['rpcs'], document)
    managed_paths(rows)
    sources = reviewed_sources(directory)
    methods, graph = bindings(sources[SWIFT], sources[KOTLIN])
    check_diagnostics(graph)
    check_sign_in(sources[SWIFT], sources[KOTLIN])
    wire = wire_methods(methods)
    denied = refused()
    require(denied <= wire.keys(), 'missing compatibility refusals')
    mapped = {f'{s}/{m}': path for s, group in CANDIDATES.items() for m, path in group.items()}
    require(MIXED.keys() <= mapped.keys(), 'missing typed alternative')
    matched = set()
    for path, row in rows.items():
        key = path.removeprefix('/tinkle.v1.').replace('Service/', '/')
        direct = key.replace('/', '').lower()
        adapter = wire.get(direct)
        if adapter:
            require(key not in PROTECTED and direct not in matched, f'unexpected wire method: {key}')
            matched.add(direct)
        typed = mapped.pop(key, None)
        mixed = MIXED.get(key)
        row.update(native_path=typed, mixed_path=mixed, byte_adapter=adapter, refused=direct in denied)
        if row['scope'] == 'Managed':
            require(not typed and not mixed, f'managed trigger listed as mobile: {key}')
            if key in MANAGED:
                owner, entry = 'rust', MANAGED[key]
                require(entry not in wire.values(), f'raw adapter as coordinator: {key}')
            else:
                require(adapter and not row['refused'], f'missing managed adapter: {key}')
                owner, entry = ('host' if key in HOST_MANAGED else 'adapter-only'), adapter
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
    return dict(ledger, rpcs=rows, graph=graph, checksums=len(graph['operations']), sources=REVIEW, wire_methods=len(wire),
                refusals=len(denied), client_methods=sum('.' not in n for n in methods))


if __name__ == '__main__':
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('bindings', type=Path, help='fresh unformatted host generation directory')
    parser.add_argument('ledger', type=Path, help='reviewed mobile docs/contract/methods.md')
    parser.add_argument('--json', action='store_true')
    args = parser.parse_args()
    try:
        result = audit(SDK['check'](), args.ledger.read_text(), args.bindings)
    except (OSError, ValueError, KeyError, IndexError) as error:
        parser.error(str(error))
    if args.json:
        print(json.dumps(result, indent=2, sort_keys=True))
    else:
        print('Source evidence only. No native execution or acceptance.')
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
