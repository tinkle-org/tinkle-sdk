"""Join the SDK audit to reviewed host bindings and a caller-supplied mobile ledger."""

import argparse
from collections import Counter
import hashlib
import json
from pathlib import Path
import re
import runpy

SDK = runpy.run_path(str(Path(__file__).with_name('sdk-coverage.py')))
require = SDK['require']
ROOT = SDK['ROOT']
SWIFT = 'TinkleSDK.swift'
KOTLIN = 'com/tinkle/sdk/tinkle_sdk_ffi.kt'
# Review full generated sources, including callback, enum and record definitions.
REVIEW = {
    SWIFT: 'ecdf0cb3703ab9ee1bee2ef6f3d80c3da2898d18aaf5f1f77a8b5345fcf5483d',
    KOTLIN: '2817b6231ee90117d4c5cd4ad0309f197bc4e2cbd8ce337f30f341dc9b0aa9b2',
}

# One concrete example per path, not a claim about every input or delivery route.
# Unqualified names are TinkleClient methods. A suffix identifies the selected action.
CANDIDATES = {
    'Account': {
        'GetContentSettings': 'loadSensitiveContent', 'SetContentSetting': 'setSensitiveContent',
        'GetProfilePhotos': 'ownerPhotoGallery', 'DeleteAccount': 'accountDeleteAccount',
        'GetSessions': 'getSessions', 'ConfirmSession': 'confirmSession',
        'RevokeSession': 'revokeSession', 'RevokeSessions': 'revokeOtherSessions',
        'RegisterPush': 'registerPush', 'UnregisterPush': 'unregisterPush', 'Logout': 'logout',
    },
    'Auth': {'SendCode': 'sendCode'},
    'Boosts': {'ApplyBoosts': 'changeBoostAssignment'},
    'Calls': {
        'StartCall': 'directIntent:Start', 'AcceptCall': 'directIntent:Answer',
        'SetCallMediaState': 'DirectSignalLane.reportMedia',
        'CreateGroupCall': 'GroupManagementView.confirm:Create',
        'InviteGroupCallParticipants': 'GroupManagementView.confirm:Invite',
        'StartScheduledGroupCall': 'GroupManagementView.confirm:Start',
        'CancelScheduledGroupCall': 'GroupManagementView.confirm:ConfirmCancel',
        'JoinGroupCall': 'GroupMembershipCoordinator.join', 'LeaveGroupCall': 'GroupMembershipEndpoint.leave',
    },
    'Contacts': {
        'GetContacts': 'loadContacts', 'GetSaved': 'loadSavedContacts', 'GetBlocked': 'loadBlockedPeers',
        'Block': 'blockUser', 'Unblock': 'unblockUser', 'ImportContacts': 'importContacts',
        'AddContact': 'addContact', 'DeleteContacts': 'deleteContacts',
        'DeleteByPhones': 'deleteSavedContacts', 'ResetSaved': 'clearSavedContacts',
    },
    'Messages': {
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
        'EditDaily': 'editOwnedPublication:Daily', 'DeleteDaily': 'deleteOwnedPublication:Daily',
        'EditPost': 'editOwnedPublication:Post', 'DeletePost': 'deleteOwnedPublication:Post',
        'SaveDailyAsPost': 'saveOwnedDaily', 'SetPostLike': 'setPublicationLike',
        'MarkDailySeen': 'markViewedDaily',
    },
    'Users': {'GetUsers': 'loadUsers', 'GetUserComplete': 'loadUserProfile'},
}

# These workflows still carry wire data. They are not additional typed candidates.
MIXED = {
    'Auth/SignIn': 'signIn', 'Messages/GetDialogs': 'loadDialogs', 'Messages/GetHistory': 'loadHistory',
    'Messages/GetMessages': 'getMessages', 'Messages/SendAlbum': 'composerSendMedia',
    'Social/PublishDaily': 'publicationCommand', 'Social/PublishPost': 'publicationCommand',
    'Channels/EditPhoto': 'sendingEnqueueChannelPhoto', 'Account/SetProfilePhoto': 'sendingEnqueueProfilePhoto',
    'Messages/EditChatPhoto': 'sendingEnqueueChatPhoto', 'Stickers/CreateStickerAsset': 'sendingEnqueueCreateAsset',
    'Stickers/UpdateStickerAsset': 'sendingEnqueueUpdateAsset', 'Calls/ListActiveCalls': 'discoverDirectCall',
    'Calls/CancelCall': 'finishDirect', 'Calls/EndCall': 'finishDirect', 'Calls/DeclineCall': 'finishDirect',
}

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
    result = {}
    for name, value in pairs:
        require(name not in result, f'duplicate {label}: {name}')
        result[name] = value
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


def interface(source, owner, swift):
    declaration = (f'public protocol {owner}Protocol: AnyObject, Sendable' if swift
                   else f'public interface {owner}Interface')
    blocks = re.findall(rf'^{declaration} \{{(.*?)^\}}', source, re.S | re.M)
    require(len(blocks) == 1, f'missing or duplicate {owner} interface')
    pattern = (r'^    func (\w+)(\(.*)$' if swift else r'^    (?:suspend )?fun `(\w+)`(\(.*)$')
    return unique(re.findall(pattern, blocks[0], re.M), owner)


def bindings(swift, kotlin):
    for source in (swift, kotlin):
        require(re.findall(r'bindings_contract_version = (\d+)', source) == ['30'], 'contract version drift')
    symbol = r'uniffi_tinkle_sdk_ffi_checksum_(\w+)\(\)'
    s = unique(re.findall(r'if \(' + symbol + r' != (\d+)\)', swift), 'Swift checksum')
    k = unique(re.findall(r'if \(\(lib\.' + symbol + r' and 0xFFFF\) != (\d+)\)', kotlin), 'Kotlin checksum')
    require(s == k, 'native checksum mismatch')
    methods = {}
    for owner in ('TinkleClient', 'Chat', 'MessageThread', 'GroupMembershipCoordinator',
                  'GroupMembershipEndpoint', 'GroupManagementView', 'DirectSignalLane'):
        left, right = interface(swift, owner, True), interface(kotlin, owner, False)
        require(left.keys() == right.keys(), f'native method drift: {owner}')
        for name, signature in left.items():
            methods[name if owner == 'TinkleClient' else owner + '.' + name] = (signature, right[name])
    return methods, len(s)


def byte_fields(swift):
    # Follow data fields, not the methods on referenced objects or converter helpers.
    graph = {}
    for name, body in re.findall(r'^public (?:struct|enum) (\w+)[^\n]*\{(.*?)^\}', swift, re.M | re.S):
        fields = re.findall(r'^    (?:public var|case) (.*)$', body, re.M)
        graph[name] = re.findall(r'\b[A-Z]\w*\b', ' '.join(fields))

    def inspect(signature):
        pending = re.findall(r'\b[A-Z]\w*\b', signature)
        seen, carriers = set(), set()
        while pending:
            name = pending.pop()
            if name in seen:
                continue
            seen.add(name)
            fields = graph.get(name, [])
            if 'Data' in fields:
                carriers.add(name)
            pending.extend(fields)
        return sorted(carriers)
    return inspect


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


def check_action(sources, signature, action):
    types = re.findall(r'\b(DirectIntentCommand|OwnDialogAction|GroupManagementCommand|PublicationKind)\b', signature)
    require(len(types) == 1, f'unknown selector type for {action}')
    name = types[0]
    swift = sources[SWIFT].partition(f'public enum {name}')[2].partition('\n}')[0]
    variant = action[:1].lower() + action[1:]
    require(re.search(rf'^    case {variant}\b', swift, re.M), f'missing Swift case: {name}.{action}')
    if name == 'PublicationKind':
        kotlin = sources[KOTLIN].partition(f'enum class {name} {{')[2].partition('\n}')[0]
        pattern = rf'^    {action.upper()}[,;]'
    else:
        kotlin = sources[KOTLIN].partition(f'sealed class {name} {{')[2].partition('\n}')[0]
        pattern = rf'^    (?:data class|object) {action}\b'
    require(re.search(pattern, kotlin, re.M), f'missing Kotlin case: {name}.{action}')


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


def audit(ledger, document, directory) -> dict:
    rows = mobile_rows(ledger['rpcs'], document)
    sources = reviewed_sources(directory)
    methods, checksums = bindings(sources[SWIFT], sources[KOTLIN])
    inspect = byte_fields(sources[SWIFT])
    wire = wire_methods(methods)
    denied = refused()
    require(denied <= wire.keys(), 'missing compatibility refusals')
    mapped = {f'{s}/{m}': path for s, group in CANDIDATES.items() for m, path in group.items()}
    require(not mapped.keys() & MIXED.keys(), 'ambiguous typed mapping')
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
        operation = typed or mixed
        if not operation:
            continue
        name, _, action = operation.partition(':')
        require(row['scope'] == 'Mobile' and name in methods, f'wrong native path: {key}')
        swift, kotlin = methods[name]
        if action:
            check_action(sources, swift, action)
        has_bytes = bool(re.search(r'\bData\b', swift))
        require(has_bytes == ('kotlin.ByteArray' in kotlin) and not (typed and has_bytes), f'byte input/output: {key}')
        nested = inspect(swift)
        if typed and nested:
            require((name == 'directIntent' and nested == ['DirectIntentCommand']) or
                    (name in ('loadUsers', 'loadUserProfile') and nested == ['UserPhotoPreview']),
                    f'unreviewed nested bytes: {key}')
        require(not mixed or has_bytes or nested, f'review mixed path: {key}')
        row.update(swift=swift, kotlin=kotlin, nested_bytes=nested)
    require(not mapped and set(MIXED) <= {k.split('.')[2].replace('Service/', '/') for k in rows}, 'unmatched mapping')
    require(matched == wire.keys(), 'unmatched wire adapters')
    return dict(ledger, rpcs=rows, checksums=checksums, sources=REVIEW, wire_methods=len(wire),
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
        mobile = [r for r in result['rpcs'].values() if r['scope'] == 'Mobile']
        print('Mobile triggers:', len(mobile), 'candidate typed paths:', sum(bool(r['native_path']) for r in mobile),
              'mixed examples:', sum(bool(r['mixed_path']) for r in mobile))
