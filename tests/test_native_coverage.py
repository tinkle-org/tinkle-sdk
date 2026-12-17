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
        self.assertEqual(len(refused), 19)
        self.assertTrue({'messagesstartbot', 'socialsetpostlike', 'callsjoingroupcall', 'boostsapplyboosts'} <= refused)

    def test_managed_trigger_inventory_cannot_swap_two_scopes(self):
        keys = audit['MANAGED'].keys() | audit['HOST_MANAGED'] | audit['ADAPTER_ONLY']
        rows = {'/tinkle.v1.' + key.replace('/', 'Service/'): {'scope': 'Managed'} for key in keys}
        audit['managed_paths'](rows)
        rows['/tinkle.v1.FilesService/AbortUpload']['scope'] = 'Mobile'
        rows['/tinkle.v1.MessagesService/GetHistory'] = {'scope': 'Managed'}
        with self.assertRaisesRegex(ValueError, 'managed scope'):
            audit['managed_paths'](rows)

    def test_unreviewed_sources_rejected_before_parsing(self):
        with patch.object(Path, 'read_bytes', return_value=b'changed'):
            with self.assertRaisesRegex(ValueError, 'unreviewed generated'):
                audit['reviewed_sources'](ROOT)

    @unittest.skipUnless(os.getenv('TINKLE_HOST_BINDINGS') and os.getenv('TINKLE_METHOD_LEDGER'),
                         'requires generated host sources and the mobile method ledger')
    def test_full_join(self):
        result = audit['audit'](audit['SDK']['check'](), Path(os.environ['TINKLE_METHOD_LEDGER']).read_text(),
                                Path(os.environ['TINKLE_HOST_BINDINGS']))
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
        managed = [r for r in rows.values() if r['scope'] == 'Managed']
        self.assertEqual(len(managed), 31)
        self.assertTrue(all(r['surface']['operation'] in exports and not r['native_path'] for r in managed))
        restart = rows['/tinkle.v1.CallsService/RestartGroupCallConnection']
        self.assertTrue(restart['refused'])
        self.assertEqual(restart['managed_entry'], 'GroupMembershipEndpoint.restart')
        self.assertEqual(rows['/tinkle.v1.FilesService/AbortUpload']['managed_owner'], 'adapter-only')
        self.assertEqual(rows['/tinkle.v1.PaymentsService/VerifyStorePurchase']['managed_owner'], 'host')
        self.assertEqual(len(rows), 285)
        self.assertEqual(sum(bool(r['native_path']) for r in rows.values()), 82)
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
        self.assertEqual(rows['/tinkle.v1.MessagesService/ListThreadMessages']['native_path'], 'MessageThread.loadMessages')
        self.assertIsNone(rows['/tinkle.v1.UpdatesService/ListUpdates']['byte_adapter'])
