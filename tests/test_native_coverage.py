"""Exercise the native source join without requiring either mobile toolchain."""

import os
from pathlib import Path
import runpy
import unittest
from unittest.mock import patch

ROOT = Path(__file__).resolve().parents[1]
audit = runpy.run_path(str(ROOT / 'scripts/native-coverage.py'))


class NativeCoverageTests(unittest.TestCase):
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

    def test_uses_interface_not_an_unrelated_method(self):
        block = 'public interface ChatInterface {\n    suspend fun `load`(): Page\n}'
        other = block.replace('Chat', 'Other').replace('load', 'other')
        self.assertEqual(audit['interface'](block + '\n' + other, 'Chat', False), {'load': '(): Page'})
        with self.assertRaises(ValueError):
            audit['interface'](block + '\n' + block, 'Chat', False)

    def test_nested_input_and_result_bytes(self):
        inspect = audit['byte_fields']('''public struct Intent {
    public var values: [Choice]
}
public enum Choice {
    case send(payload: Data?)
}
public struct Page {
    public var next: Page?
    public var key: Data
}
''')
        self.assertEqual(inspect('(args: Intent) -> Page'), ['Choice', 'Page'])
        self.assertEqual(inspect('(count: UInt32) -> String'), [])

    def test_wire_signature_with_control_and_drift(self):
        swift = '(request: Data, control: TransferControl) async throws  -> Data'
        kotlin = '(`request`: kotlin.ByteArray, `control`: TransferControl): kotlin.ByteArray'
        self.assertEqual(audit['wire_methods']({'aB': (swift, kotlin)}), {'ab': 'aB'})
        with self.assertRaisesRegex(ValueError, 'signature drift'):
            audit['wire_methods']({'aB': (swift, kotlin.replace('ByteArray', 'Long'))})

    def test_selected_variant_must_exist_in_both_sources(self):
        sources = {audit['SWIFT']: 'public enum OwnDialogAction {\n    case save\n}',
                   audit['KOTLIN']: 'sealed class OwnDialogAction {\n    data class Save(\n}'}
        audit['check_action'](sources, 'action: OwnDialogAction', 'Save')
        sources[audit['KOTLIN']] = sources[audit['KOTLIN']].replace('Save', 'Other')
        with self.assertRaisesRegex(ValueError, 'Kotlin case'):
            audit['check_action'](sources, 'action: OwnDialogAction', 'Save')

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
                         [558, 419, 261, 19])
        rows = result['rpcs']
        self.assertEqual(len(rows), 285)
        self.assertEqual(sum(bool(r['native_path']) for r in rows.values()), 56)
        self.assertEqual(sum(bool(r['mixed_path']) for r in rows.values()), 16)
        self.assertEqual(rows['/tinkle.v1.AuthService/SignIn']['nested_bytes'], ['EnrollmentSignInResult'])
        self.assertTrue(rows['/tinkle.v1.CallsService/JoinGroupCall']['refused'])
        self.assertEqual(rows['/tinkle.v1.MessagesService/ListThreadMessages']['native_path'], 'MessageThread.loadMessages')
        self.assertIsNone(rows['/tinkle.v1.UpdatesService/ListUpdates']['byte_adapter'])
