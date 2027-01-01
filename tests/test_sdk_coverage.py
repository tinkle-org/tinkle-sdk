"""Check the working tree and simulate drift without touching any SDK files."""

from collections import Counter
from pathlib import Path
import re
import runpy
import tempfile
import unittest
from unittest.mock import patch

ROOT = Path(__file__).resolve().parents[1]
coverage = runpy.run_path(str(ROOT / "scripts/sdk-coverage.py"))
check = coverage["check"]


class WorkspaceIsolationTests(unittest.TestCase):
    def test_fixture_sources_are_local_including_ignored_tests(self):
        # Check optional tests too: a normal workspace run skips ignored drivers.
        external = re.compile(
            r'TINKLE_(?:E2E_|MOBILE_E2E|RECIPIENT_(?:ADDR|PIN|SEALED|INDEXED|DRIVER|VECTORS))'
            r'|MESSAGING_(?:DISCOVERY|RECOVERY)_FIXTURES|(?:^|[/\\])(?:chorus|messenger-mobile)[/\\]', re.I)
        includes = re.compile(r'(?:#\[\s*path\s*=|include(?:_str|_bytes)?!\s*\()\s*"([^"]+)"')
        for tree in ('crates', 'bindings/tinkle-sdk-ffi'):
            for source in (ROOT / tree).rglob('*.rs'):
                self.assertTrue(source.resolve().is_relative_to(ROOT), source)
                text = source.read_text()
                self.assertIsNone(external.search(text), source)
                for name in includes.findall(text):
                    self.assertTrue((source.parent / name).resolve().is_relative_to(ROOT), (source, name))
        for source in [ROOT / 'scripts/recipient-consumer.py', *(ROOT / 'scripts/fixtures').glob('recipient-*.rs')]:
            self.assertIsNone(external.search(source.read_text()), source)

    def test_local_dependencies_must_stay_inside_the_sdk(self):
        validate = coverage['check_workspace_inputs']
        with tempfile.TemporaryDirectory() as scratch:
            root = Path(scratch).resolve() / 'sdk'
            member = root / 'crates/client'
            member.mkdir(parents=True)
            (root / '.cargo').mkdir()
            config = root / '.cargo/config.toml'
            config.write_text('')
            workspace = root / 'Cargo.toml'
            workspace.write_text('[workspace]\nmembers = ["crates/client"]\n[workspace.dependencies]')
            manifest = member / 'Cargo.toml'
            manifest.write_text('[package]\nbuild = "../../scripts/contract.rs"')
            validate(root)
            (root / 'peer').symlink_to(root.parent, target_is_directory=True)
            for path, content in [
                (workspace, '[workspace]\nmembers = ["../server"]'),
                (manifest, '[dev-dependencies]\npeer = { path = "../../../server" }'),
                (manifest, '[package]\nbuild = "../../peer/build.rs"'),
                (manifest, f'[[test]]\npath = "{root.parent}/external.rs"'),
                (config, '[patch.crates-io]\npeer = { path = "../server" }'),
                (config, 'paths = ["../server"]'),
                (config, '[source.peer]\ndirectory = "../server"'),
            ]:
                original = path.read_text()
                path.write_text(content)
                with self.subTest(content=content), self.assertRaisesRegex(ValueError, 'outside SDK'):
                    validate(root)
                path.write_text(original)

    def test_consumer_rejects_a_companion_without_starting_anything(self):
        runner = runpy.run_path(str(ROOT / 'scripts/recipient-consumer.py'))
        with patch('sys.argv', ['recipient-consumer.py', '--', 'peer']), \
                patch('subprocess.Popen') as launch, self.assertRaisesRegex(SystemExit, 'usage:'):
            runner['main']()
        launch.assert_not_called()

    def test_consumer_never_copies_a_sibling_into_the_scratch_workspace(self):
        runner = runpy.run_path(str(ROOT / 'scripts/recipient-consumer.py'))
        for name in ('../peer', ROOT.parent, 'crates/../../peer'):
            with self.subTest(name=name), self.assertRaisesRegex(ValueError, 'workspace-relative'):
                runner['inventory'](ROOT, [name])


class ChatReceiptTests(unittest.TestCase):
    sdk = ROOT / 'crates/tinkle-sdk'

    def test_strict_chat_receipt_fields(self):
        mutation = coverage['mutation_evidence'](self.sdk)
        self.assertEqual(mutation['chat_commands'], {
            'Messages/SetDraft': 1, 'Messages/SetDialogPin': 1, 'Messages/MoveDialogToSpace': 1,
            'Messages/DeleteMessages': 2, 'Messages/SetMessagePin': 2, 'Messages/UnpinAllMessages': 2,
            'Messages/EditMessage': 4, 'Messages/DeleteHistory': 6,
        })
        self.assertEqual(mutation['chat_command_test'], 'src/service_catalog/mutation_response_tests.rs::'
                         'chat_receipts_reject_invalid_fields_but_recover_independent_withdrawals')

    def test_strict_chat_receipt_drift(self):
        read = Path.read_text
        for file, old, new in [
            ('mutation_response.rs', 'm::MOVE_DIALOG_TO_SPACE => 1,', 'm::MOVE_DIALOG_TO_SPACE => 2,'),
            ('mutation_response.rs', 'm::SET_MESSAGE_PIN | m::UNPIN_ALL_MESSAGES', 'm::SET_MESSAGE_PIN'),
            ('mutation_response.rs', 'm::EDIT_MESSAGE => 4,', 'm::EDIT_MESSAGE => 2,'),
            ('mutation_response.rs', 'm::DELETE_HISTORY => 6,', 'm::DELETE_HISTORY => 4,'),
            ('mutation_response.rs', 'matches!(field.r#type, Some(5 | 14))', 'receipt && matches!(field.r#type, Some(5 | 14))'),
            ('mutation_response.rs', 'Some(5 | 13 | 17)', 'Some(5)'),
            ('mutation_response.rs', 'while !value.is_empty()', 'if !value.is_empty()'),
            ('mutation_response.rs', 'value > u64::from(u32::MAX)', 'false'),
            ('mutation_response.rs', '1..=3 | 7 | 8 | 12 | 15 | 27', '1..=3 | 8 | 12 | 15 | 27'),
            ('mutation_response.rs', 'ordinary_updates(method, bytes, false)', 'ordinary_updates(method, bytes, true)'),
            ('mutation_response_tests.rs', '(m::DELETE_HISTORY, 6, history)', '(m::DELETE_HISTORY, 2, history)'),
            ('mutation_response_tests.rs', 'let bytes = with_siblings(bad)', 'let bytes = bad'),
            ('mutation_response_tests.rs', 'invalid.push(scalar(1, wide))', 'invalid.push(vec![])'),
        ]:
            target = self.sdk / 'src/service_catalog' / file
            self.assertIn(old, read(target))

            def changed(path):
                text = read(path)
                return text.replace(old, new) if path == target else text

            with self.subTest(old=old), patch.object(Path, 'read_text', changed), self.assertRaises(ValueError):
                coverage['mutation_evidence'](self.sdk)


class CoverageTests(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        # Only the drift and invalid-claim tests need to rerun the source audit.
        cls.ledger = check()

    def test_response_inventory_uses_declared_output_and_prost_spelling(self):
        rows = self.ledger["rpcs"]
        bearing = [row for row in rows.values() if row["response_updates"]]
        self.assertEqual(len(bearing), 145)
        self.assertEqual(len({r["response"] for r in bearing}), 145)
        self.assertEqual(Counter(r["route"] for r in bearing),
                         {"Unary": 87, "Facade": 41, "Managed": 4, "Durable": 13})
        self.assertEqual(Counter(r["response_handling"] for r in rows.values()),
                         {"typed-hints": 37, "workforce-receipt": 1, "provider-refusal": 1, "call-control-receipt": 19, "billing-receipt": 4, "direct-call-receipt": 8, "boost-receipt": 1, "bot-receipt": 9, "publication-receipt": 2, "social-receipt": 7, "room-receipt": 26, "sticker-receipt": 15, "call-hint": 1, "send-receipt": 3, "schedule-receipt": 1, "durable-hints": 10, "no-field": 140})
        self.assertEqual(Counter(r["route"] for r in bearing if "typed_extractor" in r),
                          {"Unary": 87, "Facade": 41, "Durable": 6, "Managed": 3})
        self.assertEqual(Counter(r['response_owner'] for r in bearing if r['response_handling'] == 'typed-hints'),
                         {'service_catalog::invoke_with_updates': 18, 'service_catalog::invoke': 16,
                          'service_catalog::session_command': 3})
        direct = rows["/tinkle.v1.AccountService/SetProfilePhoto"]
        self.assertEqual((direct["typed_extractor"], direct["response_handling"]),
                         ("services::typed_methods!", "durable-hints"))
        for path, row in rows.items():
            self.assertEqual(row["response_updates"], row["response_handling"] != "no-field", path)
            self.assertEqual("response_owner" in row,
                             row["response_handling"] in ("typed-hints", "workforce-receipt", "provider-refusal", "call-control-receipt", "billing-receipt", "direct-call-receipt", "boost-receipt", "bot-receipt", "publication-receipt", "social-receipt", "room-receipt", "sticker-receipt", "call-hint", "send-receipt", "schedule-receipt", "durable-hints"), path)
        ttl = rows["/tinkle.v1.MessagesService/SetHistoryTTL"]
        self.assertEqual((ttl["response"], ttl["prost_response"], ttl["response_updates"]),
                         ("SetHistoryTTLResponse", "SetHistoryTtlResponse", True))
        self.assertEqual(rows["/tinkle.v1.ChannelsService/UpdateUsername"]["response"],
                         "ChannelsServiceUpdateUsernameResponse")
        self.assertFalse(rows["/tinkle.v1.UpdatesService/ListUpdates"]["response_updates"])
        mutation = self.ledger['mutation_validation']
        self.assertEqual(mutation['scope'], 'source anchors only')
        self.assertEqual(len(mutation['methods']), 19)
        self.assertEqual(mutation['channel_methods'], {'Channels/ReadChannelHistory': 2,
                         'Channels/DeleteChannelHistory': 2, 'Channels/DeleteChannelMessages': 2})
        self.assertEqual(mutation['read_acknowledgments'], {'Messages/MarkHistoryRead': 2, 'Messages/ReadThread': 2,
                         'Messages/ReadMentions': 2, 'Messages/ReadReactions': 2})
        self.assertTrue(mutation['read_acknowledgment_test'].endswith('::read_acknowledgments_accept_only_a_single_boolean_or_omitted_false'))
        self.assertEqual(Counter(mutation['methods'].values()), {2: 15, 3: 2, 4: 2})
        self.assertEqual([len(mutation[key]) for key in
                          ('structural_tests', 'workflow_tests', 'cancellation_tests', 'retained_negative_tests')],
                         [3, 5, 2, 4])

    def test_session_command_replies_have_scoped_typed_hints(self):
        for method, operation in [("ConfirmSession", "confirm_session"), ("RevokeSession", "revoke_session"),
                                  ("RevokeSessions", "revoke_other_sessions")]:
            row = self.ledger["rpcs"]["/tinkle.v1.AccountService/" + method]
            self.assertEqual(row["typed_extractor"], "services::" + operation)
            self.assertEqual((row["response_handling"], row["response_owner"]),
                             ("typed-hints", "service_catalog::session_command"))
            self.assertEqual(row["response_test"],
                             "src/session_review_tests.rs::session_commands_route_mixed_updates_and_refresh_from_full_reads_only")
            self.assertEqual((row['execution'], row['application']), ('focused', 'focused'))
            self.assertEqual(row['application_owner'], 'services::' + operation)
            self.assertEqual(row['application_test'], row['response_test'])
            self.assertNotEqual(row['execution_test'], row['response_test'])
            self.assertIn(coverage['REVIEW'] + 'ambiguous_and_malformed_commands_refresh_without_replaying_or_signing_out',
                          row['supporting_tests'])

    def test_account_identity_checks_are_not_all_successes(self):
        rows = self.ledger['rpcs']
        for method, operation, scope in [
            ('UpdateProfile', 'identity::patch_profile', 'owner-identity'),
            ('ValidateUsername', 'identity::check_username', 'owner-identity'),
            ('UpdateUsername', 'identity::change_username', 'malformed-reply-unconfirmed'),
            ('SelectProfilePhoto', 'identity::select_owner_photo', 'foreign-photo-unconfirmed'),
            ('DeleteProfilePhoto', 'identity::delete_owner_photo', 'owner-identity'),
            ('SendChangePhoneCode', 'identity/phone::begin_phone_change', 'single-use-phone-change'),
            ('ChangePhoneNumber', 'identity/phone::submit_code', 'single-use-phone-change'),
        ]:
            row = rows['/tinkle.v1.AccountService/' + method]
            for axis in ('execution', 'application'):
                self.assertEqual((row[axis], row[axis + '_owner']), ('focused', operation))
                self.assertTrue(row[axis + '_test'].startswith('tests/identity.rs::'))
            self.assertEqual(row['application_scope'], scope)
            self.assertNotIn('response_test', row)

    def test_account_reads_do_not_grant_replay(self):
        rows = self.ledger['rpcs']
        for method, execution, application in [
            ('GetNotificationSettings', 'preferences::refresh', 'preferences::local_notification_preference'),
            ('GetPrivacy', 'preferences::refresh', 'preferences::local_privacy_preference'),
            ('GetSessions', 'services::get_sessions', 'session::review_loop'),
        ]:
            row = rows['/tinkle.v1.AccountService/' + method]
            self.assertEqual((row['execution_owner'], row['application_owner']), (execution, application))
            self.assertIn(coverage['ACCOUNT_STATE'] + 'background_commits_survive_reopen_and_local_reads_never_retrieve',
                          row['supporting_tests'])
        self.assertIn(coverage['REVIEW'] + 'source_withdrawal_replaces_unread_review_before_socket_teardown',
                      rows['/tinkle.v1.AccountService/GetSessions']['supporting_tests'])
        for change in ('PrivacyChanged', 'NotificationSettingsChanged', 'SessionChanged'):
            replay = self.ledger['recipient_updates'][change]
            self.assertEqual(replay['evidence'], 'test-only')
            self.assertNotEqual(replay['test'], rows['/tinkle.v1.AccountService/GetSessions']['application_test'])

    def test_preference_writers_require_their_own_encrypted_receipts(self):
        for method, operation, test, support in [
            ('UpdateNotificationSetting', 'change_notification_preference',
             'patch_preserves_omission_and_withdraws_only_the_sibling_across_reopen',
             'ambiguous_patch_wakes_live_repair_without_replaying_the_mutation'),
            ('ResetNotificationSettings', 'reset_notification_preferences',
             'reset_commits_all_categories_and_rejects_partial_defaults',
             'cancelled_reset_leaves_only_a_durable_read_and_excludes_overlap'),
            ('SetPrivacy', 'change_privacy_preference',
             'privacy_preserves_fresh_rules_and_explicit_empty_clears_without_preflight',
             'newer_privacy_hint_during_preservation_prevents_stale_set'),
        ]:
            row = self.ledger['rpcs']['/tinkle.v1.AccountService/' + method]
            for axis in ('execution', 'application'):
                self.assertEqual(row[axis], 'focused')
                self.assertEqual(row[axis + '_owner'], 'preferences/commands::' + operation)
                self.assertEqual(row[axis + '_test'], coverage['WRITERS'] + test)
            self.assertIn(coverage['WRITERS'] + support, row['supporting_tests'])
            self.assertEqual(row['application_scope'], 'owner-preference-write')
            self.assertEqual(row['application_response_owner'], 'preferences/commands::accept')
            self.assertEqual(row['response_owner'], 'service_catalog::invoke_with_updates')
            self.assertEqual(row['dispatch_test'], coverage['DISPATCH'])
            self.assertNotIn('response_test', row)

    def test_managed_application_requires_a_scoped_workflow(self):
        for key, owner, fixture in [
            ('AuthService/SendCode', 'services::send_code', 'remote_retirement_uses_verified_disposition_after_socket_loss'),
            ('AuthService/ResumeEnrollment', 'services::resume_enrollment', 'verification_uncertainty_never_discards_or_replays'),
            ('AuthService/ActivateEnrollment', 'enrollment::verify_sign_in', 'verification_rejection_allows_correction_only_after_conditional_discard'),
            ('AuthService/RotateEnrollment', 'services::rotate_enrollment', 'rotation_retains_old_active_slot_until_acknowledged_install'),
            ('AuthService/GetEnrollmentDisposition', 'enrollment::restore_active_enrollment', 'observer_retired_restore_fences_and_conditionally_clears_before_returning'),
            ('AccountService/Logout', 'push::logout', 'remote_failure_or_lost_ack_never_reverses_local_logout'),
            ('ConnectionService/InitConnect', 'client::call_initialized_inner', 'fresh_reconnect_installs_the_whole_metadata_snapshot_again'),
            ('ConnectionService/KeepAlive', 'liveness::run', 'terminal_authorization_and_bad_echo_park_the_existing_supervisor'),
        ]:
            row = self.ledger['rpcs']['/tinkle.v1.' + key]
            self.assertEqual((row['route'], row['application'], row['application_owner']), ('Managed', 'focused', owner))
            self.assertTrue(row['application_test'].endswith('::' + fixture))
            self.assertTrue(row['application_scope'])
        for method in ('RegisterPush', 'UnregisterPush'):
            row = self.ledger['rpcs']['/tinkle.v1.AccountService/' + method]
            self.assertEqual((row['application'], row['application_owner'], row['application_test']),
                             ('focused', 'mobile_push::mobile_apns', coverage['TOKEN']))

    def test_extractor_drift_independent_of_catalog_hash(self):
        catalog = (ROOT / "crates/tinkle-sdk-schema/src/rpc_catalog.rs").read_text()
        for old, new in [("(BlockResponse,", "(UnblockResponse,"),
                         ("(SetHistoryTtlResponse,", "(SetHistoryTTLResponse,"),
                         ("(UpdateBatch,", "(ListUpdatesResponse,"),
                         ("$response.updates.as_slice()", "&[]"),
                         ("$other:ident", "Other"),
                         ("BlockRequest BlockResponse", "BlockRequest GetSavedResponse"),
                         ("Unary(block contacts_block)", "Unary(unblock contacts_block)")]:
            with self.subTest(old=old), self.assertRaises(ValueError):
                coverage["catalog_rows"](catalog.replace(old, new, 1))

    def test_route_ownership_is_not_behavior(self):
        rows = self.ledger["rpcs"]
        self.assertEqual(Counter(row["route"] for row in rows.values()),
                         {"Unary": 164, "Managed": 28, "Durable": 18, "Facade": 73, "Unavailable": 2})
        self.assertEqual(Counter(row["execution"] for row in rows.values()),
                         {"focused": 279, "dispatch-only": 1, "unavailable": 3, "test-only": 2})
        self.assertEqual(len({row["execution_test"] for row in rows.values() if row["execution"] == "focused"}), 121)
        self.assertEqual(Counter(row["application"] for row in rows.values()),
                          {"focused": 278, "open": 2, "blocked": 5})
        self.assertEqual(len({r['application_test'] for r in rows.values() if r['application'] == 'focused'}), 127)
        self.assertEqual(Counter(r['execution'] for r in rows.values() if r['application'] == 'open'),
                           {'focused': 1, 'dispatch-only': 1})
        for path, row in rows.items():
            self.assertIn("::", row["route_owner"], path)
            external = path in {'/tinkle.v1.PaymentsService/' + name for name in
                                ('GetPaymentForm', 'ValidatePaymentDetails', 'SubmitPayment')}
            exact = path == '/tinkle.v1.ChannelsService/GetChannelMessages' or external
            self.assertEqual('provider_refusal_test' in row, external, path)
            self.assertEqual('unary_denial_test' in row, exact, path)
            self.assertEqual('dispatch_test' in row, row['route'] == 'Unary' and not exact, path)
            self.assertEqual("denial_test" in row, row["route"] == "Unavailable", path)
            for axis in ("execution", "application"):
                focused = row[axis] in ("focused", "test-only", "cache-only")
                self.assertEqual(axis + "_owner" in row, focused, path)
                self.assertEqual(axis + "_test" in row, focused, path)
                self.assertNotIn(row.get(axis + "_test"), (coverage["DISPATCH"], coverage["DENIAL"]))
        for key, owner, execution in [
            ("SocialService/GetDaily", "service_catalog::impl_services!", "focused"),
            ("MessagesService/ReadThread", "services::typed_methods!", "focused"),
            ("AuthService/SignInBot", "enrollment/bot::stage", "focused"),
            ("UpdatesService/ListUpdates", "client::call_initialized", "test-only"),
            ("AuthService/ActivateEnrollment", "enrollment::activate_persisted", "focused"),
            ("FilesService/UploadPart", "services::upload_part", "focused"),
            ("MessagesService/CancelSend", "actions::run_action", "focused"),
        ]:
            row = rows["/tinkle.v1." + key]
            self.assertEqual((row["route_owner"], row["execution"]), (owner, execution), key)

    def test_community_reads_separate_explicit_checks_and_committed_snapshots(self):
        rows = self.ledger['rpcs']
        for service, method in [
            ('Messages', 'GetRoomMembers'), ('Messages', 'GetChatDetails'), ('Channels', 'GetParticipant'),
            ('Channels', 'GetParticipants'), ('Channels', 'GetJoinRequests'),
        ]:
            row = rows[f'/tinkle.v1.{service}Service/{method}']
            self.assertTrue(row['repair_owner'].startswith('updates/room_state'))
            self.assertTrue(row['application_owner'].startswith('chats/room/local::local_'))
            self.assertEqual(row['application_scope'], 'committed-room-observation')
            self.assertEqual(row['execution_test'], row['application_test'])
            self.assertIn('src/updates/room_state/tests.rs::', row['execution_test'])
        check = rows['/tinkle.v1.ChannelsService/CheckUsername']
        self.assertEqual(check['application_owner'], 'chats/room_commands::check_channel_username')
        self.assertNotIn('repair_owner', check)
        for method in ('UpdateUsername', 'ToggleUsername'):
            self.assertNotEqual(check['execution_test'], rows[f'/tinkle.v1.ChannelsService/{method}']['execution_test'])

    def test_community_evidence_requires_current_local_delivery_and_dispatch(self):
        sdk = ROOT / 'crates/tinkle-sdk'
        read = Path.read_text
        for file, guard in [
            ('chats/room_commands', 'latest.viewer != basis.viewer'),
            ('chats/room/local', 'before != current.as_ref().and_then(|(_, lease)| *lease)'),
            ('updates/room_state', 'self.confirm_route(kind).await?'),
            ('updates/bots/display', 'query_scope.local(db, key)'),
            ('updates/bots/display', '!same_scope(&scope_for(&caller, user)?, &scope)'),
            ('updates/bots/display', 'scope_for(&caller, user).is_ok_and(|active| same_scope(&active, &expected))'),
            ('updates/bots/display_tests', 'c.allow_bot_messages(72)'),
        ]:
            target = sdk / f'src/{file}.rs'
            self.assertIn(guard, read(target))

            def changed(path):
                return read(path).replace(guard, 'other') if path == target else read(path)

            rows = {path.removeprefix('/tinkle.v1.').replace('Service/', '/'): dict(row, supporting_tests=[])
                    for path, row in self.ledger['rpcs'].items()}
            with self.subTest(guard=guard), patch.object(Path, 'read_text', changed), self.assertRaises(ValueError):
                coverage['community_read_evidence'](sdk, rows)

    def test_boost_reads_do_not_inherit_assignment_evidence(self):
        rows = self.ledger['rpcs']
        methods = ('GetBoostConfiguration', 'GetMyBoosts', 'GetBoostStatus', 'ListBoosts', 'GetUserBoosts')
        for method in methods:
            row = rows['/tinkle.v1.BoostsService/' + method]
            self.assertEqual(row['application_scope'], 'boost-snapshot')
            self.assertEqual(row['execution_owner'], 'sending/direct::call')
            self.assertEqual(row['application_test'], row['execution_test'])
            self.assertFalse(row['response_updates'])
        self.assertEqual(len({rows['/tinkle.v1.BoostsService/' + m]['application_test'] for m in methods}), 4)
        for method, fixture in [('ListBoosts', 'boost_assignment_fences_a_pending_contributor_page'),
                                ('GetUserBoosts', 'boost_contributor_reads_stop_on_access_changes_without_boost_hints')]:
            self.assertIn('src/sending/boost_command_tests.rs::' + fixture,
                          rows['/tinkle.v1.BoostsService/' + method]['supporting_tests'])

    def test_bot_settings_are_scoped_without_conferring_grants(self):
        rows = [row for path, row in self.ledger['rpcs'].items()
                if path.startswith('/tinkle.v1.BotsService/') and row['route'] == 'Unary']
        self.assertEqual(len(rows), 14)
        for row in rows:
            self.assertEqual(row['execution_owner'], 'sending/direct::call')
            self.assertEqual(row['application_owner'], 'sending/direct::call')
            if row['response_updates']:
                self.assertEqual(row['response_handling'], 'bot-receipt')
                self.assertEqual(row['application_scope'], 'bot-withdrawal')
            else:
                self.assertEqual(row['application_scope'], 'human-bot-readback')
                self.assertIn('src/updates/bots/display_tests.rs::protected_bot_settings_readback_and_revision_never_replay_grant',
                              row['supporting_tests'])

    def test_bot_sessions_are_human_owner_operations_not_bot_auth(self):
        rows = self.ledger["rpcs"]
        for method, operation, supporting in [
            ("GetBotSessions", "load_bot_sessions", "malformed_ids_duplicates_and_invalid_timestamps_reject_the_entire_snapshot"),
            ("RevokeBotSession", "revoke_bot_session", "lost_revoke_reply_is_unconfirmed_and_not_replayed_on_reconnect"),
        ]:
            row = rows["/tinkle.v1.BotsService/" + method]
            self.assertEqual((row["route"], row["execution"], row["application"]), ("Managed", "focused", "focused"))
            for axis in ("route", "execution", "application"):
                self.assertEqual(row[axis + "_owner"], "bot_sessions::" + operation)
            self.assertEqual(row["application_scope"], "human-owner-bot-sessions")
            self.assertEqual(row["execution_test"], coverage["BOT_SESSIONS"])
            self.assertEqual(row["raw_denial_test"], coverage["DENIAL"])
            self.assertIn(coverage["BOT_TESTS"] + supporting, row["supporting_tests"])

    def test_bot_enrollment_is_not_credited_from_refusal_or_policy(self):
        row = self.ledger["rpcs"]["/tinkle.v1.AuthService/SignInBot"]
        self.assertEqual((row["route"], row["execution"], row["application"]), ("Managed", "focused", "focused"))
        self.assertEqual(row["execution_test"], "tests/bot_runtime.rs::protected_exact_retry_rotation_and_retirement")
        self.assertEqual(row["application_test"], "tests/bot_runtime.rs::cancelled_delivery_recovers_without_token_and_never_enters_a_human_session")
        self.assertEqual(row["application_scope"], "rust-bot-enrollment")
        self.assertEqual(row["application_owner"], "enrollment/bot::activate")
        self.assertNotIn("adapter", row)
        self.assertEqual(row["raw_denial_test"], coverage["DENIAL"])
        self.assertEqual(row["policy_test"], "src/bot_runtime/transport.rs::inner_target_policy_is_closed_over_the_published_inventory")
        self.check_chat_drift([
            ('lib', 'pub mod bot_runtime;'),
            ('client', '| tinkle_sdk_schema::methods::authservice::SIGN_IN_BOT'),
            ('../tests/service_catalog', 'methods::authservice::SIGN_IN_BOT,'),
            ('enrollment/bot', 'self.stage(token, false)'),
            ('enrollment/bot', 'auth::SIGN_IN_BOT'),
            ('enrollment/bot', 'TrustSource::Bootstrap(self.trust.clone())'),
            ('bot_runtime/transport', 'if !allowed(self.returning, method)'),
            ('bot_runtime/transport', 'allowed(returning, auth::SIGN_IN_BOT)'),
            ('enrollment/bot', 'self.prove(version, record).await?'),
            ('../tests/bot_runtime', 'assert_eq!(id.unwrap(), BOT)'),
            ('../tests/bot_runtime', 'peer.1.received.notified()'),
            ('../tests/bot_runtime', 'bytes.windows(status.len()).any(|part| part == status)'),
            ('../tests/bot_runtime', 'assert_eq!(error, expected)'),
        ])

    def test_bot_bootstrap_checks_current_version_after_opening(self):
        target = ROOT / 'crates/tinkle-sdk/src/enrollment/bot.rs'
        read = Path.read_text
        opening = (
            '        self.transport\n'
            '            .open(&self.config, TrustSource::Bootstrap(self.trust.clone()))\n'
            '            .await?;\n'
        )
        version_check = '        let result = self.current(version).await;\n'
        self.assertIn(opening + version_check, read(target))

        def reversed_bootstrap(path):
            text = read(path)
            return text.replace(opening + version_check, version_check + opening, 1) if path == target else text

        with patch.object(Path, 'read_text', reversed_bootstrap), self.assertRaisesRegex(ValueError, 'in bootstrap'):
            check()

    def test_negotiated_direct_messages_require_separate_consumer_evidence(self):
        self.assertEqual(set(self.ledger['incoming_direct_messages']),
                         {'human', 'baseline', 'gap', 'durable', 'reply', 'overflow'})
        sdk = ROOT / 'crates/tinkle-sdk'
        read = Path.read_text
        for source, marker in [
            ('incoming/wire', 'batch.predecessor_checkpoint != prior.checkpoint'),
            ('incoming/wire', '.install_and_confirm(handle, state)'),
            ('incoming/tests', 'peer.notify(text(8, 1))'),
            ('enrollment/bot/inbox', 'inbox.prepare_reply(db, &pending, &text, key)'),
        ]:
            target = sdk / f'src/{source}.rs'
            with self.subTest(marker=marker):
                self.assertIn(marker, read(target))
                def changed(path):
                    return read(path).replace(marker, 'removed()') if path == target else read(path)
                with patch.object(Path, 'read_text', changed), self.assertRaises(ValueError):
                    coverage['incoming_evidence'](sdk)

    def test_recent_read_and_test_only_page_are_separate(self):
        ledger = self.ledger
        read = ledger["rpcs"]["/tinkle.v1.MessagesService/GetRecentReactions"]
        self.assertEqual((read["route"], read["execution"], read["application"]), ("Facade", "focused", "focused"))
        self.assertEqual(read["route_owner"], "services::get_recent_reactions")
        self.assertEqual(read["application_owner"], "recent_reactions::load_recent_reactions")
        self.assertEqual(read["rpc_caller"], "updates::fetch_recent_reactions")
        self.assertEqual(read["application_test"], coverage["RECENTS"])
        self.assertNotEqual(read["facade_test"], read["application_test"])
        self.assertFalse(read["response_updates"])
        updates = ledger["recipient_updates"]
        page = updates["RecentReactionsChanged"]
        self.assertEqual((page["recipient"], page["evidence"]), ("reread", "test-only"))
        self.assertEqual(page["reread_owner"], read["rpc_caller"])
        self.assertEqual(page["test"], coverage["RECENTS"])
        self.assertIn(coverage["HELD_RECENTS"], page["supporting_tests"])
        self.assertEqual(len(page["storage_tests"]), 1)
        self.assertEqual({name.split('::')[1] for name in page['initial_cut_tests']}, {
            'first_protected_cut_retires_ordinary_reactions_and_a_late_read_across_reopen',
            'first_cut_withdraws_only_its_collection_and_fences_pre_cut_writers'})
        self.assertEqual(Counter(r["evidence"] for r in updates.values()), {"test-only": 78})
        self.assertEqual(Counter(r['recipient'] for r in updates.values()),
                         {'receipt': 1, 'quarantine': 1, 'project': 8, 'withdrawal': 4, 'reread': 59,
                          'ephemeral-reject': 3, 'restricted-reject': 2})

    def test_billing_summary_keeps_entitlement_execution_and_checkout_authority_separate(self):
        rows = self.ledger['rpcs']
        history = rows['/tinkle.v1.PaymentsService/ListPayments']
        coverage_read = rows['/tinkle.v1.PaymentsService/GetMyEntitlements']
        anchor = ('src/updates/configuration_tests/ledger.rs::'
                  'protected_ledger_preserves_order_and_checkout_uncertainty_through_repair_and_reopen')
        self.assertEqual((history['execution'], history['application']), ('focused', 'focused'))
        self.assertEqual((history['execution_owner'], history['repair_owner']), ('updates/ledger::collect',) * 2)
        self.assertEqual(history['application_owner'], 'chats/snapshots::local_billing_details')
        self.assertEqual((history['execution_test'], history['application_test']), (anchor, anchor))
        self.assertTrue(any('repeated_or_cross_partition_ledger' in t for t in history['supporting_tests']))
        self.assertTrue(any('recipient_and_display_reject' in t for t in history['supporting_tests']))
        self.assertEqual((coverage_read['repair_owner'], coverage_read['repair_test']), ('boost_inventory::refresh_inventory', anchor))
        self.assertEqual((coverage_read['execution_owner'], coverage_read['application_owner']), ('sending/direct::call',) * 2)
        direct = 'src/sending/payment_command_tests.rs::billing_held_reads_lose_to_claim_and_each_selector_is_independent'
        self.assertEqual((coverage_read['execution_test'], coverage_read['application_test']), (direct, direct))
        self.assertEqual(coverage_read['application_scope'], 'private-ledger-result')

    def test_daily_tray_is_a_paired_owner_read_not_a_publication_or_a_poll(self):
        anchor = ('src/updates/configuration_tests/daily_tray.rs::'
                  'protected_tray_orders_all_authors_and_rechecks_visibility_before_delivery')
        for method in ('ListDailyFeed', 'BatchGetDailyAvailability'):
            row = self.ledger['rpcs']['/tinkle.v1.SocialService/' + method]
            self.assertEqual((row['execution'], row['application']), ('focused', 'focused'))
            self.assertEqual((row['execution_owner'], row['repair_owner']), ('updates/daily_tray::collect',) * 2)
            self.assertEqual((row['application_owner'], row['application_scope']),
                             ('chats/snapshots::local_daily_tray', 'owner-daily-tray'))
            self.assertEqual((row['execution_test'], row['application_test']), (anchor, anchor))
            self.assertFalse(row['response_updates'])
            self.assertTrue(any('malformed_or_withdrawn_tray' in t for t in row['supporting_tests']))
            self.assertTrue(any('only_live_session_on_original_database' in t for t in row['supporting_tests']))
            self.assertTrue(any('first_deadline_retires_whole_tray' in t for t in row['supporting_tests']))
        recipient = self.ledger['recipient_updates']['DailyAvailabilityChanged']
        self.assertEqual((recipient['evidence'], recipient['reread_owner']), ('test-only', 'updates/publications::reconcile'))
        self.assertNotEqual(recipient['test'], anchor)

    def test_call_lists_share_the_owner_workflow_not_the_direct_readers(self):
        rows = self.ledger['rpcs']
        anchor = ('src/updates/configuration_tests/call_lists.rs::'
                  'protected_call_lists_reopen_without_connection_effects_or_resurrecting_a_deletion')
        for method, prior in [
            ('ListActiveCalls', 'tests/support/direct_calls.rs::incoming_call_cannot_hide_a_malformed_or_duplicate_row'),
            ('ListCallHistory', 'src/sending/group_command_tests.rs::history_read_cannot_reinsert_rows_after_a_delete_even_without_a_hint'),
        ]:
            row = rows['/tinkle.v1.CallsService/' + method]
            self.assertEqual((row['execution'], row['application']), ('focused', 'focused'))
            self.assertEqual((row['execution_owner'], row['repair_owner']), ('updates/calls/lists::display_lists',) * 2)
            self.assertEqual(row['application_owner'], 'chats/snapshots::local_call_lists')
            self.assertEqual((row['execution_test'], row['application_test']), (anchor, anchor))
            self.assertIn(prior, row['supporting_tests'])
            self.assertTrue(any('duplicate_across_history_pages' in t for t in row['supporting_tests']))
            self.assertTrue(any('confirmed_removals_win_across_reopen' in t for t in row['supporting_tests']))
            self.assertTrue(any('unsupported_active_reader_preserves_ordinary_history' in t for t in row['supporting_tests']))
            self.assertTrue(any('presentation_refresh_and_disconnect' in t for t in row['supporting_tests']))
            self.assertTrue(any('recipient_terminal_beats_overlapping_active' in t for t in row['supporting_tests']))
            if method == 'ListCallHistory':
                self.assertEqual((row['direct_owner'], row['direct_test']), ('sending/direct::call', prior))

    def test_private_sticker_reads_are_not_send_or_asset_lookup_evidence(self):
        rows = self.ledger['rpcs']
        prefix = '/tinkle.v1.StickersService/'
        library = 'src/updates/stickers_tests/catalog.rs::library_observes_only_committed_members_withdrawal_and_reopen'
        for method in ('GetInstalledPacks', 'GetPack', 'GetRecentStickers', 'GetFavoriteStickers'):
            row = rows[prefix + method]
            self.assertEqual((row['execution'], row['application']), ('focused', 'focused'))
            self.assertEqual((row['execution_owner'], row['repair_owner']), ('updates/stickers::read',) * 2)
            self.assertEqual((row['execution_test'], row['application_test']), (library, library))
            self.assertEqual(row['application_owner'], 'chats/snapshots::local_sticker_library')
            self.assertEqual(row['application_scope'], 'private-sticker-library')
            self.assertTrue(any('private_catalog_denial_at_each_reader' in t for t in row['supporting_tests']))
            self.assertEqual(any('supervisor_catalog_commit' in t for t in row['supporting_tests']),
                             method in ('GetInstalledPacks', 'GetRecentStickers'))
            self.assertEqual('foreground_test' in row, method != 'GetFavoriteStickers')
            if 'foreground_test' in row:
                self.assertEqual(row['foreground_test'], 'src/updates/configuration_tests.rs::'
                                 'protected_catalog_waits_for_members_and_recovers_without_new_hints')
        asset = rows[prefix + 'GetStickerAssets']
        self.assertEqual((asset['execution_test'], asset['application_test']), (coverage['STICKER'],) * 2)
        self.assertEqual(asset['repair_owner'], 'updates/stickers::read')
        self.assertIn('ordered_catalog_reopens', asset['repair_test'])
        self.assertNotEqual(asset['repair_test'], library)

    def test_domain_page_evidence_separates_reads_withdrawals_and_refusals(self):
        updates = self.ledger['recipient_updates']
        by_tag = {row['tag']: row for row in updates.values()}
        self.assertEqual(set(by_tag), set(range(1, 79)))
        for domain, tags in [('rooms', range(20, 27)), ('stickers', range(36, 41)), ('representations', range(45, 48)),
                             ('bots', range(48, 52)), ('calls', range(57, 67)), ('publications', range(67, 74)),
                             ('benefits', range(74, 79))]:
            for tag in tags:
                row = by_tag[tag]
                self.assertTrue(row['test'].startswith(f'src/updates/{domain}_tests.rs::'), tag)
                if tag in (58, 59):
                    policy = 'ephemeral-reject' if tag == 58 else 'restricted-reject'
                    self.assertTrue(row['test'].endswith('::private_wakes_refuse_replay_across_reopen_without_signaling'))
                elif tag in (22, 66, 68, 72):
                    policy = 'withdrawal'
                elif tag in (67, 70, 71):
                    policy = 'project'
                else:
                    policy = 'reread'
                self.assertEqual(row['recipient'], policy, tag)
                self.assertEqual('reread_owner' in row, policy == 'reread', tag)
                self.assertEqual('withdrawal_owner' in row, policy == 'withdrawal', tag)

    def test_visual_rereads_require_positive_evidence_separate_from_denial(self):
        updates = self.ledger['recipient_updates']
        prefix = 'src/updates/visual_jobs_tests.rs::'
        for tag, name in enumerate(('ChatPhotoUpdateChanged', 'ChannelPhotoUpdateChanged',
                                    'ProfilePhotoUpdateChanged', 'AssetChangeChanged'), 41):
            row = updates[name]
            self.assertEqual((row['tag'], row['recipient'], row['evidence']), (tag, 'reread', 'test-only'))
            self.assertEqual(row['test'], prefix + 'visual_jobs_reread_original_selectors_and_commit_with_mixed_page_across_restart')
            self.assertEqual(row['negative_test'], prefix + 'malformed_or_unmatched_private_selectors_never_authorize_a_lookup')
            self.assertEqual('denial_test' in row, tag in (41, 42, 44))
        self.assertEqual(updates['ChannelPhotoUpdateChanged']['denial_test'],
                         'src/updates/visual_jobs_room_tests.rs::channel_photo_duplicates_cannot_substitute_a_main_or_bypass_denial')
        self.assertEqual(updates['ChatPhotoUpdateChanged']['denial_test'],
                         prefix + 'malformed_denied_and_superseded_reads_cannot_settle_or_advance')

    def test_target_journal_application_is_not_facade_execution_or_recipient_replay(self):
        row = self.ledger['rpcs']['/tinkle.v1.MessagesService/ListMessageChanges']
        self.assertEqual((row['execution_owner'], row['execution_test']), ('client::list_message_changes',
                         'tests/client_integration.rs::list_message_changes_validates_pages'))
        self.assertEqual((row['application'], row['application_owner'], row['application_scope']),
                         ('focused', 'client::reconcile_target_inner', 'target-journal-to-local'))
        self.assertEqual(row['application_test'], 'tests/journal.rs::filtered_horizons_and_gaps_preserve_local_clocks_not_coverage')
        self.assertEqual(len(row['supporting_tests']), 9)
        self.assertEqual(len({t for t in row['supporting_tests'] if t.startswith('tests/journal.rs::')}), 5)
        self.assertNotIn(row['application_test'], row['supporting_tests'])
        self.assertFalse(row['response_updates'])

    def test_recipient_rereads_and_restricted_refusal(self):
        updates = self.ledger['recipient_updates']
        for tag, name, module in [
            (10, 'ScheduledMessagesChanged', 'settlement'), (13, 'SendStatusChanged', 'settlement'),
            (14, 'DialogChanged', 'own_dialog'), (15, 'DialogRemoved', 'own_dialog'),
            (54, 'ConfigurationChanged', 'configuration'), (56, 'ReconciliationRequired', 'configuration'),
        ]:
            row = updates[name]
            self.assertEqual((row['tag'], row['recipient'], row['evidence']), (tag, 'reread', 'test-only'))
            self.assertTrue(row['test'].startswith(f'src/updates/{module}_tests.rs::'))
        for name in ('ConfigurationChanged', 'ReconciliationRequired'):
            self.assertIn('_denial_of_either_reader_', updates[name]['denial_test'])
        self.assertEqual(len(set(updates['ContentSettingsChanged']['mixed_tests'])), 5)
        self.assertEqual(len(updates['ConfigurationChanged']['discovery_tests']), 2)
        self.assertEqual(updates['WorkforceUserInfoChanged'], dict(tag=55, recipient='restricted-reject',
                         replay_test='src/updates/configuration_tests.rs::workforce_refusal_survives_held_poll_stop_and_replay_without_reauthorization',
                         evidence='test-only', test='src/updates/configuration_tests.rs::'
                         'workforce_user_info_changed_blocks_mixed_page_without_delivery_or_progress'))

    def test_chat_commands_and_repair_have_independent_ownership(self):
        rows = self.ledger['rpcs']
        for method, execution, application, fixture in [
            ('SetDialogPin', 'own_dialog_command', None, 'desired_pin_and_space'),
            ('MoveDialogToSpace', 'own_dialog_command', None, 'desired_pin_and_space'),
            ('EditMessage', 'edit_message', None, 'edit_preserves_presence'),
            ('DeleteMessages', 'delete_messages', None, 'selected_counts_never'),
            ('SetMessagePin', 'set_message_pin', None, 'pins_are_independent'),
            ('UnpinAllMessages', 'clear_shared_pins', None, 'pins_are_independent'),
            ('SendVote', 'vote_poll', None, 'opaque_multivote'),
            ('ClosePoll', 'close_poll', None, 'opaque_multivote'),
            ('GetUnreadMentions', 'unread_wire', 'local_unread_mentions', 'cold_foreground_discovers'),
            ('GetUnreadReactions', 'unread_wire', 'local_unread_reactions', 'dialog_repair_uses'),
            ('GetPollResults', 'refresh_engagement', 'local_poll', 'production_supervisor_fills'),
            ('ListMessageReactions', 'participant_lists', 'local_reactors', 'participants_repair_without'),
            ('GetPollVotes', 'participant_lists', 'local_poll_voters', 'participants_repair_without'),
            ('BatchGetMessageReactions', 'repair_participants', 'local_reactions', 'participants_batch_supplements'),
        ]:
            row = rows['/tinkle.v1.MessagesService/' + method]
            with self.subTest(method=method):
                self.assertEqual((row['execution'], row['application']), ('focused', 'focused'))
                self.assertTrue(row['execution_owner'].endswith('::' + execution))
                self.assertTrue(row['application_owner'].endswith('::' + (application or execution)))
                self.assertIn('::' + fixture, row['execution_test'])
                self.assertEqual(row['execution_test'], row['application_test'])
                self.assertNotIn('response_test', row)
                if application:
                    self.assertEqual(row['application_scope'], 'repair-to-local')
                    self.assertFalse(row['response_updates'])
                else:
                    self.assertTrue(row['supporting_tests'])
        for method in ('MarkHistoryRead', 'ReadThread', 'ReadMentions', 'ReadReactions'):
            row = rows['/tinkle.v1.MessagesService/' + method]
            self.assertEqual(row['rpc_caller'], 'chats/unread::dispatch_read')
            self.assertEqual(row['application_owner'], 'own_dialog::own_dialog_command')
            self.assertIn('explicit_commands_have_distinct_routes', row['supporting_tests'][0])

    def test_channel_history_and_live_activity_owners(self):
        rows = self.ledger['rpcs']
        visible = coverage['CHANNEL'] + 'only_visible_channel_anchors_and_bounded_selections_dispatch'
        for method, operation, fixture in [
            ('ReadChannelHistory', 'read_channel_through', visible),
            ('DeleteChannelHistory', 'clear_channel_history', visible),
            ('DeleteChannelMessages', 'delete_channel_messages',
             coverage['CHANNEL'] + 'affected_count_is_not_identity_and_withdrawals_survive_invalid_receipts'),
        ]:
            row = rows['/tinkle.v1.ChannelsService/' + method]
            for axis in ('execution', 'application'):
                self.assertEqual((row[axis], row[axis + '_owner'], row[axis + '_test']),
                                 ('focused', 'chats/mutations/channel::' + operation, fixture))
            self.assertEqual((row['route'], row['response_handling'], row['response_owner']),
                             ('Unary', 'typed-hints', 'service_catalog::invoke_with_updates'))
            self.assertEqual(row.get('response_test'), coverage['CHANNEL'] +
                             'compatibility_reply_routes_both_lists_without_rewriting_the_receipt'
                             if method == 'DeleteChannelMessages' else None)
        exact = rows['/tinkle.v1.ChannelsService/GetChannelMessages']
        self.assertEqual((exact['route'], exact['unary_denial_test'], exact['raw_denial_test']),
                         ('Unary', coverage['DISPATCH'], coverage['DENIAL']))
        self.assertEqual(exact['route_owner'], exact['execution_owner'])
        self.assertEqual(exact['application_scope'], 'repair-to-local')
        typing = rows['/tinkle.v1.MessagesService/SetTyping']
        self.assertEqual(typing['rpc_caller'], 'chats/activity::send_scoped')
        sample = rows['/tinkle.v1.MessagesService/GetRoomOnlineCount']
        for row, worker, reader, fixture in [
            (exact, 'updates/channel::refresh_channel', 'chats/messages::local_messages_by_id',
             coverage['CHANNEL'] + 'ambiguous_delete_reopens_as_exact_reads_not_command_replay'),
            (typing, 'chats/activity::send_activity', 'chats/activity::send_activity',
             coverage['ACTIVITY_SEND'] + 'exact_chat_and_thread_commands_preserve_false_and_cancel'),
            (sample, 'chats/activity/sampling::sample', 'chats/activity::observe_online_count',
             coverage['ACTIVITY'] + 'sampled_zero_expires_at_observation_time_and_invalid_replies_are_ignored'),
        ]:
            self.assertEqual((row['execution'], row['application'], row['response_handling']), ('focused', 'focused', 'no-field'))
            self.assertEqual((row['execution_owner'], row['application_owner']), (worker, reader))
            self.assertEqual((row['execution_test'], row['application_test']), (fixture, fixture))
            self.assertEqual(len(row['supporting_tests']), 3 if row is sample else 2)
        self.assertIn(coverage['CHANNEL_REPAIR'] + 'bad_count_salvages_only_independently_framed_withdrawals',
                      rows['/tinkle.v1.ChannelsService/DeleteChannelMessages']['supporting_tests'])
        self.assertIn(coverage['ACTIVITY'] + 'foreground_sampling_yields_after_one_page_without_observers', sample['supporting_tests'])

    def test_managed_repairs_and_local_search_are_not_direct_trigger_evidence(self):
        rows = self.ledger['rpcs']
        thread = rows['/tinkle.v1.MessagesService/ListThreadMessages']
        self.assertEqual(thread['execution_owner'], 'updates/unread::fetch_unread')
        self.assertEqual(thread['execution_test'], coverage['UNREAD'] + 'changed_thread_coalesces_with_direction_and_invalid_membership_cannot_publish')
        self.assertEqual(thread['execution_test'], thread['application_test'])
        self.assertNotIn(thread['execution_test'], thread['test_only_pages'] + thread['recipient_tests'])
        self.assertEqual(rows['/tinkle.v1.MessagesService/GetRecentReactions']['repair_owner'],
                         'updates/engagement::refresh_engagement')
        search = rows['/tinkle.v1.MessagesService/Search']
        self.assertEqual(search['local_snapshot']['owner'], 'chats/messages::search_local_messages')
        self.assertEqual((search['application'], search['execution']), ('open', 'focused'))
        self.assertNotEqual(search['execution_test'], search['local_snapshot']['test'])
        lookup = rows['/tinkle.v1.MessagesService/GetMessages']
        self.assertEqual(lookup['local_snapshot'], dict(owner='chats/messages::local_messages_by_id',
                                                        test=search['local_snapshot']['test']))
        self.assertNotIn(lookup['local_snapshot']['test'], [lookup['execution_test'], lookup['application_test']])

    def test_local_lookup_and_protected_file_authorization_are_distinct(self):
        self.check_chat_drift([
            ('chats/messages', 'self.local_messages_by_id(vec![id]).await'),
            ('chats/messages/tests', 'assert!(batch.messages[0].is_none())'),
            ('files/viewer', 'caller.media_message(owner, chat, message_id).await?'),
            ('files/viewer', '.authorize_delivery(self.source.file_id, context, &file, cancel)'),
        ])

    def test_live_activity_anchored_separately_from_recipient_rejection(self):
        for tag, name, observer, fixture in [
            (52, 'TypingChanged', 'observe_activity', 'chat_thread_expiry_cancel_and_observer_lifetimes'),
            (53, 'RoomOnlineCountChanged', 'observe_online_count', 'samples_are_scoped_ordered_and_withheld_without_fetching'),
        ]:
            row = self.ledger['recipient_updates'][name]
            self.assertEqual((row['tag'], row['recipient'], row['evidence']), (tag, 'ephemeral-reject', 'test-only'))
            self.assertEqual(row['test'], coverage['ACTIVITY'] + 'recipient_rejects_both_live_cases_and_restart_has_no_activity')
            self.assertEqual(row['live_test'], coverage['ACTIVITY'] + fixture)
            self.assertEqual(row['observer'], 'chats/activity::' + observer)
            self.assertIn(coverage['ACTIVITY'] + 'held_disclosures_expire_without_another_pull', row['delivery_tests'])
            self.assertIn(coverage['ACTIVITY'] + 'busy_cache_binds_activity_but_never_discloses_the_handshake_backlog', row['delivery_tests'])
            self.assertNotIn(row['test'], row['delivery_tests'])

    def test_chat_recipient_evidence_is_not_command_or_live_evidence(self):
        updates = self.ledger['recipient_updates']
        pins = updates['MessagePinsChanged']
        self.assertEqual([updates[name]['tag'] for name in (
            'MessagePinsChanged', 'MessageReactionsChanged', 'PollChanged', 'RecentReactionsChanged',
            'ReadStateChanged', 'DraftChanged', 'UnreadMentionsChanged', 'UnreadReactionsChanged',
        )], [6, 7, 8, 11, 16, 17, 18, 19])
        recent = self.ledger['rpcs']['/tinkle.v1.MessagesService/GetRecentReactions']
        self.assertNotIn(recent['live_refresh_test'], updates['RecentReactionsChanged']['supporting_tests'])
        self.assertIn('::thread_pins_use_exact', pins['test'])
        self.assertIn('::unscoped_pins_commit_exact', pins['chat_test'])
        self.assertIn('::thread_lists_reject_invalid_selectors', pins['scope_test'])
        for name in ('MessagePinsChanged', 'ReadStateChanged', 'UnreadMentionsChanged', 'UnreadReactionsChanged'):
            row = updates[name]
            self.assertEqual((row['recipient'], row['evidence']), ('reread', 'test-only'))
            self.assertNotEqual(row['chat_test'], row['test'])
        for name in ('MessageReactionsChanged', 'PollChanged'):
            row = updates[name]
            self.assertEqual((row['recipient'], row['evidence'], row['test']),
                             ('project', 'test-only', coverage['ENGAGEMENT_PAGE']))
        draft = updates['DraftChanged']
        self.assertEqual((draft['recipient'], draft['evidence'], draft['test']),
                         ('reread', 'test-only', coverage['DRAFT_PAGE']))
        self.assertNotEqual(draft['test'], self.ledger['rpcs']['/tinkle.v1.MessagesService/SetDraft']['response_test'])

    def test_account_recipient_policies_have_separate_negative_only_fixtures(self):
        self.assertEqual(set(coverage['ACCOUNT_POLICIES']), {
            'UserChanged', 'ContactsChanged', 'PeerBlockChanged', 'PrivacyChanged',
            'NotificationSettingsChanged', 'ContentSettingsChanged', 'ProfilePhotosChanged', 'SessionChanged',
        })
        for name in coverage['ACCOUNT_POLICIES']:
            row = self.ledger['recipient_updates'][name]
            self.assertEqual((row['recipient'], row['evidence']), ('reread', 'test-only'))
            self.assertEqual(row['test'], coverage['ACCOUNT_PAGE'])
            self.assertEqual(row['withdrawal_owner'], 'updates::account_withdrawal')
            self.assertEqual(row['repair_owner'], 'updates::wake_account_repair')
            self.assertEqual(len(row['supporting_tests']), 6)
            self.assertEqual(len(row['storage_tests']), 6)
            self.assertEqual(len(row['actual_worker_tests']), 3)
            self.assertEqual(len(row['worker_denial_tests']), 2 if name == 'UserChanged' else 1)
            for anchor in row['worker_denial_tests']:
                self.assertTrue(anchor.startswith('src/updates/worker_denial_tests.rs::'
                                                  f'recipient_denied_restart_scope_loss_late_{row["tag"]}_'))
            self.assertTrue(all(t.startswith(coverage['WORKER_TESTS']) for t in row['actual_worker_tests']))
            self.assertTrue(all(t.startswith(coverage['ACCOUNT_TESTS']) for t in row['supporting_tests']))
            self.assertTrue(all(t.startswith('../tinkle-sdk-storage/src/updates/account_tests.rs::')
                                for t in row['storage_tests']))
            self.assertNotIn('reread_owner', row)  # Dispatching repair is not a completed read.
        self.assertEqual(self.ledger['recipient_scope'], 'test-only: src/updates.rs::Page::project')
        for method in ('GetUpdateState', 'ListUpdates'):
            row = self.ledger['rpcs']['/tinkle.v1.UpdatesService/' + method]
            self.assertEqual((row['route'], row['execution'], row['application']),
                             ('Unavailable', 'test-only', 'blocked'))

    def test_desktop_confirmation_is_not_raw_dispatch_or_replay(self):
        ledger = self.ledger
        rows = ledger["rpcs"]
        end = rows["/tinkle.v1.CallsService/EndGroupCall"]
        terms = rows["/tinkle.v1.HelpService/AcceptTermsOfService"]
        for row, operation in [(end, "confirm_end_group_call"), (terms, "accept_terms_of_service")]:
            self.assertEqual((row["route"], row["execution"], row["application"]), ("Managed", "focused", "focused"))
            self.assertEqual(row["application_scope"], "desktop-rust-opt-in")
            self.assertEqual(row["route_owner"], "restricted::" + operation)
            self.assertEqual(row["application_owner"], row["route_owner"])
            self.assertEqual(row["raw_denial_owner"], "client::call_initialized")
            self.assertEqual(row["raw_denial_test"], coverage["DENIAL"])
            self.assertTrue(row["execution_test"].startswith("tests/restricted.rs::"))
            self.assertNotIn("typed_extractor", row)
            self.assertNotIn("adapter", row)
        self.assertEqual(terms["response_handling"], "no-field")
        self.assertEqual((end["response_handling"], end["response_owner"]), ("call-hint", "restricted::verify_end"))
        self.assertEqual(end["response_evidence"], "focused")
        self.assertEqual(end["response_test"], coverage["PAIRED_ROOM"])
        self.assertNotEqual(end["response_test"], end["execution_test"])
        self.assertEqual(ledger["call_delivery"]["group_call_test"], end["response_test"])
        self.assertEqual(ledger["call_delivery"]["event"], "SyncEvent::CallsChanged")
        self.assertEqual(ledger["call_delivery"]["direct_call_test"], coverage["CALL"])
        group = ledger['recipient_updates']['GroupCallChanged']
        self.assertEqual(group['recipient'], 'reread')
        self.assertNotEqual(group['test'], end['response_test'])
        leave = rows["/tinkle.v1.CallsService/LeaveGroupCall"]
        self.assertEqual((leave["execution"], leave["response_handling"]), ("focused", "call-control-receipt"))

    def test_content_preference_is_distinct_from_the_generated_adapter(self):
        ledger = self.ledger
        for method, verb in [("GetContentSettings", "load"), ("SetContentSetting", "set")]:
            row = ledger["rpcs"]["/tinkle.v1.AccountService/" + method]
            self.assertEqual((row["route"], row["execution"], row["application"]), ("Unary", "focused", "focused"))
            self.assertEqual(row["application_owner"], f"content_settings::{verb}_sensitive_content")
            self.assertEqual(row["application_scope"], "owner-sensitive-only")
            self.assertEqual(row["application_test"], coverage["PREFERENCE"])
            self.assertEqual(row["dispatch_test"], coverage["DISPATCH"])
            self.assertIn(coverage["CONTENT"] + "lost_reply_does_not_replay_on_reconnect", row["supporting_tests"])
            self.assertEqual(row["response_updates"], verb == "set")
        setter = ledger["rpcs"]["/tinkle.v1.AccountService/SetContentSetting"]
        self.assertEqual(setter["application_response_owner"], "content_settings::decode")
        self.assertEqual(setter["response_owner"], "service_catalog::invoke_with_updates")
        self.assertEqual(ledger["recipient_updates"]["ContentSettingsChanged"]["recipient"], "reread")

    def test_focused_fixtures_do_not_grant_response_or_recipient_coverage(self):
        ledger = self.ledger
        rows = ledger["rpcs"]
        sign_in = rows["/tinkle.v1.AuthService/SignIn"]
        self.assertEqual(sign_in["application_owner"], "enrollment::verify_sign_in")
        self.assertEqual(sign_in["application_scope"], "human-conditional-store")
        self.assertEqual(len(sign_in["supporting_tests"]), 4)
        self.assertEqual(rows["/tinkle.v1.AuthService/ActivateEnrollment"]["application_test"], sign_in["application_test"])
        for key, anchor in [("AuthService/SignIn", "INSTALL"), ("FilesService/AbortUpload", "FILE"),
                            ("AccountService/CancelProfilePhotoUpdate", "OWNERS"),
                            ("MessagesService/CancelSend", "SELECTOR"), ("SocialService/PublishDaily", "PUBLICATION")]:
            row = rows["/tinkle.v1." + key]
            self.assertEqual(row["execution_test"], coverage[anchor])
            if anchor in ('OWNERS', 'SELECTOR', 'PUBLICATION'):
                self.assertNotEqual(row['response_test'], row['execution_test'])
            else:
                self.assertNotIn("response_test", row)
        durable = {path: row for path, row in rows.items() if row['response_handling'] == 'durable-hints'}
        self.assertEqual(set(durable), {'/tinkle.v1.' + method for method in (
            'AccountService/SetProfilePhoto', 'AccountService/CancelProfilePhotoUpdate',
            'ChannelsService/EditPhoto', 'ChannelsService/CancelPhotoUpdate',
            'MessagesService/EditChatPhoto', 'MessagesService/CancelChatPhotoUpdate', 'MessagesService/CancelSend',
            'StickersService/CreateStickerAsset', 'StickersService/UpdateStickerAsset', 'StickersService/CancelAssetChange')})
        for path, row in durable.items():
            application = 'focused'
            self.assertEqual((row['response_owner'], row['application']), ('service_catalog::route_action_reply', application))
            self.assertEqual(row['response_test'],
                             'tests/domain_actions.rs::durable_replies_route_independent_frames_and_keep_only_exact_status')
        self.assertEqual({path: r['response_conflict_test'] for path, r in rows.items() if 'response_conflict_test' in r}, {
            '/tinkle.v1.MessagesService/CancelChatPhotoUpdate':
                'tests/domain_actions.rs::cancel_conflict_after_withholding_routes_only_withdrawals',
            '/tinkle.v1.MessagesService/CancelSend':
                'tests/domain_actions.rs::imported_cancel_rejects_stale_revision_before_sibling_publication',
        })
        for method in ('SendMessage', 'SendMedia', 'SendAlbum'):
            row = rows['/tinkle.v1.MessagesService/' + method]
            self.assertEqual(row['response_handling'], 'send-receipt')
            self.assertEqual(row['response_owner'], 'sending/direct::call')
            self.assertEqual(row['retained_response_owner'], 'sending/carriers::received')
            self.assertEqual('retained_response_test' in row, method != 'SendMessage')
            self.assertEqual('hydration_identity_test' in row, method != 'SendMessage')
        post = rows["/tinkle.v1.SocialService/PublishPost"]
        self.assertEqual(post["application_owner"], "publications::publication")
        self.assertNotEqual(post["route_owner"], post["application_owner"])
        end = rows["/tinkle.v1.CallsService/EndCall"]
        self.assertEqual((end["response_handling"], end["execution"], end["application"]),
                         ("direct-call-receipt", "focused", "focused"))
        self.assertIn(coverage["CALL"], end["supporting_tests"])
        self.assertEqual(ledger["publication_viewer"]["scope"], "live invalidation only")
        self.assertEqual(len(ledger['publication_viewer']['tests']), 4)
        for method in ('GetDaily', 'GetPost'):
            row = rows[f"/tinkle.v1.SocialService/{method}"]
            self.assertEqual((row['execution'], row['application']), ('focused', 'focused'))
            self.assertEqual(row['application_scope'], 'exact-publication-file')
            self.assertEqual(row['application_owner'], 'publication_viewer/access::publication_file')
            self.assertEqual(len(row['supporting_tests']), 2)
        self.assertEqual(ledger['recipient_updates']['DailyRemoved']['recipient'], 'withdrawal')

    def test_pinned_ledger(self):
        ledger = self.ledger
        rpcs = ledger["rpcs"]
        self.assertEqual(len(rpcs), 285)
        self.assertEqual(len({path.split('/')[1] for path in rpcs}), 17)
        for method in ("GetContacts", "GetSaved", "GetBlocked"):
            row = rpcs[f"/tinkle.v1.ContactsService/{method}"]
            self.assertEqual((row["route"], row["execution"], row["application"]),
                             ("Unary", "focused", "focused"))
        for method, reader, scope in [('GetDialogs', 'chats/chat::local_chats', 'hydrate-to-local'),
                                      ('GetHistory', 'chats/chat::local_messages', 'hydrate-to-local'),
                                      ('GetMessages', 'chats/engagement::local_reactions', 'reaction-repair-to-local')]:
            row = rpcs[f"/tinkle.v1.MessagesService/{method}"]
            self.assertEqual((row['execution'], row['application']), ('focused', 'focused'))
            self.assertEqual((row['application_owner'], row['application_scope']), (reader, scope))
            self.assertEqual(len(row['test_only_pages']), 3)
            self.assertTrue(set(row['test_only_pages']).isdisjoint([row['execution_test'], row['application_test']]))
            if method != 'GetMessages':
                self.assertEqual(row['local_snapshot']['test'], coverage['SNAPSHOT'])
                self.assertEqual(row['application_test'], coverage['CHAT'])
            else:
                self.assertEqual(row['repair_owner'], 'updates/engagement::refresh_engagement')
                self.assertIn('::dropped_or_lost_engagement_replies_rearm_exact_reads_without_replay', row['application_test'])
        self.assertEqual(rpcs['/tinkle.v1.MessagesService/GetDialogs']['local_push_test'], coverage['TOKEN'])
        self.assertEqual(rpcs['/tinkle.v1.MessagesService/GetHistory']['repair_owner'], 'cloud::cloud_history')
        for method in ("GetUpdateState", "ListUpdates"):
            row = rpcs[f"/tinkle.v1.UpdatesService/{method}"]
            self.assertEqual((row["route"], row["execution"], row["application"]),
                             ("Unavailable", "test-only", "blocked"))
        self.assertEqual(rpcs["/tinkle.v1.AuthService/SignInBot"]["execution"], "focused")
        updates = ledger["recipient_updates"]
        self.assertEqual(len(updates), 78)
        self.assertEqual(updates["MessageAccepted"]["evidence"], "test-only")
        self.assertEqual(updates["ContactsChanged"]["recipient"], "reread")
        self.assertEqual(updates["DialogChanged"]["evidence"], "test-only")

    def test_contact_writes_have_correlated_execution_and_application_evidence(self):
        ledger = self.ledger
        fixtures = set()
        for method, operation, decoder in [
            ("ImportContacts", "import_contacts", "import"),
            ("AddContact", "add_contact", "add"),
            ("DeleteContacts", "delete_contacts", "delete"),
            ("DeleteByPhones", "delete_saved_contacts", "saved"),
            ("ResetSaved", "clear_saved_contacts", "saved"),
        ]:
            row = ledger["rpcs"]["/tinkle.v1.ContactsService/" + method]
            self.assertEqual((row["route"], row["execution"], row["application"]), ("Unary", "focused", "focused"))
            self.assertEqual(row["dispatch_test"], coverage["DISPATCH"])
            self.assertEqual(row["execution_owner"], "contact_reads/writes::" + operation)
            self.assertEqual(row["application_owner"], row["execution_owner"])
            self.assertEqual(row["application_response_owner"], "contact_reads/writes/reply::" + decoder)
            self.assertEqual(row["application_test"], row["execution_test"])
            self.assertTrue(row["execution_test"].startswith("tests/contact_reads.rs::"))
            self.assertGreaterEqual(len(row["supporting_tests"]), 2)
            self.assertNotIn("response_test", row)
            fixtures.add(row["execution_test"])
        self.assertEqual(len(fixtures), 4)
        self.assertEqual(ledger["recipient_updates"]["ContactsChanged"]["recipient"], "reread")

    def test_thread_and_contact_commands_do_not_imply_replay(self):
        ledger = self.ledger
        rpcs = ledger["rpcs"]
        for path, owner in [("MessagesService/ListThreadMessages", "chats/unread::local_read_state"),
                            ("ContactsService/Block", "contact_reads::block_user"),
                            ("ContactsService/Unblock", "contact_reads::unblock_user")]:
            row = rpcs["/tinkle.v1." + path]
            self.assertEqual((row["execution"], row["application"]), ("focused", "focused"))
            self.assertEqual(row["application_owner"], owner)
            if path == 'MessagesService/ListThreadMessages':
                self.assertEqual(len(row['recipient_tests']), 7)
                self.assertEqual(len(row['test_only_pages']), 5)
            else:
                self.assertTrue(row['supporting_tests'])
        for method in ('ReadThread', 'ReadMentions', 'ReadReactions'):
            self.assertEqual(rpcs['/tinkle.v1.MessagesService/' + method]['application_owner'],
                             'own_dialog::own_dialog_command')
        for name in ("ThreadChanged", "ReadStateChanged"):
            row = ledger["recipient_updates"][name]
            self.assertEqual((row["recipient"], row["evidence"]), ("reread", "test-only"))
        self.assertEqual(ledger["recipient_updates"]["PeerBlockChanged"]["recipient"], "reread")

    def test_cache_observation_and_recovery_are_separate(self):
        ledger = self.ledger
        revisions = ledger["chat_revisions"]
        self.assertEqual(revisions["application"], "cache-only")
        self.assertEqual(revisions["owner"], "chats/revisions::subscribe_chat_revisions")
        self.assertTrue(revisions["tests"])
        access = ledger["recipient_updates"]["ConversationAccessChanged"]
        self.assertEqual((access["recipient"], access["evidence"]), ("quarantine", "test-only"))
        self.assertEqual(len(access["storage_tests"]), 2)

    def test_pending_reads_require_commit_and_authorization_signals(self):
        sdk = ROOT / 'crates/tinkle-sdk'
        read = Path.read_text
        for file, old in [
            ('src/self_profile/local.rs', 'authorization.changed()'),
            ('src/files/transfers.rs', 'wake.changed()'),
            ('src/sync_status.rs', 'cache.changed()'),
            ('src/incoming.rs', 'commits.changed()'),
            ('tests/support/self_profile.rs', 'assert!(reader_wakes.has_changed().unwrap())'),
            ('src/files/transfers/tests.rs', 'external.clear_principal('),
        ]:
            target = sdk / file
            self.assertIn(old, read(target))

            def without_signal(path):
                text = read(path)
                return text.replace(old, 'sleep(Duration::from_secs(1))') if path == target else text

            with self.subTest(file=file), patch.object(Path, 'read_text', without_signal), self.assertRaises(ValueError):
                coverage['chat_revisions'](sdk)

    def test_account_retrieval_requires_workers_and_independent_local_reads(self):
        sdk = ROOT / 'crates/tinkle-sdk'
        read = Path.read_text
        for module, anchor in [
            ('account_sync', 'directory::sync(client, owner, &mut directory)'),
            ('directory/refresh', 'caller.load_contacts(owner)'),
            ('directory/refresh', 'caller.load_saved_contacts(owner)'),
            ('directory/refresh', 'caller.load_blocked_peers(scope.owner, offset, 100)'),
            ('directory/refresh', 'caller.load_users(scope.owner, ids.to_vec())'),
            ('directory/refresh', 'caller.load_user_profile(scope.owner, id)'),
            ('preferences', '.load_sensitive_content(self.owner)'),
            ('session', 'account.get_sessions()'),
            ('directory', 'db.directory_lists(key)?.saved'),
        ]:
            target = sdk / f'src/{module}.rs'
            def omit(path):
                text = read(path)
                return text.replace(anchor, '') if path == target else text
            with self.subTest(anchor=anchor), patch.object(Path, 'read_text', omit), self.assertRaises(ValueError):
                coverage['account_read_workers'](sdk, {path.removeprefix('/tinkle.v1.').replace('Service/', '/'): {}
                                                       for path in self.ledger['rpcs']}, 'reopen')

    def test_secondary_readers_preserve_primary_scope(self):
        rows = self.ledger["rpcs"]
        self.assertEqual(rows["/tinkle.v1.UsersService/GetUsers"]["application_owner"], "contact_reads/users::load_users")
        for path, primary, secondary, scope in [
            ("UsersService/GetUserComplete", "self_profile::get_self_profile", "contact_reads/users::load_user_profile", "focused"),
            ("MessagesService/GetDialogs", "chats/chat::local_chats", "chats/chat::local_chats", "cache-only"),
            ("MessagesService/GetHistory", "chats/chat::local_messages", "chats/chat::local_messages", "cache-only"),
        ]:
            row = rows["/tinkle.v1." + path]
            reader = row["secondary_reader"]
            self.assertEqual((row["application_owner"], reader["owner"], reader["scope"]), (primary, secondary, scope))
            self.assertNotEqual(reader["test"], row["application_test"])

    def test_reply_and_completion_anchors_are_secondary_only(self):
        rows = self.ledger['rpcs']
        for method in ('PublishDaily', 'PublishPost'):
            row = rows['/tinkle.v1.SocialService/' + method]
            self.assertEqual(row['response_owner'], 'sending/direct::call')
            self.assertEqual(row['response_handling'], 'publication-receipt')
            self.assertEqual(row['retained_reply_owner'], 'publications::finish_reply')
            self.assertEqual(len(set(row['retained_reply_tests'])), 2)
            self.assertNotIn(row['application_test'], row['retained_reply_tests'])
        self.assertIn('compatibility_count_uses_distinct_ids', rows['/tinkle.v1.ChannelsService/DeleteChannelMessages']['receipt_test'])
        reaction = rows['/tinkle.v1.MessagesService/SendReaction']
        self.assertEqual(reaction['rpc_caller'], 'community/engagement::send_checked')
        self.assertEqual(len(set(reaction['uncached_tests'])), 3)
        self.assertEqual(len(set(reaction['settlement_tests'])), 9)
        self.assertEqual({t for t in reaction['settlement_tests'] if '::sqlite_' in t}, {
            f'src/updates/engagement_command_tests.rs::sqlite_{event}_{lane}_reaction'
            for event in ('denial', 'drop') for lane in ('cached', 'uncached')})
        updates = self.ledger['recipient_updates']
        completion = set(updates['ReconciliationRequired']['completion_tests'])
        self.assertEqual(completion, {
            'src/updates/configuration_barrier_tests.rs::' + name for name in (
                'resumed_cut_waits_for_first_account_sweeps_without_live_hints',
                'live_account_hint_retires_both_status_views_before_the_next_terminal_poll',
                'terminal_waits_for_sidecar_withdrawal_and_repair_even_on_drop',
                'terminal_waits_for_retained_command_preference_reread',
                'predecessor_withdrawal_fences_successor_terminal_poll',
                'predecessor_requeue_fences_successor_terminal_poll', 'live_slot_12_keeps_one_review',
                'retained_slot_12_wakes_one_successor_review', 'requeued_session_wakes_one_successor_review',
                'full_withdrawal_wakes_one_successor_review',
                'owner_hint_during_terminal_commit', 'independent_profile_hint_during_terminal_commit',
                'content_hint_during_terminal_commit', 'content_hint_during_scan_commit_preserves_pending_work',
                'non_broad_refresh_waits_for_unread_and_exact_channel_across_reopen',
                'positive_dialog_count_requires_discovery_before_terminal_poll',
                'pending_action_blocks_non_broad_refresh_after_restart',
                'filtered_terminal_waits_for_replaced_engagement_read_across_reopen',
                'newer_action_hint_fences_a_held_terminal_poll',
                'non_broad_terminal_requires_current_session_and_help_evidence',
            )
        })
        self.assertEqual(len(set(updates['UserChanged']['owner_negative_tests'])), 3)
        self.assertEqual(len({t for row in updates.values() for t in row.get('worker_denial_tests', [])}), 9)

    def test_command_delivery_is_secondary_to_the_existing_workflows(self):
        rows = self.ledger['rpcs']
        for service, module, methods in [
            ('Messages', 'updates/dialog_delivery_tests', 'SetDraft SetDialogPin MoveDialogToSpace'),
            ('Messages', 'updates/unread_command_tests', 'MarkHistoryRead ReadThread ReadMentions ReadReactions'),
            ('Messages', 'chats/mutations/content_reply_tests', 'DeleteHistory DeleteMessages SetMessagePin UnpinAllMessages EditMessage'),
            ('Channels', 'chats/mutations/channel_delivery_tests', 'ReadChannelHistory DeleteChannelHistory DeleteChannelMessages'),
        ]:
            for method in methods.split():
                row = rows[f'/tinkle.v1.{service}Service/{method}']
                anchor = f"src/{module}.rs::{coverage['snake'](method)}_delivery_and_recovery"
                self.assertIn(anchor, row['delivery_tests'])
                self.assertNotIn(row['application_test'], row['delivery_tests'])
                if module == 'updates/unread_command_tests':
                    self.assertIn('src/updates/unread_command_tests.rs::replacement_between_read_reservation_and_dispatch_cannot_rebind',
                                  row['delivery_tests'])
                if module == 'updates/dialog_delivery_tests':
                    self.assertEqual(row['application_owner'], 'own_dialog::own_dialog_command')
                    self.assertEqual(row['delivery_tests'], [anchor])
        for method, names in [
            ('DeleteHistory', ['direct_delete_history_requires_echo_and_success_completion', 'retained_history_rejects_regression_before_projection']),
            ('DeleteMessages', ['direct_delete_messages_counts_distinct_selections']),
            ('SetMessagePin', ['direct_pin_refusal_only_withdraws']),
            ('UnpinAllMessages', ['negative_unpin_count_only_withdraws_for_chat_and_thread']),
            ('EditMessage', ['direct_edit_binds_disclosure_before_sidecars', 'scoped_edit_requires_original_body_before_sidecars']),
        ]:
            tests = rows['/tinkle.v1.MessagesService/' + method]['delivery_tests']
            self.assertEqual([t for t in tests if t.startswith('tests/content_semantics.rs::')],
                             ['tests/content_semantics.rs::' + name for name in names])
        for method in ('SendReaction', 'SendVote', 'ClosePoll'):
            row = rows['/tinkle.v1.MessagesService/' + method]
            self.assertEqual(row['rpc_caller'], 'community/engagement::send_checked')
            self.assertEqual(row['response_owner'], 'service_catalog::invoke')
            tests = row['delivery_tests']
            self.assertIn('src/updates/engagement_delivery_tests.rs::mixed_receipt_sidecars_and_rollback', tests)
            self.assertIn('src/updates/engagement_delivery_tests.rs::transport_loss_after_dispatch_reopens_for_reads_only', tests)
            self.assertIn('src/updates/engagement_repair_tests.rs::failed_engagement_reservation_blocks_all_three_writes', tests)
            self.assertEqual(len(set(tests)), 11 if method == 'SendReaction' else 12)

    def test_send_reply_drift(self):
        sdk = ROOT / 'crates/tinkle-sdk'
        read = Path.read_text
        for file, guard in [
            ('services', 'crate::sending::direct::Payload::Typed(buf)'),
            ('client', 'crate::sending::direct::Payload::Raw(payload)'),
            ('sending/direct', 'm::SEND_MESSAGE | m::SEND_MEDIA | m::SEND_ALBUM'),
            ('sending/direct', 'i.withdraw(&mut entries)?'),
            ('sending/direct', 'i.check_target(fence, &bodies).await?'),
            ('sending/carriers', 'db.check_send_page(&fence, &origin, &bodies)'),
            ('sending/carriers', 'caller.guard_room_withdrawals(&negatives,'),
            ('sending/receipt', 'db.check_thread_page(&proof, &checks).is_ok()'),
            ('actions', 'r.album_id == m.album_id'),
            ('sending/direct_tests', 'identity(-999)'),
        ]:
            target = sdk / f'src/{file}.rs'
            self.assertIn(guard, read(target))

            def changed(path):
                text = read(path)
                return text.replace(guard, 'other') if path == target else text

            rows = {'Messages/' + m: {'response_updates': True} for m in ('SendMessage', 'SendMedia', 'SendAlbum')}
            with self.subTest(guard=guard), patch.object(Path, 'read_text', changed), self.assertRaises(ValueError):
                coverage['send_reply_evidence'](sdk, rows)

    def test_room_receipt_drift(self):
        sdk = ROOT / 'crates/tinkle-sdk'
        read = Path.read_text
        methods = ('CreateChat', 'StartBot', 'AddChatParticipant', 'EditChatTitle', 'UpdateChatDescription',
                   'RemoveChatParticipant', 'EditChatAdmin', 'EditChatRestrictedScopes', 'SetHistoryTTL')
        for method in methods:
            row = self.ledger['rpcs']['/tinkle.v1.MessagesService/' + method]
            self.assertEqual((row['response_handling'], row['response_owner']), ('room-receipt', 'sending/direct::call'))
            if method not in ('CreateChat', 'StartBot'):
                self.assertEqual(row['application_scope'], 'room-withdrawal')
        for file, guard in [
            ('sending/direct', 'origin.check_reply_room(&db, id)'),
            ('sending/direct/rooms', 'chat.title != r.title'),
            ('sending/direct/rooms', '!start_text(body, &r.start_param)'),
            ('sending/direct/rooms', '!requested.contains(&id)'),
            ('community', '!live.is_closed()'),
            ('sending/room_command_tests', 'token.cancel()'),
        ]:
            target = sdk / f'src/{file}.rs'
            self.assertIn(guard, read(target))

            def changed(path):
                text = read(path)
                return text.replace(guard, 'other') if path == target else text

            rows = {'Messages/' + m: {'application': 'open'} for m in (*methods, 'GetChats')}
            with self.subTest(guard=guard), patch.object(Path, 'read_text', changed), self.assertRaises(ValueError):
                coverage['room_command_evidence'](sdk, rows, lambda *args, **kwargs: None)

    def test_photo_application_is_separate_from_dispatch_and_status_routing(self):
        for method in ('SetProfilePhoto', 'CancelProfilePhotoUpdate', 'GetProfilePhotoUpdate'):
            row = self.ledger['rpcs']['/tinkle.v1.AccountService/' + method]
            self.assertEqual(row['application_scope'], 'owner-photo-receipt')
            self.assertEqual(row['application_owner'], 'actions::commit_photo_action')
            self.assertNotEqual(row['application_test'], row['execution_test'])
            self.assertNotEqual(row['application_test'], row.get('response_test'))

    def test_profile_operation_drift(self):
        sdk = ROOT / 'crates/tinkle-sdk'
        read = Path.read_text
        for file, guard in [
            ('actions/profile_operation', 'origin.incarnation != scope.incarnation'),
            ('actions/profile_operation', 'job.payload != bytes'),
            ('actions/profile_operation', 's.follows(old)'),
            ('actions/profile_operation', 'self.state != ProfilePhotoState::Prepared'),
            ('actions/profile_operation', 'Self::confirmed(scope.clone(), job).await?'),
            ('actions/profile_operation', 'visual::redact_error'),
            ('actions/profile_operation', 'db.discard_prepared_profile_photo('),
            ('self_profile/local', 'demand.cache,'),
            ('self_profile/local', 'self.account_incarnation.get().copied()'),
        ]:
            target = sdk / f'src/{file}.rs'
            self.assertIn(guard, read(target))

            def changed(path):
                text = read(path)
                return text.replace(guard, 'other') if path == target else text

            with self.subTest(guard=guard), patch.object(Path, 'read_text', changed), self.assertRaises(ValueError):
                coverage['profile_operation_evidence'](sdk)

    def test_transfer_evidence_requires_provenance_reservation_and_live_revocation(self):
        sdk = ROOT / 'crates/tinkle-sdk'
        read = Path.read_text

        def audit():
            rows = {path.replace('/tinkle.v1.FilesService/', 'Files/'): dict(row, application='open')
                    for path, row in self.ledger['rpcs'].items() if path.startswith('/tinkle.v1.FilesService/')}
            coverage['transfer_evidence'](sdk, rows)
            self.assertEqual(sum(row['application'] == 'focused' for row in rows.values()), 7)

        audit()
        for file, guard in [
            ('sending/upload_origin', 'record.enrollment_scope != deployment'),
            ('files/transfers', 'attempt.track_handoff(self.handed_off.clone())'),
            ('files/viewer', 'self.claimed.swap(true, Ordering::AcqRel)'),
            ('files/viewer', 'tokio::time::sleep_until(deadline).await'),
            ('files/viewer', 'generation.account_updates.read_wakes()'),
            ('files/viewer', 'manager.action_wakes()'),
            ('files/transfers/tests/viewer', 'assert!(lease.is_current() && path.exists())'),
        ]:
            target = sdk / f'src/{file}.rs'
            self.assertIn(guard, read(target))

            def changed(path):
                text = read(path)
                return text.replace(guard, 'other') if path == target else text

            with self.subTest(guard=guard), patch.object(Path, 'read_text', changed), self.assertRaises(ValueError):
                audit()

    def test_writer_admission_and_recovery_drift(self):
        sdk = ROOT / 'crates/tinkle-sdk'
        read = Path.read_text
        coverage['durable_writer_evidence'](sdk)
        for file, guard in [
            ('src/actions/visual_job', 'live.payload != job.payload'),
            ('src/actions/visual_job', 'check_writer_origin(&scope, &origin)'),
            ('src/sending/attachments', 'held.encode_to_vec() != bytes'),
            ('src/sending/schedules', 'schedule.advance(&scope, intent, None)'),
            ('src/sending/schedules', '!schedule.snapshot()?.can_dismiss'),
            ('tests/authored_legacy/writers', 'log.calls[0].payload == log.calls[1].payload'),
            ('src/chats/attachment_tests', 'assert!(!snapshot.can_retry)'),
        ]:
            target = sdk / f'{file}.rs'
            self.assertIn(guard, read(target))

            def changed(path):
                text = read(path)
                return text.replace(guard, 'other') if path == target else text

            with self.subTest(guard=guard), patch.object(Path, 'read_text', changed), self.assertRaises(ValueError):
                coverage['durable_writer_evidence'](sdk)

    def test_direct_profile_cancel_drift(self):
        sdk = ROOT / 'crates/tinkle-sdk'
        read = Path.read_text
        for file, old, new in [
            ('action_api.rs', '.call_cancel_profile_photo_update(', '.other('),
            ('client.rs', 'self.call_cancel_profile_photo_update(payload, timeout_ms, token)', 'self.other(payload, timeout_ms, token)'),
            ('profile_command.rs', 'status.request_id != request.request_id', 'false'),
            ('profile_command.rs', 'let owner = caller.check_owner_read(None)?;', 'let owner = 42;'),
            ('profile_command.rs', 'profile.owner != owner', 'false'),
            ('profile_command.rs', 'generation.account_incarnation.get() != Some(&cache)', 'false'),
            ('profile_command.rs', 'if current == cache => break checkpoint', '=> break checkpoint'),
            ('profile_command.rs', 'let checkpoint = self.checkpoint_save.lock().await;',
             'self.check_owner_read(Some(owner))?; let checkpoint = self.checkpoint_save.lock().await;'),
            ('profile_command.rs', 'tokio::time::sleep(delay).await;', 'return Err(crate::cache_read::closed());'),
            ('profile_command.rs', 'entries.retain(Self::cancel_hints);', 'entries.clear();'),
            ('profile_command.rs', 'PollChanged(_) | MessageReactionsChanged(_)', 'PollChanged(_)'),
            ('profile_command.rs', 'original.1.for_message_repair()', 'original.1'),
            ('profile_command.rs', 'retain_account_withdrawals(self, generation, owner, entries);', ''),
            ('profile_command.rs', 'Change::MessagePinsChanged(', 'Change::Other('),
            ('profile_command.rs', 'Change::ProfilePhotoUpdateChanged(', 'Change::Other('),
            ('profile_command.rs', 'assert_eq!(profile.revision(), revision)', 'assert!(true)'),
            ('profile_command.rs', 'generation.closed.cancelled().await;', ''),
            ('profile_command.rs', 'if submission && receipt.is_ok()', 'if receipt.is_ok()'),
            ('profile_command.rs', 'let missing_gallery = !submission', 'let missing_gallery = false'),
            ('profile_command.rs', 'result = delivery =>', 'result = other =>'),
            ('profile_command.rs', 'assert!(slots.try_acquire().is_err())', 'assert!(true)'),
            ('profile_command.rs', 'worker.guard_message_withdrawals(&negatives)', 'None'),
            ('profile_command.rs', '(success.clone(), vec![], true, true)', '(success.clone(), vec![], true, false)'),
        ]:
            target = sdk / 'src' / file
            self.assertIn(old, read(target))

            def changed(path):
                text = read(path)
                return text.replace(old, new) if path == target else text

            with self.subTest(old=old), patch.object(Path, 'read_text', changed), self.assertRaises(ValueError):
                coverage['direct_profile_cancel_evidence'](sdk)

    def test_source_drift(self):
        read = Path.read_text
        for file, old, new in [
            ("Cargo.toml", coverage["VERSION"], "next"),
            ("Cargo.lock", coverage["CHECKSUM"], "changed"),
            ("rpc-routes.txt", "AddContact", "OtherMethod"),
            ("rpc-routes.txt", "AddContact", "GetSaved"),
            ("rpc_catalog.rs", "AddContactRequest", "OtherRequest"),
            ("service_catalog.rs", "tinkle_rpc_catalog!(impl_services)", "tinkle_rpc_catalog!(other)"),
            ("service_catalog.rs", "updates(&result)", "&[]"),
            ('service_catalog.rs', 'receipt_check!($wire)', '|_, _| true'),
            ('service_catalog.rs', 'n <= selected.len()', 'true'),
            ('service_catalog.rs', 'if !valid_receipt(req, &reply)', 'if false'),
            ('service_catalog.rs', 'channel_negatives(path, &reply.encode_to_vec())', 'vec![]'),
            ('channel_receipt_tests.rs', 'delete(vec![ID, ID])', 'delete(vec![ID])'),
            ('community.rs', 'engagement::reserve_uncached(&prepared.attempt, &prepared.frozen).await?', 'other()'),
            ('community.rs', 'engagement::dispatch(owner, &prepared, None)', 'other()'),
            ('engagement.rs', 'dispatch(owner, &prepared, Some(subject))', 'other()'),
            ('engagement.rs', 'check_choices(m, &frozen.reactions)?', 'other()'),
            ('engagement.rs', 'settle(owner, prepared, subject, &message).await', 'other()'),
            ('engagement.rs', '!live.is_closed() && scope.check().is_ok()', 'true'),
            ('engagement.rs', 'caller.check_read_owner(owner).is_ok()', 'true'),
            ('engagement.rs', 'fence.commit_engagement_fenced(', 'fence.commit_engagement('),
            ('engagement.rs', 'db.finish_community_fenced(', 'db.finish_community('),
            ('engagement.rs', 'if !current() {', 'if false {'),
            ('community.rs', 'if !current() {', 'if false {'),
            ('engagement_command_tests.rs', 'held_sqlite_reaction(false, true)', 'held_sqlite_reaction(true, true)'),
            ('engagement_command_tests.rs', 'sql.execute_batch("BEGIN IMMEDIATE")', 'other()'),
            ('engagement_command_tests.rs', 'db.search_reference(&snapshot, ROOM, 3).unwrap().is_none()', 'true'),
            ('engagement.rs', '.check_read_owner(owner)', '.check_read_owner(42)'),
            ('engagement.rs', 'committed.send(updates)', 'other()'),
            ('engagement.rs', 'mutation_response::channel_negatives(method, &bytes)', 'vec![]'),
            ('engagement.rs', 'generation.activity.withdraw(&negatives)', 'other()'),
            ('engagement_command_tests.rs', 'scalar(2, 4_294_967_297)', 'scalar(2, 1)'),
            ('engagement_command_tests.rs', 'client.session_state.denial(socket)', 'other()'),
            ('command_reply_tests.rs', 'assert_eq!(pending, i64::from(!committed))', 'assert!(true)'),
            ('engagement.rs', 'proof.reserve_engagement_read(', 'other('),
            ('engagement_command_tests.rs', 'assert!(r.payload == original)', 'assert!(true)'),
            ('engagement_command_tests.rs', 'put(db, &body(1, 1))', 'other()'),
            ('engagement_command_tests.rs', 'assert!(!db.stream_state(USER, ROOM).unwrap().valid)', 'assert!(true)'),
            ("service_catalog.rs", "methods::callsservice::END_GROUP_CALL,", "methods::callsservice::END_CALL,"),
            ("client.rs", "helpservice::ACCEPT_TERMS_OF_SERVICE", "helpservice::OTHER"),
            ("services.rs", "body.target == req.target", "true"),
            ("client.rs", "check(result.is_ok() || billing_miss)?", "check(result.is_ok())?"),
            ("client.rs", "visited.insert(id)", "true"),
            ('tests.rs', 'result.missing_ids, [2, 8]', 'result.missing_ids, [8]'),
            ('own_dialog.rs', 'row.read_inbox_max_id, 8', 'true'),
            ('own_dialog.rs', '.legacy_read(', '.other('),
            ('unread.rs', '.read_thread(p::ReadThreadRequest', '.other(p::ReadThreadRequest'),
            ('client.rs', '.dialog_hydration_with_unread(', '.dialog_hydration('),
            ('history_deletion.rs', '.delete_history(request)', '.other(request)'),
            ('own_dialog_tests.rs', '(mov(i64::MAX), false)', '(mov(1), false)'),
            ('own_dialog_tests.rs', 'assert_eq!((r.method.as_str(), r.payload), expected)', 'assert!(true)'),
            ('tests.rs', 'mod mutations;', 'mod other;'),
            ('tests.rs', 'chat.edit_message(ID, patch, None)', '"chat.edit_message(ID, patch, None)"'),
            ('tests.rs', 'assert_eq!(work.await.unwrap(), count)', 'assert!(true)'),
            ('tests.rs', 'personal: current.personal_pin', 'personal: None'),
            ('tests.rs', 'thread.clear_shared_pins(None).await', 'chat.clear_shared_pins(None).await'),
            ('engagement_tests.rs', 'chat.vote_poll(2, handles)', 'chat.other(2, handles)'),
            ('engagement_tests.rs', 'assert!(poll.closed && !poll.can_close)', 'assert!(true)'),
            ('unread_tests.rs', 'f.client.start_foreground_sync()', 'f.client.other()'),
            ('unread_tests.rs', 'receive(&mut f.calls, rpc::GET_UNREAD_REACTIONS)', 'receive(&mut f.calls, other)'),
            ('engagement_refresh_tests.rs', 'assert_eq!(r.method, rpc::GET_POLL_RESULTS)', 'assert!(true)'),
            ('engagement_refresh_tests.rs', 'live_tag_11_and_saved_choices_refresh_without_progress_and_survive_reopen', 'removed'),
            ('participants_tests.rs', 'reader.repair_participants(42, jobs, true)', 'reader.other()'),
            ('participants_tests.rs', 'assert_eq!(all.voters, [i64::MAX, 42])', 'assert!(true)'),
            ('participants_tests.rs', 'assert_eq!(req.offset.as_deref(), prior)', 'assert!(true)'),
            ('participants.rs', '.update_rpc(rpc::LIST_MESSAGE_REACTIONS, &req)', '.other()'),
            ('unread.rs', 'reader.run_engagement()', 'reader.other()'),
            ('community.rs', 'req.payload == original.1', 'true'),
            ('direct_calls.rs', 'assert!(!lane.caller())', 'assert!(true)'),
            ('group_management.rs', 'confirm(command(2))', 'other()'),
            ("client.rs", "scan.advance(&resp)?", "false"),
            ("attachment_sends.rs", "sequence.push(SAVE_RECENT_STICKER)", "other()"),
            ("client_integration.rs", "lookup_discards_held_replies_on_replacement_or_cancellation", "removed"),
            ("restricted.rs", "self.expect(help::ACCEPT_TERMS_OF_SERVICE, request)", "other()"),
            ("restricted.rs", "consent.terms_id != self.id()", "false"),
            ("restricted.rs", "s.manage_video_chats", "true"),
            ("restricted.rs", "call.revision > self.revision", "true"),
            ("restricted.rs", "self.withdraw(entries, delivery)", "other()"),
            ('group_calls.rs', 's.generation > old.generation', 'true'),
            ('group_calls.rs', 'share.presenter_user_id == owner', 'true'),
            ('group_command_tests.rs', 'DELETE_CALL_HISTORY => delete_call_history', 'DELETE_CALL_HISTORY => other'),
            ("restricted.rs", "ended(), 7, Outcome::Uncertain", "ended(), 7, Outcome::Confirmed"),
            ("native-fixture.rs", "mod paired_room_probe;", "mod other;"),
            ("paired_room_probe.rs", "expect_call_change(&a).await?;", "expect_call_change(&b).await?;"),
            ("paired_room_probe.rs", "if !lost {", "if lost {"),
            ("paired_room_probe.rs", "SyncEvent::CallsChanged", "SyncEvent::Other"),
            ("paired_room_probe.rs", "result??;", "let _ = result;"),
            ("room_call.rs", "update::Change::GroupCallChanged(", "update::Change::Other("),
            ("call_updates.rs", "floors.admit(self.owner, entry)", "true"),
            ("sync.rs", "calls.changed.notified()", "other.notified()"),
            ("client.rs", "calls.current(self.reconcile_epoch(), self.retirement.revision())", "true"),
            ("content_settings.rs", "scope.call(SET_CONTENT_SETTING, request, &progress)", "other()"),
            ("content_settings.rs", "observed: scope.read().await.ok()", "observed: None"),
            ("content_settings.rs", "assert_eq!(req.method, method)", "assert!(true)"),
            ("content_settings.rs", "account.load_sensitive_content(42).await.unwrap(), Disabled", "true, true"),
            ("content_settings.rs", "Unconfirmed { observed }", "Confirmed"),
            ("content_settings.rs", "client.reconnect()", "client.connect()"),
            ("services.rs", "tinkle_response_updates!($resp,_r)", "other!($resp,_r)"),
            ("services.rs", "tinkle_response_updates!(ConfirmSessionResponse, r)", "&[]"),
            ("services.rs", "tinkle_response_updates!(RevokeSessionResponse, r)", "&[]"),
            ("services.rs", "tinkle_response_updates!(RevokeSessionsResponse, r)", "&[]"),
            ("service_catalog.rs", "Reply::SessionCommand, entries", "Reply::SessionCommand, &[]"),
            ("session.rs", ".dirty(Some(self.generation.clone()))", ".dirty(None)"),
            ("session_review_tests.rs", "mgr.action_hint_revision(), index as u64 + 1", "true, true"),
            ('session_review_tests.rs', 'assert!(!account.revoke_session(OTHER)', 'assert!(account.revoke_session(OTHER)'),
            ('session_review_tests.rs', 'confirmation().session.unwrap()', 'sessions()[0]'),
            ('session_review_tests.rs', 'state.reads.load(Ordering::SeqCst), index + 2', '0, 0'),
            ('session_review_tests.rs', 'drop(command);', 'drop(other);'),
            ('session_review_tests.rs', 'dropped_command(method).await;', 'let _ = method;'),
            ('session_review_tests.rs', 'replaced_command(method).await;', 'let _ = method;'),
            ('session_review_tests.rs', 'rpc::REVOKE_SESSIONS,\n    ]', ']'),
            ('session_review_tests.rs', 'async fn dropped_command(method: &str)', 'async fn dead_helper(method: &str)'),
            ('session_review_tests.rs', 'async fn replaced_command(method: &str)', 'async fn dead_helper(method: &str)'),
            ('session_review_tests.rs', 'rpc::REVOKE_SESSION => account.revoke_session(OTHER).await.map(drop)',
             'rpc::REVOKE_SESSION => { let _ = "account.revoke_session(OTHER)"; Ok(()) }'),
            ('session_review_tests.rs', 'rpc::CONFIRM_SESSION => account.confirm_session(OTHER).await.map(drop)',
             'rpc::CONFIRM_SESSION => { /* account.confirm_session(OTHER) */ Ok(()) }'),
            ('session_review_tests.rs', '#[tokio::test]\nasync fn dropped_command_fences_older_read',
             '#[ignore]\n#[tokio::test]\nasync fn dropped_command_fences_older_read'),
            ('session.rs', 'account.get_sessions()', 'account.other()'),
            ('session.rs', 'self.demand == demand', 'true'),
            ('session.rs', 'generation.source_revision != client.retirement.revision()', 'false'),
            ('session.rs', 'g.source_revision == revision', 'true'),
            ('session.rs', 'self.submit(Transition::ReviewSourceRetired(revision))', 'other()'),
            ('retirement.rs', 'session.retire_review_source(self.revision)', 'other()'),
            ('session_review_tests.rs', 'assert_eq!(late.next().await.unwrap(), withdrawn)', 'assert!(true)'),
            ('identity.rs', 'assert!(req.payload == expected.encode_to_vec());', 'assert!(true);'),
            ('identity.rs', 'account.select_owner_photo(42, 9, 12)', 'account.delete_owner_photo(42, 9, 12)'),
            ('identity.rs', 'IdentityOutcome::Unconfirmed', 'IdentityOutcome::Confirmed'),
            ('identity.rs', 'account.begin_phone_change(', 'account.other('),
            ('identity.rs', 'pending.submit_code(', 'pending.other('),
            ('phone.rs', 'reply.phone_number == *self.phone', 'true'),
            ('preferences.rs', 'rpc::GET_PRIVACY', 'rpc::SET_PRIVACY'),
            ('preferences.rs', 'notifications(reply.settings)', 'Ok(vec![])'),
            ('preferences.rs', 'local_preparation(client, owner, slot, parse)',
             'local_preparation(client, owner, CONTENT, parse)'),
            ('preferences.rs', 'db.check_preference_slot(&snapshot, slot)', 'Ok(())'),
            ('preferences.rs', '.try_check_preference_slot(&scope.snapshot, slot)', '.check_preferences(&scope.snapshot)'),
            ('account_state.rs', 'PrivacyAudience::Nobody', 'PrivacyAudience::Contacts'),
            ('account_state.rs', 'Some(category == NotificationCategory::Users)', 'Some(false)'),
            ('account_state.rs', 'latest.value[0].active_date, 10', 'true, true'),
            ('enrollment_integration.rs', 'mod account_state;', 'mod other;'),
            ('account_state.rs', 'mod preference_writers;', 'mod other;'),
            ('account_state.rs', 'self.writers.reply(method, bytes)', 'denied()'),
            ('preference_writers.rs', 'assert_eq!(method, expected)', 'assert!(true)'),
            ('preference_writers.rs', 'bytes == request', 'true'),
            ('preference_writers.rs', 'receipt.enabled, Some(false)', 'receipt.enabled, Some(true)'),
            ('preference_writers.rs', 'partial.settings.pop()', 'partial.settings.clear()'),
            ('preference_writers.rs', 'assert!(receipt.exceptions.is_empty())', 'assert!(true)'),
            ('preference_writers.rs', 'gate.released.notify_one()', 'gate.entered.notify_one()'),
            ('preference_writers.rs', 'error.is_unknown_outcome()', 'true'),
            ('commands.rs', 'patch.matches(r)', 'true'),
            ('commands.rs', 'reset_notifications(reply.settings)', 'notifications(reply.settings)'),
            ('commands.rs', 'if result != wanted', 'if false'),
            ('commands.rs', 'scope.begin_change(vec![slot])', 'scope.withdraw(vec![slot])'),
            ('commands.rs', 'db.apply_preferences(&snapshot, &generation, &values, &[])', 'Ok(())'),
            ('commands.rs', 'retain_reply_hints(&self.client, self.owner, updates, &slots)?;', 'Ok(())?;'),
            ('commands.rs', 'reply_negatives_ready(&self.client, self.owner).await?;', 'Ok(())?;'),
            ('preferences.rs', 'retain_reply_hints(client, owner, changes, &slots)?;', 'Ok(())?;'),
            ('preferences.rs', 'let _ = reply_general_hints(client, changes).await;', 'let _ = ();'),
            ('preferences.rs', 'crate::account_sync::retain_account(', 'other('),
            ('preferences.rs', 'scope.commit(values).await?;', 'Ok(())?;'),
            ('account_sync.rs', 'state.users.merge(users);', 'let _ = users;'),
            ('account_sync.rs', 'state.settings.merge(settings);', 'let _ = settings;'),
            ('preference_writers.rs', 'alternate_confirmed(&client, method)', 'true'),
            ('preference_writers.rs', 'assert_eq!(runtime_armed(&db), stop_with_fault)', 'assert!(true)'),
            ('preference_writers.rs', 'assert_eq!(non_session_calls(&f), calls)', 'assert!(true)'),
            ('preference_writers.rs', 'drop(command);', 'drop(other);'),
            ('preference_writers.rs', 'scope: Users as i32,', 'scope: Groups as i32,'),
            ('preference_writers.rs', 'cancelled_single_slot_writes_reopen_unknown_and_repair_only_by_read', 'removed'),
            ('contact_reads.rs', 'every_contact_mutation_can_lose_its_waiter_without_replaying_on_repair_read', 'removed'),
            ('contact_reads.rs', 'all_contact_mutations_reject_duplicate_nested_hint_fields', 'removed'),
            ('services.rs', 'crate::service_catalog::mutation_response::validate(method, &out)', 'Ok(())'),
            ('services.rs', 'carriers::retain_rejected(method, Some(&out), ingress.as_ref())', '()'),
            ('mutation_response.rs', 'a::SELECT_PROFILE_PHOTO | c::IMPORT_CONTACTS => 3,',
             'a::SELECT_PROFILE_PHOTO | c::IMPORT_CONTACTS => 2,'),
            ('mutation_response.rs', '!fields.insert(tag)', 'false'),
            ('mutation_response.rs', '!oneofs.insert(i)', 'false'),
            ('mutation_response.rs', 'value > 1', 'value > 2'),
            ('mutation_response.rs', 'if receipt && field.r#type == Some(14)', 'if false'),
            ('mutation_response.rs', 'exact(".tinkle.v1.Update", update, 0, false)?;', 'Ok(())?;'),
            ('mutation_response.rs', 'mod tests;', 'mod other;'),
            ('mutation_response_tests.rs', 'assert_eq!(samples.len(), 19)', 'assert!(true)'),
            ('mutation_response.rs', 'm::READ_MENTIONS | m::READ_REACTIONS', 'm::READ_REACTIONS'),
            ('mutation_response_tests.rs', 'm::MARK_HISTORY_READ,', 'm::READ_THREAD,'),
            ('mutation_response_tests.rs', 'std::slice::from_ref(&withdrawal)', '&[]'),
            ('mutation_response_tests.rs', 'validate(method, &corrupted).is_err()', 'true'),
            ('mutation_response_tests.rs', 'p::RevokeSessionsResponse {', 'p::RevokeSessionResponse {'),
            ('deletion_restart.rs', '(state.deletions, state.logouts), (1, 0)', 'true, true'),
            ('cloud_probe.rs', 'code.verification_id', 'String::new()'),
            ('enrollment.rs', 'if status != expected', 'if false'),
            ('enrollment.rs', 'proposed.enrollment_epoch <= old.enrollment_epoch', 'false'),
            ('retirement.rs', 'response.reference.as_ref() != Some(&binding.reference)', 'false'),
            ('logout.rs', 'progress.confirmed |= confirmed', 'progress.confirmed = true'),
            ('enrollment_integration.rs', 'info[0].2, info[1].2', 'true, true'),
            ('liveness.rs', 'response.sequence == sequence', 'true'),
            ('native_liveness.rs', 'Reply::WrongSequence', 'Reply::Echo'),
            ("services.rs", "SetHistoryTtlResponse,", "SetHistoryTTLResponse,"),
            ("services.rs", "filesservice::BEGIN_UPLOAD", "filesservice::UPLOAD_PART"),
            ("services.rs", "call_room_query(GET_ROOM_MEMBERS", "call_room_query(GET_ROOM_ONLINE_COUNT"),
            ("bot_sessions.rs", "call_bot_session_rpc(GET_BOT_SESSIONS", "call_bot_session_rpc(OTHER"),
            ("bot_sessions.rs", "bots.load_bot_sessions(BOT)", "bots.other(BOT)"),
            ("bot_sessions.rs", "bots.revoke_bot_session(BOT, &selected.id)", '"bots.revoke_bot_session(BOT, &selected.id)"'),
            ("bot_sessions.rs", "assert_eq!(req.payload, expected)", "assert!(true)"),
            ("bot_sessions.rs", "assert_eq!(result.unwrap(), Unconfirmed)", "assert!(true)"),
            ("service_catalog.rs", "methods::botsservice::GET_BOT_SESSIONS,", ""),
            ("recent_reactions.rs", "caller.fetch_recent_reactions(owner)", "caller.other(owner)"),
            ("reaction_tests.rs", "client.load_recent_reactions(42)", "/* client.load_recent_reactions(42) */ other()"),
            ("reaction_tests.rs", "request.method, GET_RECENT_REACTIONS", "request.method, LIST_UPDATES"),
            ("reaction_tests.rs", "reader.update_step(pass, true)", "reader.other(pass, true)"),
            ("reaction_tests.rs", "calls.page(vec![hint(), hint()])", "calls.page(vec![])"),
            ("reaction_tests.rs", "Ok(Step::Rescan)", "Ok(Step::Done)"),
            ("updates.rs", "self.recent_reactions = true;", "self.recent_reactions = false;"),
            ("updates.rs", "page.applied.recent_reactions = Some", "let unused = Some"),
            ("updates.rs", "reactions.replace(&tx, self)?;", ""),
            ("reaction_contract_regressions.rs", ".get_recent_reactions(", ".other("),
            ("client.rs", "Route::Unavailable", "Route::Unary"),
            ("actions.rs", "A::CANCEL } else { A::GET", "A::GET } else { A::GET"),
            ("actions.rs", "method,\n                    selector.clone(),", "A::GET,\n                    selector.clone(),"),
            ("actions.rs", "selector.clone(),", "request.query(false),"),
            ("actions.rs", 'PhotoClaim::Chat(chat_photo::operation_id(&job.payload)?)', 'PhotoClaim::Chat(0)'),
            ('actions.rs', '.finish(A::METHOD, &bytes,', '.finish(A::METHOD, &job.response,'),
            ('actions.rs', '.finish(method, &bytes,', '.finish(method, &job.response,'),
            ('reply.rs', 'route_action_reply(&caller, proof, entries, valid)', 'other()'),
            ('reply.rs', 'decision.await.is_ok()', 'status.is_ok()'),
            ('reply.rs', 'let _keep = self;', 'drop(self);'),
            ('action_api.rs', 'preflight(budget, token, client.message_read_scope(method))', 'other()'),
            ('action_api.rs', 'preflight(budget, token, ActionReply::capture_direct(caller, budget))', 'other()'),
            ('action_api.rs', 'reply.withdraw_direct(method, entries, token)', 'other()'),
            ('services.rs', 'token.cancelled() => Err(SyntraError::Cancelled', 'other() => Err(SyntraError::Cancelled'),
            ('domain_actions.rs', 'client.sending().get(id).await.unwrap(), job', 'true, true'),
            ('reply.rs', 'if result.is_ok()', 'if true'),
            ('actions.rs', 'Delivery::resolve(delivery, committed)', 'Delivery::resolve(delivery, Ok(true))'),
            ('actions.rs', 'reduce(job, prior)?', 'reduce(job, None)?'),
            ('actions.rs', 'reduce(job, Some(status))', 'reduce(job, None)'),
            ('actions.rs', 'Some(&expected)', 'None'),
            ('actions.rs', '!status.follows(known)', 'false'),
            ('actions.rs', '!evidence.follows(old)', 'false'),
            ('actions.rs', 'check_status(Self::GET, bytes)', 'other()'),
            ('mutation_response.rs', 'seen.insert(entry.encode_to_vec())', 'true'),
            ('mutation_response.rs', 'exact_fields(output, &receipt)?', 'other()'),
            ('service_catalog.rs', 'valid_action_sibling(owner, entry)', 'true'),
            ('service_catalog.rs', 'if !valid {', 'if false {'),
            ('service_catalog.rs', 'reply_account_hints(caller, owner, &entries)', 'other()'),
            ('attachments.rs', 'actions::ActionReply::capture_command(', 'other('),
            ('attachments.rs', 'reduce_status(&status, old, known, false', 'reduce_status(&status, old, known, true'),
            ('attachments.rs', 'actions::Delivery::resolve(delivery, committed)', 'other()'),
            ('domain_actions.rs', '!visible(&db, 52) && !visible(&db, 53)', 'true'),
            ('domain_actions.rs', 'Some(disclosed(41).encode_to_vec())', 'None'),
            ('domain_actions.rs', 'cancel(1, 52)', 'cancel(3, 52)'),
            ('client.rs', 'sqlite_task.apply_journal_shard(', 'other('),
            ('client.rs', 'index + 1 == shards.len()', 'true'),
            ('journal.rs', 'c.reconcile_target(KEY)', 'other()'),
            ('journal.rs', 'CloudSyncStatus::Unknown => break', 'other()'),
            ('journal.rs', 'removals(501)', 'removals(500)'),
            ('journal.rs', 'allowed.then_some(6)', 'None'),
            ('journal.rs', 'hold_final_shard(&mut calls)', 'other()'),
            ('journal.rs', 'c.reconnect()', 'other()'),
            ("response_updates.rs", "m::SEND_MEDIA =>", "m::OTHER =>"),
            ("enrollment.rs", '"/tinkle.v1.AuthService/ActivateEnrollment"', '"other"'),
            ("enrollment_integration.rs", "client.auth().resume_enrollment(", "client.auth().other("),
            ("files_integration.rs", "assert!(aborted.aborted);", "// assert!(aborted.aborted);"),
            ("domain_actions.rs", "cancel_owner!(cancel_chat_photo_update,", "cancel_owner!(other,"),
            ("domain_actions.rs", "c.selector == payload", "true"),
            ("publications.rs", "Self::Post => socialservice::PUBLISH_POST", "Self::Post => other"),
            ('publications.rs', 'proof.incarnation() == incarnation', 'true'),
            ('publications.rs', 'slot.confirm(kind, id, dual, &wire)', 'Ok(())'),
            ('publications.rs', 'decision.await.is_err()', 'false'),
            ('publications.rs', 'if result.is_ok()', 'if true'),
            ('publications.rs', 'mod reply_tests;', 'mod other;'),
            ('publication_reply_tests.rs', 'Case::WriteFailed,', 'Case::Commit,'),
            ('publication_reply_tests.rs', 'matches!(case, Case::Commit | Case::ExplicitRetry)', 'true'),
            ('publication_reply_tests.rs', 'drop(work)', 'other()'),
            ("publications.rs", "rows[0], rows[1]", "rows[1], rows[1]"),
            ("publication_viewer.rs", "fn watch_publication_invalidation(", "fn removed("),
            ('publication_viewer.rs', 'id > 0 && revision > 0', 'id > 0'),
            ('publication_viewer.rs', 'any.value.clear();', 'let _ = ();'),
            ('publication_viewer.rs', '.map_or(Some(Invalidation::All), invalidation)', '.and_then(invalidation)'),
            ('publication_viewer_tests.rs', 'malformed("DailyRemoved")', 'malformed("Other")'),
            ('publication_viewer_tests.rs', 'assert!(poll!(&mut daily).is_ready())', 'assert!(true)'),
            ("service_catalog.rs", "response.updates.is_empty()", "true"),
            ("service_catalog.rs", "mod publications;", "mod other;"),
            ("files_integration.rs", "#[tokio::test]", "#[ignore]\n#[tokio::test]"),
            ("updates.rs", "ContactsChanged(_)", "OtherChanged(_)"),
            ("updates.rs", "BoostStatusChanged(_)", "BoostStatusChanged(_) | Extra(_)"),
            ("updates.rs", "BoostStatusChanged(_)", "_"),
            ("updates.rs", "1..=78", "1..=77"),
            ("cloud.rs", "#[cfg(test)]", ""),
            ("cloud.rs", "start_cloud(Mode::foreground(None))", "start_cloud(Mode::Committed)"),
            ("cloud_bootstrap.rs", "Change::MessagesRemoved(", "Change::Other("),
            ("contact_reads.rs", "fn load_contacts(", "fn removed("),
            ("contact_reads.rs", "c.load_contacts(", "c.other("),
            ("contact_reads.rs", "c.load_users(42, ids)", "c.other(42, ids)"),
            ("contact_reads.rs", "c.load_user_profile(42, id)", "c.other(42, id)"),
            ("tests.rs", "thread.load_messages(Some(100), 20)", "thread.other(Some(100), 20)"),
            ("tests.rs", "c.local_chats(1)", "c.other(1)"),
            ("chat.rs", ".chat_history_snapshot(", ".other("),
            ("writes.rs", "rpc::RESET_SAVED", "rpc::DELETE_BY_PHONES"),
            ("writes.rs", "reply::add(", "reply::other("),
            ("contact_reads.rs", "assert_eq!(req.payload, request.encode_to_vec());", "assert!(true);"),
            ("contact_reads.rs", "c.import_contacts(42, entries.clone())", "c.other(42, entries.clone())"),
            ("contact_reads.rs", "assert_eq!(contact.custom_id, entry.custom_id)", "assert!(true)"),
            ("contact_reads.rs", "assert_eq!(failed_custom_ids, failures)", "assert!(true)"),
            ("contact_reads.rs", "c.delete_saved_contacts(42, phones.clone())", "c.clear_saved_contacts(42)"),
            ("contact_reads.rs", "cleared, SavedContactsOutcome::Unconfirmed", "deleted, SavedContactsOutcome::Unconfirmed"),
            ("contact_reads.rs", "c.block_user(", "c.other("),
            ("contact_reads.rs", "block, ContactBlockOutcome::Confirmed", "other, ContactBlockOutcome::Confirmed"),
            ("contact_reads.rs", "rpc::UNBLOCK", "rpc::BLOCK"),
            ("contact_reads.rs", "ContactBlockOutcome::Unconfirmed", "ContactBlockOutcome::Confirmed"),
            ("tests.rs", "req.method, LIST_THREAD_MESSAGES", "req.method, READ_THREAD"),
            ("tests.rs", "held(&mut calls", "other(&mut calls"),
            ("tests.rs", "denial_is_redacted_and_withdraws", "removed"),
            ("tests.rs", "next.revision > first.revision", "true"),
            ("revisions.rs", "fn subscribe_chat_revisions(", "fn removed("),
            ("revisions.rs", "commit_between_unchanged_read_and_wait_is_not_lost", "removed"),
            ("updates.rs", "quarantine_preserves_journal_and_dominates_snapshots_and_resets", "removed"),
            ("updates.rs", "restored_head_requires_latest_withdrawal_and_commits_with_progress", "removed"),
            ("tests.rs", "#[tokio::test]", "#[ignore]"),
        ]:
            matched = []

            def changed(path):
                text = read(path)
                if path.name == file and old in text:
                    matched.append(path)
                return text.replace(old, new) if path.name == file else text

            with self.subTest(file=file, old=old), patch.object(Path, "read_text", changed):
                with self.assertRaises(ValueError):
                    check()
                self.assertTrue(matched, f'stale negative audit: {file}: {old}')

    def test_readers_cannot_become_rpc_triggers(self):
        read = Path.read_text
        for file, marker, call in [
            ('chats/messages', 'let messages = ids', 'self.client.channels().get_channel_messages(req).await?;'),
            ('chats/activity', 'Ok(ChatOnlineCountSubscription(', 'self.client.messages().get_room_online_count(req).await?;'),
        ]:
            target = ROOT / f'crates/tinkle-sdk/src/{file}.rs'

            def changed(path):
                text = read(path)
                return text.replace(marker, call + marker) if path == target else text

            with self.subTest(file=file), patch.object(Path, 'read_text', changed), self.assertRaisesRegex(ValueError, 'unexpected'):
                check()

    def test_command_delivery_drift(self):
        self.check_chat_drift([
            ('service_catalog', 'caller.command_cache = Some(Arc::new(CommandCache'),
            ('service_catalog', 'self.dialog_incarnation(owner).await? != Some(incarnation)'),
            ('service_catalog', 'caller.check_read_owner(origin.owner)?'),
            ('service_catalog', 'Some((origin.owner, origin.proof.clone()))'),
            ('service_catalog', 'caller.check_command_cache(cache).await?;\n    let entries'),
            ('service_catalog', 'drop(entries);\n    caller.check_command_cache(cache).await?;'),
            ('services', 'call_checked(client, method, req, timeout_ms, withdrawals, |_| Ok(()))'),
            ('services', 'ContentReceipt::capture(client, method, &buf)?'),
            ('services', 'content.validate(method, &out)?'),
            ('services', 'filtered.as_deref().unwrap_or(&out)'),
            ('services', 'let value = check(&mut response)?'),
            ('services', 'Box::pin(carriers::finish('),
            ('services', '.and_then(|c| c.history_progress)'),
            ('services', 'r.operation_id == id'),
            ('services', 'r.processed_count < n'),
            ('services', 'Self::Delete(ids.len())'),
            ('services', 'usize::try_from(r.deleted_count).is_ok_and(|n| n <= count)'),
            ('services', 'r.updates = channel_negatives(method, bytes)'),
            ('services', 'require(r.unpinned_count >= 0,'),
            ('services', 'crate::chats::check_edit_patch(&req, &body)?'),
            ('services', 'r.users.is_empty() && r.chats.is_empty()'),
            ('chats/mutations', 'receipt(reply)'),
            ('chats/mutations', 'body.accept_seq != before.accept_seq'),
            ('chats/mutations/content', 'body.schedule_date != Some(date)'),
            ('chats/mutations/content', '!matches_media(media, body)'),
            ('chats/history_deletion', 'caller.with_command_cache(owner, proof.clone(), Some(operation.processed_count))'),
            ('chats/history_deletion', 'if error.is_unknown_outcome()'),
            ('chats/history_deletion', 'caller.dialog_incarnation(owner).await? != Some(inc)'),
            ('chats/mutations/content_reply_tests', 'assert_eq!(saved.state, Completed)'),
            ('chats/mutations/content_reply_tests', 'run(method, Wipe, true)'),
            ('chats/mutations/channel_delivery_tests', 'stale.push((command, compat))'),
            ('../tests/content_semantics', 'assert!(req.payload == request.encode_to_vec())'),
            ('../tests/content_semantics', 'assert!(!db.stream_state(OWNER, ROOM).unwrap().valid)'),
            ('../tests/content_semantics', 'resp.completed = None'),
            ('../tests/content_semantics', 'progress(&pending.operation_id, u64::MAX - 1)'),
            ('../tests/content_semantics', 'message_ids: vec![ID, ID]'),
            ('../tests/content_semantics', 'c.messages().set_message_pin(req)'),
            ('../tests/content_semantics', 'unpinned_count: -1'),
            ('../tests/content_semantics', 'edit(case, true).await'),
            ('../tests/content_semantics', 'edit(case, false).await'),
            ('../tests/content_semantics', 'matches!(case, "valid" | "scheduled")'),
            ('services', 'owner == Some(body.from_id)'),
            ('updates/dialog_delivery_tests', 'assert_eq!(late.unwrap(), None)'),
            ('own_dialog', 'client.with_command_cache(owner, proof, None)'),
            ('own_dialog', 'let api = writer.messages()'),
            ('own_dialog', 'if client.dialog_incarnation(owner).await? != incarnation'),
            ('updates/own_dialog_tests', 'mod delivery;'),
            ('updates/dialog_delivery_tests', 'exercise(rpc::SET_DRAFT)'),
            ('updates/dialog_delivery_tests', 'exercise(rpc::SET_DIALOG_PIN)'),
            ('updates/dialog_delivery_tests', 'exercise(rpc::MOVE_DIALOG_TO_SPACE)'),
            ('updates/dialog_delivery_tests', 'api.set_draft(save)'),
            ('updates/dialog_delivery_tests', 'api.set_dialog_pin(pin)'),
            ('updates/dialog_delivery_tests', 'api.move_dialog_to_space(mov)'),
            ('updates/dialog_delivery_tests', 'assert_eq!((req.method.as_str(), req.payload), (method, expected))'),
            ('updates/dialog_delivery_tests', 'assert_eq!(receipt.snapshot.unwrap().dialog, after)'),
            ('updates/dialog_delivery_tests', 'Storage::open_existing(path, &identity)'),
            ('chats/unread', 'self.with_command_cache(owner, proof.clone(), None)'),
            ('chats/unread', 'let api = caller.messages()'),
            ('updates/unread_command_tests', 'RESERVED.scope(gates.clone(), issue(&f.client, route, &req, false))'),
            ('updates/unread_command_tests', 'assert!(f.calls.try_recv().is_err())'),
            ('updates/engagement_delivery_tests', 'transport_loss(writer)'),
            ('updates/engagement_delivery_tests', 'host.suspend()'),
            ('updates/engagement_delivery_tests', 'rpc::GET_POLL_RESULTS if !reaction && !exact'),
            ('updates/engagement_delivery_tests', 'assert_eq!(stored(&db, id), Some(current))'),
            ('updates/engagement_repair_tests', 'DELETE FROM engagement_refresh_v1'),
        ])

    def test_channel_and_activity_drift(self):
        self.check_chat_drift([
            ('chats/unread', '.map_or_else(|| self.client.session_generation(), Ok)?'),
            ('chats/unread', 'self.scope.check_identity(&caller)?'),
            ('chats/unread', 'message.clear()'),
            ('chats/unread', 'if current != incarnation'),
            ('updates/unread_tests', 'mod commands;'),
            ('updates/unread_command_tests', 'exercise(rpc::READ_THREAD, Kind::Markers)'),
            ('updates/unread_command_tests', 'assert_eq!(r.payload, expected)'),
            ('updates/unread_command_tests', 'recover(&mut f, req).await'),
            ('updates/unread_command_tests', 'assert!(after.revision > before.revision)'),
            ('chats/engagement', 'rpc::SEND_VOTE,'), ('chats/engagement', 'rpc::CLOSE_POLL,'),
            ('chats/engagement', 'v.chosen == options.contains(&v.option)'),
            ('chats/engagement', '!vote_matches(current, &subject.options)'),
            ('chats/engagement', 'closing && (!current.closed || current.results.is_none())'),
            ('chats/engagement', 'original.check().is_ok()'),
            ('chats/engagement', 'delivered(&caller, owner, &scope).await?'),
            ('chats/engagement', 'proof.release_rearmed_dispatch(&db, &deployment, serial)'),
            ('community/engagement', 'mutation_response::validate(method, bytes)?'),
            ('services', 'command.validate(method, &out)'),
            ('community/engagement', 'Change::Vote(r.options)'),
            ('community/engagement', 'self.owner == Some(m.from_id)'),
            ('community/engagement', 'if withdrawn(&m, &updates)'),
            ('community/engagement', 'SEND_VOTE => p::SendVoteResponse::decode(bytes)'),
            ('community/engagement', 'if inc != proof.incarnation()'),
            ('community/engagement', 'commit(m).await?'),
            ('community/engagement', 'v.removals.iter().any(|r| r.message_id == m.message_id)'),
            ('updates/engagement_command_tests', 'mod delivery;'),
            ('updates/engagement_delivery_tests', 'Direct(rpc::CLOSE_POLL),'),
            ('updates/engagement_delivery_tests', 'assert!(pair.0.payload == expected,'),
            ('updates/engagement_delivery_tests', 'assert_eq!(stored(&db, 2), Some(poll))'),
            ('updates/engagement_delivery_tests', 'assert!(db.directory_fence(USER, &scope).unwrap() == directory)'),
            ('updates/engagement_delivery_tests', 'value => break value.unwrap()'),
            ('updates/engagement_delivery_tests', 'c.session_state.denial(socket)'),
            ('chats/mutations/command_reply_tests', 'mod content_replies;'),
            ('chats/mutations/content_reply_tests', 'exercise(rpc::EDIT_MESSAGE)'),
            ('chats/mutations/content_reply_tests', 'assert_eq!(late.unwrap(), None)'),
            ('chats/mutations/content_reply_tests', 'recover(method, &mut calls).await'),
            ('chats/mutations/channel', 'exact_fields(".tinkle.v1.Chat", &row.proto)'),
            ('chats/mutations/channel', '_ = generation.closed.cancelled() => return Err(super::closed())'),
            ('chats/mutations/channel_tests', 'method => answer_history(method, tx)'),
            ('chats/mutations/channel_tests', '_ => panic!("unexpected dispatch: {method}")'),
            ('chats/mutations/channel_receipt_tests', 'mod delivery;'),
            ('chats/mutations/channel_delivery_tests', 'exercise(Delete)'),
            ('chats/mutations/channel_delivery_tests', 'assert_eq!(visible, expected)'),
            ('chats/mutations/channel_delivery_tests', 'let tx = exact(&mut calls, &ids).await'),
            ('chats/mutations/channel_delivery_tests', 'assert_eq!(crate::chats::is_channel(&row), None)'),
            ('chats/remote', '#[cfg(test)]\nmod fixture;'), ('thread_messages', '#[cfg(test)]\nmod fixture;'),
            ('chats/chat', '#[cfg(test)]\nimpl MessageThread'), ('updates/engagement_tests', 'mod repair;'),
            ('updates/engagement', 'self.update_rpc(GET_MESSAGES, &request)'),
            ('updates/engagement_repair_tests', 'assert_eq!(chat.local_reactions(1).await.unwrap().results.unwrap().len(), 3)'),
            ('updates/unread_tests', 'list_page(&mut f.calls, DM, None, listed(DM))'),
            ('chats/unread', 'state.read_inbox_max_id = summary.inbox'),
            ('../tests/chat_pages', 'assert_eq!(snapshot.revision, initial.revision)'),
            ('../tests/chat_pages', 'c.load_history_page(req)'), ('mobile_push', 'let current = chat.local_summary().await?'),
            ('push', 'let fetch_fut = client.get_messages(target, ids)'),
            ('mobile_push', 'platform.token(owner)?.as_ref() != Some(&old)'),
            ('cloud', '.history_users(p::GetHistoryRequest'), ('chats/remote/tests', 'worker.cloud_history(&pass, &work, 0)'),
            ('cloud', 'self.wait_foreground_sync() => continue'), ('cloud', '.for_application_scope(epoch, revision)'),
            ('service_catalog', 'response_entries!($resp, _r)'), ('service_catalog', 'Cow::Borrowed(updates(r))'),
            ('service_catalog', '.chain(nested)'), ('service_catalog/mutation_response', 'ch::READ_CHANNEL_HISTORY |'),
            ('client', '| tinkle_sdk_schema::methods::channelsservice::GET_CHANNEL_MESSAGES'),
            ('../tests/service_catalog', 'expected.remove(methods::channelsservice::GET_CHANNEL_MESSAGES)'),
            ('../tests/service_catalog', 'methods::$module::$constant == methods::channelsservice::GET_CHANNEL_MESSAGES'),
            ('chats/mutations/channel', 'scope == ChannelHistoryScope::ForEveryone'),
            ('chats/mutations/channel', 'max_id: message_id'), ('chats/mutations/channel', 'n as usize <= count'),
            ('chats/mutations/channel', 'r.updates.append(&mut affected.updates)'),
            ('chats/mutations', 'fence.reserve_channel_work'), ('updates/unread', 'reader.run_channel_repairs(&generation)'),
            ('chats/mutations/channel', 'through_seq = Some(anchor.accept_seq)'),
            ('chats/mutations/channel_repair_tests', 'let pending = exact(&mut calls, &ids[100..105])'),
            ('chats/mutations/channel_repair_tests', 'field(2, positive.encode_to_vec())'),
            ('chats/mutations/channel_repair_tests', 'assert!(third.observe_activity().await.is_err())'),
            ('services', 'Box::pin(call_with_withdrawals('),
            ('services', 'mutation_response::channel_negatives(method, &out)'),
            ('service_catalog', 'Box::pin(crate::services::call_with_withdrawals('),
            ('service_catalog', 'generation.activity.withdraw(&negatives)'),
            ('service_catalog/mutation_response', 'frames.truncate(outer)'),
            ('service_catalog/mutation_response', 'affected.filter(|_| singular == 1)'),
            ('chats/mutations', 'let call = crate::services::call_checked('),
            ('chats/mutations', 'generation.activity.withdraw(&updates)'), ('chats/mutations', 'route_message_hints'),
            ('updates/unread', 'rpc::LIST_THREAD_MESSAGES'), ('chats/messages', 'cache.search_page('),
            ('updates/channel', 'self.update_rpc(GET_CHANNEL_MESSAGES, &request)'), ('updates/channel', '!ids.contains(&m.message_id)'),
            ('updates/channel', 'job.finish(db, Some(ops)'), ('chats/messages', 'cache.exact_message(&key, target, id)'),
            ('chats/mutations/channel_tests', 'assert_eq!(get.message_ids, ids)'),
            ('chats/mutations/channel_tests', 'assert_eq!(work.await.unwrap(), response)'),
            ('chats/mutations/channel_tests', 'assert_eq!(work.await.unwrap(), success)'),
            ('chats/mutations/channel_tests', 'assert_eq!(work.await.unwrap(), all)'),
            ('chats/mutations/channel_tests', 'let tx = exact(&mut calls, &ids).await'),
            ('chats/mutations/channel_tests', 'assert!(page.messages[0].is_none() && page.messages[2].is_none())'),
            ('chats/activity', 'self.chat.send_scoped(Some(self.root_id), action)'), ('chats/activity', 'rpc::SET_TYPING'),
            ('chats/activity/send_tests', 'request(expected, Some(i64::MAX))'), ('chats/activity/send_tests', 'assert!(!send.await.unwrap())'),
            ('chats/activity/send_tests', 'Some(p::room_query_target::Room::ChatId(id))'),
            ('chats/activity/send_tests', 'assert_eq!(renewal, initial)'),
            ('chats/activity/send_tests', 'let other = room_request(&mut calls, 8).await'),
            ('chats/activity/send_tests', 'assert!(delayed.next().await.unwrap().is_none())'),
            ('chats/activity/send_tests', 'reply = room_request(&mut calls, 8) => reply'),
            ('chats/activity/sampling', 'caller.call_raw(rpc::GET_ROOM_ONLINE_COUNT'),
            ('chats/activity/sampling', 'self.wait_foreground_sync().await'), ('updates/activity_tests', 'assert!(ninth.is_err())'),
            ('chats/activity/sampling', 'scope.sample().await'), ('client', 'self.supervise_online_counts()'),
            ('updates/activity_tests', 'assert_eq!(sample.count, 0)'), ('updates/activity_tests', 'assert_eq!(request.target, hint.target)'),
            ('updates/activity_tests', 'assert_eq!(witness.next().await.unwrap().unwrap(), row)'),
        ])

    def check_chat_drift(self, cases):
        read = Path.read_text
        for file, old in cases:
            target = (ROOT / f'crates/tinkle-sdk/src/{file}.rs').resolve()
            with self.subTest(file=file, old=old):
                self.assertIn(old, read(target))

                def changed(path):
                    text = read(path)
                    # Storage fixtures are rooted at sdk/../tinkle-sdk-storage in the ledger.
                    if path.name == target.name and path.resolve() == target:
                        return text.replace(old, f'/* {old} */ other()')
                    return text

                with patch.object(Path, 'read_text', changed), self.assertRaises(ValueError):
                    check()

    def test_account_completion_drift(self):
        sdk = ROOT / 'crates/tinkle-sdk'
        read = Path.read_text
        for module, markers in [
            ('account_sync', ['if can_complete {', 'account.peer_flights.load(Ordering::SeqCst) == 0',
                              'self.settings.requested.fetch_add(1, Ordering::SeqCst)',
                              'self.profile_pending.store(true, Ordering::SeqCst)',
                              '!self.profile_pending.load(Ordering::SeqCst)',
                              'self.peer_flights.fetch_add(1, Ordering::SeqCst)', 'self.demand.retry_peers(&self.ids)',
                              'self.demand.peer_flights.fetch_sub(1, Ordering::SeqCst) == 1',
                              'self.users.requested.fetch_add(1, Ordering::SeqCst)', 'queue.requested.fetch_add(1, Ordering::SeqCst)',
                              'if self.cache < state.cache', 'state.reader = Arc::downgrade(generation)',
                              'state.reader.upgrade()', 'target.submit(self.take(true), self.take(false), Some(self))',
                              'Some(&generation.account_updates)', '!std::ptr::eq(old, demand)', 'settings.slots.contains(&12)',
                              'preferences::affected(self.profile.owner, &settings.changes)', 'demand.session_repair.notify_one()',
                              'demand.session_repair.notified().await', 'client.session_state.active_on(generation)',
                              'client.session_state.dirty(Some(generation.clone()))']),
            ('self_profile/local', ['generation.account_updates.require_initial_reads()', 'generation.account_updates.profile_refreshed()']),
            ('sync_status', ['self.protected_reads_pending(&live.generation)', 'g.call_visibility.access.pending()', '!g.account_updates.current(g.account_updates.revision())']),
            ('cloud', ['self.protected_reads_pending(generation)']),
            ('preferences', ['if slots.contains(&SESSIONS) {']),
            ('directory/refresh', ['demand.claim_peers(self.owner)', 'self.withdrawn.extend(batch.ids.drain(..))']),
            ('updates/configuration_barrier_tests', ['drop(sidecar)', 'sweeps.wait_for(|&n| n == revision)',
                'assert_eq!(plan.polls.len(), polls)', 'poll.unwrap().send(terminal())',
                'account.reset_notification_preferences(42)', 'delayed_withdrawal(10, Some(', 'f.client.reconnect()',
                'Arc::ptr_eq(old.profile.get().unwrap(), profile)', 'old.account_updates.hints(',
                'crate::account_sync::retain_account(&old', '[before[0] + u64::from(full), before[1] + 1]',
                'delayed_withdrawal(12, None)', 'delayed_withdrawal(12, Some(change))',
                'delayed_withdrawal(12, Some(Change::ReconciliationRequired', 'Some((epoch, review + reviews))',
                'assert_eq!(count, usize::from(slot == 12))', 'assert_eq!(count, 1)']),
        ]:
            target = sdk / f'src/{module}.rs'
            for marker in markers:
                with self.subTest(module=module, marker=marker):
                    self.assertIn(marker, read(target))

                    def changed(path):
                        text = read(path)
                        return text.replace(marker, 'other()') if path == target else text

                    with patch.object(Path, 'read_text', changed), self.assertRaises(ValueError):
                        coverage['account_completion_evidence'](sdk)

    def test_sticker_library_and_denial_writes_require_live_callers_and_committed_results(self):
        self.check_chat_drift([
            ('cloud', 'stickers.turn(&caller, &pass).await?'),
            ('cloud', 'match page.join_next().await'),
            ('updates/stickers_tests/foreground', 'timeout(PAGE_TIME, reader.cloud_db(|_| Ok(())))'),
            ('cloud', 'timeout(Duration::from_millis(25), &mut catalog).await'),
            ('updates/stickers', 'query.fetch(client, owner, views).await?'),
            ('updates/stickers', 'pos.sticker_serial() != serial'),
            ('updates/stickers', 'pos.commit_sticker_turn(db, &views,'),
            ('updates/stickers', 'socket.sticker_catalog.load(Ordering::SeqCst) == epoch'),
            ('updates/stickers', 'views.withdraw_catalog(db, current)'),
            ('updates/stickers', 'views.favorite = Some(response.stickers)'),
            ('updates/stickers/lists', 'client.update_rpc(rpc::GET_OWNED_PACKS, &request)'),
            ('updates/stickers/lists', 'client.update_rpc(rpc::GET_ARCHIVED_PACKS, &request)'),
            ('updates/stickers/lists', 'page.has_more && page.packs.is_empty()'),
            ('updates/stickers/requests', '.update_rpc(rpc::SEARCH_PACKS, &request)'),
            ('updates/stickers/requests', 'p.short_name.eq_ignore_ascii_case(&short_name)'),
            ('updates/stickers/requests', 'ticket.upgrade().is_some_and(|tx| !tx.is_closed())'),
            ('chats/sticker_packs', 'cache.pages.resolve(cursor.as_deref(), binding.as_bytes())'),
            ('updates/configuration_tests/pack_lists', 'assert_eq!(attempts(&f, rpc::GET_OWNED_PACKS), 2)'),
            ('updates/stickers', 'self.client.update_rpc(method, request)'),
            ('updates/stickers_tests', 'mod catalog;'),
            ('updates/stickers_tests/catalog', 'assert_eq!(saved, client.local_sticker_library().await.unwrap())'),
            ('updates/stickers_tests/catalog', 'assert_eq!(saved.favorites.as_deref(), Some(&[][..]))'),
            ('updates/stickers_tests/catalog', 'assert_eq!(committed, next)'),
            ('updates/configuration_tests', 'preview.installed.unwrap()[0].stickers.is_none()'),
            ('../../tinkle-sdk-storage/src/updates/stickers/snapshot', 'pack.is_none() && kind != 1'),
            ('updates/stickers_tests/catalog', 'assert!(withdrawn.installed.is_none() && withdrawn.favorites.is_none())'),
            ('chats/snapshots', 'account != self.local_collection_account(owner)?'),
            ('chats/snapshots/tests', 'HOLD.scope(gates.clone(), c.local_sticker_library())'),
            ('../../tinkle-sdk-storage/src/updates/stickers', 'views.commit(&tx, self)?'),
            ('updates/engagement', 'self.withdraw_denied_read(owner, move |db, current|'),
            ('updates/unread', 'job.denied(db, current)'),
            ('updates/unread', 'authority.check(&caller).is_ok()'),
            ('updates/unread', 'caller.session_state.denied()'),
        ])

    def assert_rejected_edits(self, audit, cases):
        sdk = ROOT / 'crates/tinkle-sdk'
        read = Path.read_text
        for file, old, new in cases:
            target = ROOT / 'crates' / file
            with self.subTest(file=file, old=old):
                self.assertIn(old, read(target))

                def changed(path):
                    text = read(path)
                    return text.replace(old, new) if path.resolve() == target else text

                with patch.object(Path, 'read_text', changed), self.assertRaises(ValueError):
                    coverage[audit](sdk)

    def test_sticker_comparisons_bind_authored_content_across_withdrawal(self):
        clocks = 'tinkle-sdk-storage/src/updates/stickers/clocks.rs'
        self.assert_rejected_edits('sticker_authored_evidence', [
            (clocks, 'hash.update(&preview.jpeg);', ''),
            (clocks, 'hash.update(m.emoji.as_bytes());', ''),
            (clocks, 'hash.update(validation.version.to_be_bytes());', ''),
            (clocks, 'authored_v1=excluded.authored_v1)', '1)'),
            ('tinkle-sdk-storage/src/updates.rs', 'stickers::migrate_clocks(tx)?;', ''),
            ('tinkle-sdk-storage/src/updates/stickers.rs', 'clocks::observe(tx, self, &database, item)?;', ''),
            ('tinkle-sdk/src/updates/stickers_tests/foreground/frozen.rs', 'assert!(Storage::open(path.to_str().unwrap()).is_err())', 'other()'),
            ('tinkle-sdk/src/updates/stickers_tests/foreground/frozen.rs', 'previous(&mut metadata)', 'other()'),
        ])

    def test_payment_dependency_rejects_redirects_before_a_dependent_read(self):
        history = self.ledger['rpcs']['/tinkle.v1.PaymentsService/ListPayments']
        for name in ('refund_cannot_redirect_a_payment_after_the_display_writer_bound_its_identity',
                     'payment_cannot_redirect_a_refund_after_a_recipient_only_read_and_restart'):
            self.assertIn('src/updates/configuration_tests/ledger.rs::' + name, history['supporting_tests'])
        self.assertIn('src/updates/benefits_tests/payments.rs::superseded_or_redirected_refund_cannot_select_a_payment',
                      history['supporting_tests'])
        benefit = 'tinkle-sdk/src/updates/benefits.rs'
        ledger = 'tinkle-sdk/src/updates/ledger.rs'
        fixture = 'tinkle-sdk/src/updates/configuration_tests/ledger.rs'
        self.assert_rejected_edits('payment_dependency_evidence', [
            (benefit, 'h.update(pass.principal.as_bytes())', 'h.update(b"shared")'),
            (benefit, 'Selector::Refund(id.into()).fingerprint(pass, deployment)', 'Selector::Payment(id.into()).fingerprint(pass, deployment)'),
            (benefit, 'pos.stage_payment_link(', 'other('),
            (benefit, 'pos.stage_refund_link(', 'other('),
            (benefit, 'pos = reader.fence_support(pos, keys).await?;', ''),
            (benefit, 'pos.check_payment_dependency(db, source, key)?;', ''),
            ('tinkle-sdk-storage/src/updates/benefits.rs', 'source.check_observed(&tx, p, &self.deployment, &refund)?;', ''),
            ('tinkle-sdk-storage/src/updates/benefits.rs', 'if epoch != target.epoch', 'if false'),
            ('tinkle-sdk/src/updates/benefits_tests/refund_pages.rs', 'other.refund_id = Some("r1".into())', 'other.refund_id = None'),
            (benefit, 'linked.insert(row.payment_id.clone(), key.clone()).is_some()', 'false'),
            (ledger, 'scope.check_payment_link(db, identity, revision, selector)', 'Ok(())'),
            (ledger, 'let revision = row.revision;', 'let revision = 1;'),
            (ledger, 'benefits::refund_selector(pass, deployment, link)', 'other()'),
            (ledger, 'client.update_rpc(GET_REFUND, &q)', 'client.update_rpc(GET_PAYMENT, &q)'),
            ('tinkle-sdk/src/updates/configuration_tests.rs', 'plan.reads.clear();', ''),
            (fixture, '(6, "first", p::RefundState::Succeeded)', '(5, "first", p::RefundState::Succeeded)'),
            (fixture, '(u64::MAX, "different")', '(3, "different")'),
            (fixture, 'row.product_id = "other".into()', 'row.product_id = "monthly".into()'),
            (fixture, '.any(|m| m == rpc::GET_PAYMENT)', '.any(|m| false)'),
            (fixture, 'assert!(!plan.reads.iter().any(|m| m == rpc::GET_REFUND))', 'assert!(true)'),
            (fixture, 'f.wait(b"next", 0, Status::Failed)', 'f.wait(b"next", 0, Status::CaughtUp)'),
            (fixture, 'row.summary.payments.is_none() && row.receipts.is_empty()', 'row.summary.payments.is_none()'),
            ('tinkle-sdk/src/updates/benefits_tests/payments.rs', 'assert_eq!(step.is_ok(), reciprocal)', 'assert!(step.is_err())'),
        ])

    def test_payment_dependency_keeps_unsigned_floors_and_immutable_edges_across_writers(self):
        benefit = 'tinkle-sdk-storage/src/updates/benefits.rs'
        identity = 'tinkle-sdk-storage/src/billing_summary/identity.rs'
        watches = 'tinkle-sdk-storage/src/billing_summary/watches.rs'
        self.assert_rejected_edits('payment_dependency_evidence', [
            (benefit, 'minimum.to_be_bytes()', 'minimum.to_le_bytes()'),
            (benefit, 'u64::from_be_bytes(floor)', 'u64::from_le_bytes(floor)'),
            (benefit, 'floor=max(floor,excluded.floor)', 'floor=excluded.floor'),
            (benefit, 'revision < fence.minimum', 'false'),
            (benefit, 'floor<=?5', 'floor>=?5'),
            (benefit, 'fence.check_observed(&tx, p, &self.deployment, selector)?;', ''),
            (benefit, 'crate::billing_summary::check_link(', 'other('),
            (benefit, 'fence.linked_payment = Some(payment)', 'fence.linked_payment = None'),
            (benefit, 'reads.payments.contains_key(&payment)', 'false'),
            (benefit, 'self.payments.get(payment) != Some(&Some(*selector))', 'false'),
            (benefit, 'crate::billing_summary::check_pair(', 'other('),
            (benefit, 'WHERE refund=excluded.refund', 'WHERE true'),
            (benefit, 'UNIQUE(principal,deployment,refund)', 'UNIQUE(principal,deployment,payment)'),
            ('tinkle-sdk-storage/src/billing_summary/schema.sql', 'REFERENCES billing_identity_v1 ON DELETE CASCADE',
             'REFERENCES billing_payments_v1 ON DELETE CASCADE'),
            (identity, 'floor>?4 OR revision>?4', 'revision>?4'),
            (identity, 'revision=?4 AND digest<>?5', 'revision=?4 AND false'),
            (identity, 'revision=NEW.revision AND digest<>NEW.digest', 'revision=NEW.revision AND false'),
            (identity, 'let rev = revision.to_be_bytes()', 'let rev = (revision as i64).to_le_bytes()'),
            (identity, '&selector != payment && &selector != refund', 'false'),
            (identity, 'payment=?3 AND refund IS NOT ?4', 'payment=?3 AND refund<>?4'),
            (identity, 'refund=?4 AND payment<>?3', 'false'),
            (identity, '["billing_links_v1", "recipient_refund_links_v1"]', '["billing_links_v1"]'),
            (identity, 'check_pair(tx, p, d, payment, Some(refund))', 'Ok(())'),
            (identity, 'check_link(&tx, p, d, identity, revision, &identity.0, &refund)', 'Ok(())'),
            (watches, 'listed.iter().chain(detached).zip(payment_keys)', 'listed.iter().zip(payment_keys)'),
            (watches, 'check_pair(tx, p, d, selector, refund)?;', ''),
            (watches, 'WHERE refund=excluded.refund', 'WHERE true'),
        ])

    def test_room_budget_is_per_incremental_selector_not_per_page_or_unbounded(self):
        updates = self.ledger['recipient_updates']
        for name, case in [('ChatChanged', 'typed_discovery_leaves_every_incremental_room_its_exact_read'),
                           ('ChatMembersChanged', 'full_incremental_page_keeps_multipage_rosters_hidden_until_the_last_room')]:
            self.assertIn('src/updates/rooms_tests/continuation.rs::' + case, updates[name]['recovery_tests'])
        rooms = 'tinkle-sdk/src/updates/rooms.rs'
        tests = 'tinkle-sdk/src/updates/rooms_tests/continuation.rs'
        self.assert_rejected_edits('room_budget_evidence', [
            (rooms, 'const LIST_PAGES: i32 = 4;', 'const LIST_PAGES: i32 = 5;'),
            (rooms, 'Scope::Members | Scope::Requests => LIST_PAGES', 'Scope::Members | Scope::Requests => LIMIT'),
            (rooms, 'reader.calls = match scope', 'ignored = match scope'),
            (rooms, 'self.calls -= 1;', ''),
            (rooms, 'self.remaining.checked_sub(wire.len())', 'Some(self.remaining)'),
            ('tinkle-sdk-storage/src/updates/rooms/recovery.rs', 'Scope::Members | Scope::Requests => 4', 'Scope::Members | Scope::Requests => 1'),
            (tests, 'roster(&mut s, last, 4)', 'roster(&mut s, last, 1)'),
            (tests, 'for id in ids.clone()', 'for id in 1..2'),
            (tests, 'assert!(db.get_chat(USER, 99).unwrap().is_none())', 'assert!(true)'),
        ])

    def test_billing_summary_requires_current_coverage_complete_pages_and_owner_proof(self):
        self.check_chat_drift([
            ('cloud', 'ledger.turn(self, &pass).await?'),
            ('cloud', 'updates::LedgerSweep::present(self, &pass).await?'),
            ('boost_inventory', 'g.offer_billing('),
            ('billing/display', 'value.environment() != p::PaymentEnvironment::Lab'),
            ('billing/display', 'v.session == session && self.billing_changes.load(SeqCst) == v.changes'),
            ('updates/ledger', 'g.billing_basis(session)'),
            ('updates/ledger', 'stage.verify('),
            ('updates/ledger', 'refund.payment_id'),
            ('updates/ledger', 'self.detached.push(row)'),
            ('updates/ledger', 'stage.scope.commit_details('),
            ('updates/ledger', 'receipt.payment.as_ref() != Some(&row)'),
            ('updates/ledger', 'client.update_rpc(GET_PAYMENT_RECEIPT, &q)'),
            ('updates/ledger', 'db.billing_summary_present('),
            ('updates/ledger', '!basis.current(g) || !eligible(basis)'),
            ('updates/ledger', '!cursors.insert(cursor.clone())'),
            ('updates/ledger', '!ids.insert(row.payment_id.clone())'),
            ('updates/ledger', 'basis.current(&socket)'),
            ('updates/ledger', 'basis.published(&socket)'),
            ('updates/ledger', 'Self::collect('),
            ('updates/ledger', 'benefits::display_identity(&keys, &source, row)'),
            ('updates/configuration_tests', 'mod ledger;'),
            ('updates/configuration_tests/ledger', 'assert_eq!(pages(&f), before)'),
            ('updates/configuration_tests/ledger', 'assert_eq!(repaired.payments.unwrap()[1].revision, 2)'),
            ('updates/configuration_tests/ledger', 'coverage.checkout_unresolved && !coverage.can_request_checkout'),
            ('updates/configuration_tests/ledger', 'wrong_link:'),
            ('updates/configuration_tests/ledger', 'omit_second: true'),
            ('updates/configuration_tests/ledger', 'assert_eq!(current.payments, Some(rows))'),
            ('updates/configuration_tests/ledger', 'hold_account = Some(rpc::GET_PAYMENT_RECEIPT)'),
            ('billing/workflow', 's.settlement(&id).await? != local'),
            ('billing/workflow', 'db.refund_settlement(&principal, &deployment, &expected, cache, lease, &id)'),
            ('../../tinkle-sdk-storage/src/billing_summary', 'self.billing_view(p, deployment, account, session, Some(revision))'),
            ('chats/snapshots', '.map(|basis| (session, basis.serial))'),
            ('../../tinkle-sdk-storage/src/billing_summary', 'self.compare(&tx, coverage_key, coverage.revision, &keys)?'),
            ('../../tinkle-sdk-storage/src/billing_summary', 'if !scope.pending(&tx)?'),
            ('../../tinkle-sdk-storage/src/billing_summary/rows', 'c.can_request_checkout && (c.checkout_unresolved || c.premium_until.is_some())'),
            ('../../tinkle-sdk-storage/src/updates/benefits', 'crate::billing_summary::withdraw_tx(&tx, p, &self.deployment, false, true)?'),
        ])

    def test_daily_tray_requires_full_feed_recheck_and_session_fenced_delivery(self):
        self.check_chat_drift([
            ('cloud', 'dailies.turn(self, &pass).await?'),
            ('updates/daily_tray', 'let rows = reader.collect().await?'),
            ('updates/social', 'rpc::LIST_DAILIES,'),
            ('updates/social', 'rpc::LIST_DAILY_ARCHIVE,'),
            ('updates/social', 'rpc::LIST_POSTS,'),
            ('updates/social', 'rpc::LIST_POST_FEED,'),
            ('chats/social', 'cache.db.social_rows('),
            ('updates/daily_tray', '!authors.insert(value.user_id)'),
            ('updates/daily_tray', '!tokens.insert(next.clone())'),
            ('updates/daily_tray', 'chunk.iter().map(|r| r.user_id).collect()'),
            ('updates/daily_tray', 'source.expires_at_millis != value.expires_at_millis'),
            ('updates/daily_tray', 'source.unseen = value.unseen'),
            ('updates/daily_tray', 'socket.daily_revision.load(Ordering::SeqCst) == revision'),
            ('updates/daily_tray', 'socket.daily_confirmed.store(revision, Ordering::SeqCst)'),
            ('chats/snapshots', 'current != lease()'),
            ('chats/snapshots', '!g.daily_pending()'),
            ('client', 'pump_generation.daily_changes(std::slice::from_ref(&update))'),
            ('liveness', 'db.retire_daily_session(&principal, session)'),
            ('liveness', 'db.retire_billing_session(&principal, session)'),
            ('updates/configuration_tests', 'pub(super) mod daily_tray;'),
            ('updates/configuration_tests/daily_tray', 'assert_eq!(request.user_ids, [i64::MAX, 7])'),
            ('updates/configuration_tests/daily_tray', 'assert_eq!(count(), before)'),
            ('updates/configuration_tests/daily_tray', 'fresh.revision > withdrawn.revision'),
            ('updates/configuration_tests/daily_tray', 'hidden: !duplicate'),
            ('../../tinkle-sdk-storage/src/daily_tray', 'if written != 1 || !current()'),
            ('../../tinkle-sdk-storage/src/daily_tray', 'end <= finished'),
            ('../../tinkle-sdk-storage/src/daily_tray', 'publish();'),
            ('../../tinkle-sdk-storage/src/daily_tray', 'Some(session) if !scope.pending(&tx)?'),
            ('../../tinkle-sdk-storage/src/updates/publications', 'crate::daily_tray::withdraw_tx(&tx, p, d)?'),
        ])

    def test_first_cut_and_peer_withdrawal_cannot_preserve_held_disclosures(self):
        self.check_chat_drift([
            ('../../tinkle-sdk-storage/src/updates', 'reactions::clear(&tx, self)?;\n                (next, Pending::Build, false)'),
            ('../../tinkle-sdk-storage/src/updates/reactions', 'assert!(db.local_recent_reactions(owner, "other").unwrap().is_some())'),
            ('../tests/support/viewer_users', 'channel.get_participants(GetParticipantsRequest'),
        ])

    def test_call_lists_require_protected_paired_reads_and_session_fenced_publication(self):
        self.check_chat_drift([
            ('cloud', 'call_lists.turn(self, &pass).await?'),
            ('updates/calls/lists', 'reader.display_lists('),
            ('updates/calls/lists', 'page_token: Some(token)'),
            ('updates/calls/lists', 'history_entries(&entries, self.owner)'),
            ('updates/calls/lists', 'fact.terminal || !seen.insert(call.call_id)'),
            ('updates/calls/lists', 'scope.withdraw(db, reading_history, !reading_history, current)'),
            ('updates/calls/lists', 'display.facts.push(fact)'),
            ('updates/calls/lists', 'scope.commit_observed('),
            ('updates/calls/lists', 'visibility.unavailable(false)'),
            ('updates/calls/lists', 'display.facts.as_slice()'),
            ('session', 'retired.retire_displays(prior_session)'),
            ('session', '&& generation.returning'),
            ('updates/calls', 'visibility.observe(updates)'),
            ('updates/calls/lists', 'socket.bind_display()'),
            ('liveness', 'db.retire_call_session(&principal, session)'),
            ('updates/configuration_tests/call_lists', 'SELECT history_count=2 AND active_count IS NULL AND session IS NULL FROM call_lists_v1'),
            ('updates/calls/lists', 'original.call_visibility.list_epoch() == epoch'),
            ('updates/calls/lists', 'scope.partition(db, &deleted, &unavailable, current)'),
            ('call_history', 'client.visible_terminal(call).await?;'),
            ('updates/configuration_tests/call_lists', 'c.share_call_quality(42, group, true).await.unwrap()'),
            ('updates/configuration_tests', 'mod call_lists;'),
            ('updates/configuration_tests/call_lists', 'past[0].group'),
            ('updates/configuration_tests/call_lists', 'active[0].relay_supported'),
            ('updates/configuration_tests/call_lists', 'lists.history.is_none()'),
            ('updates/configuration_tests/call_lists', 'assert!(hidden.active.is_none())'),
            ('updates/configuration_tests/call_lists', 'assert!(plan.polls.is_empty() && plan.cuts == 0)'),
            ('chats/snapshots', 'before != lease()'),
            ('../../tinkle-sdk-storage/src/call_lists', 'session.map(u128::to_be_bytes) == state.session'),
            ('../../tinkle-sdk-storage/src/call_lists', 'actual.history_epoch != self.history_epoch'),
        ])

    def test_direct_call_terminal_and_revision_conflicts_survive_reopen(self):
        sdk = ROOT / 'crates/tinkle-sdk'
        read = Path.read_text
        for module, marker in [
            ('tinkle-sdk/src/updates/calls', 'Kind::GroupCallId(_) => None'),
            ('tinkle-sdk/src/updates/calls', 'pos.bind_call_access(socket.call_visibility.access.clone())'),
            ('tinkle-sdk/src/call_updates', '.revoke(v.group_call_id)'),
            ('tinkle-sdk/src/call_updates', 'if eligible && !floors.terminal(id)'),
            ('tinkle-sdk/src/updates/calls_tests', 'server.notify_call(&entry).await'),
            ('tinkle-sdk/src/updates/calls_tests', 'reply(&mut server, rpc::END_CALL, request, response)'),
            ('tinkle-sdk/src/updates/calls_tests', 'assert_eq!(tags, [57, 60, 61, 62, 63, 64, 65, 66])'),
            ('tinkle-sdk/tests/support/direct_calls', 'assert!(refresh.status && !refresh.signals)'),
            ('tinkle-sdk/src/updates', 'self.flush_call_access().await?;'),
            ('tinkle-sdk-storage/src/updates', '!batch.live_current()'),
            ('tinkle-sdk-storage/src/updates/calls', 'pending.groups.len() > 128'),
            ('tinkle-sdk-storage/src/updates/calls', 'all: true,'),
            ('tinkle-sdk-storage/src/updates/calls', 'AND family IN (2,4) AND value IS NOT NULL'),
            ('tinkle-sdk-storage/src/updates/calls', 'WHERE principal=? AND deployment=? AND family=2"'),
            ('tinkle-sdk/src/updates/calls_tests/recovery', 'sql.execute_batch("DROP TRIGGER hold_access").unwrap()'),
            ('tinkle-sdk-storage/src/updates/calls', 'access.revision() == *revision'),
            ('tinkle-sdk-storage/src/updates/calls', '|| !batch.live_current()'),
            ('tinkle-sdk-storage/src/call_lists/floors', 'ended && !f.terminal'),
            ('tinkle-sdk-storage/src/call_lists/floors', 'revision > f.revision || phase > f.value'),
            ('tinkle-sdk-storage/src/call_lists/floors', 'digest != Some(f.digest)'),
            ('tinkle-sdk-storage/src/call_lists/floors', 'retire_recipient(tx, owner, row.id)?'),
            ('tinkle-sdk-storage/src/updates/calls', 'crate::call_lists::floors::observe_recipient('),
            ('tinkle-sdk-storage/src/updates/calls', 'scopes.contains(&Scope::History)'),
            ('tinkle-sdk-storage/src/updates/calls', 'display_version: display_version(&tx, &self.pass.principal, &self.deployment)?'),
            ('tinkle-sdk-storage/src/updates/calls', 'if batch.display_version == original'),
            ('tinkle-sdk-storage/src/updates/calls', 'display_version(&tx, p, d)? != batch.display_version'),
            ('tinkle-sdk-storage/src/updates/calls', 'display_version(tx, key.0, key.1)? != batch.display_version'),
            ('tinkle-sdk-storage/src/updates/calls', 'display_version(tx, &pos.pass.principal, &pos.deployment)? != self.display_version'),
            ('tinkle-sdk-storage/src/call_lists/tests/highwater', 'db.retire_daily_session(P, SESSION)'),
            ('tinkle-sdk-storage/src/call_lists/tests', 'mod highwater;'),
            ('tinkle-sdk-storage/src/call_lists/tests/highwater', 'for revision in [8, 9, u64::MAX]'),
            ('tinkle-sdk-storage/src/call_lists/tests/highwater', 'assert!(pos.commit(&db, change(), || false).is_err())'),
            ('tinkle-sdk-storage/src/call_lists/tests/highwater', 'assert_eq!(read(&db, Some(2)), newer)'),
        ]:
            target = sdk.parent / (module + '.rs')
            with self.subTest(marker=marker):
                self.assertIn(marker, read(target))

                def changed(path):
                    text = read(path)
                    return text.replace(marker, f'/* {marker} */ other()') if path.resolve() == target else text

                with patch.object(Path, 'read_text', changed), self.assertRaises(ValueError):
                    coverage['call_list_revision_evidence'](sdk)

    def test_schema_consumer_and_preflight_must_agree_on_every_policy(self):
        sdk = ROOT / 'crates/tinkle-sdk'
        read = Path.read_text
        policy = 'tinkle-sdk-schema/src/sync/recipient.rs'
        consumer = 'tinkle-sdk/examples/recipient-policy.rs'
        source = 'tinkle-sdk/src/updates.rs'
        for file, old, new in [
            ('tinkle-sdk-schema/src/sync.rs', 'mod recipient;', '#[cfg(test)]\nmod recipient;'),
            (policy, 'pub fn recipient_policy', '#[cfg(test)]\npub fn recipient_policy'),
            (policy, 'CallSignalsAvailable(_) => LiveOnly', 'CallSignalsAvailable(_) => Restricted'),
            (policy, 'GroupCallAccessChanged(_)', 'ChatRemoved(_)'),
            (policy, 'HistoryChanged(_)', 'MessageAdded(_)'),
            (consumer, '1..=78', '1..=77'),
            (consumer, '52 | 53 | 58', '52 | 53 | 59'),
            (consumer, '55 | 59', '55 | 58 | 59'),
            (consumer, '22 | 66 | 68 | 72', '22 | 66 | 68'),
            (consumer, 'recipient_policy(&change)', 'expected'),
            (consumer, 'client.call_raw(path,', 'client.call_raw(GET_UPDATE_STATE,'),
            (consumer, '.call_raw_cancellable(path,', '.call_raw_cancellable(LIST_UPDATES,'),
            (source, 'RecipientPolicy::LiveOnly | RecipientPolicy::Restricted', 'RecipientPolicy::LiveOnly'),
            (source, 'blocked || !valid', 'blocked'),
            (source, 'recipient_policy(change)', 'RecipientPolicy::Project'),
        ]:
            target = sdk.parent / file
            with self.subTest(old=old):
                self.assertIn(old, read(target))

                def changed(path):
                    text = read(path)
                    return text.replace(old, new) if path == target else text

                with patch.object(Path, 'read_text', changed), self.assertRaises(ValueError):
                    coverage['recipient_policy_evidence'](sdk, self.ledger['recipient_updates'], (sdk.parent / source).read_text())

    def test_normal_consumer_assembly_stays_out_of_the_library(self):
        probe = self.ledger['normal_probes']
        runner = runpy.run_path(str(ROOT / probe['runner']))
        # Assemble only the in-memory additions. Do not invoke prepare, Cargo or main.
        additions = runner['additions'](ROOT)
        example = Path('crates/tinkle-sdk/examples/recipient-consumer')
        gateway = Path('crates/tinkle-sdk/tests/support/recipient-consumer.rs')
        self.assertEqual({path for path in additions if not path.is_relative_to(example)}, {gateway})
        self.assertIn((ROOT / probe['loopback']).read_text(), additions[gateway])
        self.assertNotIn('#[tokio::test', additions[gateway])
        workers = probe['workers']
        self.assertEqual(workers['expected_durable_tags'], 73)
        self.assertEqual(workers['rejected_tags'], [52, 53, 55, 58, 59])
        self.assertEqual(workers['unmatched_job_tags'], [41, 42, 43, 44])
        self.assertEqual(len(set(workers['families'])), 6)
        for file in (workers['application'], workers['admission'], *workers['families']):
            self.assertTrue((ROOT / file).is_file())
            self.assertEqual(additions[gateway].count(f'include!("../../../../{file}");'), 1)
        self.assertIn('client.restore_active_enrollment(store)', additions[gateway])
        self.assertIn('accept(sc::Mode::Returning)', additions[gateway])
        self.assertIn('application::exercise(),', additions[gateway])
        self.assertIn('client::cloud::run_consumer()', additions[example / 'main.rs'])
        admission = additions[example / 'cloud/admission.rs']
        issuer = runner['section'](ROOT / 'crates/tinkle-sdk/src/cloud/admission.rs',
                                   '    pub(super) fn protected_fixture(', '\n    }')
        self.assertIn(issuer, admission)
        self.assertNotIn('#[cfg(test)]', admission)
        updates = additions[example / 'updates.rs']
        self.assertIn('pub(crate) fn fixture_change(tag: u32)', updates)
        self.assertIn('examples::example(tag)', updates)
        self.assertIn('empty_foreground_reply, empty_inventory_reply, fixture_change', additions[example / 'cloud.rs'])
        self.assertIn((ROOT / probe['examples']).read_text(), updates)
        self.assertIn('for tag in 1..=78', updates)
        self.assertIn('client.call_raw(path, bytes.clone(), 1000)', updates)
        self.assertIn('.call_raw_cancellable(path, bytes, 1000, &CancelToken::new())', updates)
        expected = {'threads', 'rooms', 'settlement/recovery', 'stickers', 'visual_jobs', 'representations',
                    'bots', 'calls', 'publications', 'benefits'}
        modules = {example / f'updates/{name}.rs' for name in expected}
        self.assertEqual(set(additions), modules | {gateway, example / 'main.rs', example / 'updates.rs',
                                                   example / 'cloud.rs', example / 'cloud/admission.rs'})
        for path in modules:
            self.assertIn(f'fn check_{path.stem}(', additions[path])
            self.assertIn(f'.check_{path.stem}(tag);', updates)
        self.assertEqual({r['evidence'] for r in self.ledger['recipient_updates'].values()}, {'test-only'})

    def test_normal_probes_require_real_activation_and_both_selector_loops(self):
        sdk = ROOT / 'crates/tinkle-sdk'
        read = Path.read_text
        probe = self.ledger['normal_probes']
        for key, old, new in [
            ('runner', '"--locked"', '"--tests"'),
            ('runner', 'if len(sys.argv) != 1:', 'if False:'),
            ('runner', 'verify = prepare(root)', 'verify = prepare(root); subprocess.run(sys.argv[2:])'),
            ('selectors', 'probe_example(tag);', 'probe_example(tag); std::env::var_os("EXPORT");'),
            ('runner', 'stream.write(extra.encode())', 'stream.write(b"")'),
            ('runner', 'super::updates::probe_raw().await;', ''),
            ('runner', 'consumer::run().await;', ''),
            ('runner', 'async fn restore_intercepted(', 'async fn other('),
            ('runner', 'examples::example(tag)', 'examples::example(1)'),
            ('runner', 'empty_inventory_reply, fixture_change', 'empty_inventory_reply'),
            ('runner', ' + issuer + ', ' + "" + '),
            ('runner', 'if child.wait():', 'if False:'),
            ('selectors', 'probe_example(tag);', '// probe_example(tag);'),
            ('selectors', 'for tag in 1..=78', 'for tag in 1..=77'),
            ('selectors', '(accepts_empty, accepts_empty)', '(true, true)'),
            ('selectors', 'assert_eq!(actual, tag);', 'assert_eq!(tag, tag);'),
            ('selectors', 'LiveOnly | Restricted', 'LiveOnly'),
            ('selectors', 'assert_eq!(allowed, !reject);', 'assert!(true);'),
            ('selectors', 'page.sender.check_recovery(tag);', ''),
            ('selectors', 'assert_eq!(d.withdrawn, tag == 66)', 'assert!(true)'),
            ('examples', '14 => hint!(DialogChanged', '14 => hint!(DialogRemoved'),
            ('loopback', 'SessionAuthorization::Active', 'SessionAuthorization::SignedOut'),
            ('loopback', 'client.start_cloud(fresh).await.unwrap();', ''),
            ('loopback', 'client.start_cloud(mode.clone()).await.unwrap();', ''),
            ('loopback', 'assert!(!proof.still_authorized(&caller))', 'assert!(true)'),
            ('loopback', 'assert!(plan.polls.iter().all(|p| p == b"repaired"))', 'assert!(true)'),
            ('loopback', 'admission_cases().await;', ''),
            ('loopback', 'application::exercise(),', 'Default::default(),'),
            ('loopback', 'settled.extend(account_tags);', 'settled.extend(28..=35);'),
            ('loopback', 'assert_eq!(obligations(&db), required);', 'assert!(true);'),
            ('loopback', '52 | 53 | 55 | 58 | 59', '52 | 53 | 58 | 59'),
        ]:
            target = ROOT / probe[key]
            with self.subTest(key=key, old=old):
                self.assertIn(old, read(target))

                def changed(path):
                    text = read(path)
                    return text.replace(old, new) if path == target else text

                with patch.object(Path, 'read_text', changed), self.assertRaises(ValueError):
                    coverage['normal_consumer_evidence'](sdk, self.ledger['recipient_updates'])

    def test_normal_worker_requires_live_admission_and_uninterrupted_evidence(self):
        probe = self.ledger['normal_probes']
        files = probe['workers']
        gate = ROOT / probe['loopback']
        app = ROOT / files['application']
        admission = ROOT / files['admission']
        sdk = ROOT / 'crates/tinkle-sdk'
        read = Path.read_text
        cases = [
            (admission, 'assert!(!grant.claim_progress(false))'),
            (admission, 'Arc::make_mut(grant).incremental_policy = None'),
            (admission, 'Arc::make_mut(grant).recipient_policy += 1'),
            (admission, 'Arc::make_mut(grant).expires = Instant::now()'),
            (admission, 'matches!(case, "fresh" | "wrong-db")'),
            (admission, 'if replacement { lost } else { path }'),
            (admission, '(case != "lost").then(|| identity.clone())'),
            (admission, 'client.start_foreground_sync().await.unwrap()'),
            (admission, 'assert!(plan.polls.is_empty(), "{case}")'),
            (app, 'restore_intercepted(path, store, false, Some(proxy))'),
            (app, 'source.lock().unwrap().reads.clear()'),
            (gate, 'application::live_call_recovery()'),
            (app, 'tinkle_sdk_schema::sync::CALL_UPDATE_URL'),
            (app, 'until(async || following.check().is_err()).await'),
            (app, 'assert_eq!((chunk(&next.sql, 1), chunk(&next.sql, 2)), (1, 0))'),
            (app, 'assert_eq!((chunk(&next.sql, 1), chunk(&next.sql, 2)), (0, 0))'),
            (app, 'DROP TRIGGER hold_private'),
            (app, 'withdrawn(&run.sql);'),
            (app, '.start_cloud(Mode::protected_fixture(&client, fresh, None))'),
            (app, 'self.settled(token).await;'),
            (app, 'self.source.lock().unwrap().settled.extend(batch)'),
            (app, 'let batch = tags(&changes);'),
            (app, 'settled: Default::default()'),
            (app, 'SELECT partial=0 FROM recipient_updates_v1'),
            (app, '41, 42, 43, 44, 52, 53, 55, 58, 59'),
            (app, 'assert_eq!(progress(&self.sql), before)'),
            (app, 'assert_eq!(plan.polls.last(), Some(&before.0))'),
            (app, 'plan.pages.pop_front()'),
            (app, 'max(seen)=1 AND max(liked)=1'),
            (app, 'session IS NULL AND removed=?'),
            (app, 'FROM message_tombstones'),
            (app, 'assert!(db.cached_message_ids(USER, ROOM).unwrap().is_empty())'),
            (app, 'assert!(db.list_message_files(USER, ROOM, 12).unwrap().is_empty())'),
            (app, 'assert_eq!(db.load_journal(USER, ROOM).unwrap(), Some(7))'),
            (app, 'sender_reads::verify(&run.client, &run.sql, &[]).await;'),
            (app, 'visual_reads::verify(&run.client, &run.sql, &[]).await;'),
            (app, 'let _ = held.send(Some(vec![]));'),
            (app, 'Run::open(path, store, source.clone(), false)'),
            (app, 'run.apply(vec![change(27), change(15)], b"lost")'),
        ]
        for file in files['families']:
            family = Path(file).stem.split('-')[1]
            cases.extend([(gate, f'include!("../../../../{file}");'),
                          (app, f'{family}_reads::changes()'),
                          (app, f'{family}_reads::answer(method, bytes)'),
                          (app, f'{family}_reads::verify(&run.client, &run.sql, &run.reads())'),
                          (ROOT / file, 'async fn verify(')])
        for target, old in cases:
            with self.subTest(file=target.name, old=old):
                self.assertIn(old, read(target))

                def changed(path):
                    text = read(path)
                    return text.replace(old, 'other()') if path == target else text

                with patch.object(Path, 'read_text', changed), self.assertRaises(ValueError):
                    coverage['normal_worker_evidence'](sdk, self.ledger['recipient_updates'], gate.read_text())
        for synthetic in ('db.execute("UPDATE recipient_updates_v1 SET pending=0", []);',
                          'settled.extend(1..=78);', 'client.update_step(&pass, true).await;'):
            with self.subTest(synthetic=synthetic), self.assertRaises(ValueError):
                coverage['normal_worker_evidence'](sdk, self.ledger['recipient_updates'],
                                                   read(gate).replace('let store =', synthetic + 'let store =', 1))

    def test_journal_loss_and_rewind_rearm_only_the_original_journal_lane(self):
        self.assertIn('../tinkle-sdk-storage/src/cloud/tests/incremental.rs::'
                      'hydration_and_cursor_recreation_cannot_recertify_a_lost_journal',
                      self.ledger['recipient_updates']['HistoryChanged']['repair_tests'])
        cloud = 'tinkle-sdk-storage/src/cloud.rs'
        cases = 'tinkle-sdk-storage/src/cloud/tests/incremental.rs'
        self.assert_rejected_edits('journal_loss_evidence', [
            ('tinkle-sdk-storage/src/lib.rs', 'cloud::install(&tx)?;', ''),
            ('tinkle-sdk-storage/src/lib.rs', 'generation.is_some_and(|g| g < floor)', 'false'),
            ('tinkle-sdk-storage/src/lib.rs', 'let floor = Self::generation_floor(&tx, principal)?;',
             'let floor = Self::cache_incarnation(&tx, principal)?;'),
            ('tinkle-sdk-storage/src/lib.rs', 'params![principal, target, floor]', 'params![principal, target, 0]'),
            (cloud, 'cloud_journal_lost AFTER DELETE', 'cloud_journal_lost AFTER INSERT'),
            (cloud, 'WHEN NEW.cursor<OLD.cursor', 'WHEN NEW.cursor>OLD.cursor'),
            (cloud, 'target=OLD.stream AND history=0', 'target=OLD.stream'),
            (cloud, 'principal=OLD.principal AND target=OLD.stream', 'principal=OLD.principal'),
            (cloud, 'due=max(due,0),work_version=work_version+1', 'due=0'),
            (cases, 'for lost in [false, true]', 'for lost in [true]'),
            (cases, 'db.hydrate_messages_fenced(OWNER, TARGET, &CacheOps::default(), &scope)', 'other()'),
            (cases, 'db.save_journal(OWNER, TARGET, 0)', 'db.save_journal(OWNER, TARGET, 17)'),
            (cases, 'assert!(!journal.history)', 'assert!(true)'),
        ])

    def test_shared_sender_identity_is_checked_for_delivery_and_reopen(self):
        sdk = ROOT / 'crates/tinkle-sdk'
        read = Path.read_text
        for module, old in [
            ('sending/receipt', 'm.from_id == 0 && m.scheduled_state == p::MessageScheduledState::Pending as i32'),
            ('sending/receipt', 'principal != format!("user:{}", m.from_id)'),
            ('sending/receipt', 'check_sender(&self.principal, &bodies.0)?'),
            ('sending', 'receipt::check_sender(&scope.principal, &bodies.0)?'),
            ('sending/direct', 'receipt::check_sender(principal, &messages)'),
            ('sending/direct', 'let principal = sender(caller, caller.principal().await)?'),
            ('sending/direct', 'caller.check_read_owner(owner)?'),
            ('sending/direct/scheduled', 'receipt::check_sender(&principal, &bodies)'),
            ('sending/direct_tests', 'result_from(method, None, 43)'),
            ('sending/receipt_tests', 'if sender != 42'),
            ('chats/snapshots', 'm.from_id == peer'),
            ('chats', '!valid_dm_sender(principal, m)'),
            ('client', '!crate::chats::valid_dm_sender(&principal, m)'),
            ('updates/message_access_tests', 'add(dm(3, 8))'),
        ]:
            target = sdk / f'src/{module}.rs'
            with self.subTest(module=module, old=old):
                self.assertIn(old, read(target))

                def changed(path):
                    text = read(path)
                    return text.replace(old, f'/* {old} */ other()') if path == target else text

                with patch.object(Path, 'read_text', changed), self.assertRaises(ValueError):
                    coverage['sender_identity_evidence'](sdk)

    def test_dialog_refresh_requires_one_complete_page_and_exact_membership(self):
        sdk = ROOT / 'crates/tinkle-sdk'
        read = Path.read_text
        history = 'tinkle-sdk-storage/src/updates/history.rs'
        step = 'tinkle-sdk/src/updates.rs'
        cloud = 'tinkle-sdk/src/cloud.rs'
        checks = 'tinkle-sdk/src/updates/incremental_tests/history.rs'
        self.assertEqual(len(self.ledger['recipient_updates']['DialogChanged']['repair_tests']), 3)
        for file, old, new in [
            (step, 'if scanned && self.incremental_sync_enabled() && !batch.updates.is_empty()', 'if scanned'),
            (step, '.collect::<Option<HashSet<_>>>()', '.flatten().collect()'),
            (step, 'scan.more() || page.dialogs.len() > 100', 'false'),
            (step, 'let expected = revision.wrapping_add(1)', 'let expected = revision'),
            (step, '_ => Step::Rescan', '_ => Step::Done'),
            (step, 'self.finish_recipient_scan_at(pos, revision).await', 'Ok(())'),
            (cloud, 'confirmed != dialogs.wrapping_add(1)', 'false'),
            (cloud, 'generation.dialogs.revision() != confirmed', 'false'),
            (cloud, 'generation.account_updates.repair(true, false)', 'other()'),
            (cloud, 'updates = Step::More;', 'updates = Step::Done;'),
            (history, '!named.iter().all(|t| heads.contains_key(t))', 'false'),
            (history, 'heads.len() >= 100', 'heads.len() > 100'),
            (history, 'self.partial', 'false'),
            (history, 'self.revision != proof.revision', 'false'),
            (history, 'members.len() != proof.heads.len()', 'false'),
            (history, 'v.0 == top', 'true'),
            (history, 'proof.spaces.insert(key, space).is_some()', 'false'),
            (history, 'Storage::dialog_scope_tx(tx, p)? != self.proof', 'false'),
            (history, '!covered(tx, p, key, *scan)?', 'false'),
            (history, 'self.check_discovery(tx)', 'Ok(())'),
            ('tinkle-sdk-storage/src/updates.rs', '&& !partial', '&& true'),
            (checks, 'for continuation in [true, false]', 'for continuation in [true]'),
            (checks, 'assert_eq!(db.local_dialog_heads(OWNER, 10).unwrap().len(), 2)', 'assert!(true)'),
            (checks, 'list.dialogs[0].top_message = 19', 'other()'),
        ]:
            target = sdk.parent / file
            with self.subTest(file=file, old=old):
                self.assertIn(old, read(target))

                def changed(path):
                    text = read(path)
                    return text.replace(old, new) if path == target else text

                with patch.object(Path, 'read_text', changed), self.assertRaises(ValueError):
                    coverage['dialog_refresh_evidence'](sdk, (sdk.parent / step).read_text())

    def test_scoped_history_requires_complete_coverage_and_both_lanes(self):
        sdk = ROOT / 'crates/tinkle-sdk'
        read = Path.read_text
        history = 'tinkle-sdk-storage/src/updates/history.rs'
        for file, marker in [
            ('tinkle-sdk/src/updates.rs', 'history_only && scanned && self.incremental_sync_enabled()'),
            ('tinkle-sdk/src/updates.rs', 'pos.plan_history_repair(db, &applied)?'),
            ('tinkle-sdk/src/updates/incremental_tests.rs', 'assert_eq!(repaired.load_journal(OWNER, key).unwrap(), Some(3))'),
            ('tinkle-sdk-storage/src/updates.rs', 'self.finish_history_repair(&tx)?'),
            ('tinkle-sdk-storage/src/updates.rs', 'self.publish_dialog_refresh(&tx, renewal)?'),
            ('tinkle-sdk-storage/src/updates.rs', 'armed_pass=?4 AND exhausted_pass=?4'),
            ('tinkle-sdk-storage/src/updates.rs', 'source=?3 AND armed_pass=?4'),
            ('tinkle-sdk/src/updates/incremental_tests/history.rs', 'assert_other_untouched(&db)'),
            ('tinkle-sdk/src/updates/incremental_tests/history.rs', 'held.send(dialogs(&[9]))'),
            (history, 'self.history_basis(tx, a)? != Some(basis)'),
            (history, 'work_version=work_version+1'),
            (history, 'h.complete=1 AND h.scan=?3'),
            (history, 'total > 32'),
            ('tinkle-sdk-storage/src/cloud/tests/incremental.rs', 'assert!(read(&db).requires_dialog_repair(&db).unwrap())'),
        ]:
            target = sdk.parent / file
            with self.subTest(marker=marker):
                self.assertIn(marker, read(target))

                def changed(path):
                    text = read(path)
                    return text.replace(marker, 'other()') if path.resolve() == target else text

                with patch.object(Path, 'read_text', changed), self.assertRaises(ValueError):
                    coverage['history_repair_evidence'](sdk, (sdk / 'src/updates.rs').read_text())

    def test_protected_progress_requires_store_identity_and_a_current_claim(self):
        sdk = ROOT / 'crates/tinkle-sdk'
        read = Path.read_text
        for module, marker in [
            ('tinkle-sdk/src/updates', 'q.protected_position(db, &namespace, &account, &database)'),
            ('tinkle-sdk/src/updates', 'self.recipient_progress_allowed(existing)'),
            ('tinkle-sdk/src/updates/configuration_tests', 'assert_eq!(plan.cuts, 0)'),
            ('tinkle-sdk-storage/src/cloud', 'view.check(&tx, self, deployment, true)?'),
            ('tinkle-sdk-storage/src/cloud', '|| !authorized()'),
            ('tinkle-sdk-storage/src/updates', 'view.bind_cut(&tx, self)?'),
            ('tinkle-sdk-storage/src/updates', 'view.check(tx, &self.pass, &self.deployment, self.revision != 0)?'),
            ('tinkle-sdk-storage/src/updates/account', 'Storage::authored_database_id(tx)? != self.database'),
            ('tinkle-sdk-storage/src/updates/account', 'a.scope=i.account'),
            ('tinkle-sdk-storage/src/cloud/tests/incremental', 'assert!(claim("other", &database).is_err())'),
        ]:
            target = sdk.parent / (module + '.rs')
            with self.subTest(marker=marker):
                self.assertIn(marker, read(target))

                def changed(path):
                    text = read(path)
                    return text.replace(marker, 'other()') if path.resolve() == target else text

                with patch.object(Path, 'read_text', changed), self.assertRaises(ValueError):
                    coverage['protected_progress'](sdk, (sdk / 'src/updates.rs').read_text())

    def test_recipient_admission_is_private_scoped_and_revocable(self):
        sdk = ROOT / 'crates/tinkle-sdk'
        read = Path.read_text
        coverage['recipient_admission'](sdk)
        for module, old, new in [
            ('cloud', 'Mode::foreground(None)', 'Mode::foreground(Some(grant))'),
            ('cloud', '#[cfg(test)]\n    Committed,', 'Committed,'),
            ('cloud', 'async fn start_cloud(', 'pub async fn start_cloud('),
            ('cloud', 'if !mode.matches_pass(self, &pass, database.as_deref().unwrap_or_default())', 'if false'),
            ('cloud', 'db.authored_cache_identity().ok()', 'Some(expected)'),
            ('cloud', 'caller.pass_database = database.clone()', 'caller.pass_database = None'),
            ('cloud', 'q.begin_protected_incremental(', 'q.begin_incremental('),
            ('cloud', 'if hint != (0, 0)', 'if false'),
            ('cloud', 'socket.dialogs.revision() == hint.1', 'true'),
            ('cloud', 'manager.cloud_hints.load(Ordering::SeqCst) == hint.0', 'true'),
            ('cloud', 'covered != Some(hint)', 'covered.is_none()'),
            ('cloud', 'reported == Status::CaughtUp && self.incremental_sync_enabled()', 'true'),
            ('cloud', 'self.arm_rediscovery(&pass).await?', 'other()'),
            ('sync', 'covered_hints: Default::default()', 'covered_hints: Some(hint)'),
            ('updates', 'caller.incremental_sync_enabled() && caller.check_cloud_generation().is_ok()', 'true'),
            ('../../tinkle-sdk-storage/src/updates', 'self.retain_discovery || self.checkpoint().is_none()', 'false'),
            ('cloud', 'pass.retire_incremental(&db, &deployment)', 'Ok(())'),
            ('cloud', 'owner.retiring.as_mut().ok_or_else(failed)?.await', 'Ok(Ok(()))'),
            ('cloud', 'assert!(!eligible())', 'assert!(true)'),
            ('cloud', 'if committed && recipient_after.is_none()', 'if recipient_after.is_none()'),
            ('cloud', 'caller.pass_admission = Some(admission.clone())', 'caller.pass_admission = None'),
            ('cloud/admission', 'pub(in crate::client) struct Capability', 'pub struct Capability'),
            ('cloud/admission', 'grant.map_or(Self::Scan', 'grant.map_or(Self::Committed'),
            ('cloud/admission', 'self.view == *view', 'true'),
            ('cloud/admission', 'Instant::now() < self.expires', 'true'),
            ('cloud/admission', 'grant.incremental_policy == Some(1)', 'true'),
            ('cloud/admission', 'grant.current(self, database)', 'true'),
            ('cloud/admission', 'proof.still_authorized(self)', 'true'),
            ('cloud/admission', 'self.fresh_claim.set(()).is_ok()', 'true'),
            ('cloud/admission', 'Arc::ptr_eq(active, &grant)', 'true'),
            ('cloud/admission', 'original.has_changed().unwrap_or(true)', 'false'),
            ('cloud/admission', 'permitted && !admission_changed(original)', 'permitted'),
            ('cloud/admission', '#[cfg(test)]\n    pub(super) fn protected_fixture', 'pub(super) fn protected_fixture'),
            ('cloud/admission', 'expired || admission.has_changed().unwrap_or(true)', 'expired'),
            ('cloud/admission', 'Instant::now() >= g.expires', 'false'),
            ('client', 'method.starts_with("/tinkle.v1.UpdatesService/")', 'false'),
            ('client', '.is_some_and(cloud::admission_changed)', '.is_some_and(|_| false)'),
            ('client', '&& !self.recipient_call_admitted()', '&& false'),
            ('client', 'None => initialized.lock().await,', 'None => unchecked(),'),
            ('client', 'None => initialized.lock().await,\n        };\n        self.check_call_admission_progress(method, progress)?;',
             'None => initialized.lock().await,\n        };'),
            ('client', 'task_client.retire_withdrawn_discovery().await', 'Ok(())'),
            ('updates', '&& !self.recipient_call_admitted()', '&& false'),
            ('updates', 'self.check_call_admission_progress(path, Some(&progress))?', 'other()'),
        ]:
            target = (sdk / f'src/{module}.rs').resolve()
            with self.subTest(module=module, old=old):
                self.assertIn(old, read(target))

                def changed(path):
                    text = read(path)
                    return text.replace(old, new) if path == target else text

                with patch.object(Path, 'read_text', changed), self.assertRaises(ValueError):
                    coverage['recipient_admission'](sdk)

    def test_recipient_reducers_must_build_without_test_authority(self):
        sdk = ROOT / 'crates/tinkle-sdk'
        read = Path.read_text
        source = sdk / 'src/updates.rs'
        coverage['recipient_build'](sdk, read(source))
        for module, marker in [
            ('updates', '#[path = "updates/rooms.rs"]'),
            ('updates', 'fn account_withdrawal('),
            ('updates', 'self.visual.channel(_hint)?;'),
            ('updates', 'if page.recent_reactions {'),
            ('updates', 'let (pos, sender) = timeout('),
            ('updates/settlement', '#[path = "settlement/recovery.rs"]'),
            ('updates/messages', 'pub(super) async fn refresh_message_selectors('),
            ('updates/messages', 'pub(super) async fn exact_messages('),
            ('updates/stickers', 'async fn turn('),
            ('updates/stickers', 'async fn read('),
            ('updates/threads', '#[path = "threads/scan.rs"]'),
            ('updates/threads/scan', 'pub fn exact('),
            ('updates/threads/unread', 'pub async fn fetch('),
            ('updates/threads/seal', 'fn open('),
            ('updates/calls', 'async fn reconcile('),
            ('updates/calls', '#[path = "calls/lists.rs"]'),
            ('updates/calls/lists', 'async fn display_lists('),
            ('updates/calls/lists', 'async fn turn('),
            ('updates/calls/pages', 'async fn roster_pages('),
            ('updates/daily_tray', 'async fn collect('),
            ('updates/daily_tray', 'async fn turn('),
            ('updates/ledger', 'async fn collect('),
            ('updates/ledger', 'async fn turn('),
            ('updates/bots/local', 'async fn observe('),
            ('updates/publications', 'async fn reconcile('),
            ('updates/rooms', 'async fn reconcile('),
            ('updates/rooms', 'async fn rebuild('),
            ('updates/rooms/private', 'fn seal('),
            ('updates/representations/pins', 'async fn recheck_pins('),
            ('updates/bots', 'async fn rebuild('),
            ('updates/calls', 'async fn rebuild('),
            ('updates/publications', 'async fn rebuild('),
            ('updates/configuration', 'if live.is_closed() || !inventory.current()'),
        ]:
            target = sdk / f'src/{module}.rs'
            with self.subTest(module=module, marker=marker):
                self.assertIn(marker, read(target))

                def changed(path):
                    text = read(path)
                    return text.replace(marker, '#[cfg(test)]\n' + marker) if path == target else text

                with patch.object(Path, 'read_text', changed), self.assertRaises(ValueError):
                    coverage['recipient_build'](sdk, source.read_text())
        with self.assertRaisesRegex(ValueError, 'unused recipient logic'):
            coverage['recipient_build'](sdk, '#![allow(dead_code)]\n' + read(source))

    def test_chat_recipient_drift(self):
        sdk = ROOT / 'crates/tinkle-sdk'
        read = Path.read_text
        for file, old in [
            ('updates/foreground_traffic/offline', 'view.check_visible(&c, &db, false)'),
            ('updates/foreground_traffic/offline', 'view.check_visible(&c, &db, true)'),
            ('updates/calls/pages', 'page.participants_revision != call.participants_revision'),
            ('updates/calls/pages', '.read(rpc::LIST_GROUP_CALL_INVITATIONS, &request)'),
            ('updates/configuration_barrier_tests', 'reader.load_recent_reactions(42)'),
            ('updates/configuration_barrier_tests', 'assert!(fresh.next().await.unwrap().sessions.is_none())'),
            ('session', 'owner.withdraw_recipient(retired)'),
            ('session', 'Transition::RecipientWithdrawal(generation)'),
            ('updates', 'if _repair.3 && !demand.sessions'),
            ('updates/bots_tests', 'populated(&reader, &pass, false)'),
            ('updates/bots/local', '!client.session_state.review_current(generation, demand)'),
            ('updates/bots/local', 'stamp.open(&keys, key, sealed,'),
            ('updates/bots/local', '.strip_suffix(self.0.as_slice())'),
            ('updates/benefits', 'reader.payment(&mut pos, key, linked.remove(key))'),
            ('updates/benefits', 'pos.withdraw_benefit_page(db, minimums, slot, payments,'),
            ('updates', 'finished.awaiting_discovery_poll(db)'),
            ('updates/rooms_tests/continuation', 'prefix(&mut s, 20)'),
            ('updates/calls_tests/pages', 'assert!(chunk.call_rebuild_more())'),
            ('updates/publications_tests/recovery', '.withdraw_publications(pos, &pass, &[daily(t, 2)])'),
            ('updates', 'if publications::more_due(self, pass).await?'),
            ('updates/message_access_tests', 'mod selectors;'),
            ('updates/message_access_tests/selectors', 'assert_eq!(stored(), fresh)'),
            ('updates/incremental_tests', 'assert!(reopened.upsert_chat(OWNER, &stale).is_err())'),
            ('updates/incremental_tests', 'held.send(caught_up(b"late"))'),
            ('updates/foreground_traffic/offline', 'offline(Some(Original), Removed)'),
            ('updates/foreground_traffic/offline', 'assert!(!peer.calls.contains(&LIST_UPDATES))'),
            ('updates/threads', 'pos.deny_thread_read(db, &key, id, current)'),
            ('updates/thread_lists_tests', 'unread(calls, GET_UNREAD_MENTIONS, 10, 30, vec![])'),
            ('updates/engagement_tests', 'mod recipient;'),
            ('updates/engagement_recipient_tests', 'assert_eq!(poll.poll.is_none(), id == 2)'),
            ('updates/engagement_recipient_tests', 'drop(worker);'),
            ('updates/thread_scratch_tests', 'assert_private(&f, 0)'),
            ('updates/settlement/delivery_tests', 'assert_eq!(done.state, S::Accepted)'),
            ('updates/calls_tests/recovery', 'call_reads(&mut server)'),
            ('updates/configuration', 'calls::rebuild(self, &pass, pos)'),
            ('updates', 'calls::continue_build(self, pass, pos, dialogs)'),
            ('updates', 'rooms::continue_build(self, pass, next, dialogs)'),
            ('updates/configuration', 'rooms::rebuild(self, &pass, pos)'),
            ('updates/configuration', 'bots::rebuild(self, &pass, pos)'),
            ('updates/configuration', 'crate::sending::direct::bots::current(g, v)'),
            ('updates/rooms', 'pos.withhold_room_list(id, scope)'),
            ('updates/rooms', 'permission_scope(s.room, id) != s.scope'),
            ('updates/rooms_tests/recovery', 'assert_eq!(get(8, rooms::permission_scope(8, 111)).await, None)'),
            ('updates/bots', 'keys.recover(key, sealed, user)'),
            ('updates/bots_tests', 'write_consent(&client, &mut server)'),
            ('updates', 'publications::rebuild(self, pass, pos)'),
            ('updates', 'pos.requires_dialog_repair(db)?'),
            ('updates/representations_tests/pins', 'deny(server.request(GET_STICKER_ASSETS, query()).await)'),
            ('updates/publications_tests/recovery', 'assert_eq!(likes, rebuild)'),
            ('updates/representations_tests/qualification', 'for version in [1, u64::MAX]'),
            ('updates/representations/pins', 'Some(pin.context)'),
            ('updates/benefits_tests/payments', 'assert_eq!(step.is_ok(), invoice == "original")'),
            ('chats/remote/tests', 'mod channel_history;'), ('chats/remote/tests', 'mod activity;'),
            ('chats/mutations/channel_tests', 'mod repair;'),
            ('chats/activity', 'current.for_message_repair() != *proof'), ('chats/activity', 'project(&state, scope).0 == *snapshot'),
            ('chats/activity', 'self.0.is_current(snapshot, State::online)'), ('chats/activity', 'self.0.is_current(snapshot, State::activities)'),
            ('updates/activity_tests', 'assert!(!actors.is_current(&held))'), ('updates/activity_tests', 'assert!(!counts.is_current(&wrong))'),
            ('chats/activity/state', 'state.actor_floors.insert(key.clone(), expires)'),
            ('chats/activity/state', 'state.sample_floors.insert(key.clone(), now)'),
            ('updates', 'self.applied.exact.push(selector)'),
            ('updates/message_delivery_tests', 'assert_eq!(edits.load(Ordering::SeqCst), 1)'),
            ('updates', 'pos.withdraw_messages(db, &removals,'),
            ('updates/message_tests', 'assert_eq!(exact.ids(), [8])'),
            ('updates/thread_tests', 'mod activity;'), ('updates', 'TypingChanged(_) | RoomOnlineCountChanged(_) => return Err(invalid())'),
            ('updates/activity_tests', 'Change::TypingChanged(typing(None))'),
            ('updates/activity_tests', 'Change::RoomOnlineCountChanged(online(Room::ChatId(7), 3))'),
            ('updates/activity_tests', 'f.step(vec![change.clone()], async |_| {}).await.is_err()'),
            ('updates/activity_tests', 'f.checkpoint(b"cut").await'), ('updates/activity_tests', 'Fixture::open(dir, 42)'),
            ('updates/activity_tests', 'tinkle_sdk_schema::sync::DIALOG_UPDATE_URL.to_owned()'),
            ('updates/activity_tests', 'value: value.encode_to_vec()'), ('updates/activity_tests', 'payload(name, value)'),
            ('client', '!admit_activity && crate::chats::LiveActivity::discloses(&update)'),
            ('chats/activity/state', 't.action() != p::TypingAction::Cancel'), ('updates/activity_tests', 'assert_eq!(sample.count, 2)'),
            ('updates/activity_tests', 'assert!(SystemTime::now() >= deadline)'), ('updates/activity_tests', 'assert_eq!(zero.count, 0)'),
            ('client', '.live_activity(&pump_generation, &update)'), ('chats/activity/state', 'r.target == scope.room()'),
            ('chats/activity/state', 'a.expires > now'), ('chats/activity/state', '!live && state.ticket(key) != ticket'),
            ('updates', 'mod own_dialog_tests;'), ('updates/thread_tests', 'mod lists;'),
            ('updates', 'mod configuration_tests;'), ('updates', 'mod settlement_tests;'),
            ('updates', 'self.discover_unread(pass, &scope, after, dialogs)'),
            ('updates', 'barrier.filter(|_| !partial && !rescan && pos.pending() == Pending::None)'),
            ('updates/configuration', 'self.manager.action_hint_revision() == self.actions'),
            ('updates/configuration', 'profile.withdrawals.settled()'),
            ('updates/configuration', 'client.session_state.review_current(g, n)'),
            ('updates/configuration_tests', 'mod barrier;'),
            ('updates/configuration_barrier_tests', 'assert_ne!(status, Status::CaughtUp)'),
            ('updates/configuration', 'profile.current(n)'), ('updates/configuration', 'g.account_updates.current(self.account)'),
            ('updates/configuration', 'pause.wait()'), ('updates', 'b.current(&owner, &g)'),
            ('updates/configuration_barrier_tests', 'held_account_commit(None).await'),
            ('updates/configuration_barrier_tests', 'assert!(f.client.checkpoint_save.try_lock().is_err())'),
            ('updates/configuration_barrier_tests', 'stale.send(terminal()).unwrap()'),
            ('updates/configuration_barrier_tests', 'plan.polls[count..].iter().all(|after| after == b"filtered")'),
            ('updates/configuration_barrier_tests', 'second.send(Plan::default().answer(&req).unwrap())'),
            ('account_sync', 'demand.completed.store(revision, Ordering::SeqCst)'),
            ('self_profile/local', 'self.refreshed.load(std::sync::atomic::Ordering::Acquire) == revision'),
            ('updates/configuration_barrier_tests', 'manager.mark_action_hint()'),
            ('updates/configuration_barrier_tests', 'assert_eq!(state, 14)'),
            ('updates', 'mod rooms_tests;'), ('updates', 'mod benefits;'),
            ('updates', 'updates.push(decode_entry(raw).unwrap_or_default())'),
            ('updates', 'assert!(decoded.next_state.is_none())'),
            ('updates', 'self.rooms.add(&_hint)?'), ('updates', 'self.calls.add(_hint, &self.principal)?'),
            ('updates', 'CallSignalsAvailable(_) => return Err(invalid()),'),
            ('updates', 'CallConnectionRefreshRequired(_) => return Err(invalid()),'),
            ('updates/bots', '#[path = "bots_tests.rs"]'), ('updates/bots', 'reader.owned().await?'),
            ('updates/bots_tests', 'consent(server, false)'), ('updates/rooms_tests', 'members(7, vec![99])'),
            ('updates/rooms', 'pos.stage_room(id, kind, scope, fact)'), ('updates/stickers', 'rpc::GET_RECENT_STICKERS'),
            ('updates/stickers_tests', 'items(&sql, "favorite"), [(8, 1), (2, 1)]'),
            ('updates/representations_tests', 'assets(&mut server, vec![asset()])'),
            ('updates/representations', 'reads.profile(id, &entries).await?'),
            ('updates/calls_tests', 'for wake in [signal(), refresh()]'), ('updates/calls_tests', 'vec![access(), access()]'),
            ('updates/calls_tests', 'for reopened in [false, true]'), ('updates/calls_tests', 'signal(), refresh(), update(foreign)'),
            ('updates/configuration_tests', 'denied_pair(hint, method).await'),
            ('cloud', 'pos.checkpoint().is_some() && !pos.partial() && pos.demand().config'),
            ('updates/configuration_tests', 'assert!(!retry.has_changed().unwrap())'),
            ('updates/configuration_tests', 'own_dialog_tests::deny(refused.0)'),
            ('updates/configuration_tests', 'for replay in 0..2'),
            ('updates/configuration', 'g.dialogs.revision() == dialogs'),
            ('updates/configuration', 'pos.pending() == Pending::Build && pos.checkpoint().is_none()'),
            ('updates', 'pos.require_discovery(self.cloud_namespace.clone())'),
            ('updates', 'batch.updates.iter().any(requires_independent_withdrawal)'),
            ('updates', 'mod mixed_tests;'), ('updates/mixed_tests', 'assert_eq!(due, 2)'),
            ('updates/mixed_tests', 's.assert_quarantined().await'), ('updates/mixed_tests', 'assert_eq!(clock(), before)'),
            ('updates/calls_tests', 'mixed_reads(&mut server)'), ('updates/calls', 'pos.stage_calls(facts)'),
            ('updates/publications_tests', 'removed(5), removed(4)'), ('updates/publications_tests', 'likes(), likes(), ring(8)'),
            ('updates/publications', 'Fact::Seen(x.daily_id)'), ('updates/benefits', 'revision < floor'),
            ('updates/benefits_tests', 'mixed_reads(&mut server, Some(9))'),
            ('updates', 'mod visual_jobs;'), ('updates', 'mod visual_jobs_tests;'),
            ('updates', 'visual_jobs::valid_wire(raw)'), ('updates', 'self.visual.channel(_hint)?'),
            ('updates', 'page.visual.reconcile(self, pass, pos, &mut page.applied)'),
            ('updates/visual_jobs', '.update_rpc(a::GET_PROFILE_PHOTO_UPDATE, query)'),
            ('updates/visual_jobs', 'status.revision() < self.minimum'),
            ('updates/visual_jobs_tests', 'assert_eq!(status.accepted.unwrap().asset_version, 6)'),
            ('updates/visual_jobs_tests', 'deny(server.request(m::GET_CHAT_PHOTO_UPDATE, chat_query()).await)'),
            ('updates/visual_jobs_tests', 'assert!(!visual_jobs::valid_wire(&raw))'),
            ('updates', 'self.sender.schedule(_hint)?'), ('updates', 'self.sender.status(_hint)?'),
            ('updates/settlement_tests', 'calls.scheduled(vec![], vec![KEY])'),
            ('updates/settlement_tests', 'reorder.accepted.swap(1, 2)'),
            ('updates/own_dialog_tests', 'local(&c).await.dialog, moved'),
            ('updates/own_dialog_tests', 'server.updates(hints())'),
            ('updates/configuration_tests', 'assert_eq!((body, response), (service(303), app()))'),
            ('updates/configuration_tests', 'assert_eq!(r.method, a::GET_SESSIONS)'),
            ('updates/configuration_tests', 'f.send(batch(vec![hint, restricted]), true, false)'),
            ('updates/configuration_tests', 'f.wait(b"cut", 0, Status::Failed).await'),
            ('updates/configuration_tests', 'assert!(!reads.iter().any(|m| m.ends_with("/GetUserInfo")))'),
            ('updates/messages', 'page.repair(key.clone());'), ('updates/threads', 'self.scope(hint.target, root)?.pins'),
            ('updates/threads', '.refresh_message_selectors(page, pos, owner, chats)'),
            ('updates', 'if !page.threads.is_empty() || !page.applied.exact.is_empty()'),
            ('updates/thread_lists_tests', 'hint(&[ROOT]), hint(&[ROOT])'),
            ('updates/thread_lists_tests', 'assert_eq!(f.stored(ROOT), fresh)'),
            ('updates', 'x.message.filter(crate::chats::engagement::valid_engagement)'),
            ('updates', '.filter(crate::chats::engagement::valid_poll_change)'),
            ('updates/engagement_tests', 'reaction_update(reacted(3))'),
            ('updates/engagement_tests', 'poll_update(poll_body(2, true, &[], false))'),
            ('updates/engagement_tests', 'assert!(results.iter().all(|r| r.count == 2 && r.chosen))'),
            ('updates/engagement_tests', 'assert!(poll.options.iter().all(|a| a.correct.is_none()))'),
            ('updates/engagement_tests', 'calls.page(changes).await'),
            ('updates', 'x.draft_dialog_id <= 0'), ('updates/own_dialog_tests', 'reader.update_step(&pass, true)'),
            ('updates/own_dialog_tests', 'assert_eq!(local(&c).await.dialog, old)'),
            ('updates/own_dialog_tests', 'assert_ne!(repaired.basis, basis)'),
            ('updates', 'unread::mentions(key(x.target)?)'), ('updates/unread_tests', 'let update = mention(None)'),
        ]:
            target = sdk / f'src/{file}.rs'
            with self.subTest(file=file, old=old):
                self.assertIn(old, read(target))

                def changed(path):
                    text = read(path)
                    return text.replace(old, f'/* {old} */ other()') if path == target else text

                with patch.object(Path, 'read_text', changed), self.assertRaises(ValueError):
                    coverage['update_rows'](sdk)

    def test_account_recipient_missing_fixtures_dispatch_and_cardinality_fail_closed(self):
        sdk = ROOT / 'crates/tinkle-sdk'
        source = 'crates/tinkle-sdk/src/updates.rs'
        fixture = 'crates/tinkle-sdk/src/updates/account_tests.rs'
        storage = 'crates/tinkle-sdk-storage/src/updates/account_tests.rs'
        worker = 'crates/tinkle-sdk/src/updates/worker_tests.rs'
        denial = 'crates/tinkle-sdk/src/updates/worker_denial_tests.rs'
        changes = [
            (fixture, 'Change::' + name + '(', 'Change::Other(')
            for name in coverage['ACCOUNT_POLICIES']
        ] + [
            (worker, 'Change::' + name + '(', 'Change::Other(')
            for name in coverage['ACCOUNT_POLICIES']
        ] + [
            (source, policy, 'other()') for policy in (
                'work.users.insert(x.user_id);', 'work.contacts = true;', 'work.blocked = true;',
                'work.slots.insert(x.kind as u8);', 'work.slots.extend(x.scopes.iter().map(|s| 6 + *s as u8))',
                'work.slots.insert(10);', 'work.slots.insert(11);', 'work.slots.insert(12);',
            )
        ] + [
            ('crates/tinkle-sdk-storage/src/updates.rs', 'repeated || *next == self.checkpoint', 'repeated || (*partial && *next == self.checkpoint)'),
            (source, 'is_ok_and(|n| n.as_ref() != after)', 'is_ok_and(|n| !partial || n.as_ref() != after)'),
            ('crates/tinkle-sdk-storage/src/updates.rs', 'self.check_discovery(&tx)?;', ''),
            ('crates/tinkle-sdk-storage/src/updates.rs', 'self.check_read_owners(&tx)?;', ''),
            ('crates/tinkle-sdk-storage/src/cloud_config.rs', 'FROM engagement_refresh_v1', 'FROM other'),
            (worker, 'mod denial;', 'mod other;'),
            (denial, 'mod owner;', 'mod other;'),
            ('crates/tinkle-sdk/src/updates/worker_owner_tests.rs', 'user.phone_number = None', 'other()'),
            ('crates/tinkle-sdk/src/self_profile/local.rs', 'raw_code: None', 'raw_code: _'),
            ('crates/tinkle-sdk/src/self_profile/local.rs', 'commit_profile_read(slot, None, current)', 'commit_profile(slot, None)'),
            ('crates/tinkle-sdk-storage/src/updates/account.rs', 'USING(principal,deployment,enrollment,revision)', 'USING(principal)'),
            ('crates/tinkle-sdk-storage/src/self_profile.rs', 'if hidden && tx.execute(', 'if tx.execute('),
            (denial, 'recipient_denied_restart_scope_loss_late_28_owner, Owner', 'removed, Peer'),
            (denial, 'exercise(Selector::$selector)', 'exercise(Selector::Peer)'),
            (denial, 'Self::Sessions => 7', 'Self::Sessions => 6'),
            (denial, 'selector.matches(&req)', 'true'),
            (denial, 'syntra_core::ErrorCode::PermissionDenied as i32', '0'),
            (denial, 'f.client.invalidate_retirement_binding().await', 'other()'),
            (denial, 'assert!(!published_late,', 'assert!(true,'),
            ('crates/tinkle-sdk-storage/src/updates.rs', 'fn partial_cycles_are_rejected_across_scans_and_reopen', 'fn removed'),
            (fixture, 'fn recipient_rpc_page_routes_all_eight_policies_and_mixed_safety_without_production_admission', 'fn removed'),
            (fixture, 'reader.update_step(pass, true)', '/* reader.update_step(pass, true) */ other()'),
            (fixture, 'send.send(reply([hints(), hints()].concat(), b"next"))', 'send.send(reply(vec![], b"next"))'),
            (fixture, '(false, false, vec![], vec![12]),', ''),
            (fixture, 'fn recipient_account_negatives_survive_nonadvancing_partial_before_repair_and_retry', 'fn removed'),
            (fixture, 'fn recipient_account_negatives_survive_quarantine_hydration_race_before_repair_and_retry', 'fn removed'),
            (fixture, 'tx.send((req, reply)).await.unwrap()', 'other()'),
            (source, 'if !valid_account_change(&_account, None)', 'if false'),
            (source, 'account_withdrawal(owner, &batch.updates)', 'other(owner, &batch.updates)'),
            (source, 'page.applied.account = account;', 'page.applied.account = None;'),
            (source, 'wake_account_repair(self, generation, work);', 'other(self, generation, work);'),
            (source, 'mod account_tests;', 'mod other;'),
            (storage, 'fn recipient_account_restart_reset_repair_and_wipe_keep_scopes_and_journals_separate', 'fn removed'),
            (storage, 'fn recipient_account_process_exit_before_commit_recovers_the_prior_atomic_state', 'fn removed'),
            ('crates/tinkle-sdk-storage/src/updates/account.rs', 'mod tests;', 'mod other;'),
            (source, 'if work.slots.contains(&12)', 'if false'),
            (source, 'client.session_state.withdraw_recipient(generation.clone())', 'other()'),
            ('crates/tinkle-sdk/tests/support/account_overflow.rs', 'mod recipient_workers;', 'mod other;'),
            ('crates/tinkle-sdk/src/publication_viewer_tests.rs', 'mod account_overflow;', 'mod other;'),
            (worker, 'fn recipient_initial_cut_and_reset_wait_for_all_actual_account_workers', 'fn removed'),
            (worker, 'fn recipient_all_eight_tags_wait_for_real_replies_and_refence_inflight_hints', 'fn removed'),
            (worker, 'fn recipient_interrupted_restart_reissues_durable_work_without_reseeding', 'fn removed'),
            (worker, 'client.start_committed_sync()', 'client.start_foreground_sync()'),
            (worker, '7 => Domain::Sessions', '7 => Domain::Preferences'),
            (worker, 'assert_eq!(obligations(&db), work)', 'assert!(true)'),
            (worker, 'gate.plan.lock().unwrap().cuts,\n        0,', 'gate.plan.lock().unwrap().cuts,\n        1,'),
            (worker, 'CloudSyncStatus::Failed', 'CloudSyncStatus::CaughtUp'),
            (worker, 'reply.send(None)', 'reply.send(Some(vec![]))'),
        ]
        read = Path.read_text
        for file, old, new in changes:
            with self.subTest(file=file, old=old):
                self.assertIn(old, read(ROOT / file))

                def changed(path):
                    text = read(path)
                    return text.replace(old, new) if path.resolve() == ROOT / file else text

                with patch.object(Path, 'read_text', changed), self.assertRaises(ValueError):
                    coverage['update_rows'](sdk)

        # The source audit follows the read decoder's current method/cardinality declaration.
        path = ROOT / 'crates/tinkle-sdk/src/preferences.rs'
        old = 'rpc::GET_NOTIFICATION_SETTINGS | rpc::RESET_NOTIFICATION_SETTINGS'
        self.assertIn(old, read(path))
        declaration = old + '\n    ) {\n        3'
        self.assertIn(declaration, read(path))
        for old, new in ((old, 'rpc::GET_PRIVACY | rpc::RESET_NOTIFICATION_SETTINGS'),
                         (old, old + ' | rpc::SET_PRIVACY'),
                         (declaration, declaration.removesuffix('3') + '2')):
            with self.subTest(cardinality=new):
                def changed_decoder(file):
                    text = read(file)
                    return text.replace(old, new) if file == path else text

                with patch.object(Path, 'read_text', changed_decoder), self.assertRaises(ValueError):
                    check()

    def test_historical_baseline_comments_are_not_target_facts(self):
        read = Path.read_text
        source = ROOT / 'crates/tinkle-sdk/src/updates.rs'
        fixture = ROOT / 'crates/tinkle-sdk/src/updates/account_tests.rs'

        def historical(path):
            text = read(path)
            if path == source:
                text = text.replace('match change {', 'match change {\n'
                                    '            // Historical baseline: 9 test-only, 55 unsupported.\n'
                                    '            // UserChanged(_) => return Err(invalid()),\n')
            if path == fixture:
                text = text.replace('fn hints() -> Vec<p::Update> {', 'fn hints() -> Vec<p::Update> {\n'
                                    '    /* Historical baseline: Change::Other(p::Other {}), */')
            return text

        with patch.object(Path, 'read_text', historical):
            self.assertEqual(check(), self.ledger)

    def test_invalid_claims(self):
        claims = coverage["TYPED"]
        for key, test in [("Contacts/GetSaved", coverage["CONTACT"]),
                          ("Contacts/Unknown", coverage["CONTACT"]),
                          ("Contacts/AddContact", coverage["CONTACT"]),
                          ("Contacts/AddContact", coverage["DISPATCH"]),
                          ("Auth/SignInBot", coverage["DENIAL"])]:
            with self.subTest(key=key, test=test):
                claims.append((key, "contact_reads::load_contacts", test))
                try:
                    with self.assertRaises(ValueError):
                        check()
                finally:
                    claims.pop()

    def test_missing_or_duplicate_update_claim(self):
        for names in ("", "MessageAccepted MessageAccepted"):
            with patch.dict(coverage["UPDATES"], receipt=names), self.assertRaises(ValueError):
                check()
        tests = coverage["UPDATE_TESTS"]
        for name in ("ContactsChanged", "MessageAdded", "PollChanged", "WorkforceUserInfoChanged"):
            tests.append((name, coverage["SYNC"]))
            try:
                with self.assertRaises(ValueError):
                    check()
            finally:
                tests.pop()
