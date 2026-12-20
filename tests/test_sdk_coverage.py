"""Check the working tree and simulate drift without touching any SDK files."""

from collections import Counter
from pathlib import Path
import runpy
import unittest
from unittest.mock import patch

ROOT = Path(__file__).resolve().parents[1]
coverage = runpy.run_path(str(ROOT / "scripts/sdk-coverage.py"))
check = coverage["check"]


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
                         {"typed-hints": 131, "call-hint": 1, "send-dialog-hint": 3, "open": 10, "no-field": 140})
        self.assertEqual(Counter(r["route"] for r in bearing if "typed_extractor" in r),
                          {"Unary": 87, "Facade": 41, "Durable": 6, "Managed": 3})
        self.assertEqual(Counter(r['response_owner'] for r in bearing if r['response_handling'] == 'typed-hints'),
                         {'service_catalog::invoke_with_updates': 87, 'service_catalog::invoke': 41,
                          'service_catalog::session_command': 3})
        direct = rows["/tinkle.v1.AccountService/SetProfilePhoto"]
        self.assertEqual((direct["typed_extractor"], direct["response_handling"]),
                         ("services::typed_methods!", "open"))
        for path, row in rows.items():
            self.assertEqual(row["response_updates"], row["response_handling"] != "no-field", path)
            self.assertEqual("response_owner" in row,
                             row["response_handling"] in ("typed-hints", "call-hint", "send-dialog-hint"), path)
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
        self.assertEqual(self.ledger['rpcs']['/tinkle.v1.AccountService/RegisterPush']['application'], 'open')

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
                         {"Unary": 164, "Managed": 27, "Durable": 18, "Facade": 73, "Unavailable": 3})
        self.assertEqual(Counter(row["execution"] for row in rows.values()),
                         {"focused": 128, "dispatch-only": 120, "open": 34, "unavailable": 1, "test-only": 2})
        self.assertEqual(len({row["execution_test"] for row in rows.values() if row["execution"] == "focused"}), 74)
        self.assertEqual(Counter(row["application"] for row in rows.values()),
                         {"focused": 98, "open": 184, "blocked": 3})
        self.assertEqual(len({r['application_test'] for r in rows.values() if r['application'] == 'focused'}), 67)
        self.assertEqual(Counter(r['execution'] for r in rows.values() if r['application'] == 'open'),
                         {'focused': 30, 'dispatch-only': 120, 'open': 34})
        for path, row in rows.items():
            self.assertIn("::", row["route_owner"], path)
            exact = path == '/tinkle.v1.ChannelsService/GetChannelMessages'
            self.assertEqual('unary_denial_test' in row, exact, path)
            self.assertEqual('dispatch_test' in row, row['route'] == 'Unary' and not exact, path)
            self.assertEqual("denial_test" in row, row["route"] == "Unavailable", path)
            for axis in ("execution", "application"):
                focused = row[axis] in ("focused", "test-only", "cache-only")
                self.assertEqual(axis + "_owner" in row, focused, path)
                self.assertEqual(axis + "_test" in row, focused, path)
                self.assertNotIn(row.get(axis + "_test"), (coverage["DISPATCH"], coverage["DENIAL"]))
        for key, owner, execution in [
            ("SocialService/GetDaily", "service_catalog::impl_services!", "dispatch-only"),
            ("MessagesService/ReadThread", "services::typed_methods!", "focused"),
            ("AuthService/SignInBot", "client::call_initialized", "unavailable"),
            ("UpdatesService/ListUpdates", "client::call_initialized", "test-only"),
            ("AuthService/ActivateEnrollment", "enrollment::activate_persisted", "focused"),
            ("FilesService/UploadPart", "services::upload_part", "focused"),
            ("MessagesService/CancelSend", "actions::run_action", "focused"),
        ]:
            row = rows["/tinkle.v1." + key]
            self.assertEqual((row["route_owner"], row["execution"]), (owner, execution), key)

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
        self.assertEqual(rows["/tinkle.v1.AuthService/SignInBot"]["application"], "blocked")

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
        self.assertEqual(Counter(r["evidence"] for r in updates.values()), {"test-only": 26, "source-only": 52})
        self.assertEqual(Counter(r['recipient'] for r in updates.values()),
                         {'receipt': 1, 'quarantine': 1, 'project': 5, 'reread': 22,
                          'ephemeral-reject': 2, 'unsupported': 47})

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
        self.assertEqual(ledger["recipient_updates"]["GroupCallChanged"]["recipient"], "unsupported")
        self.assertEqual(rows["/tinkle.v1.CallsService/LeaveGroupCall"]["execution"], "dispatch-only")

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
            self.assertNotIn("response_test", row)
        self.assertEqual(rows["/tinkle.v1.AccountService/CancelProfilePhotoUpdate"]["response_handling"], "open")
        self.assertEqual(rows["/tinkle.v1.MessagesService/SendAlbum"]["response_handling"], "send-dialog-hint")
        post = rows["/tinkle.v1.SocialService/PublishPost"]
        self.assertEqual(post["application_owner"], "publications::publication")
        self.assertNotEqual(post["route_owner"], post["application_owner"])
        end = rows["/tinkle.v1.CallsService/EndCall"]
        self.assertEqual((end["response_test"], end["execution"], end["application"]),
                         (coverage["CALL"], "dispatch-only", "open"))
        self.assertEqual(ledger["publication_viewer"]["scope"], "live invalidation only")
        self.assertEqual(len(ledger['publication_viewer']['tests']), 4)
        self.assertEqual(rows["/tinkle.v1.SocialService/GetDaily"]["execution"], "dispatch-only")
        self.assertEqual(ledger["recipient_updates"]["DailyRemoved"]["recipient"], "unsupported")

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
        self.assertEqual(rpcs['/tinkle.v1.MessagesService/GetDialogs']['push_test'], coverage['TOKEN'])
        self.assertEqual(rpcs['/tinkle.v1.MessagesService/GetHistory']['repair_owner'], 'cloud::cloud_history')
        for method in ("GetUpdateState", "ListUpdates"):
            row = rpcs[f"/tinkle.v1.UpdatesService/{method}"]
            self.assertEqual((row["route"], row["execution"], row["application"]),
                             ("Unavailable", "test-only", "blocked"))
        self.assertEqual(rpcs["/tinkle.v1.AuthService/SignInBot"]["execution"], "unavailable")
        updates = ledger["recipient_updates"]
        self.assertEqual(len(updates), 78)
        self.assertEqual(updates["MessageAccepted"]["evidence"], "test-only")
        self.assertEqual(updates["ContactsChanged"]["recipient"], "reread")
        self.assertEqual(updates["DialogChanged"]["evidence"], "source-only")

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
            ("service_catalog.rs", "methods::callsservice::END_GROUP_CALL,", "methods::callsservice::END_CALL,"),
            ("client.rs", "helpservice::ACCEPT_TERMS_OF_SERVICE", "helpservice::OTHER"),
            ("services.rs", "body.target == req.target", "true"),
            ("client.rs", "check(result.is_ok())?", "check(false)?"),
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
            ("restricted.rs", "calls.apply(&reply.updates, epoch, source)", "other()"),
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
            ("actions.rs", '"EditChatPhoto",', '"EditPhoto",'),
            ("response_updates.rs", "m::SEND_MEDIA =>", "m::OTHER =>"),
            ("enrollment.rs", '"/tinkle.v1.AuthService/ActivateEnrollment"', '"other"'),
            ("enrollment_integration.rs", "client.auth().resume_enrollment(", "client.auth().other("),
            ("files_integration.rs", "assert!(aborted.aborted);", "// assert!(aborted.aborted);"),
            ("domain_actions.rs", "cancel_owner!(cancel_chat_photo_update,", "cancel_owner!(other,"),
            ("domain_actions.rs", "c.selector == payload", "true"),
            ("publications.rs", "Kind::Post => socialservice::PUBLISH_POST", "Kind::Post => other"),
            ("publications.rs", "rows[0], rows[1]", "rows[1], rows[1]"),
            ("publication_viewer.rs", "fn watch_publication_invalidation(", "fn removed("),
            ('publication_viewer.rs', 'id > 0 && revision > 0', 'id > 0'),
            ('publication_viewer.rs', 'any.value.clear();', 'let _ = ();'),
            ('publication_viewer.rs', '.map_or(Some(Invalidation::All), invalidation)', '.and_then(invalidation)'),
            ('publication_viewer_tests.rs', 'malformed("DailyRemoved")', 'malformed("Other")'),
            ('publication_viewer_tests.rs', 'assert!(poll!(&mut daily).is_ready())', 'assert!(true)'),
            ("service_catalog.rs", "response.updates.len(), 3", "true, true"),
            ("service_catalog.rs", "mod publications;", "mod other;"),
            ("files_integration.rs", "#[tokio::test]", "#[ignore]\n#[tokio::test]"),
            ("updates.rs", "ContactsChanged(_)", "OtherChanged(_)"),
            ("updates.rs", "BoostStatusChanged(_)", "BoostStatusChanged(_) | Extra(_)"),
            ("updates.rs", "BoostStatusChanged(_)", "_"),
            ("updates.rs", "1..=78", "1..=77"),
            ("cloud.rs", "#[cfg(test)]", ""),
            ("cloud.rs", "start_cloud(Mode::Scan)", "start_cloud(Mode::Committed)"),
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

    def test_channel_and_activity_drift(self):
        read = Path.read_text
        for file, old in [
            ('chats/remote', '#[cfg(test)]\nmod fixture;'), ('thread_messages', '#[cfg(test)]\nmod fixture;'),
            ('chats/chat', '#[cfg(test)]\nimpl MessageThread'), ('updates/engagement_tests', 'mod repair;'),
            ('updates/engagement', 'self.update_rpc(GET_MESSAGES, &request)'),
            ('updates/engagement_repair_tests', 'assert_eq!(chat.local_reactions(1).await.unwrap().results.unwrap().len(), 3)'),
            ('updates/unread_tests', 'list_page(&mut f.calls, DM, None, listed(DM))'),
            ('chats/unread', 'state.read_inbox_max_id = summary.inbox'),
            ('../tests/chat_pages', 'assert_eq!(snapshot.revision, initial.revision)'),
            ('../tests/chat_pages', 'c.load_history_page(req)'), ('mobile_push', 'client.load_dialogs_network_only(scan.request(100))'),
            ('cloud', '.history_users(p::GetHistoryRequest'), ('chats/remote/tests', 'worker.cloud_history(&pass, &work, 0)'),
            ('cloud', 'self.wait_foreground_sync() => continue'), ('cloud', '.for_application_scope(epoch, revision)'),
            ('service_catalog', 'response_entries!($resp,_r)'), ('service_catalog', 'Cow::Borrowed(updates(r))'),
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
            ('services', 'call_with_withdrawals(client, method, req, timeout_ms, &mut Vec::new())'),
            ('services', 'mutation_response::channel_negatives(method, &out)'),
            ('service_catalog', 'call_with_withdrawals(&caller, path, req, 30_000, &mut negatives)'),
            ('service_catalog', 'generation.activity.withdraw(&negatives)'),
            ('service_catalog/mutation_response', 'frames.truncate(outer)'),
            ('service_catalog/mutation_response', 'affected.filter(|_| singular == 1)'),
            ('chats/mutations', 'call_with_withdrawals(&caller, method, request, 30_000, &mut updates)'),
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
        ]:
            target = (ROOT / f'crates/tinkle-sdk/src/{file}.rs').resolve()
            with self.subTest(file=file, old=old):
                self.assertIn(old, read(target))

                def changed(path):
                    text = read(path)
                    return text.replace(old, f'/* {old} */ other()') if path == target else text

                with patch.object(Path, 'read_text', changed), self.assertRaises(ValueError):
                    check()

    def test_chat_recipient_drift(self):
        sdk = ROOT / 'crates/tinkle-sdk'
        read = Path.read_text
        for file, old in [
            ('chats/remote/tests', 'mod channel_history;'), ('chats/remote/tests', 'mod activity;'),
            ('chats/mutations/channel_tests', 'mod repair;'),
            ('chats/activity', 'current.for_message_repair() != *proof'), ('chats/activity', 'project(&state, scope).0 == *snapshot'),
            ('chats/activity', 'self.0.is_current(snapshot, State::online)'), ('chats/activity', 'self.0.is_current(snapshot, State::activities)'),
            ('updates/activity_tests', 'assert!(!actors.is_current(&held))'), ('updates/activity_tests', 'assert!(!counts.is_current(&wrong))'),
            ('chats/activity/state', 'state.actor_floors.insert(key.clone(), expires)'),
            ('chats/activity/state', 'state.sample_floors.insert(key.clone(), now)'),
            ('updates', 'self.applied.exact.push((target.clone(), x.message_id))'),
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
            ('updates/threads', 'page.repair(target);'), ('updates/threads', 'self.scope(hint.target, root)?.pins'),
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
            (fixture, 'fn recipient_rpc_page_routes_all_eight_policies_and_mixed_safety_without_production_admission', 'fn removed'),
            (fixture, 'reader.update_step(pass, true)', '/* reader.update_step(pass, true) */ other()'),
            (fixture, 'send.send(reply([hints(), hints()].concat(), b"next"))', 'send.send(reply(vec![], b"next"))'),
            (fixture, '(false, false, vec![], vec![12]),', ''),
            (fixture, 'fn recipient_account_negatives_survive_nonadvancing_partial_before_repair_and_retry', 'fn removed'),
            (fixture, 'fn recipient_account_negatives_survive_quarantine_hydration_race_before_repair_and_retry', 'fn removed'),
            (fixture, 'tx.send((req, reply)).await.unwrap()', 'other()'),
            (source, '#[cfg(not(test))]\n                return Err(invalid());', ''),
            (source, 'account_withdrawal(owner, &batch.updates)', 'other(owner, &batch.updates)'),
            (source, 'page.applied.account = account;', 'page.applied.account = None;'),
            (source, 'wake_account_repair(self, generation, work);', 'other(self, generation, work);'),
            (source, 'mod account_tests;', 'mod other;'),
            (storage, 'fn recipient_account_restart_reset_repair_and_wipe_keep_scopes_and_journals_separate', 'fn removed'),
            (storage, 'fn recipient_account_process_exit_before_commit_recovers_the_prior_atomic_state', 'fn removed'),
            ('crates/tinkle-sdk-storage/src/updates/account.rs', 'mod tests;', 'mod other;'),
            (source, 'if work.slots.contains(&12)', 'if false'),
            (source, 'client.session_state.dirty(Some(generation.clone()))', 'other()'),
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
        for name in ("ContactsChanged", "MessageAdded", "PollChanged"):
            tests.append((name, coverage["SYNC"]))
            try:
                with self.assertRaises(ValueError):
                    check()
            finally:
                tests.pop()
