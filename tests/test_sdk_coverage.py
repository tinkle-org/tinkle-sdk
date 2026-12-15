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
                         {"typed-hints": 128, "call-hint": 1, "send-dialog-hint": 3, "open": 13, "no-field": 140})
        self.assertEqual(Counter(r["route"] for r in bearing if "typed_extractor" in r),
                         {"Unary": 87, "Facade": 41, "Durable": 6})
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
                         {"focused": 96, "dispatch-only": 133, "open": 53, "unavailable": 1, "test-only": 2})
        self.assertEqual(len({row["execution_test"] for row in rows.values() if row["execution"] == "focused"}), 53)
        self.assertEqual(Counter(row["application"] for row in rows.values()),
                         {"focused": 54, "open": 228, "blocked": 3})
        for path, row in rows.items():
            self.assertIn("::", row["route_owner"], path)
            self.assertEqual("dispatch_test" in row, row["route"] == "Unary", path)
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
        self.assertEqual(Counter(r["evidence"] for r in updates.values()), {"test-only": 9, "source-only": 69})
        self.assertEqual(sum(r["recipient"] == "unsupported" for r in updates.values()), 55)
        self.assertEqual(updates["MessageReactionsChanged"]["evidence"], "source-only")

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
        self.assertEqual(setter["response_owner"], "service_catalog::invoke")
        self.assertEqual(ledger["recipient_updates"]["ContentSettingsChanged"]["recipient"], "unsupported")

    def test_focused_fixtures_do_not_grant_response_or_recipient_coverage(self):
        ledger = self.ledger
        rows = ledger["rpcs"]
        sign_in = rows["/tinkle.v1.AuthService/SignIn"]
        self.assertEqual(sign_in["application_owner"], "enrollment::verify_sign_in")
        self.assertEqual(sign_in["application_scope"], "human-conditional-store")
        self.assertEqual(len(sign_in["supporting_tests"]), 4)
        self.assertEqual(rows["/tinkle.v1.AuthService/ActivateEnrollment"]["application"], "open")
        for key, anchor in [("AuthService/SignIn", "INSTALL"), ("FilesService/AbortUpload", "FILE"),
                            ("AccountService/CancelProfilePhotoUpdate", "OWNERS"),
                            ("MessagesService/CancelSend", "SELECTOR"), ("SocialService/PublishDaily", "PUBLICATION")]:
            row = rows["/tinkle.v1." + key]
            self.assertEqual(row["execution_test"], coverage[anchor])
            self.assertNotIn("response_test", row)
        self.assertEqual(rows["/tinkle.v1.AccountService/ConfirmSession"]["response_handling"], "open")
        self.assertEqual(rows["/tinkle.v1.MessagesService/SendAlbum"]["response_handling"], "send-dialog-hint")
        post = rows["/tinkle.v1.SocialService/PublishPost"]
        self.assertEqual(post["application_owner"], "publications::publication")
        self.assertNotEqual(post["route_owner"], post["application_owner"])
        end = rows["/tinkle.v1.CallsService/EndCall"]
        self.assertEqual((end["response_test"], end["execution"], end["application"]),
                         (coverage["CALL"], "dispatch-only", "open"))
        self.assertEqual(ledger["publication_viewer"]["scope"], "live invalidation only")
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
        for method in ("GetDialogs", "GetHistory", "GetMessages"):
            row = rpcs[f"/tinkle.v1.MessagesService/{method}"]
            self.assertEqual(row["application"], "focused")
            self.assertEqual(row["application_scope"], "active-remote-chat")
            if method != 'GetMessages':
                self.assertEqual(row['local_snapshot']['test'], coverage['SNAPSHOT'])
            self.assertNotEqual(row["execution_test"], row["application_test"])
        for method in ("GetUpdateState", "ListUpdates"):
            row = rpcs[f"/tinkle.v1.UpdatesService/{method}"]
            self.assertEqual((row["route"], row["execution"], row["application"]),
                             ("Unavailable", "test-only", "blocked"))
        self.assertEqual(rpcs["/tinkle.v1.AuthService/SignInBot"]["execution"], "unavailable")
        updates = ledger["recipient_updates"]
        self.assertEqual(len(updates), 78)
        self.assertEqual(updates["MessageAccepted"]["evidence"], "test-only")
        self.assertEqual(updates["ContactsChanged"]["recipient"], "unsupported")
        self.assertEqual(updates["PollChanged"]["evidence"], "source-only")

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
        self.assertEqual(ledger["recipient_updates"]["ContactsChanged"]["recipient"], "unsupported")

    def test_thread_and_contact_commands_do_not_imply_replay(self):
        ledger = self.ledger
        rpcs = ledger["rpcs"]
        for path, owner in [("MessagesService/ListThreadMessages", "thread_messages::load_thread_messages"),
                            ("ContactsService/Block", "contact_reads::block_user"),
                            ("ContactsService/Unblock", "contact_reads::unblock_user")]:
            row = rpcs["/tinkle.v1." + path]
            self.assertEqual((row["execution"], row["application"]), ("focused", "focused"))
            self.assertEqual(row["application_owner"], owner)
            self.assertTrue(row["supporting_tests"])
        for method in ('ReadThread', 'ReadMentions', 'ReadReactions'):
            self.assertEqual(rpcs['/tinkle.v1.MessagesService/' + method]['application_owner'],
                             'own_dialog::own_dialog_command')
        for name in ("ThreadChanged", "ReadStateChanged"):
            row = ledger["recipient_updates"][name]
            self.assertEqual((row["recipient"], row["evidence"]), ("reread", "test-only"))
        self.assertEqual(ledger["recipient_updates"]["PeerBlockChanged"]["recipient"], "unsupported")

    def test_cache_observation_and_recovery_are_separate(self):
        ledger = self.ledger
        revisions = ledger["chat_revisions"]
        self.assertEqual(revisions["application"], "cache-only")
        self.assertEqual(revisions["owner"], "views/revisions::subscribe_chat_revisions")
        self.assertTrue(revisions["tests"])
        access = ledger["recipient_updates"]["ConversationAccessChanged"]
        self.assertEqual((access["recipient"], access["evidence"]), ("quarantine", "test-only"))
        self.assertEqual(len(access["storage_tests"]), 2)

    def test_secondary_readers_preserve_primary_scope(self):
        rows = self.ledger["rpcs"]
        self.assertEqual(rows["/tinkle.v1.UsersService/GetUsers"]["application_owner"], "contact_reads/users::load_users")
        for path, primary, secondary, scope in [
            ("UsersService/GetUserComplete", "self_profile::get_self_profile", "contact_reads/users::load_user_profile", "focused"),
            ("MessagesService/ListThreadMessages", "thread_messages::load_thread_messages", "views/chat::load_messages", "focused"),
            ("MessagesService/GetDialogs", "views/remote::load_chats", "views/chat::local_chats", "cache-only"),
            ("MessagesService/GetHistory", "views/remote::load_messages", "views/chat::local_messages", "cache-only"),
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
            ('community.rs', 'req.payload == original.1', 'true'),
            ('direct_calls.rs', 'assert!(!lane.caller())', 'assert!(true)'),
            ('group_management.rs', 'confirm(command(2))', 'other()'),
            ("client.rs", "scan.advance(&resp)?", "false"),
            ("attachment_composer.rs", "sequence.push(SAVE_RECENT_STICKER)", "other()"),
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
            def changed(path):
                text = read(path)
                return text.replace(old, new) if path.name == file else text

            with self.subTest(file=file, old=old), patch.object(Path, "read_text", changed):
                with self.assertRaises(ValueError):
                    check()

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
