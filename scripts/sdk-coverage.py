"""Offline Rust SDK evidence ledger. See docs/sdk-coverage.md for claim limits."""

import argparse
from collections import Counter
import hashlib
import json
from pathlib import Path
import re
import tomllib

ROOT = Path(__file__).resolve().parents[1]
PACKAGE = "tinkle-org_schema_community_neoeinstein-prost"
VERSION = "0.5.0-20261201080057-95f17503ad84.2"
CHECKSUM = "404a0f3718ace9f020faeb4196590e4bcd1775bb793bf755d214c8d1fb107472"
CATALOG = "81bd1a91bbb165125daf2075e495ca407f0228cac88fbbca830e15ac52c62ab7"

# Family/method, Rust operation or internal trigger, focused Rust test.
CONTACT = "tests/contact_reads.rs::independent_reads_preserve_contact_details_and_blocked_page_order"
COMMAND = "tests/contact_reads.rs::commands_send_only_the_user_target_once_and_accept_optional_matching_changes"
UNCERTAIN = "tests/contact_reads.rs::malformed_missing_duplicate_or_contradictory_confirmations_are_uncertain"
THREAD = "src/thread_messages/tests.rs::one_scoped_page_preserves_source_order_optional_markers_and_opaque_ids"
CONFIG = "tests/support/cloud_config.rs::startup_hint_ttl_and_reconnect_use_only_the_current_owners_durable_body"
CHAT = "tests/chat_pages.rs::history_and_dialog_return_stored_winners_in_chat_pages"
SNAPSHOT = "src/chats/snapshots/tests.rs::offline_snapshots_join_only_exact_visible_heads_and_preserve_order"
SYNC = "src/cloud_bootstrap.rs::encrypted_manual_admission_resume_and_hintless_reconnect"
MIXED = "src/cloud_bootstrap.rs::failed_target_does_not_starve_polling_or_mixed_page_quarantine"
DISPATCH = "tests/service_catalog.rs::named_unaries_cross_returning_once_each"
DENIAL = "tests/service_catalog.rs::raw_retired_and_unimplemented_routes_are_rejected_before_transport"
CHANNEL = 'src/chats/mutations/channel_tests.rs::'
CHANNEL_REPAIR = 'src/chats/mutations/channel_repair_tests.rs::'
ACTIVITY_SEND = 'src/chats/activity/send_tests.rs::'
ACTIVITY = 'src/updates/activity_tests.rs::'

ENROLL = "tests/enrollment_integration.rs::"
INSTALL = ENROLL + "secure_persistence_precedes_bootstrap_activation_and_fresh_returning"
SESSIONS = ENROLL + "account_sessions_list_and_revoke_use_the_published_contract"
REVIEW = "src/session_review_tests.rs::"
ACCOUNT_STATE = "tests/support/account_state.rs::"
WRITERS = "tests/support/preference_writers.rs::"
IDENTITY = "tests/identity.rs::"
RENEW = "tests/native_liveness.rs::exact_monotonic_sequences_initialize_once_and_renew_once"
TOKEN = "tests/support/mobile_push.rs::mobile_push_cold_receipt_requires_live_access_and_unchanged_consent"
FILE = "tests/files_integration.rs::files_chunked_upload_download_happy_path"
PUBLICATION = "tests/support/publications.rs::publication_loss_reopen_inspect_explicit_retry_and_receipt"
COMMUNITY = "tests/support/community.rs::community_scope_change_late_ack_and_exact_reopen"
DIALOG = "tests/support/own_dialog.rs::own_dialog_uses_original_revision_and_never_replays_an_orphan"
ATTACH = "tests/support/attachment_sends.rs::"
STICKER = ATTACH + "sticker_lost_reply_reopens_without_lookup_or_resend"
SELECTOR = ATTACH + "selector_only_rejects_reordered_receipts_and_accepts_withheld_cancel_decision"
RECOVERY = "tests/domain_actions.rs::lost_album_and_single_send_recover_current_bodies_and_all_ordered_receipts"
OWNERS = "tests/domain_actions.rs::all_photo_and_asset_owners_persist_original_keys_and_cancel_claimed_work"
ACTION_HINTS = "tests/domain_actions.rs::status_pushes_redemand_inflight_reads_and_restart_skips_settled_actions"
CALL = "tests/service_catalog.rs::encrypted_call_push_and_response_share_one_scoped_inbox"
PAIRED_ROOM = "examples/support/paired_room_probe.rs::paired_room_encrypted_end_and_lost_reply_notify_the_original_participant"
CONTACT_TESTS = "tests/contact_reads.rs::"
SAVED_WRITES = "saved_contacts_delete_by_phone_and_clear_use_distinct_single_requests"
# Wire method, Client method, reply decoder, fixture, arguments, result checks.
CONTACT_WRITES = [
    ("ImportContacts", "import_contacts", "import",
     "import_contacts_preserves_unresolved_and_retry_entries_without_replay", "42, entries.clone()",
     '[("003", 0), ("001", i64::MAX)]', "assert_eq!(retry_contacts.len(), 1)"),
    ("AddContact", "add_contact", "add",
     "add_contact_sends_both_selectors_once_and_returns_the_resolved_contact", "42, entry.clone()",
     "assert_eq!(contact.user_id, i64::MAX)", "assert_eq!(contact.custom_id, entry.custom_id)"),
    ("DeleteContacts", "delete_contacts", "delete",
     "delete_contacts_preserves_counts_and_explicit_failures_without_replay", "42, ids.clone()",
     "assert_eq!((success, deleted_count), (failures.is_empty(), deleted))", "assert_eq!(failed_custom_ids, failures)"),
    ("DeleteByPhones", "delete_saved_contacts", "saved", SAVED_WRITES, "42, phones.clone()",
     "assert_eq!(deleted, SavedContactsOutcome::Confirmed)"),
    ("ResetSaved", "clear_saved_contacts", "saved", SAVED_WRITES, "42",
     "assert_eq!(cleared, SavedContactsOutcome::Confirmed)"),
]
HOST = "tests/restricted.rs::"
CONTENT = "tests/content_settings.rs::"
PREFERENCE = CONTENT + "reads_fresh_skips_matches_and_toggles_only_sensitive_in_both_directions"
BOT_TESTS = "tests/bot_sessions.rs::"
BOT_SESSIONS = BOT_TESTS + "loads_fresh_ordered_sessions_and_revokes_only_the_selected_session"
REACTION_TESTS = "src/updates/reaction_tests.rs::"
ENGAGEMENT = 'src/updates/engagement_tests.rs::'
REFRESH = 'src/updates/engagement_refresh_tests.rs::'
PARTICIPANTS = 'src/updates/participants_tests.rs::'
UNREAD = 'src/updates/unread_tests.rs::'
PLACEMENT = 'src/updates/own_dialog_tests.rs::'
MUTATIONS = 'src/chats/mutations/tests.rs::'
CONTENT_EDITS = 'src/chats/mutations/content_tests.rs::'
ENGAGEMENT_PAGE = ENGAGEMENT + 'recipient_tags_7_8_and_11_commit_once_preserving_order_and_quiz_privacy'
DRAFT_PAGE = PLACEMENT + 'recipient_draft_changed_17_commits_only_refresh_then_rereads_recreated_source'
CHAT_UNREAD = UNREAD + 'dialog_repair_uses_absolute_counts_and_known_empty_outbox'
RECENTS = REACTION_TESTS + "recent_reactions_changed_coalesces_and_commits_exact_private_order"
HELD_RECENTS = REACTION_TESTS + "recent_reactions_held_reads_reject_wipe_and_generation_loss"
ACCOUNT_TESTS = "src/updates/account_tests.rs::"
WORKER_TESTS = "src/updates/worker_tests.rs::"
ACCOUNT_PAGE = ACCOUNT_TESTS + "recipient_rpc_page_routes_all_eight_policies_and_mixed_safety_without_production_admission"
# Negative projections and read obligations only, not replayed account values.
ACCOUNT_POLICIES = {
    "UserChanged": "work.users.insert(x.user_id)",
    "ContactsChanged": "work.contacts=true;work.all_users=true;",
    "PeerBlockChanged": "work.blocked=true;work.users.insert(x.user_id)",
    "PrivacyChanged": "work.slots.insert(x.kindasu8)",
    "NotificationSettingsChanged": "work.slots.extend(x.scopes.iter().map(|s|6+*sasu8))",
    "ContentSettingsChanged": "work.slots.insert(10)",
    "ProfilePhotosChanged": "work.slots.insert(11)",
    "SessionChanged": "work.slots.insert(12)",
}

# Extra fixture markers are scoped to the named test. Internal triggers need not
# share the wire method's name. A protocol-facing fixture earns execution only.
EXECUTION = [
    ("Messages/GetDialogs", "client::load_dialogs", CHAT, 'ends_with("/GetDialogs")'),
    ("Messages/GetHistory", "client::load_history", CHAT, 'ends_with("/GetHistory")'),
    ("Messages/GetMessages", "client::get_messages", "tests/client_integration.rs::get_messages_chunks_to_100", ".get_messages("),
    ("Messages/ListMessageChanges", "client::list_message_changes", "tests/client_integration.rs::list_message_changes_validates_pages", ".list_message_changes("),
    ("Auth/SendCode", "services::send_code", INSTALL, "response.verification_id,", '"send-code"'),
    ("Auth/SignIn", "services::sign_in", INSTALL, "DeviceEnrollmentState::Staged", '"candidate-durable"'),
    ("Auth/ActivateEnrollment", "services::activate_enrollment", INSTALL,
     '"activation-bootstrap"', '"active-durable"', "active.state, DeviceEnrollmentState::Active", "Mode::Returning"),
    ("Auth/ResumeEnrollment", "services::resume_enrollment",
     ENROLL + "lost_sign_in_result_resumes_after_restart_without_sms_reuse",
     ".load_enrollment_operation(", '.filter(|e| **e == "sign-in")', "restarted.principal()"),
    ("Auth/RotateEnrollment", "services::rotate_enrollment",
     ENROLL + "rotation_retains_old_active_slot_until_acknowledged_install",
     "old.expose_secret(), retained.expose_secret()", "active.enrollment_epoch, 2"),
    ("Auth/GetEnrollmentDisposition", "enrollment::restore_active_enrollment",
     ENROLL + "observer_retired_restore_fences_and_conditionally_clears_before_returning",
     ".queries, [expected]", "restored.is_signed_out()", ".returning_attempts, attempts"),
    ("Account/Logout", "push::logout", ENROLL + "confirmed_remote_revocation_is_distinct_from_acknowledged_local_clearing",
     "assert!(client.logout().await.unwrap())", ".revoked)", "load_active().await.unwrap().is_none()"),
    ("Account/GetSessions", "services::get_sessions", SESSIONS, "sessions[0].id, SESSION", "PermissionDenied"),
    ("Account/ConfirmSession", "services::confirm_session",
     "src/session_review_tests.rs::confirmation_success_survives_generation_closure",
     "generation.closed.cancel()", "confirmed.id, OTHER", "snapshot.sessions.is_none()"),
    ("Account/RevokeSession", "services::revoke_session", SESSIONS, ".revoke_session(id).await.is_err()", ".revoke_session(\"78e5c289-656b-4428-a091-2dddf6828465\") .await .unwrap()"),
    ("Account/RevokeSessions", "services::revoke_other_sessions", SESSIONS, "assert!(client.account().revoke_other_sessions().await.unwrap())"),
    ("Account/RegisterPush", "mobile_push::mobile_apns", TOKEN, "::REGISTER_PUSH =>", 'r.token == "ab01"'),
    ("Account/UnregisterPush", "mobile_push::mobile_apns", TOKEN, "::UNREGISTER_PUSH =>", "platform.device.lock().unwrap().is_none()"),
    ("Connection/InitConnect", "client::connect", RENEW, "session.initialized.load(Ordering::SeqCst), 1"),
    ("Connection/KeepAlive", "client::connect", RENEW, "session.sequences.lock().unwrap(), [1, 2, 3]", "session.maximum.load(Ordering::SeqCst), 1"),
    ("Messages/GetSendStatus", "sending/attachments::chat_attachment", SELECTOR,
     "m::GET_SEND_STATUS", "Command::Query", "Some(S::ActionUnconfirmed)"),
    ("Messages/CancelSend", "sending/attachments::chat_attachment", SELECTOR,
     "req.method == m::CANCEL_SEND", "p::CancelSendResponse", "Command::Cancel", "Some(S::ActionSucceeded)"),
    ("Messages/Search", "services::search", "tests/search_regressions.rs::backend_is_fixed_across_reconnect_and_remote_cursor_is_wrapped",
     'req.method.ends_with("/Search")', 'assert_ne!(cursor, "server-private")', "ErrorCode::Unavailable"),
]
FILE_ASSERTIONS = {
    "BeginUpload": "begin.status, UploadStatus::Active",
    "UploadPart": "dup.already_present",
    "GetUploadStatus": "status.received_ranges,",
    "CompleteUpload": "file.sha256.len(), 32",
    "AbortUpload": "aborted.aborted",
    "GetFileInfo": "info.max_download_part_bytes, Some(MAX_DOWNLOAD)",
    "DownloadPart": "out, data",
}
# Same shape as EXECUTION, with evidence for the application operation too.
TYPED = [
    ("Contacts/GetContacts", "contact_reads::load_contacts", CONTACT, "rpc::GET_CONTACTS,"),
    ("Contacts/GetSaved", "contact_reads::load_saved_contacts", CONTACT, "rpc::GET_SAVED,"),
    ("Contacts/GetBlocked", "contact_reads::load_blocked_peers", CONTACT, "rpc::GET_BLOCKED,"),
    ("Contacts/Block", "contact_reads::block_user", COMMAND, "rpc::BLOCK,", "assert_eq!(block, ContactBlockOutcome::Confirmed)"),
    ("Contacts/Unblock", "contact_reads::unblock_user", COMMAND, "rpc::UNBLOCK,", "assert_eq!(unblock, ContactBlockOutcome::Confirmed)"),
    ("Help/GetConfig", "cloud_config::refresh_cloud", CONFIG, "::GET_CONFIG =>"),
    ("Help/GetAppConfig", "cloud_config::refresh_cloud", CONFIG, "::GET_APP_CONFIG =>"),
    ("Users/GetUserComplete", "self_profile::get_self_profile",
     "tests/support/owner_photos.rs::self_profile_reads_fresh_and_discards_success_after_denial_on_open_socket", "p::GetUserCompleteResponse"),
    ("Users/GetUsers", "contact_reads/users::load_users",
     "tests/contact_reads.rs::exact_slots_across_batches_preserve_duplicates_and_presence",
     "assert_eq!(req.method, GET_USERS)", "request(&first).encode_to_vec()", "request(&last).encode_to_vec()",
     "assert_eq!(result.len(), 104)", "assert!(profile.presence == expected)"),
    ("Account/DeleteAccount", "delete_account::delete_account",
     "tests/service_catalog.rs::deletion_confirmation_and_ambiguity_do_not_issue_logout_or_replay", "::DELETE_ACCOUNT =>"),
    ("Messages/SendMessage", "sending/authored::retry_authored_send",
     "tests/authored_sends.rs::lost_reply_reopen_exact_retry_withheld_success_and_terminal_cas", 'ends_with("/SendMessage")'),
    ("Bots/GetBotSessions", "bot_sessions::load_bot_sessions", BOT_SESSIONS,
     "assert_eq!(sessions[0].id, OTHER)", "assert_eq!(selected.id, ID)", "assert!(fresh.unwrap().is_empty())"),
    ("Bots/RevokeBotSession", "bot_sessions::revoke_bot_session", BOT_SESSIONS,
     "assert_eq!(result.unwrap(), Revoked)"),
    ("Messages/GetRecentReactions", "recent_reactions::load_recent_reactions", RECENTS,
     "client.load_recent_reactions(7).await.is_err()", "RecentReaction::Plain", "asset_version: u64::MAX",
     'assert_eq!(count(sql, "recipient_recent_reactions_v1"), 0)'),
    ("Help/AcceptTermsOfService", "restricted::accept_terms_of_service",
     HOST + "accept_terms_of_service_requires_positive_server_evidence_and_never_retries",
     "peer.acceptance()", "accepted: true", "accepted: false", "Outcome::Confirmed",
     "Outcome::Rejected", "Outcome::Uncertain", "assert_eq!(result.unwrap(), expected)"),
    ("Calls/EndGroupCall", "restricted::confirm_end_group_call",
     HOST + "end_group_call_requires_current_channel_management_and_newer_terminal_read",
     "peer.channel(42, Admin, true)", "peer.end(", "peer.call(room, state, rev)",
     "ended(), 7, Outcome::Uncertain", "ended(), 8, Outcome::Confirmed", "assert_eq!(result.unwrap(), expected)"),
    ("Account/GetContentSettings", "content_settings::load_sensitive_content", PREFERENCE,
     "load_sensitive_content(42).await.unwrap(), Disabled", "rpc::GET_CONTENT_SETTINGS", "calls.is_empty()"),
    ("Account/SetContentSetting", "content_settings::set_sensitive_content", PREFERENCE,
     "rpc::SET_CONTENT_SETTING, changed(&[SENSITIVE])", "rpc::SET_CONTENT_SETTING, changed(&[])",
     "Confirmed", "AlreadySet", "calls.is_empty()"),
    ("Social/PublishPost", "publications::publication", PUBLICATION,
     "::PUBLISH_POST", "Command::Retry", "rows[0], rows[1]", "receipt.post_id, Some(71)"),
    ("Social/PublishDaily", "publications::publication", PUBLICATION,
     "::PUBLISH_DAILY", "Kind::Daily, Command::Retry", "(Some(101), Some(102))", "unwrap()[2], bytes"),
    ("Social/SetPostLike", "community::set_publication_like", COMMUNITY,
     "::SET_POST_LIKE", "send.await.is_err()", "rows[0], rows[2]"),
    ("Messages/DeleteHistory", "community::delete_own_history", COMMUNITY,
     "::DELETE_HISTORY", "history().await.unwrap(), Some(8)", "history().await.unwrap(), None"),
    ("Messages/SetDraft", "own_dialog::own_dialog_command", DIALOG,
     "m::SET_DRAFT", "lost.outcome, Outcome::Unconfirmed", "stale.outcome, Outcome::Stale"),
    ("Messages/MarkHistoryRead", "own_dialog::own_dialog_command", DIALOG,
     "m::MARK_HISTORY_READ", "Command::History", "observed.dialog.read_inbox_max_id, 17"),
    ("Messages/SendAlbum", "sending/attachments::chat_attachment",
     ATTACH + "reopen_and_explicit_retry_send_the_frozen_album_only_once",
     "::SEND_ALBUM", "Command::Retry", "req.payload.as_slice(), payload", "Some(S::ActionSucceeded)"),
]

# Page::project, not live notifications or mutation-response hints.
UPDATES = {
    "receipt": "MessageAccepted",
    "quarantine": "ConversationAccessChanged",
    "project": "MessageAdded MessageEdited MessageReactionsChanged PollChanged MessagesRemoved",
    "reread": """HistoryChanged MessageChanged MessagePinsChanged DialogChanged DialogRemoved DraftChanged
        ThreadChanged ReadStateChanged UnreadMentionsChanged UnreadReactionsChanged RecentReactionsChanged SessionChanged
        ConfigurationChanged SendStatusChanged ReconciliationRequired UserChanged ContactsChanged
        PeerBlockChanged PrivacyChanged NotificationSettingsChanged ContentSettingsChanged ProfilePhotosChanged""",
    "ephemeral-reject": "TypingChanged RoomOnlineCountChanged",
    "unsupported": """ScheduledMessagesChanged
        ChatAdded ChatChanged ChatRemoved ChatMembersChanged ChatMemberPermissionsChanged
        ChatSettingsChanged JoinRequestsChanged
        InstalledPacksChanged StickerPackChanged StickerAssetChanged RecentStickersChanged
        FavoriteStickersChanged ChatPhotoUpdateChanged ChannelPhotoUpdateChanged
        ProfilePhotoUpdateChanged AssetChangeChanged ChatPhotoRepresentationChanged
        ProfilePhotoRepresentationChanged StickerAssetRepresentationChanged BotCommandsChanged
        BotLaunchTargetChanged BotChanged BotPermissionsChanged WorkforceUserInfoChanged
        CallChanged CallSignalsAvailable CallConnectionRefreshRequired GroupCallChanged
        GroupCallParticipantsChanged GroupCallInvitationChanged GroupCallStartReminderChanged
        CallPresentationChanged CallHistoryChanged GroupCallAccessChanged DailyChanged DailyRemoved
        DailyAvailabilityChanged DailySeenChanged PostChanged PostRemoved PostLikesChanged
        PaymentChanged RefundChanged MyEntitlementsChanged MyBoostsChanged BoostStatusChanged""",
}
UPDATE_TESTS = [
    ('MessageReactionsChanged', ENGAGEMENT_PAGE),
    ('PollChanged', ENGAGEMENT_PAGE),
    ('DraftChanged', DRAFT_PAGE),
    ("MessagePinsChanged", "src/updates/thread_lists_tests.rs::thread_pins_use_exact_personal_and_shared_fields_even_for_empty_selectors"),
    ("UnreadMentionsChanged", "src/updates/thread_lists_tests.rs::thread_mentions_coalesce_with_markers_and_commit_only_with_exact_members"),
    ("UnreadReactionsChanged", "src/updates/thread_lists_tests.rs::thread_reactions_replace_independently_and_only_changed_membership_advances_revision"),
    ("MessageChanged", "src/updates/message_tests.rs::recipient_page_rolls_back_all_siblings_then_reopens_at_its_own_cut"),
    ("RecentReactionsChanged", RECENTS),
    ("ThreadChanged", "src/updates/thread_tests.rs::thread_changed_refreshes_root_and_current_replies_and_withholds_only_direct_misses"),
    ("ReadStateChanged", "src/updates/thread_tests.rs::thread_read_state_requires_direction_and_commits_only_authoritative_scoped_markers"),
    ("MessageAccepted", "src/updates/settlement_tests.rs::list_updates_settles_lost_text_reply_without_another_send"),
    ("MessageEdited", "src/updates/settlement_tests.rs::late_owner_loss_rolls_back_body_receipt_and_checkpoint_then_replay_is_idempotent"),
    ("ConversationAccessChanged", "src/updates.rs::access_change_requires_fresh_history_before_restoring_disclosures"),
    ("HistoryChanged", MIXED),
    ("MessageAdded", SYNC),
    ("MessagesRemoved", SYNC),
    *((name, ACCOUNT_PAGE) for name in ACCOUNT_POLICIES),
]


def require(condition, message):
    if not condition:
        raise ValueError(message)


def snake(method):
    return re.sub(r"(?<!^)([A-Z])", r"_\1", method.replace("TTL", "Ttl")).lower()


def catalog_rows(catalog):
    methods, _, extractor = catalog.partition("macro_rules! tinkle_response_updates {\n")
    fallback = "    ($other:ident, $response:expr) => { &[] };\n}"
    require(extractor.rstrip().endswith(fallback), "missing empty response fallback")
    arms = set()
    for line in extractor.rstrip().removesuffix(fallback).splitlines():
        arm = re.fullmatch(r"    \((\w+), \$response:expr\) => \{ \$response.updates.as_slice\(\) \};", line)
        if not arm or arm[1] in arms:
            raise ValueError(f"invalid or duplicate extractor: {line}")
        arms.add(arm[1])

    rows = {}
    for service, block in re.findall(r"(\w+)Service \w+ \w+ \w+ \{([^}]+)\}", methods):
        for line in block.strip().splitlines():
            signature, _, adapter = line.strip().removesuffix(";").partition("(")
            constant, method, request, response, route = signature.split()
            key = f"{service}/{method}"
            require(key not in rows, f"duplicate catalog RPC: {key}")
            name = snake(method)
            expected = f"{name} {snake(service)}_{name})" if route == "Unary" else ""
            require(constant == name.upper() and adapter == expected, f"wrong adapter: {key}")
            prost = response.replace("TTL", "Ttl")
            rows[key] = dict(route=route, request=request, response=response, prost_response=prost,
                             response_updates=prost in arms, execution="open", application="open")
    # UpdateBatch is inside the ListUpdates result oneof, not an RPC output.
    outputs = {r["prost_response"] for r in rows.values()}
    require(arms - outputs == {"UpdateBatch"} and len(arms & outputs) == 145
            and sum(r["response_updates"] for r in rows.values()) == 145,
            f"response extractor drift; non-output arms: {sorted(arms - outputs)}")
    return rows


def inventory(root):
    deps = tomllib.loads((root / "Cargo.toml").read_text())["workspace"]["dependencies"]
    lock = tomllib.loads((root / "Cargo.lock").read_text())["package"]
    require(deps[PACKAGE] == {"version": "=" + VERSION, "registry": "buf"} and
            [(p["version"], p.get("checksum")) for p in lock if p["name"] == PACKAGE]
            == [(VERSION, CHECKSUM)], "schema pin changed; review SDK coverage")

    schema = root / "crates/tinkle-sdk-schema"
    catalog = (schema / "src/rpc_catalog.rs").read_text()
    digest = hashlib.sha256(catalog.encode()).hexdigest()
    require(digest == CATALOG, f"generated RPC catalog changed: {digest}")
    routes = {}
    for line in (schema / "examples/rpc-routes.txt").read_text().splitlines():
        if not line or line.startswith("#"):
            continue
        family, route, *methods = line.split()
        require(methods, f"empty route: {line}")
        for method in methods:
            key = f"{family}/{method}"
            require(key not in routes, f"duplicate RPC: {key}")
            routes[key] = route
    rows = catalog_rows(catalog)
    generated = {key: row["route"] for key, row in rows.items()}
    require(len(routes) == 285 and len({key.split('/')[0] for key in routes}) == 17 and routes == generated,
            f"RPC inventory drift: {sorted(routes.items() ^ generated.items())}")
    return rows


# Keep literals for result checks but exclude diagnostics from invocation checks.
RUST_TOKENS = re.compile(r'("(?:\\.|[^"\\])*")|/\*.*?\*/|//[^\n]*', re.S)


def flow_source(source):
    # Historical comments are not current match arms or fixture evidence.
    return RUST_TOKENS.sub(lambda m: m[1] or ' ', source)


def test_anchor(sdk, anchor, *markers, calls=(), helper=None):
    file, name = anchor.split("::")
    if file.startswith("tests/support/"):
        module = Path(file).stem
        parent = {'preference_writers': 'account_state', 'history_deletion': 'community'}.get(module)
        if parent:
            require(f'#[path = "{module}.rs"]\nmod {module};' in
                    flow_source((sdk / f'tests/support/{parent}.rs').read_text()), f'missing fixture module: {file}')
            module = parent
        enrollment = module in ('self_profile', 'account_state', 'deletion_restart')
        harness = 'enrollment_integration' if enrollment else 'service_catalog'
        require(f'#[path = "support/{module}.rs"]\nmod {module};' in (sdk / f"tests/{harness}.rs").read_text(),
                f"missing fixture module: {file}")
    # Match this test, not a nearby fixture, helper or similarly named function.
    pattern = (r"^( *)#\[(?:tokio::)?test(?:\([^\n]*\))?\]\s+"
               rf"(?:///[^\n]*\n *)*(?:async )?fn {re.escape(name)}\(\s*\)(?: -> anyhow::Result<\(\)>)? \{{(.*?)^\1\}}")
    source = flow_source((sdk / file).read_text())
    test = re.search(pattern, source, re.M | re.S)
    if not test:
        raise ValueError(f"missing Rust test: {anchor}")
    if re.search(r"#\[ignore[^\n]*\]\s*$", source[:test.start()]):
        raise ValueError(f"ignored Rust test: {anchor}")
    body = test[2]
    if helper:
        # Session matrix wrappers must invoke the inspected helper for all three commands.
        wrapper = compact(RUST_TOKENS.sub(' ', body))
        require(wrapper == 'formethodin[rpc::CONFIRM_SESSION,rpc::REVOKE_SESSION,rpc::REVOKE_SESSIONS,]'
                + '{' + helper + '(method).await;}', f'missing helper invocation matrix: {anchor}')
        function = re.search(rf'^async fn {re.escape(helper)}\(method: &str\) \{{(.*?)^\}}', source, re.M | re.S)
        if not function:
            raise ValueError(f'missing Rust fixture helper: {helper}')
        body = function[1]
    code = ' '.join(RUST_TOKENS.sub(' ', body).split())
    body = ' '.join(body.split())
    require(re.search(r"\b(?:assert(?:_eq|_ne)?|anyhow::ensure)!", code), f"missing Rust assertion: {anchor}")
    for marker in markers:
        require(marker in body, f"missing {marker} in {anchor}")
    for call in calls:
        require(call in code, f"missing invocation {call} in {anchor}")
    return anchor


def check_function(source, operation, *markers, sync=False, forbidden=()):
    prefix = "" if sync else "async "
    function = re.search(rf"^( *)(?:pub(?:\((?:in )?[\w:]+\))? )?{prefix}fn {re.escape(operation)}(?:<[^>]+>)?\(.*?^\1\}}",
                         source, re.M | re.S)
    if not function:
        raise ValueError(f"missing Rust operation: {operation}")
    body = compact(flow_source(function[0]))
    code = compact(RUST_TOKENS.sub(lambda m: '""' if m[1] else ' ', function[0]))
    for marker in markers:
        require(marker in body and ('"' in marker or marker in code), f"missing {marker} in {operation}")
    for marker in forbidden:
        require(marker not in code, f'unexpected {marker} in {operation}')


def owner_operation(sdk, owner, *markers, sync=False, forbidden=()):
    module, operation = owner.split("::")
    check_function((sdk / f"src/{module}.rs").read_text(), operation, *markers, sync=sync, forbidden=forbidden)
    return operation


def compact(source):
    return re.sub(r"\s+", "", re.sub(r"//[^\n]*", "", source))


# Direct calls that do not use the ordinary service constant in call_typed.
DIRECT = {
    "Bots/GetBotSessions": ("bot_sessions::load_bot_sessions", ".call_bot_session_rpc(GET_BOT_SESSIONS,&request,None)"),
    "Bots/RevokeBotSession": ("bot_sessions::revoke_bot_session", ".call_bot_session_rpc(REVOKE_BOT_SESSION,&request,Some(&progress))"),
    "Calls/EndGroupCall": ("restricted::confirm_end_group_call", ".submit(END_GROUP_CALL,p::EndGroupCallRequest{"),
    "Help/AcceptTermsOfService": ("restricted::accept_terms_of_service", ".submit(ACCEPT_TERMS_OF_SERVICE,p::AcceptTermsOfServiceRequest{"),
    "Messages/Search": ("cache_search::search", "call_typed::<_,p::SearchResponse>(&caller,tinkle_sdk_schema::methods::messagesservice::SEARCH,"),
    "Account/Logout": ("client::retire_signed_out_transport", ".call_initialized_with_budget(tinkle_sdk_schema::methods::accountservice::LOGOUT,"),
    "Account/DeleteAccount": ("delete_account::delete_account", ".call_initialized_with_budget(DELETE_ACCOUNT,"),
    "Connection/InitConnect": ("client::call_initialized_inner", 'call_cancellable("/tinkle.v1.ConnectionService/InitConnect",'),
    "Connection/KeepAlive": ("client::call_keep_alive", ".call_initialized_with_budget(crate::liveness::KEEP_ALIVE_METHOD,"),
    "Auth/SignIn": ("services::stage_sign_in", "secret_call(&provisioning,tinkle_sdk_schema::methods::authservice::SIGN_IN,"),
    "Auth/ResumeEnrollment": ("services::resume_enrollment", 'secret_call(&provisioning,"/tinkle.v1.AuthService/ResumeEnrollment",'),
    "Auth/ActivateEnrollment": ("enrollment::activate_persisted", 'secret_call(&client,"/tinkle.v1.AuthService/ActivateEnrollment",'),
    "Auth/RotateEnrollment": ("services::rotate_enrollment", 'secret_call(self.client,"/tinkle.v1.AuthService/RotateEnrollment",'),
    "Auth/GetEnrollmentDisposition": ("retirement::observe_retirement_locked_until", "method:DISPOSITION_METHOD.into(),"),
}


def direct_owner(sdk, key):
    service, method = key.split("/")
    name = snake(method)
    constant = name.upper()
    module = {"RegisterPush": "push", "UnregisterPush": "push"}.get(method, "services")
    owner = module + "::" + ("revoke_other_sessions" if method == "RevokeSessions" else name)
    if key in DIRECT:
        owner, marker = DIRECT[key]
    elif method in ("ConfirmSession", "RevokeSession", "RevokeSessions"):
        marker = f"service_catalog::session_command(self.client,tinkle_sdk_schema::methods::accountservice::{constant},&p::{method}Request"
    elif method in ("GetRoomMembers", "GetRoomOnlineCount"):
        marker = f".call_room_query({constant},"
    elif method in ("GetMessages", "ListMessageChanges"):
        if method == "GetMessages":
            owner_operation(sdk, owner, "validate_target(req.target.as_ref())", "self.client.fetch_message_batches(req)")
            owner = "services::get_messages_batch"
        marker = f"call_typed(self.client,tinkle_sdk_schema::sync::{constant}_METHOD,"
        sync = (sdk.parent / "tinkle-sdk-schema/src/sync.rs").read_text()
        require(f'{constant}_METHOD: &str = "/tinkle.v1.MessagesService/{method}"' in sync, key)
    else:
        receiver = "self" if module == "push" else "self.client"
        if key in ('Messages/GetHistory', 'Messages/GetDialogs'):
            receiver = '&scope.caller'
        marker = f"call_typed({receiver},tinkle_sdk_schema::methods::{service.lower()}service::{constant},"
    owner_operation(sdk, owner, marker)
    return owner


def durable_owners(sdk, rows):
    actions = compact((sdk / "src/actions.rs").read_text())
    owner_operation(sdk, "actions::run_action", ".call_raw_cancellable(A::METHOD,",
                    "let(method,selector)=(ifdeciding_cancel{A::CANCEL}else{A::GET},request.query(deciding_cancel),);"
                    "letresult=caller.call_raw_cancellable(method,selector.clone(),"
                    "Client::remaining_timeout_ms(&budget)?,&token,).await;")
    require('constMETHOD:&\'staticstr=concat!("/tinkle.v1.MessagesService/",$method);' in actions
            and 'constMETHOD:&\'staticstr=concat!("/tinkle.v1.",$service,"/",$method);' in actions
            and all(f'const{role.upper()}:&\'staticstr=concat!("/tinkle.v1.",$service,"/",stringify!(${role}))' in actions
                    for role in ("get", "cancel")), "review action path macros")
    owner_operation(sdk, "sending::resume_scoped", ".call_raw_cancellable(&job.method,", ".resume_action(&scope,job,cancel)")
    owner_operation(sdk, "actions::resume_action", "self.run_action::<$ty>(scope,job,false,false,cancel)")
    owner_operation(sdk, "actions::recover_in_scope", "self.run_action::<$ty>(scope,job,true,cancel_action,cancel)")
    sending = compact((sdk / "src/sending.rs").read_text())
    require('Self::Text(r)=>{validate_send(r)?;("/tinkle.v1.MessagesService/SendMessage",' in sending,
            "review retained text method")
    owners = {"Messages/SendMessage": "sending::resume_scoped"}
    for service, submits, status in [
        ("Messages", "SendMedia SendAlbum", "Send"),
        ("Messages", "EditChatPhoto", "ChatPhotoUpdate"),
        ("Account", "SetProfilePhoto", "ProfilePhotoUpdate"),
        ("Channels", "EditPhoto", "PhotoUpdate"),
        ("Stickers", "CreateStickerAsset UpdateStickerAsset", "AssetChange"),
    ]:
        get = "GetSendStatus" if status == "Send" else "Get" + status
        cancel = "Cancel" + status
        for method in submits.split():
            key = f"{service}/{method}"
            req, resp = rows[key]["request"], rows[key]["response"]
            types = f"p::{req},p::{resp},"
            pair = f'{get},p::{get}Response,{cancel},p::{cancel}Response,'
            if status == "Send":
                binding = f'send_action!({types}"{method}",'
                require(all(f'const{role}:&\'staticstr="/tinkle.v1.MessagesService/{wire}";' in actions
                            for role, wire in [("GET", get), ("CANCEL", cancel)]), key)
            elif service == "Stickers":
                binding = f'asset_action!({types}"{method}",'
                require(f'"StickersService",$method,{pair}' in actions, key)
            else:
                domain = "ChannelPhotoUpdate" if service == "Channels" else status
                binding = f'owner_action!({types}p::{domain},photo_update,"{service}Service","{method}",{pair}'
            require(binding in actions and actions.count(f'p::{req}::METHOD=>run!(p::{req})') == 2,
                    f"missing durable binding: {key}")
            owners[key] = "actions::run_action"
        for method in (get, cancel):
            owners[f"{service}/{method}"] = "actions::run_action"
    require(owners.keys() == {k for k, r in rows.items() if r["route"] == "Durable"},
            "review durable routes")
    return owners


def trace_routes(sdk, rows):
    unary = compact(flow_source((sdk / "src/service_catalog.rs").read_text()))
    services = (sdk / "src/services.rs").read_text()
    extract = "|_r:&p::$resp|tinkle_sdk_schema::tinkle_response_updates!($resp,_r)"
    require("macro_rules!impl_services{" in unary and "tinkle_rpc_catalog!(impl_services)" in unary
            and "pubasyncfn$name(&self,request:p::$req)->Result<p::$resp,TinkleError>" in unary
            and 'invoke_with_updates(self.client,methods::$module::$constant,&request,true,'
                '|_r:&p::$resp|response_entries!($resp,_r)).await' in unary
            and 'macro_rules!response_entries{(DeleteChannelMessagesResponse,$r:ident)=>{{'
                'letnested=$r.affected.iter().flat_map(|a|&a.updates);'
                'Cow::Owned($r.updates.iter().chain(nested).cloned().collect())}};'
                '($resp:ident,$r:ident)=>{Cow::Borrowed(tinkle_sdk_schema::tinkle_response_updates!($resp,$r))};}' in unary,
            "review named unary dispatch and extraction")
    owner_operation(sdk, 'service_catalog::invoke',
                    'invoke_with_updates(client,path,req,require_returning,|r|{Cow::Borrowed(updates(r))}).await')
    owner_operation(sdk, 'service_catalog::invoke_with_updates',
                    'letresult=crate::services::call_with_withdrawals(&caller,path,req,30_000,&mutnegatives).await;',
                    'if!negatives.is_empty()&&check_domain(&caller,&generation).is_ok(){generation.activity.withdraw(&negatives);',
                    '.apply_message_updates(message_scope,&negatives,&mgr).await;}}returnErr(error);',
                    'letentries=updates(&result);', '.apply_message_updates(message_scope,&entries,&mgr).await;',
                    'route_hints(&caller,&generation,Reply::Ordinary(path),&entries).await?;', 'drop(entries);', 'Ok(result)')
    owner_operation(sdk, "service_catalog::route_hints", "crate::response_updates::hints(entries)",
                    "generation.profile_hint(entries)", "mgr.mark_action_hint()")
    typed = compact(services.partition("macro_rules! typed_methods {")[2].partition("\n}")[0])
    require("pubasyncfn$method(&self,$r:p::$req)->Result<p::$resp,TinkleError>" in typed
            and 'service_catalog::invoke(self.client,concat!("/tinkle.v1.",$service,"/",$wire),&$r,false,'
            + extract + ')' in typed, "review typed facade dispatch and extraction")
    facades = {}
    for service, block in re.findall(r'^typed_methods! \{ (\w+), "\1Service",(.*?)^\}', services, re.M | re.S):
        for name, req, resp, method in re.findall(r'^    (\w+)\((\w+)\) -> (\w+), "(\w+)",', block, re.M):
            key = f"{service}/{method}"
            require(key in rows and key not in facades and name == snake(method)
                    and req == rows[key]["request"].replace("TTL", "Ttl")
                    and resp == rows[key]["prost_response"], f"wrong typed binding: {key}")
            facades[key] = "services::typed_methods!"
    require(len(facades) == 71 and all(rows[k]["route"] in ("Facade", "Durable") for k in facades),
            "review typed_methods bindings")
    require('KEEP_ALIVE_METHOD:&str="/tinkle.v1.ConnectionService/KeepAlive"' in
            compact((sdk / "src/liveness.rs").read_text()), "review KeepAlive path")
    require("constDISPOSITION_METHOD:&str=tinkle_sdk_schema::methods::authservice::GET_ENROLLMENT_DISPOSITION;"
            in compact((sdk / "src/retirement.rs").read_text()), "review disposition path")
    refusal = "client::call_initialized"
    owner_operation(sdk, refusal, 'method.starts_with("/tinkle.v1.UpdatesService/")',
                    "methods::route(method)==Some(tinkle_sdk_schema::methods::Route::Unavailable)"
                    "{returnErr(TinkleError::Configuration(")
    durable = durable_owners(sdk, rows)
    owner_operation(sdk, "client::call_initialized_with_budget", "response_updates::send_dialog_hint(method,bytes)",
                    "g.dialogs.hint(&h.removed)")
    for key, row in rows.items():
        route = row["route"]
        method = key.split("/")[1]
        adapter = "service_catalog::impl_services!" if route == "Unary" else facades.get(key)
        row["response_handling"] = "open" if row["response_updates"] else "no-field"
        if adapter:
            row["adapter"] = snake(method)
            if row["response_updates"]:
                row["typed_extractor"] = adapter
                if route != "Durable":
                    row.update(response_handling='typed-hints', response_owner='service_catalog::invoke_with_updates'
                               if route == 'Unary' else 'service_catalog::invoke')
        # Durable dispatch takes precedence over an alternative direct adapter.
        if route == "Unavailable":
            row["route_owner"] = refusal
        else:
            row["route_owner"] = durable.get(key) or adapter or direct_owner(sdk, key)

    command = "service_catalog::session_command"
    owner_operation(sdk, command, ".for_session_generation(generation.clone())", "generation.source_revision!=revision",
                    "caller.session_state.begin_command(&caller,&generation)", "call_typed(&caller,path,req,3_000)",
                    "letentries=updates(&result);", "route_hints(&caller,&generation,Reply::SessionCommand,entries).await",
                    "caller.transfer_application_fence()?", "caller.session_state.accepts_command_reply(&generation)")
    owner_operation(sdk, "session::begin_command", "Transition::CommandStarted(generation.clone())", sync=True)
    guard = (sdk / "src/session.rs").read_text().partition("impl Drop for CommandReview<'_> {")[2].partition("\n}")[0]
    check_function(guard, "drop", "self.caller.session_state.active_on(self.generation)",
                   "self.caller.session_state.dirty(Some(self.generation.clone()))", sync=True)
    for method in ("ConfirmSession", "RevokeSession", "RevokeSessions"):
        row = rows["Account/" + method]
        response = row["prost_response"]
        require(row["route"] == "Managed" and row["response_updates"], f"review session response: {method}")
        operation = owner_operation(sdk, row["route_owner"],
                                    f"|r:&p::{response}|{{tinkle_sdk_schema::tinkle_response_updates!({response},r)}}")
        row.update(response_handling="typed-hints", response_owner=command, typed_extractor=row["route_owner"],
                   response_test=test_anchor(sdk, REVIEW + "session_commands_route_mixed_updates_and_refresh_from_full_reads_only",
                                             response + " {", "mgr.action_hint_revision(), index as u64 + 1",
                                             "snapshot.sessions.as_ref(), Some(&expected)",
                                             "*state.commands.lock().unwrap(), [ rpc::CONFIRM_SESSION, rpc::REVOKE_SESSION, rpc::REVOKE_SESSIONS ]",
                                             calls=(f"account.{operation}(", "updates: mixed_updates()")))

    for method in ("SendMessage", "SendMedia", "SendAlbum"):
        row = rows["Messages/" + method]
        require(row["response_updates"], f"review send dialog hint: {method}")
        owner_operation(sdk, "response_updates::send_dialog_hint",
                        f'm::{snake(method).upper()}=>{{letr=p::{method}Response::decode(bytes).ok()?;(r.updates,',
                        "hints(&entries)", sync=True)
        row.update(response_handling="send-dialog-hint", response_owner="response_updates::send_dialog_hint")


def chat_revisions(sdk):
    owner = "chats/revisions::subscribe_chat_revisions"
    operation = owner_operation(sdk, owner)
    tests = [
        "coalesces_commits_between_pulls_without_dial_tracking_or_replay",
        "commit_between_unchanged_read_and_wait_is_not_lost",
        "cancelled_pull_keeps_revision_and_concurrent_pull_never_queues",
        "independent_writer_wakes_by_probe_and_wipe_rejects_held_revision",
        "owner_aba_replacement_close_drop_and_logout_are_terminal",
    ]
    snapshot = test_anchor(sdk, "src/chats/snapshots/tests.rs::outbox_is_scoped_before_limit_and_revisions_track_only_committed_changes",
                           "next.revision > first.revision", calls=(".chat_list_snapshot(", ".chat_history_snapshot("))
    metadata = supporting(sdk, "src/chats/snapshots/tests/revisions/metadata.rs::", [
        ("draft_tokens_pin_and_nullable_counts_fence_held_heads_independently", "d.draft_revision = Some(1)",
         "d.unread_reaction_count = Some(0)", "Err(TinkleError::Sync(_))"),
        ("personal_and_shared_pins_reactions_and_poll_results_are_not_edits", "m.personal_pin = Some(true)",
         "m.reactions = Some(", "poll.results = Some(", "!body.edited"),
        ("recent_reaction_replacements_only_invalidate_after_commit", "next(&observer)"),
        ("independent_name_and_outbox_commits_cannot_mix_in_one_snapshot", "writer.transition_outgoing(",
         "matches!(mixed, Err(TinkleError::Sync(_)))", "!c.is_connected().await"),
    ])
    return dict(application="cache-only", owner=owner, snapshot_test=snapshot, metadata_tests=metadata, tests=[
        test_anchor(sdk, f"src/chats/snapshots/tests/revisions.rs::{name}", calls=(f".{operation}(",))
        for name in tests
    ])


def supporting(sdk, prefix, cases, *calls):
    return [test_anchor(sdk, prefix + name, *checks, calls=calls) for name, *checks in cases]


def reader_evidence(sdk, rows):
    # These readers share an existing RPC or cache entry. Never replace its primary claim.
    owner_operation(sdk, "client::get_messages", "self.fetch_message_batches(")
    owner_operation(sdk, "client::fetch_message_batches", "self.message_read_scope(GET_MESSAGES_METHOD)",
                    ".read_users(api.get_messages_batch(req))", "message_ids.chunks(MAX_MESSAGE_IDS_PER_REQUEST)")
    owner_operation(sdk, "client::message_read_scope", "self.transfer_application_fence()?",
                    "caller.call_generation=Some(generation.clone())")
    scope = compact((sdk / 'src/client.rs').read_text().partition('impl MessageReadScope {')[2].partition('\n}')[0])
    require('self.caller.session_state.active_on(generation)' in scope and 'self.check(result.is_ok())?' in scope,
            'review message read scope')
    owner_operation(sdk, 'client::load_history_pages', 'cur.offset_date=None;', 'visited.insert(id)',
                    'continuation=(next,resp.more_available)', 'db.history_hydration(')
    owner_operation(sdk, 'client::fetch_dialogs', 'scan.advance(&resp)?',
                    '.dialog_hydration_with_unread(&principal,&rows,&bodies,&ops,&proof,&pages,')
    rows['Messages/ListMessageChanges']['supporting_tests'] = supporting(sdk, 'src/sync.rs::', [
        ('dropping_pending_journal_read_allows_explicit_retry_on_same_manager', 'drop(run)', 'ReconcileStatus::Failed', 'Some(1)'),
        ('cancelled_run_keeps_claim_until_admitted_writer_exits', 'drop(run)', 'mgr.begin_reconcile(key).is_none()'),
        ('stale_drop_cannot_release_retracked_target_or_consume_its_hint', 'drop(stale)', 'RecoverySignal::Demand'),
    ])
    rows['Messages/ListMessageChanges']['supporting_tests'].append(test_anchor(
        sdk, 'tests/client_integration.rs::reconcile_now_cannot_continue_on_a_replacement_account',
        'TinkleError::Sync', 'target_changes.lock().unwrap().len(), 1', calls=('.reconcile_now(',)))
    rows['Messages/GetHistory']['supporting_tests'] = supporting(sdk, 'tests/client_integration.rs::', [
        ('history_date_switches_to_exact_id_and_reports_the_page_cap', 'Some(201)', 'requests.len(), 12'),
        ('history_cache_budget_stops_at_a_whole_page_with_continuation', 'Some(701)', 'first.messages.len(), 500'),
        ('history_unknown_uses_directional_acceptance_edge_not_message_id', 'page.more_available, None'),
        ('history_invalid_continuations_never_commit_partial_results', 'TinkleError::Codec', '.is_empty()'),
    ], '.load_history(')
    rows['Messages/GetDialogs']['supporting_tests'] = supporting(sdk, 'tests/support/live_dialog_list.rs::', [
        ('supervised_scan_crosses_empty_and_moved_rows_without_losing_target_kind', 'c.start(vec![])',
         'c.local_chat_page(None, first.next, 1)', 'assert_eq!(tail.revision, first.revision)',
         'assert_eq!(chats[0].target_key, "target:room:7")', 'assert_eq!(chats[1].target_key, "target:user:7")'),
        ('supervised_scan_rejects_cyclic_page_before_publication_and_restarts_at_head',
         'continued(&[2], "hidden"), Some("B")', 'assert!(!c .sqlite_storage()', '.any(|d| d.peer_id == 2)',
         'assert!(c.local_chat_page(None, first.next, 1).await.is_err())'),
        ('connected_observers_never_retrieve_even_with_pending_demand', '.next()'),
        ('foreground_repairs_placement_and_removal_without_observers', '.start_foreground_sync()', 'row(7).is_none()', 'd.space_id == 11'),
        ('cyclic_page_cannot_supply_push_route_or_draft_basis', '.mobile_open('),
    ])
    owner_operation(sdk, "services::get_messages_batch", "id==body.message_id&&body.target==req.target",
                    "req.message_ids.swap_remove(slot)")
    lookup = rows["Messages/GetMessages"]
    lookup["supporting_tests"] = supporting(sdk, "tests/client_integration.rs::", [
        ("lookup_rejects_foreign_bodies_before_dispatching_another_batch", "TinkleError::Codec", "Some(room), 101"),
        ("lookup_accepts_omissions_reordering_and_requested_duplicates", "assert_eq!(result.unwrap(), reply)"),
        ("lookup_second_batch_denial_discards_first_and_stops", "ErrorCode::PermissionDenied", "unwrap().len(), 2"),
        ("lookup_discards_held_replies_on_replacement_or_cancellation", '"aba"', "task.abort()", "client.reconnect()", "TinkleError::Sync"),
    ], ".get_messages(")
    lookup['thread_fixture_test'] = test_anchor(
        sdk, "src/thread_messages/tests.rs::thread_denial_fences_a_concurrent_message_lookup",
        "ErrorCode::PermissionDenied", "TinkleError::Sync", "calls.is_empty()", calls=(".get_messages(",))
    local = "src/chats/snapshots/tests.rs::chat_references_are_local_and_cannot_follow_readmission"
    thread = "src/thread_messages/tests.rs::scoped_thread_requests_only_its_own_chat_and_root"
    profile = CONTACT_TESTS + "complete_profile_uses_only_current_disclosures"
    owner_operation(sdk, "contact_reads/users::load_users", "owner,GET_USERS)", "ids.chunks(100)", "batch(&bytes,chunk,&mutusers)")
    check_function((sdk / "src/thread_messages/tests.rs").read_text(), "held",
                   "assert_eq!(req.method,LIST_THREAD_MESSAGES)", "p::ListThreadMessagesRequest", "message_id:ROOT")
    for module in ('thread_messages', 'chats/remote'):
        require('#[cfg(test)]modfixture;' in compact(flow_source((sdk / f'src/{module}.rs').read_text())),
                f'review test-only reader: {module}')
    require('#[cfg(test)]implMessageThread{pub(crate)asyncfnload_messages(' in
            compact(flow_source((sdk / 'src/chats/chat.rs').read_text())), 'review thread fixture gate')
    owner_operation(sdk, 'thread_messages/fixture::load_thread_messages', 'message_id:root_id', 'LIST_THREAD_MESSAGES')
    owner_operation(sdk, 'chats/chat::load_messages', '.load_thread_messages(chat.scope.owner,chat.key.clone(),self.root_id,')
    rows['Messages/ListThreadMessages']['test_only_pages'] = [
        test_anchor(sdk, THREAD, 'result.older_before_id', calls=('held(&mut calls',)),
        test_anchor(sdk, thread, '(result.root_id, result.replies[0].message_id), (ROOT, 97)',
                    calls=('.thread(ROOT)', 'thread.load_messages(Some(100), 20)', 'held(&mut calls, &mut load, KEY, Some(100))')),
    ] + supporting(sdk, "src/thread_messages/tests.rs::", [
        ("rejected_thread_pages_leave_history_and_progress_unchanged", "Err(E::InvalidResponse)",
         'db.cached_message_ids("user:42", key)', 'db.load_journal("user:42", key)', 'db.load_checkpoint("user:42", key)'),
        ("denial_is_redacted_and_withdraws_a_concurrent_read_on_the_open_socket", "E::ScopeChanged"),
        ("pending_page_observes_durable_removal_invalidation_rebuild_and_wipe", "E::ScopeChanged"),
    ])
    rows["Messages/ListThreadMessages"]["recipient_tests"] = supporting(sdk, "src/updates/thread_tests.rs::", [
        ("short_pages_resume_after_restart_and_rotate_to_another_target", 'f.checkpoint(b"next")'),
        ("large_cached_payloads_resume_exact_batches_without_publishing_a_prefix", 'f.checkpoint(b"cut")'),
        ("large_thread_repairs_all_batches_or_keeps_the_original_cut", "ids.chunks(100)",
         "after.revision, before.revision", 'f.checkpoint(b"next")'),
        ("missing_large_thread_root_withholds_even_unrequested_batches", 'f.checkpoint(b"cut")',
         "f.db.cached_message_ids(USER, DM).unwrap().is_empty()"),
        ("thread_summary_cannot_outlive_root_or_marker_visibility", "pos.quarantine(", "summary(), 0"),
        ("thread_repair_rolls_back_with_progress_and_reopens_in_acceptance_order",
         "rolled_back.revision, before.revision", 'position.checkpoint(), Some(b"next".as_slice())',
         "db.load_journal(USER, DM)", "[ROOT, 3, REPLY, 6]", "!offline.is_connected().await"),
        ("thread_summary_changes_are_observable_without_new_bodies", "initial > before.revision",
         "after.revision > initial", "notification.revision, after.revision"),
    ])
    rows["Messages/GetHistory"]["coverage_tests"] = supporting(sdk, "../tinkle-sdk-storage/src/timeline/tests.rs::", [
        ("migration_is_atomic_and_heads_use_activity_not_message_ids", "check_guards(&sql)", "Some(outgoing)"),
        ("resumed_tail_needs_fresh_head_and_exact_links_before_completion", "Some((Some(4), true))"),
        ("terminal_bounds_do_not_bridge_sparse_mismatched_or_ineligible_pages", "Some((None, false))"),
        ("masked_middle_page_breaks_continuity_until_authorized_repair", "(Some(6), false)", "(Some(4), true)"),
    ])
    def secondary(key, owner, delegation, test, args, *checks):
        operation = owner_operation(sdk, owner, delegation)
        anchor = test_anchor(sdk, test, *checks, calls=(f".{operation}({args})",))
        rows[key]["secondary_reader"] = dict(owner=owner, test=anchor, scope=rows[key]["application"])

    secondary("Users/GetUserComplete", "contact_reads/users::load_user_profile", "owner,GET_USER_COMPLETE)",
              profile, "42, id", "GET_USER_COMPLETE, p::GetUserCompleteRequest { user_id: id }",
              "fresh.phone_number.is_none()", "error.code(), ErrorCode::NotFound")
    owner_operation(sdk, "self_profile/local::local_self_profile", "scope.read().await?", "checked_profile(")
    owner_operation(sdk, "self_profile::fetch_owner", "GET_USER_COMPLETE", "decode_owner(")
    owner_operation(sdk, "self_profile/local::refresh_profile", ".fetch_owner().await", "scope.commit(slot,row,")
    rows["Users/GetUserComplete"]["local_profile_tests"] = supporting(sdk, "tests/support/self_profile.rs::", [
        ("foreground_revisions_follow_commits_and_survive_cold_offline_restore", "!restored.is_connected()"),
        ("owner_details_share_profile_revision_and_do_not_enter_peer_search", "reader.local_user_profile(42,42)"),
        ("new_hint_during_repair_rejects_the_older_result", "account.local_self_profile()"),
        ("logout_removes_the_committed_profile", "committed_revision(&path), None"),
    ])
    secondary("Messages/GetDialogs", "chats/chat::local_chats", ".chat_list_snapshot(self.chat_owner()?", local,
              "1", "history.revision, chats.revision", "assert!(!c.is_connected().await)")
    secondary("Messages/GetHistory", "chats/chat::local_messages", ".chat_history_snapshot(self.scope.owner,self.key.clone()", local,
              "1", "let history = chat.local_messages(1).await.unwrap()", "assert!(chat.local_messages(1).await.is_err())")


def contact_write_evidence(sdk, rows, record):
    fixture = (sdk / "tests/contact_reads.rs").read_text()
    check_function(fixture, "exchange", "tokio::join!(operation,", "assert_eq!(req.method,method)",
                   "assert_eq!(req.payload,request.encode_to_vec())", "assert!(calls.is_empty())")
    for method, loss in [("Block", "losing_the_original_connection_after_dispatch_leaves_the_attempt_unconfirmed"),
                         ("Unblock", "late_unblock_confirmation_after_denial_is_unconfirmed_on_the_open_socket")]:
        row = rows["Contacts/" + method]
        require(row["execution_owner"] == f"contact_reads::{method.lower()}_user", method)
        row["supporting_tests"] = [test_anchor(sdk, test, "ContactBlockOutcome::Unconfirmed",
                                               calls=(f".{method.lower()}_user(",))
                                   for test in (UNCERTAIN, CONTACT_TESTS + loss)]
    owner_operation(sdk, "contact_reads/writes::write_contacts", "ContactScope::capture(self,owner,method)",
                    "Flight::reserve(&scope)", ".attempt(request.encode_to_vec(),None,project)", ".unwrap_or(unconfirmed)")
    owner_operation(sdk, "contact_reads::attempt", ".call_raw(self.method,request,", "project(&bytes).filter(|_|self.check().is_ok())")
    for method, operation, decoder, test, args, *checks in CONTACT_WRITES:
        key = "Contacts/" + method
        owner = "contact_reads/writes::" + operation
        rpc = "rpc::" + snake(method).upper()
        outcome = ("SavedContacts" if decoder == "saved" else method) + "Outcome"
        reply = "contact_reads/writes/reply::" + decoder
        owner_operation(sdk, owner, f"p::{method}Request{{", f"self.write_contacts(owner,{rpc},",
                        f"reply::{decoder}", f"{outcome}::Unconfirmed")
        owner_operation(sdk, reply, "changed(&mutwire)", f"{outcome}::Confirmed", sync=True)
        # Check one exchange, not just the presence of both saved operations in a shared test.
        exchange = f"exchange( &mut calls, c.{operation}({args}), {rpc}, p::{method}Request"
        record(key, owner, CONTACT_TESTS + test, f"p::{method}Response", f"{outcome}::Confirmed", *checks,
               app=True, trigger=exchange)
        invalid = ("imports_and_adds_reject_foreign_duplicate_or_incomplete_reports" if decoder in ("import", "add")
                   else "deletions_reject_contradictions_foreign_updates_and_ambiguous_wire")
        result = {"DeleteByPhones": "deleted", "ResetSaved": "cleared"}.get(method, "result")
        rows[key].update(application_response_owner=reply, supporting_tests=[
            test_anchor(sdk, CONTACT_TESTS + "invalid_contact_writes_and_foreign_owners_never_dispatch",
                        "ContactWriteError::OwnerMismatch", calls=(f"c.{operation}(43", "assert!(calls.is_empty())")),
            test_anchor(sdk, CONTACT_TESTS + invalid, f"{result}, {outcome}::Unconfirmed",
                        calls=(f"c.{operation}(42, " if method != "ResetSaved" else "c.clear_saved_contacts(42)",
                               f"{rpc}, p::{method}Request")),
        ])
    rows["Contacts/ImportContacts"]["supporting_tests"].extend([
        test_anchor(sdk, CONTACT_TESTS + "full_import_batch_can_return_only_retries_without_an_invalidation",
                    "retry_contacts.len(), 500", calls=("c.import_contacts(42, entries.clone())",)),
        test_anchor(sdk, CONTACT_TESTS + "held_import_rejects_duplicate_dispatch_and_late_confirmation_after_owner_change",
                    "ContactWriteError::InProgress", "ImportContactsOutcome::Unconfirmed",
                    calls=("c.import_contacts(42, entries.clone())", "c.clone().import_contacts(42, entries)", "c.set_principal_user_id(43)")),
    ])
    rows["Contacts/ResetSaved"]["supporting_tests"].append(test_anchor(
        sdk, CONTACT_TESTS + "contact_writes_redact_refusals_and_never_replay_unknown_outcomes",
        "SavedContactsOutcome::Unconfirmed", "ContactWriteError::Client", ".contains(PHONE)",
        calls=("c.clear_saved_contacts(42), rpc::RESET_SAVED, p::ResetSavedRequest",)))


def chat_read_evidence(sdk, rows):
    # Preserve the regression checks, but never count a cfg(test) reader as a live path.
    tests = 'src/chats/remote/tests.rs::'
    history = 'history_and_lookup_use_visible_winners_and_survive_reopen'
    for method, operation, test, markers in [
        ('GetDialogs', 'load_chats', 'list_follows_filtered_pages_and_projects_committed_heads',
         ('first.older', 'item.unread_reaction_count, None', 'first.snapshot.revision')),
        ('GetHistory', 'load_messages', history, ('page.older', 'page.more_available, None', 'page.snapshot.outbox')),
        ('GetMessages', 'lookup_messages', history, ('result.missing_ids, [2, 8]', 'result.snapshot.revision')),
    ]:
        row = rows['Messages/' + method]
        owner = 'chats/remote/fixture::' + operation
        rpc = 'rpc::' + snake(method).upper()
        owner_operation(sdk, owner, rpc, 'read.run(')
        if row['application'] == 'cache-only':
            row['local_snapshot'] = dict(owner=row['application_owner'], test=row['application_test'])
        row['test_only_pages'] = [test_anchor(sdk, tests + test, rpc, *markers, calls=(f'.{operation}(',))]
        row['test_only_pages'].extend(supporting(sdk, tests, [
            ('invalid_requests_and_malformed_pages_do_not_hydrate', rpc),
            ('hidden_updates_evict_older_bodies_across_all_readers', rpc),
        ], f'.{operation}('))

    owner_operation(sdk, 'client::load_dialogs', 'self.fetch_dialogs(req,None,None,true,None).await')
    owner_operation(sdk, 'client::fetch_dialogs', 'caller.messages().get_dialogs(req).await?')
    owner_operation(sdk, 'client::load_dialogs_network_only', 'self.fetch_dialogs(req,None,None,false,None).await')
    owner_operation(sdk, 'mobile_push::mobile_open', 'client.load_dialogs_network_only(scan.request(100)).await?;',
                    'check()?;letmore=scan.advance(&page)?;', 'ifletSome(route)=route(hint,&page)',
                    'if!hint.eligible(self,owner,platform).await?{returnOk(None);}check()?;returnOk(Some(route))')
    rows['Messages/GetDialogs'].update(push_owner='mobile_push::mobile_open', push_test=test_anchor(
        sdk, TOKEN, 'assert_eq!(cursor, "next")', '("channel", "From gateway", "room:42")', calls=(
            'methods::messagesservice::GET_DIALOGS =>', 'p::GetDialogsRequest::decode(req.payload.as_slice())',
            'let r = c.mobile_open(42, &hint, os).await.unwrap().unwrap()',
            'assert!(c.mobile_open(42, &missing, os).await.unwrap().is_none())',
            'revoke.store(true, std::sync::atomic::Ordering::SeqCst); assert!(c.mobile_open(42, &hint, os).await.unwrap().is_none())')))
    owner_operation(sdk, 'client::load_history', 'self.load_history_pages(req,10,None,&mutHashSet::new())')
    owner_operation(sdk, 'client::load_history_page', 'self.load_history_pages(req,1,None,&mutHashSet::new())')
    owner_operation(sdk, 'client::load_history_pages', 'caller.history_users(cur).await?')
    owner_operation(sdk, 'directory::history_users', 'self.messages().get_history(request).await')
    owner_operation(sdk, 'cloud::supervise_cloud', 'ifletOk(generation)=self.session_generation()',
                    'letc=self.for_session_generation(generation.clone()).for_application_scope(epoch,revision)',
                    'if!self.foreground_sync_enabled()', 'self.wait_foreground_sync()=>continue',
                    'letrun=c.cloud_pass(&mgr,format!("user:{owner}"),hint);tokio::select!{_=generation.closed.cancelled()=>{},result=Box::pin(run)')
    owner_operation(sdk, 'updates/messages::message_turn', 'timeout(PAGE_TIME,self.cloud_history(pass,&w,at)).await')
    owner_operation(sdk, 'cloud::cloud_history', '.history_users(p::GetHistoryRequest{target:Some(target),limit:100,offset_id:w.offset,',
                    'crate::chats::history_ops(owner,target,&w.target,&page.messages,', 'fence.check(self)?;',
                    'q.advance(db,&w,progress,next,next_due(progress,now),Some((&ops,&fence.cache)),)')
    rows['Messages/GetHistory'].update(repair_owner='cloud::cloud_history', repair_test=test_anchor(
        sdk, tests + 'foreground_history_withdraws_hidden_bodies_and_files_before_publication', calls=(
            'worker.cloud_history(&pass, &work, 0)', 'held(&mut calls, &mut load, rpc::GET_HISTORY, request)',
            'assert!(changed.revision > initial.revision)', 'chat.local_message_page(None, 10)',
            'assert_eq!(typed.messages[0].file_id, Some(105))', 'assert!(lookup.messages.iter().all(Option::is_none))',
            'assert_eq!(db.load_journal(OWNER, KEY).unwrap(), Some(33))')))
    for method, reader, checks in [
        ('GetDialogs', 'local_chats', ('c.load_dialogs(Default::default())', 'assert_eq!(dialogs.messages, [body(1, 7)])',
                                     'c.local_chats(1)', 'assert_eq!(snapshot.revision, initial.revision)',
                                     '((1 << 53) + 1, None, Some(0))')),
        ('GetHistory', 'local_messages', ('assert_eq!(loaded_history.messages, [body(1, 7)])',
            'tokio::join!(c.load_history_page(req), next(&revisions))', 'assert_eq!(page.unwrap().messages[0].body_revision, Some(8))',
            'let snapshot = chat.local_messages(2)', 'assert_eq!(snapshot.revision, changed.unwrap().revision)',
            'assert_eq!(snapshot.messages[0].kind, K::Poll)')),
    ]:
        row = rows['Messages/' + method]
        require(row['application'] == 'cache-only' and row['execution_test'] == CHAT, f'review hydration: {method}')
        row.update(application='focused', application_owner='chats/chat::' + reader, application_scope='hydrate-to-local',
                   application_test=test_anchor(sdk, CHAT, 'assert_eq!(d.preview.as_ref().unwrap().text, "body 1/7")',
                       'assert_eq!(snapshot.messages[0].text, "Updated question")',
                       calls=(*checks, 'assert_eq!(db.load_journal(OWNER, ROOM).unwrap(), Some(5))')))

    # The direct lookup returns protobuf. Only reaction repair is traced to a committed application read.
    lookup = rows['Messages/GetMessages']
    test_anchor(sdk, lookup['execution_test'], calls=('c.get_messages(room_target(7), ids)', 'resp.messages.len(), 248,',
                'assert_eq!(calls[0].1.len(), 100)', 'assert_eq!(calls[1].1.len(), 100)', 'assert_eq!(calls[2].1.len(), 50)'))
    worker = 'updates/engagement::refresh_engagement'
    owner_operation(sdk, worker, 'ifjob.force_reactions{letrequest=p::GetMessagesRequest{target:Some(target),message_ids:vec![job.message_id],}',
                    'self.update_rpc(GET_MESSAGES,&request).await?', 'reply.reactions.is_none()', 'subject.reply_ops(owner,reply)',
                    'subject.fence.commit_engagement(db,&ops,None)')
    owner_operation(sdk, 'chats/engagement::reply_ops', 'reply.target!=before.target||reply.message_id!=before.message_id',
                    'reply.body_revision<before.body_revision', 'project_message_to_ops(&self.key,reply)', sync=True)
    owner_operation(sdk, 'chats/engagement::local_reactions', 'self.engagement(message_id,', 'message.as_ref().map(summary)')
    require(lookup['application'] == 'open', 'duplicate lookup application')
    lookup.update(repair_owner=worker, application='focused', application_scope='reaction-repair-to-local',
                  application_owner='chats/engagement::local_reactions', application_test=test_anchor(
        sdk, 'src/updates/engagement_repair_tests.rs::dropped_or_lost_engagement_replies_rearm_exact_reads_without_replay',
        calls=('for method in [rpc::SEND_VOTE, rpc::CLOSE_POLL, rpc::SEND_REACTION]', 'for dropped in [false, true]',
               'let reacting = method == rpc::SEND_REACTION', 'chat.replace_reactions(1, replacements(), true, true)',
               'client.start(vec![])', 'rpc::GET_MESSAGES if reacting =>', 'p::GetMessagesRequest::decode(&*r.payload)',
               'assert_eq!((req.target, req.message_ids), (initial.target, vec![1]))', 'messages: vec![reacted(2)]',
               'assert_eq!(chat.local_reactions(1).await.unwrap().results.unwrap().len(), 3)')))


def scoped_command_evidence(sdk, rows, record):
    ack = 'tests/support/own_dialog.rs::owner_acknowledgments_keep_thread_mentions_and_reactions_separate'
    owner = 'own_dialog::own_dialog_command'
    owner_operation(sdk, owner, '.set_draft(', '.legacy_read(owner,incarnation,target.ok_or_else(invalid)?,read)')
    owner_operation(sdk, 'chats/unread::legacy_read', '.dispatch_read(owner,Request{target,root,kind},id,proof)')
    for method in ('MarkHistoryRead', 'ReadThread', 'ReadMentions', 'ReadReactions'):
        caller = 'chats/unread::dispatch_read'
        owner_operation(sdk, caller, f'.{snake(method)}(p::{method}Request{{', '.queue_read_repair(')
        rows['Messages/' + method]['rpc_caller'] = caller
    for method in ('ReadThread', 'ReadMentions', 'ReadReactions'):
        record('Messages/' + method, owner, ack, 'm::' + snake(method).upper(), f'p::{method}Request',
               'assert_eq!(req.payload, expected)', 'Outcome::Confirmed', 'Outcome::Rejected',
               'Outcome::Unconfirmed', 'receipt.snapshot.is_none()', 'row.read_inbox_max_id, 8', app=True)

    fixture = (sdk / 'tests/support/community.rs').read_text()
    check_function(fixture, 'exercise', 'command(&client,71)', 'assert_eq!(req.method,method)',
                   'req.payload==request.encode_to_vec()', 'ErrorCode::PermissionDenied',
                   'req.payload==original.1', 'Err(SendError::Busy)', 'assert_eq!(count(),0,')
    for key, operation, test in [
        ('Messages/CreateChat', 'create_owned_group', 'create_group_checks_owner_and_missing_members'),
        ('Messages/StartBot', 'start_private_bot', 'start_bot_requires_private_message'),
        ('Messages/SendReaction', 'set_message_reaction', 'reaction_set_and_remove_require_matching_message'),
        ('Boosts/ApplyBoosts', 'change_boost_assignment', 'boost_release_and_assignment_check_both_revisions'),
        ('Social/EditDaily', 'edit_owned_publication', 'edit_daily_and_post_preserve_caption_and_audience'),
        ('Social/EditPost', 'edit_owned_publication', 'edit_daily_and_post_preserve_caption_and_audience'),
        ('Social/DeleteDaily', 'delete_owned_publication', 'delete_daily_and_post_require_decoded_success'),
        ('Social/DeletePost', 'delete_owned_publication', 'delete_daily_and_post_require_decoded_success'),
        ('Social/SaveDailyAsPost', 'save_owned_daily', 'save_daily_as_post_requires_positive_receipt'),
        ('Social/MarkDailySeen', 'mark_viewed_daily', 'mark_daily_seen_requires_decoded_success'),
    ]:
        method = key.split('/')[1]
        owner = 'community::' + operation
        owner_operation(sdk, owner, f'.{snake(method)}(r)')
        record(key, owner, 'tests/support/community.rs::community_' + test,
               'exercise(', '::' + snake(method).upper(), f'p::{method}Request', 'SendError::InvalidRequest', app=True)

    direct = 'tests/support/direct_calls.rs::'
    record('Calls/CancelCall', 'direct_calls/control::finish',
           direct + 'cancel_call_releases_selected_caller_after_ended_readback',
           'm::CANCEL_CALL', 'State::Ended', 'cmd.selected().await.unwrap(), None')
    for method, denied in [('AcknowledgeIncomingCall', 'acknowledgement_never_selects_or_accepts'),
                           ('AcceptCall', 'accept_releases_selection_after_ringing_readback')]:
        key = 'Calls/' + method
        owner_operation(sdk, 'direct_calls::answer', f'.{snake(method)}(')
        record(key, 'direct_calls::answer', direct + 'answer_acknowledges_before_accept_and_opens_fresh_callee_lane',
               'm::ACKNOWLEDGE_INCOMING_CALL, m::ACCEPT_CALL', 'assert!(!lane.caller())',
               'cmd.selected().await.unwrap(), Some(84)', app=method == 'AcceptCall')
        rows[key]['supporting_tests'] = [test_anchor(sdk, direct + 'answer_denied_' + denied,
            'm::' + snake(method).upper(), 'ErrorCode::PermissionDenied', 'cmd.selected().await.unwrap(), None',
            calls=('.answer(',))]
    group = 'tests/support/group_management.rs::'
    for method in ('StartScheduledGroupCall', 'CancelScheduledGroupCall'):
        owner_operation(sdk, 'group_membership/management::resolve', f'.{snake(method)}(*r)')
        record('Calls/' + method, 'group_membership/management::confirm',
               group + 'scheduled_start_and_cancel_require_exact_revision_and_read_back_once',
               'm::' + snake(method).upper(), 'confirm(command(2))', 'assert_eq!(outcome, expected)',
               'm::GET_GROUP_CALL, method, m::GET_GROUP_CALL', app=True)
    rows['Calls/StartScheduledGroupCall']['supporting_tests'] = [test_anchor(sdk,
        group + 'scheduled_start_denial_reads_back_scheduled_without_retry', 'Outcome::Scheduled', calls=('.confirm(',))]


def chat_command_evidence(sdk, rows, record):
    owner = 'own_dialog::own_dialog_command'
    placement = PLACEMENT + 'desired_pin_and_space_repair_unfiltered_without_replaying_uncertain_writes'
    for method, field, positive, lost in [
        ('SetDialogPin', 'pinned', 'pin(true)', 'pin(false)'),
        ('MoveDialogToSpace', 'space_id', 'mov(i64::MAX)', 'mov(0)'),
    ]:
        owner_operation(sdk, owner, f'api.{snake(method)}(p::{method}Request{{target,{field}}})')
        record('Messages/' + method, owner, placement, f'({positive}, false)', f'({lost}, true)',
               f'p::{method}Request {{ target, {field} }}; (rpc::{snake(method).upper()}, request.encode_to_vec())',
               '(Outcome::Confirmed, false) | (Outcome::Unconfirmed, true)', app=True,
               calls=('c.own_dialog_command(42, peer(), command)', 'assert_eq!((r.method.as_str(), r.payload), expected)',
                      'assert_eq!(receipt.snapshot.unwrap().dialog, current)', 'assert_eq!(local(&c).await.dialog, current)'))
    rows['Messages/SetDialogPin']['supporting_tests'] = supporting(sdk, PLACEMENT, [
        ('cancelled_pin_and_readback_leave_only_session_read_demand', 'drop(run)', 'local(&c).await.dialog, repaired'),
        ('denied_pin_withdraws_the_private_snapshot_without_a_retry', 'ErrorCode::PermissionDenied', 'Outcome::Rejected'),
    ], 'c.own_dialog_command(', 'server.request(rpc::SET_DIALOG_PIN,')
    rows['Messages/MoveDialogToSpace']['supporting_tests'] = supporting(sdk, PLACEMENT, [
        ('held_move_cannot_hydrate_a_replaced_owner_or_cache', 'db.clear_principal(OWNER)', 'result.unwrap().snapshot.is_none()'),
        ('transport_loss_after_move_does_not_replay_on_a_fresh_session', 'Outcome::Unconfirmed', 'local(&c).await.dialog, committed'),
    ], 'c.own_dialog_command(', 'server.request(rpc::MOVE_DIALOG_TO_SPACE,')
    rows['Messages/SetDraft']['supporting_tests'] = supporting(sdk, PLACEMENT, [
        ('local_basis_conditions_save_and_clear_across_competition_and_recreation', 'expected_draft_revision: Some(0)',
         'expected_dialog_id: Some(3)', 'Outcome::Stale', 'reopened.dialog, cleared'),
        ('plain_save_preserves_formatted_and_reply_drafts_until_explicit_clear', 'draft.reply_to_message_id = i64::MAX',
         'Outcome::Rejected', 'draft: None', 'expected_draft_revision: Some(revision)'),
        ('draft_clear_zero_loses_race_without_rebasing_or_retrying', 'ErrorCode::FailedPrecondition',
         'expected_draft_revision: Some(0)', 'local(&c).await.dialog, competing'),
    ], 'c.own_dialog_command(42, peer(), clear)', 'server.request(rpc::SET_DRAFT, request)')

    owner_operation(sdk, 'chats/unread::acknowledge', 'caller.dispatch_read(owner,request,id,proof)', 'repair?;')
    for method, call in [('MarkHistoryRead', 'chat.read_through(ROOT)'), ('ReadThread', 'thread.read_through(REPLY)'),
                         ('ReadMentions', 'thread.acknowledge_mentions()'), ('ReadReactions', 'thread.acknowledge_reactions()')]:
        rows['Messages/' + method]['supporting_tests'] = [test_anchor(
            sdk, UNREAD + 'explicit_commands_have_distinct_routes_and_never_infer_zero',
            'thread.local_read_state().await.unwrap().read_inbox_max_id, None', 'f.checkpoint(b"cut")',
            calls=(f'command!( {call}, rpc::{snake(method).upper()}, p::{method}Request',
                   'receive(&mut f.calls, $method)', 'assert_eq!(r.payload, $req.encode_to_vec())',
                   'assert_eq!(result.unwrap(), $ok)'))]

    history = 'chats/history_deletion::'
    owner_operation(sdk, history + 'start_history_deletion', 'self.history_step(Step::Start(selection))')
    owner_operation(sdk, history + 'resume_history_deletion', 'self.history_step(Step::Resume(operation_id))')
    rows['Messages/DeleteHistory']['supporting_tests'] = supporting(sdk, 'tests/support/history_deletion.rs::', [
        ('cancel_reopen_offline_resume_exact_selection_and_finish_once', 'req.method, messagesservice::DELETE_HISTORY',
         'assert_eq!(bytes, req.payload)', 'done.state, Completed', 'done.processed_count, Some(u64::MAX)', 'tombstones, 0'),
        ('refused_continuations_preserve_ambiguous_and_confirmed_progress', 'saved.state, Pending', 'rejected.state, Rejected'),
    ], 'chat.start_history_deletion(', 'chat.resume_history_deletion(id.clone())', 'chat.local_history_deletion()')

    module = 'chats/mutations::'
    check_function((sdk / 'src/chats/remote/tests.rs').read_text(), 'held',
                   'assert_eq!(req.method,method)', 'assert_eq!(req.payload,request.encode_to_vec())')
    owner_operation(sdk, module + 'mutate', 'fence.commit_message_updates(',
                    'call_with_withdrawals(&caller,method,request,30_000,&mutupdates)',
                    'receipt(&mutreply)', 'updates=std::mem::take(entries(&mutreply))',
                    'Err(error)ifupdates.is_empty()=>returnErr(sanitized(error)),Err(error)=>Err(sanitized(error))',
                    'ifcheck().is_ok(){generation.activity.withdraw(&updates);}ifvalue.is_err()', 'send.send(updates)')
    owner_operation(sdk, module + 'edit_message', 'self.edit_message_content(')
    owner_operation(sdk, module + 'clear_shared_pins', 'self.clear_pins(None,cancel)')
    pins = 'pins_are_independent_and_clear_uses_exact_chat_or_root'
    for method, operation, dispatch, fixture, call, *checks in [
        ('EditMessage', 'edit_message', 'edit_message_content', 'edit_preserves_presence_and_applies_exact_disclosure_only',
         'chat.edit_message(ID, patch, None)', 'suppress_link_preview: suppress', 'assert_eq!(work.await.unwrap(), revision)',
         'assert_eq!(p::Message::decode(&*bytes).unwrap(), current)'),
        ('DeleteMessages', 'delete_messages', 'delete_messages', 'selected_counts_never_identify_removals',
         'chat.delete_messages(ids.clone(), mode, None)', 'revoke: Some(revoke)', 'assert_eq!(work.await.unwrap(), count)',
         'db.cached_message_ids(OWNER, KEY).unwrap(), if revoke { vec![8] } else { vec![7, 8, ID] }'),
        ('SetMessagePin', 'set_message_pin', 'set_message_pin', pins, 'chat.set_message_pin(ID, scope, pinned, Some(false), None)',
         'pin_scope: Some(wire as i32)', 'unpin: Some(!pinned)', 'assert_eq!( chat.local_message_pins(ID).await.unwrap(), Some(MessagePins { shared: current.pinned, personal: current.personal_pin,'),
        ('UnpinAllMessages', 'clear_shared_pins', 'clear_pins', pins, 'chat.clear_shared_pins(None).await',
         'thread.clear_shared_pins(None).await', 'thread_root_id: root', 'assert_eq!(work.await.unwrap(), 4)',
         'chat.local_message_pins(ID).await.unwrap().unwrap().personal, Some(true)'),
    ]:
        rpc = 'rpc::' + snake(method).upper()
        owner_operation(sdk, module + dispatch, f'self.mutate({rpc},&request,', f'&mutp::{method}Response')
        record('Messages/' + method, module + operation, MUTATIONS + fixture, f'p::{method}Response {{', app=True,
               calls=(call, f'held( &mut calls, &mut work, {rpc}, p::{method}Request {{', *checks))
        rows['Messages/' + method]['supporting_tests'] = [test_anchor(
            sdk, CONTENT_EDITS + 'rejected_pin_and_invalid_receipts_preserve_access_and_terminal_removal',
            'Err(TinkleError::Codec(_))', 'db.cached_message_ids(OWNER, room).unwrap().is_empty()',
            calls=('assert_eq!(request.method, method)', f'{rpc} => p::{method}Response {{'))]
    rows['Messages/EditMessage']['supporting_tests'] += supporting(sdk, CONTENT_EDITS, [
        ('entity_patch_requires_text_and_exact_utf16_ranges_and_reply', 'entities.pop()', 'work.await.unwrap(), 3'),
        ('replacement_uses_only_completed_preparation_and_fresh_uploader_proof', 'files::GET_FILE_INFO', 'work.await.is_ok(), case == "valid"'),
    ], '.edit_message_content(', 'rpc::EDIT_MESSAGE')
    for method in ('EditMessage', 'DeleteMessages'):
        rows['Messages/' + method]['supporting_tests'].append(test_anchor(
            sdk, CONTENT_EDITS + 'edit_and_selected_delete_cancellation_never_publish_late_replies_or_resend',
            'for edit in [false, true]', 'for drop_waiter in [false, true]', 'SyntraError::Cancelled',
            calls=(f'chat.{snake(method)}(', f'rpc::{snake(method).upper()}, p::{method}Request',
                   'drop(work)', 'token.cancel()', 'assert!(calls.try_recv().is_err())')))

    vote = ENGAGEMENT + 'opaque_multivote_retract_and_sender_close_are_fenced_and_local'
    for method, operation, argument, call, *checks in [
        ('SendVote', 'vote_poll', 'Some(handles)', 'chat.vote_poll(2, handles)',
         '[&[0, 255], &[255, 0]]', 'assert!(r.options.is_empty())', 'a.chosen == Some(voting)'),
        ('ClosePoll', 'close_poll', 'None', 'chat.close_poll(2)',
         '.unwrap() .message_id, 2', 'assert!(poll.closed && !poll.can_close)'),
    ]:
        owner = 'chats/engagement::' + operation
        owner_operation(sdk, owner, f'self.change_poll(message_id,{argument})')
        owner_operation(sdk, 'chats/engagement::change_poll', f'.{snake(method)}(p::{method}Request{{')
        rpc = 'rpc::' + snake(method).upper()
        record('Messages/' + method, owner, vote, 'checkpoint(), Some(b"cut"', app=True,
               calls=(f'tokio::join!({call}, async', f'assert_eq!(request.method, {rpc})',
                      f'p::{method}Request::decode(&*request.payload)', f'p::{method}Response {{', *checks))
        rows['Messages/' + method]['supporting_tests'] = [test_anchor(
            sdk, ENGAGEMENT + 'quiz_denied_mismatched_and_final_votes_do_not_disclose_or_replay',
            'Err(SendError::Conflict)' if method == 'SendVote' else '!message.contains("sensitive")',
            calls=(f'chat.{operation}(', f'assert_eq!(r.method, {rpc})'))]
    owner_operation(sdk, 'chats/engagement::replace_reactions', 'community::engagement::replace(')
    owner_operation(sdk, 'community/engagement::replace', '.send_reaction(frozen)')
    rows['Messages/SendReaction']['supporting_tests'] = supporting(sdk, ENGAGEMENT, [
        ('exact_reaction_retry_survives_rollback_and_conflicts_on_changed_effects', 'assert_eq!(original, request.payload)',
         'Err(SendError::Conflict)', 'chat.local_reactions(1).await.unwrap().results.unwrap().len(), 3'),
    ], 'chat.replace_reactions(1, replacements(), true, true)', 'assert_eq!(request.method, rpc::SEND_REACTION)')


def chat_repair_evidence(sdk, rows, record):
    # Workers perform retrieval. The public application operation reads the committed projection.
    owner_operation(sdk, 'client::start', '.supervise(sig_rx,shutdown_rx)')
    owner_operation(sdk, 'client::supervise', 'self.supervise_chat_lists()')
    owner_operation(sdk, 'updates/unread::supervise_chat_lists', 'reader.run_unread(&generation)',
                    'reader.run_participants()', 'reader.run_engagement()')

    def repair(method, worker, trigger, anchor, reader, read, result, *requests):
        key = 'Messages/' + method
        record(key, worker, anchor, result, trigger=trigger, calls=(*requests, read, result))
        operation = owner_operation(sdk, reader)
        require(read.startswith('chat.' + operation + '('), f'wrong local reader: {method}')
        row = rows[key]
        require(row['application'] == 'open', f'duplicate application: {key}')
        row.update(application='focused', application_scope='repair-to-local', application_owner=reader,
                   application_test=anchor)

    unread = 'updates/unread::'
    owner_operation(sdk, unread + 'run_unread', 'self.repair_unread(owner,job)')
    owner_operation(sdk, unread + 'fetch_unread', 'ifletSome(root)=req.root{',
                    '.update_rpc(rpc::LIST_THREAD_MESSAGES,&p::ListThreadMessagesRequest{target,message_id:root,limit:32,',
                    'inbox:page.read_inbox_max_id,outbox:page.read_outbox_max_id')
    owner_operation(sdk, 'updates/thread_tests::list_page', 'assert_eq!(r.method,LIST_THREAD_MESSAGES)',
                    'assert_eq!(p::ListThreadMessagesRequest::decode(&*r.payload).unwrap(),'
                    'p::ListThreadMessagesRequest{target:target(key),message_id:ROOT,offset_id,limit:32,')
    owner_operation(sdk, 'chats/threads::local_messages', 'self.local_page(cursor,limit).await')
    owner_operation(sdk, 'chats/unread::local_read_state', '$chat.read_state($root).await')
    owner_operation(sdk, 'chats/unread::read_state', '.local_thread(cache.principal,&deployment,&req.target,root,None,0)',
                    'state.read_inbox_max_id=summary.inbox')
    require('read_api!(MessageThread,self,self.chat,Some(self.root_id));' in
            compact(flow_source((sdk / 'src/chats/unread.rs').read_text())), 'missing thread read-state binding')
    thread = UNREAD + 'changed_thread_coalesces_with_direction_and_invalid_membership_cannot_publish'
    record('Messages/ListThreadMessages', unread + 'fetch_unread', thread, 'change: Some(changed(DM))',
           trigger='f.client.start(vec![])', calls=('list_page(&mut f.calls, DM, None, listed(DM))',
           'bodies( &mut f.calls, DM, &[ROOT, REPLY]', 'drained(&f.sql)', 'chat.thread(ROOT).unwrap().local_read_state()',
           'assert_eq!(state.read_inbox_max_id, Some(0))', 'assert_eq!(state.unread_count, None)'))
    rows['Messages/ListThreadMessages'].update(application='focused', application_scope='repair-to-local',
        application_owner='chats/unread::local_read_state', application_test=thread)
    # Local browsing is not execution of the compatibility Search RPC.
    search = 'chats/messages::search_local_messages'
    owner_operation(sdk, search, 'self.chat_snapshot(self.chat_owner()?,rpc::SEARCH,', 'cache.search_page(',
                    forbidden=('.call_raw(', '.search(', '.update_rpc('))
    rows['Messages/Search']['local_snapshot'] = dict(owner=search, test=test_anchor(
        sdk, 'src/chats/messages/tests.rs::connected_reads_including_misses_dispatch_no_message_calls', calls=(
            'for expected in [0, 1]', '.search_local_messages(Default::default(), None, 2)',
            'assert_eq!(search.messages.len(), expected)', 'assert_eq!(search.revision, page.revision)',
            'received.try_recv(), Err(tokio::sync::mpsc::error::TryRecvError::Empty)')))
    owner_operation(sdk, unread + 'repair_unread', 'self.fetch_unread(owner,job.request())',
                    'job.commit(db,&pages,summary,&ids,||{caller.check_owner_read(Some(owner)).is_ok()})',
                    'self.withdraw_denied_unread(owner,job)')
    owner_operation(sdk, unread + 'withdraw_denied_unread', 'job.denied(&db,',
                    'caller.session_state.denied()')
    owner_operation(sdk, unread + 'fetch_unread', '.unread_wire(&principal,t,req.root,req.kind,offset,32)')
    fixture = (sdk / 'src/updates/unread_tests.rs').read_text()
    check_function(fixture, 'receive', 'assert_eq!(r.method,method)')
    check_function(fixture, 'mentions', 'receive(calls,rpc::GET_UNREAD_MENTIONS)', 'thread_root_id:root,offset_id,limit:32')
    for kind, anchor, trigger, request, result in [
        ('Mentions', UNREAD + 'cold_foreground_discovers_positive_chat_membership_without_an_observer',
         'f.client.start_foreground_sync()', 'rpc::GET_UNREAD_MENTIONS =>',
         'assert_eq!( chat.local_unread_mentions(None, 1).await.unwrap().messages[0].message_id, REPLY )'),
        ('Reactions', CHAT_UNREAD, 'f.client.start(vec![])', 'receive(&mut f.calls, rpc::GET_UNREAD_REACTIONS)',
         'assert_eq!( chat.local_unread_reactions(None, 1) .await .unwrap() .total_count, Some(0) )'),
    ]:
        method = 'GetUnread' + kind
        reader = 'chats/unread::local_unread_' + kind.lower()
        owner_operation(sdk, reader, f'$chat.unread_page($root,Kind::{kind},cursor,limit)')
        owner_operation(sdk, unread + 'unread_wire', f'self.update_rpc(rpc::{snake(method).upper()},&p::{method}Request{{')
        repair(method, unread + 'unread_wire', trigger, anchor, reader, f'chat.local_unread_{kind.lower()}(None, 1)',
               result, request, f'assert_eq!( p::{method}Request::decode(&*r.payload).unwrap(), p::{method}Request {{ target: target(DM), limit: 32,',
               'drained(&f.sql).await')

    participant = 'updates/participants::'
    owner_operation(sdk, participant + 'run_participants',
                    'letdiscover=self.foreground_sync_enabled()&&!self.committed_sync_enabled()',
                    '.repair_participants(owner,jobs,discover)')
    owner_operation(sdk, participant + 'repair_participants', '.update_rpc(rpc::BATCH_GET_MESSAGE_REACTIONS,&req)',
                    'data.summary=summaries.remove(&m.message_id)', 'self.participant_lists(owner,&job,&body,&mutdata)',
                    'job.commit(db,projection,')
    owner_operation(sdk, 'chats/engagement::local_reactions', 'participants::supplement(cache,&deployment,&key,m)')
    repair('BatchGetMessageReactions', participant + 'repair_participants', 'reader.repair_participants(42, jobs, true)',
           PARTICIPANTS + 'participants_batch_supplements_only_absent_summaries_and_caps_prefix',
           'chats/engagement::local_reactions', 'chat.local_reactions(1).await.unwrap().results.unwrap()',
           'assert_eq!(summary.len(), 3)', 'assert_eq!(req.method, rpc::BATCH_GET_MESSAGE_REACTIONS)',
           'p::BatchGetMessageReactionsRequest::decode(&*req.payload)', 'assert_eq!(req.message_ids, [1, 3])',
           'assert_eq!((list.coverage, list.total_count), (Partial, Some(6)))')
    lists = PARTICIPANTS + 'participants_repair_without_browsing_then_page_filter_and_invalidate_locally'
    for method, operation, args, result, selector in [
        ('ListMessageReactions', 'local_reactors', '1, custom(), None, 1', 'page.reactors[0].peer_id, i64::MAX',
         'assert_eq!(req.message_id, 1); assert_eq!(req.offset.as_deref(), prior); assert!(req.reaction.is_none())'),
        ('GetPollVotes', 'local_poll_voters', '2, None, None, 2', 'all.voters, [i64::MAX, 42]',
         'assert_eq!(req.message_id, 2); assert!(req.option.is_none())'),
    ]:
        rpc = 'rpc::' + snake(method).upper()
        owner_operation(sdk, participant + 'participant_lists', f'letreq=p::{method}Request{{', f'self.update_rpc({rpc},&req)')
        owner_operation(sdk, 'chats/participants::' + operation, f'.cache_read_admission({rpc},', 'supplement(cache,')
        repair(method, participant + 'participant_lists', 'reader.run_participants()', lists,
               'chats/participants::' + operation, f'chat.{operation}({args})', f'assert_eq!({result})',
               f'assert_eq!(req.method, {rpc})', f'p::{method}Request::decode(&*req.payload)', selector, 'until_checked(sql, 2)')
    rows['Messages/GetPollVotes']['supporting_tests'] = supporting(sdk, PARTICIPANTS, [
        ('participants_session_start_repairs_before_first_read_and_reopens_offline', 'client.start(vec![])',
         'tail.voters, [42]', '!offline.is_connected().await'),
        ('participants_reject_malformed_denied_and_late_poll_pages', 'ErrorCode::PermissionDenied', 'page.voters.is_empty(), case != 1'),
    ], 'assert_eq!(req.method, rpc::GET_POLL_VOTES)', 'chat.local_poll_voters(')

    owner_operation(sdk, 'updates/engagement::run_engagement', '.refresh_engagement(owner,&deployment,job)')
    owner_operation(sdk, 'updates/engagement::refresh_engagement', 'self.update_rpc(GET_POLL_RESULTS,&req)',
                    'valid_poll_change(&reply)', 'same_poll(old,p)', 'subject.fence.fill_poll_results(',
                    'subject.fence.commit_engagement(db,&ops,None)', 'self.fetch_recent_reactions(owner)',
                    'db.commit_recent_reactions(')
    check_function((sdk / 'src/updates/engagement_refresh_tests.rs').read_text(), 'answer_poll',
                   'assert_eq!(r.method,rpc::GET_POLL_RESULTS)', 'p::GetPollResultsRequest::decode(&*r.payload)',
                   'assert_eq!((req.target,req.message_id),(message.target,2))')
    repair('GetPollResults', 'updates/engagement::refresh_engagement', 'client.start(vec![])',
           REFRESH + 'production_supervisor_fills_missing_poll_and_repairs_changed_aggregate',
           'chats/engagement::local_poll', 'chat.local_poll(2).await.unwrap().poll.unwrap()',
           'assert_eq!(poll.total_voters, Some(1))', 'answer_poll(calls, poll_body(1, true, &[], false))',
           'assert_eq!(poll.total_voters, Some(0))', 'answer_poll(calls, poll_body(2, true, &[1], false))',
           'assert_eq!(poll.options[1].correct, Some(false))')


def channel_evidence(sdk, rows, record):
    module = 'chats/mutations/channel::'
    require('modchannel;' in compact(flow_source((sdk / 'src/chats/mutations.rs').read_text())) and
            '#[path="updates/channel.rs"]modchannel;' in compact(flow_source((sdk / 'src/updates.rs').read_text())),
            'missing channel module')
    owner_operation(sdk, module + 'is_channel', 'ifroom.chat_id!=row.chat_id{returnNone;}',
                    'p::ChatType::Group=>Some(false),p::ChatType::Channel|p::ChatType::Broadcast=>Some(true),_=>None', sync=True)
    owner_operation(sdk, module + 'channel_selection', '!(1..=MAX_MESSAGE_IDS_PER_REQUEST).contains(&ids.len())',
                    'id<=0||!seen.insert(id)', 'row.as_ref().and_then(is_channel)!=Some(true)',
                    '(method!=rpc::DELETE_CHANNEL_MESSAGES).then_some(ids[0])',
                    'letSome(anchor)=cache.exact_message(&key,target,mid)?else{returnOk(None);}',
                    'ifmethod==rpc::DELETE_CHANNEL_HISTORY{through_seq=Some(anchor.accept_seq);}',
                    'channel_reads:Some(ChannelReads{ids:ids.to_vec(),through_seq,})')
    owner_operation(sdk, 'chats/mutations::mutate', 'generation.channel_dispatch.clone().read_owned()',
                    'repair.channel_reads.clone_from(&channel_reads)', 'let_keep=(permit,producer,dispatch);',
                    'fence.reserve_channel_work(&store,&deployment,&key,&reads,true,current)',
                    '.apply_message_updates(Some((owner,proof)),&updates,&mgr)', 'repair.rearm().await?;',
                    'ifvalue.is_err(){usep::update::Change;updates.retain(|u|{',
                    'Some(Change::MessagesRemoved(_)|Change::ConversationAccessChanged(_))',
                    'route_message_hints(&worker,&socket,&updates)')
    owner_operation(sdk, 'service_catalog::check_domain', 'revision!=generation.source_revision',
                    '!caller.session_state.active_on(generation)', '!Arc::ptr_eq(&caller.session_generation()?,generation)',
                    '.bound_transfer_generation().is_none_or(|g|!Arc::ptr_eq(g,generation))', sync=True)
    for route, withdrawal in [('route_domain_hints', 'generation.activity.withdraw(entries);'), ('route_message_hints', '')]:
        owner_operation(sdk, 'service_catalog::' + route, 'check_domain(caller,generation)?;' + withdrawal +
                        'route_hints(caller,generation,Reply::Domain,entries).await')
    owner_operation(sdk, 'chats/mutations::rearm_with_engagement',
                    'self.proof.reserve_channel_work(&db,&self.deployment,&self.target,reads,false,||self.current(),)')
    visible = CHANNEL + 'only_visible_channel_anchors_and_bounded_selections_dispatch'
    test_anchor(sdk, visible, calls=('wrong.read_channel_through(ID).await.is_err()',
                'wrong.clear_channel_history(ID, ForMe, None).await.is_err()', 'vec![ID, ID], (1..=101).collect()',
                'assert!(chat.delete_channel_messages(ids, None).await.is_err())',
                'assert!(c .channels() .get_channel_messages(Default::default()) .await .is_err())',
                'assert!(!db.message_repairs_pending(OWNER, &deployment).unwrap()); assert!(calls.is_empty())'))
    invalid = test_anchor(sdk, CHANNEL + 'contradictory_channel_receipts_cannot_confirm_a_mutation',
                          calls=('ch::DELETE_CHANNEL_MESSAGES, delete(vec![9])', 'vec![10, 4, 8, 2, 8, 1]',
                                 'assert!(matches!(work.await, Err(TinkleError::Codec(_)))); }',
                                 'ch::READ_CHANNEL_HISTORY, request) .await .send(Outcome::Payload(vec![8, 2])) '
                                 '.unwrap(); assert!(matches!(work.await, Err(TinkleError::Codec(_))))'))
    cancelled = test_anchor(sdk, CHANNEL + 'cancellation_denial_and_replacement_fence_late_effects',
                            'assert_eq!(pending(), action != "wipe")', calls=(
                                '.clear_channel_history(ID, ForEveryone, Some(early)) .await .is_err()',
                                'chat.delete_channel_messages(vec![ID], Some(token.clone()))', 'token.cancel()',
                                'assert_eq!(work.await.unwrap_err().code(), ErrorCode::Cancelled)',
                                'assert_eq!(e.code(), ErrorCode::PermissionDenied)', 'assert!(calls.is_empty())'))
    for method, operation, selection, fields, result, support, checks in [
        ('ReadChannelHistory', 'read_channel_through', '&[message_id],rpc::READ_CHANNEL_HISTORY,None', 'max_id:message_id,', 'success', invalid,
         ('for success in [false, true]', 'chat.read_channel_through(ID)', 'channel_id: 7, max_id: ID,',
          'assert!(state.read_inbox_max_id.is_none())', 'assert_eq!(job.unwrap().request().target, ROOM)')),
        ('DeleteChannelHistory', 'clear_channel_history', '&[max_id],rpc::DELETE_CHANNEL_HISTORY,cancel.as_ref()',
         'max_id,for_everyone:Some(scope==ChannelHistoryScope::ForEveryone),', 'all', cancelled,
         ('[(ForMe, false), (ForEveryone, true)]', 'chat.clear_channel_history(30, scope, None)',
          'channel_id: 7, max_id: 30, for_everyone: Some(all)', 'success: all',
          'assert_eq!(db.cached_message_ids(OWNER, ROOM).unwrap(), [9, 30, ID])')),
    ]:
        key = 'Channels/' + method
        rpc = snake(method).upper()
        owner_operation(sdk, module + operation, f'.channel_selection({selection})',
                        f'self.mutate(rpc::{rpc},&p::{method}Request{{channel_id,{fields}}}',
                        f'Some(selected),|r:&mutp::{method}Response|&mutr.updates,|r|Ok(r.success)')
        record(key, module + operation, visible, f'p::{method}Request {{', app=True,
               calls=(*checks, f'held(&mut calls, &mut work, ch::{rpc}, request).await, p::{method}Response {{',
                      f'assert_eq!(work.await.unwrap(), {result})', 'assert_eq!(db.load_journal(OWNER, ROOM).unwrap(), Some(71))'))
        rows[key]['supporting_tests'] = [support]

    delete = module + 'delete_channel_messages'
    owner_operation(sdk, delete, '.channel_selection(&message_ids,rpc::DELETE_CHANNEL_MESSAGES,cancel.as_ref())', 'letcount=message_ids.len();',
                    'self.mutate(rpc::DELETE_CHANNEL_MESSAGES,&p::DeleteChannelMessagesRequest{channel_id,message_ids,},cancel,Some(selected)',
                    'r.updates.append(&mutaffected.updates)', 'r.affected.as_ref().ok_or_else(invalid)?.deleted_count',
                    'u32::try_from(n).ok().filter(|&n|nasusize<=count)')
    fixture = flow_source((sdk / 'src/chats/mutations/channel_tests.rs').read_text())
    require('constID:i64=9_007_199_254_740_993;' in compact(fixture), 'review wide channel ID')
    check_function(fixture, 'delete', 'p::DeleteChannelMessagesRequest{channel_id:7,message_ids:ids,}', sync=True)
    key = 'Channels/DeleteChannelMessages'
    record(key, delete, CHANNEL + 'affected_count_is_not_identity_and_withdrawals_survive_invalid_receipts',
           '[None, Some(-1), Some(101), Some(0), Some(1), Some(100)]', app=True, calls=(
               'let ids: Vec<_> = (1..100).chain([ID]).collect()', 'chat.delete_channel_messages(ids.clone(), None)',
               'held( &mut calls, &mut work, ch::DELETE_CHANNEL_MESSAGES, delete(ids), )',
               'let count_only = matches!(n, Some(0 | 100))', 'vec![removed(ID)]', 'vec![removed(9), removed(0)]',
               'Some(v @ 0..=100) => assert_eq!(result.unwrap(), v as u32)', 'Err(TinkleError::Codec(_))',
               'if count_only { vec![9, 30, ID] } else if n.is_none() { vec![30, ID] } else { vec![30] }',
               'assert_eq!(db.cached_message_ids(OWNER, ROOM).unwrap(), expected)'))
    rows[key].update(supporting_tests=[visible, invalid, cancelled], response_test=test_anchor(
        sdk, CHANNEL + 'compatibility_reply_routes_both_lists_without_rewriting_the_receipt', calls=(
            'api.delete_channel_messages(request.clone())', 'ch::DELETE_CHANNEL_MESSAGES, request)',
            'updates: vec![removed(9)], }), updates: vec![removed(ID)]', 'assert_eq!(work.await.unwrap(), response)',
            'assert_eq!(db.cached_message_ids(OWNER, ROOM).unwrap(), [30])')))

    channel_repair_evidence(sdk, rows, record, fixture)
    withdrawal = test_anchor(sdk, CHANNEL_REPAIR + 'false_and_invalid_replies_withdraw_activity_in_both_envelopes', calls=(
        'chat.read_channel_through(ID)', 'ch::READ_CHANNEL_HISTORY, request)', 'assert!(!read.await.unwrap())',
        'chat.delete_channel_messages(vec![9], None)', 'ch::DELETE_CHANNEL_MESSAGES, delete(vec![9])',
        'Change::ChatMembersChanged(', 'Change::ChatMemberPermissionsChanged(', 'Err(TinkleError::Codec(_))',
        'assert!(other.observe_activity().await.is_err())', 'assert!(third.observe_activity().await.is_err())',
        'assert!(direct.observe_activity().await.is_ok())'))
    rows['Channels/ReadChannelHistory']['supporting_tests'].append(withdrawal)
    rows[key]['supporting_tests'].extend([withdrawal, test_anchor(
        sdk, CHANNEL_REPAIR + 'bad_count_salvages_only_independently_framed_withdrawals', calls=(
            '(false, joined([scalar(1, 1), scalar(1, 0)]))', '(true, scalar(1, 1 << 32))',
            'c.channels() .delete_channel_messages(request.clone())', 'chat.delete_channel_messages(vec![ID, 9], None)',
            'field(2, removed(9).encode_to_vec())', 'field(2, positive.encode_to_vec())', 'field(2, removed(ID).encode_to_vec())',
            'assert!(matches!(work.await, Err(TinkleError::Codec(_))))', 'assert_eq!(db.cached_message_ids(OWNER, ROOM).unwrap(), [30])',
            'assert!(chat.observe_activity().await.is_err())', 'assert_eq!(db.load_journal(OWNER, ROOM).unwrap(), Some(71))')),
        test_anchor(sdk, CHANNEL_REPAIR + 'ambiguous_affected_or_nested_target_cannot_authorize_a_removal', calls=(
            'for wire in [duplicate, bad_target]', 'assert_eq!( channel_negatives(ch::DELETE_CHANNEL_MESSAGES, &wire), [removed(ID)] )'))])
    rows['Channels/DeleteChannelHistory']['supporting_tests'].append(test_anchor(
        sdk, CHANNEL_REPAIR + 'clear_rechecks_the_cached_prefix_in_bounded_batches_across_restart', calls=(
            'for lost in [false, true]', 'chat.clear_channel_history(max_id, ForMe, None)', 'ch::DELETE_CHANNEL_HISTORY, req)',
            'exact(&mut calls, &ids[..100])', 'let pending = exact(&mut calls, &ids[100..105])',
            'drop((chat, c, db)); let db = open()', 'let tx = exact(&mut calls, &ids[100..105])',
            'assert_eq!( db.cached_message_ids(OWNER, ROOM).unwrap(), [ID - 106, ID - 1] )')))


def channel_repair_evidence(sdk, rows, record, fixture):
    # The named unary is refused. A persisted reservation is consumed only by the supervisor.
    key = 'Channels/GetChannelMessages'
    worker = 'updates/channel::refresh_channel'
    reader = 'chats/messages::local_messages_by_id'
    owner_operation(sdk, 'services::call_with_withdrawals', 'caller.call_raw(method,buf,remaining).await')
    owner_operation(sdk, 'client::call_raw', 'self.call_initialized(method,payload,timeout_ms,&CancelToken::new())')
    owner_operation(sdk, 'client::call_raw_cancellable', 'self.call_initialized(method,payload,timeout_ms,token)')
    owner_operation(sdk, 'updates/unread::supervise_chat_lists', 'Box::pin(reader.run_channel_repairs(&generation))')
    owner_operation(sdk, 'updates/channel::run_channel_repairs', 'generation.channel_dispatch.write().await',
                    'db.next_channel_repair(&format!("user:{owner}"),&scope,after)', 'self.refresh_channel(owner,job).await')
    owner_operation(sdk, worker, '!crate::chats::is_channel(job.room()).ok_or_else(invalid)?',
                    'p::GetChannelMessagesRequest{channel_id:job.room().chat_id,message_ids:job.ids(),}',
                    '!(1..=tinkle_sdk_schema::MAX_MESSAGE_IDS_PER_REQUEST).contains(&ids.len())',
                    'self.cache_read_admission(GET_CHANNEL_MESSAGES,&principal)?;', 'self.update_rpc(GET_CHANNEL_MESSAGES,&request)',
                    'job.finish(&db,Some(Default::default()),', 'Arc::ptr_eq(&g,&socket)',
                    'crate::chats::channel_page(ids.len()asu32,&wire)?',
                    '!ids.contains(&m.message_id)', '!matches!(m.body_revision,Some(1..))',
                    'crate::chats::history_ops(owner,parse_target_key(&key)?,&key,&page.messages,',
                    'job.finish(db,Some(ops),||{caller.check_owner_read(Some(owner)).is_ok()})')
    owner_operation(sdk, 'updates::update_rpc', 'expected_owner:Some(self.check_owner_read(None)?)',
                    '.call_initialized_with_budget(path,Zeroizing::new(req.encode_to_vec()),',
                    'self.check_call_admission_progress(path,Some(&progress))?')
    owner_operation(sdk, 'chats/remote::history_ops', 'm.target!=Some(target)||!ids.insert(m.message_id)', sync=True)
    owner_operation(sdk, 'chats/remote::channel_page',
                    'wire::decode(tinkle_sdk_schema::methods::channelsservice::GET_CHANNEL_MESSAGES,limit,bytes,)', sync=True)
    check_function((sdk.parent / 'tinkle-sdk-storage/src/updates/channel.rs').read_text(), 'finish',
                   'Storage::cache_incarnation(&tx,p)?!=f.incarnation', 'params![p,self.deployment,key,id,row.serial]',
                   'ops.body_invalidations.push((key.clone(),id,rev))', 'CacheWrite::Snapshot(f)',
                   'if!current(){returnErr(StorageError::CacheScopeChanged);}tx.commit()?;', sync=True)
    owner_operation(sdk, reader, 'cache.exact_message(&key,target,id)', '.chat_snapshot(self.scope.owner,rpc::GET_MESSAGES,select)',
                    forbidden=('GET_CHANNEL_MESSAGES', '.get_channel_messages(', '.reserve_channel_reads(', '.update_rpc(', '.call_raw('))
    check_function(fixture, 'exact', 'matchreq.method.as_str(){ch::GET_CHANNEL_MESSAGES=>{',
                   'p::GetChannelMessagesRequest::decode(&*req.payload)', 'assert_eq!(get.channel_id,7)',
                   'assert_eq!(get.message_ids,ids)', 'method=>panic!(')
    anchor = CHANNEL + 'ambiguous_delete_reopens_as_exact_reads_not_command_replay'
    record(key, worker, anchor, 'assert_eq!(page.messages[1].as_ref().unwrap().text, "newer")',
           trigger='c.start(vec![]).await.unwrap(); let tx = exact(&mut calls, &ids).await', calls=(
               'let ids = vec![ID, 9, 30]', 'chat.delete_channel_messages(ids.clone(), None)',
               'ch::DELETE_CHANNEL_MESSAGES, delete(ids.clone())', 'assert_eq!(work.await.unwrap_err().code(), ErrorCode::Unavailable)',
               'drop((chat, db, c)); let db = open()', 'chat.local_messages(10).await.unwrap().messages.len(), 3); assert!(calls.is_empty())',
               'p::GetChannelMessagesResponse { messages: vec![newer, hidden]', 'hidden.ttl_period = 10',
               'while db .next_channel_repair(OWNER, &deployment, 0) .unwrap() .is_some()',
               'assert!(sub.next().await.unwrap().unwrap().revision > initial.revision)', 'chat.local_messages_by_id(ids)',
               'assert!(page.messages[0].is_none() && page.messages[2].is_none())',
               'assert_eq!(db.cached_message_ids(OWNER, ROOM).unwrap(), [9, 30])', 'assert_eq!(db.load_journal(OWNER, ROOM).unwrap(), Some(71))'))
    require(rows[key]['application'] == 'open', f'duplicate application: {key}')
    rows[key].update(application='focused', application_owner=reader, application_scope='repair-to-local',
                     application_test=anchor, supporting_tests=supporting(sdk, CHANNEL, [
        ('denied_exact_read_withdraws_only_the_requested_cached_revision', 'ErrorCode::NotFound, ErrorCode::PermissionDenied',
         'exact(&mut calls, &[ID])', 'assert_eq!(db.cached_message_ids(OWNER, ROOM).unwrap(), [9, 30])'),
        ('live_hint_does_not_authorize_a_foreign_or_duplicate_body', 'exact(&mut calls, &[9, ID])',
         'assert_eq!(selected().unwrap().ids(), [9, ID])', 'assert_eq!(page.messages[0].as_ref().unwrap().body_revision, Some(2))'),
    ], 'c.start(vec![])', 'exact(&mut calls,'))


def activity_evidence(sdk, rows, record):
    module = 'chats/activity::'
    activity = flow_source((sdk / 'src/chats/activity.rs').read_text())
    require('modactivity;pubuseactivity::*;' in compact(flow_source((sdk / 'src/chats.rs').read_text())) and
            'modsampling;modstate;' in compact(activity), 'missing activity module')
    owner_operation(sdk, module + 'wire', 'Self::Typing=>A::Typing', 'Self::Cancel=>A::Cancel', sync=True)
    owner_operation(sdk, module + 'send_activity', 'self.send_scoped(None,action).await')
    thread = activity.partition('impl MessageThread {')[2].partition('\n}')[0]
    check_function(thread, 'send_activity', 'self.chat.send_scoped(Some(self.root_id),action).await')
    check_function(thread, 'observe_activity', 'self.chat.observe_scoped(Some(self.root_id)).await')
    owner_operation(sdk, module + 'send_scoped', 'Scope::capture(self,root,false).await?',
                    'p::SetTypingRequest{target:Some(canonical(&self.key)?),action:action.wire()asi32,thread_root_id:root,}',
                    '.call_raw(rpc::SET_TYPING,request.encode_to_vec(),Client::remaining_timeout_ms(&budget)?,)',
                    'scope.check().await?;Ok(activity::acknowledgement(&bytes)?)', 'scope.retired()=>Err(closed())')
    check_function((sdk / 'src/chats/activity/send_tests.rs').read_text(), 'request',
                   'target:Some(canonical(KEY).unwrap()),action:actionasi32,thread_root_id,', sync=True)
    key = 'Messages/SetTyping'
    record(key, module + 'send_activity', ACTIVITY_SEND + 'exact_chat_and_thread_commands_preserve_false_and_cancel',
           'p::SetTypingResponse { success: false }', app=True, calls=(
               'chat.send_activity(Action::Typing)', 'held( &mut calls, &mut send, rpc::SET_TYPING, request(p::TypingAction::Typing, None)',
               'assert!(!send.await.unwrap())', 'chat.thread(i64::MAX)', '(Action::Cancel, p::TypingAction::Cancel)',
               'thread.send_activity(action)', 'held( &mut calls, &mut send, rpc::SET_TYPING, request(expected, Some(i64::MAX))',
               'assert!(send.await.unwrap())', 'assert!(db.load_journal(OWNER, KEY).unwrap().is_none())', 'assert!(calls.is_empty())'))
    rows[key].update(application_scope='live-chat-or-thread', rpc_caller=module + 'send_scoped',
                     supporting_tests=supporting(sdk, ACTIVITY_SEND, [
        ('reconnect_retires_unread_activity_and_never_resends', 'c.reconnect()', 'assert!(old.next().await.unwrap().is_none())',
         'assert!(snapshot.activities.is_empty())', 'assert!(requests.is_empty())'),
        ('no_late_ack_after_withdrawal_replacement_wipe_or_dropped_send', 'drop(send)', 'Outcome::Payload(vec![8, 2])',
         'assert_eq!(error.code(), ErrorCode::NotFound)', 'assert!(calls.is_empty())'),
    ], 'chat.send_activity(', 'rpc::SET_TYPING'))

    sampling = 'chats/activity/sampling::'
    owner_operation(sdk, 'client::supervise', 'Box::pin(self.supervise_online_counts())')
    owner_operation(sdk, sampling + 'supervise_online_counts', 'self.wait_foreground_sync().await;loop{', 'caller.sample_rooms(owner)')
    owner_operation(sdk, sampling + 'sample_rooms', 'db.local_dialog_page(', 'after.as_ref(),8,)',
                    'Scope::capture(&chat,None,true)', 'scope.sample().await',
                    'after=page.next;sleep(Duration::from_secs(ifsampled{20}else{2})).await;')
    owner_operation(sdk, sampling + 'room', 'ChatKind::Group=>Room::ChatId(id)',
                    'ChatKind::Channel|ChatKind::Broadcast=>Room::ChannelId(id)', sync=True)
    owner_operation(sdk, sampling + 'sample', 'target:Some(self.room().ok_or_else(closed)?)',
                    'caller.call_raw(rpc::GET_ROOM_ONLINE_COUNT,request.encode_to_vec(),5000)', 'activity.deny(key)',
                    'activity::sample(&bytes)?;self.check().await?;activity.sample(self,sample,ticket,false)')
    key = 'Messages/GetRoomOnlineCount'
    anchor = ACTIVITY + 'sampled_zero_expires_at_observation_time_and_invalid_replies_are_ignored'
    owner_operation(sdk, 'updates/activity_tests::next_sample', 'matchreq.method.as_str(){GET_ROOM_ONLINE_COUNT=>return(req,tx)',
                    'method=>panic!(')
    owner_operation(sdk, 'chats/activity/send_tests::room_request', 'rpc::GET_ROOM_ONLINE_COUNT=>{',
                    'p::GetRoomOnlineCountRequest::decode(&*req.payload)',
                    'assert_eq!(request.target.unwrap().room,Some(p::room_query_target::Room::ChatId(id)))',
                    'method=>panic!(')
    record(key, sampling + 'sample', anchor, '7 => vec![0xff], 8 => vec![]', trigger='f.client.start_foreground_sync()', calls=(
        'let (req, tx) = next_sample(&mut f.calls).await',
        'assert_eq!(req.method, GET_ROOM_ONLINE_COUNT)', 'p::GetRoomOnlineCountRequest::decode(&*req.payload)',
        'assert_eq!(request.target.unwrap().room, Some(Room::ChatId(id)))', 'p::GetRoomOnlineCountResponse { sample: Some(',
        'Duration::from_secs(59)', 'tx.send(result)', 'chat.observe_online_count()', 'assert_eq!(sample.count, 0)',
        'assert!(counts.next().await.unwrap().unwrap().sample.is_none()); assert!(!counts.is_current(&held)); for id in 7..=8'))
    require(rows[key]['application'] == 'open', f'duplicate application: {key}')
    rows[key].update(application='focused', application_owner=module + 'observe_online_count',
                     application_scope='supervised-live-sample', application_test=anchor, supporting_tests=[
        test_anchor(sdk, ACTIVITY + 'supervised_sampling_precedes_observation_and_cannot_overwrite_a_live_sample', calls=(
            'f.client.start(vec![]).await.unwrap(); assert!(timeout(Duration::from_millis(250), f.calls.recv()) .await .is_err())',
            'f.client.start_foreground_sync().await.unwrap(); let (req, tx) = timeout(PAGE_TIME, next_sample(&mut f.calls))',
            'assert_eq!(req.method, GET_ROOM_ONLINE_COUNT)', 'online(Room::ChannelId(7), 8)', 'chat.observe_online_count()',
            'assert_eq!(request.target, hint.target)', 'live(&f, Change::RoomOnlineCountChanged(hint))',
            'assert_eq!(row.sample.as_ref().unwrap().count, 8)', 'tx.send(vec![]).unwrap()',
            'let (next, reply) = timeout(PAGE_TIME, next_sample(&mut f.calls))',
            'assert_eq!(request.target.unwrap().room, Some(Room::ChatId(8)))',
            'let witness = chat.observe_online_count()', 'assert_eq!(witness.next().await.unwrap().unwrap(), row)',
            'assert!(!counts.is_current(&row))')),
        test_anchor(sdk, ACTIVITY_SEND + 'denied_room_sample_retires_the_exact_room_without_retry', calls=(
            'assert!(calls.is_empty()); c.start(vec![])', 'c.start_foreground_sync()', 'let denied = room_request(&mut calls, 7).await',
            'assert!(initial.sample.is_none())', 'assert_eq!(delayed.next().await.unwrap().unwrap(), initial)',
            'assert_eq!(renewal, initial); denied .send(Outcome::Error(RpcError { code: ErrorCode::NotFound',
            'let other = room_request(&mut calls, 8).await; assert!(!counts.is_current(&initial))',
            'assert!(counts.next().await.unwrap().is_none())', 'assert!(delayed.next().await.unwrap().is_none())',
            'assert!(room.observe_online_count().await.is_err())', 'assert!(dm.observe_activity().await.is_ok())',
            'assert!(allowed.observe_online_count().await.is_ok())', 'c.supervise_online_counts()',
            'reply = room_request(&mut calls, 8) => reply', 'assert_ne!(req.method, rpc::GET_ROOM_ONLINE_COUNT)')),
        test_anchor(sdk, ACTIVITY + 'foreground_sampling_yields_after_one_page_without_observers', calls=(
            'for id in 1..=9', 'f.client.start_foreground_sync()', 'for id in 1..=8', 'next_sample(&mut f.calls)',
            'assert_eq!(request.target.unwrap().room, Some(Room::ChatId(id)))', 'assert!(ninth.is_err())')),
    ])


def identity_evidence(sdk, rows, record):
    fixture = (sdk / 'tests/identity.rs').read_text()
    check_function(fixture, 'respond', 'assert_eq!(req.method,method)', 'assert!(req.payload==expected.encode_to_vec())')
    owner_operation(sdk, 'identity::check', 'enrollment.active_user_id==Some(self.owner)',
                    'c.session_state.active_on(&self.generation)', sync=True)
    owner_operation(sdk, 'identity::attempt', 'self.check(method)?', 'call.as_mut().poll(cx)')
    owner_operation(sdk, 'identity::query', 'self.caller.call_raw(method,request.encode_to_vec(),', 'self.revalidate(method).await?')
    owner_operation(sdk, 'identity::mutate', 'Ok(reply)=>project(reply)', 'Err(_)=>None', 'self.attempt(method,call)',
                    'self.revalidate(method).await.is_err()')
    # Keep the outcome paired with the actual invocation, not an input rejection or a sibling assertion.
    for method, operation, scope, projection, invocation, reply in [
        ('UpdateProfile', 'patch_profile', 'owner-identity', 'patch.about.is_none_or(|v|v==profile.about)',
         'account .patch_profile( 42, ProfilePatch { name: None, about: Some(String::new()) } ) '
         '.await .unwrap(), IdentityOutcome::Confirmed',
         'payload(p::UpdateProfileResponse { profile: Some(p::Profile {'),
        ('ValidateUsername', 'check_username', 'owner-identity', 'available:reply.available',
         'account.check_username(42, "taken".into()).await.unwrap(), UsernameCheck { valid: true, available: false }',
         'username: "taken".into(), }, payload(p::ValidateUsernameResponse { valid: true, available: false,'),
        ('UpdateUsername', 'change_username', 'malformed-reply-unconfirmed', 'assigned.username==username',
         'account.change_username(42, "other".into()).await.unwrap(), IdentityOutcome::Unconfirmed',
         'username: "other".into(), }, Outcome::Payload(vec![0xff])'),
        ('SelectProfilePhoto', 'select_owner_photo', 'foreign-photo-unconfirmed', 'photo.user_id==owner&&photo.photo_id==photo_id',
         'account.select_owner_photo(42, 9, 12).await.unwrap(), OwnerPhotoReceipt::Unconfirmed',
         'expected_revision: 12, }, payload(p::SelectProfilePhotoResponse { photo: Some(p::ProfilePhoto { user_id: 43, photo_id: 9,'),
        ('DeleteProfilePhoto', 'delete_owner_photo', 'owner-identity', 'reply.gallery_revision>expected_revision',
         'account.delete_owner_photo(42, 9, 13).await.unwrap(), '
         'OwnerPhotoReceipt::Confirmed { gallery_revision: 14, selected_photo_id: 0 }',
         'expected_revision: 13, }, payload(p::DeleteProfilePhotoResponse { deleted: true,'),
    ]:
        owner = 'identity::' + operation
        rpc = 'rpc::' + snake(method).upper()
        dispatch = ('.query(rpc::VALIDATE_USERNAME,&p::ValidateUsernameRequest{' if method == 'ValidateUsername'
                    else f'.account().{snake(method)}(')
        owner_operation(sdk, owner, f'Scope::capture(self.client,owner,{rpc})', dispatch, projection)
        key = 'Account/' + method
        record(key, owner, IDENTITY + 'explicit_clear_taken_name_and_conditional_gallery_receipts',
               f'assert_eq!( {invocation} )', reply, 'assert!(calls.is_empty())',
               calls=(f'respond( &mut calls, {rpc}, p::{method}Request {{',), app=True)
        rows[key]['application_scope'] = scope
    interrupted = test_anchor(sdk, IDENTITY + 'interrupted_gallery_commands_are_not_reissued',
                              'req.method, rpc::SELECT_PROFILE_PHOTO', 'result.unwrap(), OwnerPhotoReceipt::Unconfirmed',
                              calls=('account.select_owner_photo(42, 9, 12)', 'drop(reply)',
                                     'account.delete_owner_photo(42, 9, 13)', 'assert!(calls.is_empty())'))
    rows['Account/SelectProfilePhoto']['supporting_tests'] = [interrupted]
    rows['Account/DeleteProfilePhoto']['supporting_tests'] = [interrupted, test_anchor(
        sdk, ACCOUNT_STATE + 'private_gallery_hint_and_confirmed_delete_each_require_a_fresh_snapshot',
        'receipt, tinkle_sdk::OwnerPhotoReceipt::Confirmed', '(cleared.revision, cleared.selected), (3, 0)',
        'account_data.deletes, 1', calls=('.delete_owner_photo(OWNER, snapshot.selected, snapshot.revision)',
                                         'repair.released.notify_one()', 'assert!(cleared.ids.is_empty())'))]

    check_function(fixture, 'send_request', 'p::SendChangePhoneCodeRequest{phone_number:PHONE.into(),', sync=True)
    check_function(fixture, 'submission', 'p::ChangePhoneNumberRequest{phone_number:PHONE.into(),',
                   'verification_id:id.into()', sync=True)
    check_function(fixture, 'challenge', 'account.begin_phone_change(42,PHONE.into(),',
                   'respond(calls,rpc::SEND_CHANGE_PHONE_CODE,send_request(),',
                   'payload(p::SendChangePhoneCodeResponse{verification_id:id.into()', 'result.unwrap()')
    owner_operation(sdk, 'identity/phone::begin_phone_change', 'slot.scope.query(rpc::SEND_CHANGE_PHONE_CODE,&request)',
                    'Zeroizing::new(reply.verification_id)', '!slot.current()', 'verification:Mutex::new(Some(verification))')
    owner_operation(sdk, 'identity/phone::submit_code', '.take().ok_or_else(stale)?', '!active.remove(&self.slot.key)',
                    'invoke(&scope.caller,rpc::CHANGE_PHONE_NUMBER,&request.0,true,', 'reply.phone_number==*self.phone')
    replacement = test_anchor(sdk, IDENTITY + 'replacement_denial_and_cancel_never_replay_a_code',
                              'error.code(), ErrorCode::InvalidArgument', 'req.method,rpc::CHANGE_PHONE_NUMBER',
                              calls=('assert!(first.submit_code(', 'second.submit_code(', 'drop(reply)',
                                     'assert!(third.submit_code(', 'client.set_principal_user_id(43)',
                                     'assert!(fourth.submit_code(', 'assert!(calls.is_empty())'))
    for method, operation in [('SendChangePhoneCode', 'begin_phone_change'), ('ChangePhoneNumber', 'submit_code')]:
        key = 'Account/' + method
        record(key, 'identity/phone::' + operation, IDENTITY + 'only_the_requested_phone_confirms_the_change',
               'IdentityOutcome::Unconfirmed', 'PHONE, IdentityOutcome::Confirmed', 'assert_eq!(result.unwrap(), expected)',
               trigger='let pending = challenge(&client, &mut calls, id).await;', app=True,
               calls=('tokio::join!( pending.submit_code(', 'assert!(pending.submit_code(', 'assert!(calls.is_empty())',
                      'respond( &mut calls, rpc::CHANGE_PHONE_NUMBER, submission(id),',
                      'payload(p::ChangePhoneNumberResponse { phone_number: returned.into()'))
        rows[key].update(application_scope='single-use-phone-change', supporting_tests=[replacement])


def preference_evidence(sdk, rows, record):
    fixture = (sdk / 'tests/support/account_state.rs').read_text()
    check_function(fixture, 'foreground', 'client.start_foreground_sync().await.unwrap()')
    check_function(fixture, 'hold_repair', 'arm(fixture,rpc)', 'send_hint(fixture,name,hint).await', 'gate.entered.notified()')
    check_function(fixture, 'reply', 'account::GET_PRIVACY=>{letkind=GetPrivacyRequest::decode(bytes)',
                   'account::GET_NOTIFICATION_SETTINGS=>payload(GetNotificationSettingsResponse{', sync=True)
    owner_operation(sdk, 'account_sync::drive', 'preferences::sync(client,owner,&mutpreference).await')
    owner_operation(sdk, 'preferences::sync', 'scope.refresh(slot).await', 'scope.commit(values).await?')
    owner_operation(sdk, 'preferences::commit', 'db.commit_preferences(&snapshot,&generation,&values)')
    owner_operation(sdk, 'preferences::call', '.call_raw(method,request.encode_to_vec(),', 'decode_response(method,&bytes)')
    owner_operation(sdk, 'preferences::decode_response',
                    'letmax=ifmatches!(method,rpc::GET_NOTIFICATION_SETTINGS|rpc::RESET_NOTIFICATION_SETTINGS){3}else{1};',
                    '(1,_)ifsettings<max=>settings+=1', 'decode(wire)', sync=True)
    owner_operation(sdk, 'preferences::local', 'let(scope,value)=local_preparation(client,owner,slot,parse).await?;',
                    '.try_check_preference_slot(&scope.snapshot,slot).map_err(|_|retired())?;Ok(value)')
    owner_operation(sdk, 'preferences::local_preparation', 'letscope=Scope::capture(client,owner,false).await?;',
                    'letsnapshot=scope.snapshot.clone();read_db(move||db.check_preference_slot(&snapshot,slot)).await?;'
                    'scope.check().await?;')
    check_function(fixture, 'check_local', 'privacy.fresh,fresh', 'notifications.value.preview,Some(false)',
                   'devices.value[0].current', 'account.local_session_summaries(91).await.is_err()')
    reopen = test_anchor(sdk, ACCOUNT_STATE + 'background_commits_survive_reopen_and_local_reads_never_retrieve',
                         'application_calls, calls', 'assert_eq!(remaining, 0)',
                         calls=('reader.restore_active_enrollment(store)', 'check_local(&reader, false)', 'reader.logout()'))
    for method, operation, slot, projection, gate, withdrawal, result in [
        ('GetPrivacy', 'local_privacy_preference', 'topicasu8', 'privacy(self.owner,kind.try_into()?',
         'let privacy = hold_repair( &fixture, "PrivacyChanged", PrivacyChanged { kind: PrivacyTopic::Calls as i32, }',
          'stable_snapshot(|| account.local_privacy_preference(OWNER, PrivacyTopic::Calls)) .await .unwrap() .is_none()',
          'stable_snapshot(|| account.local_privacy_preference(OWNER, PrivacyTopic::Calls)) .await .unwrap() .unwrap() .value .audience, PrivacyAudience::Nobody'),
        ('GetNotificationSettings', 'local_notification_preference', '6+categoryasu8', 'notifications(reply.settings)',
         'let all = hold_repair( &fixture, "NotificationSettingsChanged", NotificationSettingsChanged { scopes: vec![] }',
          'stable_snapshot(|| account.local_notification_preference(OWNER, category)) .await .unwrap() .is_none()',
         'assert_eq!( row.value.preview, Some(category == NotificationCategory::Users) )'),
    ]:
        key = 'Account/' + method
        constant = snake(method).upper()
        owner_operation(sdk, 'preferences::refresh', f'.call(rpc::{constant},p::{method}Request{{', projection)
        reader = 'preferences::' + operation
        owner_operation(sdk, reader, f'local(self.client,owner,{slot},')
        record(key, 'preferences::refresh', ACCOUNT_STATE + 'privacy_all_notification_scopes_and_content_repair_independently',
               f'{gate}, account::{constant},', result, trigger='foreground(&fixture, &path).await',
               calls=('hold_repair( &fixture,', withdrawal), app=True)
        rows[key].update(application_owner=reader, application_scope='committed-preference-repair', supporting_tests=[reopen])
    return reopen


def preference_writer_evidence(sdk, rows, record):
    fixture = (sdk / 'tests/support/preference_writers.rs').read_text()
    check_function((sdk / 'tests/support/account_state.rs').read_text(), 'reply',
                   'account::UPDATE_NOTIFICATION_SETTING|account::RESET_NOTIFICATION_SETTINGS|account::SET_PRIVACY'
                   '=>self.writers.reply(method,bytes)', sync=True)
    check_function(fixture, 'expect', '.push_back((method,request.encode_to_vec(),reply))', sync=True)
    check_function(fixture, 'reply', 'self.pending.pop_front()', 'assert_eq!(method,expected)',
                   'assert!(bytes==request,', sync=True)
    check_function(fixture, 'done', 'assert!(state.account_data.writers.pending.is_empty())', sync=True)
    check_function(fixture, 'reopen', 'client.restore_active_enrollment(store)', 'assert!(!client.foreground_sync_enabled())')
    check_function(fixture, 'change', 'UpdateNotificationSettingRequest{scope:Usersasi32,enabled:Some(false),'
                   'preview:None,sound:Some(String::new())', sync=True)
    check_function(fixture, 'privacy_request', 'SetPrivacyRequest{kind:Callsasi32,allow_value:Nobodyasi32,',
                   'rules:ifpreserve{vec![PrivacyRuleInput{target_id:PEER,action:PrivacyDecision::Allowasi32', sync=True)
    check_function(fixture, 'repair_notifications', 'reopen(f,path,store)', 'arm(f,account::GET_NOTIFICATION_SETTINGS)',
                   '.local_notification_preference(OWNER,category).await.unwrap().is_none()',
                   'reader.start_foreground_sync()', 'gate.entered.notified()', 'gate.released.notify_one()',
                   'wait_repaired(&db).await', 'assert_eq!(row.value.sound,"bell")', 'done(f)')
    module = 'preferences/commands::'
    owner_operation(sdk, module + 'command', '.call_raw(method,request.encode_to_vec(),',
                     'mutation_response::validate(method,&bytes)', 'decode_response(method,&bytes)',
                     'Box::pin(unusable_reply(&self.client,self.owner)).await')
    owner_operation(sdk, module + 'begin_change', 'db.begin_preference_change(&snapshot,&slots)')
    owner_operation(sdk, module + 'accept',
                    'retain_reply_hints(&self.client,self.owner,updates,&slots)?;',
                    'let_=reply_general_hints(&self.client,updates).await;',
                    'reply_negatives_ready(&self.client,self.owner).await?;', 'self.finish(values,updates).await?')
    owner_operation(sdk, module + 'finish', 'reply_invalidations(self.owner,updates,&values)',
                    'db.apply_preferences(&snapshot,&generation,&values,&[])')
    for method, operation, primary, request, checks, outcome in [
        ('UpdateNotificationSetting', 'change_notification_preference',
         'patch_preserves_omission_and_withdraws_only_the_sibling_across_reopen', 'change(), changed(vec![Users as i32, Groups as i32])',
         ('patch.matches(r)', 'notification(row,category)?'),
         ('receipt.enabled, Some(false)', 'receipt.preview, Some(true)', 'assert!(receipt.sound.is_empty())',
          'assert!(!users.fresh && users.value == receipt)', '.local_notification_preference(OWNER, Groups) .await .unwrap() .is_none()')),
        ('ResetNotificationSettings', 'reset_notification_preferences',
         'reset_commits_all_categories_and_rejects_partial_defaults', 'ResetNotificationSettingsRequest {}, payload(reset())',
         ('scope.begin_change(NOTIFICATIONS.to_vec())', 'reset_notifications(reply.settings)'),
         ('account.reset_notification_preferences(OWNER).await.unwrap()', 'for category in [Users, Groups, Channels]',
          'row.value.enabled, Some(true)', 'row.value.preview, Some(true)', 'partial.settings.pop()',
          'account.reset_notification_preferences(OWNER).await, Err(TinkleError::Codec(_))', 'repair_notifications(&f, &path, store)')),
        ('SetPrivacy', 'change_privacy_preference', 'privacy_preserves_fresh_rules_and_explicit_empty_clears_without_preflight',
         'privacy_request(preserve), payload(SetPrivacyResponse {',
         ('scope.begin_change(vec![slot]).await?;letreply:p::GetPrivacyResponse=scope.call(rpc::GET_PRIVACY,',
          'scope.begin_change(vec![slot]).await?;letreply:p::SetPrivacyResponse', 'ifresult!=wanted'),
         ('account::GET_PRIVACY, GetPrivacyRequest { kind: Calls as i32 }', 'receipt.audience, Nobody',
          'receipt.exceptions == [PrivacyException { user_id: PEER, decision: PrivacyDecision::Allow',
          'assert!(receipt.exceptions.is_empty())', 'assert!(row.fresh && row.value == receipt)', 'application_calls, before + 3')),
    ]:
        key = 'Account/' + method
        owner = module + operation
        constant = snake(method).upper()
        owner_operation(sdk, owner, 'Flight::reserve(self.client)', 'Scope::capture(self.client,owner,true)',
                         'scope.begin_change(', f'.command(rpc::{constant},p::{method}Request{{', '.accept(&reply.updates,', *checks)
        record(key, owner, WRITERS + primary, 'seeded(&f, &path).await', app=True,
               calls=(f'expect( &f, account::{constant}, {request}', *outcome))
        # The application path decodes raw replies, independently of the named unary's extractor.
        rows[key].update(application_scope='owner-preference-write', application_response_owner=module + 'accept')
    rejected = test_anchor(sdk, WRITERS + 'wrong_patch_and_contradictory_privacy_leave_durable_misses_then_repair',
                           'coverage(&db), (1, 9)', calls=(
                               '.change_notification_preference(OWNER, Users, patch()) .await, Err(TinkleError::Codec(_))',
                               '.change_privacy_preference(OWNER, Calls, Nobody, Some(vec![])) .await, Err(TinkleError::Codec(_))',
                               'reopen(&f, &path, store)', 'wait_repaired(&db)', 'calls.fresh && calls.value.audience == Nobody',
                               'users.fresh && users.value.enabled == Some(true)', 'done(&f)'))
    rows['Account/UpdateNotificationSetting']['supporting_tests'] = [rejected, *supporting(sdk, WRITERS, [
        ('patch_with_unusable_scope_hint_requires_complete_read_after_reopen', 'vec![99]', 'repair_notifications(&f, &path, store)'),
        ('ambiguous_patch_wakes_live_repair_without_replaying_the_mutation', 'assert!(error.is_unknown_outcome())',
         'account::GET_NOTIFICATION_SETTINGS', 'row.value.preview, Some(true)'),
    ], '.change_notification_preference(OWNER, Users, patch())')]
    rows['Account/ResetNotificationSettings']['supporting_tests'] = supporting(sdk, WRITERS, [
        ('cancelled_reset_leaves_only_a_durable_read_and_excludes_overlap', 'Err(TinkleError::Sync(_))'),
    ], 'account.reset_notification_preferences(OWNER)', 'drop(command)', 'repair_notifications(&f, &path, store)')
    rows['Account/SetPrivacy']['supporting_tests'] = [rejected, *supporting(sdk, WRITERS, [
        ('denied_preflight_withdraws_old_rules_and_never_dispatches_set', 'error.code(), ErrorCode::PermissionDenied',
         '.local_privacy_preference(OWNER, Calls) .await .unwrap() .is_none()'),
        ('newer_privacy_hint_during_preservation_prevents_stale_set', 'revision(&db, slot) > before', 'Err(TinkleError::CursorStore(_))'),
    ], '.change_privacy_preference(OWNER, Calls, Nobody, None)', 'done(&f)')]


def managed_application(sdk, rows, key, owner, scope, anchor, *checks, calls, support=()):
    # Managed execution, including a routed reply, is not itself application evidence.
    row = rows[key]
    require(row['route'] == 'Managed' and row['execution'] == 'focused' and row['application'] == 'open'
            and anchor not in (DISPATCH, DENIAL) and checks and calls, f'invalid managed application: {key}')
    owner_operation(sdk, owner)
    row.update(application='focused', application_owner=owner, application_scope=scope,
               application_test=test_anchor(sdk, anchor, *checks, calls=calls), supporting_tests=list(support))


def session_evidence(sdk, rows, reopen):
    require('mod session_review_tests;' in (sdk / 'src/lib.rs').read_text(), 'missing session review tests')
    fixture = (sdk / 'src/session_review_tests.rs').read_text()
    check_function(fixture, 'accept', 'accountservice::GET_SESSIONS=>', 'GetSessionsResponse{sessions:snapshot}',
                   'ConfirmSessionRequest::decode(bytes.as_slice()).unwrap().session_id,OTHER',
                   'RevokeSessionRequest::decode(bytes.as_slice()).unwrap().session_id,OTHER', '_=>assert!(bytes.is_empty())')
    check_function(fixture, 'ready', 'client.subscribe_session_state()', 'review(&stream).await.sessions,Some(sessions())')
    owner_operation(sdk, 'session::start_review', 'coordinator.review_loop(caller)', sync=True)
    owner_operation(sdk, 'session::review_loop', 'account.get_sessions()', 'self.review_current(&generation,demand)',
                    'self.submit(Transition::Review(generation.clone(),demand,sessions))', 'r.prepare(&sessions)',
                    'write.commit(demand)')
    owner_operation(sdk, 'session::apply', 'self.active_on(&generation)&&self.demand==demand',
                    'self.state.sessions=Some(sessions)', sync=True)
    owner_operation(sdk, 'preferences::prepare', 'DeviceRows::filtered(sessions,&binding.reference.session_id)', sync=True)
    owner_operation(sdk, 'preferences::apply', 'coordinator.review_current(&generation,demand)',
                    'db.commit_preferences(&snapshot,&key,&[value])')
    owner_operation(sdk, 'preferences::local_session_summaries', 'decode::<DeviceRows>(bytes)?.summaries()')
    summaries = test_anchor(sdk, ACCOUNT_STATE + 'session_hint_withdraws_summary_without_revoking_authorization',
                            'tinkle_sdk::SessionAuthorization::Active', 'assert!(latest.fresh)', 'latest.value[0].active_date, 10',
                            calls=('SessionChanged { session_id: SESSION.into(), }, account::GET_SESSIONS,',
                                   'stable_snapshot(|| account.local_session_summaries(OWNER)) .await .unwrap() .is_none()',
                                   'sessions.released.notify_one()'))
    retry = test_anchor(sdk, REVIEW + 'failed_review_read_retries_while_live_without_listener',
                        'state.reads.load(Ordering::SeqCst), 2', 'review(&stream).await.sessions, Some(sessions())',
                        calls=('state.fail_read.store(true,', 'stream.next().await.unwrap().sessions.is_none()'))
    managed_application(sdk, rows, 'Account/GetSessions', 'session::review_loop', 'automatic-session-review',
                        REVIEW + 'startup_read_dirty_race', 'snapshot.sessions, Some(sessions())',
                        'state.reads.load(Ordering::SeqCst), 2', 'state.max_reads.load(Ordering::SeqCst), 1',
                        'late.next().await.unwrap(), snapshot', calls=('hint(&server.host)', 'client.subscribe_session_state()'),
                        support=[retry, summaries, reopen])
    denied = test_anchor(sdk, REVIEW + 'empty_revocation_reply_still_refreshes_and_denial_withdraws_review',
                         'denied.status.authorization, crate::SessionAuthorization::Unknown',
                         calls=('assert!(account.revoke_session(OTHER).await.unwrap())', 'review(&stream).await.sessions.unwrap(), sessions()[..1]',
                                'account.confirm_session(OTHER).await.unwrap_err()', 'assert!(denied.sessions.is_none())'))
    ambiguous = test_anchor(sdk, REVIEW + 'ambiguous_and_malformed_commands_refresh_without_replaying_or_signing_out',
                            '[ rpc::REVOKE_SESSIONS, rpc::REVOKE_SESSION, rpc::CONFIRM_SESSION ]',
                            calls=('account.revoke_other_sessions().await.unwrap_err()', 'assert!(error.is_unknown_outcome())',
                                   'account.revoke_session(OTHER).await, Err(crate::TinkleError::Codec(_))',
                                   'account.confirm_session(OTHER).await, Err(crate::TinkleError::Codec(_))',
                                   'review(&stream).await.sessions, Some(vec![])', 'assert!(!client.is_signed_out())'))
    for method, result, outcome, extra, helper, *checks in [
        ('ConfirmSession', 'session.id!=session_id||session.current||session.unconfirmed',
         'assert_eq!( account.confirm_session(OTHER).await.unwrap(), confirmation().session.unwrap() )',
          'sign_out_during_confirm_withholds_the_result_and_review', None, 'account.confirm_session(OTHER)',
         'Err(crate::TinkleError::SignedOut)', 'assert!(terminal.sessions.is_none())'),
        ('RevokeSession', 'Ok(response.revoked)', 'assert!(!account.revoke_session(OTHER).await.unwrap())',
          'dropped_command_fences_older_read_and_leaves_review_due_without_replay', 'dropped_command',
          'rpc::CONFIRM_SESSION => account.confirm_session(OTHER).await.map(drop)',
          'rpc::REVOKE_SESSION => account.revoke_session(OTHER).await.map(drop)',
          '_ => account.revoke_other_sessions().await.map(drop)',
          'drop(command)', 'review(&stream).await.sessions, Some(remaining)', '*state.commands.lock().unwrap(), [method]'),
        ('RevokeSessions', 'Ok(response.revoked)', 'assert!(account.revoke_other_sessions().await.unwrap())',
          'replacement_fences_late_reply_and_inherited_caller', 'replaced_command',
          'rpc::CONFIRM_SESSION => account.confirm_session(OTHER).await.map(drop)',
          'rpc::REVOKE_SESSION => account.revoke_session(OTHER).await.map(drop)',
          '_ => account.revoke_other_sessions().await.map(drop)',
          'Err(crate::TinkleError::NotConnected(_))', 'mgr.action_hint_revision(), 0', '*state.commands.lock().unwrap(), [method]'),
    ]:
        key = 'Account/' + method
        row = rows[key]
        owner_operation(sdk, row['route_owner'], result)
        managed_application(sdk, rows, key, row['route_owner'], 'session-command-and-full-review', row['response_test'],
                            'snapshot.status.authorization, crate::SessionAuthorization::Active',
                            calls=(outcome, 'poll!(Box::pin(stream.next())).is_pending()', 'state.read_release.notify_one()',
                                   'let snapshot = review(&stream).await', 'state.reads.load(Ordering::SeqCst), index + 2'),
                            support=[ambiguous, test_anchor(sdk, REVIEW + extra, calls=checks, helper=helper)])
        if method in ('ConfirmSession', 'RevokeSession'):
            row['supporting_tests'].append(denied)


def enrollment_evidence(sdk, rows):
    # The protected host consumes the returned challenge; INSTALL alone uses fixed sign-in details.
    example = (sdk / 'examples/native-fixture.rs').read_text()
    require('mod cloud_probe;' in example and 'mod mobile_acceptance;' in example, 'missing enrollment fixture')
    check_function((sdk / 'examples/support/cloud_probe.rs').read_text(), 'enroll_as',
                   'letcode=client.auth().send_code(SendCodeRequest{', 'code.verification_id)?',
                   'client.auth().sign_in(details,&operation)', '.activate_enrollment(&candidate.enrollment)')
    check_function((sdk / 'examples/support/mobile_acceptance.rs').read_text(), 'try_reply',
                   'authservice::SEND_CODEifbootstrap', 's.challenged=true', 'r.verification_id=="fixture-verification"',
                   'if!s.challenged||!verified', sync=True)
    owner_operation(sdk, 'services::send_code', 'response.verification_id.trim().is_empty()', 'Ok(response)')
    managed_application(sdk, rows, 'Auth/SendCode', 'services::send_code', 'protected-challenge-handoff',
                        'examples/native-fixture.rs::remote_retirement_uses_verified_disposition_after_socket_loss',
                        'state.next().await.unwrap().status.authorization, SessionAuthorization::Active',
                        calls=('cloud_probe::enroll_as(&client, dir.path(),', 'client.subscribe_session_state().await?'))
    owner_operation(sdk, 'services::resume_enrollment', 'resume_request(operation)?', '.persist_delivery(operation,')
    owner_operation(sdk, 'enrollment::persist_delivery', 'Record::delivery(self,operation,delivery,active_allowed)',
                    'SecureWrite::Candidate')
    owner_operation(sdk, 'enrollment::activate_persisted', 'ifstatus!=expected', 'SecureWrite::Active',
                    '.install_enrollment(&active,')
    recovery = ENROLL + 'verification_uncertainty_never_discards_or_replays'
    managed_application(sdk, rows, 'Auth/ResumeEnrollment', 'services::resume_enrollment', 'protected-restart',
                        recovery, '"lost" | "active-write"', 'active.operation_id, id', 'reopened.principal().await, "user:42"',
                        '.filter(|e| **e == "sign-in") .count(), 1', calls=('.load_enrollment_operation(store, &id)',
                        'let candidate = reopened.auth().resume_enrollment(&op)', '.activate_enrollment(&candidate)'))
    sign_in = rows['Auth/SignIn']
    managed_application(sdk, rows, 'Auth/ActivateEnrollment', 'enrollment::verify_sign_in', 'human-conditional-store',
                        sign_in['application_test'], '"candidate-durable", "activation-bootstrap", "active-durable"',
                        'client.session_status().await.authorization, tinkle_sdk::SessionAuthorization::Active',
                        'returning_admissions, 1', calls=('.verify_sign_in(details(), store.clone())',), support=[recovery])
    owner_operation(sdk, 'services::rotate_enrollment', '.persist_rotation(operation,')
    owner_operation(sdk, 'enrollment::persist_rotation', 'proposed.session_id!=old.session_id',
                    'proposed.enrollment_epoch<=old.enrollment_epoch', 'SecureWrite::Candidate')
    managed_application(sdk, rows, 'Auth/RotateEnrollment', 'services::rotate_enrollment', 'protected-rotation',
                        rows['Auth/RotateEnrollment']['execution_test'], 'active.session_id, SESSION',
                        calls=('let next = client.auth().rotate_enrollment(&operation)', 'client.auth().activate_enrollment(&next)'),
                        support=supporting(sdk, ENROLL, [
                            ('observer_delayed_predecessor_cannot_clear_rotation_or_pending_activation',
                             'EnrollmentObservation::Superseded', 'fixture.store.clears.load(Ordering::SeqCst), 0'),
                        ], '.rotate_enrollment(&operation)', 'assert!(!client.is_signed_out())'))
    owner_operation(sdk, 'enrollment::restore_active_enrollment', 'ifconditional{letobserved=self.observe_restored_enrollment()')
    owner_operation(sdk, 'retirement::observe_restored_enrollment', '.observe_retirement_locked_until(', 'cleanup.await?')
    owner_operation(sdk, 'retirement::observe_retirement_locked_until', 'response.reference.as_ref()!=Some(&binding.reference)',
                    'response.disposition!=DeviceEnrollmentDisposition::Retiredasi32', 'self.logout_cleanup.join_retirement(')
    managed_application(sdk, rows, 'Auth/GetEnrollmentDisposition', 'enrollment::restore_active_enrollment',
                        'conditional-retirement', rows['Auth/GetEnrollmentDisposition']['execution_test'],
                        '.cleanup_pending', 'logouts, 0', calls=('restored.restore_active_enrollment(store.clone())',
                        'assert!(fixture.store.load_active().await.unwrap().is_none())'), support=supporting(sdk, ENROLL, [
                            ('observer_unknown_mismatch_future_errors_and_eof_never_erase', 'ProbeReply::Malformed',
                             'ProbeReply::Mismatch("session")', 'queries.len(), 1', 'clears.load(Ordering::SeqCst), 0'),
                        ], 'restored.restore_active_enrollment(', 'assert!(fixture.store.load_active().await.unwrap().is_some())'))


def lifecycle_evidence(sdk, rows):
    owner_operation(sdk, 'push::logout', 'self.logout_cleanup.join(self.background_clone())')
    owner_operation(sdk, 'logout::join_cause', 'client.begin_signed_out(', 'client.finish_logout(&cause)', sync=True)
    owner_operation(sdk, 'logout::finish_logout', 'self.retire_signed_out_transport(budget)', 'progress.confirmed|=confirmed',
                    'store.begin_clear(revision)', 'store.finish_clear(revision)', 'self.logout_wipe_and_reset(principal)')
    owner_operation(sdk, 'client::retire_signed_out_transport', '.is_ok_and(|response|response.logged_out)')
    managed_application(sdk, rows, 'Account/Logout', 'push::logout', 'local-cleanup-and-remote-outcome',
                        ENROLL + 'remote_failure_or_lost_ack_never_reverses_local_logout', 'revoked, lost_ack', 'logouts, 1',
                        calls=('assert!(!client.logout().await.unwrap())', 'assert_signed_out(&client, &fixture)',
                               'assert!(fixture.store.load_active().await.unwrap().is_none())'), support=supporting(sdk, ENROLL, [
                            ('dropped_logout_waiter_retains_cleanup_and_cumulative_confirmation', 'waiter.abort()',
                             'assert!(client.logout().await.unwrap())', 'logouts, 1'),
                            ('interrupted_logout_fences_disk_restart', '"interrupt_logout_child"', 'Some(BEFORE_ERASE)',
                             'assert!(marked.cleanup_pending)', 'reopened.finish_clear(&marked.revision)', 'state.logouts, 1'),
                        ]))
    rows['Account/DeleteAccount']['supporting_tests'] = supporting(sdk, 'tests/support/deletion_restart.rs::', [
        ('lost_reply_blocks_replay_and_direct_logout_after_reopen', 'DeleteAccountOutcome::Unconfirmed',
         'restored.account().delete_account().await, Err(TinkleError::Configuration(_))'),
        ('confirmed_deletion_survives_interrupted_protected_cleanup', 'store.fail_finish.store(true, Ordering::SeqCst)',
         'Err(TinkleError::SecureStore)'),
    ], 'client.account().delete_account()', '.restore_active_enrollment(', 'assert!(!restored.logout().await.unwrap())',
       '(state.deletions, state.logouts), (1, 0)')

    owner_operation(sdk, 'client::call_initialized_inner', 'initialized.lock().await', 'if*ready{',
                    'client:Some(self.config.client_info.proto())', 'decoded.merge(response.as_slice())', '*ready=true')
    managed_application(sdk, rows, 'Connection/InitConnect', 'client::call_initialized_inner', 'bootstrap-initialization',
                        ENROLL + 'fresh_reconnect_installs_the_whole_metadata_snapshot_again', 'initializations.len(), 1',
                        'info.len(), 2', 'info[0].2, info[1].2', 'info[1].2.device_id.is_empty()',
                        calls=('.send_code(SendCodeRequest {', 'client.reconnect()'), support=supporting(sdk, ENROLL, [
                            ('client_initialization_is_once_per_connection_and_first_call_queue_is_bounded',
                             'queued.code(), ErrorCode::DeadlineExceeded', 'calls.load(Ordering::SeqCst), 1,'),
                        ], '.send_code(', 'release.notify_one()'))
    owner_operation(sdk, 'client::connect_generation', 'ifreturning{', 'LivenessTask::spawn(caller,generation,owner_gone)')
    owner_operation(sdk, 'liveness::run', 'response.sequence==sequence', 'client.fail_liveness(&generation,&error)')
    owner_operation(sdk, 'client::fail_liveness', 'self.session_state.network(generation.clone(),false)',
                    'Arc::ptr_eq(generation,&live.generation)', 'reconnect_blocked|=blocked')
    live = 'tests/native_liveness.rs::'
    managed_application(sdk, rows, 'Connection/KeepAlive', 'liveness::run', 'returning-liveness',
                        live + 'terminal_authorization_and_bad_echo_park_the_existing_supervisor',
                        'Reply::Reject(ErrorCode::PermissionDenied)', 'Reply::WrongSequence', 'Reply::Malformed',
                        'fixture.connections(), 1', 'sequences.lock().unwrap(), [1]',
                        calls=('client.start(vec![])', 'assert!(!client.is_connected().await)'), support=supporting(sdk, live, [
                            ('pause_wake_and_rotation_join_old_tasks_and_reset_only_on_new_connection',
                             'client.replace_trust_source(active_source(2))', 'sequences.lock().unwrap(), [1]',
                             'outstanding.load(Ordering::SeqCst), 0'),
                            ('one_outstanding_unknown_outcome_closes_without_replaying_observation',
                             'renewals.load(Ordering::SeqCst), 1', 'assert!(!client.is_connected().await)'),
                         ], 'client.connect()', 'Reply::Hang'))


def mutation_evidence(sdk):
    # Separate source anchors, not promotions of RPC, response, or recipient qualification.
    groups = [
        ('Account', 2, 'UpdateNotificationSetting ResetNotificationSettings SetPrivacy ChangePhoneNumber '
         'SetContentSetting UpdateProfile UpdateUsername ConfirmSession RevokeSession RevokeSessions'),
        ('Contacts', 2, 'AddContact DeleteByPhones ResetSaved Block Unblock'),
        ('Account', 3, 'SelectProfilePhoto'), ('Contacts', 3, 'ImportContacts'),
        ('Account', 4, 'DeleteProfilePhoto'), ('Contacts', 4, 'DeleteContacts'),
    ]
    methods = {f'{service}/{method}': tag for service, tag, names in groups for method in names.split()}
    # Separate from the 19 sampled Account/Contacts workflows.
    channel = ('ReadChannelHistory', 'DeleteChannelHistory', 'DeleteChannelMessages')
    branches = ['|'.join('ch::' + snake(method).upper() for method in channel) + '=>2,']
    for tag in (2, 3, 4):
        branches.append('|'.join(f'{service[0].lower()}::{snake(method).upper()}'
                                for service, field, names in groups if field == tag
                                for method in names.split()) + f'=>{tag},')
    module = 'service_catalog/mutation_response::'
    owner_operation(sdk, module + 'validate', 'letupdates=matchmethod{' + ''.join(branches) + '_=>returnOk(()),};',
                    'count==4096', 'update_layout(&update_fields)?;',
                    'exact(".tinkle.v1.Update",update,0,false)?;', 'exact_fields(&name,&receipt)', sync=True)
    owner_operation(sdk, module + 'exact_fields',
                    'wire::validate_message(name,bytes).map_err(|_|invalid())?;exact(name,bytes,0,true)', sync=True)
    owner_operation(sdk, module + 'exact', 'field.label!=Some(3)&&!fields.insert(tag)',
                    'field.oneof_index.is_some_and(|i|!oneofs.insert(i))', 'depth+1,receipt,', sync=True)
    owner_operation(sdk, module + 'scalar', 'field.r#type==Some(8)&&value>1',
                    'value!=valueasi32asi64asu64', 'ifreceipt&&field.r#type==Some(14)', sync=True)
    owner_operation(sdk, 'services::call_typed', 'call_with_withdrawals(client,method,req,timeout_ms,&mutVec::new()).await')
    owner_operation(sdk, 'services::call_with_withdrawals',
                    'letresponse=crate::service_catalog::mutation_response::validate(method,&out)'
                    '.and_then(|()|{Resp::decode(out.as_slice())',
                    '.inspect_err(|_|{carriers::retain_rejected(method,Some(&out),ingress.as_ref());'
                    '*withdrawals=crate::service_catalog::mutation_response::channel_negatives(method,&out);})?;')
    owner_operation(sdk, module + 'channel_negatives', 'bytes.len()>1024*1024',
                    '!matches!(method,ch::READ_CHANNEL_HISTORY|ch::DELETE_CHANNEL_HISTORY|ch::DELETE_CHANNEL_MESSAGES)',
                    'letOk(affected)=split_updates(bytes,&mutframes)else{returnVec::new();}',
                    'iflet(ch::DELETE_CHANNEL_MESSAGES,Some(nested))=(method,affected)',
                    'ifsplit_updates(nested,&mutframes).is_err(){frames.truncate(outer);}',
                    'exact(".tinkle.v1.Update",frame,0,false).ok()?;', 'p::Update::decode(frame).ok()?',
                    'MessagesRemoved(v)=>crate::services::validate_target(v.target.as_ref()).is_ok()',
                    '_=>false,};valid.then_some(update)', sync=True)
    owner_operation(sdk, module + 'split_updates', 'iftag==1{singular+=1;}', '(2,WireType::LengthDelimited)=>{',
                    'frames.len()>=4096', 'frames.push(body(&mutwire)?)', 'affected.filter(|_|singular==1)', sync=True)
    owner_operation(sdk, 'contact_reads::attempt', 'mutation_response::validate(self.method,&bytes)',
                    'preferences::unusable_reply(&self.caller,self.owner)',
                    'preferences::reply_account_hints(&self.caller,self.owner,&updates)')
    owner_operation(sdk, 'content_settings::call', 'mutation_response::validate(method,&bytes)',
                    'preferences::unusable_reply(&self.caller,self.owner)',
                    'preferences::reply_account_hints(&self.caller,self.owner,&siblings)')
    source = (sdk / 'src/service_catalog/mutation_response.rs').read_text()
    require('#[cfg(test)]\n#[path = "mutation_response_tests.rs"]\nmod tests;' in source,
            'missing mutation response test module')
    require('pub(crate) mod mutation_response;' in (sdk / 'src/service_catalog.rs').read_text(),
            'missing mutation response module')
    fixture = flow_source((sdk / 'src/service_catalog/mutation_response_tests.rs').read_text())
    samples = re.findall(r'([ac])::(\w+),\s*([234]),\s*p::(\w+)Response\s*\{', fixture)
    expected = [(service[0].lower(), snake(method).upper(), str(tag), method)
                for key, tag in methods.items() for service, method in [key.split('/')]]
    require(len(samples) == 19 and Counter(samples) == Counter(expected), 'review all 19 mutation samples')
    structural = supporting(sdk, 'src/service_catalog/mutation_response_tests.rs::', [
        ('all_19_replies_reject_every_sampled_singular_occurrence_without_rejecting_repeated_updates',
         'assert_eq!(samples.len(), 19)', 'duplicates(&name, &known)', 'validate(method, &corrupted).is_err()'),
        ('conflicting_nested_oneofs_bool_coercion_and_invalid_receipt_enums_are_rejected',
         'for (method, updates, receipt) in samples()', 'for update in [&conflicting, &same_case]',
         'validate(method, &scalar(1, 2)).is_err()'),
        ('repeated_update_budget_is_per_entry_not_per_change_tag',
         'for _ in 0..4096', 'validate(a::REVOKE_SESSION, &wire).is_err()', 'validate(a::REVOKE_SESSION, &large).unwrap()'),
    ], 'validate(')
    workflow = [
        test_anchor(sdk, IDENTITY + 'mutation_receipts_reject_duplicate_singular_fields_before_prost_merges',
                    'IdentityOutcome::Unconfirmed', 'OwnerPhotoReceipt::Unconfirmed',
                    calls=('account.patch_profile(', 'account.change_username(', 'account.select_owner_photo(',
                           'account.delete_owner_photo(', 'pending.submit_code(', 'assert!(calls.is_empty())')),
        test_anchor(sdk, CONTACT_TESTS + 'all_contact_mutations_reject_duplicate_nested_hint_fields',
                    'let bad_hint = message(28, joined([scalar(1, 9), scalar(1, 8)]))',
                    'ContactBlockOutcome::Unconfirmed', 'SavedContactsOutcome::Unconfirmed',
                    calls=tuple(f'c.{operation}(' for operation in ('import_contacts', 'add_contact', 'delete_contacts',
                                'delete_saved_contacts', 'clear_saved_contacts', 'block_user', 'unblock_user'))),
        test_anchor(sdk, CONTENT + 'duplicate_nested_hint_identity_requires_readback_not_toggle_replay',
                    'Unconfirmed', calls=('.set_sensitive_content(',)),
        test_anchor(sdk, WRITERS + 'nested_singular_preferences_never_commit_last_value_wins',
                    'matches!(result, Err(TinkleError::Codec(_)))',
                    calls=('.change_notification_preference(', '.reset_notification_preferences(',
                           '.change_privacy_preference(', 'reopen(&f, &path, store)', 'wait_repaired(')),
        test_anchor(sdk, REVIEW + 'session_mutations_reject_merged_fields_and_keep_full_review_due',
                    'matches!(result, Err(crate::TinkleError::Codec(_)))',
                    'state.commands.lock().unwrap().len(), index + 1',
                    calls=('.confirm_session(', '.revoke_session(', '.revoke_other_sessions(', 'review(&stream).await')),
    ]
    cancellation = [test_anchor(
        sdk, CONTACT_TESTS + 'every_contact_mutation_can_lose_its_waiter_without_replaying_on_repair_read',
        'assert_eq!(request.method, method)', 'assert!(late.send(success).is_ok())',
        calls=('drop(command)', 'c.load_blocked_peers(', 'c.load_saved_contacts(', 'c.load_contacts(',
               *(f'c.{operation}(' for operation in ('import_contacts', 'add_contact', 'delete_contacts',
                 'clear_saved_contacts', 'block_user', 'unblock_user')))), test_anchor(
        sdk, WRITERS + 'cancelled_single_slot_writes_reopen_unknown_and_repair_only_by_read',
        'coverage(&db), (1, 11)', 'assert_once(&f, method)',
        calls=('drop(command)', '.change_notification_preference(', '.change_privacy_preference(',
               '.set_sensitive_content(', '.change_sensitive_content(', 'reader.start_foreground_sync()', 'wait_repaired(&db)'))]
    owner_operation(sdk, 'preferences::retain_reply_hints', 'Arc::ptr_eq(&client.session_generation()?,generation)',
                    'crate::account_sync::retain_account(', sync=True)
    owner_operation(sdk, 'preferences::reply_account_hints',
                    'retain_reply_hints(client,owner,changes,&slots)?;let_=reply_general_hints(client,changes).await;',
                    'reply_negatives_ready(client,owner).await')
    owner_operation(sdk, 'account_sync::drain',
                    'letfailed_users=!users.empty()&&directory().is_err();',
                    'letfailed_settings=!settings.empty()&&preferences().is_err();',
                    'state.users.merge(users)', 'state.settings.merge(settings)', sync=True)
    writers = (sdk / 'tests/support/preference_writers.rs').read_text()
    check_function(writers, 'alternate_confirmed', 'account.change_notification_preference(',
                   'account.reset_notification_preferences(', 'account.change_privacy_preference(',
                   'account.change_sensitive_content(', 'contact_confirmation(client,method).await')
    check_function((sdk / 'tests/support/account_state.rs').read_text(), 'contact_confirmation',
                   *(f'client.{operation}(' for operation in ('import_contacts', 'add_contact', 'delete_contacts',
                     'delete_saved_contacts', 'clear_saved_contacts', 'block_user', 'unblock_user')))
    retained = supporting(sdk, WRITERS, [
        ('every_alternate_writer_retains_failed_sibling_negatives_without_retrieval',
         'for method in ALTERNATE_WRITERS', 'assert!(runtime_armed(&db))',
         'assert_eq!(f.state.lock().unwrap().application_calls, calls)', 'assert_once(&f, method)',
         'reopen(&f, &path, store)', 'DROP TRIGGER fail_sibling'),
        ('malformed_content_keeps_independent_settings_and_general_negatives_when_directory_fails',
         'assert_eq!(non_session_calls(&f), calls)', 'revision(&db, 8), withdrawn,',
         'assert_once(&f, account::SET_CONTENT_SETTING)'),
        ('cancelled_negative_wait_retains_enrollment_work_and_marker_without_rpc_retry',
         'drop(command)', 'assert_eq!(runtime_armed(&db), stop_with_fault)',
         'reopen(&f, &path, store)', 'assert_once(&f, contacts::RESET_SAVED)'),
        ('self_profile_negative_failure_cannot_certify_clean_stop_or_expose_owner',
         'Err(TinkleError::CursorStore(_))', 'assert!(runtime_armed(&db))',
         'reopen(&f, &path, store)', 'assert_once(&f, contacts::RESET_SAVED)'),
    ], 'dispatched(')
    test_anchor(sdk, retained[0], calls=('alternate_confirmed(&client, method)', 'queue_alternate('))
    return dict(scope='source anchors only', methods=methods, channel_methods={'Channels/' + m: 2 for m in channel},
                structural_tests=structural,
                workflow_tests=workflow, cancellation_tests=cancellation, retained_negative_tests=retained)


def workflow_evidence(sdk, rows):
    def record(key, owner, anchor, *markers, app=False, trigger=None, calls=()):
        require(key in rows and rows[key]["execution"] in ("open", "dispatch-only"),
                f"unknown, restricted or duplicate workflow: {key}")
        row = rows[key]
        require(anchor not in (DISPATCH, DENIAL) and markers, f"invalid workflow: {key}")
        operation = owner_operation(sdk, owner)
        call = trigger or f".{operation}("
        test_anchor(sdk, anchor, *markers, calls=(call, *calls))
        row.update(execution="focused", execution_owner=owner, execution_test=anchor)
        if app:
            require(row["application"] == "open", f"duplicate application: {key}")
            row.update(application="focused", application_owner=owner, application_test=anchor)

    scoped_command_evidence(sdk, rows, record)
    chat_command_evidence(sdk, rows, record)
    chat_repair_evidence(sdk, rows, record)
    channel_evidence(sdk, rows, record)
    activity_evidence(sdk, rows, record)
    identity_evidence(sdk, rows, record)
    for claim in EXECUTION:
        record(*claim)
    for key, owner, anchor, *checks in TYPED:
        trigger = ".start_foreground_sync(" if anchor == CONFIG else None
        record(key, owner, anchor, *checks, app=True, trigger=trigger)
    check_function((sdk / 'tests/support/attachment_sends.rs').read_text(), 'exercise_sticker',
                   '.send_chat_sticker(42,t,asset,version)', 'req.idempotency_key,0', 'q.references,',
                   'source.asset_version', 'StickerCase::LostReply=>S::ActionDispatching',
                   'p::SaveRecentStickerRequest{sticker_id:asset', 'sequence.push(SAVE_RECENT_STICKER)',
                   'assert_eq!(*calls.lock().unwrap(),sequence)')
    for key in ('Messages/SendMedia', 'Stickers/GetStickerAssets'):
        record(key, 'sending/attachments::send_chat_sticker', STICKER, 'StickerCase::LostReply',
               app=True, trigger='exercise_sticker(')
    record('Stickers/SaveRecentSticker', 'sending/attachments::send_chat_sticker',
           ATTACH + 'save_recent_sticker_follows_committed_send_once', 'StickerCase::Saved', trigger='exercise_sticker(')
    rows['Stickers/SaveRecentSticker']['supporting_tests'] = supporting(sdk, ATTACH, [
        ('save_recent_sticker_denial_preserves_send_success', 'StickerCase::SaveDenied'),
        ('failed_sticker_send_skips_save_recent_sticker', 'StickerCase::SendFailed'),
    ], 'exercise_sticker(')
    decline = 'tests/support/direct_calls.rs::'
    rows['Calls/ListActiveCalls']['supporting_tests'] = [test_anchor(
        sdk, decline + 'incoming_call_cannot_hide_a_malformed_or_duplicate_row',
        'm::LIST_ACTIVE_CALLS', 'p::Call::default()', calls=('.discover(',))]
    rows['Calls/CancelCall']['supporting_tests'] = [test_anchor(
        sdk, decline + 'intervening_decline_does_not_rearm_an_uncertain_cancel',
        'Terminal::Cancel', 'Terminal::Decline', 'cancels, 1', calls=('.finish(',))]
    for key in ('Social/PublishDaily', 'Social/PublishPost'):
        rows[key]['supporting_tests'] = [test_anchor(
            sdk, 'src/publications.rs::retry_rejects_ambiguous_retained_wire_before_save_and_redacts_rpc_errors',
            'Command::Retry', 'E::InvalidRequest', 'publication request failed', calls=('.publication(',))]
    record('Calls/DeclineCall', 'direct_calls/control::finish',
           decline + 'decline_call_releases_selection_only_after_ended_readback',
           'm::DECLINE_CALL', 'State::Ended', 'cmd.selected().await.unwrap(), None')
    rows['Calls/DeclineCall']['supporting_tests'] = [test_anchor(
        sdk, decline + 'decline_call_rejects_caller_and_preserves_ringing_selection_on_denial',
        'ErrorCode::PermissionDenied', 'Some(84)', calls=('.finish(',))]
    owner_operation(sdk, "cloud_config::refresh_cloud", "help.get_config(", "help.get_app_config(")
    contact_write_evidence(sdk, rows, record)
    for method, assertion in FILE_ASSERTIONS.items():
        key = "Files/" + method
        record(key, rows[key]["route_owner"], FILE, f"{method}Request {{", assertion)

    cases = compact((sdk / "tests/domain_actions.rs").read_text().partition("fn action_hint_cases()")[2].partition("\n}")[0])
    hint_test = test_anchor(sdk, ACTION_HINTS, "Arc::new(action_hint_cases())",
                            "c.submit == method && c.request == payload", "c.query == method && c.selector == payload",
                            "completed.state, expected", "queries[i].load(Ordering::SeqCst), 2")
    actions = compact((sdk / "src/actions.rs").read_text())
    require("self.recover_owned(job_id,true,cancel," in actions, "review durable cancellation")
    for key, row in rows.items():
        if row["route"] != "Durable" or key in ("Messages/SendMessage", "Messages/CancelSend"):
            continue
        service, method = key.split("/")
        if method.startswith("Cancel"):
            name = snake(method.replace("CancelPhoto", "CancelChannelPhoto"))
            require(f",{name},retained_" in actions, f"missing cancellation API: {key}")
            record(key, "actions::recover_owned", OWNERS, f"p::{method}Response,",
                   ".$method($id.into(), None)", "S::ActionProcessing", trigger=f"cancel_owner!({name},")
            row["execution_trigger"] = name
            continue
        require(f'"/tinkle.v1.{service}Service/{method}"' in cases, f"missing action case: {key}")
        row["supporting_tests"] = [hint_test]
        if method in ("SendMedia", "SendAlbum", "GetSendStatus"):
            row["supporting_tests"].append(test_anchor(sdk, RECOVERY, f'"/{method}"',
                                                       "settled.payload, original.payload", calls=(".get_send_status(",)))
        else:
            record(key, "sending::resume", OWNERS, f"p::{method}Response,", "S::ActionPending",
                   "S::ActionProcessing", "3 => S::ActionSucceeded", "_ => S::ActionCanceled")

    selectors = compact((sdk / "src/action_api.rs").read_text())
    for method in ("GetSendStatus", "CancelSend"):
        owner_operation(sdk, "sending/attachments::query_selector", f".{snake(method)}(")
        require(f'status_query!(Messages,{snake(method)},"MessagesService","{method}",p::{method}Request,p::{method}Response,'
                in selectors, f"review selector: {method}")
    owner_operation(sdk, "services::sign_in", "self.stage_sign_in(details,operation)")
    owner_operation(sdk, "enrollment::verify_sign_in", ".for_endpoint(self)", ".verify_locked(epoch,details,store)")
    owner_operation(sdk, "enrollment::verify_locked", "SecureWrite::Operation", ".stage_sign_in(details,&operation)",
                    ".activate_persisted(&signed.enrollment)", "crate::SessionAuthorization::Active")
    owner_operation(sdk, "enrollment::persist", ".discard_rejected_operation(previous,&operation_id)",
                    ".update_store_revision(")
    rows["Auth/SignIn"].update(
        application="focused", application_owner="enrollment::verify_sign_in", application_scope="human-conditional-store",
        application_test=test_anchor(sdk, ENROLL + "verification_rejection_allows_correction_only_after_conditional_discard",
                                     "SignInError::Rejected", "admission.user_id, 42", '"candidate-durable"',
                                     '"active-durable"', "returning_admissions, 1", calls=(".verify_sign_in(",)),
        supporting_tests=[
            test_anchor(sdk, ENROLL + "verification_uncertainty_never_discards_or_replays",
                        '"lost"', '"malformed"', '"discard"', "SignInError::Pending", "active.operation_id, id",
                        calls=(".verify_sign_in(", ".resume_enrollment(")),
            test_anchor(sdk, ENROLL + "verification_dropped_waiter_excludes_overlap_and_logout_fences_install",
                        "activations, 0", calls=("waiter.abort()", ".logout(", ".verify_sign_in(")),
            test_anchor(sdk, ENROLL + "verification_replacement_during_staging_blocks_activation",
                        "SignInError::Pending", "activations, 0", calls=(".replace_trust_source(", ".verify_sign_in(")),
            test_anchor(sdk, "tests/service_review_regressions.rs::sign_in_checks_projection_before_candidate_commit_and_keeps_recovery",
                        "enrollment user mismatch", "assert!(!is_new_user)", calls=(".sign_in(", ".resume_enrollment(")),
        ])
    owner_operation(sdk, "services::activate_enrollment", ".activate_persisted(")
    reopen = preference_evidence(sdk, rows, record)
    preference_writer_evidence(sdk, rows, record)
    session_evidence(sdk, rows, reopen)
    enrollment_evidence(sdk, rows)
    lifecycle_evidence(sdk, rows)
    owner_operation(sdk, "services::search", "cache_search::search(self.client,req)")
    owner_operation(sdk, "liveness::run", ".call_keep_alive(")
    owner_operation(sdk, "mobile_push::mobile_apns", ".register_push(", ".unregister_push(")
    owner_operation(sdk, "publications::publication", "Kind::Daily=>socialservice::PUBLISH_DAILY,",
                    "Kind::Post=>socialservice::PUBLISH_POST,", ".call_raw(method,slot.original")
    owner_operation(sdk, "community::set_publication_like", ".set_post_like(")
    owner_operation(sdk, 'community::delete_own_history', 'self.chat(id)?.delete_own_history_step(owner)')
    owner_operation(sdk, 'chats/history_deletion::delete_own_history_step', 'self.history_step(Step::Own)')
    owner_operation(sdk, 'chats/history_deletion::history_step', 'caller.messages().delete_history(request)')
    owner_operation(sdk, "sending/attachments::send_chat_sticker", ".get_sticker_assets(", '.save_recent_sticker(')
    owner_operation(sdk, "sending/attachments::chat_attachment", "query_selector(&c,job,&keys,cancel)")

    gallery = "tests/support/owner_photos.rs"
    fixture = (sdk / gallery).read_text()
    require("account.get_owner_photo_gallery()" in fixture.partition("async fn read(")[2].partition("\n}")[0]
            and '"/tinkle.v1.AccountService/GetProfilePhotos" =>' in fixture, "review gallery fixture")
    owner_operation(sdk, "owner_photos::read_owner_photo_gallery", ".call_raw_cancellable(GET_PROFILE_PHOTOS,")
    record("Account/GetProfilePhotos", "owner_photos::get_owner_photo_gallery",
           gallery + "::owner_gallery_reads_one_self_snapshot_preserving_order_presence_and_width",
           "p::GetProfilePhotosResponse", "gallery_revision: u64::MAX", "selected_photo_id: 0",
           trigger="read(&client, &mut replies,", app=True)

    rows["Messages/SetDraft"]["response_test"] = test_anchor(
        sdk, "src/response_updates.rs::mixed_siblings_request_reads_without_applying_payloads",
        "tinkle_response_updates!( SetDraftResponse,", "h.sessions && h.journal && !h.actions")
    rows["Calls/EndCall"]["response_test"] = test_anchor(
        sdk, CALL, "::END_CALL => p::EndCallResponse", "response.updates.len(), 3",
        "SyncEvent::CallsChanged", 'target_cursor("target:room:17").await, cursor', calls=(".end_call(",))


def raw_denial(sdk, key, row):
    service, method = key.split("/")
    row["raw_denial_owner"] = "client::call_initialized"
    row["raw_denial_test"] = test_anchor(
        sdk, DENIAL, f"methods::{service.lower()}service::{snake(method).upper()},",
        "Err(tinkle_sdk::TinkleError::Configuration", calls=(".call_raw(path,", ".call_raw_cancellable(path,"))


def bot_evidence(sdk, rows):
    owner_operation(sdk, "bot_sessions::owns", "matches!(method,GET_BOT_SESSIONS|REVOKE_BOT_SESSION)", sync=True)
    owner_operation(sdk, "client::call_initialized", "ifbot_sessions::owns(method){returnErr(TinkleError::Configuration(")
    owner_operation(sdk, "client::call_initialized_inner", "ifbot_sessions::owns(method){self.check_bot_session_scope()?")
    owner_operation(sdk, "bot_sessions::check_bot_session_scope", "self.check_owner_read(None)", sync=True)
    owner_operation(sdk, "bot_sessions::call_bot_session_rpc", ".call_initialized_with_budget(method,")
    fixture = (sdk / "tests/bot_sessions.rs").read_text()
    check_function(fixture, "expect", "assert_eq!(req.method,method)", "assert_eq!(req.payload,expected)",
                   "GET_BOT_SESSIONS=>p::GetBotSessionsRequest{bot_id:BOT}",
                   "REVOKE_BOT_SESSION=>p::RevokeBotSessionRequest{bot_id:BOT,session_id:ID.into(),}")
    check_function(fixture, "respond", "expect(calls,method).await.send(outcome)")
    for key, invocation in [
        ("Bots/GetBotSessions", "bots.load_bot_sessions(BOT), respond(&mut calls, GET_BOT_SESSIONS, list(vec![other, session(ID)]))"),
        ("Bots/RevokeBotSession", "bots.revoke_bot_session(BOT, &selected.id), respond(&mut calls, REVOKE_BOT_SESSION, confirmed())"),
    ]:
        row = rows[key]
        require(row["route"] == "Managed" and row["application_owner"] == row["route_owner"]
                and row["execution_test"] == BOT_SESSIONS, key)
        raw_denial(sdk, key, row)
        row["application_scope"] = "human-owner-bot-sessions"
        test_anchor(sdk, BOT_SESSIONS, calls=("fixture(returning(), OWNER)", invocation, "assert!(calls.is_empty())"))
        operation = owner_operation(sdk, row["route_owner"], "self.client.bot_session_scope()?", "caller.check_bot_session_scope()")
        row["supporting_tests"] = supporting(sdk, BOT_TESTS, [
            ("both_methods_require_active_returning_and_matching_human_before_io", "ErrorCode::FailedPrecondition"),
            ("rejects_malformed_bot_and_session_ids_before_io", "TinkleError::Codec"),
            ("foreign_bot_and_session_denials_preserve_codes_and_redact_peer_details", "err.code(), code", "!diagnostic.contains"),
            ("owner_change_or_open_channel_denial_withholds_list_and_revoke_confirmation", "read.is_err()", "revoke.unwrap(), Unconfirmed"),
        ], f"bots.{operation}(", "assert!(calls.is_empty())")
    rows["Bots/GetBotSessions"]["supporting_tests"].append(test_anchor(
        sdk, BOT_TESTS + "malformed_ids_duplicates_and_invalid_timestamps_reject_the_entire_snapshot",
        "result, Err(TinkleError::Codec", calls=("bots.load_bot_sessions(BOT)", "respond(&mut calls, GET_BOT_SESSIONS, reply)")))
    rows["Bots/RevokeBotSession"]["supporting_tests"] += supporting(sdk, BOT_TESTS, [
        ("ambiguous_revoke_replies_never_confirm_replay_or_trigger_a_read", "REVOKE_BOT_SESSION, reply", "result.unwrap(), Unconfirmed"),
        ("lost_revoke_reply_is_unconfirmed_and_not_replayed_on_reconnect", "client.reconnect(", "result.unwrap(), Unconfirmed"),
        ("dropping_dispatched_revoke_does_not_replay_or_complete_the_next_read", "late.send(confirmed", "sessions[0].id, OTHER"),
    ], "bots.revoke_bot_session(BOT, ID)", "assert!(calls.is_empty())")


def desktop_evidence(sdk, rows):
    client = (sdk / "src/client.rs").read_text()
    desktop = '#[cfg(any(target_os = "linux", target_os = "macos", target_os = "windows"))]'
    require(desktop + '\n#[path = "restricted.rs"]\npub mod restricted;' in client and
            desktop + '\npub use client::restricted;' in (sdk / "src/lib.rs").read_text(),
            "review restricted host platforms")
    owner_operation(sdk, "restricted::opt_in", ".for_session_generation(generation)",
                    ".check_owner_read(Some(expected_owner))", sync=True)
    owner_operation(sdk, "restricted::submit", "expected_owner:Some(self.owner)",
                    ".call_initialized_with_budget(method,", "progress.dispatched.load(", "Outcome::Uncertain")
    owner_operation(sdk, "restricted::pending_terms_of_service", ".get_terms_of_service_update(")
    owner_operation(sdk, "restricted::review_end_group_call", "chat.owner_id==self.owner", "s.manage_video_chats",
                    "self.lookup(room,id)", "Some(State::StartedAt(_))")
    owner_operation(sdk, "restricted::lookup", ".get_group_call(", "c.group_call_id==id", "==Some(target)")
    owner_operation(sdk, "client::call_initialized",
                    "ifmatches!(method,tinkle_sdk_schema::methods::callsservice::END_GROUP_CALL"
                    "|tinkle_sdk_schema::methods::channelsservice::GET_CHANNEL_MESSAGES"
                    "|tinkle_sdk_schema::methods::helpservice::ACCEPT_TERMS_OF_SERVICE)"
                    "{returnErr(TinkleError::Configuration(")
    fixture = (sdk / "tests/restricted.rs").read_text()
    check_function(fixture, "expect", "assert_eq!(req.method,method)", "assert_eq!(req.payload,body.encode_to_vec())")
    check_function(fixture, "close", "self.requests.try_recv().is_err()")
    check_function(fixture, "acceptance", "terms_id:terms().id", "self.expect(help::ACCEPT_TERMS_OF_SERVICE,request)")
    check_function(fixture, "end", "p::EndGroupCallRequest{group_call_id:17}", "self.expect(calls::END_GROUP_CALL,request)")
    for key, call in [("Calls/EndGroupCall", "call.confirm_end_group_call()"),
                      ("Help/AcceptTermsOfService", "doc.accept_terms_of_service(CONSENT)")]:
        row = rows[key]
        require(row["route"] == "Managed" and row["application_owner"] == row["route_owner"], key)
        row["application_scope"] = "desktop-rust-opt-in"
        raw_denial(sdk, key, row)
        row["supporting_tests"] = [test_anchor(
            sdk, HOST + "owner_and_generation_are_required_even_after_review",
            calls=("RestrictedHost::opt_in(&c, 81).is_err()", "c.suspend()", call + ".await.is_err()"))]

    terms = rows["Help/AcceptTermsOfService"]
    owner_operation(sdk, terms["route_owner"], "consent.terms_id!=self.id()", ".pending_terms_of_service()",
                    "p.terms==self.terms", "[8,1]=>Outcome::Confirmed")
    terms["supporting_tests"] += supporting(sdk, HOST, [
        ("consent_is_exact_and_cannot_follow_replaced_or_absent_terms", "accept_terms_of_service(wrong).await.is_err",
         "peer.terms(replacement)", "result.is_err"),
        ("late_acceptance_after_concurrent_denial_is_uncertain", "peer.acceptance(", "PermissionDenied", "result.unwrap(), Outcome::Uncertain"),
    ], ".accept_terms_of_service(")
    end = rows["Calls/EndGroupCall"]
    owner_operation(sdk, end["route_owner"], ".review_end_group_call(self.room,self.id)",
                    "current.revision!=self.revision", "management.pending()", "self.verify_end(&bytes)")
    owner_operation(sdk, "restricted::verify_end", "p::EndGroupCallResponse::decode(bytes)",
                    "calls.apply(&reply.updates,epoch,source)", "self.host.lookup(self.room,self.id)",
                    "call.revision>self.revision", "Some(State::EndedAt(_))", "call.participant_count==0")
    end.update(response_handling="call-hint", response_owner="restricted::verify_end",
               response_evidence="focused", response_test=paired_room_evidence(sdk))
    end["supporting_tests"] += supporting(sdk, HOST, [
        ("end_rechecks_owner_room_and_exact_live_revision_before_dispatch", "review.revision(), 7", "assert!(result.is_err"),
        ("end_refusal_is_distinct_from_lost_or_malformed_reply", "peer.end(reply)", "Outcome::Rejected", "Outcome::Uncertain", "result.unwrap(), expected"),
        ("retiring_connection_during_end_does_not_confirm_or_repeat_it", "calls::END_GROUP_CALL", "c.suspend()", "result.unwrap(), Outcome::Uncertain"),
        ("retained_end_is_neither_reissued_nor_overwritten", "confirm_end_group_call().await.is_err", "assert_eq!(retained,"),
    ], ".confirm_end_group_call()")


def paired_room_evidence(sdk):
    examples = sdk / "examples"
    require('#[cfg(test)]\n#[path = "support/paired_room_probe.rs"]\nmod paired_room_probe;'
            in (examples / "native-fixture.rs").read_text(), "missing paired room probe")
    check_function((examples / "support/paired_room_probe.rs").read_text(), "expect_call_change",
                   "client.next_event().await", "ifmatches!(event,SyncEvent::CallsChanged){returnOk(())")
    require("EndGroupCallResponse{updates:vec![Update{change:Some(update::Change::GroupCallChanged("
            in compact((examples / "support/room_call.rs").read_text()), "missing group end response hint")
    return test_anchor(sdk, PAIRED_ROOM, 'filter(|v| *v == "EndGroupCall").count() == 1',
                       calls=("for lost in [false, true]", "review.confirm_end_group_call().await?",
                              "if lost { Outcome::Uncertain } else { Outcome::Confirmed }",
                              "anyhow::ensure!(outcome == expected,", "expect_call_change(&b).await?;",
                              "if !lost { expect_call_change(&a).await?; }", "result??;"))


def call_delivery(sdk):
    # The shared inbox test uses EndCall. Do not assign it to EndGroupCall.
    owner_operation(sdk, "service_catalog::route_hints", "calls.apply(entries,epoch,revision)")
    owner_operation(sdk, "call_updates::current", "self.epoch==epoch", "self.generation.source_revision==revision",
                    "self.session.active_on(&self.generation)", sync=True)
    owner_operation(sdk, "call_updates::apply", "self.current(epoch,revision)", "floors.admit(self.owner,entry)",
                    "ifdirty{self.changed.notify_one()", sync=True)
    owner_operation(sdk, "call_updates::admit", "Change::GroupCallChanged(v)", sync=True)
    owner_operation(sdk, "sync::receive", "calls.changed.notified()=>Some(SyncEvent::CallsChanged)")
    owner_operation(sdk, "client::next_event", "|SyncEvent::CallsChanged){continue;}", ".effect_event_current(&evt,&mgr)")
    owner_operation(sdk, "client::effect_event_current", "matches!(event,SyncEvent::CallsChanged)",
                    "calls.current(self.reconcile_epoch(),self.retirement.revision())")
    return dict(event="SyncEvent::CallsChanged", inbox="call_updates::apply", receive="sync::receive",
                delivery="client::next_event", fence="client::effect_event_current", direct_call_test=CALL,
                group_call_test=PAIRED_ROOM,
                admission_test=test_anchor(sdk, "src/call_updates.rs::revisions_belong_to_the_resource_not_the_socket_or_peer",
                                           "assert!(admit(Change::GroupCallChanged", "assert!(!admit(roster(7)"))


def content_evidence(sdk, rows):
    fixture = (sdk / "tests/content_settings.rs").read_text()
    check_function(fixture, "script", "expect(calls,method).await.send(outcome)")
    check_function(fixture, "expect", "assert_eq!(req.method,method)", "method==rpc::SET_CONTENT_SETTING",
                   "p::SetContentSettingRequest{scopes:vec![SENSITIVE]}", "assert!(req.payload.is_empty())")
    owner_operation(sdk, "content_settings::capture", "caller.check_owner_read(Some(owner))", sync=True)
    owner_operation(sdk, "content_settings::call", ".call_initialized_with_budget(method,",
                    "decode(&bytes,method)", ".check_call_admission_progress(method,Some(progress))")
    owner_operation(sdk, "content_settings::load_sensitive_content", "ContentScope::capture(self.client,owner)?.read()")
    owner_operation(sdk, "content_settings::read", "self.call(GET_CONTENT_SETTINGS,p::GetContentSettingsRequest{}")
    owner_operation(sdk, "content_settings::set_sensitive_content", 'g.profile.get().is_some()',
                    'self.change_sensitive_content(owner,desired).await', 'self.set_sensitive_content_once(owner,desired).await')
    owner_operation(sdk, "content_settings::set_sensitive_content_once", "ContentWriter::reserve(self.client)",
                    "ifscope.read().await?==desired{returnOk(AlreadySet);}", "scopes:vec![SENSITIVE]",
                    "scope.call(SET_CONTENT_SETTING,request,&progress)", "Ok(state)ifstate==desired=>Ok(Confirmed)",
                    "observed:scope.read().await.ok()")
    owner_operation(sdk, "content_settings::decode", "(1,body)ifstate.is_none()",
                    "state=Some(preference(body)?)", "(2,body)ifmethod==SET_CONTENT_SETTING",
                    "p::Update::decode(body).ok()?", sync=True)
    owner_operation(sdk, "client::call_initialized", "content_settings::ContentWriter::reserve(self)")
    shared = supporting(sdk, CONTENT, [
        ("requires_returning_and_matching_owner_before_io", ".load_sensitive_content(owner)", ".set_sensitive_content(owner, Enabled)", "calls.is_empty"),
        ("denial_on_open_channel_fences_preflight_and_post_dispatch_reply", ".load_sensitive_content(42)", "PermissionDenied", "Unconfirmed { observed: None }"),
        ("lost_reply_does_not_replay_on_reconnect", "rpc::SET_CONTENT_SETTING", "Unconfirmed", "client.reconnect(", "state.unwrap(), Enabled"),
    ], ".load_sensitive_content(", ".set_sensitive_content(")
    for method in ("GetContentSettings", "SetContentSetting"):
        row = rows["Account/" + method]
        require(row["route"] == "Unary" and row["application_test"] == PREFERENCE, method)
        row["application_scope"] = "owner-sensitive-only"
        row["supporting_tests"] = shared.copy()
    setter = rows["Account/SetContentSetting"]
    setter["application_response_owner"] = "content_settings::decode"
    setter["supporting_tests"] += supporting(sdk, CONTENT, [
        ("generated_and_raw_toggles_hold_the_writer_until_reply", ".set_content_setting(", ".call_raw(", "calls.is_empty"),
        ("repeated_and_future_updates_do_not_override_the_method_result", "Confirmed"),
        ("invalid_preflight_never_authorizes_a_toggle", "rpc::GET_CONTENT_SETTINGS", "TinkleError::Codec", "calls.is_empty"),
        ("ambiguous_or_inconsistent_toggle_only_reconciles_by_read", "rpc::SET_CONTENT_SETTING, reply",
         "rpc::GET_CONTENT_SETTINGS, recovery", "Unconfirmed { observed }"),
        ("overlapping_clone_cannot_start_another_read_modify_write", "other.account().set_sensitive_content", "TinkleError::Sync"),
        ("same_owner_replacement_cannot_inherit_a_pending_change", "replace_trust_source", "result.is_err", "calls.is_empty"),
    ], ".set_sensitive_content(")


def recent_read_evidence(sdk, row):
    require(row.get("application_test") == RECENTS and row["route"] == "Facade" and
            row["application_owner"] == "recent_reactions::load_recent_reactions", "review recent reaction read")
    owner_operation(sdk, "recent_reactions::load_recent_reactions", "caller.fetch_recent_reactions(owner).await?.into_items()")
    owner_operation(sdk, "updates::fetch_recent_reactions", "self.check_owner_read(Some(owner))",
                    ".call_initialized_with_budget(GET_RECENT_REACTIONS,Zeroizing::new(p::GetRecentReactionsRequest{}",
                    "recent_reactions::decode(&wire)", "self.check_call_admission_progress(GET_RECENT_REACTIONS,")
    fixture = (sdk / "src/updates/reaction_tests.rs").read_text()
    check_function(fixture, "recent", "assert_eq!(request.method,GET_RECENT_REACTIONS)", "assert!(request.payload.is_empty())")
    test_anchor(sdk, RECENTS, calls=("tokio::join!(client.load_recent_reactions(42), async { calls.recent().await.send(choices())",))
    row.update(application_scope="owner-read-only", rpc_caller="updates::fetch_recent_reactions",
               supporting_tests=[test_anchor(sdk, HELD_RECENTS, "assert!(result.is_err())",
                                             calls=("client.load_recent_reactions(42)", "db.clear_principal(USER)"))])
    row['repair_owner'] = 'updates/engagement::refresh_engagement'
    row['live_refresh_test'] = test_anchor(
        sdk, REFRESH + 'live_tag_11_and_saved_choices_refresh_without_progress_and_survive_reopen',
        'assert_eq!(count(sql, "recipient_updates_v1"), 0)', 'asset_version: u64::MAX',
        calls=('client.start(vec![])', '.apply_message_updates(', 'calls.recent().await.send(choices())',
               'offline .local_recent_reactions()', 'assert!(!offline.is_connected().await)'))
    row["decoder_test"] = test_anchor(
        sdk, "src/recent_reactions.rs::recent_reactions_reject_ambiguous_duplicate_and_oversized_identities",
        "assert!(parse(items).is_err", calls=("decode(&p::GetRecentReactionsResponse", "decode(&[0; 4097])"))
    row["facade_test"] = test_anchor(
        sdk, "tests/reaction_contract_regressions.rs::recents_are_bounded_and_reaction_retries_keep_the_caller_operation",
        'ends_with("/GetRecentReactions")', "matches!(recent, Err(TinkleError::Codec",
        calls=(".get_recent_reactions(p::GetRecentReactionsRequest {})",))


def recent_page_evidence(sdk, row, project):
    require(row.get("test") == RECENTS and row["recipient"] == "reread", "review recent reaction replay")
    require("RecentReactionsChanged(_)=>{#[cfg(test)]{self.recent_reactions=true;}"
            "#[cfg(not(test))]returnErr(invalid());}" in compact(project), "review recent reaction admission")
    owner_operation(sdk, "updates::update_step", "#[cfg(test)]ifpage.recent_reactions{",
                    "page.applied.recent_reactions=Some(self.fetch_recent_reactions(owner).await?);",
                    "pos.commit(db,change,")
    storage = (sdk.parent / "tinkle-sdk-storage/src/updates.rs").read_text()
    check_function(storage, "commit", "ifletSome(reactions)=&applied.recent_reactions{reactions.replace(&tx,self)?;", sync=True)
    fixture = (sdk / "src/updates/reaction_tests.rs").read_text()
    check_function(fixture, "hint", "Change::RecentReactionsChanged(p::RecentReactionsChanged{})", sync=True)
    check_function(fixture, "page", "assert_eq!(r.method,LIST_UPDATES)", "change:Some(change)")
    test_anchor(sdk, RECENTS, 'position.checkpoint(), Some(b"next"', "ORDER BY ordinal", "u64::MAX.to_be_bytes",
                calls=("reader.update_step(pass, true)", "calls.page(vec![hint(), hint()]).await; calls.recent().await.send(choices())"))
    row["reread_owner"] = "updates::fetch_recent_reactions"
    row["supporting_tests"] = [
        test_anchor(sdk, REACTION_TESTS + "recent_reactions_failure_and_sql_rollback_keep_prior_page_for_retry",
                    "TinkleError::CursorStore", 'checkpoint(), Some(b"cut"', "Ok(Step::Rescan)",
                    calls=("reader.update_step(pass, true)", "calls.page(vec![message, hint()])", "calls.recent()")),
        test_anchor(sdk, HELD_RECENTS, 'assert_eq!(cut, b"cut")',
                    calls=("reader.update_step(&next, true)", "calls.page(vec![hint()])", ".replace_trust_source(")),
    ]
    row["decoder_test"] = test_anchor(
        sdk, REACTION_TESTS + "recent_reactions_nonempty_hint_blocks_page_without_hiding_access_sibling",
        "decoded.updates[0].change, Some(access)", "decoded.updates[1].change.is_none", calls=("decode(&wire)",))
    row["storage_tests"] = [test_anchor(
        sdk, "../tinkle-sdk-storage/src/updates.rs::recent_reactions_replace_reopen_rollback_reset_and_wipe_are_scoped",
        "assert!(replace(false).is_err", "assert!(held.commit", calls=("Transition::Reset(", "db.clear_principal(USER)"))]


def account_page_evidence(sdk, rows, source, project):
    fixture = (sdk / 'src/updates/account_tests.rs').read_text()
    storage = sdk.parent / 'tinkle-sdk-storage'
    require('#[cfg(test)]\n#[path = "updates/account_tests.rs"]\nmod account_tests;' in source,
            'missing account recipient test module')
    require('#[cfg(test)]\n#[path = "account_tests.rs"]\nmod tests;' in
            (storage / 'src/updates/account.rs').read_text(), 'missing account storage test module')
    group = '|'.join(name + '(_)' for name in ACCOUNT_POLICIES if name != 'SessionChanged')
    require(f'_account@({group})=>{{#[cfg(test)]if!valid_account_change(&_account,None)'
            '{returnErr(invalid());}#[cfg(not(test))]returnErr(invalid());}' in compact(project),
            'review test-only account recipient admission')
    owner_operation(sdk, 'updates::account_withdrawal',
                    'valid_account_change(change,Some(owner))', '.project(change.clone(),"recipient-policy-probe")',
                    'UserChanged(x)ifx.user_id==owner=>work.profile=true',
                    'NotificationSettingsChanged(x)ifx.scopes.is_empty()=>work.slots.extend(7..=9)',
                    *ACCOUNT_POLICIES.values(), sync=True)
    owner_operation(sdk, 'updates::update_step', '#[cfg(test)]let(mutaccount,blocked)=',
                    'account_withdrawal(owner,&batch.updates)', 'self.bind_recipient_account(owner,&mutwork).await?',
                    'self.withdraw_recipient_account(pos,&work).await?', 'page.applied.account=account;',
                    'page.project(entry.change.ok_or_else(invalid)?,&self.cloud_namespace)?',
                    '#[cfg(test)]ifletSome(work)=&account{wake_account_repair(self,generation,work);}')
    owner_operation(sdk, 'updates::wake_account_repair', 'generation.account_updates.repair(',
                    'generation.invalidate_profile()',
                    'ifwork.slots.contains(&12){client.session_state.dirty(Some(generation.clone()));}', sync=True)
    owner_operation(sdk, 'updates::withdraw_recipient_account', 'pos.withdraw_account(db,&withdrawal,',
                    'caller.check_owner_read(Some(owner)).is_ok()', 'wake_account_repair(')
    check_function((storage / 'src/updates.rs').read_text(), 'commit',
                   'account.apply(&tx,self)?', 'tx.commit()', sync=True)
    check_function(fixture, 'hints', *(f'Change::{name}(p::{name}' for name in ACCOUNT_POLICIES), sync=True)
    hints = flow_source(fixture).partition('fn hints()')[2].partition('\n}')[0]
    require(re.findall(r'Change::(\w+)\(', hints) == list(ACCOUNT_POLICIES),
            'review account fixture policy cardinality/order')
    check_function(fixture, 'recipient_fixture', 'LIST_UPDATES=>{', 'tx.send((req,reply)).await.unwrap()',
                   'test(&client,&reader,&pass,&db,&observer,&scope,&mutcalls).await', 'assert!(calls.is_empty())')
    primary = test_anchor(sdk, ACCOUNT_PAGE, 'assert!(!client.committed_sync_enabled())',
                          'Ok(Step::Rescan)', 'revision.directory, before.directory + 1',
                          'revision.preferences > before.preferences', 'pos.checkpoint(), Some(b"next".as_slice())',
                          'send.send(reply([hints(), hints()].concat(), b"next"))',
                          'caught_up_after_repair(reader, pass, calls, b"next")',
                          calls=('recipient_fixture(', 'reader.update_step(pass, true)',
                                 'send.send(reply([hints(), hints()].concat(),',
                                 'caught_up_after_repair(reader, pass, calls,'))
    supports = supporting(sdk, ACCOUNT_TESTS, [
        ('all_eight_recipient_dispositions_are_negative_scoped_and_coalesced',
         'let expected = [ (false, false, vec![7], vec![]), (true, false, vec![], vec![]), '
         '(false, true, vec![8], vec![]), (false, false, vec![], vec![4]), '
         '(false, false, vec![], vec![8]), (false, false, vec![], vec![10]), '
         '(false, false, vec![], vec![11]), (false, false, vec![], vec![12]), ];',
         'hints().into_iter().zip(expected)', 'account_withdrawal(42, &[hint.clone(), hint.clone()])',
         'page.project(hint.change.unwrap(), "source").unwrap()',
         'work.slots.into_iter().collect::<Vec<_>>(), slots',
         'page.applied.messages.is_empty() && page.applied.accepted.is_none()'),
        ('recipient_account_progress_withdrawal_and_repair_roll_back_and_publish_after_commit',
         'pos .commit(&db, page(),', 'assert!(!wake.has_changed().unwrap())',
         'assert!(wake.has_changed().unwrap())', 'next.checkpoint(), Some(b"next".as_slice())',
         'db.load_journal(OWNER, "target:user:7").unwrap(), Some(91)'),
        ('mixed_unsupported_and_invalid_owner_hints_withdraw_only_valid_siblings_at_old_progress',
         'Change::ScheduledMessagesChanged(', 'session_id: "bad"', 'user_id: 99',
         '.withdraw_account(&db, &binding(work), || true)', 'pos.checkpoint(), Some(b"cut".as_slice())'),
        ('malformed_account_leaves_cannot_hide_valid_withdrawals_or_move_progress',
         'decode(&raw_page(tag, &body))', 'assert!(batch.updates[1].change.is_none()',
         'assert!(!valid && work.is_empty())', 'all.slots.into_iter().collect::<Vec<_>>(), [7, 8, 9]'),
        ('recipient_account_negatives_survive_quarantine_hydration_race_before_repair_and_retry',
         'reader.update_step(pass, true)', 'send.send(recipient_reply(updates, b"must-not-advance", false))',
         'Err(TinkleError::Codec(_))', 'db.load_journal(OWNER, denied).unwrap(), Some(91)',
         'pos.checkpoint(), Some(b"cut".as_slice())', 'caught_up_after_repair(reader, pass, calls, b"cut")'),
        ('recipient_account_negatives_survive_nonadvancing_partial_before_repair_and_retry',
         'reader.update_step(pass, true)', 'send.send(recipient_reply(updates, b"cut", true))',
         'Err(TinkleError::Codec(_))', 'pos.checkpoint(), Some(b"cut".as_slice())',
         'caught_up_after_repair(reader, pass, calls, b"cut")'),
    ])
    storage_tests = supporting(sdk, '../tinkle-sdk-storage/src/updates/account_tests.rs::', [
        ('recipient_account_restart_reset_repair_and_wipe_keep_scopes_and_journals_separate',
         'drop(db)', 'Transition::Reset(b"reset")', 'db.clear_principal(P)',
         'db.load_journal(P, "target:user:7").unwrap(), Some(93)'),
        ('recipient_account_failures_and_stale_workers_cannot_publish_or_change_binding',
         'CREATE TRIGGER fail_account_progress', 'held.commit(&db, transition(), || true).is_err()',
         'db.directory_revision(P, "other-enrollment").unwrap(), 0'),
        ('recipient_account_blocked_page_retry_survives_reopen_and_completed_repair',
         '.withdraw_account(&db, &work("scope-a"), || true)', 'drop(db)',
         'repair(&db, P, "scope-a")', 'pos.pending() == Pending::None && pos.partial()'),
        ('recipient_account_negative_backlog_coalesces_without_losing_new_peers',
         '.withdraw_account(&db, &work, || true)', 'assert!(count < 32)', 'assert_eq!(count, 160)'),
        ('recipient_account_initial_and_replacement_cuts_require_a_full_domain_rebuild',
         'Transition::AccountCut', 'Transition::AccountReset', 'work.slots = (1..=12).collect()',
         'assert_eq!(read().checkpoint(), Some(b"initial".as_slice()))'),
        ('recipient_account_process_exit_before_commit_recovers_the_prior_atomic_state',
         '|| std::process::exit(73)', 'assert_eq!(status.code(), Some(73))',
         'Some(b"cut".as_slice())', 'db.directory_revision(P, "scope-a").unwrap(), before'),
    ])
    workers = account_worker_evidence(sdk)
    for name in ACCOUNT_POLICIES:
        row = rows[name]
        require(row.get('test') == primary and row['recipient'] == 'reread', f'review account replay: {name}')
        row.update(withdrawal_owner='updates::account_withdrawal', repair_owner='updates::wake_account_repair',
                   supporting_tests=supports.copy(), storage_tests=storage_tests.copy(), actual_worker_tests=workers.copy())


def account_worker_evidence(sdk):
    require('#[path = "../tests/support/account_overflow.rs"]\nmod account_overflow;' in
            (sdk / 'src/publication_viewer_tests.rs').read_text(), 'missing account overflow fixture module')
    require('#[path = "../../src/updates/worker_tests.rs"]\nmod recipient_workers;' in
            (sdk / 'tests/support/account_overflow.rs').read_text(), 'missing actual recipient worker module')
    fixture = (sdk / 'src/updates/worker_tests.rs').read_text()
    check_function(fixture, 'hints', *(f'Change::{name}(' for name in ACCOUNT_POLICIES), sync=True)
    hints = flow_source(fixture).partition('fn hints()')[2].partition('\n}')[0]
    require(re.findall(r'Change::(\w+)\(', hints) == list(ACCOUNT_POLICIES),
            'review actual worker policy cardinality/order')
    check_function(fixture, 'new', 'rpc::updatesservice::GET_UPDATE_STATE=>',
                   'rpc::updatesservice::LIST_UPDATES=>', 'plan.polls.push(req.after_checkpoint.to_vec())',
                   'held.send(Held(d,reply))', sync=True)
    check_function(fixture, 'release', 'reply.send(None)', sync=True)
    check_function(fixture, 'blocked', 'client.cloud_sync_status().await==CloudSyncStatus::Failed',
                   'assert_ne!(client.cloud_sync_status().await,CloudSyncStatus::CaughtUp)')
    check_function(fixture, 'caught_up', 'client.cloud_sync_status().await!=CloudSyncStatus::CaughtUp',
                   'assert_eq!(progress(db),(checkpoint.to_vec(),0,0))',
                   'sessions.fresh&&sessions.value.len()==1&&sessions.value[0].active_date>0')
    return supporting(sdk, WORKER_TESTS, [
        ('recipient_initial_cut_and_reset_wait_for_all_actual_account_workers',
         'blocked(&client, &db, b"cut", 1)', 'Page::ResetRequired(',
         'blocked(&client, &db, b"reset", 1)', 'caught_up(&client, &db, b"reset")',
         'assert_eq!(gate.plan.lock().unwrap().cuts, 1)'),
        ('recipient_all_eight_tags_wait_for_real_replies_and_refence_inflight_hints',
         'for (index, change) in hints()', '7 => Domain::Sessions',
         'let replacement = gate.held(&[domain]).await', 'assert_eq!( payloads, 0,',
         'let blocked = directory_read(&client, &db, async || {',
         'client.local_is_blocked(OWNER, PEER).await', 'assert_eq!( blocked, Some(false),',
         'rpc::accountservice::GET_SESSIONS', 'plan.reads.iter().filter(|m| m.as_str() == method).count() >= 2'),
        ('recipient_interrupted_restart_reissues_durable_work_without_reseeding',
         'gate.restore(path, store)', 'assert!(!client.committed_sync_enabled())',
         'assert_eq!(progress(&db), durable)', 'assert_eq!(obligations(&db), work)',
         'gate.plan.lock().unwrap().cuts, 0,', '.all(|p| p == b"durable")'),
    ], 'client.start_committed_sync()', 'gate.held(', 'blocked(', 'gate.release(', 'caught_up(')


def publication_viewer(sdk):
    owner = "publication_viewer::watch_publication_invalidation"
    operation = owner_operation(sdk, owner, sync=True)
    require('#[cfg(test)]\n#[path = "publication_viewer_tests.rs"]\nmod tests;' in
            (sdk / 'src/publication_viewer.rs').read_text(), 'missing publication viewer test module')
    owner_operation(sdk, 'publication_viewer::invalidation', 'ifid>0&&revision>0',
                    '_=>Invalidation::All', sync=True)
    owner_operation(sdk, 'publication_viewer::decode', 'ifany.merge(payload).is_err(){any.value.clear();}',
                    '"type.googleapis.com/tinkle.v1.DailyRemoved"',
                    '"type.googleapis.com/tinkle.v1.PostChanged"',
                    '.map_or(Some(Invalidation::All),invalidation)', sync=True)
    owner_operation(sdk, 'publication_viewer::invalidate_publication_viewers',
                    'Arc::ptr_eq(generation,&live.generation)', 'self.session_state.active_on(generation)',
                    'live.handle.conn.is_closed()')
    return dict(owner=owner, scope="live invalidation only", tests=[
        test_anchor(sdk, "tests/support/publications.rs::publication_viewer_requires_returning_and_stops_on_removal_or_rpc_denial",
                    "DailyRemoved", "PermissionDenied", "post.await", calls=(f".{operation}(",)),
        test_anchor(sdk, "src/publication_viewer_tests.rs::encrypted_leaves_stop_only_matching_viewers_even_before_first_poll",
                     "notify(removed(ID))", "poll!(&mut other).is_pending()", calls=(f".{operation}(",)),
        test_anchor(sdk, 'src/publication_viewer_tests.rs::malformed_recognized_hints_stop_all_armed_viewers_before_first_poll',
                    'malformed("DailyRemoved")', 'malformed("PostChanged")', 'removed(-1)', 'revision: 0',
                    calls=(f'.{operation}(', 'host.host.notify(payload)', 'timeout(WAIT, daily)', 'timeout(WAIT, post)')),
        test_anchor(sdk, 'src/publication_viewer_tests.rs::reply_hints_require_the_original_scope_and_fail_closed_on_recognized_loss',
                    'Change::PostRemoved(p::PostRemoved::default())', '[(epoch + 1, revision), (epoch, revision + 1)]',
                    'assert!(poll!(&mut daily).is_pending())', 'assert!(poll!(&mut daily).is_ready())',
                    calls=('.for_application_scope(e, r)', '.for_application_scope(epoch, revision)',
                           '.invalidate_publication_viewers(&entries)')),
    ])


def rpc_rows(sdk, rows):
    trace_routes(sdk, rows)
    dispatch = test_anchor(sdk, DISPATCH, calls=(
        'let result = Box::pin(client.$get().$name(request!($req))).await;',
        'if methods::$module::$constant == methods::channelsservice::GET_CHANNEL_MESSAGES { '
        'assert!(matches!(result, Err(tinkle_sdk::TinkleError::Configuration(_)))); } else { let _: p::$resp = result.unwrap(); }',
        'tinkle_rpc_catalog!(exercise)', 'assert_eq!(expected.len(), 164); '
        'assert!(expected.remove(methods::channelsservice::GET_CHANNEL_MESSAGES)); assert_eq!(*seen.lock().unwrap(), expected)'))
    for key, row in rows.items():
        route = row["route"]
        if key == 'Channels/GetChannelMessages':
            require(route == 'Unary' and not row['response_updates'], 'review exact channel route')
            raw_denial(sdk, key, row)
            row.update(unary_denial_test=dispatch, route_owner='updates/channel::refresh_channel')
        elif route == "Unary":
            row.update(execution="dispatch-only", dispatch_test=dispatch)
        elif route == "Unavailable":
            denial = test_anchor(sdk, DENIAL, f"::{snake(key.split('/')[1]).upper()},", calls=(".call_raw_cancellable(",))
            row.update(execution="unavailable", application="blocked", denial_test=denial)

    for method, owner in [("GetUpdateState", "updates::initial_cut"), ("ListUpdates", "updates::update_step")]:
        row = rows["Updates/" + method]
        require(row["route"] == "Unavailable", f"review admission: {method}")
        constant = snake(method).upper()
        owner_operation(sdk, owner, f".update_rpc({constant},")
        test_anchor(sdk, SYNC, constant, calls=(".start_committed_sync(",))
        row.update(execution="test-only", execution_owner=owner, execution_test=SYNC)
    for method, owner in [("GetDialogs", "chats/snapshots::chat_list_snapshot"),
                          ("GetHistory", "chats/snapshots::chat_history_snapshot")]:
        operation = owner_operation(sdk, owner)
        test_anchor(sdk, SNAPSHOT, calls=(f".{operation}(",))
        rows["Messages/" + method].update(application="cache-only", application_owner=owner, application_test=SNAPSHOT)
    workflow_evidence(sdk, rows)
    reader_evidence(sdk, rows)
    chat_read_evidence(sdk, rows)
    bot_evidence(sdk, rows)
    recent_read_evidence(sdk, rows["Messages/GetRecentReactions"])
    desktop_evidence(sdk, rows)
    content_evidence(sdk, rows)
    return {"/tinkle.v1." + key.replace("/", "Service/"): row for key, row in rows.items()}


def chat_page_evidence(sdk, rows, source, body):
    # Reviewed tag labels from the pinned prost Update.change, not inferred from match order.
    for tag, name, policy in [(6, 'MessagePinsChanged', 'reread'), (7, 'MessageReactionsChanged', 'project'),
                              (8, 'PollChanged', 'project'), (11, 'RecentReactionsChanged', 'reread'),
                              (16, 'ReadStateChanged', 'reread'), (17, 'DraftChanged', 'reread'),
                              (18, 'UnreadMentionsChanged', 'reread'), (19, 'UnreadReactionsChanged', 'reread')]:
        row = rows[name]
        require(row['recipient'] == policy and row['evidence'] == 'test-only', f'review recipient tag {tag}: {name}')
        row['tag'] = tag
    # Follow the fixture module tree, including tests sharing a different reader's transport.
    for parent, path, module in [
        ('updates', 'updates/own_dialog_tests', 'own_dialog_tests'),
        ('updates', 'updates/thread_tests', 'thread_tests'),
        ('updates/thread_tests', 'thread_lists_tests', 'lists'),
        ('updates/thread_tests', 'unread_tests', 'unread_tests'),
        ('updates/thread_tests', 'activity_tests', 'activity'),
        ('updates/reaction_tests', 'engagement_tests', 'engagement_tests'),
        ('updates/engagement_tests', 'engagement_refresh_tests', 'refresh'),
        ('updates/engagement_tests', 'engagement_repair_tests', 'repair'),
        ('updates/engagement_tests', 'participants_tests', 'participants_tests'),
        ('chats/remote/tests', '../mutations/tests', 'mutations'),
        ('chats/remote/tests', '../mutations/channel_tests', 'channel_history'),
        ('chats/mutations/channel_tests', 'channel_repair_tests', 'repair'),
        ('chats/remote/tests', '../activity/send_tests', 'activity'),
        ('chats/mutations/tests', 'content_tests', 'content'),
    ]:
        declaration = ('#[cfg(test)]' if parent == 'updates' else '') + f'#[path="{path}.rs"]mod{module};'
        require(declaration in compact(flow_source((sdk / f'src/{parent}.rs').read_text())),
                f'missing chat fixture module: {module}')
    project = compact(body)
    require('self.applied.exact.push((target.clone(),x.message_id));self.repair(target);' in project,
            'missing exact message repair demand')
    test_anchor(sdk, rows['MessageChanged']['test'], 'assert_eq!(position.checkpoint(), Some(b"next".as_slice()))',
                calls=('assert!(db .next_channel_repair(OWNER, &deployment, 0) .unwrap() .is_none())',
                       'assert_eq!(reads.load(Ordering::SeqCst), 0)', 'let exact = db .next_channel_repair(',
                       'assert_eq!(exact.ids(), [8])'))
    check_function((sdk / 'src/updates/reaction_tests.rs').read_text(), 'run', 'security.mode=Mode::Returning',
                   'tx.send((r,reply)).await.unwrap()', 'test(&client,&reader,&pass,&db,&sql,&mutcalls)',
                   'assert!(calls.0.is_empty())')
    check_function(source, 'update_step', 'page.project(entry.change.ok_or_else(invalid)?,&self.cloud_namespace)?;',
                   '#[cfg(test)]if!page.threads.is_empty(){', 'self.refresh_threads(&mutpage,pass,pos,&wire)',
                   'applied:&page.applied,', 'pos.commit(db,change,', 'ifrefresh{generation.dialogs.hint(&[]);}')
    threads = (sdk / 'src/updates/thread_tests.rs').read_text()
    check_function(threads, 'step', 'self.step_from(b"cut",b"next",changes,serve)')
    check_function(threads, 'step_from', 'self.reader.update_step(&self.pass,true)', 'assert_eq!(r.method,LIST_UPDATES)',
                   'updates:changes.into_iter().map(|c|p::Update{change:Some(c)})')
    check_function(threads, 'bodies', 'assert_eq!(r.method,GET_MESSAGES)', 'target:target(key),message_ids:ids.to_vec()')
    require('MessagePinsChanged(_hint)=>{#[cfg(test)]self.threads.pins(_hint)?;#[cfg(not(test))]returnErr(invalid());}'
            in project, 'review pin replay admission')
    owner_operation(sdk, 'updates/messages::pin_target', 'hint.thread_root_id.is_some_and(|id|id<=0)',
                    'hint.message_ids.len()>tinkle_sdk_schema::MAX_MESSAGE_IDS_PER_REQUEST',
                    'id<=0||!seen.insert(id)', sync=True)
    owner_operation(sdk, 'updates/threads::pins', 'Page::pin_target(&hint)?',
                    'self.scope(hint.target,root)?.pins.extend(hint.message_ids)',
                    'self.chats.entry(target).or_default().extend(hint.message_ids)', sync=True)
    owner_operation(sdk, 'updates/threads::refresh_threads', 'std::mem::take(&mutpage.threads.chats)',
                    '.update_rpc(tinkle_sdk_schema::methods::messagesservice::GET_MESSAGES,&request,)',
                    '!remaining.remove(&m.message_id)', 'page.disclosure(Some(m))?', 'page.repair(target)')
    pins = rows['MessagePinsChanged']
    check_function((sdk / 'src/updates/thread_lists_tests.rs').read_text(), 'pins',
                   'Change::MessagePinsChanged(', 'thread_root_id:Some(ROOT)', sync=True)
    test_anchor(sdk, pins['test'], 'f.checkpoint(b"end")', calls=('.step(vec![pins(&[])]',
                'assert_eq!(f.stored(2), private)', 'assert_eq!(f.stored(REPLY), shared)'))
    pins['chat_test'] = test_anchor(sdk,
        'src/updates/thread_lists_tests.rs::unscoped_pins_commit_exact_bodies_and_empty_selector_repair_with_checkpoint',
        'f.checkpoint(b"cut")', 'f.checkpoint(b"next")', '.targets(&f.db) .unwrap(), [DM]',
        'Ok(Step::Rescan) )); f.checkpoint(b"next").await; assert_eq!(f.stored(ROOT), fresh)',
        calls=('Change::MessagePinsChanged(p::MessagePinsChanged { target: target(DM), thread_root_id: None, message_ids: ids.to_vec()',
               'f.step(vec![hint(&[]), hint(&[])]', 'f.step(vec![hint(&[ROOT]), hint(&[ROOT])]',
               'bodies(calls, DM, &[ROOT], vec![fresh.clone()])', 'assert_eq!(f.stored(ROOT), fresh)',
               'assert_eq!(f.db.load_journal(USER, DM).unwrap(), Some(71))'))

    # Same page, independent constructors, validators and result assertions for tags 7 and 8.
    fixture = (sdk / 'src/updates/engagement_tests.rs').read_text()
    for name, helper, validator, change, invalid, result in [
        ('MessageReactionsChanged', 'reaction_update', 'valid_engagement', 'reaction_update(reacted(3))',
         'reaction_update(wrong)', 'assert!(results.iter().all(|r| r.count == 2 && r.chosen))'),
        ('PollChanged', 'poll_update', 'valid_poll_change', 'poll_update(poll_body(2, true, &[], false))',
         'poll_update(early)', 'assert!(poll.options.iter().all(|a| a.correct.is_none()))'),
    ]:
        body = f'self.disclosure(x.message.filter(crate::chats::engagement::{validator})'
        require(any(f'{name}(x)=>{arm}' in project for arm in (body + ',)?,', '{' + body + ')?}')),
                f'review recipient disclosure: {name}')
        check_function(fixture, helper, f'Change::{name}(p::{name}{{message:Some(m)}})', sync=True)
        require(rows[name].get('test') == ENGAGEMENT_PAGE, f'review recipient fixture: {name}')
        test_anchor(sdk, ENGAGEMENT_PAGE, 'checkpoint(), Some(b"cut".as_slice())', 'checkpoint(), Some(b"next".as_slice())',
                    calls=('reader.update_step(pass, true), async { calls.page(changes).await', 'assert!(step.is_err())',
                           'calls.page(vec![reaction_update(reacted(1)), change])', invalid, 'step.unwrap()', change,
                           result, 'assert_eq!(summary.revision, recent.revision)',
                           'assert!(db.load_journal(USER, ROOM).unwrap().is_none())'))
    rows['RecentReactionsChanged']['supporting_tests'].append(test_anchor(
        sdk, ENGAGEMENT_PAGE, 'asset_version: u64::MAX', calls=('hint(),', 'calls.recent().await.send(choices())')))

    require('DraftChanged(x)=>{ifx.draft_dialog_id<=0||x.draft_revision<0{returnErr(invalid());}self.dialog(x.target)?;}'
            in project, 'review recipient draft refresh')
    check_function(source, 'dialog', 'key(target)?;self.applied.refresh=true;', sync=True)
    dialogs = (sdk / 'src/updates/own_dialog_tests.rs').read_text()
    check_function(dialogs, 'changed', 'Change::DraftChanged(p::DraftChanged{target:d.target,',
                   'draft_dialog_id:d.draft_dialog_id.unwrap()', 'draft_revision:d.draft_revision.unwrap()', sync=True)
    check_function(dialogs, 'request', 'assert_eq!(r.method,method)', 'assert_eq!(r.payload,req.encode_to_vec())')
    check_function(dialogs, 'dialogs', 'self.request(rpc::GET_DIALOGS,')
    check_function(dialogs, 'readback', 'self.dialogs(None).await,page(d)')
    owner_operation(sdk, 'cloud::repair_dialogs', 'self.load_dialogs_at_revision(&mutscan,100,Some(incarnation),revision)')
    require(rows['DraftChanged'].get('test') == DRAFT_PAGE, 'review recipient draft fixture')
    test_anchor(sdk, DRAFT_PAGE, 'after_checkpoint: b"prior"', 'checkpoint(), Some(b"prior"',
                'pass.position(&db, &deployment).unwrap(); assert_eq!(position.checkpoint(), Some(b"next"',
                'reader.position(&pass).await.unwrap(); assert_eq!(position.checkpoint(), Some(b"next"',
                calls=('vec![changed(&fresh), changed(&fresh), changed(&old)]', 'updates.push(changed(&row(0, 0, None)))',
                       'server.request(LIST_UPDATES, request)', 'reader.update_step(&pass, true)', 'assert!(step.is_err())',
                       'assert!(matches!(step, Ok(Step::Rescan)))', 'assert_eq!(g.dialogs.revision(), before + 1)',
                       'assert_eq!(local(&c).await.dialog, old)',
                       'assert!(position.pending() == Pending::Refresh)', 'reader.repair_dialogs(&g, 42, g.dialogs.revision())',
                       'server.readback(&fresh)', 'assert_eq!(repaired.dialog, fresh)', 'assert_ne!(repaired.basis, basis)'))

    for name, kind in [('ReadStateChanged', 'markers'), ('UnreadMentionsChanged', 'mentions'),
                       ('UnreadReactionsChanged', 'reactions')]:
        arm = project.partition(name + '(x)=>{')[2].split('}else{', 1)
        thread = 'add(x.target,_root,Some(x.scope()))?' if kind == 'markers' else f'scope(x.target,_root)?.{kind}=true'
        require(len(arm) == 2 and 'self.threads.' + thread in arm[0] and
                arm[1].startswith(f'self.applied.unread.push(unread::{kind}(key(x.target)?));self.dialog(x.target)?;'),
                f'review chat and thread demand: {name}')
    unread = (sdk / 'src/updates/unread_tests.rs').read_text()
    check_function(unread, 'mention', 'Change::UnreadMentionsChanged(', 'thread_root_id:root', sync=True)
    rows['UnreadMentionsChanged']['chat_test'] = test_anchor(
        sdk, UNREAD + 'supervisor_repairs_after_restart_and_pages_are_scoped_offline', 'f.checkpoint(b"next")',
        calls=('let update = mention(None)', '.step( vec![update.change.clone().unwrap(), update.change.unwrap()]',
               'mentions(&mut f.calls, None, 8, 2,', 'assert_eq!(next.messages[0].message_id, REPLY)'))
    for name, change, result in [
        ('ReadStateChanged', 'Change::ReadStateChanged(hint)', '(state.read_outbox_max_id, state.unread_count), (Some(0), Some(2))'),
        ('UnreadReactionsChanged', 'Change::UnreadReactionsChanged(p::UnreadReactionsChanged { target: target(DM), thread_root_id: None',
         'chat.local_unread_reactions(None, 1) .await .unwrap() .total_count, Some(0)'),
    ]:
        rows[name]['chat_test'] = test_anchor(sdk, CHAT_UNREAD, calls=(change, result, 'hint.thread_root_id = None',
            'f.step(changes, async |_| {}).await, Ok(Step::Rescan)', 'Fixture::open(f.close().await, 42)'))


def activity_page_evidence(sdk, rows, body):
    # The very same changes must fail on the recipient path and work as live notifications.
    require('TypingChanged(_)|RoomOnlineCountChanged(_)=>returnErr(invalid()),' in compact(body),
            'review live-only recipient rejection')
    owner_operation(sdk, 'updates/thread_tests::checkpoint',
                    'assert_eq!(self.reader.position(&self.pass).await.unwrap().checkpoint(),Some(expected))')
    owner_operation(sdk, 'updates/activity_tests::live', 'change:Some(change)', 'notify(f,"Update",update).await')
    owner_operation(sdk, 'updates/activity_tests::notify', 'f.host.host.notify(payload(name,value)).await.unwrap()')
    owner_operation(sdk, 'updates/activity_tests::payload',
                    'lettype_url=ifname=="Update"{tinkle_sdk_schema::sync::DIALOG_UPDATE_URL.to_owned()}',
                    'else{format!("type.googleapis.com/tinkle.v1.{name}")}',
                    'Any{type_url,value:value.encode_to_vec(),}.encode_to_vec()', sync=True)
    rejection = test_anchor(sdk, ACTIVITY + 'recipient_rejects_both_live_cases_and_restart_has_no_activity',
        'f.step(vec![change.clone()], async |_| {}).await.is_err()); f.checkpoint(b"cut").await;',
        'let f = Fixture::open(dir, 42).await; f.checkpoint(b"cut").await;', calls=(
            'let changes = [ Change::TypingChanged(typing(None)), Change::RoomOnlineCountChanged(online(Room::ChatId(7), 3)), ]; '
            'for change in &changes { assert!(f.step(vec![change.clone()], async |_| {}).await.is_err())',
            'assert!(main.next().await.unwrap().unwrap().activities.is_empty()); '
            'assert!(count.next().await.unwrap().unwrap().sample.is_none()); for change in changes { live(&f, change).await; }',
            'while main.next().await.unwrap().unwrap().activities.is_empty() {}',
            'while count.next().await.unwrap().unwrap().sample.is_none() {}',
            'let main = chat.observe_activity().await.unwrap(); assert!(main.next().await.unwrap().unwrap().activities.is_empty())',
            'let count = chat.observe_online_count().await.unwrap(); assert!(count.next().await.unwrap().unwrap().sample.is_none())'))
    owner_operation(sdk, 'client::connect_generation',
                    'activity_backlog=self.config.connection.notification_capacity;',
                    'letadmit_activity=activity_backlog==0;ifactivity_barrier.is_none(){activity_backlog=activity_backlog.saturating_sub(1);}',
                    'if!admit_activity&&crate::chats::LiveActivity::discloses(&update){continue;}'
                    'ifmessage_reader.live_activity(&pump_generation,&update).await{continue;}')
    state = 'chats/activity/state::'
    owner_operation(sdk, state + 'discloses', 'Some(Change::TypingChanged(t))=>t.action()!=p::TypingAction::Cancel,',
                    'Some(Change::RoomOnlineCountChanged(r))=>r.sample.is_some(),_=>false,', sync=True)
    owner_operation(sdk, state + 'typing', 'expires<=now||expires-now>MAX_TYPING',
                    'expires=expires.max(floor)', 'expires<=floor', 'state.actor_floors.insert(key.clone(),expires);',
                    'ifaction==ChatActivityAction::Cancel{returnstate.actors.remove(&key).is_some();}', sync=True)
    owner_operation(sdk, state + 'live_activity', '(id,t.thread_root_id,false)', 'Scope::capture(&chat,root,online)',
                    '!Arc::ptr_eq(socket,&scope.socket)||!scope.current()',
                    'Some(Change::TypingChanged(t))ift.actor_id!=chat.scope.owner=>{socket.activity.typing(&scope,t,ticket.0)',
                    'Some(Change::RoomOnlineCountChanged(r))ifr.target==scope.room()=>{socket.activity.sample(&scope,r.sample,ticket,true)')
    owner_operation(sdk, state + 'activities', '*root==scope.root&&a.access==scope.access&&a.expires>now', sync=True)
    owner_operation(sdk, state + 'sample', '!live&&state.ticket(key)!=ticket', 'time>now||now-time>=SAMPLE_AGE',
                    'floor.is_some_and(|&at|at>=time)', 'state.sample_floors.insert(key.clone(),now);returnstate.samples.remove(key).is_some();',
                    'state.sample_floors.insert(key.clone(),time)', sync=True)
    owner_operation(sdk, state + 'online', 's.access==scope.access&&s.time+SAMPLE_AGE>now', 'count:s.count', sync=True)
    owner_operation(sdk, state + 'withdraw', 'Change::ChatMembersChanged(v))=>self.membership(v.chat_id,&v.user_ids)',
                    'Change::PrivacyChanged(_)|Change::ReconciliationRequired(_))=>self.clear()', sync=True)
    owner_operation(sdk, state + 'clear', 'state.actors.clear();state.samples.clear();', sync=True,
                    forbidden=('actor_floors.clear()', 'sample_floors.clear()'))
    owner_operation(sdk, 'chats/activity::activity_access', 'db.capture_thread_scope(&p,&key,root)',
                    'h.target_key==key', '!stream.valid', '!self.client.session_state.active_on(socket)')
    owner_operation(sdk, 'chats/activity::observe_activity', 'self.observe_scoped(None).await')
    owner_operation(sdk, 'chats/activity::observe_scoped', 'Scope::capture(self,root,false).await?')
    owner_operation(sdk, 'chats/activity::observe_online_count', 'Scope::capture(self,None,true).await?',
                    forbidden=('GET_ROOM_ONLINE_COUNT', '.get_room_online_count(', '.sample(', '.call_raw('))
    owner_operation(sdk, 'chats/activity::next', 'ifself.stop.is_cancelled()||!scope.current(){returnOk(None);}',
                    'letproof=scope.check().await?.for_message_repair()', '*last=Some((value.clone(),proof))',
                    'scope.retired()=>Ok(None)', 'self.stop.cancelled()=>Ok(None)')
    owner_operation(sdk, 'chats/activity::is_current', 'ifself.stop.is_cancelled()||!scope.current(){returnfalse;}',
                    'db.try_capture_live_message_scope(&scope.chat.scope.principal)else{returnfalse;}',
                    'self.delivered.try_lock()else{returnfalse;}',
                    'ifvalue!=snapshot||current.for_message_repair()!=*proof||!scope.current(){returnfalse;}',
                    'state.allows(&scope.chat.key)&&project(&state,scope).0==*snapshot&&!self.stop.is_cancelled()'
                    '&&!scope.socket.closed.is_cancelled()', sync=True)
    activity = flow_source((sdk / 'src/chats/activity.rs').read_text())
    for kind, projection in [('ChatActivity', 'activities'), ('ChatOnlineCount', 'online')]:
        handle = activity.partition(f'impl {kind}Subscription {{')[2].partition('\n}')[0]
        check_function(handle, 'is_current', f'pubfnis_current(&self,snapshot:&{kind}Snapshot)->bool',
                       f'self.0.is_current(snapshot,State::{projection})', sync=True)
        check_function(handle, 'next', f'self.0.next(State::{projection}).await')
    delivery = [
        test_anchor(sdk, ACTIVITY + 'busy_cache_binds_activity_but_never_discloses_the_handshake_backlog', calls=(
            'notify(count(1)).await.unwrap()', 'while denied.observe_activity().await.is_ok() {}',
            'assert!(actors.next().await.unwrap().unwrap().activities.is_empty())',
            'assert!(counts.next().await.unwrap().unwrap().sample.is_none())', 'client.account().get_sessions().await.unwrap()',
            'notify(count(2)).await.unwrap()', 'assert_eq!(sample.count, 2)')),
        test_anchor(sdk, ACTIVITY + 'held_disclosures_expire_without_another_pull', calls=(
            'assert!(actors.is_current(&held)); assert!(counts.is_current(&count)); sleep(Duration::from_secs(1)).await; '
            'assert!(!actors.is_current(&held)); assert!(!counts.is_current(&count))',)),
        test_anchor(sdk, ACTIVITY + 'another_members_rights_invalidate_only_that_room_and_allow_new_disclosures', calls=(
            'Change::ChatMembersChanged(', 'Change::ChatMemberPermissionsChanged(', 'assert!(!activity.is_current(&held))',
            'assert!(!counts.is_current(&count))', 'assert!(dm.is_current(&direct))')),
        test_anchor(sdk, ACTIVITY + 'cancellation_and_sample_floors_survive_privacy_and_reconciliation',
                    'notify(&f, "PrivacyChanged",', 'notify(&f, "ReconciliationRequired",', calls=(
                        'live(&f, Change::TypingChanged(cancel))', 'assert!(!activity.is_current(&held))',
                        'assert!(!counts.is_current(&count))', 'assert!(observer.next().await.unwrap().unwrap().sample.is_none())')),
        test_anchor(sdk, CHANNEL_REPAIR + 'domain_privacy_withdraws_only_on_the_original_generation', calls=(
            'route_domain_hints(&stale_caller, &stale, &changes) .await .is_err()',
            'route_domain_hints(&caller, &socket, &changes) .await .unwrap()', 'assert!(next.activities.is_empty())')),
    ]
    for tag, name, observer, fixture, checks in [
        (52, 'TypingChanged', 'observe_activity', 'chat_thread_expiry_cancel_and_observer_lifetimes', (
            'thread.observe_activity()', 'live(&f, Change::TypingChanged(hint))', '(42, DM, Some(ROOT))',
            'assert_eq!(row.activities[0].actor_id, 7)', 'action: p::TypingAction::Cancel as i32',
            'assert!(replies.is_current(&row))', 'assert!(!main.is_current(&wrong))', 'assert!(!other.is_current(&row))',
            'assert!(replies.next().await.unwrap().unwrap().activities.is_empty()); assert!(!replies.is_current(&held))',
            'assert!(SystemTime::now() >= deadline)', 'assert!(main.next().await.unwrap().is_none())')),
        (53, 'RoomOnlineCountChanged', 'observe_online_count', 'samples_are_scoped_ordered_and_withheld_without_fetching', (
            'chat.observe_online_count()', 'assert!(initial.sample.is_none())', 'assert_eq!(zero.count, 0)',
            'assert!(counts.is_current(&held))', 'assert!(!counts.is_current(&wrong))', 'assert!(!counts.is_current(&held))',
            'live(&f, Change::RoomOnlineCountChanged(withheld))', 'assert_eq!(counts.next().await.unwrap().unwrap(), initial)',
            'assert!(counts.next().await.unwrap().is_none())')),
    ]:
        row = rows[name]
        require(row == dict(recipient='ephemeral-reject', evidence='source-only'), f'review rejection: {name}')
        row.update(tag=tag, evidence='test-only', test=rejection, live_owner=state + 'live_activity',
                   observer='chats/activity::' + observer, live_test=test_anchor(sdk, ACTIVITY + fixture, calls=checks),
                   delivery_tests=delivery)


def update_rows(sdk):
    cloud = (sdk / "src/cloud.rs").read_text()
    require(re.search(r"#\[cfg\(test\)\]\s+pub\(crate\) async fn start_committed_sync\(", cloud)
            and cloud.count("start_cloud(Mode::Committed)") == 1 and "start_cloud(Mode::Scan)" in cloud,
            "review committed sync admission")
    source = (sdk / "src/updates.rs").read_text()
    require('#[cfg(test)]\n#[path = "updates/reaction_tests.rs"]\nmod reaction_tests;' in flow_source(source),
            "missing reaction test module")
    # Only top-level patterns of the exhaustive Page::project match (not nested matches).
    project = flow_source(source).partition("fn project(&mut self, change: p::update::Change")[2]
    body = project.partition("match change {")[2].partition("\n        }")[0]
    arms = re.findall(r"^ {12}([\w()@\s|]+?) => ([^\n]*)", body, re.M)
    require(len(arms) == body.count("=>"), "review Page::project match syntax")
    cases = {}
    for pattern, action in arms:
        pattern = re.sub(r'^\w+\s*@\s*\((.*)\)$', r'\1', pattern.strip(), flags=re.S)
        for variant in pattern.split("|"):
            require(re.fullmatch(r'\w+\(\w+\)', variant.strip()), f'review update pattern: {variant}')
            name = variant.strip().split("(")[0]
            require(name not in cases, f"duplicate match: {name}")
            cases[name] = action.startswith("return Err(invalid())")
    rows = {}
    for status, names in UPDATES.items():
        for name in names.split():
            require(name not in rows, f"duplicate update: {name}")
            require(cases.get(name) == (status in ("unsupported", "ephemeral-reject")),
                    f"missing or changed update: {name}")
            rows[name] = dict(recipient=status, evidence="source-only")
    require(len(rows) == 78 and rows.keys() == cases.keys(),
            f"update inventory drift: {sorted(rows.keys() ^ cases.keys())}")
    for name, anchor in UPDATE_TESTS:
        fixture = (sdk / anchor.split("::")[0]).read_text()  # Some variants are built by helpers.
        require(name in cases and not cases[name] and "test" not in rows[name]
                and f"Change::{name}(" in fixture, f"invalid recipient evidence: {name}")
        rows[name].update(evidence="test-only", test=test_anchor(sdk, anchor))
    rows['MessagePinsChanged']['scope_test'] = test_anchor(
        sdk, 'src/updates/thread_lists_tests.rs::thread_lists_reject_invalid_selectors_and_foreign_or_stale_bodies',
        'unscoped.thread_root_id = Some(0)', 'Change::MessagePinsChanged(unscoped)')
    recent_page_evidence(sdk, rows["RecentReactionsChanged"], body)
    chat_page_evidence(sdk, rows, source, body)
    activity_page_evidence(sdk, rows, body)
    account_page_evidence(sdk, rows, source, body)
    access = rows["ConversationAccessChanged"]
    access["withdrawal_test"] = test_anchor(sdk, MIXED, "Change::ConversationAccessChanged(")
    access["storage_tests"] = [
        test_anchor(sdk, "../tinkle-sdk-storage/src/updates.rs::" + name, calls=(".quarantine(", ".checkpoint()"))
        for name in ("quarantine_preserves_journal_and_dominates_snapshots_and_resets",
                     "restored_head_requires_latest_withdrawal_and_commits_with_progress")
    ]
    return rows


def check(root=ROOT) -> dict:
    sdk = root / "crates/tinkle-sdk"
    return dict(schema=VERSION, rpcs=rpc_rows(sdk, inventory(root)),
                mutation_validation=mutation_evidence(sdk),
                call_delivery=call_delivery(sdk),
                chat_revisions=chat_revisions(sdk),
                publication_viewer=publication_viewer(sdk),
                recipient_scope="test-only: src/updates.rs::Page::project",
                recipient_updates=update_rows(sdk),
                empty_input_test=test_anchor(sdk, "src/updates.rs::every_pinned_arm_requires_valid_input_or_explicit_recovery",
                                             "for tag in 1..=78 {"))


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--json", action="store_true", help="print every row and its anchors")
    args = parser.parse_args()
    try:
        ledger = check()
    except (ValueError, KeyError, IndexError, OSError) as error:
        parser.error(str(error))
    if args.json:
        print(json.dumps(ledger, indent=2, sort_keys=True))
    else:
        print(VERSION, "Rust source anchors only; no tests executed. Recipient sync is test-only.")
        print("RPCs with routing or refusal anchors:", len(ledger["rpcs"]), "| update-bearing typed adapters:",
              sum("typed_extractor" in r for r in ledger["rpcs"].values()))
        for group, axes in [("rpcs", ("route", "response_updates", "response_handling", "execution", "application")),
                            ("recipient_updates", ("recipient", "evidence"))]:
            rows = ledger[group]
            for axis in axes:
                print(group, len(rows), axis, dict(Counter(row[axis] for row in rows.values())))
