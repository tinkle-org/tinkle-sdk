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
CHAT = "tests/app_views.rs::history_and_dialog_return_stored_winners_and_views_render_them"
SNAPSHOT = "src/views/snapshots/tests.rs::offline_snapshots_join_only_exact_visible_heads_and_preserve_order"
SYNC = "src/cloud_bootstrap.rs::encrypted_manual_admission_resume_and_hintless_reconnect"
MIXED = "src/cloud_bootstrap.rs::failed_target_does_not_starve_polling_or_mixed_page_quarantine"
DISPATCH = "tests/service_catalog.rs::named_unaries_cross_returning_once_each"
DENIAL = "tests/service_catalog.rs::raw_retired_and_unimplemented_routes_are_rejected_before_transport"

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
ATTACH = "tests/support/attachment_composer.rs::"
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
    ("Messages/ListThreadMessages", "thread_messages::load_thread_messages", THREAD, "held(&mut calls", "result.older_before_id"),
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
    "reread": """HistoryChanged MessageChanged DialogChanged DialogRemoved DraftChanged
        ThreadChanged ReadStateChanged UnreadMentionsChanged UnreadReactionsChanged RecentReactionsChanged SessionChanged
        ConfigurationChanged SendStatusChanged ReconciliationRequired UserChanged ContactsChanged
        PeerBlockChanged PrivacyChanged NotificationSettingsChanged ContentSettingsChanged ProfilePhotosChanged""",
    "ephemeral-reject": "TypingChanged RoomOnlineCountChanged",
    "unsupported": """MessagePinsChanged ScheduledMessagesChanged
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
    ("RecentReactionsChanged", RECENTS),
    ("ThreadChanged", "src/updates/thread_tests.rs::thread_changed_refreshes_root_and_current_replies_and_withholds_only_direct_misses"),
    ("ReadStateChanged", "src/updates/thread_tests.rs::thread_read_state_requires_direction_and_commits_only_authoritative_scoped_markers"),
    ("MessageAccepted", "src/updates/settlement_tests.rs::list_updates_settles_lost_composer_reply_without_another_send"),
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
        if module == 'preference_writers':
            require('#[path = "preference_writers.rs"]\nmod preference_writers;' in
                    (sdk / 'tests/support/account_state.rs').read_text(), f'missing fixture module: {file}')
            module = 'account_state'
        enrollment = module in ('self_profile', 'account_state', 'deletion_restart')
        harness = 'enrollment_integration' if enrollment else 'service_catalog'
        require(f'#[path = "support/{module}.rs"]\nmod {module};' in (sdk / f"tests/{harness}.rs").read_text(),
                f"missing fixture module: {file}")
    # Match this test, not a nearby fixture, helper or similarly named function.
    pattern = (r"^( *)#\[(?:tokio::)?test(?:\([^\n]*\))?\]\s+"
               rf"(?:///[^\n]*\n *)*(?:async )?fn {re.escape(name)}\(\s*\)(?: -> anyhow::Result<\(\)>)? \{{(.*?)^\1\}}")
    source = (sdk / file).read_text()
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
    body = ' '.join(flow_source(body).split())
    require(re.search(r"\b(?:assert(?:_eq|_ne)?|anyhow::ensure)!", code), f"missing Rust assertion: {anchor}")
    for marker in markers:
        require(marker in body, f"missing {marker} in {anchor}")
    for call in calls:
        require(call in code, f"missing invocation {call} in {anchor}")
    return anchor


def check_function(source, operation, *markers, sync=False):
    prefix = "" if sync else "async "
    function = re.search(rf"^( *)(?:pub(?:\(\w+\))? )?{prefix}fn {re.escape(operation)}(?:<[^>]+>)?\(.*?^\1\}}",
                         source, re.M | re.S)
    if not function:
        raise ValueError(f"missing Rust operation: {operation}")
    body = compact(flow_source(function[0]))
    for marker in markers:
        require(marker in body, f"missing {marker} in {operation}")


def owner_operation(sdk, owner, *markers, sync=False):
    module, operation = owner.split("::")
    check_function((sdk / f"src/{module}.rs").read_text(), operation, *markers, sync=sync)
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
    unary = compact((sdk / "src/service_catalog.rs").read_text())
    services = (sdk / "src/services.rs").read_text()
    extract = "|_r:&p::$resp|tinkle_sdk_schema::tinkle_response_updates!($resp,_r)"
    require("macro_rules!impl_services{" in unary and "tinkle_rpc_catalog!(impl_services)" in unary
            and "pubasyncfn$name(&self,request:p::$req)->Result<p::$resp,TinkleError>" in unary
            and f"invoke(self.client,methods::$module::$constant,&request,true,{extract})" in unary,
            "review named unary dispatch and extraction")
    owner_operation(sdk, "service_catalog::invoke", "letresult=call_typed(&caller,path,req,30_000).await?;",
                    "letentries=updates(&result);", "route_hints(&caller,&generation,Reply::Ordinary(path),entries).await?;")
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
                    row.update(response_handling="typed-hints", response_owner="service_catalog::invoke")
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
    owner = "views/revisions::subscribe_chat_revisions"
    operation = owner_operation(sdk, owner)
    tests = [
        "coalesces_commits_between_pulls_without_dial_tracking_or_replay",
        "commit_between_unchanged_read_and_wait_is_not_lost",
        "cancelled_pull_keeps_revision_and_concurrent_pull_never_queues",
        "independent_writer_wakes_by_probe_and_wipe_rejects_held_revision",
        "owner_aba_replacement_close_drop_and_logout_are_terminal",
    ]
    snapshot = test_anchor(sdk, "src/views/snapshots/tests.rs::outbox_is_scoped_before_limit_and_revisions_track_only_committed_changes",
                           "next.revision > first.revision", calls=(".chat_list_snapshot(", ".chat_history_snapshot("))
    return dict(application="cache-only", owner=owner, snapshot_test=snapshot, tests=[
        test_anchor(sdk, f"src/views/snapshots/tests/revisions.rs::{name}", calls=(f".{operation}(",))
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
    owner_operation(sdk, 'client::fetch_dialogs', 'scan.advance(&resp)?', '.dialog_hydration(')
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
        ('refresh_and_older_cross_empty_and_moved_rows_without_losing_target_kind', '.load_older()'),
        ('shared_head_keeps_cycle_history_until_explicit_refresh', 'TinkleError::Codec', 'd.peer_id == 2'),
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
    lookup["supporting_tests"].append(test_anchor(
        sdk, "src/thread_messages/tests.rs::thread_denial_fences_a_concurrent_message_lookup",
        "ErrorCode::PermissionDenied", "TinkleError::Sync", "calls.is_empty()", calls=(".get_messages(",)))
    local = "src/views/snapshots/tests.rs::chat_references_are_local_and_cannot_follow_readmission"
    thread = "src/thread_messages/tests.rs::scoped_thread_requests_only_its_own_chat_and_root"
    profile = CONTACT_TESTS + "complete_profile_uses_only_current_disclosures"
    owner_operation(sdk, "contact_reads/users::load_users", "owner,GET_USERS)", "ids.chunks(100)", "batch(&bytes,chunk,&mutusers)")
    check_function((sdk / "src/thread_messages/tests.rs").read_text(), "held",
                   "assert_eq!(req.method,LIST_THREAD_MESSAGES)", "p::ListThreadMessagesRequest", "message_id:ROOT")
    rows["Messages/ListThreadMessages"]["supporting_tests"] = supporting(sdk, "src/thread_messages/tests.rs::", [
        ("denial_is_redacted_and_withdraws_a_concurrent_read_on_the_open_socket", "E::ScopeChanged"),
        ("pending_page_observes_durable_removal_invalidation_rebuild_and_wipe", "E::ScopeChanged"),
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
    secondary("Messages/GetDialogs", "views/chat::local_chats", ".chat_list_snapshot(self.chat_owner()?", local,
              "1", "history.revision, chats.revision", "assert!(!c.is_connected().await)")
    secondary("Messages/GetHistory", "views/chat::local_messages", ".chat_history_snapshot(self.scope.owner,self.key.clone()", local,
              "1", "let history = chat.local_messages(1).await.unwrap()", "assert!(chat.local_messages(1).await.is_err())")
    secondary("Messages/ListThreadMessages", "views/chat::load_messages", ".load_thread_messages(chat.scope.owner,chat.key.clone(),self.root_id,",
              thread, "Some(100), 20", ".thread(ROOT)", "held(&mut calls, &mut load, KEY, Some(100))", "(result.root_id, result.replies[0].message_id), (ROOT, 97)")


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


def remote_read_evidence(sdk, rows):
    tests = 'src/views/remote/tests.rs::'
    history = 'history_and_lookup_use_visible_winners_and_survive_reopen'
    for method, operation, test, markers in [
        ('GetDialogs', 'load_chats', 'list_follows_filtered_pages_and_projects_committed_heads',
         ('first.older', 'item.unread_reaction_count, None', 'first.snapshot.revision')),
        ('GetHistory', 'load_messages', history, ('page.older', 'page.more_available, None', 'page.snapshot.outbox')),
        ('GetMessages', 'lookup_messages', history, ('result.missing_ids, [2, 8]', 'result.snapshot.revision')),
    ]:
        row = rows['Messages/' + method]
        owner = 'views/remote::' + operation
        rpc = 'rpc::' + snake(method).upper()
        owner_operation(sdk, owner, rpc, 'read.run(')
        if row['application'] == 'cache-only':
            row['local_snapshot'] = dict(owner=row['application_owner'], test=row['application_test'])
        row.update(application='focused', application_owner=owner, application_scope='active-remote-chat',
                   application_test=test_anchor(sdk, tests + test, rpc, *markers, calls=(f'.{operation}(',)))
        row['supporting_tests'].extend(supporting(sdk, tests, [
            ('invalid_requests_and_malformed_pages_do_not_hydrate', rpc),
            ('hidden_updates_evict_older_bodies_across_all_readers', rpc),
        ], f'.{operation}('))


def scoped_command_evidence(sdk, rows, record):
    ack = 'tests/support/own_dialog.rs::owner_acknowledgments_keep_thread_mentions_and_reactions_separate'
    for method in ('ReadThread', 'ReadMentions', 'ReadReactions'):
        owner = 'own_dialog::own_dialog_command'
        owner_operation(sdk, owner, f'.{snake(method)}(p::{method}Request')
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
    branches = []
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
    owner_operation(sdk, 'services::call_typed',
                    'letresponse=crate::service_catalog::mutation_response::validate(method,&out)'
                    '.and_then(|()|{Resp::decode(out.as_slice())',
                    '.inspect_err(|_|carriers::retain_rejected(method,Some(&out),ingress.as_ref()))?;')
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
    return dict(scope='source anchors only', methods=methods, structural_tests=structural,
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
    identity_evidence(sdk, rows, record)
    for claim in EXECUTION:
        record(*claim)
    for key, owner, anchor, *checks in TYPED:
        trigger = ".start_foreground_sync(" if anchor == CONFIG else None
        record(key, owner, anchor, *checks, app=True, trigger=trigger)
    check_function((sdk / 'tests/support/attachment_composer.rs').read_text(), 'exercise_sticker',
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
    owner_operation(sdk, "own_dialog::own_dialog_command", ".set_draft(", ".mark_history_read(")
    owner_operation(sdk, "community::set_publication_like", ".set_post_like(")
    owner_operation(sdk, "community::delete_own_history", ".delete_history(")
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
         'client.local_is_blocked(OWNER, PEER).await.unwrap(), Some(false)',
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
    dispatch = test_anchor(sdk, DISPATCH, "tinkle_rpc_catalog!(exercise)", "assert_eq!(expected.len(), 164)",
                           "assert_eq!(*seen.lock().unwrap(), expected)")
    for key, row in rows.items():
        route = row["route"]
        if route == "Unary":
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
    for method, owner in [("GetDialogs", "views/snapshots::chat_list_snapshot"),
                          ("GetHistory", "views/snapshots::chat_history_snapshot")]:
        operation = owner_operation(sdk, owner)
        test_anchor(sdk, SNAPSHOT, calls=(f".{operation}(",))
        rows["Messages/" + method].update(application="cache-only", application_owner=owner, application_test=SNAPSHOT)
    workflow_evidence(sdk, rows)
    reader_evidence(sdk, rows)
    remote_read_evidence(sdk, rows)
    bot_evidence(sdk, rows)
    recent_read_evidence(sdk, rows["Messages/GetRecentReactions"])
    desktop_evidence(sdk, rows)
    content_evidence(sdk, rows)
    return {"/tinkle.v1." + key.replace("/", "Service/"): row for key, row in rows.items()}


def update_rows(sdk):
    cloud = (sdk / "src/cloud.rs").read_text()
    require(re.search(r"#\[cfg\(test\)\]\s+pub\(crate\) async fn start_committed_sync\(", cloud)
            and cloud.count("start_cloud(Mode::Committed)") == 1 and "start_cloud(Mode::Scan)" in cloud,
            "review committed sync admission")
    source = (sdk / "src/updates.rs").read_text()
    require('#[cfg(test)]\n#[path = "updates/reaction_tests.rs"]\nmod reaction_tests;' in source,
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
    recent_page_evidence(sdk, rows["RecentReactionsChanged"], body)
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
