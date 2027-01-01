"""Offline Rust SDK evidence ledger. See docs/sdk-coverage.md for claim limits."""

import argparse
import ast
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
CATALOG = "0d427f86897cb9cd8b8ae5b74a329be36802c918e608c745f18d2754504788bf"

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
BOT_RUNTIME = "tests/bot_runtime.rs::"
BOT_STAGE = BOT_RUNTIME + "protected_exact_retry_rotation_and_retirement"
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
SETTLEMENT = 'src/updates/settlement_tests.rs::'
CONFIGURATION = 'src/updates/configuration_tests.rs::'
VISUAL_TESTS = 'src/updates/visual_jobs_tests.rs::'
VISUAL_PAGE = VISUAL_TESTS + 'visual_jobs_reread_original_selectors_and_commit_with_mixed_page_across_restart'
VISUAL_READS = [
    (41, 'ChatPhotoUpdateChanged', 'chat', 'Chat(q)', 'm::GET_CHAT_PHOTO_UPDATE'),
    (42, 'ChannelPhotoUpdateChanged', 'channel', 'Channel(q)', 'c::GET_PHOTO_UPDATE'),
    (43, 'ProfilePhotoUpdateChanged', 'profile', 'Profile{query,..}', 'a::GET_PROFILE_PHOTO_UPDATE'),
    (44, 'AssetChangeChanged', 'asset', 'Asset(q,_)', 's::GET_ASSET_CHANGE'),
]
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
    ("Auth/SignInBot", "enrollment/bot::sign_in_bot", BOT_STAGE,
     "peer.bootstrap(bot.sign_in_bot(token())).await.unwrap()", "bot.checkpoint().await.unwrap(), Some(BotCheckpoint::Staged)",
     "bot.restore().await, Err(BotError::Conflict)", "peer.bootstrap(bot.sign_in_bot(token())).await, Err(BotError::InvalidReply)"),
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
    "project": "MessageAdded MessageEdited MessageReactionsChanged PollChanged MessagesRemoved DailyChanged DailySeenChanged PostChanged",
    "withdrawal": "ChatRemoved GroupCallAccessChanged DailyRemoved PostRemoved",
    "reread": """HistoryChanged MessageChanged MessagePinsChanged DialogChanged DialogRemoved DraftChanged
        ThreadChanged ReadStateChanged UnreadMentionsChanged UnreadReactionsChanged RecentReactionsChanged SessionChanged
        ConfigurationChanged ScheduledMessagesChanged SendStatusChanged ReconciliationRequired UserChanged ContactsChanged
        ChatPhotoUpdateChanged ChannelPhotoUpdateChanged ProfilePhotoUpdateChanged AssetChangeChanged
        PeerBlockChanged PrivacyChanged NotificationSettingsChanged ContentSettingsChanged ProfilePhotosChanged
        ChatAdded ChatChanged ChatMembersChanged ChatMemberPermissionsChanged
        ChatSettingsChanged JoinRequestsChanged
        InstalledPacksChanged StickerPackChanged StickerAssetChanged RecentStickersChanged
        FavoriteStickersChanged ChatPhotoRepresentationChanged
        ProfilePhotoRepresentationChanged StickerAssetRepresentationChanged BotCommandsChanged
        BotLaunchTargetChanged BotChanged BotPermissionsChanged
        CallChanged GroupCallChanged
        GroupCallParticipantsChanged GroupCallInvitationChanged GroupCallStartReminderChanged
        CallPresentationChanged CallHistoryChanged DailyAvailabilityChanged PostLikesChanged
        PaymentChanged RefundChanged MyEntitlementsChanged MyBoostsChanged BoostStatusChanged""",
    "ephemeral-reject": "TypingChanged RoomOnlineCountChanged CallSignalsAvailable",
    "restricted-reject": "WorkforceUserInfoChanged CallConnectionRefreshRequired",
}
UPDATE_TESTS = [
    *((name, VISUAL_PAGE) for _, name, *_ in VISUAL_READS),
    ('ScheduledMessagesChanged', SETTLEMENT + 'recipient_schedules_read_exact_owned_ids_and_retained_keys_without_history'),
    ('SendStatusChanged', SETTLEMENT + 'recipient_album_member_and_status_hints_query_original_order_across_restart'),
    ('DialogChanged', PLACEMENT + 'recipient_dialog_changed_14_rereads_current_placement_after_reopen'),
    ('DialogRemoved', PLACEMENT + 'recipient_dialog_removed_15_confirms_only_explicit_absence_with_checkpoint'),
    ('ConfigurationChanged', CONFIGURATION + 'configuration_changed_requires_current_pair_after_newer_hint_and_bad_validator'),
    ('ReconciliationRequired', CONFIGURATION + 'reconciliation_required_waits_for_sessions_and_pair_across_reopen_and_reset'),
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
    ("MessageAccepted", SETTLEMENT + "list_updates_settles_lost_text_reply_without_another_send"),
    ("MessageEdited", SETTLEMENT + "late_owner_loss_rolls_back_body_receipt_and_checkpoint_then_replay_is_idempotent"),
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


def check_workspace_inputs(root):
    """The locked workspace must not resolve local build or test inputs from a sibling."""
    root = root.resolve()

    def local(base, name):
        path = (base / name).resolve()
        require(not Path(name).is_absolute() and path.is_relative_to(root), f'input outside SDK: {name}')
        return path

    def paths(base, value):
        if isinstance(value, dict):
            for key, entry in value.items():
                if key in ('path', 'build', 'directory', 'local-registry') and isinstance(entry, str):
                    local(base, entry)
                else:
                    paths(base, entry)
        elif isinstance(value, list):
            for entry in value:
                paths(base, entry)

    manifest = tomllib.loads(local(root, 'Cargo.toml').read_text())
    paths(root, manifest)
    for name in manifest['workspace']['members']:
        member = local(root, name)
        paths(member, tomllib.loads(local(member, 'Cargo.toml').read_text()))
    config = tomllib.loads(local(root, '.cargo/config.toml').read_text())
    paths(root, config)
    for override in config.get('paths', []):
        local(root, override)
    return manifest['workspace']['dependencies']


def inventory(root):
    deps = check_workspace_inputs(root)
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


def fixture_body(sdk, anchor):
    file, name = anchor.split("::")
    if file.startswith("tests/support/"):
        module = Path(file).stem
        if module == 'boost_peer':
            require('modpeer{include!("boost_peer.rs");}' in compact(flow_source(
                (sdk / 'tests/support/community.rs').read_text())), 'missing boost peer harness')
            module = 'community'
        parent = {'preference_writers': 'account_state', 'viewer_users': 'account_state',
                  'community_recovery': 'community', 'history_deletion': 'community'}.get(module)
        if parent:
            require(f'#[path = "{module}.rs"]\nmod {module};' in
                    flow_source((sdk / f'tests/support/{parent}.rs').read_text()), f'missing fixture module: {file}')
            module = parent
        enrollment = module in ('self_profile', 'account_state', 'deletion_restart')
        harness = 'enrollment_integration' if enrollment else 'service_catalog'
        if module == 'send_replies':
            harness = 'domain_actions'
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
    return source, test[2]


def test_anchor(sdk, anchor, *markers, calls=(), helper=None):
    source, body = fixture_body(sdk, anchor)
    if helper == 'denied_pair':
        variant = 'ConfigurationChanged' if '::configuration_changed_' in anchor else 'ReconciliationRequired'
        wrapper = compact(RUST_TOKENS.sub(' ', body))
        require(wrapper == 'formethodin[h::GET_CONFIG,h::GET_APP_CONFIG]{'
                f'lethint=Change::{variant}(p::{variant}{{}});denied_pair(hint,method).await;}}',
                f'missing configuration denial matrix: {anchor}')
        function = re.search(r'^async fn denied_pair\(change: Change, denied: &str\) \{(.*?)^\}', source, re.M | re.S)
        if not function:
            raise ValueError('missing denied_pair helper')
        body = function[1]
    elif helper:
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
    "Auth/SignInBot": ("enrollment/bot::stage", "self.secret(auth::SIGN_IN_BOT,proto::SignInBotRequest{"),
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
        receiver = "&caller" if module == "push" else "self.client"
        if key in ('Messages/GetHistory', 'Messages/GetDialogs'):
            receiver = '&scope.caller'
        marker = f"call_typed({receiver},tinkle_sdk_schema::methods::{service.lower()}service::{constant},"
    owner_operation(sdk, owner, marker)
    return owner


def durable_owners(sdk, rows):
    actions = compact((sdk / "src/actions.rs").read_text())
    owner_operation(sdk, "actions::run_action", ".call_initialized(A::METHOD,",
                    "let(method,selector)=(ifdeciding_cancel{A::CANCEL}else{A::GET},request.query(deciding_cancel),);"
                    "letresult=caller.call_initialized(method,selector.clone(),"
                    "Client::remaining_timeout_ms(&budget)?,&token,).await;")
    require('constMETHOD:&\'staticstr=concat!("/tinkle.v1.MessagesService/",$method);' in actions
            and 'constMETHOD:&\'staticstr=concat!("/tinkle.v1.",$service,"/",$method);' in actions
            and all(f'const{role.upper()}:&\'staticstr=concat!("/tinkle.v1.",$service,"/",stringify!(${role}))' in actions
                    for role in ("get", "cancel")), "review action path macros")
    owner_operation(sdk, "sending::resume_scoped", ".call_initialized(&job.method,", ".resume_action(&scope,job,cancel)")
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
            source = actions
            if service == "Account" or method == "EditChatPhoto":
                module = "profile_receipt" if service == "Account" else "chat_photo"
                source = compact((sdk / f"src/actions/{module}.rs").read_text())
                binding = f'implActionforp::{req}{{typeStatus=p::{status};'
                schema = compact((sdk.parent / "tinkle-sdk-schema/src/rpc_catalog.rs").read_text())
                for role, wire in [('METHOD', method), ('GET', get), ('CANCEL', cancel)]:
                    constant = re.sub(r'(?<!^)(?=[A-Z])', '_', wire).upper()
                    require(f"const{role}:&'staticstr=rpc::{constant};" in source
                            and f'{constant}{wire}{wire}Request{wire}Response' in schema, key)
            elif status == "Send":
                binding = f'send_action!({types}"{method}",'
                require(all(f'const{role}:&\'staticstr="/tinkle.v1.MessagesService/{wire}";' in actions
                            for role, wire in [("GET", get), ("CANCEL", cancel)]), key)
            elif service == "Stickers":
                binding = f'asset_action!({types}"{method}",'
                require(f'"StickersService",$method,{pair}' in actions, key)
            else:
                domain = "ChannelPhotoUpdate" if service == "Channels" else status
                binding = f'owner_action!({types}p::{domain},photo_update,"{service}Service","{method}",{pair}'
            require(binding in source and actions.count(f'p::{req}::METHOD=>run!(p::{req})') == 2,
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
                '|_r:&p::$resp|response_entries!($resp,_r),receipt_check!($wire)).await' in unary
            and 'macro_rules!receipt_check{(DeleteChannelMessages)=>{valid_channel_deletion};($other:ident)=>{|_,_|true};}' in unary
            and '(DeleteChannelMessages,$r:ident)=>{{if$r.channel_id<=0||!(1..=tinkle_sdk_schema::MAX_MESSAGE_IDS_PER_REQUEST)'
                '.contains(&$r.message_ids.len())||$r.message_ids.iter().any(|&id|id<=0){returnErr(TinkleError::Codec(' in unary
            and 'macro_rules!response_entries{(DeleteChannelMessagesResponse,$r:ident)=>{{'
                'letnested=$r.affected.iter().flat_map(|a|&a.updates);'
                'Cow::Owned($r.updates.iter().chain(nested).cloned().collect())}};'
                '($resp:ident,$r:ident)=>{Cow::Borrowed(tinkle_sdk_schema::tinkle_response_updates!($resp,$r))};}' in unary,
            "review named unary dispatch and extraction")
    owner_operation(sdk, 'service_catalog::invoke',
                    'invoke_with_updates(client,path,req,require_returning,|r|Cow::Borrowed(updates(r)),|_,_|true,).await')
    owner_operation(sdk, 'service_catalog::valid_channel_deletion',
                    'letselected=request.message_ids.iter().collect::<std::collections::HashSet<_>>();'
                    'reply.affected.as_ref().is_some_and(|affected|{usize::try_from(affected.deleted_count)'
                    '.is_ok_and(|n|n<=selected.len())})}', sync=True)
    owner_operation(sdk, 'service_catalog::with_command_cache', 'letmutcaller=self.background_clone();'
                    'caller.command_cache=Some(Arc::new(CommandCache{owner,proof,history_progress,}));caller}', sync=True)
    owner_operation(sdk, 'service_catalog::check_command_cache', 'ifletSome((owner,incarnation))=cache{'
                    'ifself.dialog_incarnation(owner).await?!=Some(incarnation){returnErr(crate::cache_read::closed());}')
    owner_operation(sdk, 'own_dialog::dialog_incarnation',
                    'read_db(move||db.cache_principal_incarnation(&format!("user:{owner}"))).await.map(Some)')
    owner_operation(sdk, 'service_catalog::invoke_with_updates',
                    'letcaller=client.for_application_scope(epoch,revision).for_session_generation(generation.clone());',
                    'letmessage_scope=ifletSome(origin)=&caller.command_cache{'
                    'caller.check_command_cache(Some((origin.owner,origin.proof.incarnation()))).await?;'
                    'caller.check_read_owner(origin.owner)?;Some((origin.owner,origin.proof.clone()))'
                    '}else{caller.message_update_scope().await?};'
                    'letcache=message_scope.as_ref().and_then(|(owner,proof)|{(path.starts_with("/tinkle.v1.MessagesService/")'
                    '||path.starts_with("/tinkle.v1.ChannelsService/")).then_some((*owner,proof.incarnation()))});',
                    'letresult=Box::pin(crate::services::call_with_withdrawals(&caller,path,req,30_000,&mutnegatives,)).await;',
                    'letresult=result.and_then(|reply:Resp|{if!valid_receipt(req,&reply){'
                    'negatives=mutation_response::channel_negatives(path,&reply.encode_to_vec());returnErr(TinkleError::Codec(',
                    'Ok(reply)});letresult=matchresult{Ok(reply)=>reply,Err(error)=>{',
                    'if!negatives.is_empty()&&check_domain(&caller,&generation).is_ok(){generation.activity.withdraw(&negatives);',
                    '.apply_message_updates(message_scope,&negatives,&mgr).await;}}returnErr(error);',
                    'caller.check_command_cache(cache).await?;letentries=updates(&result);',
                     '.apply_sender_receipts(message_scope.as_ref(),&entries).await;'
                     'ifletOk(mgr)=caller.live_mgr().await{caller.apply_message_updates(message_scope,&entries,&mgr).await;',
                    'route_hints(&caller,&generation,Reply::Ordinary(path),&entries).await?;drop(entries);'
                    'caller.check_command_cache(cache).await?;caller.transfer_application_fence()?;'
                    'if!Arc::ptr_eq(&client.session_generation()?,&generation)', 'Ok(result)')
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
    owner_operation(sdk, refusal, 'self.call_initialized_tracked(method,payload,timeout_ms,token,None)')
    owner_operation(sdk, "client::call_initialized_tracked", 'method.starts_with("/tinkle.v1.UpdatesService/")',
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

    send_reply_evidence(sdk, rows)
    durable_reply_evidence(sdk, rows)


def sender_identity_evidence(sdk):
    # Both freshly delivered and stored bodies must identify the same sender.
    owner_operation(sdk, 'sending/receipt::check_sender', 'ifmessages.iter().any(|m|{'
                    '!(m.from_id==0&&m.scheduled_state==p::MessageScheduledState::Pendingasi32)'
                    '&&principal!=format!("user:{}",m.from_id)}){returnErr(SendError::InvalidRequest);}Ok(())', sync=True)
    owner_operation(sdk, 'sending/direct::sender', 'ifprincipal==crate::sync::UNKNOWN_PRINCIPAL&&caller.sqlite_storage().is_none(){',
                    'ifcaller.owner_gone().is_cancelled()||caller.retirement.has_pending_loss(){returnErr(closed());}',
                    'letowner=enrollment.active_user_id.filter(|&id|id>0).ok_or_else(closed)?;returnOk(format!("user:{owner}"));',
                    'caller.check_read_owner(owner)?;Ok(principal)', sync=True)
    owner_operation(sdk, 'sending/direct::call', 'letprincipal=sender(caller,caller.principal().await)?;',
                    'validate(&request,&principal,file,&wire,&entries)', 'ifsender(caller,caller.principal().await)?!=principal{returnErr(closed());}')
    owner_operation(sdk, 'sending/direct::validate', 'ifprincipal!=crate::sync::UNKNOWN_PRINCIPAL{'
                    'receipt::check_sender(principal,&messages).map_err(|_|invalid())?;}', sync=True)
    owner_operation(sdk, 'sending::resume_scoped', 'letaccepted=accepted_messages(&job,&response).and_then(|bodies|{'
                    'receipt::check_sender(&scope.principal,&bodies.0)?;Ok(bodies)});letdelivered=response.withdraw(&budget).await;')
    owner_operation(sdk, 'sending/receipt::retained_bodies', 'letbodies=accepted_messages(job,&job.response)?;'
                    'check_sender(&self.principal,&bodies.0)?;', sync=True)
    owner_operation(sdk, 'sending/direct/scheduled::retained',
                    'receipt::check_sender(&principal,&bodies).map_err(|_|IntentConflict)?;manifests.push(Manifest{')
    require('#[cfg(test)]moddirect_tests;modreceipt;#[cfg(test)]modreceipt_tests;' in
            compact(flow_source((sdk / 'src/sending.rs').read_text())), 'missing sender fixtures')
    test_anchor(sdk, 'src/sending/direct_tests.rs::returning_without_cache_principal_still_binds_the_enrolled_sender', calls=(
        'connect_as(None, None)', 'for method in METHODS', 'result_from(method, None, 43)',
        'attempt(&client, &mut calls, req.clone(), foreign)', 'Err(TinkleError::Codec(_))',
        'assert_eq!(client.principal().await, crate::sync::UNKNOWN_PRINCIPAL)', 'connect_as(None, Some(43))', 'assert!(calls.is_empty())'))
    test_anchor(sdk, 'src/sending/receipt_tests.rs::stored_body_requires_original_sender_and_a_revision_above_the_floor',
                'for (id, sender) in [("foreign", 43), ("original", 42)]', calls=('from_id: sender,',
                '.resume(id.into(), SendRetry::ExactKeyedRequest, None)', 'if sender != 42 { assert!(matches!(result, Err(SendError::InvalidRequest)))',
                'assert_eq!(accepted.response, bytes)'))
    # A received DM may come from either participant, not a third account.
    owner_operation(sdk, 'chats/snapshots::valid_dm_sender', 'Some(p::target::Kind::UserId(peer))=>{'
                    'm.from_id==peer||principal==format!("user:{}",m.from_id)}_=>true,', sync=True)
    owner_operation(sdk, 'chats/snapshots::visible_for', 'eligible_message(m)&&valid_dm_sender(principal,m)', sync=True)
    owner_operation(sdk, 'chats::decode_messages', 'ifmessages.iter().any(|m|!valid_dm_sender(principal,m)){returnErr(TinkleError::Codec(', sync=True)
    owner_operation(sdk, 'client::fetch_dialogs', 'if!crate::chats::valid_dm_sender(&principal,m){returnErr(TinkleError::Codec(')
    owner_operation(sdk, 'client::ingest_with', '!exclude.contains(&m.message_id)&&!crate::chats::valid_dm_sender(principal,m)')
    test_anchor(sdk, 'src/chats/remote/tests.rs::dm_sender_is_checked_before_hydration_and_on_cached_winners', calls=(
        '(unrelated.clone(), false, false)', '(body(1, 1), true, false)', '(fresh, false, true)',
        'c.load_history_page(history(None))', 'c.load_dialogs(dialogs(None))', 'assert!(matches!(list, Err(TinkleError::Codec(_))))'))
    test_anchor(sdk, 'src/updates/message_access_tests.rs::dm_sender_is_checked_for_reply_and_live_disclosures', calls=(
        '[dm(1, 8), dm(2, 42)]', 'edit(&c)', 'add(dm(3, 8))', 'add(dm(4, 7))',
        'assert_eq!(db.cached_message_ids(OWNER, key).unwrap(), [2, 4])'))


def send_reply_evidence(sdk, rows):
    sender_identity_evidence(sdk)
    owner_operation(sdk, 'sending/direct::command',
                    'matches!(path,m::SEND_MESSAGE|m::SEND_MEDIA|m::SEND_ALBUM)',
                    'RPC_INVENTORY.iter().find(|rpc|rpc.path==path)', sync=True)
    for owner, payload in [('client::call_raw_cancellable', 'Raw(payload)'), ('services::call_checked', 'Typed(buf)')]:
        owner_operation(sdk, owner, 'ifletSome(command)=crate::sending::direct::command(method)',
                        'crate::sending::direct::call(', 'crate::sending::direct::Payload::' + payload)
    owner_operation(sdk, 'actions::reconcile_send', 'letsender=actor(scope)?;',
                    'm.from_id!=sender', 'r.message_id==Some(m.message_id)&&r.album_id==m.album_id',
                    's.hydrate_send_action(p,&retained,&ops,&fence)')
    owner_operation(sdk, 'sending/receipt::visible', 'forbodyin&self.rows{',
                    'db.check_thread_page(&proof,&checks).is_ok()',
                    'proof.incarnation()==job.cache_incarnation', 'proof.generation()==job.cache_generation', sync=True)
    owner_operation(sdk, 'sending/receipt::project_job', 'self.retained_bodies(&job)?',
                    'if!body.visible(self,&job){job.response=body.withheld;', sync=True)
    recovery = test_anchor(sdk, 'tests/domain_actions.rs::retained_send_recovery_checks_sender_and_album_before_hydrating',
                           calls=('last.from_id = from_id', 'last.album_id = album_id',
                                  'assert_eq!(accepted.state, S::ActionSucceeded)', 'assert!(messages().is_empty())',
                                  'assert_eq!(recovered, accepted)'))
    owner_operation(sdk, 'service_catalog/mutation_response::send_receipt',
                    'letreceipt=action_receipt(method,wire,entries)?;',
                    'exact_fields(".tinkle.v1.Update",frame)?;',
                    'validate_update_selectors(frame).map_err(|_|invalid())?;', sync=True)
    owner_operation(sdk, 'sending/direct::call',
                    'mutation_response::exact_fields(command.input_type,&bytes)',
                    '.call_initialized(method,payload,Client::remaining_timeout_ms(&budget)?,token,)',
                    'mutation_response::send_receipt(method,&raw,&mutentries)',
                    'validate(&request,&principal,file,&wire,&entries)',
                    'ifletSome(worker)=i.withdraw(&mutentries)?',
                    'worker.await.map_err(|_|closed())?', 'let(Checked{bytes,positives,bodies,},receipt,)=decision?;',
                    'letfence=i.capture_target(target).await?;',
                    'iflet(Some(target),Some(fence))=(target,fence.as_ref()){i.check_target(fence,&bodies).await?;',
                    'letdisclosed=receipt.as_ref().map_or(&bytes,|r|&r.bytes);',
                    'preflight(&budget,token,current()).await?;letvalue=check(disclosed)?;',
                    'letcarrier=ifretained{disclosed}else{&bytes};',
                    'directory::finish(caller,method,&encoded,carrier,users).await;}current().await')
    owner_operation(sdk, 'sending/carriers::capture_target', 'db.capture_message_scope(&principal,&key)?;',
                    'iffence.incarnation()!=cache')
    owner_operation(sdk, 'sending/carriers::check_target', 'letorigin=self.proof.clone();',
                    'db.check_send_page(&fence,&origin,&bodies)')
    storage = (sdk.parent / 'tinkle-sdk-storage/src/thread_messages.rs').read_text()
    check_function(storage, 'check_send_page', 'origin.snapshot.database_id!=proof.database_id',
                   'self.check_message_page(proof,first,rows,Some(origin.snapshot.revision))', sync=True)
    check_function(storage, 'check_message_page', 'now.generation!=proof.generation',
                   'params![p,target,id,seq,revision.unwrap_or(0),send_boundary]', sync=True)
    owner_operation(sdk, 'sending/direct::check_status', 'actions::send_bound(status,target,keys)',
                    'slot.message_id!=Some(body.message_id)||slot.album_id!=body.album_id', sync=True)
    owner_operation(sdk, 'sending/carriers::received',
                    'mutation_response::send_receipt(method,&raw,&mutentries)',
                    'Some(i)=>i.withdraw(&mutwithdrawals.clone())?', sync=True)
    owner_operation(sdk, 'sending/carriers::withdraw',
                    'letbarrier=caller.guard_room_withdrawals(&negatives,rooms.as_ref().map(',
                    '.deliver_profile_reply_withdrawals(proof,&negatives,barrier)', sync=True)
    prefix = 'src/sending/direct_tests.rs::'
    raw = test_anchor(sdk, prefix + 'raw_sends_reject_foreign_keys_but_apply_removals_before_return',
                      calls=('for method in METHODS', 'client.call_raw(method, payload.clone(), 3000)',
                             'Err(TinkleError::Codec(_))', 'db.cached_message_ids(OWNER, ROOM).unwrap().is_empty()'))
    require('constMETHODS:[&str;3]=[rpc::SEND_MESSAGE,rpc::SEND_MEDIA,rpc::SEND_ALBUM];' in
            compact(flow_source((sdk / 'src/sending/direct_tests.rs').read_text())), 'send method matrix')
    positive = test_anchor(sdk, prefix + 'scoped_matching_replies_publish_only_after_withdrawal_and_never_replay',
                           calls=('for method in METHODS', 'attempt(&client,', 'removal(tag, 100)',
                                  'client.sending().jobs().await.unwrap().is_empty()'))
    rejected = test_anchor(sdk, prefix + 'rejected_sends_apply_independent_withdrawals_but_no_bodies_or_users',
                           calls=('for method in METHODS', 'identity(-999)', 'Err(TinkleError::Codec(_))',
                                  'db.cached_message_ids(OWNER, ROOM).unwrap().is_empty()'))
    retained = test_anchor(sdk, 'tests/support/send_replies.rs::retained_send_replies_withdraw_independently_and_recover_only_by_status',
                           calls=('m::SEND_MEDIA | m::SEND_ALBUM', 'reordered.accepted.swap(0, 1)',
                                  'assert_eq!(recovered.payload, job.payload)', 'Some(success.clone())'))
    for method in ("SendMessage", "SendMedia", "SendAlbum"):
        row = rows["Messages/" + method]
        require(row["response_updates"], f"review send receipt: {method}")
        owner_operation(sdk, "response_updates::send_dialog_hint",
                        f'm::{snake(method).upper()}=>'+('!' if method == 'SendAlbum' else '') + f'p::{method}Response::decode(bytes).ok()?',
                        'ordinary_updates(path,bytes,false).ok()?', 'validate_update_selectors(frame).ok()?;',
                        'p::Update::decode(frame).ok()', 'returnSome(hints(&entries));', sync=True)
        row.update(response_handling="send-receipt", response_owner="sending/direct::call",
                   retained_response_owner="sending/carriers::received",
                   dialog_hint_owner="response_updates::send_dialog_hint",
                   response_test=positive, raw_response_test=raw, rejected_response_test=rejected)
        if method != 'SendMessage':
            row['retained_response_test'] = retained
            row['hydration_identity_test'] = recovery


def direct_cancel_evidence(sdk, rows):
    owner_operation(sdk, 'client::call_raw_cancellable', 'matches!(method,CANCEL_SEND|GET_SEND_STATUS)',
                    'crate::action_api::send_selector(self,method,payload,timeout_ms,token,)')
    owner_operation(sdk, 'action_api::send_selector',
                    'validate_action_selector(method,&payload)', 'GET_SEND_STATUS=>get_send_status(',
                    'CANCEL_SEND=>cancel_send(')
    test_anchor(sdk, 'src/sending/direct_tests.rs::raw_send_selectors_preserve_member_key_and_reject_foreign_receipts',
                calls=('for method in [rpc::GET_SEND_STATUS, rpc::CANCEL_SEND]', 'payload.repeat(2)',
                       'good.repeat(2)', 'db.cached_message_ids(OWNER, ROOM).unwrap().is_empty()'))
    owner_operation(sdk, 'services::preflight', 'tokio::select!{biased;_=budget.expired()=>Err(SyntraError::DeadlineExceeded(',
                    '_=token.cancelled()=>Err(SyntraError::Cancelled(', 'result=Box::pin(capture)=>result,')
    owner_operation(sdk, 'action_api::query', 'letbudget=client.call_budget(timeout_ms)?;',
                    'letdirect=ifmatches!(method,ch::GET_PHOTO_UPDATE|ch::CANCEL_PHOTO_UPDATE)&&client.sqlite_storage().is_some()',
                    'p::CancelPhotoUpdateRequest::decode(payload)', 'p::GetPhotoUpdateRequest::decode(payload)',
                    'db.direct_channel_photo(p,source,incarnation,channel_id,&request_id,false)',
                    'letclient=direct.as_ref().map_or(client,|(scope,_)|&scope.caller);ifcancellation{'
                    'returnBox::pin(direct_command(client,method,payload,&token,&budget,validate,)).await;}',
                    'preflight(&budget,&token,UserIngress::capture(&caller)).await?',
                    'mutation_response::check_status(method,&bytes)')
    owner_operation(sdk, 'action_api::direct_command',
                    'letscope=preflight(budget,token,client.message_read_scope(method)).await?;letcaller=&scope.caller;'
                    'letreply=preflight(budget,token,ActionReply::capture_direct(caller,budget)).await?;scope.read(async{',
                    'caller.call_initialized(method,payload.to_vec(),Client::remaining_timeout_ms(budget)?,token,).await?',
                    'letreceipt=mutation_response::action_receipt(method,&bytes,&mutentries);'
                    'ifletSome(reply)=reply{reply.withdraw_direct(method,entries,token).await?;}'
                    'letresponse=Resp::decode(receipt?.as_slice()).map_err(|_|invalid())?;validate(&response)?;Ok(response)',
                    forbidden=('commit_action(', 'loop{'))
    owner_operation(sdk, 'actions/reply::capture_direct', 'caller.sqlite_storage().is_none()',
                    '!caller.bound_transfer_generation().is_some_and(|g|g.returning)', 'Self::capture_inner(&scope,Some(budget)).await.map(Some)')
    owner_operation(sdk, 'actions/reply::withdraw_direct',
                    'letnegatives=caller.retain_profile_reply_withdrawals(proof.0,&mutentries)?;',
                    'letbarrier=caller.guard_room_withdrawals(&negatives,rooms.as_ref());',
                    'tokio::spawn(asyncmove{let_keep=self;',
                    'caller.deliver_photo_room_reply(',
                    'crate::services::preflight(&budget,token,async{worker.await', forbidden=('self.deliver(', 'worker.abort('))
    test_anchor(sdk, 'src/services.rs::blocked_carrier_ingress_expires_or_cancels_without_dispatch', calls=(
        'client.trust_source.write().await', 'messages.get_send_status(', 'token.cancel()', 'ErrorCode::Cancelled',
        'ErrorCode::DeadlineExceeded', 'assert!(calls.try_recv().is_err())'))
    anchor = test_anchor(sdk, 'tests/domain_actions.rs::direct_cancels_route_withdrawals_without_settling_or_publishing_bodies',
                         calls=('for c in &cases', 'for ambiguous in [false, true]', 'reply(mixed_reply(2, receipt, 52, 51))',
                                'Err(tinkle_sdk::TinkleError::Codec(_))', 'result.unwrap(), c.queried_success',
                                'assert!(visible(&db, 51))', '!visible(&db, 51) && !visible(&db, 52)',
                                'assert_eq!(client.sending().get(id).await.unwrap(), job)', 'assert!(pending.lock().unwrap().is_empty())'))
    selectors = compact(flow_source((sdk / 'src/action_api.rs').read_text()))
    require('payload,timeout_ms,cancel,$cancel,|response:&$resp|' in selectors and
            'if!($bound)(&request,status)||($cancel&&status.state==1)' in selectors, 'review direct cancellation binding')
    for service, method, field in [('Messages', 'CancelSend', 'send_status'), ('Messages', 'CancelChatPhotoUpdate', 'photo_update'),
                                   ('Channels', 'CancelPhotoUpdate', 'photo_update'),
                                   ('Stickers', 'CancelAssetChange', 'asset_change')]:
        require(f'status_query!({service},{snake(method)},"{service}Service","{method}",p::{method}Request,'
                f'p::{method}Response,{field},true,' in selectors, f'review direct cancellation: {method}')
        test_anchor(sdk, anchor, calls=(f'{service.lower()}, {snake(method)}, {method}Request',))
        rows[f'{service}/{method}']['direct_cancel_test'] = anchor

    direct_profile_cancel_evidence(sdk)
    test_anchor(sdk, anchor, calls=('account, cancel_profile_photo_update, CancelProfilePhotoUpdateRequest',))
    rows['Account/CancelProfilePhotoUpdate']['direct_cancel_test'] = anchor


def direct_profile_cancel_evidence(sdk):
    # Account cancellation shares direct Set admission and negative delivery, never its body grant.
    owner_operation(sdk, 'action_api::cancel_profile_photo_update',
                    'if!uuid(&request.request_id){returnErr(invalid());}',
                    'self.client.call_cancel_profile_photo_update(request.encode_to_vec(),30_000,&cancel.unwrap_or_default(),).await')
    owner_operation(sdk, 'client::call_raw_cancellable',
                    'ifmethod==tinkle_sdk_schema::methods::accountservice::CANCEL_PROFILE_PHOTO_UPDATE{'
                    'returnBox::pin(self.call_cancel_profile_photo_update(payload,timeout_ms,token))')
    owner_operation(sdk, 'profile_command::call_cancel_profile_photo_update',
                    'letbudget=self.call_budget(timeout_ms)?;', 'exact_fields(".tinkle.v1.CancelProfilePhotoUpdateRequest",&payload,)?;',
                    'if!tinkle_sdk_schema::sync::session_id(&request.request_id){returnErr(invalid());}',
                    'self.call_profile_command(CANCEL_PROFILE_PHOTO_UPDATE,payload,budget,token,',
                    'p::CancelProfilePhotoUpdateResponse::decode(wire)', 'status.validate().map_err(|_|invalid())?;',
                    'ifstatus.request_id!=request.request_id||status.state==p::ProfilePhotoUpdateState::Pendingasi32{returnErr(invalid());}',
                    'letsucceeded=status.state==p::ProfilePhotoUpdateState::Succeededasi32;Ok((response,succeeded))')
    owner_operation(sdk, 'profile_command::call_profile_command',
                    'letsubmission=method==SET_PROFILE_PHOTO;', 'preflight(&budget,token,self.message_read_scope(method))',
                    'letowner=caller.check_owner_read(None)?;', 'caller.capture_profile_reply_scope(owner).await?',
                    'expected_owner:Some(owner)', 'call_initialized_with_budget(method,payload,&budget,token,Some(&progress),None,)',
                    'letwire=action_receipt(method,&bytes,&mutentries);entries.retain(|entry|valid_action_sibling(owner,entry));'
                    'letreceipt=wire.and_then(|wire|decode(owner,&wire));'
                    'letsucceeded=receipt.as_ref().is_ok_and(|(_,succeeded)|*succeeded);'
                    'repair.armed=submission&&(receipt.is_err()||succeeded);',
                    'letnegatives=ifsubmission{caller.retain_profile_reply_withdrawals(owner,&mutentries)?}'
                    'else{caller.check_owner_read(Some(owner))?;entries.retain(Self::cancel_hints);std::mem::take(&mutentries)};',
                    'letmissing_gallery=!submission&&succeeded&&generation.profile.get().is_some()',
                    'if!negatives.is_empty()||missing_gallery{', 'letdelivery=tokio::spawn(asyncmove{let_keep=keep;',
                    'letoriginal=ifsubmission{original}else{worker.retain_cancel_withdrawals('
                    'owner,original.1.incarnation(),&negatives,missing_gallery,).await?;(owner,original.1.for_message_repair())};'
                    'ifnegatives.is_empty(){returnOk(());}worker.deliver_profile_reply_withdrawals(original,&negatives,barrier).await',
                    'letbarrier=worker.guard_message_withdrawals(&negatives);',
                    'tokio::select!{biased;_=budget.expired()=>returnErr(Self::call_budget_elapsed()),'
                    '_=token.cancelled()=>returnErr(cancelled()),_=generation.closed.cancelled()=>returnErr(crate::cache_read::closed()),'
                    'result=delivery=>result.map_err(|_|crate::cache_read::closed())??,}',
                    'ifsubmission&&receipt.is_ok()&&!entries.is_empty(){tokio::select!{biased;'
                    '_=budget.expired()=>returnErr(Self::call_budget_elapsed()),_=token.cancelled()=>returnErr(cancelled()),'
                    'result=async{check_cache().await?;route_action_reply(caller,proof,entries,true).await}',
                    'result=check_cache()=>result?,}drop(ownership);receipt.map(|(response,_)|response)',
                    forbidden=('commit_action(', 'Delivery::resolve(', 'delivery.abort(', 'self.call_budget('))
    owner_operation(sdk, 'profile_command::cancel_hints',
                    '!matches!(entry.change,Some(MessageAdded(_)|MessageEdited(_)|PollChanged(_)|MessageReactionsChanged(_)))}',
                    sync=True)
    owner_operation(sdk, 'profile_command::retain_cancel_withdrawals',
                    'letgeneration=self.bound_transfer_generation().ok_or_else(crate::cache_read::closed)?;',
                    'ifprofile.is_some_and(|profile|{profile.owner!=owner||generation.account_incarnation.get()!=Some(&cache)})'
                    '{returnErr(crate::cache_read::closed());}',
                    'let_checkpoint=loop{letcheckpoint=self.checkpoint_save.lock().await;',
                    'profile.is_some_and(|profile|profile.revoked.is_cancelled())',
                    'letincarnation=self.dialog_incarnation(owner).await;',
                    'matchincarnation{Ok(Some(current))ifcurrent==cache=>breakcheckpoint,'
                    'Ok(_)=>returnErr(crate::cache_read::closed()),'
                    'Err(TinkleError::CursorStore(_))=>{drop(checkpoint);tokio::time::sleep(delay).await;',
                    'if!entries.is_empty(){retain_account_withdrawals(self,generation,owner,entries);'
                    'generation.activity.withdraw(entries);}ifmissing_gallery{retain_gallery(generation,owner,&Handle::current());}',
                    forbidden=('account_scope(', 'check_owner_read(', 'active_on(', 'session_generation(', 'invalidate_profile('))
    test_anchor(sdk, 'src/profile_command/retained.rs::direct_cancel_retries_failed_cache_read_before_releasing_withdrawals',
                calls=('for replace in [false, true]', 'drop(attempt)', 'db.clear_principal(OWNER)',
                       'db.cached_message_ids(OWNER, REMOVED).unwrap().is_empty()', 'calls.is_empty()'))
    owner_operation(sdk, 'profile_command::cancel_rereads', 'added(52)', 'Change::MessagePinsChanged(',
                    'Change::ProfilePhotoUpdateChanged(', sync=True)
    test_anchor(sdk, 'src/profile_command.rs::direct_profile_cancel_keeps_independent_rereads_not_bodies', calls=(
        'let mut updates = cancel_rereads(valid)', 'account.cancel_profile_photo_update(', 'Err(TinkleError::Codec(_))',
        'db.message_repairs_pending(OWNER, &deployment).unwrap(), valid',
        'assert_eq!(manager.action_hint_revision(), before + u64::from(valid))', 'assert_eq!(profile.revision(), revision + 1)',
        '.cached_message_ids('))
    test_anchor(sdk, 'src/profile_command.rs::direct_profile_cancel_fences_owner_hints_after_delayed_wipe', calls=(
        'Change::UserChanged(p::UserChanged { user_id: 42 })', 'Change::ReconciliationRequired(', 'handed_off.notified()',
        'db.clear_principal(OWNER).unwrap(); db.commit_profile(', 'drop(checkpoint); assert!(attempt.await.is_err())',
        'assert_eq!(current.revision, replacement.revision)', 'assert_eq!(profile.revision(), revision)',
        'assert_eq!(manager.action_hint_revision(), action)', 'assert!(!db.message_repairs_pending(OWNER, &deployment).unwrap())'))
    test_anchor(sdk, 'src/profile_command.rs::direct_profile_cancel_hintless_success_withdraws_after_socket_close', calls=(
        'account.cancel_profile_photo_update(cancel_request(), None)', 'updates: vec![]', 'handed_off.notified()',
        'host.close().await; generation.closed.cancelled().await; assert!(attempt.await.is_err());',
        'drop(checkpoint); drop(slots.acquire().await.unwrap()); profile.withdrawals.ready().await.unwrap();',
        'assert!(after.entry(11).unwrap().payload().is_none())', 'db.check_preference_slot(&held, 10).unwrap()'))
    test_anchor(sdk, 'src/profile_command.rs::direct_profile_cancel_deadline_keeps_only_admitted_withdrawals', calls=(
        'account.cancel_profile_photo_update(cancel_request(), Some(token.clone()))', 'handed_off.notified()',
        'updates.extend(cancel_rereads(true))', 'assert_eq!(manager.action_hint_revision(), action + 1)',
        'timeout(budget / 4, attempt)', 'ErrorCode::DeadlineExceeded', 'assert!(slots.try_acquire().is_err())',
        'drop(slots.acquire().await.unwrap())', 'assert!(visible().is_empty())', 'assert!(local.is_none())'))
    test_anchor(sdk, 'src/profile_command.rs::direct_profile_cancel_repairs_only_a_bound_success_or_independent_hint', calls=(
        '(success.clone(), vec![], true, true)', 'assert!(receipt.updates.is_empty())', 'assert_eq!(local.is_none(), repairs)'))
    test_anchor(sdk, 'src/profile_command.rs::direct_profile_cancel_fences_held_success_after_cache_wipe', calls=(
        'db.clear_principal(OWNER)', 'assert!(result.is_err())', 'assert_eq!(generation.account_updates.revision(), before)'))
    test_anchor(sdk, 'src/profile_command.rs::direct_profile_cancel_requires_active_returning_owner_before_dispatch', calls=(
        'support::source()', 'Err(TinkleError::NotConnected(_))', '.denial(client.session_generation()', 'assert!(calls.is_empty())'))


def profile_operation_evidence(sdk):
    operation = 'actions/profile_operation::'
    owner_operation(sdk, operation + 'adopt_profile_photo',
                    'origin.trust.outbox_namespace()!=scope.source',
                    'origin.endpoint!=(config.host.as_str(),config.primary_port)',
                    'origin.wire_epoch!=env!("TINKLE_SCHEMA_WIRE_ID")', 'origin.incarnation!=scope.incarnation',
                    '(S::ActionUnconfirmed,vec![],None)', 'db.adopt_profile_photo(',
                    's.follows(old)', 'visual::check_owner(&receiver,owner).is_ok()',
                    forbidden=('run_action', 'enqueue_', '.resume(', 'ActionPrepared'))
    owner_operation(sdk, operation + 'local_profile_photo_operation', 'db.profile_photo_snapshot(p,source,&id)',
                    'job.payload!=bytes||job.cache_incarnation!=scope.incarnation',
                    'retained(&job,&original,evidence.as_deref())?', forbidden=('run_action', '.resume('))
    owner_operation(sdk, operation + 'retry', 'ifself.state!=ProfilePhotoState::Prepared{returnErr(SendError::Conflict);}',
                    'self.run(false,false).await')
    owner_operation(sdk, operation + 'run', 'wait_for_reply(Some(&budget),self.run_checked(query,cancel)).await')
    owner_operation(sdk, operation + 'run_checked', 'Self::confirmed(scope.clone(),self.job).await?',
                    '.run_action::<p::SetProfilePhotoRequest>(&scope,snapshot.job,query,cancel,Some(token),)',
                    'result.map_err(visual::redact_error)?', 'Self::confirmed(scope.clone(),job).await?',
                    forbidden=('.resume(', 'recover_owned('))
    owner_operation(sdk, operation + 'discard', 'db.discard_prepared_profile_photo(p,&self.job,',
                    forbidden=('discard_outgoing(',))
    owner_operation(sdk, 'self_profile/local::invalidate_profile', 'self.account_incarnation.get().copied()',
                    'profile.db.invalidate_profile_fenced(&principal,&profile.deployment,&profile.key,demand.cache,)', sync=True)
    storage = sdk.parent / 'tinkle-sdk-storage/src'
    check_function((storage / 'self_profile.rs').read_text(), 'invalidate_profile_fenced',
                   'conn.transaction_with_behavior(TransactionBehavior::Immediate)?',
                   'ifSelf::cache_incarnation(&tx,principal)?!=cache{returnErr(StorageError::CacheScopeChanged);}',
                   'tx.commit()?', sync=True)
    fixture = 'src/actions/visual_tests/profile_operation.rs::profile_operation_'
    test_anchor(sdk, fixture + 'same_id_replacement_blocks_stale_retry_and_discard',
                calls=('retry.retry().await', 'discard.discard().await', '== replacement'))
    test_anchor(sdk, fixture + 'adopts_unconfirmed_and_pending_idempotently_without_sending',
                calls=('adopted.retry().await', 'snapshot() == Some((job, evidence))'))
    test_anchor(sdk, fixture + 'retry_original_deadline_includes_predispatch_checkpoint',
                calls=('drop(checkpoint)', 'ErrorCode::DeadlineExceeded', 'calls.is_empty()'))


def profile_application_evidence(sdk, rows):
    owner_operation(sdk, 'actions/profile_operation::prepare_profile_photo_write',
                    'letbinding=writer(&scope,owner)?;', 'letdatabase=writer_database(&scope).await?;',
                    'Self::persist_action_scoped(&scope,id,&original,payload,Some(database.clone()))',
                    'operation.check_claim().await?', forbidden=('.resume(', '.retry('))
    owner_operation(sdk, 'actions/profile_operation::reopen_profile_photo_write',
                    '.local_profile_photo_operation(origin.owner,id,bytes)',
                    'origin.database!=writer_database(scope).await?', 'operation.check_claim().await?',
                    forbidden=('.resume(', 'enqueue_', '.retry('))
    owner_operation(sdk, 'actions::persist_action_scoped',
                    'db.prepare_protected_profile_photo(p,&job,&database,conflicts)')
    fixture = 'src/actions/visual_tests/'
    cases = [
        ('SetProfilePhoto', 'profile_write.rs::profile_write_binds_new_keys_original_scope_and_exact_dispatch',
         ('.prepare_profile_photo_write(', 'job.payload == bytes', 'first.retry()', 'SET, &bytes,',
          'assert_eq!(reopen().await.unwrap().state(), State::Pending)')),
        ('CancelProfilePhotoUpdate', 'profile_operation.rs::profile_pending_and_canceled_keep_the_selected_gallery_unchanged',
         ('pending.cancel(), CANCEL, &selector, reply()', 'fenced.state, OutgoingState::ActionCanceled',
          'assert_eq!(again.unwrap(), fenced)', 'db.check_preference_slot(&before, 11)')),
        ('GetProfilePhotoUpdate', 'profile_lookup.rs::profile_lookup_only_withdraws_on_first_accepted_transition',
         ('sending.get_profile_photo_update(', 'lookup(foreign)', 'lookup(stale)',
          'withdrawn.entry(11).unwrap().payload().is_none()', 'db.check_preference_slot(&refreshed, 11)')),
    ]
    for method, test, calls in cases:
        row = rows['Account/' + method]
        require(row['route'] == 'Durable' and row['execution'] == 'focused' and row['application'] == 'open',
                f'review profile application: {method}')
        row.update(application='focused', application_owner='actions::commit_photo_action',
                   application_scope='owner-photo-receipt', application_test=test_anchor(sdk, fixture + test, calls=calls))


def send_application_evidence(sdk, rows):
    owner_operation(sdk, 'actions::accept_action', 'letcancel=method==A::CANCEL;',
                    'reduce_action(job,request,&status,known,cancel)', 'Delivery::resolve(delivery,committed).await')
    cancel = test_anchor(sdk, 'tests/domain_actions.rs::cancel_album_requires_complete_order_and_processing_rereads_once',
                         calls=('for terminal in [3, 5]', 'cancel(&keys[..1], 3, vec![])',
                                'cancel(&[-1, i64::MAX], 3, vec![])', 'sending.cancel_send(id.clone(), None)',
                                'result.revision, job.revision + 2', 'sending.retained_send_status(id)',
                                'assert!(pending.lock().unwrap().is_empty())'))
    for method, owner, test in [
        ('CancelSend', 'actions::accept_action', cancel),
        ('GetSendStatus', 'actions::reconcile_send', rows['Messages/SendAlbum']['hydration_identity_test']),
    ]:
        row = rows['Messages/' + method]
        require(row['route'] == 'Durable' and row['execution'] == 'focused' and row['application'] == 'open',
                f'review send application: {method}')
        row.update(application='focused', application_owner=owner, application_scope='retained-send-status',
                   application_test=test)


def chat_photo_evidence(sdk, rows):
    owner_operation(sdk, 'action_api::chat_photo_call', 'chat_photo::direct_request(&payload)',
                    'chat_photo::check_edit(&request,r)', 'cancel_chat_photo_update(')
    owner_operation(sdk, 'action_api::direct_command', 'reply.reserve_chat_photo(request.operation_id,payload)')
    owner_operation(sdk, 'actions/chat_photo::queried', 'check_photo(Some(self),&status,&photo)?;', sync=True)
    owner_operation(sdk, 'actions::run_action', 'db.check_photo_claim(p,&expected,',
                    'db.chat_photo_dispatch_guard(p,id)?', 'request.retained_status(&job,evidence.as_deref())?',
                    'crate::ErrorCode::AlreadyExists', '.reject_chat_photo(')
    owner_operation(sdk, 'actions/reply::reject_chat_photo', 'let_guard=guard;', 'let_permit=self._permit;',
                    'writer.storage.transition_outgoing_action(', 'OutgoingState::Rejected', sync=True)
    test_anchor(sdk, 'src/actions/visual_tests/chat_photo.rs::chat_photo_binding_refusal_never_queries_or_cancels_the_winning_request',
                calls=('reader.cancel_chat_photo_update(', 'reader.get_chat_photo_update(',
                       'assert!(competing.is_empty())', 'drop(call)', 'drop(checkpoint)', 'job.state, OutgoingState::Rejected'))
    owner_operation(sdk, 'action_api::same_or_enriched', 'current==old', 'current.file_id==old.file_id',
                    'current.inline_preview==old.inline_preview', 'current.representation_revision>old.representation_revision',
                    sync=True)
    fixture = 'tests/domain_actions/chat_photo.rs::'
    require('mod chat_photo;' in (sdk / 'tests/domain_actions.rs').read_text(), 'missing photo harness')
    test_anchor(sdk, fixture + 'numeric_key_has_one_original_job_across_writers_and_reopen',
                calls=('a.enqueue_action_raw(', 'b.enqueue_chat_photo(', 'Err(SendError::Conflict)', 'winner.payload.clone()'))
    test_anchor(sdk, fixture + 'live_receipt_discloses_only_a_consistent_current_representation',
                calls=('messages.get_chat_photo_update(query(), None)', 'current(replacement)',
                       'current(enriched(12))', 'live.photo.is_none()'))
    recovery = test_anchor(sdk, fixture + 'lost_edit_then_lost_cancel_reopen_with_exact_reads_and_never_replay',
                           calls=('lose_reply(host, script, submit,', 'lose_reply(host, script, cancel,',
                                  'sending.cancel_chat_photo_update(', 'sending.get_chat_photo_update(',
                                  'accepted.state, S::ActionSucceeded', 'accepted.payload, bytes',
                                  'Some(committed())'))
    retained = test_anchor(sdk, fixture + 'retained_lookup_checks_original_main_and_never_caches_a_photo',
                           calls=('.dispatch_visual_action(', 'sending.get_chat_photo_update(',
                                  'Err(SendError::InvalidRequest)', 'Some(hidden)'))
    for method, anchor in [('EditChatPhoto', recovery), ('CancelChatPhotoUpdate', recovery),
                           ('GetChatPhotoUpdate', retained)]:
        row = rows['Messages/' + method]
        require(row['execution'] == 'focused' and row['application'] == 'open', method)
        row.update(application='focused', application_scope='group-photo-receipt',
                   application_owner='actions::commit_photo_action', application_test=anchor)
    channel = 'src/profile_command/channel_photo_reply_tests.rs::'
    require('include!("channel_photo_reply_tests.rs");' in
            flow_source((sdk / 'src/profile_command/room_reply_tests.rs').read_text()), 'missing channel photo replies')
    require('mod channel_photo;' in flow_source((sdk / 'tests/domain_actions.rs').read_text()),
            'missing channel photo actions')
    owner_operation(sdk, 'actions/reply::photo_rooms',
                    'p::EditPhotoRequest::METHOD|p::EditPhotoRequest::CANCEL=>crate::response_updates::photo_rooms(entries)',
                    sync=True)
    recovery = test_anchor(sdk, channel + 'channel_photo_retained_edit_and_cancel_remove_only_the_affected_room',
                           'db.cached_message_ids(OWNER, "target:room:7").unwrap(), [53]',
                           calls=('for cancel in [false, true]', 'rpc.method, ch::EDIT_PHOTO',
                                  'rpc.method, ch::CANCEL_PHOTO_UPDATE', 'sending.cancel_channel_photo_update(',
                                  'result.state, crate::OutgoingState::ActionSucceeded',
                                  'db.get_chat(OWNER, 8).unwrap().is_none()'))
    test_anchor(sdk, channel + 'channel_photo_direct_edit_rejects_main_alias_without_losing_removal',
                calls=('client.call_raw(ch::EDIT_PHOTO,', 'photo_id: Some(12)', 'Err(TinkleError::Codec(_))',
                       'db.get_chat(OWNER, 8).unwrap().is_none()'))
    test_anchor(sdk, channel + 'channel_photo_direct_cancel_repairs_only_current_channel_even_without_receipt',
                calls=('for withdraw in [false, true]', 'rpc.method, GET_CHANNELS', '.withdraw_reply_chats(&db, &[8],'))
    lookup = test_anchor(sdk, 'tests/domain_actions/channel_photo.rs::channel_photo_retained_lookup_binds_the_main_without_granting_the_body',
                         calls=('sending.get_channel_photo_update(', 'Err(SendError::InvalidRequest)',
                                'committed.state, S::ActionSucceeded', 'withheld.state, S::ActionSucceeded'))
    for method in ('EditPhoto', 'CancelPhotoUpdate', 'GetPhotoUpdate'):
        row = rows['Channels/' + method]
        require(row['execution'] == 'focused' and row['application'] == 'open', method)
        row.update(application='focused', application_scope='channel-photo-receipt',
                   application_owner='actions::commit_photo_action',
                   application_test=lookup if method == 'GetPhotoUpdate' else recovery)


def room_command_evidence(sdk, rows, record):
    owner = 'sending/direct::call'
    room = 'sending/direct/rooms::'
    tests = 'src/sending/room_command_tests.rs::'
    require('mod room_command_tests;' in (sdk / 'src/sending/direct_tests.rs').read_text(), 'room harness')
    owner_operation(sdk, owner, 'rooms::Command::decode(method,&payload)?',
                    '.validate(method,owner,&raw,&mutentries)', 'rooms::repair(caller,',
                    'rooms::disclosure(method,&checked.bytes,target)?', 'i.proof.track_reply_room(id);',
                    'origin.check_reply_room(&db,id)')
    owner_operation(sdk, room + 'validate', 'mutation_response::action_receipt(method,raw,entries)?',
                    'mutation_response::send_receipt(method,raw,entries)?', 'chat.owner_id!=owner',
                    'chat.title!=r.title', '!start_text(body,&r.start_param)',
                    'receipt::revoked(body,entries)', 'body.from_id!=owner', sync=True)
    owner_operation(sdk, room + 'invitees', '!requested.contains(&id)||!seen.insert(id)', sync=True)
    owner_operation(sdk, 'profile_command/rooms::read_photo_room',
                    'p::GetChatsRequest{chat_ids:vec![id]}.encode_to_vec()',
                    '.call_initialized_with_budget(', 'exact_fields(name,&wire)?;',
                    'select_photo_room(rooms,id,channel)')
    readback = 'profile_command/rooms::deliver_photo_room_reply'
    owner_operation(sdk, readback, 'self.read_photo_room(id,channel,budget)', 'fence.repair_reply_chat(',
                    'socket.dialogs.revision()==revision')
    record('Messages/GetChats', readback, tests + 'rename_rechecks_current_room_once_and_never_restores_a_withdrawal',
           'read.method, rpc::GET_CHATS', 'p::GetChatsRequest { chat_ids: vec![7] }.encode_to_vec()',
           'title.as_deref(), (!withdrawn).then_some("current")', trigger='messages.edit_chat_title(',
           calls=('for withdrawn in [false, true]', '.withdraw_reply_chats(&db, &[7],', 'assert!(calls.is_empty())'),
           app=True)
    rows['Messages/GetChats']['application_scope'] = 'current-group-readback'
    owner_operation(sdk, 'community::finish', 'db.finish_community_fenced(', '!live.is_closed()',
                    'scope.check().is_ok()', 'caller.check_read_owner(self.owner).is_ok()')
    test_anchor(sdk, tests + 'held_room_disclosures_lose_to_an_independent_entity_withdrawal',
                calls=('rpc::CREATE_CHAT', 'rpc::START_BOT', 'rpc::ADD_CHAT_PARTICIPANT',
                       '.withdraw_reply_chats(', 'db.get_chat(OWNER, 7).unwrap().is_none()'))
    test_anchor(sdk, 'tests/support/viewer_users.rs::held_creation_reply_cannot_return_a_withdrawn_profile',
                calls=('messages.call::<_, CreateChatResponse>', 'receipt.users.is_empty()',
                       'assert_no_visible(&client, vec![PEER])'))
    test_anchor(sdk, 'tests/support/viewer_users.rs::room_users_are_not_receipt_fields_after_a_directory_write_failure',
                'CREATE TRIGGER reject_room_user', calls=('receipt.users.is_empty()', 'calls + 1'))
    recovery = (sdk / 'tests/support/community_recovery.rs').read_text()
    check_function(recovery, 'recover', 'host.close().await', 'e.is_unknown_outcome()',
                   'request.payload==original.2', 'read_intent()==original', 'Err(SendError::Storage)')
    for name in ('create_owned_group', 'start_private_bot'):
        test_anchor(sdk, 'tests/support/community_recovery.rs::' + name + (
            '_retries_original_operation_only_on_explicit_request' if name == 'create_owned_group'
            else '_retries_original_interaction_only_on_explicit_request'), calls=('recover(', '.' + name + '('))
    coverage = tests + 'room_command_cancellation_cannot_abandon_admitted_withdrawals'
    test_anchor(sdk, coverage, calls=('for (method, request, tag) in commands()', 'token.cancel()',
                'db.get_chat(OWNER, 7).unwrap().is_none()', 'db.load_journal(OWNER, ROOM).unwrap(), Some(21)',
                'db.cached_message_ids(OWNER, ROOM).unwrap().is_empty()'))
    test_anchor(sdk, tests + 'room_commands_never_retry_denied_or_lost_requests',
                calls=('for (method, request, _) in commands()', 'host.suspend()', 'error.is_unknown_outcome()',
                       'assert!(calls.is_empty())'))
    fixture = (sdk / 'src/sending/room_command_tests.rs').read_text()
    for method in ('CreateChat', 'StartBot', 'AddChatParticipant', 'EditChatTitle', 'UpdateChatDescription',
                   'RemoveChatParticipant', 'EditChatAdmin', 'EditChatRestrictedScopes', 'SetHistoryTTL'):
        key = 'Messages/' + method
        ident = snake(method).upper()
        owner_operation(sdk, room + 'owns', 'm::' + ident, sync=True)
        check_function(fixture, 'commands', 'rpc::' + ident, sync=True)
        if method in ('CreateChat', 'StartBot'):
            anchor = test_anchor(sdk, tests + 'group_and_bot_commands_bind_actor_target_and_original_wire',
                                 'rpc::' + ident, calls=('client.call_raw(', 'Err(TinkleError::Codec(_))'))
        elif method == 'AddChatParticipant':
            anchor = tests + 'invite_receipts_are_disjoint_and_bound_across_generic_and_raw_calls'
            record(key, owner, anchor, 'rpc::' + ident, 'missing(7), missing(7)', 'result.unwrap(), expected',
                   trigger='client.files().call(method, &req,', calls=('Err(TinkleError::Codec(_))',))
        else:
            anchor = tests + 'room_acknowledgments_never_merge_or_forward_update_frames'
            record(key, owner, anchor, ident + ', ' + snake(method) + ',', 'mgr.action_hint_revision(), revision',
                   'vec![8, 0, 8, 1]', trigger='client.messages().$call(request)', calls=('Err(TinkleError::Codec(_))',))
        row = rows[key]
        row.update(response_handling='room-receipt', response_owner=owner, response_test=anchor)
        if row['application'] == 'open':
            row.update(application='focused', application_owner=owner, application_test=coverage,
                       application_scope='room-withdrawal')


def channel_command_evidence(sdk, rows, record):
    owner = 'sending/direct::call'
    tests = 'src/sending/channel_command_tests.rs::'
    fixture = (sdk / 'src/sending/channel_command_tests.rs').read_text()
    require('mod channel_command_tests;' in flow_source((sdk / 'src/sending/direct_tests.rs').read_text()),
            'missing channel command harness')
    check_function((sdk / 'src/sending/room_command_tests.rs').read_text(), 'commands',
                   '.chain(channel_command_tests::commands())', sync=True)
    schema = (sdk.parent / 'tinkle-sdk-schema/src/methods.rs').read_text()
    channels = 'sending/direct/rooms/channels::'
    owner_operation(sdk, 'service_catalog::invoke_with_updates',
                    'ifmethods::is_channel_command(path){returncall_typed(client,path,req,30_000).await;}')
    owner_operation(sdk, owner, 'letchannel=tinkle_sdk_schema::methods::is_channel_command(method);',
                    'rooms::Command::decode(method,&payload)?', 'i.check_channel(id,None).await?;',
                    'scope.channel_attempt(payload,Client::remaining_timeout_ms(&budget)?,token)')
    owner_operation(sdk, 'client::channel_attempt', 'Some(&self.channel_progress)',
                    'self.channel_progress.dispatched.store(false,Ordering::SeqCst);self.check(true)?;')
    owner_operation(sdk, channels + 'create', 'chat.owner_id!=owner', 'chat.title!=req.title',
                    'chat.about!=req.about', '!=req.broadcast', sync=True)
    owner_operation(sdk, channels + 'invite', 'invitees(&req.user_ids,&invited.missing_invitees,', sync=True)
    owner_operation(sdk, channels + 'history', 'affected.success&&affected.completed.is_none()', sync=True)
    owner_operation(sdk, 'service_catalog/mutation_response::action_receipt',
                    'ifcount!=0&&!nested_withdrawal(&entry){continue;}', sync=True)
    test_anchor(sdk, tests + 'wrapped_history_selects_one_hint_list_and_preserves_independent_withdrawals',
                calls=('processed_count: u64::MAX', 'assert_eq!(mgr.action_hint_revision(), initial)',
                       'assert_eq!(mgr.action_hint_revision(), initial + 1)', 'inner.repeat(2)',
                       'assert!(db.get_chat(OWNER, 7).unwrap().is_none())'))
    test_anchor(sdk, tests + 'channel_receipts_survive_only_their_own_unrelated_withdrawals',
                calls=('ch::CREATE_CHANNEL', 'ch::JOIN_CHANNEL', 'for competing in [false, true]',
                       '.withdraw_reply_chats(&db, &[7],'))
    test_anchor(sdk, tests + 'title_ack_survives_invalid_readback_without_installing_metadata',
                calls=('api.edit_title(rename())', 'ch::GET_CHANNELS', 'assert!(ack.unwrap().success)'))
    test_anchor(sdk, tests + 'invitation_wire_only_discloses_a_confirmed_active_identity',
                calls=('assert_eq!(result, response(invited_id()))', 'Change::PeerBlockChanged(', 'deleted: Some(true)'))
    special = {
        'CreateChannel': ('creation_binds_original_actor_kind_and_fields_before_delivery',
                          '.create_channel(create())', 'assert_eq!(result, bytes)'),
        'JoinChannel': ('join_and_invite_bind_requested_channel_and_disjoint_participants',
                        '.join_channel(join)', 'assert_eq!(joined, created(chat()))'),
        'InviteToChannel': ('join_and_invite_bind_requested_channel_and_disjoint_participants',
                            '.call(ch::INVITE_TO_CHANNEL, &invite,', 'assert_eq!(receipt.missing_invitees, [missing])'),
        'DeleteParticipantHistory': ('participant_history_separates_nested_updates_from_progress',
                                     '.delete_participant_history(req)', 'assert_eq!(reply.affected, Some(affected))'),
    }
    for method in (*special, 'EditTitle', 'UpdateUsername', 'ToggleUsername', 'DeleteChannel', 'LeaveChannel', 'EditAdmin', 'EditBanned',
                   'ToggleParticipantsHidden', 'TogglePreHistoryHidden', 'ToggleSlowMode', 'ToggleJoinRequest',
                   'HideJoinRequest', 'HideAllJoinRequests'):
        key = 'Channels/' + method
        ident = snake(method).upper()
        check_function(schema, 'is_channel_command', ident, sync=True)
        check_function(fixture, 'commands', 'ch::' + ident, sync=True)
        owner_operation(sdk, channels + 'decode', 'ch::' + ident + '=>', sync=True)
        if method in special:
            name, trigger, marker = special[method]
            anchor = tests + name
            record(key, owner, anchor, 'ch::' + ident, marker, trigger=trigger)
        else:
            anchor = tests + 'channel_acks_are_singular_even_with_duplicate_or_unknown_siblings'
            record(key, owner, anchor, ident + ', ' + snake(method) + ',', 'vec![8, 0, 8, 1]',
                   trigger='client.channels().$call(request)', calls=('assert_eq!(ack, wire::scalar(1, 1))',))
        rows[key].update(response_handling='room-receipt', response_owner=owner, response_test=anchor,
                         application='focused', application_scope='room-withdrawal', application_owner=owner,
                         application_test='src/sending/room_command_tests.rs::room_command_cancellation_cannot_abandon_admitted_withdrawals')
    record('Channels/GetChannels', 'profile_command/rooms::deliver_photo_room_reply',
           tests + 'title_rechecks_original_channel_without_using_the_requested_value',
           'read.method, ch::GET_CHANNELS', 'channel_ids: vec![7]', 'title.as_deref(), (!withdrawn).then_some("current")',
           trigger='api.edit_title(rename())', calls=('assert!(calls.is_empty())',), app=True)
    rows['Channels/GetChannels']['application_scope'] = 'current-channel-readback'
    owner_operation(sdk, channels + 'check_settings', 'chat.chat_id!=id',
                    '!full.can_set_username||snapshot.revision==0', 'item.active.is_none()', sync=True)
    test_anchor(sdk, tests + 'channel_names_bind_one_selector_before_dispatch',
                'ch::TOGGLE_USERNAME', 'ch::UPDATE_USERNAME', 'assert!(calls.is_empty())',
                calls=('client.call_raw(method, body, 150)',))
    record('Channels/GetFullChannel', owner, tests + 'channel_settings_bind_the_response_to_the_requested_channel',
           'full.repeat(2)', 'settings(8, true)', trigger='.get_full_channel(req)', app=True)
    rows['Channels/GetFullChannel'].update(application_scope='scoped-channel-settings',
        supporting_tests=[test_anchor(sdk, tests + 'denied_management_prevents_late_channel_readback',
            'crate::ErrorCode::PermissionDenied', 'Err(TinkleError::Sync(_))',
            calls=('client.call_raw(ch::GET_FULL_CHANNEL',))])


def restricted_evidence(sdk, rows, record):
    owner = 'sending/direct::call'
    owner_operation(sdk, owner, 'workforce::Selection::decode(method,&payload)?',
                    'Request::Workforce(selection)=>selection.validate(command,&raw,&mutentries)')
    owner_operation(sdk, 'sending/direct/workforce::validate', 'mutation_response::exact_fields(rpc.output_type,raw)?',
                    'info.message!=request.message', 'info.entities!=request.entities',
                    'data.id==id', 'r.updates.clear()', sync=True)
    tests = 'src/sending/workforce_tests.rs::'
    anchor = tests + 'staff_receipts_bind_the_subject_and_never_publish_notes'
    rejection = test_anchor(sdk, tests + 'staff_edits_reject_ambiguous_targets_split_utf16_and_denied_writes',
                            'bad.entities[0].offset = 1', 'crate::ErrorCode::PermissionDenied',
                            calls=('client.call_raw(method, bytes.clone(), 3000)', 'assert!(calls.is_empty())'))
    for method in ('GetUserInfo', 'EditUserInfo'):
        key = 'Help/' + method
        record(key, owner, anchor, 'got.updates.is_empty()', 'edit(8).encode_to_vec()',
               trigger=f'.{snake(method)}(', app=True)
        rows[key].update(application_scope='private-subject-only', supporting_tests=[rejection])
    rows['Help/EditUserInfo'].update(response_handling='workforce-receipt', response_owner=owner, response_test=anchor)
    owner_operation(sdk, 'client::call_initialized_tracked',
                    'iftinkle_sdk_schema::methods::requires_invoice_provider(method){returnErr(TinkleError::Configuration(')
    check_function((sdk.parent / 'tinkle-sdk-schema/src/methods.rs').read_text(),
                   'requires_invoice_provider', 'GET_PAYMENT_FORM|VALIDATE_PAYMENT_DETAILS|SUBMIT_PAYMENT', sync=True)
    only = test_anchor(sdk, 'src/billing/submission/tests.rs::invoice_handles_never_authorize_unconfigured_provider_operations',
                       'assert!(server.calls.is_empty())', calls=('.get_payment_form(form)', '.validate_payment_details(validate)',
                       '.submit_payment(submit)', '.call_raw(', '.call_raw_cancellable('))
    for method in ('GetPaymentForm', 'ValidatePaymentDetails', 'SubmitPayment'):
        rows['Payments/' + method]['provider_refusal_test'] = only
    rows['Payments/SubmitPayment'].update(response_handling='provider-refusal',
        response_owner='client::call_initialized_tracked', response_test=only)


def billing_and_call_evidence(sdk, rows, record):
    owner = 'sending/direct::call'
    owner_operation(sdk, 'service_catalog::invoke_with_updates',
                    'ifmethods::is_billing_operation(path)||methods::is_direct_call_command(path){returncall_typed(client,path,req,30_000).await;}')
    owner_operation(sdk, owner, 'payments::Selection::decode(method,&payload)?',
                    'billing_fence.as_mut().ok_or_else(closed)?', 'calls::Selection::decode(method,&payload)?',
                    'Request::Call(selection)=>selection.validate(command,caller,&raw,&mutentries)')
    harness = flow_source((sdk / 'src/sending/direct_tests.rs').read_text())
    for family in ('payment', 'call'):
        require(f'mod {family}_command_tests;' in harness, f'missing {family} receipt harness')
        owner_operation(sdk, f'sending/direct/{family}s::validate',
                        'mutation_response::action_receipt(rpc.path,raw,entries)', sync=True)
    owner_operation(sdk, 'sending/direct/payments::check_result', 'r.store_intent.is_none()',
                    'valid::invoice(&q)', 'fence.expires=Some(intent.expires_at)',
                    'r.payment_id==id', 'valid::store_result(&result,Some(origin))', sync=True)
    billing = 'src/sending/payment_command_tests.rs::billing_'
    owner_operation(sdk, 'billing/workflow::lookup_invoice', 'scope.caller.check_read_owner(owner)?;',
                    'scope.caller.call_raw(rpc::GET_INVOICE,request,30_000)', 'p::GetInvoiceResponse::decode(')
    owner_operation(sdk, 'billing/workflow::reserve_premium', 'Session::open(self,owner,device).await?.quote(None).await?')
    owner_operation(sdk, 'billing/workflow::quote', 'checkout::Step::Reserve(_)ifreserved.is_none()=>{',
                    'self.rpc(rpc::CREATE_INVOICE,request).await?', '.filter(|q|reserved==Some(q.invoice_id.as_str()))',
                    forbidden=('rpc::CLAIM_STORE_CHECKOUT', '.purchase('))
    owner_operation(sdk, 'billing/workflow::restore_premium', 'device.restore().await',
                    's.verify(e,None,true).await', forbidden=('rpc::CLAIM_STORE_CHECKOUT', '.purchase('))
    owner_operation(sdk, 'billing/workflow::buy_premium', '.buy(reserved_invoice_id).await?')
    owner_operation(sdk, 'billing/workflow::buy', 'letquote=self.quote(reserved).await?;',
                    'Some(&quote.encode_to_vec())', 'self.rpc(rpc::CLAIM_STORE_CHECKOUT,command).await?',
                    'consume_claim(&raw,deadline,now()?,self.device)', 'self.device.purchase(permit).await')
    owner_operation(sdk, 'billing/workflow::verify', 'decision(plan_verification(',
                    '(rpc::VERIFY_STORE_PURCHASE,bytes,false)', '(rpc::GET_PAYMENT,v.lookup(),true)', 'self.device.finish(&e).await',
                    'self.remember(&finished,&[1])?', forbidden=('rpc::CLAIM_STORE_CHECKOUT', '.purchase('))
    owner_operation(sdk, 'billing/workflow::settlement', 'socket.billing_basis(session).ok_or_else(invalid)?',
                    'client.cache_read_admission(rpc::LIST_PAYMENTS,&principal)?;',
                    'db.refund_settlement(&principal,&deployment,&expected,cache,lease,&id)',
                    '!basis.current(socket)', 'client.local_collection_account(self.owner)?.as_ref()!=Some(&account)')
    owner_operation(sdk, 'billing/workflow::refund_decision', 'letlocal=s.settlement(&id).await?;',
                    'ifs.settlement(&id).await?!=local||s.epoch()?!=epoch{returnErr(invalid());}',
                    's.rpc(rpc::GET_PAYMENT_RECEIPT,selector.clone()).await?',
                    'fresh.settled_at!=local.settled_at', 'payment.payment_id!=row.payment_id',
                    's.rpc(rpc::GET_REFUND,request).await',
                    'letother=s.rpc(rpc::GET_PAYMENT_RECEIPT,selector).await?;current().await?;',
                    'review.submit(device,failure,&other,key()?)', 's.rpc(rpc::CREATE_REFUND,request).await?')
    device_test = test_anchor(sdk, 'src/sending/payment_command_tests.rs::typed_purchase_recovers_only_original_occurrence_and_resumes_finish',
                              calls=('client.buy_premium(42, None, &lab)', 'client.redeliver_purchase(42, &lab, redelivery)',
                                     'Lookup::VerifyStorePurchaseRequestId(id.clone())', 'client.restore_premium(42, &lab)',
                                     'assert_eq!(lab.purchases.load(SeqCst), 1)'))
    test_anchor(sdk, 'src/sending/payment_command_tests.rs::reviewed_checkout_never_retargets_or_recreates_a_reservation',
                calls=('client.buy_premium(42, reviewed, &lab)', 'assert!(calls.is_empty())',
                       'assert_eq!(lab.purchases.load(SeqCst), 0)'))
    refund_test = test_anchor(sdk, 'src/updates/configuration_tests/ledger.rs::typed_refund_requires_the_displayed_occurrence_and_explicit_confirmation',
                              calls=('Fixture::with_plan(', 'BillingState::Ready', 'assert_eq!(submissions(), 0)',
                                     'hold_account = Some(rpc::GET_PAYMENT_RECEIPT)', 'db.upsert_chat(',
                                     'BillingState::PaymentPending', 'assert_eq!(submissions(), 1)'))
    lost = test_anchor(sdk, billing + 'refusal_loss_and_interruption_do_not_retry',
                       calls=('host.suspend()', 'error.is_unknown_outcome()', 'db.clear_principal(OWNER)',
                              'sticker_command_tests::interrupted(method, request)'))
    miss = test_anchor(sdk, billing + 'miss_after_denial_or_cache_replacement_is_unresolved',
                       calls=('ledger::GET_REFUND', 'ledger::GET_PAYMENT', '.denial(client.session_generation()',
                              'db.clear_principal(OWNER)', 'crate::ErrorCode::NotFound, retire.is_none()'))
    expiry = test_anchor(sdk, billing + 'superseded_misses_cannot_authorize_retry_or_release_stale_coverage',
                         calls=('profile_hint(', 'sibling(3, update.clone())', 'Err(TinkleError::Sync(_))'))
    reopen = test_anchor(sdk, 'src/billing.rs::reopened_checkout_reuses_only_valid_commands_and_never_relaunches',
                         calls=('std::fs::read(path)', 'command(Some(incomplete)', 'consume_claim(&claim, 100, 91, &open())'))
    for method in ('CreateInvoice', 'ClaimStoreCheckout', 'CreateRefund', 'VerifyStorePurchase',
                   'GetInvoice', 'GetMyEntitlements', 'GetPaymentReceipt', 'GetPayment', 'GetRefund'):
        key = 'Payments/' + method
        name = snake(method)
        ident = 'ledger::' + name.upper()
        owner_operation(sdk, 'sending/direct/payments::decode', ident, sync=True)
        if method.startswith('Get'):
            keyed = method in ('GetPayment', 'GetRefund')
            anchor = billing + ('original_uuid_reads_require_the_correct_outcome_and_current_coverage' if keyed
                                else 'held_reads_lose_to_claim_and_each_selector_is_independent')
            record(key, owner, anchor, ident, 'assert_eq!(result, read)' if keyed else 'Err(TinkleError::Sync(_))',
                   trigger='.' + name + '(', app=True)
        else:
            anchor = billing + 'receipts_isolate_hints_and_reject_merged_originals'
            record(key, owner, anchor, ident, 'assert_eq!(result, receipt)', 'receipt.repeat(2)',
                   trigger='.' + name + '(', app=True)
            rows[key].update(response_handling='billing-receipt', response_owner=owner,
                             response_test=anchor, supporting_tests=[lost, reopen] if method in
                             ('CreateInvoice', 'ClaimStoreCheckout') else [lost, miss, expiry])
            rows[key]['supporting_tests'].append(refund_test if method == 'CreateRefund' else device_test)
        rows[key]['application_scope'] = 'private-ledger-result'
    calls = 'src/sending/call_command_tests.rs::'
    mixed = test_anchor(sdk, calls + 'typed_and_raw_consume_only_the_method_result_and_preserve_original_requests',
                        calls=('for method in METHODS', 'typed(&client, method, &request)',
                               'assert_eq!(actual, receipt)', 'client.call_raw(method, raw.clone(), 3000)'))
    loss = test_anchor(sdk, calls + 'refusal_cancellation_and_lost_replies_never_repeat_a_command',
                       calls=('for method in METHODS', 'host.suspend()', 'error.is_unknown_outcome()', 'after.cancel()'))
    recovery = {
        'StartCall': ('interrupted_dial_reopens_with_exact_bytes_and_only_looks_up_the_original_key',
                      ('cmd.start(73, true)', 'host.suspend()', 'cmd.recover()', 'assert_eq!(request, selector)')),
        'AcceptCall': ('managed_accept_does_not_grant_a_new_selection_or_trust_a_shared_snapshot_alone',
                       ('cmd.answer(17)', 'c::ACCEPT_CALL', 'c::GET_CALL_CONNECTION')),
        'EndCall': ('managed_restart_reads_once_and_observations_use_independent_endpoint_sequences',
                    ('cmd.finish(17, Terminal::End, Some(&lane))', 'c::END_CALL', 'cmd.selected().await.unwrap(), None')),
        'RestartCallConnection': ('successful_restart_requires_the_issued_endpoint_on_private_readback',
                                  ('cmd.prepare_lane(', 'c::RESTART_CALL_CONNECTION', 'lane.previous(42, 17)')),
    }
    for method in ('DeclineCall', 'CancelCall'):
        recovery[method] = ('ambiguous_invitation_action_never_escalates_or_repeats_before_terminal_readback',
                            ('cmd.finish(17, intent, None)', 'c::' + snake(method).upper(), 'assert!(calls.is_empty())'))
    for method in ('ReportCallConnectionState', 'SetCallMediaState'):
        recovery[method] = ('reports_belong_to_one_lane_and_share_sequences_with_explicit_observations',
                            ('lane.deliver(&foreign_report)', 'lane.observe_connection(2)', 'c::' + snake(method).upper()))
    fixture = compact(flow_source((sdk / 'src/sending/call_command_tests.rs').read_text()))
    for method in ('StartCall', 'AcceptCall', 'DeclineCall', 'CancelCall', 'EndCall',
                   'RestartCallConnection', 'ReportCallConnectionState', 'SetCallMediaState'):
        key = 'Calls/' + method
        name = snake(method)
        ident = 'c::' + name.upper()
        owner_operation(sdk, 'sending/direct/calls::decode', ident, sync=True)
        require(ident + ',' in fixture.partition('constMETHODS:')[2].partition('];')[0]
                and 'invoke!(' + name + ',' in fixture, 'missing direct call case ' + method)
        if rows[key]['execution'] != 'focused':
            record(key, owner, mixed, 'for method in METHODS', 'assert_eq!(actual, receipt)',
                   trigger='typed(&client, method, &request)', app=True)
        elif rows[key]['application'] == 'open':
            row = rows[key]
            row.update(application='focused', application_owner=row['execution_owner'],
                       application_test=row['execution_test'])
        rows[key].update(response_handling='direct-call-receipt', response_owner=owner, response_test=mixed)
        test, assertions = recovery[method]
        rows[key].setdefault('supporting_tests', []).extend([loss, test_anchor(sdk, calls + test, calls=assertions)])


def call_control_evidence(sdk, rows, record):
    owner = 'sending/direct::call'
    tests = 'src/sending/group_command_tests.rs::'
    module = 'sending/direct/group_calls::'
    owner_operation(sdk, 'service_catalog::invoke_with_updates',
                    'ifmethods::is_call_control(path){returncall_typed(client,path,req,30_000).await;}')
    owner_operation(sdk, owner, 'group_calls::Selection::decode(method,&payload,retained_call)?',
                    'selection.admit(caller,method)?', 'ifletSome(fence)=&control_fence{fence.check()?;}')
    owner_operation(sdk, module + 'validate', 'mutation_response::action_receipt(rpc.path,raw,entries)',
                    'self.check_result(rpc.path,owner,&wire,entries)?', sync=True)
    owner_operation(sdk, module + 'check_result', 'ids.len()==users.len()', 's.participant_id!=previous',
                    's.session_id==old.session_id', 's.generation>old.generation', 'share.presenter_user_id==owner',
                    'share.presentation_id==id', 'deleted.next().is_none()&&unavailable.next().is_none()', sync=True)
    require('mod group_command_tests;' in flow_source((sdk / 'src/sending/direct_tests.rs').read_text()),
            'missing group call command tests')
    fixture_source = (sdk / 'src/sending/group_command_tests.rs').read_text()
    fixture = compact(flow_source(fixture_source))
    routes = fixture.partition('routes!{')[2].partition('}')[0]
    mixed = test_anchor(sdk, tests + 'typed_and_raw_preserve_original_requests_and_extract_only_the_result',
                        calls=('for method in METHODS', 'typed(&client, method, &request)',
                               'assert_eq!(actual, receipt,', 'raw(&client, &mut calls, method, &original, mixed)'))
    lost = test_anchor(sdk, tests + 'precancel_refusal_and_lost_replies_do_not_replay_any_command',
                       calls=('for method in METHODS', 'before.cancel()', 'host.suspend()', 'error.is_unknown_outcome()'))
    replaced = test_anchor(sdk, tests + 'held_results_cannot_cross_logout_or_clear_the_replacement_owners_cache',
                           calls=('for method in METHODS', 'db.clear_principal(OWNER)', 'client.begin_signed_out('))
    check_function(fixture_source,
                   'interrupted_settlement_preserves_independent_withdrawals_after_reopen',
                   'formethodinMETHODS{', 'sticker_command_tests::interrupted(method,command(method).0)')
    methods = ('CreateGroupCall JoinGroupCall LeaveGroupCall StartScheduledGroupCall CancelScheduledGroupCall '
               'SetGroupCallStartReminder InviteGroupCallParticipants DeclineGroupCallInvitation '
               'RemoveGroupCallParticipant SetGroupCallTitle UpdateGroupCallSettings SetGroupCallParticipantRole '
               'SetGroupCallParticipantRestrictions SetGroupCallHandRaised RestartGroupCallConnection '
               'SetGroupCallMediaState StartCallPresentation StopCallPresentation DeleteCallHistory').split()
    require(routes.count('=>') == len(methods), 'call control fixture inventory')
    for method in methods:
        name = snake(method)
        key = 'Calls/' + method
        ident = name.upper()
        require(ident + '=>' + name + ',' in routes, 'missing call control dispatch: ' + method)
        owner_operation(sdk, module + 'decode', 'c::' + ident, sync=True)
        check_function(fixture_source, 'command', 'c::' + ident, sync=True)
        if rows[key]['execution'] != 'focused':
            record(key, owner, mixed, 'for method in METHODS', 'assert_eq!(actual, receipt,',
                   trigger='typed(&client, method, &request)', app=True)
            rows[key]['application_scope'] = 'call-control-result'
        rows[key].update(response_handling='call-control-receipt', response_owner=owner, response_test=mixed)
        rows[key].setdefault('supporting_tests', []).extend([lost, replaced])
    record('Calls/ListCallPresentations', owner, tests + 'stopped_presentation_rejects_held_admission_and_does_not_resume_capture',
           'c::LIST_CALL_PRESENTATIONS', 'Err(TinkleError::Sync(_))', trigger='.list_call_presentations(', app=True)
    direct = test_anchor(sdk, tests + 'history_read_cannot_reinsert_rows_after_a_delete_even_without_a_hint',
                         calls=('c::LIST_CALL_HISTORY', 'Err(TinkleError::Sync(_))', '.list_call_history(request.clone())'))
    rows['Calls/ListCallHistory'].update(direct_owner=owner, direct_test=direct, supporting_tests=[direct])


def call_list_revision_evidence(sdk):
    storage = sdk.parent / 'tinkle-sdk-storage/src'
    lists = storage / 'call_lists'
    floors = (lists / 'floors.rs').read_text()
    calls = (storage / 'updates/calls.rs').read_text()
    owner_operation(sdk, 'call_updates::apply', 'ifself.has_cache{forentryinentries{'
                    'ifletSome(Change::GroupCallAccessChanged(v))=&entry.change{'
                    'self.generation.call_visibility.access.revoke(v.group_call_id);',
                    'lane.accepts_notice(id,generation,effect==Notice::Signals)',
                    'ifeligible&&!floors.terminal(id){visibility.notify_media(Kind::CallId(id),effect);}', sync=True)
    owner_operation(sdk, 'updates/own_dialog_tests::notify_call', 'self.host.host.notify(',
                    'type_url:tinkle_sdk_schema::sync::CALL_UPDATE_URL.into()', 'value:entry.encode_to_vec()')
    test_anchor(sdk, 'src/updates/calls_tests.rs::live_and_reply_call_changes_wake_only_their_readers_without_advancing_replay',
                'Some(b"cut".as_slice())', calls=('for live in [true, false]', 'server.notify_call(&entry).await',
                    'calls.end_call(request)', 'reply(&mut server, rpc::END_CALL, request, response)',
                    'assert!(receipt.unwrap().updates.is_empty())', 'Some(crate::SyncEvent::CallsChanged)',
                    'visibility.list_epoch() > before.0', 'visibility.group_epoch() > before.1',
                    'assert_eq!(group.check().is_err(), tag == 66)', 'unrelated.check().unwrap()',
                    'assert_eq!(tags, [57, 60, 61, 62, 63, 64, 65, 66])'))
    test_anchor(sdk, 'tests/support/direct_calls.rs::private_notifications_only_wake_the_matching_live_engine',
                calls=('signal(83, 7), signal(id, 6), signal(id, 8)', 'notify(signal(id, 7)).await',
                       'assert!(wake.signals && !wake.status)', 'assert!(refresh.status && !refresh.signals)',
                       'assert!(!ticket.current() && lane.check().is_err())', 'assert_eq!(before, peer.lock().unwrap().methods)'))
    owner_operation(sdk, 'updates::update_step', 'self.flush_call_access().await?;letmutpos=self.position(pass).await?;')
    owner_operation(sdk, 'updates/calls::reconcile', 'ifbuilding||self.calls.keys().any(|k|matches!(k,Scope::Group(_)))',
                    'pos.bind_call_access(socket.call_visibility.access.clone()).map_err(|_|invalid())?;')
    owner_operation(sdk, 'updates/calls::build_turn', 'client.flush_call_access().await?;letoriginal=pass.clone();')
    check_function(calls, 'default', 'pending:std::sync::Mutex::new(Withdrawals{all:true,..Default::default()}),', sync=True)
    check_function(calls, 'bind_call_access', 'letrevision=access.revision();ifbatch.live.is_some()||access.pending()'
                   '{returnErr(CacheScopeChanged);}batch.live=Some((access,revision));', sync=True)
    check_function(calls, 'live_current', 'self.live.as_ref().is_none_or(|(access,revision)|access.revision()==*revision)', sync=True)
    check_function(calls, 'save_call_chunk', '||!current()||!batch.live_current(){returnErr(CacheScopeChanged);}tx.commit()?;', sync=True)
    check_function(calls, 'revoke', 'pending.groups.insert(group)&&pending.groups.len()>128'
                   '{pending.groups.clear();pending.all=true;}', sync=True)
    check_function(calls, 'flush', 'ifStorage::cache_incarnation(&tx,principal)?!=incarnation{returnErr(CacheScopeChanged);}',
                   'ifbatch.all{tx.execute("UPDATErecipient_calls_v1SETvalue=NULLWHEREprincipal=?ANDdeployment=?'
                   'ANDfamilyIN(2,4)ANDvalueISNOTNULL",(principal,deployment),)?;',
                   'ifchunks{tx.execute("DELETEFROMrecipient_call_chunks_v1WHEREprincipal=?ANDdeployment=?ANDfamily=2",',
                   'if!current(){returnErr(CacheScopeChanged);}tx.commit()?;letmutpending=self.pending.lock().map_err(|_|CacheScopeChanged)?;'
                   'ifself.revision()==revision{*pending=Withdrawals::default();}', sync=True)
    test_anchor(sdk, 'src/updates/calls_tests/recovery.rs::failed_live_access_write_cannot_cross_socket_and_database_reopen',
                'for building in [true, false]', 'assert!(reader.flush_call_access().await.is_err())',
                'drop((reader, db, sql))', 'sql.execute_batch("DROP TRIGGER hold_access").unwrap()', 'rpc::GET_GROUP_CALL',
                'observed(&reader, true).await')
    check_function((storage / 'updates.rs').read_text(), 'commit',
                   'if!current()||self.calls.as_ref().is_some_and(|batch|!batch.live_current())'
                   '{returnErr(StorageError::CacheScopeChanged);}tx.commit()?;', sync=True)
    check_function(calls, 'display_version', '"SELECTcoalesce((SELECTversionFROMcall_lists_v1WHEREprincipal=?ANDdeployment=?),0)"', sync=True)
    check_function(calls, 'fence_calls', 'display_version:display_version(&tx,&self.pass.principal,&self.deployment)?', sync=True)
    check_function(calls, 'call_rebuild_scopes', 'display_version:display_version(&tx,&pass.principal,deployment)?', sync=True)
    check_function(calls, 'save_call_chunk', '||display_version(&tx,p,d)?!=batch.display_version{returnErr(CacheScopeChanged);}', sync=True)
    check_function(calls, 'finish_call_build', 'ifdisplay_version(tx,key.0,key.1)?!=batch.display_version{returnErr(CacheScopeChanged);}', sync=True)
    check_function(calls, 'commit', 'ifself.rebuild.is_none()&&self.scopes.iter().any(|s|matches!(s,Scope::Direct(_)|Scope::History))'
                   '&&display_version(tx,&pos.pass.principal,&pos.deployment)?!=self.display_version{returnErr(CacheScopeChanged);}', sync=True)
    check_function(floors, 'advance', 'ifended&&!f.terminal{returnErr(CacheScopeChanged);}',
                   'ifbinding!=Some(f.binding)||revision>f.revision||phase>f.value{returnErr(CacheScopeChanged);}'
                   'ifrevision==f.revision{ifphase!=f.value||digest!=Some(f.digest){returnErr(CacheScopeChanged);}'
                   'returnOk(false);}ifphase==4{returnErr(CacheScopeChanged);}', sync=True)
    check_function(floors, 'observe_recipient', 'ifadvance(tx,owner,fact)?{retire_row(tx,owner,id)?;}', sync=True)
    check_function(floors, 'observe_list', 'ifrows.len()>100||rows.len()!=facts.len(){returnErr(CacheScopeChanged);}',
                   'iff.scope!=Scope::Direct(row.id)||f.expires_ms!=row.expires_at_millis',
                   'ifadvance(tx,owner,f)?&&recipient{retire_recipient(tx,owner,row.id)?;}', sync=True)
    check_function(calls, 'withdraw_calls', 'letoriginal=display_version(&tx,p,d)?;'
                   'crate::call_lists::withdraw_tx(&tx,p,d,scopes.contains(&Scope::History),'
                   'scopes.iter().any(|s|matches!(s,Scope::Direct(_))),)?;'
                   'ifbatch.display_version==original{batch.display_version=display_version(&tx,p,d)?;}', sync=True)
    check_function(calls, 'commit_fact', 'ifdeadline<=now_ms()?{returnErr(CacheScopeChanged);}',
                   'iffamily==1&&kind==1{crate::call_lists::floors::observe_recipient('
                   'tx,(&pos.pass.principal,&pos.deployment),f,)?;}', sync=True)
    check_function(calls, 'commit', 'iff.scope!=Scope::Group(parent)||terminal&&!f.terminal{returnErr(CacheScopeChanged);}',
                   'Self::commit_fact(tx,pos,f)?;',
                   'ifletSome(ids)=&self.history_ends{crate::call_lists::floors::ended('
                   'tx,(&pos.pass.principal,&pos.deployment),ids.iter().copied(),)?;}', sync=True)
    owner_operation(sdk, 'updates/calls::reconcile', 'letrows=reader.history_pages(first).await?;',
                    'Kind::CallId(id)=>Some(id),Kind::GroupCallId(_)=>None,',
                    'pos.stage_calls(facts).map_err(|_|invalid())?;ifletSome(ids)=terminal_ids{pos.stage_call_history_ends(ids)')
    require('modhighwater;' in compact(flow_source((lists / 'tests.rs').read_text())), 'missing direct call revision tests')
    fixture = (lists / 'tests/highwater.rs').read_text()
    check_function(fixture, 'commit', 'scope(db).commit_observed(db,None,Some((SESSION,&[active(7)],&[observation])),', sync=True)
    check_function(fixture, 'publish', 'pos.stage_calls(vec![observation])?;pos.commit(db,Transition::Page{', sync=True)
    cases = [
        ('unrelated_display_expiry_does_not_block_a_terminal_call', 'db.retire_daily_session(P, SESSION)',
         'publish(&db, pos, fact(7, 4, 9)).unwrap()', 'assert!(commit(&db, fact(7, 3, 10)).is_err())'),
        ('recipient_terminal_beats_overlapping_active_and_survives_reset_reopen',
         'assert!(publish(&db, pos, fact(7, 4, 9)).is_err())', 'publish(&db, withdraw(&db, &pass), fact(7, 4, 9)).unwrap()',
         'Transition::Reset(', 'drop(db); let db = open()', 'for revision in [8, 9, u64::MAX]',
         'assert!(commit(&db, fact(7, 3, revision)).is_err())'),
        ('duplicate_is_stable_and_foreground_fences_older_recipient_and_phase_regression',
         'assert_eq!(read(&db, Some(SESSION)), saved)', 'assert!(commit(&db, invalid).is_err())',
         'fact(7, 3, rev - 1), fact(7, 2, rev + 1)', 'assert!(publish(&db, withdraw(&db, &pass), invalid).is_err())'),
        ('direct_history_retires_only_its_id_and_never_synthesizes_a_revision',
         '.commit_observed(&db, Some(&[history(false, 7)]), None, || true)',
         'assert_eq!(read(&db, Some(SESSION)).active, Some(vec![active(8)]))', 'assert!(commit(&db, fact(7, 3, 4)).is_err())'),
        ('recipient_history_end_is_atomic_with_its_checkpoint', 'assert!(pos.stage_call_history_ends(vec![7, 7]).is_err())',
         'assert!(pos.commit(&db, change(), || false).is_err())', 'pos.commit(&db, change(), || true).unwrap()',
         'assert_eq!(read(&db, Some(SESSION)).active, None)'),
        ('retirement_is_exact_and_fences_the_original_waiter', 'db.retire_call_session(P, SESSION)',
         'assert_eq!(retired.history, before.history)', 'assert_eq!(retired.active, None)', 'assert_eq!(read(&db, Some(2)), newer)'),
    ]
    return [test_anchor(sdk, '../tinkle-sdk-storage/src/call_lists/tests/highwater.rs::' + name, calls=checks)
            for name, *checks in cases]


def call_list_evidence(sdk, rows, record):
    worker = 'updates/calls/lists::display_lists'
    reader = 'chats/snapshots::local_call_lists'
    owner_operation(sdk, 'cloud::run_cloud_pass', 'letmutcall_lists=updates::CallListSweep::default();',
                    'letcall_status=call_lists.turn(self,&pass).await?;', '_ifcommitted&&call_status==Status::Failed=>Status::Failed,',
                    '(Status::CaughtUp,_)ifcall_status!=Status::Failed&&generation.profile.get().is_some()'
                    '&&generation.call_visibility.lists_pending()=>{Status::CatchingUp}')
    owner_operation(sdk, 'updates/calls/lists::display_call_scope',
                    'ifprofile.revoked.is_cancelled()||profile.owner!=owner{returnErr(invalid());}'
                    'letaccount=profile.account_digest();letdeployment=self.recipient_deployment().await?;',
                    'db.call_list_scope(&format!("user:{owner}"),&deployment,&account,incarnation)')
    owner_operation(sdk, 'updates/calls/lists::turn', 'letSome(profile)=socket.profile.get()else{returnOk(Status::CaughtUp);};'
                    'ifself.loaded&&!socket.call_visibility.lists_pending(){',
                    'letowner=client.check_owner_read(Some(profile.owner))?;'
                    'ifpass.principal!=format!("user:{owner}")||socket.account_incarnation.get()!=Some(&pass.incarnation)',
                    'letsession=client.session_state.preference_epoch(socket).ok_or_else(invalid)?.0;'
                    'letepoch=socket.call_visibility.list_epoch();socket.bind_display();'
                    'letguard=socket.call_visibility.watch(Interest::History);letscope=client.display_call_scope(owner).await?;',
                    'letmutreading_history=true;letdisplay=matchreader.display_lists(&guard,&mutreading_history).await{'
                    'Err(error)ifmatches!(error.code(),crate::ErrorCode::PermissionDenied|crate::ErrorCode::Unauthenticated)'
                    '&&client.session_state.denied()=>{client.withdraw_denied_read(owner,move|db,current|{'
                    'scope.withdraw(db,reading_history,!reading_history,current)}).await?;',
                    'letcurrent=||{!live.is_closed()&&guard.check().is_ok()'
                    '&&original.call_visibility.list_epoch()==epoch&&caller.session_state.preference_epoch(&original)'
                    '.is_some_and(|v|v.0==session)&&caller.check_cloud_generation().is_ok()&&caller.check_owner_read(Some(owner)).is_ok()};',
                    'ifdisplay.history.is_none()||display.active.is_none(){scope.withdraw(db,display.history.is_none(),'
                    'display.active.is_none(),current,)?;}letactive=display.active.as_deref().map(|rows|(session,rows,display.facts.as_slice()));'
                    'ifdisplay.history.is_some()||active.is_some(){scope.commit_observed(db,display.history.as_deref(),active,current)?;}',
                    'ifmatches!(timeout(PAGE_TIME,read).await,Ok(Ok(()))){socket.call_visibility.confirm_lists(epoch);')
    owner_operation(sdk, 'updates/calls/lists::history_pages', '!(1..=1024).contains(&token.len())||!seen.insert(token.clone())',
                    'ifseen.len()>30{returnOk(p::ListCallHistoryResponse{entries:Vec::new(),next_page_token:Some(token)',
                    'rpc::LIST_CALL_HISTORY,&p::ListCallHistoryRequest{page_size:Some(100),page_token:Some(token),}',
                    'crate::call_updates::history_entries(&entries,self.owner)?;')
    owner_operation(sdk, worker, 'guard.check()?;letvisibility=&self.client.call_generation.as_ref().ok_or_else(invalid)?.call_visibility;',
                    'letfirst=ifvisibility.list_available(true){matchself.read(rpc::LIST_CALL_HISTORY,&p::ListCallHistoryRequest{'
                    'page_size:Some(100),page_token:None,},).await{Err(e)ife.code()==crate::ErrorCode::Unimplemented=>{visibility.unavailable(true);None}',
                    'letall=self.history_pages(page).await?;ifall.next_page_token.is_some(){None}else{Some(all.entries.into_iter().map(history_row)',
                    'guard.check()?;*reading_history=false;', 'if!visibility.list_available(false){returnOk(display);}',
                    'letactive:p::ListActiveCallsResponse=matchself.read(rpc::LIST_ACTIVE_CALLS,&p::ListActiveCallsRequest{}).await{'
                    'Err(e)ife.code()==crate::ErrorCode::Unimplemented=>{visibility.unavailable(false);returnOk(display);}',
                    'ifactive.calls.len()>100{returnErr(invalid());}', 'letfact=validation::direct(call,&principal)?;'
                    'iffact.terminal||!seen.insert(call.call_id){returnErr(invalid());}',
                    'display.facts.push(fact);}guard.check()?;display.active=Some(current);Ok(display)')
    owner_operation(sdk, 'updates/calls::read', 'self.client.check_owner_read(Some(self.owner))?;',
                    'self.client.update_rpc(method,request)', 'ifwire.len()>16*1024{returnErr(invalid());}', 'exact_fields(output,&wire)?;')
    owner_operation(sdk, 'updates/calls::withdraw', 'visibility.observe(updates);visibility.share_changes(updates);',
                    'pos.withdraw_calls(db,scopes.into_iter().collect(),||{caller.check_owner_read(Some(id)).is_ok()})')
    owner_operation(sdk, reader, 'letscope=ChatScope::capture(self,owner,LIST_CALL_HISTORY)?;',
                    'letaccount=self.local_collection_account(owner)?.ok_or(TinkleError::SecureStore)?;',
                    '.preference_epoch(&socket).map(|(key,_)|(key,socket.call_visibility.list_epoch()))',
                    'cache.db.local_call_lists(cache.principal,&deployment,&expected,before.map(|v|v.0),revision,)',
                    'ifscope.check(self)?!=source||before!=lease()||self.local_collection_account(owner)?.as_ref()!=Some(&account)'
                    '{returnErr(closed());}Ok(snapshot)', forbidden=('.call_raw(', '.update_rpc(', '.list_active_calls(', '.list_call_history('))
    owner_operation(sdk, 'sending/direct::call', 'ifmethod==tinkle_sdk_schema::methods::callsservice::DELETE_CALL_HISTORY{'
                    'caller.commit_history_deletion(&bytes).await?;}')
    owner_operation(sdk, 'updates/calls/lists::commit_history_deletion', 'letdeleted=references(reply.deleted)?;',
                    'letunavailable=references(reply.unavailable)?;', 'scope.partition(db,&deleted,&unavailable,current)?;')
    storage = (sdk.parent / 'tinkle-sdk-storage/src/call_lists.rs').read_text()
    check_function(storage, 'partition', 'for&(group,id)indeleted{tx.execute("INSERTINTOcall_removed_v1',
                   'for&(group,id)indeleted.iter().chain(unavailable){removed+=tx.execute("DELETEFROMcall_history_v1',
                   '"UPDATEcall_lists_v1SEThistory_epoch=history_epoch+1,history_count=min(1000,history_count+history_extra-?1)', sync=True)
    require('pub(crate)modfloors;pubmodgroups;modrows;#[cfg(test)]modtests;' in compact(flow_source(storage)), 'missing call list storage tests')
    check_function(storage, 'identify', 'letdatabase=Storage::authored_database_id(tx)?;letincarnation=Storage::cache_incarnation(tx,p)?;',
                   'params![p,d,account,database,cache,p,d,account]', sync=True)
    check_function(storage, 'write', 'ifactual.incarnation!=self.incarnation||actual.database!=self.database',
                   'apply(&tx,&actual,state)?;if!current(){returnErr(CacheScopeChanged);}tx.commit()?;', sync=True)
    check_function(storage, 'commit_observed', 'ifhistory.is_some()&&actual.history_epoch!=self.history_epoch'
                   '||active.is_some()&&actual.active_epoch!=self.active_epoch{returnErr(CacheScopeChanged);}',
                   'self.replace_history(tx,&state,rows)?;', 'floors::observe_list(tx,self.keys(),rows,facts)?;'
                   'self.replace_active(tx,&state,session,rows)?;', 'floors::ended(tx,self.keys(),rows.iter().filter(|r|!r.group).map(|r|r.id)', sync=True)
    lists = sdk.parent / 'tinkle-sdk-storage/src/call_lists'
    revisions = call_list_revision_evidence(sdk)
    check_function((lists / 'rows.rs').read_text(), 'replace_history', '"SELECTEXISTS(SELECT1FROMcall_removed_v1'
                   'WHEREprincipal=?ANDdeployment=?ANDgrouped=?ANDid=?)"', 'if!removed.query_row(params![p,d,r.group,r.id],', sync=True)
    check_function(storage, 'local_call_lists', 'expire(&tx,principal)?;ifchat_queries::observation_revision(&tx,principal)?!=revision',
                   'WHEREprincipal=?ANDdeployment=?ANDpending=1)",(principal,deployment),|r|r.get::<_,bool>(0),)?{returnOk(result);}',
                   'result.history=scope.history(&tx,state.history_count)?;ifsession.is_some()&&session.map(u128::to_be_bytes)==state.session'
                   '{result.active=scope.active(&tx,state.active_count)?;}', sync=True)
    owner_operation(sdk, 'session::preference_epoch', 'owner.active_on(generation).then_some((owner.preference_epoch,owner.demand))', sync=True)
    check_function(flow_source((sdk / 'src/session.rs').read_text()).partition('impl Reducer {')[2], 'active_on',
                   'self.matches(generation)&&self.state.status.authorization==SessionAuthorization::Active'
                   '&&generation.returning&&generation.open.load(Ordering::SeqCst)&&!generation.retiring.load(Ordering::SeqCst)', sync=True)
    owner_operation(sdk, 'session::apply', 'ifprevious.status.authorization==SessionAuthorization::Active'
                    '&&(self.state.status.authorization!=SessionAuthorization::Active||self.preference_epoch!=prior_session)'
                    '{ifletSome(retired)=prior{retired.retire_displays(prior_session);}}', sync=True)
    owner_operation(sdk, 'liveness::bind_display', 'self.display_runtime.get_or_init(tokio::runtime::Handle::current);', sync=True)
    owner_operation(sdk, 'liveness::retire_displays', 'letdb=profile.db.clone();letprincipal=format!("user:{}",profile.owner);'
                    'runtime.spawn_blocking(move||{let_=db.retire_call_session(&principal,session);'
                    'let_=db.retire_daily_session(&principal,session);let_=db.retire_billing_session(&principal,session);'
                    'let_=db.retire_community_session(&principal,session);});', sync=True)
    owner_operation(sdk, 'call_updates::observe', 'ifc.call_id>0&&c.revision>0{self.refresh_lists();'
                    'ifmatches!(c.state,Some(p::call::State::Ended(_))){'
                    'self.invalidate(|w|matches!(w.scope,Scope::DirectEndpoint(id,_)|Scope::Media(Kind::CallId(id),..)ifid==c.call_id));}}',
                    'Scope::Media(Kind::CallId(id),generation,_)|Scope::DirectEndpoint(id,generation)ifv.call_id==id&&v.generation>generation',
                    'Some(Change::CallHistoryChanged(_))=>{self.refresh_lists();self.invalidate(|w|matches!(w.scope,Scope::History))}',
                    'Some(Change::CallPresentationChanged(v))ifv.revision>0=>{ifmatches!(v.call.and_then(|c|c.kind),'
                    'Some(Kind::CallId(1..))){self.refresh_lists();}', sync=True)
    for name, action in [('list_available', '!flag.load(Ordering::Acquire)'), ('unavailable', 'flag.store(true,Ordering::Release);')]:
        owner_operation(sdk, 'call_updates::' + name, 'letflag=ifhistory{&self.history_unavailable}else{&self.active_unavailable};'
                        + action, sync=True)
    check_function(storage, 'retire_call_session', 'WHEREprincipal=?ANDsession=?",params![principal,session.to_be_bytes()]', sync=True)
    store = '../tinkle-sdk-storage/src/call_lists/tests.rs::'
    reopened = test_anchor(sdk, store + 'confirmed_removals_win_across_reopen_and_equal_millis_keep_wire_order', calls=(
        'command.remove(&db, &[(false, 1)], || true)', 'drop(db); let db = open()', 'assert_eq!(after.active, None)',
        'assert_eq!(read(&db, Some(1)).active, None)', 'assert_eq!(read(&db, Some(SESSION)).active, saved.active)',
        'assert!(old.commit(&db, Some(&rows), None, || true).is_err())'))
    reset = test_anchor(sdk, store + 'recipient_negatives_and_reset_hide_lists_even_when_a_page_fails', calls=(
        '.withdraw_calls(&db, vec![hint], || true)', 'assert_eq!(got.history.is_none(), hint == Scope::History)',
        'assert_eq!(got.active.is_none(), hint == Scope::Direct(1))', 'assert_eq!((pending.history, pending.active), (None, None))',
        'assert!(done.history.is_some() && done.active.is_some())'))

    prefix = 'src/updates/configuration_tests/call_lists.rs::'
    parent = (sdk / 'src/updates/configuration_tests.rs').read_text()
    require('#[path="configuration_tests/call_lists.rs"]modcall_lists;' in compact(flow_source(parent)), 'missing call list harness')
    check_function(parent, 'answer', 'self.reads.push(r.method.clone());', 'self.calls.as_mut().and_then(|catalog|catalog.answer(r))', sync=True)
    fixture = (sdk / 'src/updates/configuration_tests/call_lists.rs').read_text()
    check_function(fixture, 'open', 'Fixture::with_plan(', 'calls:Some(Catalog{repeat,..Default::default()})')
    check_function(fixture, 'answer', 'rpc::LIST_CALL_HISTORY=>{letr=p::ListCallHistoryRequest::decode(bytes).unwrap();',
                   'assert_eq!(r.page_size,Some(100));', 'Some("held-history")=>true', 'letgroup=tail&&!self.repeat;',
                   'rpc::LIST_ACTIVE_CALLS=>{assert!(bytes.is_empty());', 'call_id:i64::MAX,caller_id:73,callee_id:42,', sync=True)
    success = prefix + 'protected_call_lists_reopen_without_connection_effects_or_resurrecting_a_deletion'
    check_function(fixture, success.split('::')[1], 'assert_eq!(initial.revision,first.revision);',
                   'assert_eq!((past[0].id,past[1].id),(17,17));', 'assert!(!past[0].group&&past[1].group);',
                   'assert_eq!(past[0].event,"missed");', 'assert_eq!((active[0].id,active[0].peer_id),(i64::MAX,73));',
                   'assert!(active[0].video&&active[0].incoming&&active[0].relay_supported);',
                   'assert_eq!(methods(),[rpc::LIST_CALL_HISTORY,rpc::LIST_CALL_HISTORY,rpc::LIST_ACTIVE_CALLS,rpc::LIST_GROUP_CALL_INVITATIONS]);',
                   'assert_eq!(removed.deleted,vec![reference(false)]);',
                   'assert!(methods().iter().all(|s|matches!(s.as_str(),rpc::LIST_CALL_HISTORY|rpc::LIST_ACTIVE_CALLS|rpc::DELETE_CALL_HISTORY|rpc::LIST_GROUP_CALL_INVITATIONS)));',
                   'assert_eq!(remaining,[past[1].clone()]);', 'f.stop().await;letf=open(path,false).await;',
                   'assert_eq!(f.client.local_call_lists().await.unwrap().history,Some(remaining));',
                   'assert!(!f.plan.lock().unwrap().calls.as_ref().unwrap().deleted);')
    failure = test_anchor(sdk, prefix + 'duplicate_across_history_pages_does_not_commit_a_prefix_or_drive_an_endpoint',
                          calls=('Status::Failed', 'lists.history.is_none()', 'lists.active.is_none()', 'rpc::LIST_ACTIVE_CALLS',
                                 'f.client.request_sync(42)', 'assert!(f.client.local_call_lists().await.unwrap().history.is_none())'))
    check_function(fixture, failure.split('::')[1], 'assert!(!plan.reads.iter().any(|s|s==rpc::LIST_ACTIVE_CALLS));',
                   'plan.calls.as_mut().unwrap().repeat=false;plan.hold_account=Some(rpc::LIST_ACTIVE_CALLS);',
                   'assert_eq!(req.method,rpc::LIST_ACTIVE_CALLS);')
    optional = test_anchor(sdk, prefix + 'unsupported_active_reader_preserves_ordinary_history_without_repeated_probes',
                           calls=('Fixture::with_plan(', 'ordinary: true', 'code: crate::ErrorCode::Unimplemented as i32',
                                  'f.client.request_sync(42)', 'x.active.is_none() && x.history.is_some_and(|v| v.len() == 2)',
                                  '.filter(|s| s.as_str() == rpc::LIST_ACTIVE_CALLS) .count(), 1',
                                  'assert!(plan.polls.is_empty() && plan.cuts == 0)'))
    retired = test_anchor(sdk, prefix + 'presentation_refresh_and_disconnect_retire_only_the_original_active_lease',
                          calls=('Change::CallPresentationChanged(', 'assert!(g.call_visibility.lists_pending())',
                                 'assert_eq!(old.active.as_ref().unwrap().len(), 1)', 'f.client.session_state.network(g.clone(), false)',
                                 'assert!(next.revision > first.revision)', 'assert!(hidden.active.is_none())',
                                 'assert_eq!(hidden.history, old.history)'))
    denied = test_anchor(sdk, prefix + 'active_only_denial_does_not_delete_terminal_history',
                         '"SELECT history_count=2 AND active_count IS NULL AND session IS NULL FROM call_lists_v1"',
                         'assert_eq!(f.progress(), (b"cut".to_vec(), 0, false))', calls=(
                         'assert_eq!(lists.history.unwrap().len(), 2)', 'assert_eq!(lists.active.unwrap().len(), 1)',
                         'assert_eq!(req.method, rpc::LIST_ACTIVE_CALLS)', 'code: crate::ErrorCode::PermissionDenied as i32',
                         'f.client.session_state.denied()', 'assert!(f.client.local_call_lists().await.is_err())'))
    for method in ('ListActiveCalls', 'ListCallHistory'):
        key = 'Calls/' + method
        record(key, worker, success, 'Status::CaughtUp', trigger='open(', calls=('f.client.local_call_lists()',
               'rpc::' + snake(method).upper(), 'f .client .calls() .delete_call_history('))
        rows[key].update(application='focused', application_owner=reader, application_test=success,
                         application_scope='owner-call-lists', repair_owner=worker)
        rows[key]['supporting_tests'].extend([failure, optional, retired, reopened, reset, *revisions])
    rows['Calls/ListActiveCalls']['supporting_tests'].append(denied)
    extended = test_anchor(sdk, prefix + 'recents_page_past_a_thousand_and_keep_all_live_candidates',
                           calls=('f.client.local_call_page(22)', '(50, 50, 1)', '[2000, 2002]',
                                  'assert_eq!(f.plan.lock().unwrap().reads, before)'))
    for method in ('ListActiveCalls', 'ListCallHistory'):
        rows['Calls/' + method]['supporting_tests'].append(extended)
    feedback = prefix + 'private_feedback_requires_visible_history_and_a_single_measured_opt_in'
    owner_operation(sdk, 'call_history::remove_call_entry', 'client.visible_terminal(call).await?;',
                    '.calls().delete_call_history(', 'Ok(!reply.deleted.is_empty())')
    owner_operation(sdk, 'call_history::share_call_quality', 'if!consent{', '.quality.read(call,true)',
                    'round_trip_ms:q.round_trip_ms,packet_loss_per_mille:q.packet_loss_per_mille,jitter_ms:q.jitter_ms,')
    overlap = test_anchor(sdk, prefix + 'rejected_diagnostics_and_held_rating_cannot_undo_deletion',
                          calls=('c.share_call_quality(42, call, true)', 'assert!(submitting.await.unwrap().is_err())',
                                 'f.client.remove_call_entry(42, call)', 'assert!(rating.await.unwrap().is_err())'))
    for method, operation, wire in [('SetCallRating', 'rate_call', 'set_call_rating'),
                                    ('SubmitCallDiagnostics', 'share_call_quality', 'submit_call_diagnostics')]:
        owner = 'call_history::' + operation
        owner_operation(sdk, owner, 'client.visible_terminal(call).await?;watch.check()?;',
                        '.calls().' + wire + '(', 'client.visible_terminal(call).await?;watch.check()')
        record('Calls/' + method, owner, feedback, 'rpc::' + snake(method).upper(), app=True,
               calls=('c.rate_call(42, direct, 5).await.unwrap()', 'c.share_call_quality(42, group, true).await.unwrap()',
                      'assert!(c.share_call_quality(42, direct, false).await.is_err())',
                      'assert!(c.remove_call_entry(42, direct).await.unwrap())',
                      'assert!(c.rate_call(42, direct, 5).await.is_err())'))
        rows['Calls/' + method]['supporting_tests'] = [overlap]
    rows['Calls/DeleteCallHistory']['supporting_tests'].extend([feedback, overlap])


def boost_receipt_evidence(sdk, rows, record):
    tests = 'src/sending/boost_command_tests.rs::'
    owner = 'sending/direct::call'
    require('mod boost_command_tests;' in flow_source((sdk / 'src/sending/direct_tests.rs').read_text()),
            'missing boost command harness')
    owner_operation(sdk, 'service_catalog::invoke_with_updates',
                    'ifmethods::is_boost_snapshot(path){returncall_typed(client,path,req,30_000).await;}')
    owner_operation(sdk, owner, 'boosts::Selection::decode(method,&payload)?', 'Some(selection.bind(caller)?)',
                    'boost_fence.as_mut().ok_or_else(closed)?')
    module = 'sending/direct/boosts::'
    owner_operation(sdk, module + 'decode', 'Assignment::Release(())', 'Assignment::Target(t))ifvalid_room(&t)',
                    'req.expected_revision==0', sync=True)
    owner_operation(sdk, module + 'validate', 'mutation_response::action_receipt(rpc.path,raw,entries)',
                    'reply.accepted_revision<expected', 'current.revision<reply.accepted_revision',
                    'current.revision==reply.accepted_revision', 'current.slot.ok_or_else(invalid)?.target!=target',
                    '#[cfg(tinkle_boost_rejection)]ifletSome(rejection)=&reply.stale_first_execution',
                    'rejection.request_id!=request.request_id||rejection.expected_revision!=expected'
                    '||!mutation_response::sole_message(raw,4)',
                    'fence.expires=Some(slot.expires_at);', sync=True)
    receipt = test_anchor(sdk, tests + 'boost_receipt_distinguishes_acceptance_from_newer_inventory',
                          calls=('.apply_boosts(req.clone())', 'receipt(9, None)',
                                 'receipt(u64::MAX, None)', 'assert_eq!(output, expected)'))
    lost = test_anchor(sdk, tests + 'lost_boost_never_reissues_or_infers_an_assignment',
                       calls=('host.suspend()', 'work.await.unwrap_err().is_unknown_outcome()',
                              'sticker_command_tests::interrupted(b::APPLY_BOOSTS, request)'))
    owner_operation(sdk, 'community::change_boost_assignment', 'self.dispatch_boost(owner,revision,assignment,None)')
    owner_operation(sdk, 'community::submit_boost_assignment', 'self.dispatch_boost(owner,owner_revision,assignment,Some(retry))',
                    'None=>Assignment::Release(())', 'BoostRoom::Group(id)=>Room::ChatId(id)',
                    'BoostRoom::Channel(id)=>Room::ChannelId(id)')
    owner_operation(sdk, 'community::dispatch_boost',
                    'Attempt::prepare_boost(self,owner,revision,assignment,retry)', '.apply_boosts(r)', 'a.accept_boost(',
                    'letwriter=a.caller.background_clone()', 'AbortOnDropHandle::new(tokio::spawn(asyncmove{writer.boosts()',
                    '#[cfg(tinkle_boost_rejection)]ifletSome(rejection)=reply.stale_first_execution',
                    'a.finish().await.map_err(|error|matcherror{E::Conflict=>E::ScopeChanged,other=>other,})?;')
    test_anchor(sdk, tests + 'boost_rejection_is_exclusive_and_preserves_independent_withdrawals',
                calls=('client.call_raw(b::APPLY_BOOSTS', 'wire::scalar(1, 0)', 'rooms.saw_floor('))
    owner_operation(sdk, 'community/boosts::prepare_boost', 'db.pending_boost(p,s,inc)',
                    'letreader=caller.background_clone()', 'AbortOnDropHandle::new(tokio::spawn(asyncmove{reader.boosts()',
                    'retry.is_some_and(|expected|expected!=pending.is_some())',
                    'iforiginal!=body', '.get_my_boosts(p::GetMyBoostsRequest{})',
                    '.filter(|v|v.revision==revision)', 'before.target.map(room).transpose()?',
                    'db.begin_boost(', 'socket.boost_changes.load(Ordering::SeqCst)==epoch')
    owner_operation(sdk, 'community/boosts::accept_boost', 'db.accept_boost(', '!live.is_closed()',
                    'caller.check_owner_read(Some(self.owner)).is_ok()')
    owner_operation(sdk, 'chats/snapshots::local_boost_change', 'self.chat_snapshot(',
                    '.pending_boost(cache.principal,cache.source,cache.incarnation)', 'request.encode_to_vec()!=bytes',
                    forbidden=('.boosts()', '.call_raw(', '.submit_boost_assignment(', '.dispatch_boost('))
    check_function((sdk / 'tests/support/boost_peer.rs').read_text(), 'race',
                   'a.local_boost_change().await', 'a.submit_boost_assignment(42,change.owner_revision,change.destination,true)',
                   'assert!(repeat.payload==sent.payload)', 'e.code()==ErrorCode::Aborted',
                   'assert!(matches!(retry_original().await,Err(SendError::Conflict)))')
    release = test_anchor(sdk, 'tests/support/boost_peer.rs::explicit_release_and_reassignment_preserve_the_owner_slot',
                          calls=('client.submit_boost_assignment(42, revision, destination, false)',
                                 'client.local_boost_change()', 'assert_eq!(peer.decisions.len(), 2)'))
    cancelled = test_anchor(sdk, 'tests/support/boost_peer.rs::dropping_a_boost_waiter_cannot_start_or_settle_a_move_from_a_late_reply',
                            calls=('drop(preparing)', 'drop(sending)', 'late.send(peer.apply(&sent))',
                                   'journal(&path, &original, 1, 0)'))
    owner_operation(sdk, 'cloud::run_cloud_pass', 'boosts.turn(self,&pass).await?')
    owner_operation(sdk, 'boost_repair::repair', '.get_boost_status(request)', 'work.finish_observed(',
                    'socket.boost_changes.load(Ordering::SeqCst)==before', forbidden=('.apply_boosts(',))
    managed = test_anchor(sdk, 'tests/support/community.rs::lost_move_keeps_exact_intent_despite_matching_inventory_conflict_and_expiry',
                          'boost_origin_v1', 'boost_repair_v1', calls=('assert!(pending() == original)',))
    repair = test_anchor(sdk, 'src/cloud.rs::boost_move_reopens_into_foreground_reads_only',
                         'boosts::GET_BOOST_STATUS', 'Status::CaughtUp', calls=('reader.cloud_pass(',))
    rows['Boosts/ApplyBoosts'].update(response_handling='boost-receipt', response_owner=owner, response_test=receipt,
                                      supporting_tests=[lost, managed, repair, release, cancelled])
    check_function((sdk.parent / 'tinkle-sdk-schema/src/methods.rs').read_text(), 'is_boost_snapshot',
                   'APPLY_BOOSTS', 'GET_MY_BOOSTS', 'GET_BOOST_STATUS', 'GET_BOOST_CONFIGURATION',
                   'LIST_BOOSTS', 'GET_USER_BOOSTS', sync=True)
    owner_operation(sdk, module + 'decode', 'req.page_size>100', 'req.user_id<=0', sync=True)
    owner_operation(sdk, module + 'validate', '!(1..=5).contains(&reply.extra_shared_pins)',
                    'ifreply.revision==0{', 'page.revision==0', 'page.user_ids.len()>limitasusize',
                    'pair[0]>=pair[1]', 'page.next_page_token==req.page_token', sync=True)
    held = test_anchor(sdk, tests + 'boost_assignment_fences_a_pending_contributor_page',
                       'b::LIST_BOOSTS', 'b::APPLY_BOOSTS', 'Err(TinkleError::Sync(_))')
    owner_operation(sdk, 'self_profile/local::profile_hint', 'Change::ChatMemberPermissionsChanged(_)',
                    'Change::ConversationAccessChanged(_)', 'self.boost_changes.fetch_add(', sync=True)
    withdrawal = test_anchor(sdk, tests + 'boost_contributor_reads_stop_on_access_changes_without_boost_hints',
                             'Change::ChatMemberPermissionsChanged', 'Change::ConversationAccessChanged',
                             'Err(TinkleError::Sync(_))', calls=('.profile_hint(',))
    for method, fixture, marker in (
        ('GetBoostConfiguration', 'boost_configuration_checks_the_non_stacking_allowance', '[0, 1, 5, 6]'),
        ('ListBoosts', 'boost_contributor_pages_require_order_bounds_and_progress', 'vec![8, 7]'),
        ('GetUserBoosts', 'boost_lookup_distinguishes_negative_from_denial_and_malformed_data', 'crate::ErrorCode::NotFound'),
    ):
        key = 'Boosts/' + method
        ident = 'b::' + snake(method).upper()
        owner_operation(sdk, module + 'decode', ident, sync=True)
        record(key, owner, tests + fixture, ident, marker, 'Err(TinkleError::Codec(_))',
               trigger='.' + snake(method) + '(', calls=('assert_eq!(result.unwrap(), reply)',), app=True)
        rows[key]['application_scope'] = 'boost-snapshot'
    rows['Boosts/ListBoosts']['supporting_tests'] = [held]
    rows['Boosts/GetUserBoosts']['supporting_tests'] = [withdrawal]
    contributors = 'chats/boost_status/contributors::'
    owner_operation(sdk, contributors + 'local_boost_contributors', '.chat_snapshot(', '.local_contributors(',
                    forbidden=('.boosts()', '.call_raw(', '.request_management('))
    owner_operation(sdk, contributors + 'request_boost_contributors', '.request_management(channel,ContributorRequest::Page(')
    owner_operation(sdk, contributors + 'request_boost_lookup', '.request_management(channel,ContributorRequest::Lookup(')
    owner_operation(sdk, contributors + 'request_management', 'db.contributor_read(', 'page_size:25',
                    'page_token:proof.next_token()', '.list_boosts(', '.get_user_boosts(', 'proof.commit(',
                    forbidden=('.apply_boosts(', '.call_raw('))
    windows = 'src/chats/activity/send_tests/contributors.rs::'
    rows['Boosts/ListBoosts']['supporting_tests'].append(test_anchor(
        sdk, windows + 'socket_permission_hint_withdraws_before_a_held_reply_and_spares_the_other_room',
        'ChatMemberPermissionsChanged', calls=('list(TOKEN)', 'unknown(&chat.local_boost_contributors(false)',
                                                'other.local_boost_contributors(false)')))
    rows['Boosts/ListBoosts']['supporting_tests'].append(test_anchor(
        sdk, windows + 'explicit_pages_use_the_exact_token_and_retire_the_previous_basis',
        'LIST_BOOSTS', 'list(TOKEN)', calls=('chat.request_boost_contributors(false, first.page_basis)',
                                            'chat.local_boost_contributors(false)')))
    rows['Boosts/GetUserBoosts']['supporting_tests'].append(test_anchor(
        sdk, windows + 'management_denial_fences_a_held_local_read_but_preserves_room_status',
        'GET_USER_BOOSTS', 'ErrorCode::NotFound', calls=('chat.request_boost_lookup(false, 101)',
                                                        'chat.local_boost_contributors(false)')))
    owner_operation(sdk, 'cloud_config::cloud_loop', 'self.refresh_boost_policy(generation,proof,deadline)')
    owner_operation(sdk, 'cloud_config::refresh_boost_policy', '.get_boost_configuration(Default::default())',
                    'proof.commit_boost_policy(', 'g.cloud.fresh(proof.revision())', '!live.is_closed()')
    owner_operation(sdk, 'chats/snapshots::local_boost_policy', 'self.chat_snapshot(',
                    '.local_boost_allowance(cache.principal,cache.source)', forbidden=('.boosts()', '.call_raw('))
    policy = test_anchor(sdk, 'tests/support/cloud_config.rs::boost_policy_is_observed_after_commit_and_reopens_without_retrieval',
                         'methods::boostsservice::GET_BOOST_CONFIGURATION', 'assert!(policies.is_empty())',
                         calls=('client.start_foreground_sync()', 'client.subscribe_chat_revisions(42)',
                                'observed(Some(2))', 'observed(None)', 'offline.local_boost_policy()'))
    rows['Boosts/GetBoostConfiguration'].update(repair_owner='cloud_config::refresh_boost_policy',
                                               supporting_tests=[policy])
    for method in ('GetMyBoosts', 'GetBoostStatus'):
        key = 'Boosts/' + method
        ident = snake(method).upper()
        owner_operation(sdk, module + 'decode', 'b::' + ident, sync=True)
        record(key, owner, tests + 'boost_move_retires_held_inventory_and_rooms_are_authorized_separately',
               'b::' + ident, 'Err(TinkleError::Sync(_))', 'crate::ErrorCode::NotFound',
               trigger='.' + snake(method) + '(', calls=('assert_eq!(read.await.unwrap(), status)',), app=True)
        rows[key]['application_scope'] = 'boost-snapshot'

    owner_operation(sdk, 'boost_inventory::inventory_loop', 'self.refresh_inventory(')
    owner_operation(sdk, 'boost_inventory::refresh_inventory', '.get_my_entitlements(Default::default())',
                    '.get_my_boosts(Default::default())', 'proof.commit(', '!live.is_closed()')
    owner_operation(sdk, 'chats/snapshots::local_boost_inventory', 'self.chat_snapshot(',
                    '.local_boost_inventory(cache.principal,cache.source)', forbidden=('.boosts()', '.call_raw('))
    inventory = test_anchor(sdk, 'tests/support/cloud_config.rs::boost_inventory_follows_owner_hints_and_expires_offline',
                            'methods::boostsservice::GET_MY_BOOSTS', 'assert!(requests.is_empty())',
                            calls=('client.start_foreground_sync()', 'client.subscribe_chat_revisions(42)',
                                   'observe(Unknown)', 'offline.local_boost_inventory()'))
    capture = (sdk.parent / 'tinkle-sdk-storage/src/community/boosts/inventory.rs').read_text()
    check_function(capture, 'boost_inventory_read',
                   'self.observe_boosts(principal,Some(source),|tx|{Ok(InventoryRead{',
                   'generation:generation(tx,principal,source)?', sync=True)
    expiry = test_anchor(sdk, '../tinkle-sdk-storage/src/community/boosts/inventory/tests.rs::'
                         'post_expiry_refresh_survives_a_concurrent_display_observation',
                         'UPDATE boost_inventory_v1 SET expires=? WHERE principal=? AND source=?',
                         calls=('let stale = capture(&db)', 'let fresh = capture(&db)', 'assert_eq!(local(&observer), None)',
                                'stale.observe_coverage(&db, 3, None)', 'fresh .observe_coverage(&db, 3, None)',
                                'assert_eq!(local(&observer), Some(pair(8, 3, None)))'))
    rows['Boosts/GetMyBoosts'].update(repair_owner='boost_inventory::refresh_inventory',
                                    supporting_tests=[inventory, expiry])
    owner_operation(sdk, 'chats/boost_status::boost_status_loop', 'self.refresh_boost_status(')
    owner_operation(sdk, 'chats/boost_status::refresh_boost_status', '.get_boost_status(request)',
                    'proof.commit(', '!live.is_closed()', 'socket.boost_changes.load(SeqCst)==epoch')
    owner_operation(sdk, 'chats/boost_status::local_boost_status', '.chat_snapshot(',
                    '.local_boost_status(', forbidden=('.boosts()', '.call_raw('))
    status = test_anchor(sdk, 'src/updates/activity_tests.rs::boost_status_follows_authorized_room_reads_and_never_reopens_an_old_grant',
                         'Room::ChannelId(8)', 'Room::ChatId(7)', 'assert!(reopened.calls.is_empty())',
                         calls=('f.client.start_foreground_sync()', 'group.local_boost_status(false)',
                                'next_boost_status(', 'observed(&group, false, None)'))
    rows['Boosts/GetBoostStatus'].update(repair_owner='chats/boost_status::refresh_boost_status',
                                       supporting_tests=[status])


def bot_setting_evidence(sdk, rows, record):
    owner = 'sending/direct::call'
    module = 'sending/direct/bots::'
    tests = 'src/sending/bot_command_tests.rs::'
    require('mod bot_command_tests;' in flow_source((sdk / 'src/sending/direct_tests.rs').read_text()),
            'missing bot settings harness')
    owner_operation(sdk, 'service_catalog::invoke_with_updates',
                    'ifmethods::is_bot_setting(path)||crate::publications::owns(path)||methods::is_social_edit(path){returncall_typed(client,path,req,30_000).await;}')
    owner_operation(sdk, owner, 'bots::Selection::decode(method,&payload)?', 'Some(selection.bind(caller)?)',
                    'selection.validate(command,caller,&raw,&mutentries)', 'fence.check()?;')
    owner_operation(sdk, module + 'validate', 'mutation_response::action_receipt(rpc.path,raw,entries)',
                    'mutation_response::exact_fields(rpc.output_type,raw)?', 'acknowledgment(rpc.path,&wire)',
                    'rooms::repair_body_hints(entries,matches!(receipt,Ok((true,_))))', sync=True)
    owner_operation(sdk, 'client::message_read_scope', 'channel_progress.expected_owner=Some(caller.check_owner_read(None)?);')
    schema = (sdk.parent / 'tinkle-sdk-schema/src/methods.rs').read_text()
    fixture = (sdk / 'src/sending/bot_command_tests.rs').read_text()
    receipt = tests + 'bot_receipts_bind_original_wire_and_never_echo_private_siblings'
    read = tests + 'bot_reads_preserve_exact_selectors_order_and_unknown_scopes'
    withdrawal = test_anchor(sdk, tests + 'bot_refusal_loss_and_cancellation_never_replay_or_undo_withdrawal',
                             calls=('for (method, request) in commands()', 'host.suspend()', 'error.is_unknown_outcome()',
                                    'assert!(calls.is_empty())', 'sticker_command_tests::interrupted(method, request)'))
    test_anchor(sdk, tests + 'consent_ack_is_not_a_grant_and_fences_an_older_read',
                calls=('client.call_raw(b::ALLOW_MESSAGES_FROM', 'Err(TinkleError::Sync(_))'))
    test_anchor(sdk, tests + 'block_without_bot_hints_invalidates_a_held_permission_read',
                calls=('client.block_user(42, BOT)', 'Err(TinkleError::Sync(_))', 'assert!(calls.is_empty())'))
    owner_operation(sdk, 'updates/bots_tests::write_consent', 'bots.allow_messages_from(grant)',
                    '.request(rpc::ALLOW_MESSAGES_FROM,grant)', 'assert!(ack.unwrap().success)')
    test_anchor(sdk, 'src/updates/bots_tests.rs::consent_write_retires_held_recipient_read_without_advancing_or_granting',
                calls=('write_consent(&client, &mut server).await', 'assert!(step.is_err())', 'consent(&mut server, false)'))
    for method in ('SetCommands', 'ClearCommands', 'SetLaunchTarget', 'SetRequestedGroupScopes',
                   'SetRequestedBroadcastScopes', 'UpdateBotProfile', 'SetUsernameActive', 'SetUsernameOrder',
                   'AllowMessagesFrom', 'GetCommands', 'GetLaunchTarget', 'GetBotProfile', 'ListOwnedBots', 'CanMessageMe'):
        key = 'Bots/' + method
        ident = snake(method).upper()
        marker = ident + ', ' + snake(method) + ','
        check_function(schema, 'is_bot_setting', ident, sync=True)
        owner_operation(sdk, module + 'decode', 'rpc::' + ident, sync=True)
        if rows[key]['response_updates']:
            check_function(fixture, 'commands', 'b::' + ident, sync=True)
            owner_operation(sdk, module + 'acknowledgment', 'rpc::' + ident, sync=True)
            record(key, owner, receipt, marker, 'reply.success && reply.updates.is_empty()',
                   trigger='client.bots().$call(request)', calls=('assert_eq!(result, [8, 1])',))
            rows[key].update(response_handling='bot-receipt', response_owner=owner, response_test=receipt,
                             application='focused', application_scope='bot-withdrawal', application_owner=owner,
                             application_test=withdrawal)
        else:
            owner_operation(sdk, module + 'validate', 'rpc::' + ident, sync=True)
            record(key, owner, read, marker, 'Err(TinkleError::Codec(_))', app=True,
                   trigger='client.bots().$call(request)', calls=('assert_eq!(result, expected)',))
            rows[key]['application_scope'] = 'human-bot-readback'


STICKER_COMMANDS = {
    'InstallPack': 'installStickerPack', 'UninstallPack': 'uninstallStickerPack', 'ReorderPacks': 'reorderStickerPacks',
    'ToggleFavoriteSticker': 'setStickerFavorite', 'ClearRecentStickers': 'clearRecentStickers',
    'CreatePack': 'createStickerPack', 'UpdatePack': 'renameStickerPack', 'DeletePack': 'deleteStickerPack',
    'AddPackAsset': 'addStickerToPack', 'RemovePackAsset': 'removeStickerFromPack',
    'ReorderPackAssets': 'reorderPackStickers', 'PublishPack': 'publishStickerPack',
    'UnpublishPack': 'unpublishStickerPack', 'DeleteStickerAsset': 'deleteStickerAsset',
}


def sticker_command_evidence(sdk, rows, record):
    owner = 'sending/direct::call'
    module = 'sending/direct/stickers::'
    tests = 'src/sending/sticker_command_tests.rs::'
    fixture = (sdk / 'src/sending/sticker_command_tests.rs').read_text()
    require('mod sticker_command_tests;' in flow_source((sdk / 'src/sending/direct_tests.rs').read_text()),
            'missing sticker command harness')
    owner_operation(sdk, owner, 'stickers::Command::decode(method,&payload)?',
                    'command.validate(method,&principal,generation,&raw,&mutentries)',
                    'Some(stickers::Repair{', 'repair.armed=decision.is_err();')
    commands = 'src/updates/stickers_tests/commands.rs::'
    test_anchor(sdk, commands + 'displayed_order_refuses_partial_duplicate_stale_and_overlapping_writes',
                calls=('client.reorder_sticker_packs(revision, vec![18, 17])', 'rpc::REORDER_PACKS',
                       'assert_eq!(before, client.local_sticker_library().await.unwrap())'))
    test_anchor(sdk, commands + 'interrupted_create_marks_the_catalog_for_reads_not_replay',
                calls=('client.create_sticker_pack(', 'drop(attempt)', 'generation.sticker_catalog.load(Ordering::SeqCst)'))
    test_anchor(sdk, commands + 'catalog_intents_send_only_the_displayed_values_once',
                calls=('client.publish_sticker_pack(9, 8)', 'client.delete_sticker_asset(6, u64::MAX)',
                       'client.reorder_pack_stickers(', 'client.set_sticker_favorite(6, false)'))
    owner_operation(sdk, module + 'validate', 'mutation_response::action_receipt(method,raw,entries)',
                    'rooms::repair_body_hints(entries,accepted)', sync=True)
    owner_operation(sdk, module + 'check_pack', 'valid_pack(pack,owner)',
                    'v.id==r.asset_id&&v.asset_version==r.asset_version',
                    '.eq(r.asset_ids.iter().copied())', sync=True)
    anchor = tests + 'typed_and_raw_sticker_receipts_isolate_private_hints_and_preserve_the_command'
    withdrawal = tests + 'canceled_sticker_waiter_leaves_only_the_original_withdrawal_after_reopen'
    _, matrix = fixture_body(sdk, withdrawal)
    require('for(method,request)incommands(){tokio::time::timeout(WAIT,interrupted(method,request)).await.unwrap();}'
            in compact(matrix), 'sticker withdrawal matrix must execute every command')
    check_function(fixture, 'interrupted', 'token.cancel();', 'assert!(db.get_chat(OWNER,9).unwrap().is_none());',
                   'assert_eq!(db.load_journal(OWNER,ROOM).unwrap(),Some(21));')
    test_anchor(sdk, tests + 'sticker_commands_preserve_refusal_or_unknown_loss_without_replay',
                calls=('for (method, request) in commands()', 'host.suspend()', 'error.is_unknown_outcome()',
                       'assert!(calls.is_empty())'))
    for method in ('InstallPack', 'UninstallPack', 'ReorderPacks', 'SaveRecentSticker', 'ClearRecentStickers',
                   'ToggleFavoriteSticker', 'DeleteStickerAsset', 'CreatePack', 'UpdatePack', 'DeletePack',
                   'AddPackAsset', 'RemovePackAsset', 'ReorderPackAssets', 'PublishPack', 'UnpublishPack'):
        key = 'Stickers/' + method
        ident = snake(method).upper()
        for name in ('owns', 'decode', 'check'):
            owner_operation(sdk, module + name, 's::' + ident, sync=True)
        check_function(fixture, 'commands', 's::' + ident, sync=True)
        if method == 'SaveRecentSticker':
            # The existing managed send fixture owns execution of this RPC.
            test_anchor(sdk, anchor, 'SAVE_RECENT_STICKER, save_recent_sticker,',
                        calls=('client.stickers().$call(request)', 'receipt.repeat(2)'))
        else:
            owner_operation(sdk, 'chats/sticker_commands::' + snake(STICKER_COMMANDS[method]),
                            'Attempt::new(self).await?', '.submit(', '.stickers().' + snake(method) + '(')
            record(key, owner, anchor, ident + ', ' + snake(method) + ',', 'receipt.repeat(2)',
                   trigger='client.stickers().$call(request)', calls=('assert_eq!(mgr.action_hint_revision(), before + 1)',))
        rows[key].update(response_handling='sticker-receipt', response_owner=owner, response_test=anchor,
                         application='focused', application_scope='sticker-withdrawal', application_owner=owner,
                         application_test=withdrawal)
    require('mod asset_change;' in flow_source((sdk / 'tests/domain_actions.rs').read_text()),
            'missing asset recovery fixture')
    actions = 'tests/domain_actions/asset_change.rs::'
    recovery = test_anchor(sdk, actions + 'lost_asset_submit_and_cancel_reopen_only_by_the_original_selector',
                           calls=('case.query == s::GET_ASSET_CHANGE', 's::CANCEL_ASSET_CHANGE',
                                  'host.close().await', 'assert!(pending.await.is_err())',
                                  '.call_raw(case.query, case.selector.clone(), 3000)', 'assert_eq!(status, expected)'))
    test_anchor(sdk, actions + 'sticker_asset_uuid_survives_discard_and_cannot_move_between_methods',
                calls=('one.enqueue_create_asset(', 'two.enqueue_update_asset(', 'one.discard(job.job_id)',
                       'Err(SendError::Conflict)', 's::CANCEL_ASSET_CHANGE'))
    owner_operation(sdk, 'actions::direct_asset_attempt', 'Self::persist_action_scoped(',
                    'job.state!=OutgoingState::ActionPrepared', 'self.run_action::<$ty>(')
    owner_operation(sdk, 'actions::direct_asset_status', 'iforiginal!=asset{', 'self.cancel_asset_change(',
                    'self.get_asset_change(')
    owner_operation(sdk, 'action_api::asset_call', 'validate_action_selector(method,&payload)',
                    '.direct_asset_attempt(method,payload,token.clone())', 'caller.check_owner_read(Some(owner))?')
    for method in ('CreateStickerAsset', 'UpdateStickerAsset', 'CancelAssetChange', 'GetAssetChange'):
        row = rows['Stickers/' + method]
        require(row['execution'] == 'focused' and row['application'] == 'open', method)
        row.update(application='focused', application_scope='asset-change-receipt',
                   application_owner='actions::commit_photo_action', application_test=recovery)


def schedule_evidence(sdk, rows, record):
    owner = 'sending/direct::call'
    owner_operation(sdk, owner, 'scheduled::Selection::decode(method,&payload)?',
                    'scheduled::retained(caller,&principal,target,&fence).await?',
                    'selection.validate(&principal,&manifests,raw,&mutentries)')
    owner_operation(sdk, 'sending/direct/scheduled::validate', 'self.groups(&jobs)?;',
                    'terminal.replace(job.state).is_some_and(|old|old!=job.state)',
                    'manifest.check(&jobs,self.cancel)?;', 'snapshot(principal,job,body)?;', sync=True)
    fixture = 'src/sending/scheduled_tests.rs::'
    require('mod scheduled_tests;' in (sdk / 'src/sending/direct_tests.rs').read_text(), 'missing schedule harness')
    test_anchor(sdk, fixture + 'withheld_authored_schedule_allows_exact_non_delivery_readback_without_replay',
                calls=('AuthoredSendState::AcceptedWithheld', 'for state in [1, 2, 4, 5]',
                       'typed_cancel(&client,', 'sending.get(intent.operation_id).await.unwrap(), stored'))
    test_anchor(sdk, fixture + 'scheduled_chat_removal_withdraws_only_the_original_room_even_on_rejected_receipts',
                calls=('for valid in [false, true]', 'removed_room()', 'reopened.get_chat(OWNER, 7).unwrap().is_none()',
                       'reopened.cached_message_ids(OWNER, ROOM).unwrap(), [100]'))
    test_anchor(sdk, fixture + 'scheduled_lookup_rejects_conflicting_terminal_outcomes_only_within_one_album',
                calls=('jobs[1].album_id = Some(18)', 'jobs[2].state = other as i32',
                       'lookup(&client,', 'Err(TinkleError::Codec(_))'))
    cancel = 'Messages/CancelScheduledMessages'
    get = 'Messages/GetScheduledMessages'
    record(cancel, owner, fixture + 'cancellation_expands_once_by_first_selected_group_not_numeric_order',
           'wrong_order.rotate_right(1)', 'split.swap(1, 3)', 'good.repeat(2)',
           trigger='typed_cancel(&client,', calls=('client.call_raw_cancellable(CANCEL,',))
    record(get, owner, fixture + 'exact_signed_lookup_is_an_ordered_subset_and_never_hydrates_history',
           'for state in 1..=5', 'get(&[], &KEYS)', 'db.load_journal(OWNER, ROOM).unwrap(), None',
           trigger='lookup(&client,')
    rows[cancel].update(response_handling='schedule-receipt', response_owner=owner,
                        response_test=test_anchor(sdk, fixture + 'updates_are_not_receipts_and_independent_removals_survive_bad_results',
                                                  calls=('typed_cancel(&client,', 'Err(TinkleError::Codec(_))',
                                                         'reopened.cached_message_ids(OWNER, ROOM).unwrap().is_empty()')))
    for key, test, calls in [
        (cancel, 'lost_or_partial_cancel_recovers_by_original_ids_only_after_explicit_lookup',
         ('client.call_raw(CANCEL,', 'host.suspend()', 'lookup(&client, &mut calls, get(&ids, &[])',
          'client.sending().jobs().await.unwrap().is_empty()')),
        (get, 'retained_album_checks_order_key_and_identity_without_changing_the_job',
         ('typed_cancel(&client,', 'lookup(&client,', 'sending.get(intent.job_id).await.unwrap(), pending')),
    ]:
        rows[key].update(application='focused', application_scope='owned-schedule-selection',
                         application_owner=owner, application_test=test_anchor(sdk, fixture + test, calls=calls))


def durable_reply_evidence(sdk, rows):
    direct_cancel_evidence(sdk, rows)
    profile_operation_evidence(sdk)
    owner = 'service_catalog::route_action_reply'
    owner_operation(sdk, 'actions::looked_up',
                    'mutation_response::check_status(Self::GET,bytes)', 'self.queried(bytes,false)', sync=True)
    owner_operation(sdk, 'actions::run_action', 'letreceiving_scope=scope.with_generation(generation.clone());',
                    'letcaller=receiving_scope.caller();',
                    'ActionReply::capture_command(&receiving_scope,A::METHOD,&budget,&token).await?',
                    'reply.finish(A::METHOD,&bytes,|receipt|{letstatus=request.submitted_live(receipt,&receiving_scope)?;'
                    'validate_decision(&request,&status,false)?;Ok(status)}).await',
                    '.accept_action(&receiving_scope,job,&request,status?,A::METHOD,(token,reply_budget),)',
                    'letreply=ifdeciding_cancel{Some(ActionReply::capture_command(&receiving_scope,A::CANCEL,&budget,&token).await?,)}else{None}',
                    'reply.finish(method,&bytes,|receipt|{letstatus=request.queried(receipt,true)?;Ok(status)}).await',
                    'request.looked_up(&bytes,&receiving_scope).map(|s|(s,None))',
                    '.accept_action(&receiving_scope,job,&request,status?,method,(token.clone(),reply_budget),).await?',
                    forbidden=('finish(method,&job.response', 'finish(A::METHOD,&job.response'))
    owner_operation(sdk, 'actions/reply::capture_inner', 'scope.check_action()?', 'caller.message_update_scope()',
                    'ifid!=owner||proof.incarnation()!=scope.incarnation{returnErr(SendError::ScopeChanged);}')
    owner_operation(sdk, 'actions/reply::capture_command',
                    'p::SetProfilePhotoRequest::CANCEL|p::SendMediaRequest::CANCEL',
                    'Self::capture_inner(scope,Some(budget)).await')
    test_anchor(sdk, 'src/actions/visual_tests.rs::retained_cancel_send_withdraws_before_settlement_even_on_socket_retirement',
                calls=('sending.cancel_send(', 'drop(attempt)', 'generation.closed.cancelled().await',
                       'drop(checkpoint)', 'assert!(visible().is_empty())', 'assert_eq!(retained.payload, job.payload)'))
    owner_operation(sdk, 'actions/reply::finish', 'self.scope.check_action()?;',
                    'letstatus=mutation_response::action_receipt(method,bytes,&mutentries)'
                    '.map_err(|_|SendError::InvalidRequest).and_then(|receipt|decode_status(&receipt));',
                    'let(committed,decision)=oneshot::channel();',
                    'caller.retain_profile_reply_withdrawals(proof.0,&mutentries)?;',
                    'letvalid=decision.await.is_ok();self.deliver(entries,valid).await',
                    'letdelivery=Some(Delivery{committed,worker,reply_budget,});matchstatus{Ok(status)=>Ok((status,delivery)),'
                    'Err(error)=>Delivery::resolve(delivery,Err(error)).await,}')
    # A valid decode is not a commit. Both cancellation lanes must close the gate on conflict.
    owner_operation(sdk, 'actions/reply::resolve', 'ifletSome(Self{committed,worker,reply_budget,})=delivery{',
                    'ifresult.is_ok(){let_=committed.send(());}else{drop(committed);}',
                    'worker.await.map_err(|_|SendError::Storage)??;result')
    owner_operation(sdk, 'actions::accept_action', 'letcancel=method==A::CANCEL;',
                    'letprofile_lookup=method==p::SetProfilePhotoRequest::GET;',
                    'scope.commit_action_inner(&mutjob,profile_lookup,|job,known|{',
                     'reduce_action(job,request,&status,known,cancel)',
                    'letdelivered=Delivery::resolve(delivery,committed).await;', 'letchanged=delivered?;')
    owner_operation(sdk, 'actions::commit_action', 'self.commit_action_inner(job,false,reduce).await')
    owner_operation(sdk, 'actions::commit_photo_action',
                    'PhotoClaim::Profile(profile_receipt::exact_request(&job.payload)?.request_id,)',
                    'PhotoClaim::Chat(chat_photo::operation_id(&job.payload)?)',
                    'db.settle_photo_action(', '|other|claim.as_ref().is_none_or(|claim|claim.conflicts(other))',
                    'iflookup&&expected.state!=OutgoingState::ActionSucceeded&&matches!(decision,Some((OutgoingState::ActionSucceeded,..)))',
                    'drop(reply::GalleryRepair::arm::<p::SetProfilePhotoRequest>(&receiver,true,));')
    owner_operation(sdk, 'actions::commit_action_inner', 'letevidence=db.outgoing_action_evidence(p,source,&expected.job_id)?;',
                    'ifdb.outgoing(p,source,&expected.job_id)?.as_ref()!=Some(&expected)'
                    '{returnErr(tinkle_sdk_storage::StorageError::IntentConflict);}Ok(evidence)',
                     'letnext=match(job.method.as_str(),known.as_deref()){'
                     '(p::SendAlbumRequest::METHOD|tinkle_sdk_storage::attachment_outbox::SELECTOR_ONLY,Some(bytes),)=>'
                     'send_evidence::reduce(bytes,|status|reduce(job,Some(status)))?,(_,prior)=>reduce(job,prior)?,};',
                      'returnself.commit_photo_action(job,known,next,profile_lookup).await;',
                     'letSome((state,response,evidence))=nextelse{returnOk(false);};'
                    'self.transition_inner(job,state,response,None,Some(evidence)).await?;Ok(true)')
    owner_operation(sdk, 'actions::validate_decision', 'status.validate()?;if!request.bound(status)||(cancel&&status.state()==1)'
                    '{returnErr(SendError::InvalidRequest);}', sync=True)
    owner_operation(sdk, 'actions::reduce_action', 'validate_decision(request,status,cancel)?;',
                    'letold=request.retained_status(job,known)?;', 'reduce_status(status,old,known,A::SEND&&!cancel,A::receipt)', sync=True)
    owner_operation(sdk, 'actions::reduce_status', 'letknown=known.map(decode::<S>).transpose()?;',
                    'ifallow_older&&status.revision()<old.revision()&&old.follows(status)',
                    'if!status.follows(known){returnErr(SendError::Conflict);}evidence.remember_disclosed(known);',
                    'if!evidence.follows(old){returnErr(SendError::Conflict);}evidence.remember_disclosed(old);}',
                    'evidence.validate()?;', 'receipt(status.clone()),evidence.encode_to_vec()', sync=True)
    owner_operation(sdk, 'actions/reply::deliver', 'self.scope.check_action()?',
                    'service_catalog::route_action_reply(&caller,proof,entries,valid).await?')
    owner_operation(sdk, 'service_catalog/mutation_response::action_receipt', 'rpc.path==method',
                    'f.name()=="updates"&&f.type_name()==".tinkle.v1.Update"&&f.label==Some(3)',
                    'iftag!=updates{receipt.extend_from_slice(&start[..start.len()-wire.len()]);}',
                    'iftinkle_sdk_schema::sync::validate_update_selectors(frame).is_err(){continue;}',
                    'ifexact_fields(".tinkle.v1.Update",frame).is_err(){continue;}ifletOk(entry)=p::Update::decode(frame)',
                    'ifentry.change.is_some()&&seen.insert(entry.encode_to_vec()){entries.push(entry);}',
                    'exact_fields(output,&receipt)?;Ok(receipt)', sync=True)
    owner_operation(sdk, 'service_catalog/mutation_response::check_status', 'rpc.path==method',
                    'iftag==1{iffound{returnErr(invalid());}exact_fields(output,&start[..start.len()-wire.len()])?;found=true;}',
                    'found.then_some(()).ok_or_else(invalid)', sync=True)
    owner_operation(sdk, owner, 'check_domain(caller,generation)?;'
                    'entries.retain(|entry|crate::response_updates::valid_action_sibling(owner,entry));'
                    'if!valid{entries.retain(|entry|{!matches!(entry.change,Some(Change::MessageAdded(_)'
                    '|Change::MessageEdited(_)|Change::PollChanged(_)|Change::MessageReactionsChanged(_)))});}',
                    'letaccount=crate::preferences::reply_account_hints(caller,owner,&entries);',
                    'check_domain(caller,generation)?;caller.apply_message_updates(Some((owner,proof)),&entries,&manager).await;',
                    'tokio::join!(biased;Box::pin(account),Box::pin(messages));check_domain(caller,generation)}')
    owner_operation(sdk, 'sending/attachments::chat_attachment', 'self.attachment_at(owner,target,lane,command,None)')
    owner_operation(sdk, 'sending/attachments::attachment_at', 'id!=job.job_id||revision!=job.revision',
                    'letcancel=matches!(command,Command::Cancel);'
                    'ifjob.method==SELECTOR_ONLY{query_selector(&c,job,&keys,cancel).await?}')
    owner_operation(sdk, 'sending/attachments::query_selector', 'letidempotency_key=*keys.first().ok_or(SendError::Storage)?;',
                    'let(status,delivery)=ifcancel{'
                    'actions::ActionReply::capture_command(&scope,tinkle_sdk_schema::methods::messagesservice::CANCEL_SEND,'
                    '&budget,&crate::CancelToken::new(),).await?.cancel_send(p::CancelSendRequest{target,idempotency_key,},keys,).await?',
                    '(status,None)};letcommit=scope.commit_action(&mutjob,|job,known|{scope.check_action()?;status.validate()?;',
                    'if!actions::send_bound(&status,target,keys)||cancel&&status.state==1{returnErr(SendError::InvalidRequest);}',
                    'p::SendStatus::decode(job.response.as_slice())',
                    'actions::reduce_status(&status,old,known,false,|s|s.encode_to_vec())});'
                    'letcommitted=actions::wait_for_reply(cancel.then_some(&budget),commit).await;'
                    'actions::Delivery::resolve(delivery,committed).await?;scope.check_action()?;')
    owner_operation(sdk, 'actions/reply::cancel_send', 'letmethod=p::SendMediaRequest::CANCEL;',
                    '.call_initialized(method,request.encode_to_vec(),Client::remaining_timeout_ms(budget)?,&crate::CancelToken::new(),)', 'self.finish(method,&bytes,',
                    'status.validate()?;ifstatus.state==1||!send_bound(&status,request.target,keys){returnErr(SendError::InvalidRequest);}')
    fixture = (sdk / 'tests/domain_actions.rs').read_text()
    check_function(fixture, 'mixed_reply', 'Change::MessageAdded(', 'Change::MessagesRemoved(',
                   'wire::joined([add(id),remove(id)])', 'wire::message(tag,remove(removed))', sync=True)
    check_function(fixture, 'action_hint_cases', 'forupdatein[false,true]', *(
        f'case!("/tinkle.v1.{method}",' for method in (
            'MessagesService/SendMedia', 'MessagesService/SendAlbum', 'MessagesService/EditChatPhoto',
            'ChannelsService/EditPhoto', 'AccountService/SetProfilePhoto',
            'StickersService/CreateStickerAsset', 'StickersService/UpdateStickerAsset')), sync=True)
    anchor = test_anchor(sdk, 'tests/domain_actions.rs::durable_replies_route_independent_frames_and_keep_only_exact_status',
                         'for c in action_hint_cases()', 'mixed_reply(tag, c.submitted_pending.clone(), 51, 50)',
                         'mixed_reply(2, c.queried_success.clone(), 52, 51)', 'c.queried_success.repeat(2)',
                         'visible(&db, 51), tag != 0', '!visible(&db, 51) && visible(&db, 52)',
                         '!visible(&db, 52) && !visible(&db, 53)', 'reread.revision, committed.revision',
                         calls=('assert!(matches!(decide().await, Err(SendError::Conflict)))',
                                'assert!(matches!(decide().await, Err(SendError::InvalidRequest)))',
                                'sending.cancel_send(', 'sending.cancel_chat_photo_update(', 'sending.cancel_asset_change(',
                                'sending.cancel_channel_photo_update(', 'sending.cancel_profile_photo_update('))
    for family, methods in [('Account', 'SetProfilePhoto CancelProfilePhotoUpdate'),
                            ('Channels', 'EditPhoto CancelPhotoUpdate'),
                            ('Messages', 'EditChatPhoto CancelChatPhotoUpdate CancelSend'),
                            ('Stickers', 'CreateStickerAsset UpdateStickerAsset CancelAssetChange')]:
        for method in methods.split():
            row = rows[f'{family}/{method}']
            require(row['route_owner'] == 'actions::run_action' and row['response_updates'],
                    f'review durable reply: {family}/{method}')
            row.update(response_handling='durable-hints', response_owner=owner, response_test=anchor)
    for key, fixture, checks in [
        ('Messages/CancelChatPhotoUpdate', 'cancel_conflict_after_withholding_routes_only_withdrawals',
         ('disclosed(42)', '.get_chat_photo_update(', 'sending.cancel_chat_photo_update(',
          'sending.get(id.clone()).await.unwrap(), hidden', 'Some(disclosed(41).encode_to_vec())')),
        ('Messages/CancelSend', 'imported_cancel_rejects_stale_revision_before_sibling_publication',
         ('vec![cancel(2, 51), cancel(1, 52)]', '.adopt_chat_selector(', 'Lane::Media, Command::Cancel',
          'sending.get(UUID.into()).await.unwrap(), job')),
    ]:
        rows[key]['response_conflict_test'] = test_anchor(sdk, 'tests/domain_actions.rs::' + fixture, calls=(
            *checks, 'assert!(visible(&db, 51))', 'Err(SendError::Conflict)',
            'assert!(!visible(&db, 51))', 'assert!(!visible(&db, 52))'))


def chat_revisions(sdk):
    owner = "chats/revisions::subscribe_chat_revisions"
    operation = owner_operation(sdk, owner)
    # A local observation may have an actual expiry, never a periodic
    # retrieval or a second service reader.
    for path, signal in [
        ('self_profile/local::next', 'wake.changed()'),
        ('account_revisions::pull', 'wake.changed()'),
        ('chats/revisions::pull', 'db.chat_observation(p,i,seen)'),
        ('files/transfers::next', 'wake.changed()'),
        ('sync_status::pull', 'cache.changed()'),
        ('incoming::pull', 'commits.changed()'),
    ]:
        owner_operation(sdk, path, signal, 'authorization.changed()',
                        forbidden=('sleep(Duration::from_', 'interval(', '.call_raw(', '.request_sync('))
    test_anchor(sdk, 'tests/support/self_profile.rs::pending_observer_keeps_a_cross_handle_commit_during_namespace_validation',
                calls=('foreign.commit_profile(slot, Some(row))', 'assert!(reader_wakes.has_changed().unwrap())',
                       'assert_eq!(latest, Some(2))', 'profile_requests, [42]'))
    test_anchor(sdk, 'src/files/transfers/tests.rs::offline_observers_end_on_a_cache_wipe_from_an_independent_handle',
                calls=('client.subscribe_transfers(OWNER)', 'client.subscribe_sync_status(OWNER)',
                       '.subscribe_direct_message_recovery(OWNER)', 'external.clear_principal(',
                       'a.unwrap().is_none() && b.unwrap().is_none() && c.unwrap().is_none()',
                       'assert!(peer.calls.try_recv().is_err())'))
    tests = [
        "coalesces_commits_between_pulls_without_dial_tracking_or_replay",
        "commit_between_unchanged_read_and_wait_is_not_lost",
        "cancelled_pull_keeps_revision_and_concurrent_pull_never_queues",
        "independent_writer_wakes_and_wipe_rejects_held_revision",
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


def journal_evidence(sdk, row):
    require(row['route'] == 'Facade' and row['execution'] == 'focused' and row['application'] == 'open'
            and row['execution_owner'] == 'client::list_message_changes', 'review target journal ownership')
    owner = 'client::reconcile_target_inner'
    owner_operation(sdk, 'client::reconcile_now', '.for_application_scope(epoch,revision)'
                    '.message_read_scope(tinkle_sdk_schema::sync::LIST_MESSAGE_CHANGES_METHOD)',
                    'forkeyinkeys{scope.check(true)?;let_=scope.caller.reconcile_target(&key).await;}scope.check(true)')
    owner_operation(sdk, 'client::reconcile_target', 'self.reconcile_target_until(target_key,None).await')
    owner_operation(sdk, 'client::reconcile_target_until', 'mgr.begin_reconcile(target_key)',
                    'self.reconcile_target_inner(&mgr,&principal,claim.generation,target_key,target,None,)')
    owner_operation(sdk, owner, '.load_journal(fence_principal,target_key)',
                    '.list_message_changes(target,after,tinkle_sdk_schema::sync::MAX_TARGET_CHANGES_LIMIT,)',
                    'validate_changes_page(after,&resp).map_err(TinkleError::SyncError)?',
                    'letnew_cursor=page.last_accept_seq;', 'page.changes.chunks(JOURNAL_COMMIT_CHANGE_BUDGET)',
                    'letshard_cursor=ifindex+1==shards.len(){new_cursor}else{chunk.last().map_or(after,|last|last.accept_seq)};',
                    '.build_page_ops(target_key,target,&sub_page,&run_removals).await?',
                    'ifself.reconcile_epoch()!=run_epoch', 'scope.check(self)?;', 'letcache_fence=scope.cache.clone();',
                    'sqlite_task.apply_journal_shard(&p,&t,&ops_task,shard_cursor,&cache_fence,)',
                    'scope.cache=matchapply{Ok(next)=>next,')
    source = (sdk / 'tests/journal.rs').read_text()
    check_function(source, 'hold_journal', 'self.expect(rpc::LIST_MESSAGE_CHANGES).await',
                   'assert_eq!(req.target,Some(TARGET))', 'assert_eq!((req.after_accept_seq,req.limit),(after,500))')
    check_function(source, 'hold_final_shard', 'edit(230,2),edit(231,3)', 'assert_eq!(changes.len(),201)',
                   'calls.journal(10,page(changes,260,Some(false)))', 'calls.lookup(&[3]).await')
    primary, *support = supporting(sdk, 'tests/journal.rs::', [
        ('filtered_horizons_and_gaps_preserve_local_clocks_not_coverage', 'calls.hold_journal(37)',
         'db.load_journal(OWNER, KEY).unwrap(), Some(41)', 'db.load_journal("user:43", KEY).unwrap(), None',
         'chat.local_message_page(None, 10)', 'local.coverage, LocalCoverage::Unknown',
         'clocks, [(9, Some(4)), (5, Some(4)), (2, Some(1))]'),
        ('absent_continuation_bounds_repage_and_leaves_foreground_unknown', 'c.start_foreground_sync()',
         'CloudSyncStatus::Unknown => break', 'c.target_cursor(KEY).await, Some(28)'),
        ('invalid_journal_pages_never_apply_a_prefix', 'calls.journal(10, invalid)', 'Err(TinkleError::SyncError(_))',
         'db.cached_message_ids(OWNER, KEY).unwrap().is_empty()', 'removals(501)', 'Err(TinkleError::Codec(_))'),
        ('removals_and_withholding_survive_reopen_but_only_the_floor_can_rehydrate', 'p::TargetChangeKind::Revoked',
         'reopened.messages.iter().all(Option::is_none)', 'allowed = revision == Some(6)', 'allowed.then_some(6)'),
        ('only_the_final_shard_commits_the_horizon_and_failed_tail_resumes_on_reopen', 'hold_final_shard(&mut calls)',
         'db.load_journal(OWNER, KEY).unwrap(), Some(230)', 'Err(TinkleError::CheckpointFailed { accept_seq: 260',
         '.journal(230, page(vec![edit(231, 3)], 260, Some(false)))', 'rows.messages[0].text, "photo 3/4"'),
        ('held_tail_rejects_revalidated_cache_and_same_owner_reconnect', 'hold_final_shard(&mut calls)',
         'c.reconnect()', 'db.install_snapshot(OWNER, KEY, 230, 0, None)', 'run.await, Err(TinkleError::Sync(_))',
         'c.target_cursor(KEY).await, Some(230)', 'chat.local_message(3).await.unwrap().messages[0].is_none()'),
    ], 'c.reconcile_target(KEY)')
    row.update(application='focused', application_owner=owner, application_scope='target-journal-to-local',
               application_test=primary)
    row['supporting_tests'].extend(support)


def reader_evidence(sdk, rows):
    # These readers share an existing RPC or cache entry. Never replace its primary claim.
    owner_operation(sdk, "client::get_messages", "self.fetch_message_batches(")
    owner_operation(sdk, "client::fetch_message_batches", "self.message_read_scope(GET_MESSAGES_METHOD)",
                    ".read_users(api.get_messages_batch(req))", "message_ids.chunks(MAX_MESSAGE_IDS_PER_REQUEST)")
    owner_operation(sdk, "client::message_read_scope", "self.transfer_application_fence()?",
                    "caller.call_generation=Some(generation.clone())")
    scope = compact((sdk / 'src/client.rs').read_text().partition('impl MessageReadScope {')[2].partition('\n}')[0])
    require('self.caller.session_state.active_on(generation)' in scope
            and 'letbilling_miss=tinkle_sdk_schema::methods::is_billing_operation(self.method)' in scope
            and 'e.code()==crate::ErrorCode::NotFound' in scope
            and 'self.check(result.is_ok()||billing_miss)?' in scope,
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
    journal_evidence(sdk, rows['Messages/ListMessageChanges'])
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
    owner_operation(sdk, 'cloud::repair_dialogs', 'self.load_dialogs_at_revision(&mutscan,100,Some(incarnation),revision)')
    owner_operation(sdk, 'mobile_push::mobile_open', 'letfirst=chat.local_summary().await?;',
                    'letcurrent=chat.local_summary().await?;check()?;', 'iffirst.revision!=current.revision',
                    'Ok(route(&hint.envelope,&current))', forbidden=('load_dialogs', 'request_sync(', 'connect(', 'get_messages('))
    owner_operation(sdk, 'push::open_push_notification', '.local_summary().await', forbidden=('connect_push(', 'reconcile_target_until('))
    rows['Messages/GetDialogs'].update(repair_owner='cloud::repair_dialogs', local_push_owner='mobile_push::mobile_open',
        local_push_test=test_anchor(sdk, TOKEN, '("channel", "From gateway", "room:42")', calls=(
            'assert_eq!(reads.load(std::sync::atomic::Ordering::SeqCst), 0)',
            'let r = c.mobile_open(42, &hint, os).await.unwrap().unwrap()',
            'assert!(c.mobile_open(42, &missing, os).await.unwrap().is_none())',
            'assert!(c.mobile_open(42, &wrong, os).await.unwrap().is_none())',
            'assert_eq!(reads.load(std::sync::atomic::Ordering::SeqCst), 1)')))
    owner_operation(sdk, 'mobile_push::mobile_wake', 'client.foreground_sync_enabled()', 'self.mobile_open(owner,hint,platform)',
                    '.process_push_with_deadline(hint.envelope.clone(),end)')
    owner_operation(sdk, 'push::process_push_with_deadline', 'client.get_messages(target,ids)', '.ingest_messages_fenced(',
                    'client.request_sync(owner_id)', 'settle_background_claim(')
    owner_operation(sdk, 'chats/messages::media_message', '.local_message_candidate(', 'cache.visible_message(',
                    forbidden=('get_messages(', 'fetch_message_batches('))
    rows['Messages/GetMessages'].update(wake_owner='mobile_push::mobile_wake', wake_test=test_anchor(
        sdk, 'src/incoming/tests.rs::recipient_live_and_paged_replay_share_one_arrival_without_a_reader',
        'transient:complete', 'assert_eq!(cache.arrivals(), 1)', calls=('manager.process_push(envelope.clone())',
            'manager.process_push(envelope)', 'assert_eq!(history.messages.len(), 1)')),
        wake_overlap_test=test_anchor(
            sdk, 'src/incoming/tests.rs::held_push_lookup_yields_to_live_delivery_and_reopens_before_job_completion',
            'transient:complete', 'CREATE TRIGGER interrupt_push', 'read_state_pending=0', 'body 3',
            calls=('manager.process_push(envelope)', 'peer.notify(text(8, 1))', 'peer.publish(text(8, 1))',
                   'assert_eq!(cache.scalar(JOURNAL), 37)', 'assert_eq!(cache.scalar(RECIPIENT), 1)',
                   'assert_eq!(cache.scalar(DM_ADVANCED), 1)', 'assert_eq!(cache.arrivals(), 1)',
                   'assert_eq!(peer.trace().confirmed, [1, 2])', 'assert_ne!(a.unwrap(), b.unwrap())',
                   'assert!(!peer.trace().methods[resumed..].iter().any(|m| m == LIST_UPDATES))')),
        local_media_owner='chats/messages::media_message', local_media_test=test_anchor(
            sdk, 'src/files/transfers/tests.rs::explicit_viewer_rechecks_local_message_and_releases_copy_on_replacement',
            'assert!(!lease.is_current())', calls=('c.open_media(OWNER, message_reference()', 'assert!(peer.calls.try_recv().is_err())')))
    owner_operation(sdk, 'client::load_history', 'self.load_history_pages(req,10,None,&mutHashSet::new())')
    owner_operation(sdk, 'client::load_history_page', 'self.load_history_pages(req,1,None,&mutHashSet::new())')
    owner_operation(sdk, 'client::load_history_pages', 'caller.history_users(cur).await?')
    owner_operation(sdk, 'directory::history_users', 'self.messages().get_history(request).await')
    owner_operation(sdk, 'cloud::supervise_cloud', 'ifletOk(generation)=self.session_generation()',
                    'letc=self.for_session_generation(generation.clone()).for_application_scope(epoch,revision)',
                    'if!self.foreground_sync_enabled()', 'self.wait_foreground_sync()=>continue',
                    'ifBox::pin(c.cloud_pass(&mgr,format!("user:{owner}"),hint)).await.is_err(){publish(&mgr,Status::Failed,hint);')
    owner_operation(sdk, 'cloud::cloud_pass', 'tokio::select!{biased;_=generation.closed.cancelled()=>Ok(()),'
                    'result=Box::pin(caller.run_cloud_pass(mgr,pass,hint))=>result,}')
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
                    'self.update_rpc(GET_MESSAGES,&request).await}else{', 'letops=ifjob.force_reactions{letbytes=result?;',
                    '[]ifresponse.users.is_empty()&&response.chats.is_empty()=>None',
                    'subject.reply_ops(owner,reply)', 'job.commit_body(db,&scope,&subject.fence,')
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
    owner_operation(sdk, 'chats/unread::legacy_read', 'ifprincipal!=owner||Some(proof.incarnation())!=incarnation',
                    '.dispatch_read(owner,Request{target,root,kind},id,proof)')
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
        if method == 'SendReaction':
            reaction_evidence(sdk, rows[key])
        elif method in ('CreateChat', 'StartBot'):
            owner_operation(sdk, owner, f'rooms::retained::<p::{method}Response>(&a.caller,{snake(method).upper()},&a.body)',
                            'a.finish().await')
            owner_operation(sdk, 'sending/direct/rooms::retained', 'Payload::RetainedRoom(original.to_vec())')
        elif method == 'ApplyBoosts':
            owner_operation(sdk, owner, 'self.dispatch_boost(owner,revision,assignment,None)')
            owner_operation(sdk, 'community::dispatch_boost', '.apply_boosts(r)')
        else:
            owner_operation(sdk, owner, f'.{snake(method)}(r)')
        record(key, owner, 'tests/support/community.rs::community_' + test,
               'exercise(', '::' + snake(method).upper(), f'p::{method}Request', 'SendError::InvalidRequest', app=True)

    direct = 'tests/support/direct_calls.rs::'
    winner = direct + 'direct_configuration_and_private_winner_gate_the_voice_endpoint'
    signals = direct + 'direct_signal_pages_require_current_contiguous_engine_acceptance'
    for method, owner, trigger, checks, anchor, assertions in [
        ('GetCallConfiguration', 'direct_calls/control::check_mode', '.start(',
         ('.get_call_configuration(', 'cfg.max_signal_bytes==0', 'cfg.max_pending_signals==0'),
         winner, ('cmd.start(71, false).await.is_err()', 'cmd.selected().await.unwrap(), None')),
        ('GetCall', 'direct_calls/control::exact', '.answer_summary(',
         ('.get_call(', 'self.validate_row(r,Some(id))'), winner, ('answered.call_id, 84', 'answered.callee_id, 42')),
        ('GetCallConnection', 'direct_calls/signals::prepare_lane', '.prepare_lane(',
         ('.get_call_connection(', 'accepted==&current', 'super::check_relays(&connection)?'),
         winner, ('lane.previous(42, 84).unwrap().generation, 7', 'lane.relays().unwrap().len(), 1')),
        ('SendCallSignal', 'direct_calls/signals::send', '.send(',
         ('.send_call_signal(', 'result.sequence!=sequence', 'c.sent=sequence'),
         signals, ('[(7, 1), (8, 1)]', 'lane.send(offer()).await.is_err()')),
        ('ListCallSignals', 'direct_calls/signals::next', '.next(',
         ('.list_call_signals(', 's.session.as_ref()!=Some(&self.session)', 'c.pending=Some(position)'),
         signals, ('page((1..=256).map(signal).collect())', 'Effect::Apply { position: 1, .. }')),
        ('AcknowledgeCallSignals', 'direct_calls/signals::accepted', '.accepted(',
         ('c.accept(position)?', 'self.ack(position).await'), signals,
         ('lane.accepted(2).await.is_err()', 'peer.lock().unwrap().acks, [1, 1]', 'remote.acks.is_empty()')),
    ]:
        owner_operation(sdk, owner, *checks)
        record('Calls/' + method, owner, anchor, 'm::' + snake(method).upper(), *assertions, trigger=trigger, app=True)
    owner_operation(sdk, 'direct_calls/signals::ack', '.acknowledge_call_signals(', 'through_position:position')
    record('Calls/CancelCall', 'direct_calls/control::finish',
           direct + 'cancel_call_releases_selected_caller_after_ended_readback',
           'm::CANCEL_CALL', 'State::Ended', 'cmd.selected().await.unwrap(), None')
    for method, denied in [('AcknowledgeIncomingCall', 'acknowledgement_never_selects_or_accepts'),
                           ('AcceptCall', 'accept_releases_selection_without_unauthorized_readback')]:
        key = 'Calls/' + method
        owner_operation(sdk, 'direct_calls::answer', 'self.check_active()?;self.answer_invitation(id).await?;self.check_active()')
        owner_operation(sdk, 'direct_calls::answer_invitation', f'.{snake(method)}(')
        record(key, 'direct_calls::answer', direct + 'answer_acknowledges_before_accept_and_opens_fresh_callee_lane',
               'm::ACKNOWLEDGE_INCOMING_CALL, m::ACCEPT_CALL', 'assert!(!lane.caller())',
               'cmd.selected().await.unwrap(), Some(84)', app=method == 'AcceptCall')
        rows[key]['supporting_tests'] = [test_anchor(sdk, direct + 'answer_denied_' + denied,
            'm::' + snake(method).upper(), 'ErrorCode::PermissionDenied', 'cmd.selected().await.unwrap(), None',
            calls=('.answer(',))]
    ack = rows['Calls/AcknowledgeIncomingCall']
    ack.update(application='focused', application_owner='direct_calls::answer_invitation',
               application_test=test_anchor(sdk, 'src/sending/call_command_tests.rs::interrupted_answer_never_accepts_after_drop_or_claims_a_sibling_win',
                    'cmd.selected().await.unwrap(), None', 'calls.is_empty()', calls=('cmd.answer(17)', 'drop(work)',
                    'c::ACKNOWLEDGE_INCOMING_CALL', 'c::ACCEPT_CALL', 'endpoint_read(')))
    group = 'tests/support/group_management.rs::'
    for method in ('StartScheduledGroupCall', 'CancelScheduledGroupCall'):
        owner_operation(sdk, 'group_membership/management::resolve', f'.{snake(method)}(*r)')
        record('Calls/' + method, 'group_membership/management::confirm',
               group + 'scheduled_start_and_cancel_require_exact_revision_and_read_back_once',
               'm::' + snake(method).upper(), 'confirm(command(2))', 'assert_eq!(outcome, expected)',
               'm::GET_GROUP_CALL, method, m::GET_GROUP_CALL', app=True)
    rows['Calls/StartScheduledGroupCall']['supporting_tests'] = [test_anchor(sdk,
        group + 'scheduled_start_denial_reads_back_scheduled_without_retry', 'Outcome::Scheduled', calls=('.confirm(',))]


def group_call_evidence(sdk, rows, record):
    directory = 'src/updates/calls/groups.rs::room_schedule_and_private_inbox_validate_complete_encrypted_pages'
    owner_operation(sdk, 'cloud::run_cloud_pass', 'group_calls.turn(self,&pass)')
    owner_operation(sdk, 'chats/snapshots::group_directory', 'cache.db.local_group_directory(',
                    forbidden=('.update_rpc(', '.calls(', '.call_raw('))
    storage = test_anchor(sdk, '../tinkle-sdk-storage/src/call_lists/tests.rs::private_group_directory_is_fenced_across_expiry_reopen_and_withdrawal',
                          'assert!(read(&db).is_none())', calls=('access.flush(', 'held.replace('))
    for method, operation, trigger in [
        ('ListGroupCalls', 'room_directory', '.room_directory('),
        ('GetGroupCall', 'exact_group', '.room_directory('),
        ('ListGroupCallInvitations', 'private_inbox', '.private_inbox('),
    ]:
        key = 'Calls/' + method
        owner = 'updates/calls/groups::' + operation
        owner_operation(sdk, owner, 'self.inbox_pages(' if operation == 'private_inbox' else 'rpc::' + snake(method).upper())
        record(key, owner, directory, 'rpc::' + snake(method).upper(), 'assert!(result.is_err())',
               'display.calls[0].start_reminder_enabled', app=True, trigger=trigger)
        rows[key]['supporting_tests'] = [storage]
    joined = 'tests/support/group_membership.rs::joined_host_checks_exact_rank_private_offer_reports_and_share'
    for method, operation in [('ListGroupCallParticipants', 'roster'), ('GetGroupCallConnection', 'connection')]:
        owner = 'group_membership::' + operation
        owner_operation(sdk, owner, '.' + snake(method) + '(')
        record('Calls/' + method, owner, joined, 'facts.participants.len(), 2', 'assert!(!endpoint.permits_track(',
               app=True, trigger='.join(17)', calls=('.leave()',))
    lifecycle = 'tests/support/group_management.rs::group_manager_rechecks_display_and_private_reminder_and_invitation'
    for method, operation, marker in [
        ('GetGroupCallParticipants', 'moderation::change_participant', 'change_participant(55, 2'),
        ('NegotiateGroupCallConnection', 'media::negotiate', 'wrong_mapping = true'),
    ]:
        owner = 'group_membership/' + operation
        owner_operation(sdk, owner, '.' + snake(method) + '(')
        record('Calls/' + method, owner, joined, marker, 'assert!(!endpoint.permits_track(', app=True)
    for method in ('SetGroupCallTitle', 'UpdateGroupCallSettings', 'SetGroupCallStartReminder', 'DeclineGroupCallInvitation'):
        op = 'decline_invitation' if method.startswith('Decline') else 'edit_call'
        owner_operation(sdk, 'group_membership/directory::' + op, '.' + snake(method) + '(')
        rows['Calls/' + method]['supporting_tests'].append(test_anchor(sdk, lifecycle, calls=('.' + op + '(',)))
    for method in ('SetGroupCallParticipantRole', 'SetGroupCallParticipantRestrictions', 'SetGroupCallHandRaised',
                   'RemoveGroupCallParticipant', 'StartCallPresentation', 'StopCallPresentation', 'SetGroupCallMediaState'):
        rows['Calls/' + method]['supporting_tests'].append(test_anchor(sdk, joined,
            calls=('.change_participant(', '.start_presentation(', '.stop_presentation(', '.report_media(')))
    direct = test_anchor(sdk, 'tests/support/direct_calls.rs::direct_presentation_requires_consent_exact_presenter_and_monotonic_list',
                         'assert!(!lane.permits_presentation(&id))', calls=('.start_presentation(', '.stop_presentation(', '.list_presentations('))
    for method in ('StartCallPresentation', 'StopCallPresentation', 'ListCallPresentations'):
        rows['Calls/' + method].setdefault('supporting_tests', []).append(direct)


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

    owner_operation(sdk, 'chats/unread::acknowledge',
                    '.bound_transfer_generation().cloned().map_or_else(||self.client.session_generation(),Ok)?;',
                    'caller.dispatch_read(owner,request,id,proof).await?;',
                    'ifletErr(muterr)=result{self.scope.check_identity(&caller)?;',
                    'if!caller.session_state.generation().is_some_and(|current|Arc::ptr_eq(&current,&generation))',
                    'message.clear();}returnErr(err);}repair?;caller.check_read_owner(owner)?;self.scope.check(&caller)?;result')
    owner_operation(sdk, 'chats/unread::dispatch_read',
                    'self.queue_read_repair(owner,&deployment,proof.clone(),request.clone()).await?;',
                    'letincarnation=proof.incarnation();letcaller=self.with_command_cache(owner,proof.clone(),None);'
                    'letcache=db.clone();letfinish=tokio::spawn(asyncmove{',
                    '_=completion=>{},_=socket.closed.cancelled()=>{},',
                    'proof.queue_unread(&db,&deployment,&[request],||authority.valid().is_ok())',
                    'self.check_read_owner(owner)?;#[cfg(test)]ifletOk((entered,release))=RESERVED.try_with(Clone::clone){'
                    'entered.notify_one();release.notified().await;}letapi=caller.messages();',
                    'drop(done);letrepair=finish.await.unwrap_or_else(|_|Err(super::closed()));',
                    'letcurrent=super::read_db(move||cache.cache_principal_incarnation(&principal)).await?;'
                    'ifcurrent!=incarnation{returnErr(super::closed());}Ok((result,repair))')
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
    owner_operation(sdk, module + 'mutate', 'fence.commit_message_updates(&store,&deployment,&[],&[key],current)',
                    'letcall=crate::services::call_checked(&caller,method,request,30_000,&mutupdates,'
                    '|reply:&mutR|{check()?;receipt(reply)},);',
                    'letresult=tokio::select!{biased;_=token.cancelled()=>returnErr(cancelled()),r=call=>r,};',
                    'Ok((mutreply,value))=>{updates=std::mem::take(entries(&mutreply));check().map(|_|value)}',
                    'Err(error)ifupdates.is_empty()=>returnErr(sanitized(error)),Err(error)=>Err(sanitized(error))',
                    'ifcheck().is_ok(){generation.activity.withdraw(&updates);}ifvalue.is_err()', 'send.send(updates)',
                    'ifread_db(move||db.cache_principal_incarnation(&principal)).await?!=incarnation{returnErr(closed());}check()?;value')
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
        rpc = 'rpc::' + snake(method).upper()
        record('Messages/' + method, owner, vote, 'checkpoint(), Some(b"cut"', app=True,
               calls=(f'tokio::join!({call}, async', f'assert_eq!(request.method, {rpc})',
                      f'p::{method}Request::decode(&*request.payload)', f'p::{method}Response {{', *checks))
        rows['Messages/' + method]['supporting_tests'] = [test_anchor(
            sdk, ENGAGEMENT + 'quiz_denied_mismatched_and_final_votes_do_not_disclose_or_replay',
            'Err(SendError::Conflict)' if method == 'SendVote' else '!message.contains("sensitive")',
            calls=(f'chat.{operation}(', f'assert_eq!(r.method, {rpc})'))]


def checked_wrapper(sdk, anchor, expected):
    _, body = fixture_body(sdk, anchor)
    require(compact(flow_source(body)) == compact(expected), f'review command delivery: {anchor}')
    return anchor


def command_delivery(sdk, rows, module, cases):
    # A wrapper only counts for the exact command passed to the checked exercise helper.
    for key, argument in cases.items():
        method = snake(key.split('/')[1])
        anchor = f'src/{module}.rs::{method}_delivery_and_recovery'
        rows[key]['delivery_tests'] = [checked_wrapper(sdk, anchor, f'exercise({argument}).await;')]
    return (sdk / f'src/{module}.rs').read_text()


def dialog_delivery_evidence(sdk, rows):
    owner_operation(sdk, 'own_dialog::own_dialog_scope',
                    'ifself.bound_transfer_generation().is_some_and(|bound|!std::sync::Arc::ptr_eq(bound,&generation))'
                    '{returnErr(crate::cache_read::closed());}',
                    '.for_application_scope(epoch,rev).for_session_generation(generation);client.verify_dialog_owner(owner).await?;')
    owner_operation(sdk, 'own_dialog::drop', 'ifletSome(demand)=self.0{demand.hint(&[]);}', sync=True)
    owner = 'own_dialog::own_dialog_command'
    owner_operation(sdk, owner, 'letclient=self.own_dialog_scope(owner).await?;',
                    'letincarnation=client.dialog_incarnation(owner).await?;',
                    'letwriter=ifletSome((principal,proof))=client.message_update_scope().await?{'
                    'ifowner!=principal||Some(proof.incarnation())!=incarnation{returnErr(crate::cache_read::closed());}'
                    'client.with_command_cache(owner,proof,None)}else{client.background_clone()};letapi=writer.messages();',
                    'ifcurrent.basis.as_ref()!=Some(&basis)', 'ifdraft.is_some()&&existing.is_some_and(|v|!plain_draft(v))',
                    'repair.0=Some(&generation.dialogs);api.set_draft(p::SetDraftRequest{target,draft,'
                    'expected_dialog_id:current.dialog.draft_dialog_id,expected_draft_revision:current.dialog.draft_revision,})',
                    'Err(_)=>Outcome::Unconfirmed,};client.transfer_application_fence()?;'
                    'ifclient.dialog_incarnation(owner).await?!=incarnation{returnErr(crate::cache_read::closed());}',
                    'letsnapshot=client.scan_own_dialog(owner,target.ok_or_else(invalid)?,incarnation).await.ok();'
                    'ifsnapshot.is_some(){repair.0=None;}ifclient.dialog_incarnation(owner).await?!=incarnation'
                    '{returnErr(crate::cache_read::closed());}client.transfer_application_fence()?;',
                    'if!client.session_state.accepts_command_reply(generation){returnOk(Receipt{outcome,snapshot:None,});}')
    for variant, field, method in [('Pin', 'pinned', 'SetDialogPin'), ('MoveToSpace', 'space_id', 'MoveDialogToSpace')]:
        owner_operation(sdk, owner, f'Command::{variant}{{{field}}}=>{{repair.0=Some(&generation.dialogs);'
                        f'api.{snake(method)}(p::{method}Request{{target,{field}}}).await.map(|_|true)')
    fixture = command_delivery(sdk, rows, 'updates/dialog_delivery_tests', {
        'Messages/SetDraft': 'rpc::SET_DRAFT', 'Messages/SetDialogPin': 'rpc::SET_DIALOG_PIN',
        'Messages/MoveDialogToSpace': 'rpc::MOVE_DIALOG_TO_SPACE',
    })
    check_function(fixture, 'exercise', 'fordirectin[false,true]{forcasein[Commit,Malformed,Denied,Cancel,CancelReadback,'
                   'Lost,Account,Session,Wipe,]{ifdirect&&case==CancelReadback{continue;}timeout(PAGE_TIME,run(method,direct,case))')
    check_function(fixture, 'run',
                   'p::SetDraftRequest{target,expected_dialog_id:Some(SOURCE),expected_draft_revision:Some(7),',
                   'rpc::SET_DRAFT=>{after=row(SOURCE,8,Some("edited"));(Command::Save{basis,text:"edited".into(),},save.encode_to_vec(),)',
                   'rpc::SET_DIALOG_PIN=>{after.pinned=true;(Command::Pin{pinned:true},pin.encode_to_vec())',
                   'rpc::MOVE_DIALOG_TO_SPACE=>{after.space_id=i64::MAX;(Command::MoveToSpace{space_id:i64::MAX},mov.encode_to_vec(),)',
                   'if!direct{returnc.own_dialog_command(42,peer(),command).await.map(Some);}',
                   'rpc::SET_DRAFT=>api.set_draft(save).await?.updates,rpc::SET_DIALOG_PIN=>api.set_dialog_pin(pin).await?.updates,'
                   '_=>api.move_dialog_to_space(mov).await?.updates,', 'assert_eq!((req.method.as_str(),req.payload),(method,expected))',
                   'respond(tx,joined([wire,scalar(2,1)]))', 'assert!(matches!(work.await,Err(TinkleError::Codec(_))))',
                   'read=server.dialogs(None)=>read', 'drop(work);assert!(generation.dialogs.revision()>pending)',
                   '(Commit,Outcome::Confirmed)|(Malformed,Outcome::Unconfirmed)', 'assert_eq!(receipt.snapshot.unwrap().dialog,after)',
                    'assert!(observer.next().await.unwrap().unwrap().revision>before.revision)',
                    'held_revision(gates.clone(),&held)', 'gates.0.notified().await;replace(&c,case==Commit).await;gates.1.notify_one()',
                    'assert_eq!(late.unwrap(),None)',
                   'assert!(matches!(receipt.outcome,Outcome::Rejected))', 'server.host.suspend()', 'ife.is_unknown_outcome()',
                   'assert!(matches!(receipt.outcome,Outcome::Unconfirmed))', 'db.clear_principal(OWNER)',
                   'assert!(work.await.is_err());assert_eq!(observer.next().await.unwrap(),None)',
                   'Storage::open_existing(path,&identity)', 'assert_eq!(db.load_journal(OWNER,ROOM).unwrap(),None)',
                   'letcommitted=!direct&&matches!(case,Commit|Malformed);'
                   'assert_eq!(local(&c).await.dialog,ifcommitted{after.clone()}else{original});',
                   'tokio::join!(c.load_own_dialog(42,peer()),server.readback(&after))', 'assert_eq!(loaded.unwrap().dialog,after)')


def read_delivery_evidence(sdk, rows):
    commands = {
        'Messages/MarkHistoryRead': 'rpc::MARK_HISTORY_READ,Kind::Markers',
        'Messages/ReadThread': 'rpc::READ_THREAD,Kind::Markers',
        'Messages/ReadMentions': 'rpc::READ_MENTIONS,Kind::Mentions',
        'Messages/ReadReactions': 'rpc::READ_REACTIONS,Kind::Reactions',
    }
    fixture = command_delivery(sdk, rows, 'updates/unread_command_tests', commands)
    race = test_anchor(sdk, 'src/updates/unread_command_tests.rs::replacement_between_read_reservation_and_dispatch_cannot_rebind', calls=(
        'for route in [Owner, Handle]', 'for (kind, root) in [ (Kind::Markers, None), (Kind::Markers, Some(ROOT)), '
        '(Kind::Mentions, None), (Kind::Reactions, None), ]', 'RESERVED.scope(gates.clone(), issue(&f.client, route, &req, false))',
        'gates.0.notified().await; assert_eq!(pending(&f.db, &deployment), Some(req.clone())); '
        'f.db.clear_principal(USER).unwrap(); seed(&f); gates.1.notify_one()', 'tokio::join!(work, wipe)',
        'assert!(result.is_err())', 'assert!(f.calls.try_recv().is_err())', 'assert_eq!(pending(&f.db, &deployment), None)',
        'assert_eq!(f.db.cached_message_ids(USER, DM).unwrap(), [3, ROOT, REPLY])'))
    for key in commands:
        rows[key]['delivery_tests'].append(race)
    rows['Messages/ReadThread']['delivery_tests'].append(test_anchor(sdk,
        UNREAD + 'reservation_failure_blocks_dispatch_and_finalizer_rearms_only_original_scope',
        'CREATE TRIGGER fail_reservation', 'DELETE FROM unread_work', calls=(
        'thread.read_through(REPLY).await, Err(TinkleError::CursorStore(_))', 'assert!(f.calls.try_recv().is_err())',
        'generation.closed.cancel()', 'drop(command)', 'assert_eq!(pending(), 0)', 'while pending() == 0', 'assert_eq!(pending(), 1)')))
    check_function(fixture, 'exercise', 'forroutein[Handle,Owner,Typed]', 'rpc::READ_THREAD=>&[Some(ROOT)]',
                   '_=>&[None,Some(ROOT)]', 'timeout(PAGE_TIME,denied(method,&req,route))',
                   'forcasein[AcceptedThenAccountChange,AcceptedThenSessionChange,Refused,BadSibling,BadReceipt,'
                   'Cancel,CancelReadback,Account,Session,Wipe,Lost,]', 'timeout(PAGE_TIME,run(method,route,&req,case))')
    check_function(fixture, 'issue', '.own_dialog_command(42,target(DM).unwrap(),command)',
                   'chat.read_through(REPLY)', 'chat.thread(id).unwrap().read_through(REPLY)',
                   'chat.thread(id).unwrap().acknowledge_mentions()', 'chat.thread(id).unwrap().acknowledge_reactions()',
                   'api.mark_history_read(history())', 'api.read_thread(thread())',
                   'api.read_mentions(read_mentions(root))', 'api.read_reactions(read_reactions(root))')
    check_function(fixture, 'denied', 'deny(reply)', 'ifmessage.is_empty()', 'assert!(c.session_state.denied())',
                   'pending(&db,&deployment),(route!=Typed).then_some(req.clone())')
    check_function(fixture, 'run', 'issue(&f.client,route,req,delivered)', 'assert_eq!(r.payload,expected)',
                   'assert_eq!(pending(&f.db,&deployment),reserved)', 'error.is_unknown_outcome()', 'drop(work)',
                   'assert!(matches!(result,Err(TinkleError::Codec(_))))', 'assert_eq!(result.unwrap(),Some(accepted))',
                   'assert_eq!(state.read_inbox_max_id,scanned.then_some(REPLY))', 'assert_eq!(late.unwrap(),None)',
                   'Fixture::open(f.close().await,42)', 'assert_eq!(pending(&f.db,&deployment),expected,',
                   'assert_eq!(f.db.cached_message_ids(USER,DM).unwrap(),ids,', 'recover(&mutf,req).await', 'f.checkpoint(b"cut")')
    check_function(fixture, 'recover', 'f.client.start(vec![])', 'list_page(&mutf.calls,DM,None,listed(DM))',
                   'receive(&mutf.calls,rpc::GET_DIALOGS)', 'mentions(&mutf.calls,req.root,0,0,vec![])',
                   'receive(&mutf.calls,rpc::GET_UNREAD_REACTIONS)', 'assert!(after.revision>before.revision)',
                   'assert_eq!(after.unread_mention_count,(req.kind==Kind::Mentions).then_some(0))',
                   'assert_eq!(after.unread_reaction_count,(req.kind==Kind::Reactions).then_some(0))')
    rows['Messages/ReadMentions']['delivery_tests'].append(test_anchor(sdk,
        'src/updates/unread_command_tests.rs::chat_must_not_rebind_an_inherited_read_session', calls=(
        'f.client.for_session_generation(old)', 'chat.acknowledge_mentions()) => assert!(r.unwrap().is_err())',
        'assert_eq!(pending(&f.db, &deployment), None)')))


def content_semantics_evidence(sdk, rows):
    owner_operation(sdk, 'services::capture',
                    'm::DELETE_HISTORY=>{letreq=p::DeleteHistoryRequest::decode(bytes).map_err(invalid)?;'
                    'Self::History(req.operation_id,client.command_cache.as_ref().and_then(|c|c.history_progress),)',
                    'm::DELETE_MESSAGES=>{letreq=p::DeleteMessagesRequest::decode(bytes).map_err(invalid)?;'
                    'letids:std::collections::HashSet<_>=req.message_ids.into_iter().collect();Self::Delete(ids.len())',
                    'm::SET_MESSAGE_PIN=>Self::Pin,m::UNPIN_ALL_MESSAGES=>Self::Clear,',
                    'm::EDIT_MESSAGE=>{letrequest=p::EditMessageRequest::decode(bytes).map_err(invalid)?;',
                    'Self::Edit(Box::new(request),owner)', sync=True)
    negatives = 'r.updates=channel_negatives(method,bytes);returnOk(Some(r.encode_to_vec()));'
    owner_operation(sdk, 'services::validate',
                    'Self::History(id,retained)=>{letmutr=p::DeleteHistoryResponse::decode(bytes).map_err(invalid)?;',
                    'letmatches=r.operation_id==id&&(!r.success||r.completed.is_some());require(matches||retained.is_some(),',
                    'if!matches||!r.success||retained.flatten().is_some_and(|n|r.processed_count<n){' + negatives,
                    'Self::Delete(count)=>{letr=p::DeleteMessagesResponse::decode(bytes).map_err(invalid)?;'
                    'require(usize::try_from(r.deleted_count).is_ok_and(|n|n<=count),',
                    'Self::Pin=>{letmutr=p::SetMessagePinResponse::decode(bytes).map_err(invalid)?;if!r.success{' + negatives,
                    'Self::Clear=>{letr=p::UnpinAllMessagesResponse::decode(bytes).map_err(invalid)?;require(r.unpinned_count>=0,',
                    'Self::Edit(req,owner)=>{letr=p::EditMessageResponse::decode(bytes).map_err(invalid)?;ifletSome(body)=r.message{',
                    'require(consistent&&(req.schedule_date.is_none()||scheduled==Pending)&&body.from_id>0&&owner==Some(body.from_id),',
                    'crate::chats::check_edit_patch(&req,&body)?;}else{require(r.users.is_empty()&&r.chats.is_empty(),',
                    sync=True)
    owner_operation(sdk, 'chats/mutations/content::check_edit_patch',
                    'validate(&body.message,&body.entities)?;ifbody.target!=request.target||body.message_id!=request.message_id'
                    '||body.body_revision.is_some_and(|v|v<=0)||request.message.as_ref().is_some_and(|text|{text!=&body.message'
                    '||request.entities.len()!=body.entities.len()||!body.entities.iter().all(|e|request.entities.contains(e))})'
                    '||request.suppress_link_preview.is_some_and(|flag|body.suppress_link_preview!=Some(flag))'
                    '||request.schedule_date.is_some_and(|date|body.schedule_date!=Some(date))'
                    '||request.media.as_ref().is_some_and(|media|!matches_media(media,body)){returnErr(invalid());}', sync=True)
    owner_operation(sdk, 'chats/mutations::edit_message_content',
                    'letbody=r.message.take().ok_or_else(invalid)?;letrevision=body.body_revision.filter(|&v|v>0).ok_or_else(invalid)?;',
                    'ifbody.accept_seq!=before.accept_seq||body.from_id!=before.from_id||!visible_for(&self.scope.principal,&body)'
                    '||before.body_revision.is_some_and(|old|revision<old||revision==old&&before!=body){returnErr(invalid());}')

    path = 'tests/content_semantics.rs'
    fixture = (sdk / path).read_text()
    check_function(fixture, 'respond', 'assert_eq!(req.method,method)', 'assert!(req.payload==request.encode_to_vec())',
                   'tx.send(Outcome::Payload(response.encode_to_vec()))', 'assert!(calls.is_empty())')
    check_function(fixture, 'mixed', 'Change::MessageAdded(', 'message:Some(body(8,6))', 'Change::MessagesRemoved(',
                   'message_id:7', 'Change::ConversationAccessChanged(', 'target:Some(OTHER)', sync=True)
    check_function(fixture, 'withdrawals', 'assert_eq!(db.cached_message_ids(OWNER,KEY).unwrap(),[ID])',
                   'assert!(!db.stream_state(OWNER,ROOM).unwrap().valid)', 'assert!(db.stream_state("user:43",ROOM).unwrap().valid)',
                   'assert_eq!(db.load_journal(OWNER,KEY).unwrap(),Some(71))', sync=True)
    check_function(fixture, 'progress', 'operation_id:id.into()', 'updates:mixed()', sync=True)
    for method, name, *checks in [
        ('DeleteHistory', 'direct_delete_history_requires_echo_and_success_completion', 'let mut resp = progress(OP, 3)',
         'resp.completed = None', 'resp.success = false', 'assert!(!result.unwrap().success)', 'Err(TinkleError::Codec(_))'),
        ('DeleteMessages', 'direct_delete_messages_counts_distinct_selections', 'for deleted_count in [-1, 2, 1]',
         'message_ids: vec![ID, ID]', 'updates: mixed()', 'assert_eq!(result.unwrap().deleted_count, 1)', 'Err(TinkleError::Codec(_))'),
        ('SetMessagePin', 'direct_pin_refusal_only_withdraws', 'success: false, updates: mixed()', 'assert!(!result.unwrap().success)'),
        ('UnpinAllMessages', 'negative_unpin_count_only_withdraws_for_chat_and_thread', 'for thread_root_id in [None, Some(ID)]',
         'for direct in [false, true]', 'chat.thread(id).unwrap().clear_shared_pins(None)', 'chat.clear_shared_pins(None)',
         'unpinned_count: -1, updates: mixed()', 'Err(TinkleError::Codec(_))'),
    ]:
        rows['Messages/' + method]['delivery_tests'].append(test_anchor(sdk, path + '::' + name, calls=(
            'respond(', f'c.messages().{snake(method)}(', 'rpc::' + snake(method).upper(), 'withdrawals(&db)', *checks)))
    rows['Messages/DeleteHistory']['delivery_tests'].append(test_anchor(sdk, path + '::retained_history_rejects_regression_before_projection', calls=(
        'chat.start_history_deletion(Default::default())', 'first.completed = Some(false)',
        'assert_eq!(pending.processed_count, Some(u64::MAX))', 'chat.resume_history_deletion(pending.operation_id.clone())',
        'progress(&pending.operation_id, u64::MAX - 1)', 'assert!(matches!(result, Err(SendError::Conflict)))',
        'assert_eq!(chat.local_history_deletion().await.unwrap(), Some(pending))', 'withdrawals(&db)')))
    check_function(fixture, 'edit', 'connect_with_directory(db.clone(),Some(&dir))', 'c.messages().edit_message(req.clone())',
                   'chat.edit_message(ID,patch,None)', 'message:(case!="absent").then_some(row),users:vec![user],updates:mixed()',
                   'respond(&mutcalls,work,rpc::EDIT_MESSAGE,req.clone(),resp)', 'c.local_users(42,vec![7])',
                   'letvisible=matches!(users[0],LocalUser::Visible{..});assert_eq!(visible,matches!(case,"valid"|"scheduled"),',
                   'assert_eq!(db.cached_message_ids(OWNER,KEY).unwrap(),[8,ID]);}else{withdrawals(&db);'
                   'assert!(matches!(result,Err(TinkleError::Codec(_))))')
    rows['Messages/EditMessage']['delivery_tests'].extend([
        checked_wrapper(sdk, path + '::direct_edit_binds_disclosure_before_sidecars',
                        'for case in ["id","target","text","preview","entities","absent","media","date","sender","foreign","missing_seq","pending_seq","sent_date","scheduled","valid",]{edit(case,true).await;}'),
        checked_wrapper(sdk, path + '::scoped_edit_requires_original_body_before_sidecars',
                        'for case in ["revision","sender","acceptance","absent","valid"]{edit(case,false).await;}'),
    ])


def content_delivery_evidence(sdk, rows):
    commands = {'DeleteHistory': 'chat.start_history_deletion(Default::default())',
                'DeleteMessages': '.delete_messages(vec![ID],RemovalMode::ForMe,cancel)',
                'SetMessagePin': 'chat.set_message_pin(ID,MessagePinScope::Personal,false,Some(true),cancel)',
                'UnpinAllMessages': 'chat.thread(ID).unwrap().clear_shared_pins(cancel)',
                'EditMessage': 'chat.edit_message_content(ID,patch,cancel)'}
    fixture = command_delivery(sdk, rows, 'chats/mutations/content_reply_tests',
                               {'Messages/' + m: 'rpc::' + snake(m).upper() for m in commands})
    check_function(fixture, 'exercise', 'forcasein[CommitThenSession,CommitThenAccount,Cancel,Denied,Account,Session,'
                   'Wipe,Lost,BadSibling,BadReceipt,]', 'forcompatin[false,true]', 'timeout(WAIT,run(method,case,compat))')
    check_function(fixture, 'command', *commands.values())
    check_function(fixture, 'direct', *(f'api.{snake(m)}(req).await?.encode_to_vec()' for m in commands),
                   'assert!(reply==success(method,OP.into()))')
    check_function(fixture, 'run', 'ifcompat{direct(&c,method).await}else{command(&chat,method,token.clone()).await}',
                   'assert_eq!(req.method,method)', 'assert_eq!(pending,!compat)', 'siblings(tag,case==BadSibling)',
                   'Err(SendError::Rpc(TinkleError::Codec(_)))', 'assert!(!db.stream_state(OWNER,ROOM).unwrap().valid)',
                   'HOLD.scope(gates.clone(),observer.next())', 'assert_eq!(late.unwrap(),None)', 'token.cancel()',
                   'Storage::open_existing(path,&identity)', 'assert_eq!(ids,ifremoved{vec![]}else{vec![ID]})',
                   'assert!(stored==Some(sent().encode_to_vec()))', 'c.start(vec![]).await.unwrap();recover(method,&mutcalls).await;',
                   'assert_eq!(db.load_journal(OWNER,KEY).unwrap(),Some(72))', 'assert!(page.revision>initial.revision)',
                   'assert_eq!((pins.body_revision,pins.shared,pins.personal),(Some(3),row.pinned,row.personal_pin))')
    check_function(fixture, 'recover', 'rpc::LIST_MESSAGE_CHANGES=>', 'assert_eq!((r.target,r.after_accept_seq),(sent().target,71))',
                   'rpc::GET_HISTORY=>', 'assert_eq!(r.target,sent().target)', 'other=>panic!(')
    prefix = 'src/chats/mutations/content_reply_tests.rs::'
    require('constMETHODS:[&str;5]=[' + ''.join(f'rpc::{snake(m).upper()},' for m in commands) + '];'
            in compact(flow_source(fixture)), 'review content delivery methods')
    shared = supporting(sdk, prefix, [
        ('typed_receipts_cannot_escape_cache_replacement', 'run(method, Wipe, true)', 'if result.is_ok() { stale.push(method); }', 'assert!(stale.is_empty(),'),
        ('scoped_transport_loss_preserves_unknown_outcome', 'run(method, Lost, false)', 'if e.is_unknown_outcome()) { lost.push((method, err)); }', 'assert!(lost.is_empty(),'),
    ], 'for method in METHODS')
    for method in commands:
        rows['Messages/' + method]['delivery_tests'].extend(shared)
    rows['Messages/DeleteHistory']['delivery_tests'].append(test_anchor(sdk, prefix + 'history_completion_cannot_cross_wipe_after_finalization', calls=(
        'HOLD.scope( gates.clone(), chat.start_history_deletion(Default::default())', 'assert_eq!(saved.state, Completed)',
        'db.clear_principal(OWNER).unwrap(); gates.1.notify_one()', 'assert!(matches!(result, Err(SendError::ScopeChanged)))')))
    rows['Messages/UnpinAllMessages']['delivery_tests'].append(test_anchor(sdk,
        MUTATIONS + 'failed_repair_reservation_blocks_dispatch_and_drop_rearms_a_racing_scan', 'CREATE TRIGGER reject_repair',
        'DELETE FROM message_repairs_v1', calls=('chat.clear_shared_pins(None)', 'assert!(calls.try_recv().is_err())',
        'drop(work)', 'while !db.message_repairs_pending(OWNER, &deployment).unwrap()')))
    content_semantics_evidence(sdk, rows)


def channel_delivery_evidence(sdk, rows):
    commands = {'Channels/ReadChannelHistory': 'Read', 'Channels/DeleteChannelHistory': 'Clear',
                'Channels/DeleteChannelMessages': 'Delete'}
    fixture = command_delivery(sdk, rows, 'chats/mutations/channel_delivery_tests', commands)
    check_function(fixture, 'exercise', 'forcompatin[false,true]{receipts(command,compat).await;interrupted(command,compat).await;'
                   'final_revision(command,compat).await;transport_loss(command,compat).await;')
    check_function(fixture, 'run', 'Read=>chat.read_channel_through(30)', 'Clear=>chat.clear_channel_history(30,ForEveryone,None)',
                   'Delete=>chat.delete_channel_messages(vec![ID,9],None)', 'api.read_channel_history(request)',
                   'api.delete_channel_history(request)', 'api.delete_channel_messages(delete(vec![ID,9]))')
    check_function(fixture, 'siblings', 'field(1,joined([inner,field(2,removed(9).encode_to_vec())]))',
                   'wire.extend(field(2,removed(ID).encode_to_vec()))', sync=True)
    dispatch = ('command.run(&c,compat)', 'command.dispatch(&mutcalls,&mutwork).await')
    check_function(fixture, 'receipts', *dispatch, 'forcasein["success","receipt","sibling"]',
                   'siblings(command,receipt,extra)', 'matches!(result,Err(TinkleError::Codec(_)))',
                   'assert_eq!(delivered.revision,page.revision)', 'assert_eq!(visible,expected)', 'assert!(state.read_inbox_max_id.is_none())')
    check_function(fixture, 'interrupted', *dispatch, 'forcasein["denied","drop","owner","session"]',
                   'assert_eq!(err.code(),ErrorCode::PermissionDenied)', 'drop(work)', 'assert!(work.await.is_err())',
                   'assert_eq!(db.message_repairs_pending(OWNER,&scope).unwrap(),!compat)')
    check_function(fixture, 'final_revision', *dispatch, 'forsessionin[false,true]', 'HOLD.scope(gates.clone(),sub.next())',
                   'gates.1.notify_one();assert_eq!(pull.await.unwrap(),None)')
    check_function(fixture, 'transport_loss', *dispatch, 'host.close().await;leterror=work.await.unwrap_err();',
                   'drop((db,c));letdb=open();', 'Read=>vec![30],Clear=>vec![ID,30],Delete=>vec![ID,9]',
                   'assert_eq!(pending().unwrap().ids(),ids)', 'c.start(vec![])', 'exact(&mutcalls,&ids).await',
                   'assert_eq!((state.read_inbox_max_id,state.read_inbox_accept_seq),(Some(9),Some(3)))',
                   'assert_eq!(last.text,"current")', 'assert_eq!(db.load_journal(OWNER,ROOM).unwrap(),Some(71))')
    ambiguous = test_anchor(sdk, 'src/chats/mutations/channel_delivery_tests.rs::contradictory_cached_room_cannot_authorize_channel_commands',
                            calls=('joined([group.encode_to_vec(), channel.clone()])', 'for command in [Read, Clear, Delete]',
                                   'command.run(&c, false)', 'assert!(matches!(result.unwrap(), Err(TinkleError::Codec(_))))',
                                   'assert_eq!(crate::chats::is_channel(&row), None)', 'assert!(!db.message_repairs_pending(OWNER, &scope).unwrap())'))
    prefix = 'src/chats/mutations/channel_delivery_tests.rs::'
    wipe = test_anchor(sdk, prefix + 'wiped_cache_rejects_held_receipts_and_both_update_lists', calls=(
        'for command in [Read, Clear, Delete]', 'for compat in [false, true]', 'command.run(&c, compat)',
        'command.dispatch(&mut calls, &mut work).await; db.clear_principal(OWNER).unwrap(); seed(&db)',
        'siblings(command, scalar(1, 1), vec![])', 'if timeout(WAIT, work).await.unwrap().is_ok() { stale.push((command, compat)); }',
        'assert_eq!(db.cached_message_ids(OWNER, ROOM).unwrap(), [9, 30, ID])', 'assert!( stale.is_empty(),'))
    loss = test_anchor(sdk, prefix + 'dispatched_chat_loss_is_an_unknown_outcome', calls=(
        'for command in [Read, Clear, Delete]', 'command.run(&c, false)', 'command.dispatch(&mut calls, &mut work)',
        'timeout(WAIT, host.close())', 'if !error.is_unknown_outcome() { unclassified.push((command, error)); }', 'assert!(unclassified.is_empty(),'))
    for key in commands:
        rows[key]['delivery_tests'].extend([ambiguous, wipe, loss])
    cancel = test_anchor(sdk, 'src/chats/mutations/channel_receipt_tests.rs::cancellation_interrupts_held_channel_selection_before_reservation',
                         calls=('for clear in [false, true]', 'HOLD.scope(gates.clone()', 'chat.clear_channel_history(',
                                'chat.delete_channel_messages(', 'token.cancel()', 'assert_eq!(error.code(), ErrorCode::Cancelled)',
                                'assert!(!db.message_repairs_pending(OWNER, &deployment).unwrap())', 'assert!(calls.is_empty())'))
    for method in ('DeleteChannelHistory', 'DeleteChannelMessages'):
        rows['Channels/' + method]['delivery_tests'].append(cancel)


def engagement_delivery_evidence(sdk, rows):
    caller = 'community/engagement::send_checked'
    for method, change in [('SendReaction', 'Reaction(r.reactions)'), ('SendVote', 'Vote(r.options)'), ('ClosePoll', 'Close')]:
        rows['Messages/' + method]['rpc_caller'] = caller
        owner_operation(sdk, 'community/engagement::capture',
                        f'{snake(method).upper()}=>{{letr=p::{method}Request::decode(request).map_err(invalid)?;'
                        f'(r.target,r.message_id,Change::{change})', 'enrollment.active_user_id', sync=True)
        owner_operation(sdk, 'community/engagement::decode', 'mutation_response::validate(method,bytes)?;matchmethod{',
                        f'{snake(method).upper()}=>p::{method}Response::decode(bytes).map(|r|(r.message,r.updates))', sync=True)
    owner_operation(sdk, 'community/engagement::validate', 'let(message,updates)=decode(method,bytes)?;',
                    'ifm.target!=self.target||m.message_id!=self.id||m.from_id<=0',
                    '!valid_engagement(&m)||withdrawn(&m,&updates){returnErr(invalid());}',
                    'Change::Reaction(requested)=>check_choices(&m,&requested).is_ok()',
                    'Change::Vote(options)=>matchpoll(&m){Some(p)=>vote_matches(p,&options)',
                    'None=>options.is_empty()&&m.media.is_none()&&m.body_revision.is_none()',
                    'Change::Close=>{self.owner==Some(m.from_id)&&poll(&m).is_some_and(|p|p.closed&&p.results.is_some())}',
                    'matches.then_some(()).ok_or_else(invalid)', sync=True)
    owner_operation(sdk, 'community/engagement::withdrawn', 'updates.iter().any(|entry|match&entry.change{'
                    'Some(p::update::Change::MessagesRemoved(v))=>{v.target==m.target&&v.removals.iter().any(|r|r.message_id==m.message_id)}'
                    'Some(p::update::Change::ConversationAccessChanged(v))=>v.target==m.target,_=>false,})', sync=True)
    owner_operation(sdk, 'chats/engagement::vote_matches', 'poll.results.as_ref().is_some_and(|r|{'
                    'r.results.iter().filter(|v|v.chosen).count()==options.len()'
                    '&&r.results.iter().all(|v|v.chosen==options.contains(&v.option))', sync=True)
    owner_operation(sdk, 'chats/engagement::change_poll',
                    'letclosing=handles.is_none();', 'ifclosing{subject.message.from_id==self.scope.owner}',
                    'if!valid_poll(old)||old.closed||!eligible', 'subject.check(&caller,&scope)?;'
                    'letrepair=self.reserve_engagement(&caller,&subject,EngagementRead::Poll).await?;',
                    'lettarget=subject.message.target;let(method,request)=ifclosing{'
                    '(rpc::CLOSE_POLL,p::ClosePollRequest{target,message_id}.encode_to_vec(),)}else{'
                    '(rpc::SEND_VOTE,p::SendVoteRequest{target,message_id,options:subject.options.clone(),}.encode_to_vec(),)};',
                    'if!same_poll(old,current)||(closing&&(!current.closed||current.results.is_none()))'
                    '||(!closing&&!vote_matches(current,&subject.options)){returnErr(SendError::Conflict);}',
                    'letops=subject.reply_ops(owner,&reply)?;subject.check(&caller,&scope)?;',
                    'fence.commit_engagement_fenced(db,&ops,None,||{!live.is_closed()&&original.check().is_ok()'
                    '&&origin.check_read_owner(owner).is_ok()})',
                    'Box::pin(crate::community::engagement::send_checked(&caller,owner,&scope,method,request,commit,))'
                    '.await;repair.complete(result).await?;delivered(&caller,owner,&scope).await?;self.scope.check(&self.client)?;')
    owner_operation(sdk, 'chats/engagement::reserve_engagement', 'socket.engagement_dispatch.clone().read_owned().await',
                    'owner!=self.scope.owner||proof.incarnation()!=subject.fence.incarnation()',
                    'letfinish=tokio::spawn(asyncmove{let_keep=(permit,producer,dispatch);',
                    'fence.reserve_engagement_dispatch(db,&namespace,&key,id,read,||{active(&origin).is_ok()})',
                    'result=receipt=>result.unwrap_or(false),_=socket.closed.cancelled()=>false,',
                    'proof.settle_engagement_read(&db,&deployment,serial,read)',
                    'repair.rearm_with_engagement(Some((id,read))).await?;'
                    'super::read_db(move||proof.release_rearmed_dispatch(&db,&deployment,serial))',
                    'reserved.await.map_err(|_|SendError::ScopeChanged)??;')
    owner_operation(sdk, 'chats/engagement::delivered', 'letinc=scope.cache_incarnation();'
                    'ifsuper::read_db(move||db.cache_principal_incarnation(&format!("user:{owner}"))).await?!=inc'
                    '{returnErr(SendError::ScopeChanged);}scope.check()?;caller.check_read_owner(owner).map_err(|_|SendError::ScopeChanged)')
    owner_operation(sdk, caller, 'if!matches!(method,SEND_REACTION|SEND_VOTE|CLOSE_POLL)',
                    'letingress=ifcarriers::owns(method){UserIngress::capture(caller).await?}',
                    'db.try_capture_live_message_scope(&format!("user:{owner}"))', 'ifletSome(proof)=fence{returnOk((proof,ingress));}',
                    'ifproof.incarnation()!=scope.cache_incarnation(){returnErr(E::ScopeChanged);}'
                    'scope.check()?;caller.check_read_owner(owner).map_err(|_|E::ScopeChanged)?;'
                    'letresult=Box::pin(caller.call_raw(method,request.clone(),Client::remaining_timeout_ms(&budget)?,))',
                    'letbytes=carriers::received(method,result,ingress.as_ref()).map_err(rejected)?;active(caller)?;'
                    'letreply=decode(method,&bytes).map_err(rejected);',
                    'letdelivery=tokio::spawn(asyncmove{let_keep=(permit,producer);letentries=decision.await;'
                    'letinc=crate::cache_read::read_db(move||{db.cache_principal_incarnation(&format!("user:{owner}"))}).await?;'
                    'ifinc!=proof.incarnation(){returnErr(E::ScopeChanged);}worker.check_read_owner(owner).map_err(|_|E::ScopeChanged)?;',
                    'matchentries{Ok(updates)=>{ifcarriers::owns(method){Box::pin(carriers::finish(&worker,method,&request,&bytes,ingress)).await;}'
                    'else{generation.profile_hint(&updates);}updates}',
                    'Err(_)=>{carriers::retain_rejected(method,Some(&bytes),ingress.as_ref());'
                    'letnegatives=mutation_response::channel_negatives(method,&bytes);generation.activity.withdraw(&negatives);negatives}',
                    '.apply_message_updates(Some((owner,proof)),&updates,&mgr).await;'
                    'crate::service_catalog::route_reaction_hints(&worker,generation,&updates).await?;',
                    'let(message,updates)=reply?;letm=message.ok_or(E::Conflict)?;ifwithdrawn(&m,&updates){returnErr(E::Conflict);}'
                    'commit(m).await?;committed.send(updates).map_err(|_|E::ScopeChanged)',
                    'letdelivered=delivery.await;result?;delivered.map_err(|_|E::Storage)??;active(caller)')
    owner_operation(sdk, 'service_catalog::route_reaction_hints', 'check_domain(caller,generation)?;'
                    'route_hints(caller,generation,Reply::Ordinary(methods::messagesservice::SEND_REACTION),entries,).await')
    owner_operation(sdk, 'updates/unread::check_read_owner', 'self.check_owner_read(Some(owner))', sync=True)
    path = 'src/updates/engagement_delivery_tests.rs'
    fixture = (sdk / path).read_text()
    require('constWRITERS:[Writer;8]=[Replace,Set,Miss,Vote,Close,Direct(rpc::SEND_REACTION),Direct(rpc::SEND_VOTE),'
            'Direct(rpc::CLOSE_POLL),];' in compact(flow_source(fixture)), 'review engagement writers')
    check_function(fixture, 'send', 'chat.replace_reactions(', 'c.set_message_reaction(',
                   'chat.vote_poll(2,vec![poll.options[0].handle.clone()])', 'Close=>chat.close_poll(2)',
                   '.send_reaction(p::SendReactionRequest{', '.send_vote(p::SendVoteRequest{', '.close_poll(p::ClosePollRequest{')
    check_function(fixture, 'held', 'assert_eq!(pair.0.method,self.method())', 'options:vec![vec![255,0].into()]',
                   'assert!(crate::community::valid_operation_key(&r.operation_id))', 'assert!(pair.0.payload==expected,')
    tests = supporting(sdk, path + '::', [
        ('mixed_receipt_sidecars_and_rollback', 'for writer in WRITERS', 'CREATE TRIGGER reject_receipt',
         'match c.local_users(42, vec![7, 8]).await', 'if reason == "directory scope changed"',
         'assert!(c.session_state.active_on(&socket))', 'assert!(db.directory_fence(USER, &scope).unwrap() == directory)',
         'value => break value.unwrap()', 'assert_eq!(count(&sql, "grants"), i64::from(granted)',
         'assert!(!matches!(user[1], crate::LocalUser::Visible { .. }))', 'assert!(retained(&sql) == req.payload)',
         'assert_eq!(stored(&db, 4), success.then(|| body(4, 5)))', 'assert!(stored(&db, 3).is_none())',
         'assert_eq!(stored(&db, 2), Some(poll))', 'assert!(calls.0.is_empty())'),
        ('held_dispatch_refusal_loss_drop_and_replacement', 'for writer in WRITERS', 'assert_eq!(e.code(), code)',
         'drop(work)', 'assert!(work.await.is_err()', 'assert!(retained(sql) == req.payload)', 'assert!(stored(db, 4).is_none())'),
        ('committed_revision_cannot_escape_account_or_session_replacement', 'for writer in WRITERS', 'Some(b"cut".as_slice())',
         'held_revision(gates.clone(), &sub)', 'replace(c, session).await', 'assert_eq!(pull.await.unwrap(), None)'),
        ('original_boundary_excludes_a_sibling_invalidated_in_flight', 'for writer in [Replace, Set, Miss, Vote, Close]',
         'db.apply_journal_page_with_scope(', 'assert!(db.cached_message_ids(USER, key).unwrap().is_empty())'),
        ('matching_withdrawal_blocks_confirmation_and_positive_siblings', 'for writer in WRITERS',
         'matches!(work.await, Err(SendError::Rpc(TinkleError::Codec(_))))',
         'matches!(work.await, Err(SendError::Conflict))', 'assert!(!db.stream_state(USER, ROOM).unwrap().valid)'),
        ('direct_disclosure_must_match_the_request_before_routing', 'for method in [rpc::SEND_REACTION, rpc::SEND_VOTE, rpc::CLOSE_POLL]',
         'let writer = Direct(method)', 'writer.disclosure(Some(m))', 'Err(SendError::Rpc(TinkleError::Codec(_)))',
         'stored(db, 4).is_some()', 'assert!(stored(db, 3).is_none())', 'assert!(accepted.is_empty(),'),
        ('wipe_after_receipt_commit_fences_final_success', 'for writer in [Vote, Close, Replace, Set, Miss]',
         'assert_eq!(stored(db, reply.message_id), Some(reply))', 'db.clear_principal(USER)', 'matches!(work.await, Err(SendError::ScopeChanged))'),
        ('wiped_cache_excludes_late_bodies_and_withdrawals', 'for writer in WRITERS', 'db.clear_principal(USER)',
         'if work.await.is_ok() { stale.push(writer); }', 'assert!( stale.is_empty(),',
         'assert_eq!(stored(db, 3), Some(body(3, 1)))', 'assert!(stored(db, 4).is_none())'),
    ], 'writer.send(', 'writer.held(')
    loss = path + '::transport_loss_after_dispatch_reopens_for_reads_only'
    fixture_body(sdk, loss)
    check_function(fixture, 'transport_loss_after_dispatch_reopens_for_reads_only',
                   'forwriterinWRITERS{timeout(Duration::from_secs(10),transport_loss(writer)).await.unwrap_or_else(')
    check_function(fixture, 'transport_loss',
                   'writer.send(&c)', 'writer.held(&mutcalls,&mutwork).await;host.suspend();leterror=work.await.unwrap_err();',
                   'matches!(&error,SendError::Rpc(e)ife.is_unknown_outcome())', 'drop(held)',
                   'Storage::open_existing(path.to_str().unwrap(),&identity)', 'assert!(retained(&sql)==request.payload)',
                   'assert_eq!(count(&sql,"community_intent_v1"),0)', 'assert_eq!(count(&sql,"engagement_dispatch_v1"),0)',
                   'ifmatches!(writer,Direct(_)){assert!(pending().is_none());assert!(!db.message_repairs_pending(USER,&deployment).unwrap());',
                   '.reserve_engagement_read(&db,&deployment,ROOM,id,read,||true)',
                   'assert_eq!((job.target.as_str(),job.message_id),(ROOM,id))',
                   'assert_eq!((job.force_reactions,job.force_poll),(reaction,!reaction))',
                   'c.start(vec![]).await.unwrap();letmutexact=false;while!exact||pending().is_some()',
                   'rpc::GET_MESSAGESifreaction&&!exact=>{assert_eq!(r.payload,p::GetMessagesRequest{target,message_ids:vec![id]}.encode_to_vec())',
                   'rpc::GET_POLL_RESULTSif!reaction&&!exact=>{assert_eq!(r.payload,p::GetPollResultsRequest{target,message_id:id}.encode_to_vec())',
                   'other=>panic!(', 'assert!(sub.next().await.unwrap().unwrap().revision>before.revision)',
                   'assert_eq!(stored(&db,id),Some(current));check_intent();assert_eq!(db.load_journal(USER,ROOM).unwrap(),Some(71))',
                   'assert_eq!(count(&sql,"recipient_updates_v1WHEREcheckpoint=X\'637574\'"),1)',
                   'assert!(matches!(r.method.as_str(),rpc::LIST_MESSAGE_REACTIONS|rpc::BATCH_GET_MESSAGE_REACTIONS))')
    tests.append(loss)
    tests.append(test_anchor(sdk, 'src/updates/engagement_repair_tests.rs::failed_engagement_reservation_blocks_all_three_writes',
        'CREATE TRIGGER fail_read', calls=('assert!(chat.vote_poll(2, vec![]).await.is_err())',
        'assert!(chat.close_poll(2).await.is_err())', '.replace_reactions(1, replacements(), true, true)', 'assert!(calls.0.is_empty())')))
    tests.append(test_anchor(sdk, 'src/updates/engagement_repair_tests.rs::dropped_or_lost_engagement_replies_rearm_exact_reads_without_replay',
        'assert_eq!(sql.execute("DELETE FROM engagement_refresh_v1", []).unwrap(), expected)',
        'assert_eq!(count(sql, "engagement_refresh_v1"), expected as i64)', calls=(
        'assert_eq!(request.method, method)', 'drop(command)', 'client.start(vec![])', 'rpc::GET_POLL_RESULTS if !reacting',
        'rpc::GET_MESSAGES if reacting', 'assert_eq!((req.target, req.message_id), (initial.target, 2))')))
    poll = test_anchor(sdk, path + '::poll_commit_rechecks_waiter_and_authority_under_sqlite_contention',
                       'sql.execute_batch("BEGIN IMMEDIATE")', 'assert_eq!(count(sql, "engagement_refresh_v1"), 1)', calls=(
                       'for writer in [Vote, Close]', 'for cancel in [true, false]', 'writer.send(c)', 'writer.held(calls, &mut work)',
                       'drop(work)', 'c.session_state.denial(socket)', 'stored(db, 2) == Some(poll_body(1, false, &[], false))'))
    rows['Messages/SendReaction']['delivery_tests'] = tests
    for method in ('SendVote', 'ClosePoll'):
        rows['Messages/' + method]['delivery_tests'] = [*tests, poll]


def reaction_evidence(sdk, row):
    owner_operation(sdk, 'chats/engagement::replace_reactions',
                    'community::engagement::prepare(&self.client,self.scope.owner,request).await?;',
                    'community::engagement::replace(self,self.scope.owner,subject,prepared).await?;')
    owner_operation(sdk, 'community/engagement::replace', 'subject.check(&attempt.caller,&attempt.scope)?;',
                    'EngagementRead::Reactions{recents}', 'Box::pin(dispatch(owner,&prepared,Some(subject))).await;'
                    'repair.complete(result).await?;delivered(&attempt.caller,owner,&attempt.scope).await')
    row['supporting_tests'] = supporting(sdk, ENGAGEMENT, [
        ('exact_reaction_retry_survives_rollback_and_conflicts_on_changed_effects', 'assert_eq!(original, request.payload)',
         'Err(SendError::Conflict)', 'chat.local_reactions(1).await.unwrap().results.unwrap().len(), 3'),
    ], 'chat.replace_reactions(1, replacements(), true, true)', 'assert_eq!(request.method, rpc::SEND_REACTION)')
    owner_operation(sdk, 'community::set_message_reaction',
                    'Ok(subject)=>returnengagement::replace(&chat,owner,subject,prepared).await,Err(E::NotFound)=>{}',
                    'engagement::reserve_uncached(&prepared.attempt,&prepared.frozen).await?;'
                    'Box::pin(engagement::dispatch(owner,&prepared,None)).await')
    owner_operation(sdk, 'community/engagement::dispatch', 'letuncached=subject.is_none();'
                    'send_checked(&attempt.caller,owner,&attempt.scope,SEND_REACTION,attempt.body.clone(),'
                    'asyncmove|message|settle(owner,prepared,subject,&message).await,).await?;'
                    'ifuncached{delivered(&attempt.caller,owner,&attempt.scope).await?;}')
    owner_operation(sdk, 'community/engagement::settle', 'ifm.target!=frozen.target||m.message_id!=frozen.message_id',
                    'subject.reply_ops(owner,m)?', '!crate::chats::visible_for(&format!("user:{owner}"),m)',
                    '!crate::chats::engagement::valid_engagement(m)', 'check_choices(m,&frozen.reactions)?;',
                    'let(live,_waiter)=tokio::sync::oneshot::channel::<()>();letscope=attempt.scope.clone();',
                    '.store(move|db,principal,source|{letcurrent=||{!live.is_closed()&&scope.check().is_ok()'
                    '&&caller.check_read_owner(owner).is_ok()};if!current(){returnErr(tinkle_sdk_storage::StorageError::CacheScopeChanged);}'
                    'matchcached{Some((fence,ops))=>fence.commit_engagement_fenced(db,&ops,Some(ReactionIntent{'
                    'source,uuid:&uuid,body:&body,refresh_recents:deployment.as_deref(),}),current,),'
                    'None=>{db.finish_community_fenced(principal,source,inc,&slot,&uuid,&body,current)}')
    storage = sdk.parent / 'tinkle-sdk-storage/src'
    # The blocking worker can lose its waiter or authorization after the initial check.
    commit = 'if!current(){returnErr(StorageError::CacheScopeChanged);}tx.commit()?;Ok(())}'
    delete = '"DELETEFROMcommunity_intent_v1WHEREprincipal=?ANDsource=?ANDslot=?ANDuuid=?ANDbody=?",'
    check_function((storage / 'updates/engagement.rs').read_text(), 'commit_engagement_fenced',
                   'self.apply_engagement(&tx,ops,reaction)?;' + commit, sync=True)
    check_function((storage / 'updates/engagement.rs').read_text(), 'apply_engagement',
                   'if!winner(true)?{returnErr(StorageError::IntentConflict);}',
                   delete + 'params![self.principal,intent.source,slot,intent.uuid,intent.body],)?!=1{'
                   'returnErr(StorageError::IntentConflict);}ifletSome(deployment)=intent.refresh_recents{'
                   'enqueue(tx,&self.principal,deployment,"",0,0)?;}}Ok(())}', sync=True)
    check_function((storage / 'community.rs').read_text(), 'finish_community_fenced',
                   'ifSelf::cache_incarnation(&tx,principal)?!=incarnation',
                   delete + '(principal,source,slot,uuid,body),)?;ifchanged!=1{returnErr(StorageError::IntentConflict);}'
                   + commit, sync=True)
    owner_operation(sdk, 'community/engagement::reserve_uncached', 'recents:request.save_to_recents==Some(true)',
                    'proof.reserve_engagement_read(db,&deployment,&key,id,read,||{active(&caller).is_ok()})?')
    owner_operation(sdk, 'community/engagement::check_choices', 'filter(|r|r.chosen)', 'if!requested.contains(',
                    '(chosen==requested.len()).then_some(()).ok_or(E::Conflict)', sync=True)
    owner_operation(sdk, 'updates/engagement::refresh_engagement', 'matchchat.subject(job.message_id,vec![]).await',
                    'Err(crate::SendError::NotFound)=>None', 'ifletSome(subject)=subject{'
                    'letrevision=subject.message.body_revision.ok_or_else(invalid)?;letresult=ifjob.force_reactions{',
                    'ifletErr(error@TinkleError::Syntra(syntra_core::SyntraError::Rpc{'
                    'code:crate::ErrorCode::PermissionDenied,..}),)=result{'
                    'self.withdraw_denied_read(owner,move|db,current|{job.commit_body(db,&scope,&subject.fence,'
                    '(revision,&subject.message.encode_to_vec()),None,current,)}).await?;returnErr(error);}'
                    'letops=ifjob.force_reactions{letbytes=result?;')
    commands = 'src/updates/engagement_command_tests.rs::'
    row['settlement_tests'] = supporting(sdk, commands, [
        ('reaction_count_cannot_narrow_in_receipt_or_sibling', 'for sibling in [false, true]', 'scalar(2, 4_294_967_297)',
         'field(4, field(7, field(1, wide)))', 'else { field(1, wide) }', 'Err(SendError::Rpc(TinkleError::Codec(_)))',
         'assert!(!db.stream_state(USER, "target:user:7").unwrap().valid)'),
        ('rejected_choice_keeps_withdrawals_not_positive_siblings', 'for cached in [false, true]',
         'reaction_update(plain(3)), removed, Change::ConversationAccessChanged(', 'assert!(retained(sql) == original)',
         'assert_eq!(db.cached_message_ids(USER, ROOM).unwrap(), expected)', 'assert!(chat.local_reactions(1).await.unwrap().results.is_none())',
         'assert_eq!(db.load_journal(USER, ROOM).unwrap(), Some(71))'),
        ('denial_while_reaction_settlement_waits_preserves_intent', 'for cached in [false, true]',
         'client.checkpoint_save.lock().await', 'client.session_state.denial(socket); drop(gate)',
         'assert!(retained(sql) == r.payload)', 'Err(SendError::ScopeChanged)', 'stored == cached.then(|| body(1, 1).encode_to_vec())'),
    ], 'client.set_message_reaction(', 'assert_eq!(r.method, rpc::SEND_REACTION)')
    owner_operation(sdk, 'updates/engagement_command_tests::held_sqlite_reaction',
                    'ifcached{chat.replace_reactions(1,replacements(),true,true).await}else{client.set_message_reaction(',
                    'assert_eq!(r.method,rpc::SEND_REACTION)', 'sql.execute_batch("BEGINIMMEDIATE").unwrap();',
                    'whileclient.checkpoint_save.try_lock().is_ok()||db.try_capture_live_message_scope(USER).unwrap().is_some()',
                    'ifcancel{drop(work);sql.execute_batch("ROLLBACK").unwrap();drop(client.checkpoint_save.lock().await);'
                    'drop(socket.engagement_dispatch.write().await);}else{client.session_state.denial(socket);'
                    'sql.execute_batch("ROLLBACK").unwrap();assert!(matches!(work.await,Err(SendError::ScopeChanged)));}'
                    'assert!(retained(sql)==r.payload);', 'assert!(stored==cached.then(||body(1,1).encode_to_vec()))',
                    'assert!(db.search_reference(&snapshot,ROOM,3).unwrap().is_none())', 'assert_eq!(count(sql,"engagement_refresh_v1"),2)')
    for event, cancel in [('denial', 'false'), ('drop', 'true')]:
        for lane, cached in [('cached', 'true'), ('uncached', 'false')]:
            anchor = commands + f'sqlite_{event}_{lane}_reaction'
            _, body = fixture_body(sdk, anchor)
            require(compact(RUST_TOKENS.sub(' ', body)) == f'held_sqlite_reaction({cached},{cancel}).await;',
                    f'review held reaction: {anchor}')
            row['settlement_tests'].append(anchor)
    row['settlement_tests'].append(test_anchor(sdk, 'src/chats/mutations/command_reply_tests.rs::'
        'reaction_sidecars_and_bodies_wait_for_slot_commit', 'for case in ["wrong choice", "rollback", "commit"]',
        'CREATE TRIGGER refuse_settlement', calls=('c.set_message_reaction(', 'users: vec![user]', 'updates: vec![addition]',
        'assert_eq!(matches!(slots[0], LocalUser::Visible { .. }), committed)', 'assert_eq!(pending, i64::from(!committed))',
        'assert_eq!(db.cached_message_ids(OWNER, KEY).unwrap(), expected)')))
    row['settlement_tests'].append(test_anchor(sdk, commands + 'malformed_engagement_sibling_preserves_independent_withdrawals_not_the_receipt',
        'assert!(!db.stream_state(USER, "target:user:7").unwrap().valid)', 'Some(b"cut".as_slice())', calls=(
        '(rpc::SEND_REACTION, 4, true)', '(rpc::SEND_REACTION, 4, false)', 'field(tag, removed(3))',
        'field(tag, joined([removed(1), removed(2)]))', 'field(tag, positive.encode_to_vec())',
        'Err(SendError::Rpc(TinkleError::Codec(_)))', 'assert_eq!(db.cached_message_ids(USER, ROOM).unwrap(), [1, 2])',
        'assert_eq!(db.load_journal(USER, ROOM).unwrap(), Some(71))')))
    row['uncached_tests'] = supporting(sdk, commands, [
        ('uncached_reaction_reserves_recents_without_granting_a_local_body', 'Err(SendError::NotFound)',
         'assert!(matches!(legacy().await, Err(SendError::Storage)))', 'assert!(r.payload == original)',
         'assert!(job.target.is_empty() && job.message_id == 0)', 'reader.refresh_engagement(42, &deployment, exact)',
         'assert!(db.cached_message_ids(USER, ROOM).unwrap().is_empty())'),
        ('uncached_reaction_repair_requires_visible_body', 'Err(SendError::Conflict)', 'assert!(retained(sql) == original)',
         'put(db, &body(1, 1))', 'reader.refresh_engagement(42, &deployment, job)', 'assert_eq!(r.method, rpc::GET_MESSAGES)',
         'assert!(chat.local_reactions(1).await.unwrap().results.unwrap()[0].chosen)'),
        ('uncached_reaction_withdrawal_defeats_matching_choice', 'Change::ConversationAccessChanged(', 'Err(SendError::Conflict)',
         'assert!(!db.stream_state(USER, ROOM).unwrap().valid)', 'assert!(db.cached_message_ids(USER, ROOM).unwrap().is_empty())'),
    ], 'client.set_message_reaction(', 'assert_eq!(r.method, rpc::SEND_REACTION)')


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
    no_retrieval = ('.call_raw(', '.search(', '.update_rpc(', '.get_messages(', '.load_history(')
    owner_operation(sdk, 'chats/messages::local_message', 'self.local_messages_by_id(vec![id]).await', forbidden=no_retrieval)
    exact = 'chats/messages::local_messages_by_id'
    owner_operation(sdk, exact, 'cache.exact_message(&key,target,id)', forbidden=no_retrieval)
    owner_operation(sdk, 'chats/messages::media_message', '.local_message_candidate(', 'cache.visible_message(',
                    forbidden=no_retrieval)
    owner_operation(sdk, 'files/viewer::message', 'caller.media_message(owner,chat,message_id).await?',
                    'Reference::Message(p::MessageFileReference{target:message.target,message_id,})', forbidden=no_retrieval)
    owner_operation(sdk, 'files/viewer::fetch', 'reference:Some(self.source.reference)',
                    '.authorize_delivery(self.source.file_id,context,&file,cancel)', 'self.check().await?', forbidden=no_retrieval)
    search = 'chats/messages::search_local_messages'
    owner_operation(sdk, search, 'self.chat_snapshot(self.chat_owner()?,rpc::SEARCH,', 'cache.search_page(',
                    forbidden=no_retrieval)
    rows['Messages/Search']['local_snapshot'] = dict(owner=search, test=test_anchor(
        sdk, 'src/chats/messages/tests.rs::connected_reads_including_misses_dispatch_no_message_calls', calls=(
            'for expected in [0, 1]', 'chat.local_message(MAX)', 'assert_eq!(exact.messages[0].is_some(), expected == 1)',
            'chat.local_messages_by_id(vec![1, MAX])', 'assert!(batch.messages[0].is_none())',
            '.search_local_messages(Default::default(), None, 2)',
            'assert_eq!(search.messages.len(), expected)', 'assert_eq!(search.revision, page.revision)',
            'c.tracked_targets().await.is_empty()',
            'received.try_recv(), Err(tokio::sync::mpsc::error::TryRecvError::Empty)')))
    rows['Messages/GetMessages']['local_snapshot'] = dict(owner=exact, test=rows['Messages/Search']['local_snapshot']['test'])
    owner_operation(sdk, unread + 'repair_unread', 'self.fetch_unread(owner,job.request())',
                    'job.commit(db,&pages,summary,&ids,||{caller.check_owner_read(Some(owner)).is_ok()})',
                    'code:syntra_core::ErrorCode::PermissionDenied,..}))=>{returnself'
                    '.withdraw_denied_read(owner,move|db,current|job.denied(db,current)).await}')
    owner_operation(sdk, unread + 'withdraw_denied_read',
                    'letauthority=self.authorization.generation()?;letwithdrawal=tokio::spawn(asyncmove{'
                    'letgate=caller.checkpoint_save.clone().lock_owned().await;crate::cache_read::read_db(move||{'
                    'let_gate=gate;withdraw(&db,&||{authority.check(&caller).is_ok()&&caller.transfer_application_fence().is_ok()'
                    '&&caller.principal.try_read().is_ok_and(|p|*p==principal)&&caller.session_state.denied()'
                    '&&caller.session_state.generation().is_some_and(|g|Arc::ptr_eq(&g,&socket))')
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
                    'valid_poll_change(&reply)', 'same_poll(old,p)', 'ifstripped!=subject.message{',
                    'job.commit_body(db,&scope,&subject.fence,(revision,&subject.message.encode_to_vec()),ops.as_ref(),',
                    'self.fetch_recent_reactions(owner)',
                    'db.commit_recent_reactions(')
    check_function((sdk.parent / 'tinkle-sdk-storage/src/updates/engagement.rs').read_text(), 'commit_body',
                   'params![p,deployment,self.target,id,self.serial],)?!=1',
                   'fence.fill_poll_tx(&tx,id,before.0,before.1,&row.proto)?;',
                   'fence.apply_engagement(&tx,ops,None)?;',
                   'if!current(){returnErr(StorageError::CacheScopeChanged);}tx.commit()?;', sync=True)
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
    owner_operation(sdk, module + 'is_channel', 'mutation_response::exact_fields(".tinkle.v1.Chat",&row.proto).ok()?;'
                    'letroom=p::Chat::decode(row.proto.as_slice()).ok()?;', 'ifroom.chat_id!=row.chat_id{returnNone;}',
                    'p::ChatType::Group=>Some(false),p::ChatType::Channel|p::ChatType::Broadcast=>Some(true),_=>None', sync=True)
    owner_operation(sdk, module + 'channel_selection', '!(1..=MAX_MESSAGE_IDS_PER_REQUEST).contains(&ids.len())',
                    'id<=0||!seen.insert(id)', 'row.as_ref().and_then(is_channel)!=Some(true)',
                    '(method!=rpc::DELETE_CHANNEL_MESSAGES).then_some(ids[0])',
                    'letSome(anchor)=cache.exact_message(&key,target,mid)?else{returnOk(None);}',
                    'ifmethod==rpc::DELETE_CHANNEL_HISTORY{through_seq=Some(anchor.accept_seq);}',
                    'tokio::select!{biased;_=token.cancelled()=>returnErr(cancelled()),'
                    '_=generation.closed.cancelled()=>returnErr(super::closed()),result=snapshot=>result?.ok_or_else(invalid)?,}',
                    'channel_reads:Some(ChannelReads{ids:ids.to_vec(),through_seq,})')
    owner_operation(sdk, 'chats/mutations::mutate', 'generation.channel_dispatch.clone().read_owned()',
                    'repair.channel_reads.clone_from(&channel_reads)', 'let_keep=(permit,producer,dispatch);',
                    'fence.reserve_channel_work(&store,&deployment,&key,&reads,true,current)',
                    'letscope=(owner,proof);worker.apply_message_updates(Some(scope.clone()),&updates,&mgr).await;'
                    'worker.apply_sender_receipts(Some(&scope),&updates).await;', 'repair.rearm().await?;',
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

    require('#[path="channel_receipt_tests.rs"]modreceipts;' in compact(flow_source(fixture)), 'missing channel receipts module')
    rows[key]['receipt_test'] = test_anchor(sdk, 'src/chats/mutations/channel_receipt_tests.rs::'
        'compatibility_count_uses_distinct_ids_and_keeps_only_withdrawals_on_error', calls=(
        'for count in [Some(2), Some(-1), None, Some(0), Some(1)]', 'delete(vec![ID, ID])',
        'api.delete_channel_messages(request.clone())', 'let valid = matches!(count, Some(0 | 1))',
        'vec![removed(9), lost]', 'vec![positive, removed(ID)]', 'assert_eq!(result.unwrap(), response)',
        'Err(TinkleError::Codec(_))', 'assert_eq!(db.cached_message_ids(OWNER, ROOM).unwrap(), expected)',
        'db.stream_state(OWNER, KEY).unwrap().valid, valid || count.is_none()', 'assert!(calls.is_empty())'))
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
    owner_operation(sdk, 'services::call_checked', 'caller.call_raw(method,buf,remaining).await')
    owner_operation(sdk, 'client::call_raw', 'self.call_raw_cancellable(method,payload,timeout_ms,&CancelToken::new())')
    owner_operation(sdk, 'client::call_raw_cancellable', 'self.call_initialized(method,payload,timeout_ms,token)')
    owner_operation(sdk, 'updates/unread::supervise_chat_lists', 'Box::pin(reader.run_channel_repairs(&generation))')
    owner_operation(sdk, 'updates/channel::run_channel_repairs', 'generation.channel_dispatch.write().await',
                    'db.next_channel_repair(&format!("user:{owner}"),&scope,after)', 'self.refresh_channel(owner,job).await')
    owner_operation(sdk, worker, '!crate::chats::is_channel(job.room()).ok_or_else(invalid)?',
                    'letids=job.ids();', 'p::GetChannelMessagesRequest{channel_id:job.room().chat_id,message_ids:ids,};letids=&request.message_ids;',
                    '.exact_messages(owner,&key,&ids,2*1024*1024).await?;', 'caller.cache_read_admission(GET_MESSAGES,&principal).is_ok()',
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
                   'assert_eq!(get.message_ids,ids);returntx;}rpc::GET_DIALOGS=>reply(tx,p::GetDialogsResponse::default()),'
                   'method=>answer_history(method,tx),}')
    check_function(fixture, 'answer_history', 'matchmethod{rpc::GET_HISTORY=>reply(tx,p::GetHistoryResponse{'
                   'more_available:Some(false),..Default::default()},),rpc::LIST_MESSAGE_CHANGES=>reply(tx,'
                   'p::ListMessageChangesResponse{more_available:Some(false),..Default::default()},),_=>panic!(', sync=True)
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
    chats = compact(flow_source((sdk / 'src/chats.rs').read_text()))
    require('modactivity;' in chats and 'pubuseactivity::*;' in chats and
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


def account_read_workers(sdk, rows, reopen):
    # The public network readers also have independent execution fixtures.
    # Preserve those owners; the admitted display path follows these workers.
    owner_operation(sdk, 'account_sync::drive', 'directory::sync(client,owner,&mutdirectory).await')
    owner_operation(sdk, 'directory/refresh::sync', 'turn(client,owner,state).await?')
    owner_operation(sdk, 'directory/refresh::turn', 'scan_blocks(&mutscope).await',
                    'refresh_basic(&mutscope,&basic).await', 'refresh_extended(&mutscope,extended).await?')
    for key, worker, fetch, commit, local, read in [
        ('Contacts/GetContacts', 'directory/refresh::turn', '.remote(caller.load_contacts(owner))',
         'Write::Contacts(Some(list.encode_to_vec()),ids)', 'directory::local_contacts', 'db.directory_lists(key)?.contacts'),
        ('Contacts/GetSaved', 'directory/refresh::turn', '.remote(caller.load_saved_contacts(owner))',
         'Write::Saved(Some(saved(list)))', 'directory::local_saved_contacts', 'db.directory_lists(key)?.saved'),
        ('Contacts/GetBlocked', 'directory/refresh::scan_blocks', '.remote(caller.load_blocked_peers(scope.owner,offset,100))',
         'offset>=rows.count', 'directory::local_blocked_peers', 'blocks(db.directory_lists(key)?,owner)?'),
        ('Users/GetUsers', 'directory/refresh::refresh_basic', '.remote(caller.load_users(scope.owner,ids.to_vec()))',
         'scope.commit_basic(rows).await?', 'directory::local_users', 'db.directory_peers(key,&ids)?'),
        ('Users/GetUserComplete', 'directory/refresh::refresh_extended', '.remote(caller.load_user_profile(scope.owner,id))',
         'scope.commit(Write::Users(vec![row])).await?', 'directory::local_user_profile', 'self.account().owner_details(owner).await'),
        ('Account/GetContentSettings', 'preferences::refresh', '.load_sensitive_content(self.owner)',
         'content(state)', 'preferences::local_sensitive_content', 'local(self.client,owner,CONTENT,'),
        ('Account/GetSessions', 'session::review_loop', 'account.get_sessions()', 'write.commit(demand)',
         'preferences::local_session_summaries', 'local(self.client,owner,SESSIONS,'),
    ]:
        owner_operation(sdk, worker, fetch, commit)
        owner_operation(sdk, local, read, forbidden=('.remote(', '.load_', '.call(', '.request_sync(', '.update_rpc('))
        rows[key].update(repair_owner=worker, local_reader=local, local_reopen_test=reopen)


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
    check_function(fixture, 'check_local', 'client.local_contacts(OWNER,', '.local_saved_contacts(OWNER,',
                   'client.local_is_blocked(OWNER,PEER)', 'client.local_users(OWNER,vec![PEER,99])',
                   'client.local_user_profile(OWNER,PEER)', 'account.local_sensitive_content(OWNER)',
                   'privacy.fresh,fresh', 'notifications.value.preview,Some(false)',
                   'devices.value[0].current', 'account.local_session_summaries(91).await.is_err()')
    reopen = test_anchor(sdk, ACCOUNT_STATE + 'background_commits_survive_reopen_and_local_reads_never_retrieve',
                         'application_calls, calls', 'assert_eq!(remaining, 0)',
                         calls=('reader.restore_active_enrollment(store)', 'check_local(&reader, false)', 'reader.logout()'))
    account_read_workers(sdk, rows, reopen)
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
        owner_operation(sdk, reader, f'local(self.client,owner,{slot},',
                        forbidden=('.call(', '.update_rpc(', '.refresh(', '.request_sync('))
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


def durable_writer_evidence(sdk):
    for name, call in [('send_text', '.send_text(self.writer_target()?,text)'),
                       ('send_authored', '.submit_authored(self.scope.owner,target,input)'),
                       ('send_daily_reply', 'p::target::Kind::UserId(author_id)'),
                       ('send_attachments', '.send_prepared_attachments(self.scope.owner,target,keys)'),
                       ('attachment_action', 'Some((&operation_id,revision))')]:
        owner_operation(sdk, 'chats/writers::' + name, call, 'self.writer_target()?')
    owner_operation(sdk, 'sending/attachments::admit_attachment_writer',
                    'check_writer_origin(&c.scope,&origin)', 'held.encode_to_vec()!=bytes',
                    'returnc.adopt(selector,receipt_only,Some(lane)).await;', 'db.check_attachment_inventory(',
                    forbidden=('attempt(', 'enqueue_', 'query_selector('))
    owner_operation(sdk, 'sending/attachments::adopt',
                    'db.admit_attachment_import(p,s,import,receipt_only,validate,|m,b|{inventory_conflicts(lane,m,b)})')
    owner_operation(sdk, 'sending/retained_edit::prepared_sources', 'crate::files::transfer_namespace(',
                    'keys[..index].contains(k)', 'retained(db,p,s,&namespace,key)', forbidden=('upload_',))
    owner_operation(sdk, 'sending/schedules::schedule_inspect', '.schedule(&scope,owner,target,id)',
                    forbidden=('.messages()', '.advance(', 'resume_scoped('))
    owner_operation(sdk, 'sending/schedules::schedule_command', 'snapshot.revision!=revision',
                    '!snapshot.can_change', 'schedule.advance(&scope,intent,None).await?;scope.check_action()?;',
                    'idempotency_keys:vec![schedule.key]', 'api.cancel_scheduled_messages(',
                    '.edit_message(', 'let[descriptor]=messages.as_slice()else', 'schedule.validate(&row)?;',
                    forbidden=('resume_scoped(', '.send_message('))
    owner_operation(sdk, 'sending/schedules::schedule_dismiss', '!schedule.snapshot()?.can_dismiss',
                    's.dismiss_schedule(p,&schedule.job,&bytes)', forbidden=('.messages()',))
    owner_operation(sdk, 'actions/visual_job::restore_visual_job', 'check_writer_origin(&scope,&origin)',
                    'import.map_or(Load::Reopen,Load::Adopt)', forbidden=('Load::Prepare', 'run_action'))
    owner_operation(sdk, 'actions/visual_job::install', 'db.prepare_visual_job(', 'live.payload!=job.payload',
                    'db.adopt_visual_job(', 'new.follows(old)', 'self.confirm(&request).await?',
                    forbidden=('run_action', '.attempt('))
    owner_operation(sdk, 'actions/visual_job::execute', 'self.confirm(&request).await?;', 'self.scope.check_action()?',
                    'Box::pin(self.scope.client.sending().run_action::<A>(&self.scope,self.job,query,cancel,Some(token),))')
    owner_operation(sdk, 'actions/visual_job::cancel', 'db.cancel_prepared_visual(', 'self.run(true,true).await')
    require('mod writers;' in flow_source((sdk / 'tests/authored_legacy.rs').read_text()) and
            '../attachment_tests.rs' in (sdk / 'src/chats/remote/tests.rs').read_text(), 'missing writer fixtures')
    fixture = (sdk / 'tests/authored_legacy/writers.rs').read_text()
    check_function(fixture, 'connect', 'security.mode=Mode::Returning', 'log.calls.push(call)',
                   'writer.check_wire(', 'Response::Deny(code)', 'log.effects.insert(key)')
    check_function(fixture, 'exercise', 'assert!(log.effects.is_empty())', 'writer.submit(&chat,true)',
                   'State::AcceptedWithheld', 'chat.resume_text(', 'log.calls[0].payload==log.calls[1].payload',
                   'assert_eq!(log.effects.len(),1)')
    check_function(fixture, 'chat_commands_count_denials_and_retry_only_the_original_after_loss',
                   'Writer::Reply(Some(ROOT))', 'Writer::Poll', 'Writer::Daily', 'Response::Lose',
                   'Response::Deny(', 'exercise(writer,response)')
    test_anchor(sdk, 'tests/authored_legacy/writers.rs::invalid_daily_destinations_never_dispatch_and_signed_text_resumes_exactly',
                calls=('chat.send_daily_reply(', 'ledger.lock().unwrap().calls.is_empty()', 'chat.resume_text(id)', 'i64::MIN'))
    test_anchor(sdk, 'tests/authored_schedules.rs::lost_change_reopens_lookup_only_and_terminal_readback_fences_dismissal',
                calls=('send.schedule_reschedule(', 'current.requested_due, Some(DUE + 1)', 'send.schedule_cancel(',
                       'current.cancel_requested && !current.can_change', 'send.schedule_dismiss('))
    test_anchor(sdk, 'tests/authored_schedules.rs::pending_edit_preserves_original_and_processing_cannot_regress_or_dismiss',
                calls=('send.schedule_lookup(', '!processing.can_change && !processing.can_dismiss',
                       'delivered.state, State::Delivered', '.get_messages('))
    test_anchor(sdk, 'src/updates/settlement_tests.rs::recovered_authored_schedule_confirms_submission_without_history_or_retry_after_reopen',
                calls=('reader.update_step(pass, true)', 'sending.retry_authored_send(',
                       '!authored[0].can_retry && !authored[0].can_dismiss', 'db.cached_message_ids(USER, ROOM)'))
    test_anchor(sdk, 'src/updates/settlement_tests.rs::nonpending_recovery_supersedes_lost_schedule_changes_without_granting_dismissal',
                calls=('reader.update_step(pass, true)', 'current.requested_due, None',
                       '!current.cancel_requested && !current.can_change && !current.can_dismiss'))
    test_anchor(sdk, 'src/chats/attachment_tests.rs::completed_photos_keep_selection_order_and_fence_replaced_attachment_actions',
                calls=('chat.send_attachments(selection())', 'rpc::SEND_ALBUM', 'accepted(&keys)',
                       'chat.attachment_action(Lane::Media, id, revision, Command::Cancel)'))
    test_anchor(sdk, 'src/chats/attachment_tests.rs::attachment_writer_requires_exact_origin_and_receipt_without_selector_dispatch',
                calls=('admit(Some(&record), true)', 'assert!(!snapshot.can_retry)', 'rpc::GET_SEND_STATUS',
                       'settled.state, State::ActionSucceeded'))
    test_anchor(sdk, 'src/actions/visual_job_tests.rs::prepared_cancellation_survives_mirror_cleanup_without_a_remote_receipt',
                calls=('stale.cancel()', 'retained.snapshot()', 'retained.check()', 'stale.dismiss()'))
    test_anchor(sdk, 'src/chats/attachment_tests.rs::visual_preparations_reuse_exact_uploads_and_never_submit_on_inspection',
                calls=('prepare_photo(', '.prepare_room_photo(', '.restore_visual_job(', '.upload_sticker_image(',
                       'begin.sha256.as_deref()', 'assert!(calls.try_recv().is_err())'))


def transfer_evidence(sdk, rows):
    durable_writer_evidence(sdk)
    fixtures = 'src/files/transfers/tests.rs::'
    require('mod transfers;' in flow_source((sdk / 'src/files.rs').read_text()) and
            'mod tests;' in flow_source((sdk / 'src/files/transfers.rs').read_text()), 'missing transfer fixture module')
    tests = (sdk / 'src/files/transfers/tests.rs').read_text()
    check_function(tests, 'begin', 'request::<p::BeginUploadRequest>(rpc::BEGIN_UPLOAD)', 'q.size_bytes,SOURCE.len()asi64')
    check_function(tests, 'started', 'self.begin().await', 'rpc::UPLOAD_PART', 'part.upload_id,SESSION',
                   'part.data.as_ref(),&SOURCE[..65536]', 'token.cancel()', 'self.client.local_transfers(OWNER)')
    check_function(tests, 'file', 'self.hold_delivery(reference).await', 'ifdeny_last', 'Outcome::Error(',
                   'answer(tx,file_info())')
    check_function(tests, 'file_request', 'rpc::GET_FILE_INFO', 'q.file_access_context,context', 'q.file_id,77')
    check_function(tests, 'hold_delivery', 'answer(self.file_request(context).await,file_info())', 'rpc::DOWNLOAD_PART',
                   'part.file_access_context,context', 'part.offset,offsetasi64', 'self.file_request(context).await}')
    owner_operation(sdk, 'files::upload_path_run', 'scope.claim_upload_job(', 'caller.begin_upload(',
                    'caller.upload_part(', 'caller.complete_upload(', 'verify_file_proof(&file,size,&source.digest)?')
    owner_operation(sdk, 'files::upload_snapshot', '.get_upload_status(', 'response.size_bytes!=size',
                    'expiry!=response.expires_at', '!seen.insert(t.clone())')
    owner_operation(sdk, 'sending/upload_origin::adopt_upload', 'check_writer_origin(&scope,&origin)',
                    'record.enrollment_scope!=deployment', 'upload_proof(&begin,&record.source_sha256)',
                    'db.adopt_upload(', forbidden=('.begin_upload(', '.upload_part(', '.complete_upload('))
    test_anchor(sdk, 'src/chats/attachment_tests.rs::unscoped_upload_requires_the_exact_protected_origin_before_explicit_status',
                'include_str!("../../tests/fixtures/retained-upload.json").trim()',
                calls=('assert_eq!( proof, include_str!(', 'sending.adopt_upload(', 'assert!(calls.try_recv().is_err())', 'files::GET_UPLOAD_STATUS',
                       'window.transfers[0].confirmed_bytes, 0'))
    owner_operation(sdk, 'files/transfers::select', 'proof.commit(', 'db.select_upload(')
    owner_operation(sdk, 'files/transfers::dispatch', 'caller.message_read_scope(rpc::ABORT_UPLOAD)',
                    'attempt.track_handoff(self.handed_off.clone())', 'AbortUploadRequest{upload_id}.encode_to_vec()',
                    '.channel_attempt(payload,30_000,&CancelToken::new())',
                    'mutation_response::validate(rpc::ABORT_UPLOAD,&bytes)', 'AbortUploadResponse::decode(',
                    '!self.handed_off.load(Ordering::SeqCst)||refused')
    owner_operation(sdk, 'files/transfers::upload_action', 'AbortReservation::select(', '.dispatch(&caller,owner,job.upload_id.clone())',
                    'upload_snapshot(&caller,&job.upload_id,upload.total,upload.part_size)', 'scope.save_upload_job(',
                    forbidden=('.upload_part(', '.complete_upload(', '.begin_upload('))
    owner_operation(sdk, 'files/viewer::fetch', '.download_artifact(', '.authorize_delivery(', 'self.check().await?')
    owner_operation(sdk, 'files/viewer::open_media', 'self.watch_publication_invalidation(owner,Kind::Daily,daily_id)',
                    'self.watch_publication_invalidation(owner,Kind::Post,post_id)', '_=&mutinvalidated=>',
                    'generation.sticker_viewers.subscribe()', '_=changes.changed()=>{}',
                    'Access::capture(self,owner,reference)', 'access.fetch(true,&cancel)', 'Duration::from_secs(30)',
                    'RuntimeLease(Arc::downgrade(&lease))', 'tokio::time::sleep_until(deadline).await',
                    '_=&mutinvalidated=>{},_=expiry=>{}', 'drop(guard)')
    owner_operation(sdk, 'files/viewer::claim', 'self.uri!=uri', 'self.claimed.swap(true,Ordering::AcqRel)',
                    'digest!=file.digest', 'access.check().await?', 'Instant::now()>=self.expires')
    owner_operation(sdk, 'files/viewer::wait_for_invalidation', 'self.waiting.swap(true,Ordering::AcqRel)',
                    'RevokeOnDrop(Some(self))', 'result=access.check()=>ifresult.is_err()', 'file.invalidated().await',
                    'generation.account_updates.read_wakes()', 'manager.action_wakes()', '_=wake.changed()=>{}',
                    '_=directory.changed(),ifimage=>{}', '_=settings.changed(),ifimage=>{}',
                    '_=catalog.changed(),ifimage=>{}', '_=actions.changed(),ifimage=>{}', forbidden=('time::sleep(',))
    require('mod viewer;' in flow_source(tests), 'missing viewer lifetime fixtures')
    viewers = 'src/files/transfers/tests/viewer.rs::'
    lifetime = [
        test_anchor(sdk, viewers + 'cancelled_preview_never_checkpoints_or_replaces_verified_metadata',
                    calls=('cancel.cancel()', 'assert!(!path.exists())', 'during.transfers, before.transfers',
                           'after.transfers, before.transfers')),
        test_anchor(sdk, viewers + 'same_item_leases_are_not_interchangeable_and_expiry_purges_unclaimed_bytes',
                    calls=('first.claim(second.uri()).await.is_err()', 'assert!(!other.exists())',
                           'advance(Duration::from_secs(31))', 'first.claim(first.uri()).await.is_err()')),
        test_anchor(sdk, viewers + 'runtime_shutdown_releases_an_unclaimed_preview_even_with_retained_handles',
                    calls=('runtime.shutdown_timeout(BUDGET)', 'assert!(!path.exists())')),
        test_anchor(sdk, viewers + 'post_withdrawal_purges_playback_after_claim_deadline_with_a_parked_waiter',
                    calls=('lease.wait_for_invalidation()', 'advance(Duration::from_secs(31))',
                           'assert!(lease.is_current() && path.exists())', 'caller.stop_publication_viewer(Kind::Post, 12)',
                           'while path.exists()', 'assert!(!lease.is_current())', 'timeout(BUDGET, wait)')),
        test_anchor(sdk, viewers + 'session_denial_interrupts_held_file_authorization_without_a_peer_reply',
                    calls=('peer.hold_delivery(', 'c.session_state.denial(', 'assert!(!path.exists())')),
        test_anchor(sdk, viewers + 'held_file_authorization_cannot_outlive_message_or_cache_replacement',
                    calls=('peer.hold_delivery(', 'db.clear_principal(', 'seed(&db, 2)', 'assert!(!path.exists())')),
        test_anchor(sdk, viewers + 'sticker_withdrawal_interrupts_the_held_read_without_a_file_or_a_second_lookup',
                    calls=('c.open_media(OWNER, reference', 'query.message_reference.is_none()',
                           'Change::StickerAssetChanged(', 'assert!(peer.calls.try_recv().is_err())')),
        test_anchor(sdk, viewers + 'images_bind_exact_identity_version_and_preserve_frozen_representations',
                    calls=('lease.claim(lease.uri())', 'transfers.transfers[0].representation_revision, revision',
                           'Change::StickerAssetRepresentationChanged(', 'assert!(!lease.is_current())',
                           'Change::UserChanged(change)', 'assert!(!lease.is_current() && !path.exists())',
                           'assert!(!path.exists())', 'assert!(opened.is_err())')),
    ]
    owner_operation(sdk, 'files::fetch_disk', 'caller.download_part(', 'validate_download_part(',
                    'verify_file_proof(&file,offset,', '.save_job(job,facts,')
    progress = fixtures + 'progress_survives_offline_reopen_and_only_explicit_abort_reaches_server'
    interrupted = test_anchor(sdk, fixtures + 'lost_abort_is_reserved_before_dispatch_and_completion_can_win',
                              calls=('TransferPhase::AbortUnconfirmed', 'client.check_file_upload(OWNER, row.id)',
                                     'result.phase, TransferPhase::Complete'))
    refused = test_anchor(sdk, fixtures + 'refused_abort_requires_a_fresh_explicit_command_after_reopen',
                          calls=('client.abort_file_upload(', 'ErrorCode::FailedPrecondition',
                                 'current.can_abort && current.revision > row.revision', 'TransferPhase::Aborted'))
    malformed = test_anchor(sdk, fixtures + 'contradictory_status_pages_never_suppress_a_part_or_advance_progress',
                            calls=('peer.begin().await', 'result.await.unwrap().is_err()', 'peer.calls.try_recv().is_err()'))
    for method in ('BeginUpload', 'UploadPart', 'GetUploadStatus'):
        managed_application(sdk, rows, 'Files/' + method,
                            'files::upload_snapshot' if method == 'GetUploadStatus' else 'files::upload_path_run',
                            'committed-transfer-progress', progress, 'row.total_bytes, 65537', 'row.confirmed_bytes, 1',
                            calls=('peer.started().await', 'peer.client.local_transfers(OWNER)', 'watch.stop()'),
                            support=(malformed,))
    managed_application(sdk, rows, 'Files/CompleteUpload', 'files::upload_path_run', 'verified-upload',
                        fixtures + 'unknown_completion_checks_original_snapshot_without_a_second_commit',
                        'q.upload_id, SESSION', 'q.sha256.unwrap().as_ref(), crate::sha256(SOURCE)',
                        calls=('rpc::COMPLETE_UPLOAD', 'tx.send(unavailable())', 'peer.status(None).await',
                               'result.await.unwrap().unwrap(), complete()', 'TransferPhase::Complete'))
    managed_application(sdk, rows, 'Files/AbortUpload', 'files/transfers::upload_action', 'remote-abort',
                        progress, 'aborted: true', calls=('client.abort_file_upload(', 'rpc::ABORT_UPLOAD', 'q.upload_id, SESSION',
                                         'result.phase, TransferPhase::Aborted', 'assert!(!result.can_abort)'),
                        support=(interrupted, refused))
    denied = test_anchor(sdk, fixtures + 'profile_room_and_sticker_have_independent_last_range_rechecks',
                         calls=('client.open_media(', 'peer.file(expected, true).await', 'assert!(result.is_err())'))
    for method, owner in [('GetFileInfo', 'files::download_info'), ('DownloadPart', 'files::fetch_disk')]:
        managed_application(sdk, rows, 'Files/' + method, owner, 'reference-bound-download',
                            fixtures + 'explicit_download_and_offline_trim_never_confuse_completion_with_access',
                            'row.representation_revision, Some(1)',
                            calls=('c.download_media(', 'peer.message()', 'assert!(row.available)',
                                   'c.trim_media_cache(OWNER, 0)', 'assert!(!row.available)'), support=(denied, *lifetime))
    owner_operation(sdk, 'updates/settlement::apply_sender_receipts', 'Requests::check_receipts(',
                    'proof.settle_sender_receipts(', forbidden=('.update_step(', '.resume_scoped('))
    for case, calls in [
        ('live_acceptance_before_or_after_reply_preserves_counters_and_exact_preview',
         ('accept(c, calls, KEY, ID)', 'projection(c, S::Dispatching, None)', 'db.load_journal(USER, ROOM)')),
        ('command_receipt_after_uncertainty_survives_restart_and_recipient_replay',
         ('projection(c, S::Unconfirmed, None)', 'sending.resume_text(', 'c.update_step(pass, true)')),
    ]:
        test_anchor(sdk, 'src/updates/settlement/sender_tests.rs::' + case, calls=calls)


def publication_access_evidence(sdk, rows, record):
    owner = 'publication_viewer/access::publication_file'
    owner_operation(sdk, owner, 'self.arm_publication(owner,kind,item)?', 'caller.call_initialized_tracked(',
                    'disclosure(&wire,owner,kind,item,file_id)', 'file.verify(true).await?',
                    'caller.stop_publication_viewer(kind,item).await')
    owner_operation(sdk, 'publication_viewer/access::verify', 'db.check_publication_file(&evidence,exact,',
                    'self.inbox.fenced(self.evidence.scope)', 'tokio::time::Instant::now()>=t')
    owner_operation(sdk, 'publication_viewer::fenced', 'pending.failed', 'hint.affects(target)', sync=True)
    owner_operation(sdk, 'publication_viewer/access::disclosure', 'v.daily_id==item', 'v.post_id==item',
                    'validate_media(&entry)?', 'entry.file_id==file_id', 'Some(_)ifauthor==owner=>None', sync=True)
    require('mod access_tests;' in flow_source((sdk / 'src/publication_viewer_tests.rs').read_text()),
            'missing publication access fixtures')
    tests = 'src/publication_viewer/access_tests.rs'
    source = (sdk / tests).read_text()
    test_anchor(sdk, tests + '::held_removals_fence_only_the_matching_kind_and_item',
                calls=('poll!(&mut removal).is_pending()', 'held.check().await.unwrap()',
                       'fresh.check().await.unwrap()', 'assert!(replies.try_recv().is_err())'))
    check_function(source, 'open', 'support::accept_with_security(', 'security.mode=sc::Mode::Returning',
                   'r.payload,p::GetPostRequest{post_id:ID}.encode_to_vec()',
                   'r.payload,p::GetDailyRequest{daily_id:ID}.encode_to_vec()')
    check_function(source, 'read', 'client.publication_file(42,kind,ID,file)', 'socialservice::GET_DAILY',
                   'socialservice::GET_POST', 'reply.send(outcome)')
    floors = test_anchor(sdk, tests + '::unwatched_removal_and_reply_floor_survive_reopen_without_a_recipient_cut',
                         calls=('host.host.notify(removed(ID))', 'client.close().await', 'open(&dir).await',
                                'daily(42, revision, 1700000000)', 'post(ID, u64::MAX - 1)', 'thumb.revision, u64::MAX'))
    expiry = test_anchor(sdk, tests + '::daily_deadline_survives_a_detached_wait_and_needs_no_live_hint',
                         calls=('active.invalidated()', 'tokio::time::advance(', 'active.check().await.is_err()'))
    playing = test_anchor(sdk, 'src/files/transfers/tests/viewer.rs::post_withdrawal_interrupts_held_authorization_and_purges_before_or_during_playback',
                          calls=('peer.hold_delivery(Reference::PostId(12))', 'caller.stop_publication_viewer(Kind::Post, 12)',
                                 'lease.wait_for_invalidation()', 'assert!(!path.exists())'))
    record('Social/GetDaily', owner, tests + '::a_gap_retires_active_daily_delivery_and_requires_a_new_exact_read',
           'Kind::Daily', 'assert!(active.check().await.is_err())', 'assert!(!fresh.video)', app=True,
           trigger='read(', calls=('daily(7, 1, published)', 'client.set_principal_user_id(43)', 'fresh.check().await.is_err()'))
    record('Social/GetPost', owner, tests + '::held_read_denial_and_changed_identity_cannot_release_files',
           'Kind::Post', 'assert!(held.is_err())', 'PermissionDenied', app=True,
           calls=('post(ID - 1, 2)', 'post(ID, 3)', 'main.check().await.is_err()'))
    for key, extra in [('Social/GetDaily', expiry), ('Social/GetPost', playing)]:
        rows[key].update(application_scope='exact-publication-file', supporting_tests=[floors, extra])


def session_evidence(sdk, rows, reopen):
    require('mod session_review_tests;' in (sdk / 'src/lib.rs').read_text(), 'missing session review tests')
    fixture = (sdk / 'src/session_review_tests.rs').read_text()
    check_function(fixture, 'accept', 'accountservice::GET_SESSIONS=>', 'GetSessionsResponse{sessions:snapshot}',
                   'ConfirmSessionRequest::decode(bytes.as_slice()).unwrap().session_id,OTHER',
                   'RevokeSessionRequest::decode(bytes.as_slice()).unwrap().session_id,OTHER', '_=>assert!(bytes.is_empty())')
    check_function(fixture, 'ready', 'client.subscribe_session_state()', 'review(&stream).await.sessions,Some(sessions())')
    owner_operation(sdk, 'session::start_review', 'coordinator.review_loop(caller)', sync=True)
    owner_operation(sdk, 'retirement::advance', 'session.retire_review_source(self.revision);}'
                    'self.revision=self.revision.wrapping_add(1);', sync=True)
    owner_operation(sdk, 'session::retire_review_source', 'self.submit(Transition::ReviewSourceRetired(revision));', sync=True)
    owner_operation(sdk, 'session::review_loop', 'account.get_sessions()', 'self.review_current(&generation,demand)',
                    'ifgeneration.source_revision!=client.retirement.revision(){continue;}'
                    'letcaller=client.for_session_generation(generation.clone());',
                    'self.submit(Transition::Review(generation.clone(),demand,sessions))', 'r.prepare(&sessions)',
                    'write.commit(demand)')
    owner_operation(sdk, 'session::apply', 'Transition::ReviewSourceRetired(revision)'
                    'ifself.generation.as_ref().is_some_and(|g|g.source_revision==revision)=>{'
                    'self.state.sessions=None;self.dirty=false;self.demand=self.demand.saturating_add(1);}',
                    'Transition::Review(generation,demand,sessions)ifself.active_on(&generation)&&self.demand==demand=>{'
                    'self.state.sessions=Some(sessions);}', sync=True)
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
    queued = test_anchor(sdk, REVIEW + 'source_withdrawal_replaces_unread_review_before_socket_teardown', calls=(
        'let unread = client.subscribe_session_state().await.unwrap(); client.invalidate_retirement_binding().await; '
        'assert!(client.is_connected().await); let withdrawn = unread.next().await.unwrap();',
        'assert!(withdrawn.sessions.is_none())', 'assert_eq!(withdrawn.reason, None)',
        'assert_eq!(late.next().await.unwrap(), withdrawn)', 'assert_eq!(state.reads.load(Ordering::SeqCst), 1)'))
    managed_application(sdk, rows, 'Account/GetSessions', 'session::review_loop', 'automatic-session-review',
                        REVIEW + 'startup_read_dirty_race', 'snapshot.sessions, Some(sessions())',
                        'state.reads.load(Ordering::SeqCst), 2', 'state.max_reads.load(Ordering::SeqCst), 1',
                        'late.next().await.unwrap(), snapshot', calls=('hint(&server.host)', 'client.subscribe_session_state()'),
                        support=[retry, summaries, reopen, queued])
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
    test_anchor(sdk, INSTALL, 'assert_eq!(client.principal().await, "unknown")',
                '[(Mode::Bootstrap, method, _)] if method == "/tinkle.v1.AuthService/SendCode"')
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
    acknowledgments = ('MarkHistoryRead', 'ReadThread', 'ReadMentions', 'ReadReactions')
    reads = ['m::' + snake(method).upper() for method in acknowledgments]
    branches = ['|'.join('ch::' + snake(method).upper() for method in channel) + '=>2,', '|'.join(reads) + '=>2,']
    chat_commands = {
        1: ('SetDraft', 'SetDialogPin', 'MoveDialogToSpace'),
        2: ('DeleteMessages', 'SetMessagePin', 'UnpinAllMessages'),
        4: ('EditMessage',),
        6: ('DeleteHistory',),
    }
    for tag, commands in chat_commands.items():
        branches.append('|'.join('m::' + snake(method).upper() for method in commands) + f'=>{tag},')
    for tag in (2, 3, 4):
        branches.append('|'.join(f'{service[0].lower()}::{snake(method).upper()}'
                                for service, field, names in groups if field == tag
                                for method in names.split()) + f'=>{tag},')
    module = 'service_catalog/mutation_response::'
    owner_operation(sdk, module + 'validate', 'letupdates=matchmethod{' + ''.join(branches) + '_=>returnOk(()),};',
                    'forframeinordinary_updates(method,bytes,true)?',
                    'validate_update_selectors(frame).map_err(|_|invalid())?;',
                    'ifmatches!(tag,1..=3|7|8|12|15|27){exact(".tinkle.v1.Update",frame,0,false)?;}',
                    'count==4096', 'update_layout(&update_fields)?;',
                    'exact(".tinkle.v1.Update",update,0,false)?;', 'exact_fields(&name,&receipt)', sync=True)
    owner_operation(sdk, module + 'exact_fields',
                    'wire::validate_message(name,bytes).map_err(|_|invalid())?;exact(name,bytes,0,true)', sync=True)
    owner_operation(sdk, module + 'ordinary_updates', 'validate_receipt&&matches!(method,m::SEND_REACTION|m::SEND_VOTE|m::CLOSE_POLL)',
                    'ifseen_message||kind!=WireType::LengthDelimited', 'exact(".tinkle.v1.Message",body(&mutwire)?,0,false)?;', sync=True)
    owner_operation(sdk, module + 'exact', 'field.label!=Some(3)&&!fields.insert(tag)',
                    'field.oneof_index.is_some_and(|i|!oneofs.insert(i))', 'depth+1,receipt,',
                    'WireType::Varint=>scalar(field,decode_varint(&mutwire).map_err(|_|invalid())?,receipt,)?',
                    'matches!(field.r#type,Some(8|14))||(matches!(field.r#type,Some(5|13|17))&&field.label==Some(3))'
                    '{while!value.is_empty(){scalar(field,decode_varint(&mutvalue).map_err(|_|invalid())?,receipt,)?;', sync=True)
    owner_operation(sdk, module + 'scalar', 'field.r#type==Some(8)&&value>1',
                    'ifmatches!(field.r#type,Some(5|14))&&value!=valueasi32asi64asu64{returnErr(invalid());}',
                    'ifmatches!(field.r#type,Some(13|17))&&value>u64::from(u32::MAX){returnErr(invalid());}',
                    'ifreceipt&&field.r#type==Some(14)', sync=True)
    owner_operation(sdk, 'services::call_typed', 'Box::pin(call_with_withdrawals(client,method,req,timeout_ms,&mutVec::new(),)).await')
    owner_operation(sdk, 'services::call_with_withdrawals',
                    'let(response,())=call_checked(client,method,req,timeout_ms,withdrawals,|_|Ok(())).await?;Ok(response)')
    owner_operation(sdk, 'services::call_checked', 'req.encode(&mutbuf)',
                    'letengagement=crate::community::engagement::Direct::capture(caller,method,&buf)?;'
                    'letcontent=ContentReceipt::capture(client,method,&buf)?;',
                    'letresult=caller.call_raw(method,buf,remaining).await;letout=carriers::received(method,result,ingress.as_ref())?;'
                    'letvalidation=matchengagement{Some(command)=>command.validate(method,&out),'
                    'None=>crate::service_catalog::mutation_response::validate(method,&out),};let(response,value)=validation'
                    '.and_then(|()|{letfiltered=content.validate(method,&out)?;'
                    'letmutresponse=Resp::decode(filtered.as_deref().unwrap_or(&out))',
                    'letvalue=check(&mutresponse)?;Ok((response,value))})'
                    '.inspect_err(|_|{carriers::retain_rejected(method,Some(&out),ingress.as_ref());'
                    '*withdrawals=crate::service_catalog::mutation_response::channel_negatives(method,&out);})?;'
                    'ifcarrier{letcaller=caller.clone();Box::pin(carriers::finish(&caller,method,&req.encode_to_vec(),&out,ingress,))'
                    '.await;}Ok((response,value))')
    owner_operation(sdk, module + 'channel_negatives', 'bytes.len()>1024*1024',
                    'ordinary_updates(method,bytes,false).unwrap_or_default()',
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
    ack_test = test_anchor(sdk, 'src/service_catalog/mutation_response_tests.rs::'
                           'read_acknowledgments_accept_only_a_single_boolean_or_omitted_false', calls=(
        'for method in [ ' + ', '.join(reads) + ', ]', 'for ok in [vec![], scalar(1, 0), scalar(1, 1)]',
        'validate(method, &joined([ok, siblings.clone()])).unwrap()',
        *(f'joined([scalar(1, {a}), scalar(1, {b})])' for a in (0, 1) for b in (0, 1)),
        'scalar(1, 2), message(1, [1]), scalar(999, 1)',
        'assert!(matches!(validate(method, &bad), Err(TinkleError::Codec(_))))',
        'let bytes = joined([bad, siblings.clone()])', 'validate(method, &bytes), Err(TinkleError::Codec(_))',
        'channel_negatives(method, &bytes), std::slice::from_ref(&withdrawal)'))
    chat_test = test_anchor(sdk, 'src/service_catalog/mutation_response_tests.rs::'
                            'chat_receipts_reject_invalid_fields_but_recover_independent_withdrawals', calls=(
        *(f'(m::{snake(method).upper()}, {tag},' for tag, commands in chat_commands.items() for method in commands),
        'assert_eq!(updates.number() as u32, tag,', 'validate(method, &with_siblings(good.clone())).unwrap()',
        'let mut invalid = duplicates(&name, &good)', 'invalid.push(joined([good, scalar(999, 1)]))',
        'scalar(1, 2), scalar(2, wide), scalar(4, 2)', 'invalid.push(scalar(1, wide))',
        'message(1, scalar(13, wide))', 'let bytes = with_siblings(bad)',
        'matches!(validate(method, &bytes), Err(TinkleError::Codec(_)))',
        'assert_eq!(channel_negatives(method, &bytes), expected,'))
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
                read_acknowledgments={'Messages/' + m: 2 for m in acknowledgments}, read_acknowledgment_test=ack_test,
                chat_commands={'Messages/' + m: tag for tag, names in chat_commands.items() for m in names},
                chat_command_test=chat_test,
                structural_tests=structural,
                workflow_tests=workflow, cancellation_tests=cancellation, retained_negative_tests=retained)


def payment_dependency_evidence(sdk):
    # Both writers check the first exact reply before it may select another private RPC.
    benefits = (sdk / 'src/updates/benefits.rs').read_text()
    check_function(benefits, 'fingerprint', 'h.update(deployment);h.update(pass.principal.as_bytes());'
                   'h.update((p::PaymentEnvironment::Labasi32).to_be_bytes());',
                   'Self::Refund(s)=>{h.update(ledger::GET_REFUND);h.update(s);}'
                   'Self::Payment(s)=>{h.update(ledger::GET_PAYMENT);h.update(s);}', sync=True)
    check_function(benefits, 'refund_selector', 'Selector::Refund(id.into()).fingerprint(pass,deployment)', sync=True)
    check_function(benefits, 'payment', 'pos.stage_payment_link(Selector::Payment(key.into()).fingerprint(self.pass,self.deployment),'
                   'row.refund_id.as_deref().map(|id|refund_selector(self.pass,self.deployment,id)),).map_err(|_|invalid())?;Ok(Some(row))')
    check_function(benefits, 'reconcile', 'if!expiry.current()||row.refund_id!=*key||!id(&row.payment_id)||!validation::refund(&row)'
                   '||linked.insert(row.payment_id.clone(),key.clone()).is_some(){returnErr(invalid());}'
                   'pos.stage_refund_link(selector.fingerprint(pass,&deployment),Selector::Payment(row.payment_id.clone())'
                   '.fingerprint(pass,&deployment),).map_err(|_|invalid())?;',
                   'pos=reader.fence_support(pos,keys).await?;}for(payment,refund)inlinked{'
                   'letkey=Selector::Payment(payment.clone()).fingerprint(pass,&deployment);'
                   'letsource=refund_selector(pass,&deployment,&refund);pos=client.cloud_db(move|db|{'
                   'pos.check_payment_dependency(db,source,key)?;Ok(pos)}).await?;if!expiry.current(){returnErr(invalid());}'
                   'letSome(row)=reader.payment(&mutpos,&payment,Some(refund)).await?else{continue;};')
    check_function(benefits, 'fence_support', 'pos.withdraw_benefits(db,keys,&supporting,None,||{caller.check_owner_read(Some(user)).is_ok()})')
    owner_operation(sdk, 'updates/ledger::verify', 'letidentity=benefits::display_identity(pass,deployment,'
                    'tinkle_sdk_storage::billing_summary::BillingRecord::Payment(&row),);'
                    'letselector=benefits::refund_selector(pass,deployment,link);letrevision=row.revision;letscope=self.scope.clone();'
                    'client.cloud_db(move|db|scope.check_payment_link(db,identity,revision,selector)).await?;current()?;'
                    'letq=p::GetRefundRequest{lookup:Some(p::get_refund_request::Lookup::RefundId(link.clone())),};'
                    'letraw=Zeroizing::new(client.update_rpc(GET_REFUND,&q).await?);')

    storage = sdk.parent / 'tinkle-sdk-storage/src'
    recipient = (storage / 'updates/benefits.rs').read_text()
    identity = (storage / 'billing_summary/identity.rs').read_text()
    check_function(recipient, 'check_payment_dependency',
                   'self.check_owner(&tx)?;', 'ifsource.linked_payment!=Some(payment)||source.unavailable||source.observed.is_none()'
                   '||!target.supporting||target.unavailable||target.observed.is_some(){returnErr(CacheScopeChanged);}',
                   'source.check_observed(&tx,p,&self.deployment,&refund)?;',
                   'ifepoch!=target.epoch{returnErr(CacheScopeChanged);}', sync=True)
    # Revisions are unsigned; narrowing to a signed SQLite integer changes order above 2^63.
    require("floorBLOBNOTNULLCHECK(typeof(floor)='blob'ANDlength(floor)=8)" in compact(flow_source(recipient)),
            'missing unsigned benefit floor')
    for table, schema, parent in [
        ('recipient_refund_links_v1', compact(flow_source(recipient)), 'recipient_benefit_identity_v1'),
        ('billing_links_v1', compact(re.sub(r'--[^\n]*', '', (storage / 'billing_summary/schema.sql').read_text())), 'billing_identity_v1'),
    ]:
        definition = schema.partition('CREATETABLEIFNOTEXISTS' + table + '(')[2].partition(');')[0]
        require('PRIMARYKEY(principal,deployment,payment),UNIQUE(principal,deployment,refund),'
                f'FOREIGNKEY(principal,deployment,payment)REFERENCES{parent}ONDELETECASCADE' in definition,
                f'payment/refund edge must survive withdrawal of a readable row: {table}')
    check_function(recipient, 'withdraw_reads', 'floor=max(floor,excluded.floor),epoch=epoch+1,confirmed=0RETURNINGepoch,floor",'
                   'params![p,self.deployment,selector,minimum.to_be_bytes()]', 'minimum:u64::from_be_bytes(floor)',
                   'for(selector,fence)in&reads.fences{iffence.supporting{continue;}'
                   'fence.check_observed(&tx,p,&self.deployment,selector)?;}forselectorinsupporting{', sync=True)
    check_function(recipient, 'stage_refund_link', 'r.fences.get_mut(&refund)', 'iffence.supporting||fence.linked_payment.is_some()'
                   '||payment==refund{returnErr(CacheScopeChanged);}fence.linked_payment=Some(payment);', sync=True)
    check_function(recipient, 'stage_payment_link', 'if!reads.fences.contains_key(&payment)||reads.payments.contains_key(&payment)'
                   '{returnErr(CacheScopeChanged);}reads.payments.insert(payment,refund);', sync=True)
    check_function(recipient, 'stage_benefit', 'ifsupporting!=fence.supporting||revision<fence.minimum'
                   '||fence.observed.is_some()||fence.unavailable{returnErr(CacheScopeChanged);}fence.observed=Some((revision,digest));', sync=True)
    check_function(recipient, 'check_observed', 'ANDepoch=?4ANDfloor<=?5AND(revisionISNULLORrevision<?5OR(revision=?5ANDdigest=?6)))",'
                   'params![principal,deployment,selector,self.epoch,revision.to_be_bytes(),digest]',
                   'if!current{returnErr(CacheScopeChanged);}ifletSome(payment)=&self.linked_payment{crate::billing_summary::check_link('
                   'tx,principal,deployment,(*selector,digest),revision,payment,selector,)?;}', sync=True)
    edge = 'ONCONFLICT(principal,deployment,payment)DOUPDATESETrefund=excluded.refundWHERErefund=excluded.refund"'
    check_function(recipient, 'commit', 'AND(confirmed=0OR?6)ANDfloor<=?1"', 'write.execute(params![revision.to_be_bytes(),',
                   'WHERErevision<excluded.revisionOR(revision=excluded.revisionANDdigest=excluded.digest)",'
                   'params![pos.pass.principal,pos.deployment,selector,revision.to_be_bytes(),digest]',
                   'ifletSome(payment)=&fence.linked_payment{ifself.payments.get(payment)!=Some(&Some(*selector))'
                   '{returnErr(CacheScopeChanged);}}', 'for(payment,refund)in&self.payments{crate::billing_summary::check_pair('
                   'tx,&pos.pass.principal,&pos.deployment,payment,refund.as_ref(),)?;letSome(refund)=refundelse{continue;};'
                   'iftx.execute("INSERTINTOrecipient_refund_links_v1VALUES(?,?,?,?)' + edge +
                   ',params![pos.pass.principal,pos.deployment,payment,refund],)?!=1{returnErr(CacheScopeChanged);}', sync=True)
    require('constRECIPIENT_CONFLICT:&str="SELECTEXISTS(SELECT1FROMrecipient_benefits_v1'
            'LEFTJOINrecipient_benefit_identity_v1USING(principal,deployment,selector)'
            'WHEREprincipal=?1ANDdeployment=?2ANDselector=?3AND(floor>?4ORrevision>?4OR(revision=?4ANDdigest<>?5)))";'
            in compact(flow_source(identity)), 'missing retained recipient floor and digest comparison')
    check_function(identity, 'check_pair', 'ifrefund==Some(payment){returnErr(CacheScopeChanged);}'
                   'fortablein["billing_links_v1","recipient_refund_links_v1"]{'
                   'iftable=="recipient_refund_links_v1"&&!tx.table_exists(None,table)?{continue;}'
                   'iftx.query_row(&format!("SELECTEXISTS(SELECT1FROM{table}WHEREprincipal=?1ANDdeployment=?2'
                   'ANDpayment=?3ANDrefundISNOT?4)OREXISTS(SELECT1FROM{table}WHEREprincipal=?1ANDdeployment=?2'
                   'ANDrefund=?4ANDpayment<>?3)"),params![p,d,payment,refund],|r|r.get::<_,bool>(0),)?{returnErr(CacheScopeChanged);}', sync=True)
    check_function(identity, 'check_link', 'ifrevision==0||(&selector!=payment&&&selector!=refund){returnErr(CacheScopeChanged);}'
                   'letrev=revision.to_be_bytes();iftx.query_row("SELECTEXISTS(SELECT1FROMbilling_identity_v1'
                   'WHEREprincipal=?1ANDdeployment=?2ANDselector=?3AND(revision>?4OR(revision=?4ANDdigest<>?5)))",'
                   'params![p,d,selector,rev,digest],|r|r.get::<_,bool>(0),)?{returnErr(CacheScopeChanged);}'
                   'iftx.table_exists(None,"recipient_benefits_v1")?&&tx.query_row(RECIPIENT_CONFLICT,params![p,d,selector,rev,digest],'
                   '|r|r.get::<_,bool>(0),)?{returnErr(CacheScopeChanged);}check_pair(tx,p,d,payment,Some(refund))', sync=True)
    check_function(identity, 'check_payment_link', 'ifSelf::identify(&tx,p,d,&self.account)?!=*self{returnErr(CacheScopeChanged);}'
                   'check_link(&tx,p,d,identity,revision,&identity.0,&refund)', sync=True)
    check_function(identity, 'compare', 'Some(tx.prepare(RECIPIENT_CONFLICT)?)',
                   'WHEREcoverage=excluded.coverageAND(revision<excluded.revisionOR(revision=excluded.revisionANDdigest=excluded.digest))"',
                   'letrev=rev.to_be_bytes();'
                   'ifletSome(stmt)=&mutcheck{ifstmt.query_row(params![p,d,selector,rev,digest]', sync=True)
    check_function(identity, 'install_recipient', 'foropin["INSERT","UPDATE"]{tx.execute_batch(&format!('
                   '"CREATETRIGGERIFNOTEXISTSbilling_compare_{op}_v1BEFORE{op}ONrecipient_benefit_identity_v1'
                   'WHENEXISTS(SELECT1FROMbilling_identity_v1WHEREprincipal=NEW.principalANDdeployment=NEW.deployment'
                   'ANDselector=NEW.selectorAND(revision>NEW.revisionOR(revision=NEW.revisionANDdigest<>NEW.digest)))'
                   "BEGINSELECTRAISE(ABORT,'billingobservationchanged');END;", sync=True)
    check_function((storage / 'billing_summary/watches.rs').read_text(), 'reconcile_watches',
                   '"INSERTINTObilling_links_v1VALUES(?,?,?,?)' + edge,
                   'listed.iter().chain(detached).zip(payment_keys){letrefund=links.get(row.payment_id.as_str()).copied();'
                   'check_pair(tx,p,d,selector,refund)?;ifletSome(refund)=refund{ifbind.execute(params![p,d,selector,refund])?!=1'
                   '{returnErr(CacheScopeChanged);}', sync=True)

    # Fixture::send starts a new traffic window, excluding the initial display population.
    owner_operation(sdk, 'updates/configuration_tests::send', 'plan.reads.clear();plan.page=Some(page);')
    owner_operation(sdk, 'updates/configuration_tests::answer', 'self.reads.push(r.method.clone());',
                    'ifself.hold_account==Some(r.method.as_str()){returnNone;}', sync=True)
    prefix = 'src/updates/configuration_tests/ledger.rs::'
    owner_operation(sdk, 'updates/configuration_tests/ledger::assert_history_withheld',
                    'timeout(PAGE_TIME,async{loop{assert!(f.client.session_state.active_on(&generation));',
                    'matchf.client.local_billing_details().await{Err(TinkleError::Sync(reason))ifreason=="readscopechanged"',
                    'letrow=result.unwrap();assert!(row.summary.payments.is_none()&&row.receipts.is_empty());return;',
                    forbidden=('.request_sync(', '.update_rpc(', '.call_raw('))
    return [
        test_anchor(sdk, prefix + 'refund_cannot_redirect_a_payment_after_the_display_writer_bound_its_identity',
                    '(5, "first", p::RefundState::Succeeded)', '(6, "first", p::RefundState::Succeeded)',
                    '(5, "second", p::RefundState::Failed)', 'assert_eq!(f.progress(), (b"cut".to_vec(), 0, false))',
                    calls=('Fixture::with_plan(', '.payments .unwrap()[0] .refund_revision, Some(5)',
                           'Change::RefundChanged(', 'assert_eq!(req.method, rpc::GET_REFUND)',
                           'hold_account = Some(rpc::LIST_PAYMENTS)', 'payment_id: payment_id.into()', 'state: state as i32',
                           'assert_eq!(req.method, rpc::LIST_PAYMENTS)', 'assert!(!f .plan .lock() .unwrap() .reads .iter() .any(|m| m == rpc::GET_PAYMENT))',
                           'assert_history_withheld(&f).await', 'assert_ne!(f.client.cloud_sync_status().await, Status::CaughtUp)')),
        test_anchor(sdk, prefix + 'payment_cannot_redirect_a_refund_after_a_recipient_only_read_and_restart',
                    '(u64::MAX, "different")', '(3, "different")', '(u64::MAX, "linked")', 'row.product_id = "other".into()',
                    'assert_eq!(f.progress(), (b"next".to_vec(), 0, false))', 'f.wait(b"next", 0, Status::Failed)',
                    calls=('omit_second: true', 'Change::PaymentChanged(', 'assert_eq!(req.method, rpc::GET_PAYMENT)',
                           'row.refund_id = Some(link.into())', 'assert_eq!(req.method, rpc::LIST_PAYMENTS)',
                           'assert!(!f .plan .lock() .unwrap() .reads .iter() .any(|m| m == rpc::GET_REFUND))',
                           'f.stop().await; drop(held); let f = Fixture::with_plan(', 'Some((false, None))',
                           'assert!(plan.reads.iter().any(|m| m == rpc::GET_PAYMENT))', 'assert!(!plan.reads.iter().any(|m| m == rpc::GET_REFUND))',
                           'assert_eq!(plan.cuts, 0)', 'assert_history_withheld(&f).await')),
        test_anchor(sdk, 'src/updates/benefits_tests/payments.rs::superseded_or_redirected_refund_cannot_select_a_payment',
                    'for cause in ["redirect", "live", "withdrawal"]', 'Some(b"next".as_slice())',
                    calls=('reader.update_step(&pass, true)', 'server.request(ledger::GET_REFUND, refund_lookup())',
                           'for reciprocal in [false, true]', 'reply(&mut server, ledger::GET_PAYMENT, lookup(), response)',
                           'assert_eq!(step.is_ok(), reciprocal)', 'check_ledger(&reader, &pass, true)')),
        test_anchor(sdk, 'src/updates/benefits_tests/refund_pages.rs::a_competing_binding_during_the_first_payment_prevents_the_second_lookup',
                    'vec![refund_hint(0), refund_hint(1)]', 'Some(b"cut".as_slice())', 'other.refund_id = Some("r1".into())',
                    calls=('reader.update_step(&pass, true)', 'refund_row(&mut server, 1, 1)',
                           'ledger::GET_PAYMENT', 'db.billing_summary_scope(', 'benefits::display_identity(&pass, &deployment, r)',
                           'held.send(Outcome::Payload(', 'assert!(step.is_err())', 'server.close(client)')),
    ]


def billing_summary_evidence(sdk, rows, record):
    worker = 'updates/ledger::collect'
    reader = 'chats/snapshots::local_billing_details'
    owner_operation(sdk, 'chats/snapshots::local_billing_summary', 'Ok(self.local_billing_details().await?.summary)')
    inventory = 'boost_inventory::refresh_inventory'
    require('#[path="updates/ledger.rs"]modledger;pub(super)useledger::LedgerSweep;' in compact(flow_source(
            (sdk / 'src/updates.rs').read_text())), 'missing foreground ledger module')
    owner_operation(sdk, 'cloud::run_cloud_pass', 'letmutledger=updates::LedgerSweep::default();',
                    'letledger_status=ledger.turn(self,&pass).await?;', '_ifcommitted&&ledger_status==Status::Failed=>Status::Failed,',
                    '_ifcommitted&&ledger_status==Status::CatchingUp=>Status::CatchingUp,',
                    '(Status::CaughtUp,_)ifcommitted&&!updates::LedgerSweep::present(self,&pass).await?=>{Status::CatchingUp}',
                    '(Status::CaughtUp,_)ifcommitted&&generation.billing_pending()=>{Status::CatchingUp}')
    owner_operation(sdk, inventory, 'letbilling=g.billing_changes.load(SeqCst);ifbilling&1!=0||g.boost_writers.load(SeqCst)!=0',
                    'letsession=self.session_state.preference_epoch(g).map(|v|v.0);'
                    'letresponse=self.payments().get_my_entitlements(Default::default()).await?;',
                    'crate::billing::validation::coverage(&coverage,&response.checkout_fence)', 'proof.observe_coverage(db,revision,until)',
                    'ifInstant::now()<deadline&&scope.demand.borrow().epoch==epoch'
                    '&&self.session_state.preference_epoch(g).map(|v|v.0)==Some(session){'
                    'g.offer_billing(session,billing,coverage,!response.checkout_fence.is_empty(),);}')
    owner_operation(sdk, 'billing/display::offer_billing', 'ifself.profile.get().is_none()||value.environment()!=p::PaymentEnvironment::Lab{return;}',
                    'ifchanges&1!=0||self.billing_changes.load(SeqCst)!=changes', 'v.session==session&&v.changes==changes&&v.value==value&&v.offer==offer',
                    '*latest=Some(Arc::new(Coverage{session,serial,changes,value,offer,}));', sync=True)
    owner_operation(sdk, 'billing/display::billing_basis', '(v.session==session&&self.billing_changes.load(SeqCst)==v.changes).then(||v.clone())', sync=True)
    owner_operation(sdk, 'billing/display::current', 'g.billing_basis(self.session).is_some_and(|row|self.serial==row.serial)', sync=True)
    owner_operation(sdk, 'billing/display::fresh', 'super::validation::coverage(&self.value,&[]).is_ok_and(',
                    'now.as_secs()<endasu64', sync=True)
    owner_operation(sdk, 'billing/display::billing_pending', 'self.billing_changes.load(SeqCst)!=v.changes'
                    '||self.billing_supply.published.load(SeqCst)!=v.serial||!v.fresh()', sync=True)
    owner_operation(sdk, 'updates/ledger::eligible', 'view.billing_sources.len()<=100', '&&basis.fresh()', sync=True)
    owner_operation(sdk, 'updates/ledger::payment', 'validation::payment(row)&&identifier(&row.payment_id)&&identifier(&row.product_id)', sync=True)
    owner_operation(sdk, 'billing/validation::payment', 'row.revision>0&&row.environment()==Lab', sync=True)
    owner_operation(sdk, worker, 'letmutremaining=2_usize*1024*1024;for_in0..10{client.check_owner_read(Some(owner))?;'
                    'if!basis.current(g)||!eligible(basis){returnErr(invalid());}',
                    '.update_rpc(LIST_PAYMENTS,&p::ListPaymentsRequest{limit:100,cursor},).await?',
                    'remaining=remaining.checked_sub(wire.len()).ok_or_else(invalid)?;ifwire.len()>256*1024{returnErr(invalid());}',
                    'exact_fields(".tinkle.v1.ListPaymentsResponse",&wire)?;', 'ifpage.payments.len()>100{returnErr(invalid());}'
                    'forrowinpage.payments{if!payment(&row)||!ids.insert(row.payment_id.clone()){returnErr(invalid());}rows.push(row);}'
                    'cursor=page.next_cursor;ifcursor.is_empty(){returnOk(rows);}ifcursor.len()>1024||!cursors.insert(cursor.clone())'
                    '{returnErr(invalid());}}Err(invalid())')
    owner_operation(sdk, 'updates/ledger::verify', 'client.check_owner_read(Some(owner))?;if!basis.current(g)||!eligible(basis)',
                    'for_in0..8{current()?;', 'client.update_rpc(GET_PAYMENT,&request).await',
                    'previous.is_none()&&!error.is_unknown_outcome()&&error.code()==crate::ErrorCode::NotFound',
                    'row.revision<old.revision||row.revision==old.revision&&row!=*old',
                    'client.update_rpc(GET_REFUND,&q).await?', 'if!validation::refund(&refund)||refund.payment_id!=id||refund.refund_id!=*link',
                    'ifprevious.is_some(){ifrow.state()==p::PaymentState::Succeeded{current()?;',
                    'client.update_rpc(GET_PAYMENT_RECEIPT,&q).await', 'receipt.payment.as_ref()!=Some(&row)||receipt.settled_at<=0',
                    'self.rows[self.checked]=row;self.checked+=1;}else{self.detached.push(row);}',
                    'Ok(self.checked==self.rows.len()&&self.known.is_empty())')
    owner_operation(sdk, 'updates/ledger::present', 'db.billing_summary_present(&p,&d,lease)', 'Ok(ready&&basis.current(g)&&eligible(&basis))')
    owner_operation(sdk, 'updates/ledger::turn', 'letowner=client.check_owner_read(Some(profile.owner))?;'
                    'ifpass.principal!=format!("user:{owner}")||g.account_incarnation.get()!=Some(&pass.incarnation)'
                    '||profile.revoked.is_cancelled(){returnErr(invalid());}',
                    'letsession=client.session_state.preference_epoch(g).ok_or_else(invalid)?.0;',
                    'letSome(basis)=g.billing_basis(session)else{self.pending=None;', 'if!eligible(&basis){self.pending=None;',
                    'db.retire_billing_session(&principal,session)', 'db.billing_summary_scope(&original.principal,&deployment,&account,original.incarnation',
                    'self.pending.take().filter(|s|s.serial==basis.serial)', 'scope.known_payments(db)?',
                    'stage.rows=Self::collect(client,owner,&basis).await?;', 'stage.known.retain(|id|!listed.contains(id.as_str()));',
                    'stage.verify(client,owner,&basis,pass,&source).await', 'matchtimeout(PAGE_TIME,turn).await{Ok(Ok(true))=>true,'
                    'Ok(Ok(false))=>{self.pending=Some(stage);returnOk(Status::CatchingUp);}',
                    'Ok(Err(error))ifmatches!(error.code(),crate::ErrorCode::PermissionDenied|crate::ErrorCode::Unauthenticated)'
                    '&&client.session_state.denied()=>{client.withdraw_denied_read(owner,move|db,current|{stage.scope.withdraw(db,current)}).await?;',
                    'g.billing_supply.unavailable.store(true,Ordering::SeqCst);false}',
                    'stage.scope.commit_details(db,(session,serial),&basis.value,basis.offer,complete.then_some(stage.rows.as_slice()),'
                    'ifcomplete{&stage.refunds}else{&[]},ifcomplete{&stage.missing}else{&[]},ifcomplete{&stage.detached}else{&[]},'
                    'ifcomplete{&stage.receipts}else{&[]},|row|benefits::display_identity(&keys,&source,row),'
                    '||{!live.is_closed()&&basis.current(&socket)&&eligible(&basis)&&caller.session_state.preference_epoch(&socket)'
                    '.is_some_and(|v|v.0==session)&&caller.check_cloud_generation().is_ok()&&caller.check_owner_read(Some(owner)).is_ok()},)?;'
                    'ifcomplete{basis.published(&socket);}', forbidden=('.create_invoice(', '.claim_store_checkout(', '.verify_store_purchase('))
    owner_operation(sdk, reader, 'letscope=ChatScope::capture(self,owner,LIST_PAYMENTS)?;', 'letaccount=self.local_collection_account(owner)?.ok_or(TinkleError::SecureStore)?;',
                    'letsession=self.session_state.preference_epoch(&socket)?.0;socket.billing_basis(session).map(|basis|(session,basis.serial))',
                    'cache.db.local_billing_details(cache.principal,&deployment,&expected,current,revision,)',
                    'ifscope.check(self)?!=source||current!=lease()||self.local_collection_account(owner)?.as_ref()!=Some(&account)'
                    '{returnErr(closed());}Ok(summary)', forbidden=('.update_rpc(', '.call_raw(', '.list_payments(', '.get_my_entitlements('))
    owner_operation(sdk, 'updates/benefits::display_identity', 'BillingRecord::Coverage(e)=>(Selector::Entitlements,digest(e)),'
                    'BillingRecord::Payment(p)=>(Selector::Payment(p.payment_id.clone()),digest(p)),'
                    'BillingRecord::Refund(r)=>(Selector::Refund(r.refund_id.clone()),digest(r)),};'
                    '(selector.fingerprint(pass,deployment),identity)', sync=True)
    storage = sdk.parent / 'tinkle-sdk-storage/src'
    summary = (storage / 'billing_summary.rs').read_text()
    receipt_schema = compact((storage / 'billing_summary/schema.sql').read_text())
    require('FOREIGNKEY(principal,deployment,selector)REFERENCESbilling_identity_v1ONDELETECASCADE' in receipt_schema
            and 'billing_occurrences_v1.digest=excluded.digest' in compact(summary)
            and 'INSERTINTObilling_receipts_v1VALUES(?,?,?,?)' in compact(summary),
            'missing scoped settlement floor')
    require('modrows;#[cfg(test)]modtests;' in compact(flow_source(summary)), 'missing billing summary storage tests')
    check_function(summary, 'local_billing_details', 'self.billing_view(p,deployment,account,session,Some(revision))', sync=True)
    check_function(summary, 'refund_settlement', 'self.billing_view(p,deployment,account,Some(session),None)?;',
                   'ifi64::try_from(cache).ok()!=Some(scope.cache)', 'find(|row|row.payment_id==payment_id)',
                   'Ok(RefundSettlement{scope,payment,settled_at:receipt.settled_at,})', sync=True)
    check_function(summary, 'billing_view', 'expire(&tx,p)?;letscope=BillingSummaryScope::identify(&tx,p,deployment,account)?;',
                   'letrevision=chat_queries::observation_revision(&tx,p)?;ifexpected.is_some_and(|prior|prior!=revision)',
                   'ifletSome(session)=session.filter(|s|s.1.is_multiple_of(2)){if!scope.pending(&tx)?{scope.read(&tx,session,&mutresult)?;}}', sync=True)
    check_function(summary, 'commit', 'self.commit_with_detached(db,session,coverage,can_request_checkout,payments,refunds,missing,&[],identity,current,)', sync=True)
    check_function(summary, 'commit_with_detached', 'self.commit_details(db,session,coverage,can_request_checkout,payments,refunds,missing,detached,&[],identity,current,)', sync=True)
    check_function(summary, 'commit_details', 'letsnapshot=rows::snapshot(coverage,can_request_checkout,payments,refunds,detached)?;',
                   'letprior=receipts(&tx,p,d,&old)?;', 'receipt.settled_at<=0', 'old!=snapshot||prior!=settlements',
                   'ifSelf::identify(&tx,p,d,&self.account)?!=*self', 'self.compare(&tx,coverage_key,coverage.revision,&keys)?;',
                   'self.reconcile_watches(&tx,list,detached,refunds,missing,&keys)?;',
                   'letnotify=changed&&!self.pending(&tx)?;', '!=1||!current(){returnErr(CacheScopeChanged);}letfinished=now()?;'
                   'ifdeadline.is_some_and(|end|end<=finished){returnErr(CacheScopeChanged);}tx.commit()?;', sync=True)
    entries = (storage / 'billing_summary/rows.rs').read_text()
    check_function(entries, 'snapshot', 'ife.environment()!=p::PaymentEnvironment::Lab||e.billing_sources.len()>100||listed.len().saturating_add(detached.len())>1000',
                   'r.environment()!=p::PaymentEnvironment::Lab||!id(&r.payment_id)||!ids.insert(r.payment_id.as_str())',
                   'r.refund_id.as_deref()!=by_payment.get(r.payment_id.as_str()).map(|v|v.refund_id.as_str())',
                   'checkout_unresolved:e.checkout_unresolved', 'can_request_checkout:eligible', sync=True)
    check_function(entries, 'validate', 'c.can_request_checkout&&(c.checkout_unresolved||c.premium_until.is_some())',
                   'c.reserved_store.is_some()!=c.reservation_expires_at.is_some()', sync=True)
    check_function(entries, 'read', 'WHEREprincipal=?ANDdeployment=?ANDruntime=?ANDsession=?ANDgeneration=?",'
                   'params![self.principal,self.deployment,self.runtime,session.0.to_be_bytes(),session.1.to_be_bytes()]', sync=True)
    benefits = (storage / 'updates/benefits.rs').read_text()
    check_function(benefits, 'withdraw_benefit_page', 'self.withdraw_reads(db,minimums,&[],inventory,payments,current)', sync=True)
    check_function(benefits, 'withdraw_reads', 'crate::billing_summary::install_recipient(&tx)?;ifpayments{'
                   'crate::billing_summary::withdraw_tx(&tx,p,&self.deployment,false,true)?;}', sync=True)

    parent = (sdk / 'src/updates/configuration_tests.rs').read_text()
    require('#[path="configuration_tests/ledger.rs"]modledger;' in compact(flow_source(parent)), 'missing billing summary harness')
    check_function(parent, 'answer', 'ifletSome(reply)=self.ledger.as_ref().and_then(|history|history.answer(r)){returnSome(reply);}', sync=True)
    harness = 'updates/configuration_tests/ledger::'
    owner_operation(sdk, harness + 'answer', 'rpc::GET_MY_ENTITLEMENTS=>{assert!(req.payload.is_empty());',
                    'checkout_unresolved:true,', 'rpc::LIST_PAYMENTS=>{letrequest=p::ListPaymentsRequest::decode(req.payload.as_slice()).unwrap();'
                    'assert_eq!(request.limit,100);', r'page.next_cursor=b"\0older\xff".as_slice().into();',
                    r'b"\0older\xff"=>{', 'ifself.duplicate{"second"}else{"first"}',
                    'ifself.bad_tail{row.environment=p::PaymentEnvironment::Productionasi32;}', sync=True)
    owner_operation(sdk, harness + 'pages', '.filter(|m|m.as_str()==rpc::LIST_PAYMENTS).count()', sync=True)
    prefix = 'src/updates/configuration_tests/ledger.rs::'
    success = prefix + 'protected_ledger_preserves_order_and_checkout_uncertainty_through_repair_and_reopen'
    owner_operation(sdk, harness + success.split('::')[1], 'assert_eq!(rows[0].refund_revision,Some(5));',
                    'assert_eq!(rows[0].refund_state,Some(p::RefundState::Succeededasi32));assert_eq!(rows[1].refund_revision,None);',
                    'assert_eq!(p::GetPaymentRequest::decode(request.payload.as_slice()).unwrap().lookup,Some(p::get_payment_request::Lookup::PaymentId("first".into())))')
    record('Payments/ListPayments', worker, success, '("second", "first")', 'assert_eq!(f.progress(), (b"cut".to_vec(), 0, false))',
           'f.wait(b"next", 0, Status::CaughtUp)', trigger='Fixture::with_plan(', calls=(
           'Some((true, None))', 'ledger: Some(History::default())', 'let view = f.client.local_billing_summary().await.unwrap()',
           'assert_eq!(view.revision, first.revision)', 'assert!(coverage.checkout_unresolved && !coverage.can_request_checkout)',
           'assert_eq!(coverage.reservation_expires_at, Some(4_000_000_000))', 'assert_eq!(coverage.sources[0].auto_renews, Some(false))',
           '(rows[0].revision, rows[0].minor_units), (u64::MAX, Some(i64::MAX))', 'assert_eq!(pages(&f), before); assert!(before >= 2)',
           'Change::PaymentChanged(', 'assert_eq!(request.method, rpc::GET_PAYMENT)', 'assert_ne!(f.client.cloud_sync_status().await, Status::CaughtUp)',
           'held.send(plan.answer(&request).unwrap())', 'assert_eq!(repaired.payments.unwrap()[1].revision, 2)',
           'Some((false, None))', 'assert_eq!(request.method, rpc::LIST_PAYMENTS)', '.local_billing_summary() .await .unwrap() .payments .is_none()',
           'assert_eq!(plan.cuts, 0)', 'rpc::LIST_PAYMENTS | rpc::GET_MY_ENTITLEMENTS | rpc::GET_PAYMENT | rpc::GET_REFUND'))
    rejected = test_anchor(sdk, prefix + 'repeated_or_cross_partition_ledger_never_publishes_a_prefix',
                           'f.wait(b"cut", 1, Status::Failed)', calls=('Fixture::with_plan(', 'ledger: Some(History {',
                           'while pages(&f) < 2', 'assert_history_withheld(&f).await',
                           'assert!(f.plan.lock().unwrap().polls.is_empty())'))
    owner_operation(sdk, harness + rejected.split('::')[1], 'fornamein["repeat","partition","wrong-link","wrong-amount"]',
                    'duplicate:name=="repeat",bad_tail:name=="partition",wrong_link:name=="wrong-link",wrong_amount:name=="wrong-amount",')
    unlisted = test_anchor(sdk, prefix + 'ledger_rereads_omitted_watches_and_never_adds_an_unlisted_refund_to_the_order',
                           'assert!(rows[0].payment_id == "first" && rows[0].refund_id.is_none())', calls=(
                           'omit_second: true', 'hold_account: Some(rpc::GET_REFUND)', 'assert_eq!(req.method, rpc::GET_REFUND)',
                           'assert_ne!(f.client.cloud_sync_status().await, Status::CaughtUp)', '.filter(|s| s.as_str() == rpc::GET_PAYMENT) .count(), 2',
                           'held.send(plan.answer(&req).unwrap())', 'assert_eq!(rows.len(), 1)'))
    bulk = test_anchor(sdk, prefix + 'quiet_coverage_support_cannot_leave_the_ledger_hidden_after_completed_replay',
                       'f.wait(b"next", 0, Status::CaughtUp)', calls=('bulk: true', 'assert_eq!(rows.len(), 17)',
                       'Change::MyBoostsChanged(', 'assert!(current.coverage.is_some())', 'assert_eq!(current.payments, Some(rows))'))
    miss = test_anchor(sdk, prefix + 'exact_entitlement_miss_retires_checkout_before_the_held_replacement', calls=(
        'hold_account = Some(rpc::GET_MY_ENTITLEMENTS)', '.get_my_entitlements(Default::default())',
        'assert_eq!(result.unwrap_err().code(), crate::ErrorCode::NotFound)', 'assert_ne!(f.client.cloud_sync_status().await, Status::CaughtUp)',
        '.local_billing_summary() .await .unwrap() .coverage .is_none()'))
    unsupported = test_anchor(sdk, 'src/updates/configuration_tests/daily_tray.rs::'
                              'unsupported_display_reader_never_disables_ordinary_reconciliation_or_reprobes', calls=(
                              '[rpc::LIST_DAILY_FEED, GET_INSTALLED_PACKS, LIST_PAYMENTS]', 'ordinary: true',
                              'code: crate::ErrorCode::Unimplemented as i32', 'plan.reads.iter().filter(|m| m.as_str() == method).count(), 1',
                              'assert!(plan.cuts == 0 && plan.polls.is_empty())', '.local_billing_summary() .await .unwrap() .payments .is_none()'))
    tests = '../tinkle-sdk-storage/src/billing_summary/tests.rs::'
    refunds = test_anchor(sdk, tests + 'reciprocal_refunds_are_complete_and_atomic', calls=(
        'assert!(publish(&list, &[]).is_err())', 'assert!(publish(&list, &[bad]).is_err())', 'publish(&list, exact).unwrap()',
        'assert_eq!(display[1].refund_revision, Some(refund.revision))', 'assert!(publish(&[unlinked], &[]).is_err())',
        'assert_eq!(read(&db, Some(S)), saved)'))
    detached = test_anchor(sdk, tests + 'detached_watches_survive_reopen_reset_and_exact_not_found_keeps_floors',
                           'assert_eq!(known(), ["1", "2"])', 'assert_eq!(shown[0].payment_id, "2")', 'assert_eq!(known(), ["2"])',
                           calls=('drop(db)', 'assert!(old.known_payments(&db).is_err())', '.commit_with_detached(',
                                  'detached(&refund).unwrap()', 'assert_eq!(shown.len(), 1)', 'assert!(detached(&refund).is_err())'))
    bounds = test_anchor(sdk, tests + 'bounded_complete_order_unknown_empty_and_observation_only_clock', calls=(
        'assert!(unknown.coverage.is_some() && unknown.payments.is_none())', 'assert_eq!(empty.payments, Some(vec![]))',
        '(1..=1000).rev().map(payment)', 'rows.push(payment(1001))', 'assert!(save(&db, &e, Some(&rows)).is_err())',
        'assert_eq!(dialog(), baseline)'))
    scope = test_anchor(sdk, tests + 'proof_is_bound_to_database_connection_enrollment_cache_and_live_generation', calls=(
        'assert!(held.withdraw(&other, || true).is_err())', 'drop(db); let db = open()', 'db.retire_billing_session(P, S.0)',
        'assert!(read(&db, Some(S)).coverage.is_none())', 'db.clear_principal(P)', 'assert!(held.withdraw(&db, || true).is_err())'))
    identity = test_anchor(sdk, tests + 'recipient_and_display_reject_each_others_regressions_and_substitutions', calls=(
        'assert!(hidden.coverage.is_some() && hidden.payments.is_none())', 'assert!(pos.commit(&db, Transition::Unchanged, || true).is_err())',
        'assert!(save(&db, &coverage(3), None).is_err())', 'assert!(save(&db, &changed, None).is_err())'))
    expiry = test_anchor(sdk, tests + 'earliest_source_and_quote_expire_once_without_clock_regrant', calls=(
        'expire_at(&tx, P, deadline)', 'assert_eq!(expired.revision, saved.revision + 1)', 'assert!(expired.coverage.is_none())',
        'assert_eq!(expired.payments, Some(vec![]))', 'assert!(save(&db, row, None).is_err())'))
    reset = test_anchor(sdk, tests + 'pending_reset_hides_refresh_until_release_and_does_not_advance_checkpoint',
                        'assert_eq!(position().checkpoint(), Some(b"cut".as_slice()))', 'assert_eq!(position().checkpoint(), Some(b"new".as_slice()))',
                        calls=('Transition::Reset(', 'assert!(pending.coverage.is_none() && pending.payments.is_none())',
                               'Transition::Scanned', 'assert!(released.revision > pending.revision && released.coverage.is_some())'))
    rows['Payments/ListPayments'].update(application='focused', application_owner=reader, application_scope='owner-billing-summary',
                                         application_test=success, repair_owner=worker,
                                         supporting_tests=[rejected, unlisted, bulk, unsupported, bounds, scope, identity, expiry, reset, refunds, detached])
    rows['Payments/ListPayments']['supporting_tests'].extend(payment_dependency_evidence(sdk))
    entitlement = rows['Payments/GetMyEntitlements']
    entitlement.update(repair_owner=inventory, repair_test=success)
    entitlement.setdefault('supporting_tests', []).extend([success, miss])


def daily_tray_evidence(sdk, rows, record):
    worker = 'updates/daily_tray::collect'
    reader = 'chats/snapshots::local_daily_tray'
    owner_operation(sdk, 'cloud::run_cloud_pass', 'letmutdailies=updates::DailySweep::default();',
                    'letdaily_status=dailies.turn(self,&pass).await?;', '_ifcommitted&&daily_status==Status::Failed=>Status::Failed,',
                    '(Status::CaughtUp,_)ifdaily_status!=Status::Failed&&generation.daily_pending()=>{Status::CatchingUp}')
    owner_operation(sdk, 'updates/daily_tray::turn', 'letowner=client.check_owner_read(Some(profile.owner))?;'
                    'ifpass.principal!=format!("user:{owner}")||g.account_incarnation.get()!=Some(&pass.incarnation)'
                    '||profile.revoked.is_cancelled(){returnErr(invalid());}', 'letsession=client.session_state.preference_epoch(g).ok_or_else(invalid)?.0;'
                    'letrevision=g.daily_revision.load(Ordering::SeqCst);g.bind_display();', 'letaccount=profile.account_digest();',
                    'db.daily_tray_scope(&original.principal,&deployment,&account,original.incarnation,)',
                    'ifdirty{scope.withdraw(db,||caller.check_owner_read(Some(owner)).is_ok())?;capture()}',
                    'remaining:256*1024,};letresult=timeout(PAGE_TIME,Box::pin(async{letrows=reader.collect().await?;',
                    'client.withdraw_denied_read(owner,move|db,current|{scope.withdraw(db,current)}).await?;',
                    'scope.commit_publications(db,session,&rows,lists,||{!live.is_closed()&&socket.daily_revision.load(Ordering::SeqCst)==revision'
                    '&&caller.session_state.preference_epoch(&socket).is_some_and(|v|v.0==session)'
                    '&&caller.check_cloud_generation().is_ok()&&caller.check_owner_read(Some(owner)).is_ok()},'
                    '||socket.daily_confirmed.store(revision,Ordering::SeqCst)')
    owner_operation(sdk, 'updates/daily_tray::read', 'self.client.check_owner_read(Some(self.owner))?;'
                    'ifg.daily_revision.load(Ordering::SeqCst)!=self.revision{returnErr(invalid());}',
                    'self.client.update_rpc(method,request).await?', 'self.remaining.checked_sub(bytes.len()).ok_or_else(invalid)?;',
                    'ifbytes.len()>16*1024{returnErr(invalid());}exact_fields(output,&bytes)?;')
    owner_operation(sdk, 'updates/daily_tray::badge', 'ifrow.user_id<=0||!row.has_active_dailies',
                    'ifexpires<=now()?{returnErr(invalid());}', 'unseen:row.has_unseen_dailies,', sync=True)
    owner_operation(sdk, worker, 'rpc::LIST_DAILY_FEED,&p::ListDailyFeedRequest{page_size:Some(100),page_token,},',
                    'ifpage.authors.len()>100{returnErr(invalid());}', 'letvalue=badge(&row)?;'
                    'if!authors.insert(value.user_id){returnErr(invalid());}'
                    'self.deadlines.insert(value.user_id,row.next_expiry_at.ok_or_else(invalid)?);rows.push(value);',
                    'if!(1..=1024).contains(&next.len())||tokens.len()>=9||!tokens.insert(next.clone())'
                    '{returnErr(invalid());}page_token=Some(next);}', 'forchunkinrows.chunks_mut(100){',
                    'rpc::BATCH_GET_DAILY_AVAILABILITY,&p::BatchGetDailyAvailabilityRequest{user_ids:chunk.iter().map(|r|r.user_id).collect(),},',
                    'ifreply.availability.len()!=chunk.len(){returnErr(invalid());}for(source,current)inchunk.iter_mut().zip(reply.availability){'
                    'letvalue=badge(&current)?;ifsource.user_id!=value.user_id||source.expires_at_millis!=value.expires_at_millis'
                    '||self.deadlines.get(&source.user_id)!=current.next_expiry_at.as_ref()'
                    '{returnErr(invalid());}source.unseen=value.unseen;}}Ok(rows)')
    owner_operation(sdk, reader, 'letscope=ChatScope::capture(self,owner,LIST_DAILY_FEED)?;letsource=scope.check(self)?;',
                    'letaccount=self.local_collection_account(owner)?.ok_or(TinkleError::SecureStore)?;',
                    'letsession=self.session_state.preference_epoch(&g)?.0;(!g.daily_pending()).then(||{'
                    '(session,g.daily_revision.load(std::sync::atomic::Ordering::SeqCst),)})',
                    'cache.db.local_daily_tray(cache.principal,&deployment,&expected,current.map(|v|v.0),revision,)',
                    'ifscope.check(self)?!=source||current!=lease()||self.local_collection_account(owner)?.as_ref()!=Some(&account)'
                    '{returnErr(closed());}Ok(tray)', forbidden=('.update_rpc(', '.call_raw(', '.list_daily_feed(', '.batch_get_daily_availability('))
    owner_operation(sdk, 'liveness::daily_pending', 'self.daily_revision.load(Ordering::SeqCst)!=self.daily_confirmed.load(Ordering::SeqCst)', sync=True)
    owner_operation(sdk, 'publication_viewer::daily_changes', 'Change::DailyChanged(_)|Change::DailyRemoved(_)|Change::DailySeenChanged(_)'
                    '|Change::DailyAvailabilityChanged(_)|Change::ReconciliationRequired(_)|Change::ContactsChanged(_)'
                    '|Change::PeerBlockChanged(_)|Change::PrivacyChanged(_)', 'self.daily_revision.fetch_add(1,std::sync::atomic::Ordering::SeqCst);', sync=True)
    owner_operation(sdk, 'client::connect_generation', 'pump_generation.daily_changes(std::slice::from_ref(&update));')
    owner_operation(sdk, 'publication_viewer::invalidate_publication_viewers', '.filter(|g|self.session_state.active_on(g)){g.daily_changes(entries);}')
    owner_operation(sdk, 'updates/publications::withdraw_publications', 'self.invalidate_publication_viewers(entries).await;',
                    'pos.withdraw_publications(db,&items,all,daily_changed,')
    storage = sdk.parent / 'tinkle-sdk-storage/src'
    tray = (storage / 'daily_tray.rs').read_text()
    require('#[cfg(test)]modtests;' in compact(flow_source(tray)), 'missing daily tray storage tests')
    check_function(tray, 'local_daily_tray', 'letscope=DailyTrayScope::identify(&tx,p,deployment,account)?;expire(&tx,p)?;',
                   'ifchat_queries::observation_revision(&tx,p)?!=revision', 'Some(session)if!scope.pending(&tx)?=>scope.rows(&tx,session)?,_=>None,', sync=True)
    check_function(tray, 'rows', 'ANDruntime=?ANDsession=?",params![self.principal,self.deployment,self.runtime,session.to_be_bytes()]',
                   'ifsql_count(authors.len())?!=size||authors.len()>1000', sync=True)
    check_function(tray, 'commit', 'self.commit_and_publish(db,session,authors,current,||{})', sync=True)
    check_function(tray, 'commit_and_publish', 'self.commit_publications(db,session,authors,None,current,publish)', sync=True)
    check_function(tray, 'commit_publications', 'ifauthors.len()>1000||authors.iter().any(|a|a.user_id<=0||!seen.insert(a.user_id))',
                   'ifletSome(lists)=lists{self.replace_social(&tx,session,lists)?;}',
                   'ifSelf::identify(&tx,p,d,&self.account)?!=*self', 'ifdeadline.is_some_and(|end|end<=at.max(observed))',
                   'WHEREprincipal=?ANDdeployment=?ANDepoch=?",params![notify,at,sql_count(authors.len())?,'
                   'self.runtime,session.to_be_bytes(),p,d,self.epoch],',
                   'ifwritten!=1||!current(){returnErr(CacheScopeChanged);}letfinished=now()?;'
                   'ifdeadline.is_some_and(|end|end<=finished){returnErr(CacheScopeChanged);}tx.commit()?;publish();Ok(())', sync=True)
    check_function(tray, 'retire_daily_session', 'WHEREprincipal=?1AND(session=?2ORsessionISNULL)",params![p,session.to_be_bytes()]', sync=True)
    check_function((storage / 'updates/publications.rs').read_text(), 'withdraw_publications', 'ifall||daily_changed||items.iter().any('
                   '|(scope,_)|matches!(scope,Scope::Daily(_)|Scope::Availability(_))){crate::daily_tray::withdraw_tx(&tx,p,d)?;}', sync=True)

    parent = (sdk / 'src/updates/configuration_tests.rs').read_text()
    require('#[path="configuration_tests/daily_tray.rs"]pub(super)moddaily_tray;' in compact(flow_source(parent)), 'missing daily tray harness')
    check_function(parent, 'answer', 'ifletSome(reply)=self.tray.as_mut().and_then(|feed|feed.answer(r)){returnSome(reply);}', sync=True)
    prefix = 'src/updates/configuration_tests/daily_tray.rs::'
    owner_operation(sdk, 'updates/configuration_tests/daily_tray::answer',
                    'rpc::LIST_DAILY_FEED=>{letrequest=p::ListDailyFeedRequest::decode(&*req.payload).unwrap();'
                    'assert_eq!(request.page_size,Some(100));', 'Some("authors")=>true', 'letid=if!second||self.duplicate{i64::MAX}else{7};',
                    'next_page_token:(!second).then(||"authors".into())', 'rpc::BATCH_GET_DAILY_AVAILABILITY=>{'
                    'letrequest=p::BatchGetDailyAvailabilityRequest::decode(&*req.payload).unwrap();assert_eq!(request.user_ids,[i64::MAX,7]);',
                    'availability:vec![visible(i64::MAX,true),last]', sync=True)
    success = prefix + 'protected_tray_orders_all_authors_and_rechecks_visibility_before_delivery'
    failure = test_anchor(sdk, prefix + 'malformed_or_withdrawn_tray_never_publishes_a_prefix',
                          'f.wait(b"cut", 1, Status::Failed)', 'SELECT count(*) FROM daily_badges_v1', calls=(
                          'for duplicate in [true, false]', 'Fixture::with_plan(', 'hidden: !duplicate',
                          'assert!(f.client.local_daily_tray().await.unwrap().authors.is_none())', 'assert!(f.plan.lock().unwrap().polls.is_empty())'))
    tests = '../tinkle-sdk-storage/src/daily_tray/tests.rs::'
    boundaries = test_anchor(sdk, tests + 'complete_order_empty_and_exact_revisions', calls=(
        'assert_eq!(empty.authors, Some(vec![]))', '(1..=1000).rev().map(badge)', 'rows.swap(0, 1)',
        'assert_eq!(reordered.authors.as_deref(), Some(rows.as_slice()))', 'rows.push(badge(1001))',
        'assert!(scope.commit(&db, S, invalid, || true).is_err())', 'assert!(scope.commit(&db, S, &[], || false).is_err())'))
    session = test_anchor(sdk, tests + 'only_live_session_on_original_database_can_observe', calls=(
        'drop(db); let db = open()', 'assert!(read(&db, Some(S)).authors.is_none())', 'db.retire_daily_session(P, S)',
        'assert_eq!(read(&db, Some(2)), before)', 'db.clear_principal(P)', 'assert!(late.commit(&db, S, &[], || true).is_err())'))
    expiry = test_anchor(sdk, tests + 'first_deadline_retires_whole_tray_and_fences_clock_rollback', calls=(
        'expire_at(&tx, P, rows[0].expires_at_millis)', 'assert!(expired.authors.is_none())',
        'assert!(capture(&db).commit(&db, S, &rows, || true).is_err())', 'assert_eq!(db.chat_revision(P, 0, Some(revision + 1)).unwrap(), None)'))
    reset = test_anchor(sdk, tests + 'recipient_negatives_are_daily_specific_and_reset_fences_pending_reads',
                        'assert_eq!(position().checkpoint(), Some(b"cut".as_slice()))', calls=(
                        'withdraw(&[(Scope::Post(7), None), (Scope::Post(7), Some(3))], false)', 'assert_eq!(read(&db, Some(S)), before)',
                        'assert!(pending.authors.is_none())', 'assert!(ready.authors.is_some())'))
    for method in ('ListDailyFeed', 'BatchGetDailyAvailability'):
        key = 'Social/' + method
        record(key, worker, success, 'f.wait(b"cut", 0, Status::CaughtUp)', trigger='Fixture::with_plan(', calls=(
            'Some((true, None))', 'tray: Some(Feed::default())', 'let tray = f.client.local_daily_tray().await.unwrap()',
            'assert_eq!(tray.revision, first.revision)', 'assert_eq!((authors[0].user_id, authors[1].user_id), (i64::MAX, 7))',
            'assert_eq!(authors[1].expires_at_millis, deadline() * 1000 + 123)', 'assert!(authors[0].unseen && !authors[1].unseen)',
            'assert_eq!(count(), before); assert_eq!(before, 3)', 'g.daily_changes(&[changed])',
            'assert_eq!(request.method, rpc::BATCH_GET_DAILY_AVAILABILITY)', 'assert_ne!(f.client.cloud_sync_status().await, Status::CaughtUp)',
            'assert!(f.client.local_daily_tray().await.unwrap().authors.is_none())', 'held.send(plan.answer(&request).unwrap())',
            'assert!(fresh.revision > withdrawn.revision && fresh.authors.unwrap()[1].unseen)',
            'f.client.session_state.network(g, false)', 'while f.client.local_daily_tray().await.unwrap().authors.is_some()'))
        rows[key].update(application='focused', application_owner=reader, application_scope='owner-daily-tray',
                         application_test=success, repair_owner=worker, supporting_tests=[failure, boundaries, session, expiry, reset])

    anchor = prefix + 'social_pages_are_local_and_scoped_to_the_original_viewer'
    worker = 'updates/social::collect'
    owner_operation(sdk, 'updates/daily_tray::turn', 'super::publications::social::refresh(')
    owner_operation(sdk, 'updates/social::refresh', 'scan.available(list).await?', 'Ok(lists)')
    owner_operation(sdk, 'updates/social::available', 'self.collect(list).await', 'crate::ErrorCode::Unimplemented=>Ok(None)')
    owner_operation(sdk, 'updates/social::read', 'self.client.update_rpc(method,request).await.inspect_err(', 'exact_fields(output,&wire)?')
    owner_operation(sdk, 'updates/social::daily', 'rpc::GET_DAILY', 'ifexact!=row', 'daily_snapshot(row.clone()')
    owner_operation(sdk, 'updates/social::post', 'rpc::GET_POST', 'ifresponse.post.as_ref()!=Some(&row)')
    owner_operation(sdk, 'chats/social::publication_page', 'cache.db.social_rows(', 'current!=lease()',
                    forbidden=('.update_rpc(', '.call_raw('))
    for method, route, operation in [('ListDailies', 'LIST_DAILIES', 'local_dailies'),
                                     ('ListDailyArchive', 'LIST_DAILY_ARCHIVE', 'local_daily_archive'),
                                     ('ListPosts', 'LIST_POSTS', 'local_posts'), ('ListPostFeed', 'LIST_POST_FEED', 'local_post_feed')]:
        key = 'Social/' + method
        reader = 'chats/social::' + operation
        owner_operation(sdk, worker, 'rpc::' + route + ',&p::' + method + 'Request{', 'tokens.insert(token.clone())')
        owner_operation(sdk, 'updates/configuration_tests/daily_tray::answer', 'rpc::' + route + '=>{', sync=True)
        owner_operation(sdk, reader, 'self.publication_page(')
        record(key, worker, anchor, 'f.wait(b"cut", 0, Status::CaughtUp)', trigger='Fixture::with_plan(', calls=(
            'f.client.' + operation + '(', 'assert_eq!(count(), before)', 'assert_eq!(daily.rows[0].id, 7)',
            'assert_eq!(archive.rows[0].audience_users, [7, 8])', 'assert_eq!(profile.total, Some(3))',
            'assert_eq!(feed.total, Some(2))', 'assert_eq!(second.rows[0].likes, Some(u64::MAX))',
            'assert_eq!(request.method, rpc::GET_POST)', 'Change::ContactsChanged(Default::default())'))
        rows[key].update(application='focused', application_owner=reader, application_scope='viewer-publications',
                         application_test=anchor, repair_owner=worker, supporting_tests=[success, expiry, reset])


def sticker_authored_evidence(sdk):
    storage = sdk.parent / 'tinkle-sdk-storage/src/updates'
    clocks = (storage / 'stickers/clocks.rs').read_text()
    check_function(clocks, 'authored', 'forpartin[principal,deployment,account,database]',
                   'hash.update(view.id.to_be_bytes());hash.update(view.asset_version.to_be_bytes());',
                   'view.inline_preview.is_some()asu8,view.metadata.is_some()asu8',
                   'hash.update((preview.jpeg.len()asu64).to_be_bytes());hash.update(&preview.jpeg);',
                   'hash.update(m.emoji.as_bytes());hash.update(m.width.to_be_bytes());'
                   'hash.update(m.height.to_be_bytes());hash.update(m.format.to_be_bytes());',
                   'm.animatedasu8,m.duration_ms.is_some()asu8,m.frame_count.is_some()asu8,m.validation.is_some()asu8,',
                   'hash.update(validation.profile.to_be_bytes());hash.update(validation.version.to_be_bytes());',
                   'hash.finalize().into()', sync=True)
    check_function(clocks, 'migrate', '"ALTERTABLEsticker_clocks_v1ADDCOLUMNauthored_v1BLOB',
                   'letview=snapshot::item(row)?;', 'letdigest=authored(&principal,&deployment,&account,&database,&view);',
                   sync=True)
    check_function(clocks, 'observe', 'AND(authored_v1ISNULLORauthored_v1=excluded.authored_v1)'
                   'AND(revision<excluded.revisionOR(revision,thumb,tw,th)IS(excluded.revision,excluded.thumb,excluded.tw,excluded.th))"',
                   'authored(&views.pass.principal,&views.deployment,views.account.as_deref().unwrap_or_default(),database,v',
                   sync=True)
    check_function((storage / 'stickers.rs').read_text(), 'commit',
                   'clocks::observe(tx,self,&database,item)?;snapshot::merge(tx,p,d,item)?;', sync=True)
    check_function(storage.with_suffix('.rs').read_text(), 'install', 'stickers::migrate_clocks(tx)?;', sync=True)
    return test_anchor(sdk, 'src/updates/stickers_tests/foreground/frozen.rs::'
                       'withdrawn_versions_refuse_changed_preview_bytes_and_metadata_after_reopen',
                       'ALTER TABLE sticker_clocks_v1 DROP COLUMN authored_v1', 'Transition::Reset(b"reset")',
                       "pragma_table_info('sticker_clocks_v1') WHERE name='authored_v1'",
                       'assert!(Storage::open(path.to_str().unwrap()).is_err())',
                       'assert_eq!(count(&sql, "sticker_media_v1"), 0)',
                       calls=('for revision in [None, Some(1)]', 'assert_ne!(original.inline_preview, different.inline_preview)',
                              'rpc::GET_FAVORITE_STICKERS', 'previous(&mut changed)', 'previous(&mut metadata)',
                              'assert!(crate::sending::direct::stickers::valid_media(&item))',
                              'assert_eq!(step.is_ok(), accepted)', 'db.clear_principal(USER)'))


def sticker_library_evidence(sdk, rows, record):
    worker = 'updates/stickers::read'
    reader = 'chats/snapshots::local_sticker_library'
    module = (sdk / 'src/updates/stickers.rs').read_text()
    # Requests::read selects and applies replies; Reader::read owns the bounded RPC.
    requests, separator, transport = flow_source(module).partition("impl Reader<'_>")
    require(separator and 'impl Requests {' in requests, 'missing sticker reader')
    check_function(transport, 'read', 'self.client.check_owner_read(Some(self.owner))?;'
                   'letresult=self.client.update_rpc(method,request).await;letwire=result.map_err(|mute|{'
                   'ifletTinkleError::Syntra(syntra_core::SyntraError::Rpc{message,..})=&mute{*message="stickerreadfailed".into();}'
                   'e})?;self.client.check_owner_read(Some(self.owner))?;', 'self.remaining.checked_sub(wire.len()).ok_or_else(invalid)?',
                   'exact_fields(name,&wire).map_err(|_|invalid())?;')
    check_function(requests, 'reconcile', 'pos.check_sender_scope(db,&original,&deployment)?;pos.foreground_stickers(db,scope)?',
                   'applied.stickers=Some(Box::new(self.fetch(client,owner,views).await?));')
    check_function(requests, 'fetch', 'letresult=self.read(client,owner,&mutviews).await;'
                   'ifresult.as_ref().is_err_and(|error|{matches!(error.code(),crate::ErrorCode::PermissionDenied|crate::ErrorCode::Unauthenticated)})'
                   '&&client.session_state.denied(){client.withdraw_denied_read(owner,move|db,current|'
                   '{views.withdraw_catalog(db,current)}).await?;returnErr(invalid());}result?;Ok(views)')
    check_function(requests, 'turn', 'generation.account_incarnation.get()!=Some(&pass.incarnation)||profile.revoked.is_cancelled()',
                   'ifrefresh||hints!=self.hints||pos.sticker_serial()!=serial{pack=0;asset=(0,0);self.lists=lists::PackLists::default();self.settled=false;head=0;}',
                   'pos.sticker_discovery_after(db,account,refresh,cursor.0,cursor.1)?',
                   'StickerDiscovery::Collections=>{head=0;pack=0;asset=(0,0);Requests{installed:true,recent:true,favorite:true,',
                   'views.owned_heads_after(db,heads_after)?', 'StickerDiscovery::Heads(heads)=>{head=*heads.last().ok_or_else(invalid)?;',
                   'StickerDiscovery::Pack(id,floor)=>{ifid<=pack||floor==0{returnErr(invalid());}pack=id;Requests{packs:vec![(id,floor)],',
                   'StickerDiscovery::Exact(pins)=>{letlast=pins.last().ok_or_else(invalid)?;asset=(last.asset_id,last.asset_version);',
                   'letviews=query.fetch(client,owner,views).await?;',
                   'pos.commit_sticker_turn(db,&views,||{!live.is_closed()&&socket.sticker_catalog.load(Ordering::SeqCst)==epoch'
                   '&&guard.action_hint_revision()==hints&&socket.profile.get().is_some_and(|v|!v.revoked.is_cancelled())'
                   '&&caller.check_cloud_generation().is_ok()&&caller.check_owner_read(Some(owner)).is_ok()})',
                   'ifcomplete&&generation.sticker_catalog.load(Ordering::SeqCst)==epoch&&manager.action_hint_revision()==hints'
                   '{ifself.lists.next(generation.unavailable_pack_lists.load(Ordering::SeqCst)).is_some(){returnOk(Status::CatchingUp);}'
                   'generation.sticker_confirmed.store(epoch,Ordering::SeqCst);')
    owner_operation(sdk, 'cloud::catalog_turn', 'letcaller=self.background_clone();letpass=pass.clone();',
                    'letmutpage=tokio::task::JoinSet::new();page.spawn(asyncmove{',
                    'letstatus=stickers.turn(&caller,&pass).await?;', 'matchpage.join_next().await{Some(Ok(result))=>result,')
    test_anchor(sdk, 'src/updates/stickers_tests/foreground.rs::yielding_a_catalog_page_cannot_park_the_shared_checkpoint_writer',
                calls=('reader.checkpoint_save.lock().await', 'reader.catalog_turn(&pass, StickerSweep::new(false))',
                       'timeout(Duration::from_millis(25), &mut page).await.is_err()', 'drop(held)',
                       'timeout(PAGE_TIME, reader.cloud_db(|_| Ok(())))', 'assert_eq!(page.await.unwrap().1, Status::CatchingUp)'))
    owner_operation(sdk, 'cloud::run_cloud_pass', 'letcatalog_turn=|stickers|Box::pin(self.catalog_turn(&pass,stickers));',
                    'letmutcatalog=catalog_turn(updates::StickerSweep::new(incremental));',
                    'timeout(Duration::from_millis(25),&mutcatalog).await',
                    'let(next,status)=page?;catalog=catalog_turn(next);status}Err(_)=>Status::CatchingUp,',
                    '_ifcommitted&&sticker_status==Status::Failed=>Status::Failed,'
                    '_ifsticker_status==Status::CatchingUp=>Status::CatchingUp,',
                    '(Status::CaughtUp,_)ifsticker_status!=Status::Failed&&generation.sticker_work_pending()=>{Status::CatchingUp}')
    owner_operation(sdk, reader, 'letscope=ChatScope::capture(self,owner,GET_INSTALLED_PACKS)?;',
                    'cache.db.local_sticker_library(cache.principal,&deployment,expected.as_deref(),revision,)',
                    'ifscope.check(self)?!=source||account!=self.local_collection_account(owner)?{returnErr(closed());}Ok(library)',
                    forbidden=('.update_rpc(', '.call_raw(', '.fetch('))
    storage = sdk.parent / 'tinkle-sdk-storage/src/updates'
    stickers = (storage / 'stickers.rs').read_text()
    fence = 'if!current(){returnErr(StorageError::CacheScopeChanged);}tx.commit()?;'
    check_function(stickers, 'commit_foreground_stickers', 'self.commit_sticker_turn(db,views,current).map(|_|())', sync=True)
    check_function(stickers, 'commit_sticker_turn', 'self.check_owner(&tx)?;ifviews.account.is_none(){'
                   'returnErr(StorageError::CacheScopeChanged);}views.commit(&tx,self)?;',
                   'discovery::next(&tx,views,0,(0,0))?', fence + 'Ok((serial,empty))', sync=True)
    check_function((storage / 'stickers/discovery.rs').read_text(), 'sticker_discovery_after',
                   'self.check_owner(&tx)?;ifsnapshot::serial(&tx,&self.pass.principal,&self.deployment,views.account.as_deref(),)?'
                   '!=views.serial{returnErr(StorageError::CacheScopeChanged);}', 'next(&tx,&views,after_pack,after_asset)?', sync=True)
    check_function(stickers, 'withdraw_catalog', 'snapshot::serial(&tx,p,&self.deployment,self.account.as_deref())?!=self.serial',
                   '"DELETEFROMsticker_lists_v1WHEREprincipal=?ANDdeployment=?"', fence, sync=True)
    snapshot = (storage / 'stickers/snapshot.rs').read_text()
    check_function(snapshot, 'display_items', 'ifpack.is_none()&&kind!=1{continue;}items.push(LocalSticker{', sync=True)
    check_function(snapshot, 'local_sticker_library',
                   'ifcrate::chat_queries::observation_revision(&tx,p)?!=revision{returnErr(StorageError::CacheScopeChanged);}',
                   'ifserial(&tx,p,d,account)?==0||tx.query_row(',
                   'display_items(&tx,p,d,"member",Some(&pack),100)?', 'result.installed=Some(packs);',
                   'result.recent=Some(display_items(&tx,p,d,"recent",None,200)?);',
                   'result.favorites=Some(display_items(&tx,p,d,"favorite",None,100)?);', sync=True)
    require('#[path="stickers_tests/catalog.rs"]modcatalog;' in compact(flow_source(
            (sdk / 'src/updates/stickers_tests.rs').read_text())), 'missing sticker catalog tests')
    prefix = 'src/updates/stickers_tests/catalog.rs::'
    require('#[cfg(test)]pub(super)modtests;' in compact(flow_source((sdk / 'src/chats/snapshots.rs').read_text())),
            'missing snapshot tests')
    held_read = test_anchor(sdk, 'src/chats/snapshots/tests.rs::held_sticker_library_does_not_escape_replacement_or_reset',
                            'Transition::Reset(b"new")', calls=('for reset in [false, true]', 'HOLD.scope(gates.clone(), c.local_sticker_library())',
                            'c.set_principal_user_id(43).await; c.set_principal_user_id(42).await;', 'tokio::join!(read, change)',
                            'assert!(matches!(result, Err(TinkleError::Sync(_))))', 'assert!(c.local_sticker_library().await.unwrap().recent.is_none())'))
    library = prefix + 'library_observes_only_committed_members_withdrawal_and_reopen'
    test_anchor(sdk, library, calls=('let cold = client.local_sticker_library().await.unwrap()',
                'assert_eq!(cold, client.local_sticker_library().await.unwrap())', 'assert!(matches!(step, Ok(Step::Done)))',
                'let saved = client.local_sticker_library().await.unwrap()', 'assert!(saved.revision > first.revision)',
                'assert!(client.local_sticker_library().await.is_err())',
                'assert!(withdrawn.revision > saved.revision && withdrawn.recent.is_none())',
                'assert!(withdrawn.installed.is_none() && withdrawn.favorites.is_none())'))
    check_function(fixture_body(sdk, library)[0], library.split('::')[1],
                   'server.page(b"cut",b"private",vec![installed(),pack(),recent(),favorite()],).await;',
                   'server.request(rpc::GET_INSTALLED_PACKS,p::GetInstalledPacksRequest{kind:0},).await.send(payload(order(false)))',
                   'server.request(rpc::GET_PACK,p::GetPackRequest{pack_id:9}).await.send(payload(p::GetPackResponse{pack:Some(detail()),}))',
                   'server.request(rpc::GET_RECENT_STICKERS,p::GetRecentStickersRequest{}).await'
                   '.send(payload(p::GetRecentStickersResponse{stickers:vec![view(5,u64::MAX),view(6,u64::MAX)],}))',
                   'letheld=server.request(rpc::GET_FAVORITE_STICKERS,p::GetFavoriteStickersRequest{}).await;'
                   'assert_eq!(cold,client.local_sticker_library().await.unwrap());held.send(Outcome::Payload(vec![])).unwrap();',
                   'assert_eq!(saved,client.local_sticker_library().await.unwrap());',
                   'assert_eq!(packs.iter().map(|p|(p.id,p.kind)).collect::<Vec<_>>(),[(17,2),(9,1)]);',
                   'assert_eq!(packs[1].stickers.as_ref().unwrap().iter().map(|v|v.id).collect::<Vec<_>>(),[8,2]);',
                   'assert_eq!(saved.recent.as_ref().unwrap().len(),1);letitem=&saved.recent.as_ref().unwrap()[0];'
                   'assert_eq!((item.id,item.version,item.file,item.emoji.as_str()),(6,u64::MAX,26,""));',
                   'assert_eq!(saved.favorites.as_deref(),Some(&[][..]));',
                   'assert_eq!(reader.position(&pass).await.unwrap().checkpoint(),Some(b"private".as_slice()));')
    denial = test_anchor(sdk, prefix + 'private_catalog_denial_at_each_reader_is_not_an_empty_disclosure', calls=(
        'installed(), pack(), asset(None), asset(Some(1)), recent(), favorite()', 'reader.update_step(&pass, true)',
        'deny(held)', 'assert!(step.is_err())', 'assert!(client.session_state.denied())',
        'assert!(before.sticker_asset(&db, 5, Some(1)).unwrap().is_none())',
        'assert!(before.favorite_stickers(&db).unwrap().is_none())', 'assert_eq!(saved.recent_stickers(&db).unwrap(), Some(vec![]))'))
    populated = test_anchor(sdk, prefix + 'populated_catalog_denial_withdraws_before_reopen_at_the_same_position',
                            'assert_eq!(fresh.checkpoint(), Some(b"visible".as_slice()))', calls=(
                            'reader.update_step(&pass, true)', '(rpc::GET_STICKER_ASSETS, asset(Some(1)))',
                            'assert_eq!(known.installed.unwrap().len(), 2)', 'assert_eq!(request.method, denied); deny(reply)',
                            'assert!(original.sticker_asset(&db, 5, Some(1)).is_err())', 'drop((reader, db)); let db = open()',
                            'assert!(hidden.revision > known.revision)', 'assert!(fresh.sticker_asset(&db, 5, None).unwrap().is_none())'))
    supervisor = test_anchor(sdk, prefix + 'supervisor_catalog_commit_is_observable_only_after_the_last_reader_and_reopen',
                             'SELECT checkpoint FROM sticker_lists_v1 JOIN recipient_updates_v1', calls=(
                             'for rebuilding in [false, true]', 'reader.cloud_pass(&mgr, USER.into(), (0, 0))',
                             '.page(after, next, vec![installed(), recent(), changed])', 'rpc::GET_INSTALLED_PACKS,',
                             'rpc::GET_RECENT_STICKERS,', 'rpc::GET_STICKER_ASSETS,', 'assert_ne!(status.borrow().status, Status::CaughtUp)',
                             'assert_eq!(observed.status, Status::CaughtUp)', 'assert_eq!(committed, next)',
                             'assert_eq!(before.recent_stickers(&db).unwrap(), Some(vec![item]))', 'server.reset(&reader, &pass)'))
    foreground = test_anchor(sdk, 'src/updates/configuration_tests.rs::protected_catalog_waits_for_members_and_recovers_without_new_hints',
                             calls=('Fixture::authorized(', 'Change::InstalledPacksChanged(', 'f.client.request_sync(42)',
                                    'f.client.local_sticker_library()', 'assert!(preview.installed.unwrap()[0].stickers.is_none())',
                                    'assert!(hidden.installed.is_none() && hidden.recent.is_none())', 'Fixture::with_plan('))
    owner_operation(sdk, 'updates/configuration_tests::answer', 'stickers::GET_INSTALLED_PACKSifself.installed&&bytes.is_empty()=>',
                    'assert_eq!(bytes,p::GetPackRequest{pack_id:9}.encode_to_vec());',
                    'stickers::GET_RECENT_STICKERSifself.recent&&bytes.is_empty()=>', sync=True)
    check_function(fixture_body(sdk, foreground)[0], foreground.split('::')[1],
                   'assert_eq!(request.method,stickers::GET_PACK);', 'assert_ne!(f.client.cloud_sync_status().await,Status::CaughtUp);',
                   'assert_eq!(populated.installed.unwrap()[0].stickers.as_ref().unwrap().len(),2);',
                   'assert_eq!(request.method,stickers::GET_RECENT_STICKERS);', 'assert_eq!(f.progress(),(b"reset".to_vec(),1,true));',
                   'assert_eq!(restored.recent.unwrap()[0].id,8);', 'assert_eq!(restored.installed.unwrap()[0].stickers.as_ref().unwrap().len(),2);',
                   'assert!(!f.plan.lock().unwrap().reads.iter().any(|m|m==stickers::SAVE_RECENT_STICKER));')
    for method, request, result in [
        ('GetInstalledPacks', '{kind:0}', 'views.installed=Some(response.packs);'),
        ('GetPack', '{pack_id}', 'v.id==pack_id&&v.pack_revision>=floor'),
        ('GetRecentStickers', '{}', 'views.recent=Some(response.stickers);'),
        ('GetFavoriteStickers', '{}', 'views.favorite=Some(response.stickers);'),
    ]:
        rpc = 'rpc::' + snake(method).upper()
        check_function(requests, 'read', f'reader.read({rpc},&p::{method}Request{request},', result)
        test_anchor(sdk, denial, calls=(rpc + ',',))
        key = 'Stickers/' + method
        record(key, worker, library, 'assert!(saved.revision > first.revision)', trigger='reader.update_step(&pass, true)',
               calls=(rpc + ',', f'p::{method}Request', 'client.local_sticker_library().await'))
        rows[key].update(application='focused', application_owner=reader, application_scope='private-sticker-library',
                         application_test=library, repair_owner=worker, supporting_tests=[denial, populated])
        if method in ('GetInstalledPacks', 'GetRecentStickers'):
            rows[key]['supporting_tests'].append(supervisor)
        if method in ('GetInstalledPacks', 'GetPack', 'GetRecentStickers'):
            rows[key]['foreground_test'] = foreground
        if method == 'GetRecentStickers':
            rows[key]['supporting_tests'].append(held_read)
        if method == 'GetFavoriteStickers':
            rows[key]['supporting_tests'].append(sticker_authored_evidence(sdk))
    check_function(requests, 'read', 'reader.read(rpc::GET_STICKER_ASSETS,&query,', 'match_assets(views,query,response.assets)?;')
    asset = test_anchor(sdk, 'src/updates/stickers_tests.rs::ordered_catalog_reopens_and_withdraws_without_losing_message_pin',
                        calls=('reader.update_step(&pass, true)', 'for (request, version) in [(heads, u64::MAX), (exact(), 1)]',
                               '.request(rpc::GET_STICKER_ASSETS, request)', 'saved.sticker_asset(&db, 5, None).unwrap(), Some(view(5, u64::MAX))',
                               'saved.sticker_asset(&db, 5, Some(1)).unwrap(), Some(view(5, 1))'))
    rows['Stickers/GetStickerAssets'].update(repair_owner=worker, repair_test=asset, repair_denial_test=denial)
    sticker_pack_page_evidence(sdk, rows, record)


def sticker_pack_page_evidence(sdk, rows, record):
    source = 'updates/stickers/lists::page'
    reader = 'chats/sticker_packs::local_sticker_packs'
    fixture = 'src/updates/configuration_tests/pack_lists.rs::'
    pages = fixture + 'owner_and_archive_are_independent_committed_pages_with_local_continuations'
    unavailable = test_anchor(sdk, fixture + 'unavailable_pack_list_does_not_disable_other_pack_reads',
                              calls=('crate::ErrorCode::Unimplemented', 'assert_eq!(attempts(&f, missing), 1)',
                                     'assert_eq!(attempts(&f, present), 2)'))
    overlap = test_anchor(sdk, fixture + 'competing_live_pack_change_cannot_publish_a_held_page',
                          calls=('g.sticker_catalog.load(Ordering::SeqCst)', 'last.send(owned(19, None))',
                                 'LocalCoverage::Unknown', '.local_sticker_packs(Owned, Sticker, None, 1)'))
    independent = test_anchor(sdk, fixture + 'held_catalog_does_not_block_private_refresh_or_visibility_withdrawal',
                              calls=('held(&mut f, rpc::GET_OWNED_PACKS).await', 'g.daily_changes(&entries)',
                                     'g.profile_hint(&entries)', 'g.cloud.hint()', 'g.billing_pending()',
                                     'config.send(service(411)).unwrap()', 'f.row().1 != service(411)',
                                     'assert_eq!(coverage.revision, 12)', 'assert_eq!(latest.receipts.len(), 2)',
                                     'assert!(!f.client.analytics_current(42, report.revision))',
                                     'assert_eq!(attempts(&f, rpc::GET_OWNED_PACKS), 2)', 'last.send(owned(19, None))'))
    owner_operation(sdk, 'updates/stickers::turn', 'self.lists.page(client,collection).await',
                    'views.collection=Some(list);', 'views.withdraw_catalog(db,current)')
    owner_operation(sdk, reader, 'cache.pages.resolve(cursor.as_deref(),binding.as_bytes())?',
                    'cache.db.local_sticker_packs(', 'cache.pages.issue(binding.as_bytes(),n)',
                    'self.local_collection_account(owner)?.as_ref()!=Some(&account)',
                    forbidden=('.update_rpc(', '.call_raw(', '.fetch('))
    storage = (sdk.parent / 'tinkle-sdk-storage/src/updates/stickers/collections.rs').read_text()
    check_function(storage, 'replace', 'pack.owner_id', 'entry.uninstalled_at.as_ref().ok_or(IntentConflict)?',
                   'views.pack(tx,pack,installed,installed.is_some(),None)?;', sync=True)
    check_function(storage, 'local_sticker_packs', 'snapshot::serial(&tx,p,d,Some(account))?',
                   'preview(&tx,p,d,row,Some(window.collection))?', sync=True)
    check_function(storage, 'preview', 'snapshot::display_items(tx,p,d,"cover",Some(&pack),5)?', sync=True)
    for name, selector, result in [('GetOwnedPacks', 'last.id<=pack.id', 'last.packs[0].id == 20'),
                                   ('GetArchivedPacks', 'page.has_more&&page.packs.is_empty()', 'page.packs[0].archived_at_millis')]:
        rpc = 'rpc::' + snake(name).upper()
        owner_operation(sdk, source, f'client.update_rpc({rpc},&request).await?', selector,
                        f'self.check_page(".tinkle.v1.{name}Response",&wire)?')
        key = 'Stickers/' + name
        record(key, source, pages, result, trigger=f'held(&mut f, {rpc}).await',
               calls=('f.client.subscribe_chat_revisions(42)', 'assert!(changed.revision > before.revision)',
                      f'assert_eq!(attempts(&f, {rpc}), 2)', '.local_sticker_packs(Owned, CustomEmoji, None, 10)'))
        rows[key].update(application='focused', application_owner=reader, application_scope='private-sticker-pages',
                         application_test=pages, repair_owner=source, supporting_tests=[unavailable, overlap, independent])
    request = 'updates/stickers/requests::'
    owner_operation(sdk, request + 'serve', 'g.sticker_requests.take()', 'pos.foreground_stickers(db,captured)?',
                    'pos.commit_sticker_turn(db,&views,', 'ticket.upgrade().is_some_and(|tx|!tx.is_closed())',
                    'socket.sticker_catalog.load(Ordering::SeqCst)==epoch')
    owner_operation(sdk, 'cloud::catalog_turn', 'ifstatus!=Status::CatchingUp{stickers.serve(&caller,&pass).await;}')
    owner_operation(sdk, request + 'by_name', 'rpc::GET_PACK_BY_SHORT_NAME,',
                    'p.short_name.eq_ignore_ascii_case(&short_name)', 'views.lookup=Some((short_name,id))')
    owner_operation(sdk, request + 'search', '.update_rpc(rpc::SEARCH_PACKS,&request)',
                    'budget.check_page(".tinkle.v1.SearchPacksResponse",&bytes)?',
                    'n!=page.total_count', '!ids.insert(p.id)', 'validate_media(views)')
    for name, operation, source, test, result, trigger, calls in [
        ('GetPackByShortName', 'by_name', 'request_sticker_pack_by_short_name',
         'short_name_and_id_require_the_same_checked_detail', 'assert_eq!(row.id, id)',
         'client.request_sticker_pack_by_short_name(', ('rpc::GET_PACK_BY_SHORT_NAME', 'client.local_sticker_pack(44)', 'client.request_sticker_pack(45)')),
        ('SearchPacks', 'search', 'request_sticker_pack_search',
         'published_search_requires_intent_and_preserves_a_single_ranking', 'assert_eq!(page.packs[0].id, 18)',
         'client.request_sticker_pack_search(', ('assert_eq!(attempts(&f, rpc::SEARCH_PACKS), 6)', 'client.search_local_sticker_packs(', 'drop(dropped)')),
    ]:
        key = 'Stickers/' + name
        entry = 'chats/sticker_packs::' + source
        owner_operation(sdk, entry, '.request_catalog(StickerQuery::')
        record(key, request + operation, fixture + test, result, trigger=trigger, calls=calls)
        rows[key].update(application='focused', application_owner=entry, application_test=fixture + test,
                         application_scope='explicit-sticker-discovery')
    for operation in ['local_sticker_pack', 'local_owned_sticker', 'search_local_sticker_packs']:
        owner_operation(sdk, 'chats/sticker_packs::' + operation, 'revision',
                        forbidden=('.update_rpc(', '.call_raw(', '.request_catalog('))
    rows['Stickers/GetStickerAssets']['owned_lookup_test'] = test_anchor(
        sdk, fixture + 'exact_owned_asset_never_uses_a_head_or_another_viewers_disclosure',
        calls=('client.request_owned_sticker(50, version)', 'assert_eq!(selector.asset_ids, [50])',
               '[(None, head), (Some(3), pin)]', '.local_owned_sticker(50, selector)',
               'assert!(selector.message_reference.is_none())', 'assert!(result.unwrap().asset.is_none())'))
    recovery = test_anchor(
        sdk, fixture + 'interrupted_create_consults_current_owner_without_replaying_or_following_a_reused_name',
        'short_name: "breakers".into()', calls=('client.create_sticker_pack(', 'drop(create)',
            'client.request_sticker_pack_by_short_name(', 'client.request_sticker_pack(12)',
            'assert_eq!(attempts(&f, rpc::CREATE_PACK), 1)', 'assert_eq!(attempts(&f, rpc::UPDATE_PACK), 0)'))
    for name in ('GetPack', 'GetPackByShortName', 'CreatePack'):
        rows['Stickers/' + name]['identity_recovery_test'] = recovery


def analytics_evidence(sdk, rows, record):
    require('mod analytics_peer;' in flow_source((sdk / 'src/chats/remote/tests.rs').read_text()),
            'missing analytics peer harness')
    peer = 'src/chats/analytics/peer.rs::'
    summary = peer + 'analytics_exact_subjects_summaries_and_offline_reopen'
    series = peer + 'analytics_resume_cancel_denial_and_withdrawal'
    terminal = test_anchor(sdk, peer + 'analytics_series_distinguishes_clipped_points_from_private_or_missing_coverage',
                           calls=('ChartState::Ready', 'ChartState::Withheld', 'ChartState::NoCoverage',
                                  'GET_ANALYTICS_SERIES,', 'assert_eq!(chart.points[0].count, Some(0))',
                                  'assert_eq!(chart.points[1].count, None)'))
    test_anchor(sdk, peer + 'analytics_late_delivery_and_detached_observers_never_restore_a_grant',
                calls=('Change::ChatMembersChanged(', 'Change::PollChanged(', 'Change::PostRemoved(',
                       'Change::DailyRemoved(', 'Change::MyEntitlementsChanged(', 'drop(detached)',
                       'assert!(!c.analytics_current(42, held.revision))', 'db.clear_principal(OWNER)',
                       'assert!(held_access.await.is_err())', 'connect(db).await'))
    test_anchor(sdk, peer + 'analytics_refused_unavailable_and_malformed_do_not_publish',
                calls=('ErrorCode::Unavailable', 'ErrorCode::NotFound', 'c.resume_analytics_series(',
                       'denied.access.unwrap().metrics.is_empty()', 'assert!(calls.is_empty())'))
    owner_operation(sdk, 'chats/activity/state::withdraw', 'self.reports.invalidate()', sync=True)
    owner_operation(sdk, 'chats/analytics::analytics_current', 'state.revision==revision', '!e.expired()',
                    '!e.wake.has_changed().unwrap_or(true)', sync=True)
    owner_operation(sdk, 'chats/analytics::local_analytics', 'fence(self,owner,&live).await?',
                    'rx.changed()', 'wake.changed()', 'live.closed.cancelled()',
                    forbidden=('.analytics()', '.get_analytics_access(', '.report(', 'sleep(', 'timeout('))
    owner_operation(sdk, 'chats/analytics::report', '.get_analytics_access(p::GetAnalyticsAccessRequest',
                    'key.access(r)?', 'entry.expired()', 's.entry=Some(entry)')
    owner_operation(sdk, 'chats/analytics/validation::chart', 'interval.start!=cursor',
                    'interval.end!=midnight.min(coverage.end)', 't>p.cutoff', sync=True)
    owner_operation(sdk, 'chats/analytics/validation::series', 'Source::PendingToken(p.token.to_vec().into())',
                    '.get_analytics_series(p::GetAnalyticsSeriesRequest')
    record('Analytics/GetAnalyticsAccess', 'chats/analytics::report', series, 'ErrorCode::PermissionDenied',
           app=True, trigger='c.request_analytics_access(42, q)', calls=('GET_ANALYTICS_ACCESS,', 'ErrorCode::NotFound'))
    record('Analytics/GetAnalyticsSeries', 'chats/analytics/validation::series', series, 'ChartState::Pending',
           app=True, trigger='c.request_analytics_series(42, q, metric)',
           calls=('GET_ANALYTICS_SERIES,', 'c.resume_analytics_series(42, q, metric)', 'drop(work)', 'assert!(calls.is_empty())'))
    rows['Analytics/GetAnalyticsSeries']['supporting_tests'] = [terminal]
    for subject in ('Channel', 'Group', 'Message', 'Poll', 'Daily', 'Post'):
        method = 'Get' + subject + 'Stats'
        owner = 'chats/analytics/validation::summary'
        owner_operation(sdk, owner, f'.{snake(method)}(p::{method}Request', 'self.timing(coverage,freshness)?')
        record('Analytics/' + method, owner, summary, 'assert_eq!(req.payload, request)', app=True,
               trigger='c.request_analytics_summary(42, q)',
                   calls=(snake(method).upper() + ',', f'p::{method}Response', 'assert_eq!(req.method, path)', 'ErrorCode::PermissionDenied',
                      'c.local_analytics(42, q, None)', 'assert!(calls.is_empty())'))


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

    publication_access_evidence(sdk, rows, record)
    scoped_command_evidence(sdk, rows, record)
    boost_receipt_evidence(sdk, rows, record)
    room_command_evidence(sdk, rows, record)
    channel_command_evidence(sdk, rows, record)
    restricted_evidence(sdk, rows, record)
    bot_setting_evidence(sdk, rows, record)
    analytics_evidence(sdk, rows, record)
    schedule_evidence(sdk, rows, record)
    chat_command_evidence(sdk, rows, record)
    dialog_delivery_evidence(sdk, rows)
    read_delivery_evidence(sdk, rows)
    content_delivery_evidence(sdk, rows)
    engagement_delivery_evidence(sdk, rows)
    chat_repair_evidence(sdk, rows, record)
    channel_evidence(sdk, rows, record)
    channel_delivery_evidence(sdk, rows)
    activity_evidence(sdk, rows, record)
    identity_evidence(sdk, rows, record)
    for claim in EXECUTION:
        record(*claim)
    for key, owner, anchor, *checks in TYPED:
        trigger = ".start_foreground_sync(" if anchor == CONFIG else None
        record(key, owner, anchor, *checks, app=True, trigger=trigger)
    help_worker = 'cloud_config/reference::refresh_help'
    help_reader = 'cloud_config/reference::local_help'
    help_test = 'tests/support/cloud_config.rs::help_reference_is_maintained_without_readers_and_withdrawn_after_revalidation'
    owner_operation(sdk, help_reader, 'self.help_slot(owner,&scope,Some(language)).await?',
                    forbidden=('self.help()', 'call_raw(', 'refresh_help('))
    for method, evidence in [
        ('GetSupport', 'row.support.unwrap().phone.is_none()'),
        ('GetUpdateInfo', 'row.update.unwrap().version'),
        ('GetInviteText', 'row.invitation.as_deref()'),
        ('GetTermsOfServiceUpdate', 'row.terms.unwrap().pending.unwrap().id'),
        ('GetCountryList', 'row.countries.unwrap()[0].name'),
        ('GetTimezoneList', 'row.timezones.unwrap()[0].id'),
    ]:
        key = 'Help/' + method
        owner_operation(sdk, help_worker, f'help.{snake(method)}(')
        record(key, help_worker, help_test, f'h::{snake(method).upper()} =>', evidence,
               trigger='client.start_foreground_sync()', calls=('client.local_help(42,', 'client.subscribe_help_revisions(42)',
                                                               'assert_eq!(*hits.lock().unwrap(), before)'))
        rows[key].update(application='focused', application_owner=help_reader, application_test=help_test,
                         application_scope='local-help')
    check_function((sdk / 'tests/support/attachment_sends.rs').read_text(), 'exercise_sticker',
                   '.send_chat_sticker(42,t,asset,version)', 'req.idempotency_key,0', 'q.references,',
                   'source.asset_version', 'StickerCase::LostReply=>S::ActionDispatching',
                   'p::SaveRecentStickerRequest{sticker_id:asset', 'sequence.push(SAVE_RECENT_STICKER)',
                   'assert_eq!(*calls.lock().unwrap(),sequence)')
    for key in ('Messages/SendMedia', 'Stickers/GetStickerAssets'):
        record(key, 'sending/attachments::send_chat_sticker', STICKER, 'StickerCase::LostReply',
               app=True, trigger='exercise_sticker(')
    sticker_library_evidence(sdk, rows, record)
    daily_tray_evidence(sdk, rows, record)
    billing_summary_evidence(sdk, rows, record)
    record('Stickers/SaveRecentSticker', 'sending/attachments::send_chat_sticker',
           ATTACH + 'save_recent_sticker_follows_committed_send_once', 'StickerCase::Saved', trigger='exercise_sticker(')
    rows['Stickers/SaveRecentSticker']['supporting_tests'] = supporting(sdk, ATTACH, [
        ('save_recent_sticker_denial_preserves_send_success', 'StickerCase::SaveDenied'),
        ('save_recent_sticker_interruption_preserves_send_and_reads_back_once', 'StickerCase::SaveInterrupted'),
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
    rows['Calls/DeclineCall']['supporting_tests'].append(test_anchor(sdk,
        'src/sending/call_command_tests.rs::interrupted_decline_survives_socket_and_store_replacement_without_redispatch',
        'cmd.selected().await.unwrap(), Some(17)', 'cmd.selected().await.unwrap(), None',
        calls=('host.suspend()', 'connected(Some(open()))', 'cmd.finish(17, Terminal::Decline, None)', 'calls.is_empty()')))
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
            marker = {
                'Account/CancelProfilePhotoUpdate': 'recovery_api!(@commandsget_profile_photo_update,cancel_profile_photo_update,p::SetProfilePhotoRequest);',
                'Messages/CancelChatPhotoUpdate': 'recovery_api!(@commandsget_chat_photo_update,cancel_chat_photo_update,p::EditChatPhotoRequest);',
            }.get(key, f",{name},retained_")
            require(marker in actions, f"missing cancellation API: {key}")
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

    sticker_command_evidence(sdk, rows, record)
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
    owner_operation(sdk, "mobile_push::mobile_apns", ".register_push(", "if!scope.client.unregister_push(hex(&old)).await?",
                    "platform.token(owner)?.as_ref()!=Some(&old)", "platform.token(owner)?.as_ref()!=Some(&token)")
    owner_operation(sdk, 'push::register_push', 'd.token==req.token&&d.r#type==req.r#type&&d.lang_code==req.lang_code')
    managed_application(sdk, rows, 'Account/RegisterPush', 'mobile_push::mobile_apns', 'protected-consent-registration',
                        TOKEN, '["missing", "wrong", "kind", "language", "late"]',
                        calls=('c.mobile_apns(42, Some(vec![0xab, 1])', 'assert_eq!(os.token(42).unwrap(), Some(vec![0xab, 1]))'))
    managed_application(sdk, rows, 'Account/UnregisterPush', 'mobile_push::mobile_apns', 'confirmed-removal',
                        TOKEN, 'p::UnregisterPushResponse', calls=('assert!(c.mobile_apns(42, None, String::new(), os).await.is_err())',
                        'assert!(platform.device.lock().unwrap().is_none())'))
    publication_reply_evidence(sdk, rows)
    owner_operation(sdk, "community::set_publication_like", ".set_post_like(")
    owner_operation(sdk, 'community::delete_own_history', 'self.chat(id)?.delete_own_history_step(owner)')
    owner_operation(sdk, 'chats/history_deletion::delete_own_history_step', 'self.history_step(Step::Own)')
    owner_operation(sdk, 'chats/history_deletion::history_step',
                    'ifowner!=self.scope.owner||proof.incarnation()!=inc',
                    'db.record_history_deletion(p,s,inc,&key,&deployment,&row)',
                    'record(&operation).await?;self.scope.check(&self.client)?;scope.check()?;',
                    'letcaller=caller.with_command_cache(owner,proof.clone(),Some(operation.processed_count));'
                    'letrepair=self.message_repair(deployment.clone(),proof);',
                    'if!recorded{repair.rearm().await?;}',
                    'letreply=caller.messages().delete_history(request).await;ifletErr(error)=&reply{'
                    'iferror.is_unknown_outcome(){returnErr(error.clone().into());}}scope.check()?;'
                    'letresult=operation.apply(attempt,reply);record(&operation).await?;'
                    'committed.send(()).map_err(|_|SendError::ScopeChanged)?;finish.await.map_err(|_|SendError::ScopeChanged)??;',
                    'ifcaller.dialog_incarnation(owner).await?!=Some(inc){returnErr(SendError::ScopeChanged);}'
                    'scope.check()?;self.scope.check_identity(&self.client)?;result?;Ok(operation)')
    owner_operation(sdk, 'chats/history_deletion::apply', 'ifreply.operation_id!=self.operation_id{returnErr(SendError::Conflict);}',
                    'letcompleted=reply.completed.ok_or(SendError::Conflict)?;'
                    'ifself.processed_count.is_some_and(|n|n>reply.processed_count){returnErr(SendError::Conflict);}', sync=True)
    owner_operation(sdk, "sending/attachments::send_chat_sticker", ".submit_sticker(owner,target,asset,version,false)")
    owner_operation(sdk, "sending/attachments::submit_sticker", ".get_sticker_assets(", '.save_recent_sticker(',
                    'v.asset_version==version', 'snapshot.state==OutgoingState::ActionSucceeded')
    owner_operation(sdk, "sending/attachments::attachment_at", "query_selector(&c,job,&keys,cancel)")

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
    billing_and_call_evidence(sdk, rows, record)
    call_control_evidence(sdk, rows, record)
    call_list_evidence(sdk, rows, record)
    group_call_evidence(sdk, rows, record)
    rows["Calls/EndCall"]["supporting_tests"].append(test_anchor(
        sdk, CALL, "::END_CALL => p::EndCallResponse", "response.updates.is_empty()",
        "SyncEvent::CallsChanged", 'target_cursor("target:room:17").await, cursor', calls=(".end_call(",)))


def raw_denial(sdk, key, row):
    service, method = key.split("/")
    row["raw_denial_owner"] = "client::call_initialized"
    row["raw_denial_test"] = test_anchor(
        sdk, DENIAL, f"methods::{service.lower()}service::{snake(method).upper()},",
        "Err(tinkle_sdk::TinkleError::Configuration", calls=(".call_raw(path,", ".call_raw_cancellable(path,"))


def bot_enrollment_evidence(sdk, rows):
    # The human client's refusal and the host's target policy are not enrollment fixtures.
    row = rows["Auth/SignInBot"]
    require(row["route"] == "Managed" and row["route_owner"] == "enrollment/bot::stage"
            and "adapter" not in row and row.get("execution_test") == BOT_STAGE
            and row.get("execution_owner") == "enrollment/bot::sign_in_bot",
            "review protected bot enrollment evidence")
    runtime = compact(flow_source((sdk / "src/bot_runtime.rs").read_text()))
    require('#[cfg(not(target_arch="wasm32"))]pubmodbot_runtime;' in compact(flow_source((sdk / "src/lib.rs").read_text()))
            and 'pub(crate)modbot;' in compact(flow_source((sdk / "src/enrollment.rs").read_text()))
            and 'pubusecrate::enrollment::bot::{BotCheckpoint,BotHost,' in runtime
            and 'pub(crate)modtransport;' in runtime, "missing native bot host")
    raw_denial(sdk, "Auth/SignInBot", row)
    owner_operation(sdk, "enrollment/bot::sign_in_bot", "self.stage(token,false).await")
    owner_operation(sdk, row["route_owner"],
                    "version=self.save(version,Some(&slot)).await?;slot}};self.bootstrap(version).await?;",
                    "self.secret(auth::SIGN_IN_BOT,proto::SignInBotRequest{operation_id:slot.current.operation_id.clone(),"
                    "resume_secret:capability(&slot.current)?,bot_token:std::mem::take(&mut*token.0),}",
                    "bot.bot!=Some(true)||bot.deleted==Some(true)||reply.enrollment.as_ref().is_none_or(|e|e.user_id!=bot.id)",
                    "self.save(version,Some(&slot)).await?;Ok(())")
    owner_operation(sdk, "enrollment/bot::bootstrap",
                    "self.transport.open(&self.config,TrustSource::Bootstrap(self.trust.clone())).await?;"
                    "letresult=self.current(version).await;")
    owner_operation(sdk, "enrollment/bot::secret", "request.wipe();letresponse=self.transport.invoke(&self.config,path,bytes).await;")
    owner_operation(sdk, "bot_runtime/transport::open", "self.close().await?;",
                    "Client::dial_pinned(config,&self.port,&budget)",
                    "syntra_net::tcp::connect_stream_with_budget(")
    owner_operation(sdk, "bot_runtime/transport::invoke",
                    "if!allowed(self.returning,method){returnErr(BotError::Invalid);}",
                    "handle.conn.call_cancellable(path,std::mem::take(&mut*encoded),timeout,&attempt.cancel,)",
                    "check_wire(method,&reply)?;if!one_shot{self.initialized=true;attempt.retire=None;}")
    owner_operation(sdk, "bot_runtime/transport::allowed", "ifreturning{matches!(method,conn::KEEP_ALIVE|auth::ROTATE_ENROLLMENT"
                    "|bots::GET_COMMANDS|bots::SET_COMMANDS|bots::CLEAR_COMMANDS|bots::GET_BOT_PROFILE|bots::UPDATE_BOT_PROFILE"
                    "|bots::GET_LAUNCH_TARGET|bots::SET_LAUNCH_TARGET|bots::SET_REQUESTED_GROUP_SCOPES"
                    "|bots::SET_REQUESTED_BROADCAST_SCOPES|dm::SEND_MESSAGE|dm::GET_MESSAGES)"
                    "}else{matches!(method,auth::SIGN_IN_BOT|auth::RESUME_ENROLLMENT"
                    "|auth::ACTIVATE_ENROLLMENT|auth::GET_ENROLLMENT_DISPOSITION)}", sync=True)
    row["policy_test"] = test_anchor(
        sdk, "src/bot_runtime/transport.rs::inner_target_policy_is_closed_over_the_published_inventory",
        calls=("assert_eq!(allowed(returning, auth::SIGN_IN_BOT), !returning)",))
    owner_operation(sdk, "enrollment/bot::resume", "self.bootstrap(version).await?;",
                    "self.secret(auth::RESUME_ENROLLMENT,proto::ResumeEnrollmentRequest{"
                    "operation_id:slot.current.operation_id.clone(),resume_secret:capability(&slot.current)?,}",
                    "self.save(version,Some(&slot)).await?;Ok(slot.checkpoint())")
    owner_operation(sdk, "enrollment/bot::activate", "ifslot.checkpoint()!=BotCheckpoint::Staged",
                    "expected.state=Activeasi32;", "self.secret(auth::ACTIVATE_ENROLLMENT,",
                    "ifreply.enrollment.as_ref()!=Some(&expected){returnErr(BotError::InvalidReply);}",
                    "letversion=self.save(version,Some(&slot)).await?;self.admit(version,&slot.current).await")
    owner_operation(sdk, "enrollment/bot::admit", "self.prove(version,record).await?;",
                    "self.admitted=Some((version,status.clone()));Ok(status.user_id)")
    owner_operation(sdk, 'enrollment/bot::check_rotation', 'next.enrollment_epoch<=old.enrollment_epoch',
                    'next.handle==old.handle', 'candidate.key.as_ref().ok_or_else(invalid)?.snapshot()?',
                    'previous.key.as_ref().ok_or_else(invalid)?.snapshot()?', sync=True)
    owner_operation(sdk, 'enrollment/bot::observe_retirement', 'ifslot.checkpoint()==BotCheckpoint::Pending',
                    'self.retired(version,slot.previous.as_ref().ok_or(BotError::Conflict)?).await')
    owner_operation(sdk, 'bot_runtime::get_messages', 'body.target!=request.target', '!remaining.remove(&body.message_id)',
                    'p::MessageScheduledState::try_from(body.scheduled_state)', '(Ok(Sent),Some(1..))')
    owner_operation(sdk, "enrollment/bot::prove", "letsource=record.returning()", "self.transport.open(&self.config,source)",
                    "self.transport.invoke(&self.config,conn::KEEP_ALIVE,", ".sequence!=1", "self.current(version).await}")
    fixture = (sdk / "tests/bot_runtime.rs").read_text()
    check_function(fixture, "replace", "s.version!=expected", "assert!(!blob.expose_secret().windows(TOKEN.len()).any(|part|part==TOKEN.as_bytes()))")
    check_function(fixture, "stage", "assert!(bytes.windows(id.len()).any(|part|part==id.as_bytes()))",
                   "assert!(bytes.windows(32).any(|part|part==secret))", "assert!(self.capability==secret)", sync=True)
    check_function(fixture, "rpc", "auth::SIGN_IN_BOT=>{letr=p::SignInBotRequest::decode(b).unwrap();",
                   "self.stage(r.operation_id,&r.resume_secret,1)", "assert!(self.capability==r.resume_secret.as_ref())",
                   "assert!(self.stored.as_ref().unwrap().windows(32).any(|part|part==e.authorization_key.as_ref()))", sync=True)
    check_function(fixture, "lookup", "assert!(bytes.windows(status.len()).any(|part|part==status))", sync=True)
    check_function(fixture, "accept", "security.mode=Mode::Returning;", "support::accept_with_metadata(",
                   "s.rpc(r,returning,labels.is_some())")
    check_function(fixture, "activate", "tokio::join!(bot.activate(),async{(self.accept(false).await,self.accept(true).await)})",
                   "assert_eq!(result.unwrap(),BOT)")
    test_anchor(sdk, BOT_STAGE, calls=("peer.bootstrap(bot.sign_in_bot(token())).await.unwrap()",
                                      "assert_eq!(id.unwrap(), BOT)", "peer.activate(&mut bot).await"))
    managed_application(sdk, rows, "Auth/SignInBot", "enrollment/bot::activate", "rust-bot-enrollment",
                        BOT_RUNTIME + "cancelled_delivery_recovers_without_token_and_never_enters_a_human_session",
                        "peer.state().calls, [ auth::SIGN_IN_BOT, " + "auth::RESUME_ENROLLMENT, " * 4
                        + "auth::ACTIVATE_ENROLLMENT, KEEP_ALIVE ]",
                        "bot.checkpoint().await.unwrap(), Some(BotCheckpoint::Active)",
                        calls=("bot.sign_in_bot(token())", "peer.1.received.notified()", "peer.bootstrap(bot.resume()).await.unwrap()",
                               "peer.activate(&mut bot).await", "assert!(peer.state().issued.as_ref().unwrap().operation_id != prior)"),
                        support=supporting(sdk, BOT_RUNTIME, [
                            ("rejected_pin_never_sends_a_credential_or_falls_back", "assert!(rejected.is_err())", "Err(BotError::Transport)"),
                            ("rotation_requires_a_new_key_and_handle_even_on_recovery",
                             "bot.rotate().await, Err(BotError::InvalidReply)", "peer.bootstrap(bot.resume())"),
                            ("interrupted_rotation_probes_only_the_predecessor_and_preserves_pending_work",
                             "bot.observe_retirement()", "assert_eq!(peer.state().version, version)", "Some(BotCheckpoint::Pending)"),
                            ("exact_dm_reads_require_consistent_delivery_metadata",
                             "bot.get_messages(HUMAN, vec![88])", "(Sent, None)", "(NotScheduled, Some(1))"),
                            ("credential_denial_outage_malformed_identity_and_stale_retirement_are_not_cleanup",
                             "ErrorCode::Unavailable, BotError::Unavailable", "ErrorCode::Unauthenticated, BotError::Denied",
                             "assert_eq!(error, expected)", "Err(BotError::InvalidReply)", "Some(BotCheckpoint::Staged)"),
                        ], "bot.sign_in_bot(token())"))


def bot_evidence(sdk, rows):
    bot_enrollment_evidence(sdk, rows)
    owner_operation(sdk, "bot_sessions::owns", "matches!(method,GET_BOT_SESSIONS|REVOKE_BOT_SESSION)", sync=True)
    owner_operation(sdk, "client::call_initialized_tracked", "ifbot_sessions::owns(method){returnErr(TinkleError::Configuration(")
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
    owner_operation(sdk, "client::call_initialized_tracked",
                    "ifmatches!(method,tinkle_sdk_schema::methods::callsservice::END_GROUP_CALL"
                    "|tinkle_sdk_schema::methods::authservice::SIGN_IN_BOT"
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
                    "current.snapshot!=self.snapshot", "management.pending()", "self.verify_end(&bytes,delivery)")
    owner_operation(sdk, "restricted::verify_end", "p::EndGroupCallResponse::decode(bytes)",
                    "mutation_response::action_receipt(END_GROUP_CALL,bytes,&mutentries)",
                    "self.withdraw(entries,delivery)", "self.host.lookup(self.room,self.id)",
                    "call.revision>self.revision()", "self.matches_end(&call)", "Some(State::EndedAt(_))", "call.participant_count==0")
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
    owner_operation(sdk, "client::call_initialized_tracked", "content_settings::ContentWriter::reserve(self)")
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
    require("RecentReactionsChanged(_)=>{self.recent_reactions=true;}" in compact(project), "review recent reaction admission")
    owner_operation(sdk, "updates::update_step", "ifpage.recent_reactions{",
                    "page.applied.recent_reactions=Some(self.fetch_recent_reactions(owner).await?);",
                    "pos.commit(db,change,")
    storage = (sdk.parent / "tinkle-sdk-storage/src/updates.rs").read_text()
    check_function(storage, "commit", "ifletSome(reactions)=&applied.recent_reactions{reactions.replace(&tx,self)?;",
                   'Transition::Cut(next)|Transition::AccountCut{next,..}ifself.revision==0=>{'
                   'invalidate_projection(&tx,p)?;reactions::clear(&tx,self)?;(next,Pending::Build,false)}',
                   'Transition::Reset(next)|Transition::AccountReset{next,..}ifself.checkpoint().is_some()=>{'
                   'invalidate_projection(&tx,p)?;reactions::clear(&tx,self)?;', sync=True)
    check_function((sdk.parent / 'tinkle-sdk-storage/src/updates/reactions.rs').read_text(), 'clear',
                   '"DELETEFROMrecipient_recent_reactions_v1WHEREprincipal=?ANDdeployment=?",params![pos.pass.principal,pos.deployment]', sync=True)
    row['initial_cut_tests'] = [
        test_anchor(sdk, 'src/updates/configuration_barrier_tests.rs::first_protected_cut_retires_ordinary_reactions_and_a_late_read_across_reopen',
                    'assert_eq!(f.progress(), (b"cut".to_vec(), 1, true))', 'resumed.wait(b"cut", 0, Status::CaughtUp)',
                    calls=('ordinary: true', 'reader.load_recent_reactions(42)', 'let held = f.held_read(GET_RECENT_REACTIONS).await',
                           '.start_cloud(Mode::protected_fixture(&f.client, true, None))', 'held.send(choices).unwrap()',
                           'matches!(late, Err(TinkleError::Sync(reason))', 'assert!(!discovery.0.is_closed())',
                           'assert_eq!(plan.cuts, 0)', 'assert!(!plan.reads.iter().any(|m| m == GET_RECENT_REACTIONS))')),
        test_anchor(sdk, '../tinkle-sdk-storage/src/updates/reactions.rs::first_cut_withdraws_only_its_collection_and_fences_pre_cut_writers',
                    'assert!(pos.commit(&db, Transition::Cut(b"cut"), || false).is_err())',
                    'pos.commit(&db, Transition::Cut(b"cut"), || true).unwrap()',
                    'assert!(db.reaction_scope(owner, "original").unwrap() != held)',
                    'assert!(db.local_recent_reactions(owner, "other").unwrap().is_some())',
                    calls=('.commit_recent_reactions(', 'serial, &held, &choices, || true) .is_err()')),
    ]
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
    require(f'_account@({group})=>{{if!valid_account_change(&_account,None)'
            '{returnErr(invalid());}}' in compact(project), 'review account recipient validation')
    owner_operation(sdk, 'updates::account_withdrawal',
                    'valid_account_change(change,Some(owner))', '.project(change.clone(),"recipient-policy-probe")',
                    'UserChanged(x)ifx.user_id==owner=>work.profile=true',
                    'NotificationSettingsChanged(x)ifx.scopes.is_empty()=>work.slots.extend(7..=9)',
                    *ACCOUNT_POLICIES.values(), sync=True)
    owner_operation(sdk, 'updates::update_step', 'let(mutaccount,blocked)=',
                    'account_withdrawal(owner,&batch.updates)', 'ifletErr(error)=self.bind_recipient_account(owner,&mutwork).await{failure=Some(error);work=Default::default();}',
                    'matchself.withdraw_recipient_account(pos,&work).await', 'page.applied.account=account;',
                    'entry.change.ok_or_else(invalid).and_then(|change|page.project(change,&self.cloud_namespace))',
                    'ifletSome(work)=&account{wake_account_repair(self,generation,work);}')
    owner_operation(sdk, 'updates::wake_account_repair', 'generation.account_updates.repair(',
                    'generation.invalidate_profile()',
                    'ifwork.slots.contains(&12){client.session_state.withdraw_recipient(generation.clone());}', sync=True)
    owner_operation(sdk, 'updates::begin_updates', 'ifdemand.sessions{self.session_state.withdraw_recipient(generation.clone());}',
                    'if_repair.3&&!demand.sessions{self.session_state.withdraw_recipient(generation.clone());}')
    owner_operation(sdk, 'session::withdraw_recipient', 'self.submit(Transition::RecipientWithdrawal(generation));', sync=True)
    owner_operation(sdk, 'session::apply', 'Transition::RecipientWithdrawal(generation)if!signed_out&&self.matches(&generation)=>{'
                    'self.state.sessions=None;self.dirty=true;self.demand=self.demand.saturating_add(1);}',
                    'Transition::Review(generation,demand,sessions)ifself.active_on(&generation)&&self.demand==demand=>{'
                    'self.state.sessions=Some(sessions);}', sync=True)
    rows['SessionChanged']['review_withdrawal_tests'] = [
        test_anchor(sdk, 'src/session.rs::recipient_withdrawal_replaces_unread_review_and_fences_held_replies', calls=(
            'owner.withdraw_recipient(retired)', 'assert!(owner.review_current(&current, held))',
            'owner.withdraw_recipient(current.clone())', 'owner.submit(Transition::Review( current.clone(), held,',
            'assert!(withdrawn.sessions.is_none())', 'assert_eq!(replacement.next().await.unwrap(), withdrawn)',
            'assert!(fresh > held)', 'assert_eq!(replacement.next().await.unwrap().sessions, Some(vec![]))')),
        test_anchor(sdk, 'src/updates/configuration_barrier_tests.rs::recipient_reset_withdraws_unread_sessions_until_a_fresh_review',
                    'assert_eq!(f.progress(), (b"reset".to_vec(), 1, true))', 'f.wait(b"reset", 0, Status::CaughtUp)',
                    calls=('Fixture::authorized(', 'ResultPage::ResetRequired(', 'assert_eq!(req.method, a::GET_SESSIONS)',
                           'assert!(withdrawn.sessions.is_none())', 'assert!(fresh.next().await.unwrap().sessions.is_none())',
                           'held.send(sessions()).unwrap()', 'assert_eq!(reviewed.sessions.unwrap()[0].id, SESSION)')),
    ]
    rows['UserChanged']['held_peer_test'] = test_anchor(
        sdk, 'tests/support/viewer_users.rs::held_channel_sidecar_loses_to_a_live_peer_invalidation_without_foreground_retrieval',
        calls=('let gate = arm(&f, channels::GET_PARTICIPANTS)', 'channel.get_participants(', 'host.notify(',
               'update::Change::UserChanged(UserChanged { user_id: PEER })', 'gate.released.notify_one()',
               '.local_users(OWNER, vec![PEER, PEER])', '[LocalUser::Unknown { .. }, LocalUser::Unknown { .. }]',
               'assert_eq!(f.state.lock().unwrap().application_calls, calls)'))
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
         'for partial in [true, false]', 'reader.update_step(pass, true)', 'send.send(recipient_reply(updates, b"cut", partial))',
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
    denials = worker_denial_evidence(sdk)
    rows['UserChanged']['owner_negative_tests'] = owner_negative_evidence(sdk)
    for name in ACCOUNT_POLICIES:
        row = rows[name]
        require(row.get('test') == primary and row['recipient'] == 'reread', f'review account replay: {name}')
        row.update(withdrawal_owner='updates::account_withdrawal', repair_owner='updates::wake_account_repair',
                   supporting_tests=supports.copy(), storage_tests=storage_tests.copy(), actual_worker_tests=workers.copy(),
                   worker_denial_tests=denials[name])


def owner_negative_evidence(sdk):
    # A missing phone is not itself evidence of a completed, scoped read.
    require('#[path="worker_owner_tests.rs"]modowner;' in compact(flow_source(
        (sdk / 'src/updates/worker_denial_tests.rs').read_text())), 'missing owner worker tests')
    owner_operation(sdk, 'self_profile::decode_owner', 'ifuser.id!=user_id||user.deleted==Some(true){returnErr(invalid());}',
                    'letSome(phone)=user.phone_numberelse{crate::service_catalog::mutation_response::exact_fields('
                    '".tinkle.v1.GetUserCompleteResponse",bytes,)', 'returnOk(None);', sync=True)
    owner_operation(sdk, 'self_profile/local::refresh_profile', 'self.live_conn().await?', 'initialized.lock()',
                    'Ok(None)=>ProfileRead::Hidden', 'code:syntra_core::ErrorCode::NotFound,raw_code:None,..}),)'
                    'if!e.is_unknown_outcome()=>ProfileRead::Hidden', 'commit(slot,ProfileRead::Invalid,generation,demand)',
                    'ifscope.key(Some(cache)).await?.0!=key{returnErr(retired());}')
    owner_operation(sdk, 'self_profile/local::revision', 'self.state.borrow().requested', sync=True)
    owner_operation(sdk, 'self_profile/local::commit', 'letcurrent=||profile.revision()==demand&&scope.check().is_ok();',
                    'ProfileRead::Hidden=>scope.db.commit_profile_read(slot,None,current)',
                    'ProfileRead::Invalid=>scope.db.commit_profile(slot,None)')
    storage = sdk.parent / 'tinkle-sdk-storage/src'
    profile = (storage / 'self_profile.rs').read_text()
    check_function(profile, 'commit_profile_read', 'lethidden=row.is_none();self.write_profile(slot,row,hidden,current)', sync=True)
    check_function(profile, 'write_profile', 'ifhidden&&tx.execute("INSERTINTOself_profile_hidden_v1('
                   'principal,deployment,enrollment,revision)VALUES(?,?,?,?)",(p,d,e,next),)?!=1',
                   'if!current(){returnErr(StorageError::CacheScopeChanged);}tx.commit()?;', sync=True)
    check_function((storage / 'updates/account.rs').read_text(), 'finish',
                   '5ifid==0=>tx.query_row("SELECTEXISTS(SELECT1FROMself_profile_v1pLEFTJOINself_profile_hidden_v1h'
                   'USING(principal,deployment,enrollment,revision)WHEREp.principal=?ANDp.deployment=?ANDp.enrollment=?ANDp.revision>?'
                   'AND((p.phoneISNOTNULLANDp.display_nameISNOTNULL)OR(p.phoneISNULLANDp.display_nameISNULLANDh.revisionISNOTNULL)))",'
                   'params![p,d,e,revision]', sync=True)
    owner_operation(sdk, 'updates/worker_owner_tests::hidden', 'progress(db)==(checkpoint.to_vec(),0,0)',
                    'assert_eq!(Selector::Owner.projection(&f.client).await.unwrap(),None)', 'LocalUser::Unknown{user_id:OWNER}',
                    'f.client.session_status().await.authorization,SessionAuthorization::Active')
    return [
        test_anchor(sdk, 'src/updates/worker_owner_tests.rs::owner_not_found_settles_without_disclosure_and_withheld_phone_repairs_after_reopen',
                    'hidden(&f, &db, b"missing")', 'hidden(&f, &db, b"withheld")', 'caught_up(&f.client, &db, b"visible")',
                    calls=('syntra_core::ErrorCode::NotFound', 'user.phone_number = None', 'malformed.extend_from_slice(&[8, 42])',
                           'syntra_core::ErrorCode::Unavailable', 'assert_eq!(obligations(&db), work)',
                           'Fixture::open(path, store, Selector::Owner, true)', 'assert_eq!(f.gate.plan.lock().unwrap().cuts, 0)')),
        test_anchor(sdk, 'src/self_profile.rs::only_a_valid_exact_owner_can_withhold_the_phone', calls=(
            'assert!(decode_owner(&bytes, 42).unwrap().is_none())', 'assert!(decode_owner(&bytes, 43).is_err())',
            'assert!(decode_profile(&bytes, 42).is_err())')),
        test_anchor(sdk, '../tinkle-sdk-storage/src/updates/account_tests.rs::hidden_owner_read_survives_reopen_but_not_a_new_invalidation',
                    'db.invalidate_profile(P, "trust", "scope")', calls=('db.commit_profile_read(stale, None, || true).is_err()',
                    'assert!(finish(&db, &a).is_err())', 'drop(db); let db = open()', 'finish(&db, &a).unwrap()',
                    'db.clear_principal(P)', 'assert_eq!(count, 0)')),
    ]


def worker_denial_evidence(sdk):
    parent = flow_source((sdk / 'src/updates/worker_tests.rs').read_text())
    require('#[path="worker_denial_tests.rs"]moddenial;' in compact(parent), 'missing denial worker module')
    path = 'src/updates/worker_denial_tests.rs'
    fixture = (sdk / path).read_text()
    # These tests are generated by case!, not standalone functions. Bind each to its actual held RPC.
    source = compact(flow_source(fixture))
    require('macro_rules!case{($test:ident,$selector:ident)=>{#[tokio::test(flavor="current_thread")]'
            'asyncfn$test(){timeout(Duration::from_secs(60),exercise(Selector::$selector)).await.unwrap();}};}'
            in source, 'review denial test generator')
    expected = []
    denials = {name: [] for name in ACCOUNT_POLICIES}
    for tag, selector, method in [
        (28, 'Peer', 'u::GET_USERS'), (28, 'Owner', 'u::GET_USER_COMPLETE'), (29, 'Contacts', 'c::GET_CONTACTS'),
        (30, 'Block', 'c::GET_BLOCKED'), (31, 'Privacy', 'a::GET_PRIVACY'), (32, 'Notifications', 'a::GET_NOTIFICATION_SETTINGS'),
        (33, 'Content', 'a::GET_CONTENT_SETTINGS'), (34, 'Gallery', 'a::GET_PROFILE_PHOTOS'), (35, 'Sessions', 'a::GET_SESSIONS'),
    ]:
        test = f'recipient_denied_restart_scope_loss_late_{tag}_{selector.lower()}'
        expected.append((test, selector))
        change = 'returnChange::UserChanged(p::UserChanged{user_id:OWNER})' if selector == 'Owner' else str(tag - 28)
        check_function(fixture, 'change', f'Self::{selector}=>{change},', 'hints().remove(index)', sync=True)
        check_function(fixture, 'matches', f'(Self::{selector},{method})', sync=True)
        denials[list(ACCOUNT_POLICIES)[tag - 28]].append(path + '::' + test)
    require(re.findall(r'^case!\(\s*(\w+),\s*(\w+)\s*\);', RUST_TOKENS.sub(' ', fixture), re.M) == expected,
            'review nine worker denial selectors')
    check_function(fixture, 'open', 'client.restore_active_enrollment(store)', 'accept(sc::Mode::Returning).await',
                   'ifhold.load(Ordering::SeqCst)&&selector.matches(&req)', 'tx.send(Read{reply,payload}).await',
                   'wait.await.unwrap()', 'outcome:Some(outcome)')
    check_function(fixture, 'page', 'complete(vec![selector.change()],checkpoint)', 'self.client.request_sync(OWNER)')
    check_function(fixture, 'pending', 'assert_ne!(status,CloudSyncStatus::CaughtUp)', 'assert_eq!(progress(db),expected)',
                   'selector.withdrawn(db)', 'assert_eq!(result.unwrap(),None)', 'assert!(!read.reply.is_closed())')
    check_function(fixture, 'reopen', 'assert_eq!(obligations(&db),work)', 'f.client.start_committed_sync()',
                   'assert_eq!(f.gate.plan.lock().unwrap().cuts,0)', 'repair.succeed();selector.repaired(&f.client,&db,checkpoint).await;',
                   'assert!(obligations(&db).is_empty())')
    check_function(fixture, 'repaired', 'caught_up(client,db,checkpoint).await', 'assert_eq!(value,Some(true))')
    check_function(fixture, 'exercise', 'f.page(selector,b"denied").await;', 'f.pending(&db,selector,b"denied").await',
                   'read.reply.send(Outcome::Error(RpcError{code:syntra_core::ErrorCode::PermissionDeniedasi32,',
                   'assert_eq!(denied.status.authorization,SessionAuthorization::Unknown)',
                   'assert!(selector.projection(&f.client).await.is_err())', 'assert_eq!(progress(&db),durable)',
                   'Fixture::reopen(path,store.clone(),selector,b"denied",&work)', 'f.pending(&db,selector,b"late")',
                   'f.client.invalidate_retirement_binding().await', 'assert_ne!(fresh.source_revision,f.client.retirement.revision())',
                   'late.succeed();timeout(', 'whilef.client.pending_len().await!=0', 'row.active_date==LATE_DATE',
                   'Fixture::reopen(path,store,selector,b"late",&work)', 'assert!(!published_late,')
    return denials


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
         'let blocked = local_read(&client, &db, "directory scope changed", async || {',
         'client.local_is_blocked(OWNER, PEER).await', 'assert_eq!( blocked, Some(false),',
         'rpc::accountservice::GET_SESSIONS', 'plan.reads.iter().filter(|m| m.as_str() == method).count() >= 2'),
        ('recipient_interrupted_restart_reissues_durable_work_without_reseeding',
         'gate.restore(path, store)', 'assert!(!client.committed_sync_enabled())',
         'assert_eq!(progress(&db), durable)', 'assert_eq!(obligations(&db), work)',
         'gate.plan.lock().unwrap().cuts, 0,', '.all(|p| p == b"durable")'),
    ], 'client.start_committed_sync()', 'gate.held(', 'blocked(', 'gate.release(', 'caught_up(')


def publication_reply_evidence(sdk, rows):
    # Separate the direct receipt from the retained operation's SQLite decision.
    source = (sdk / 'src/publications.rs').read_text()
    direct = (sdk / 'src/publications/direct.rs').read_text()
    owner_operation(sdk, 'sending/direct::call', 'crate::publications::Direct::decode(method,&payload)?',
                    'selection.actor(caller.check_owner_read(None)?)?', 'selection.validate(method,&raw,&mutentries)')
    check_function(direct, 'validate', 'mutation_response::action_receipt(method,raw,entries)',
                   'Receipt::from_wire(self.kind,self.request_id,self.dual,&wire)', sync=True)
    check_function(source, 'method', 'Self::Daily=>socialservice::PUBLISH_DAILY',
                   'Self::Post=>socialservice::PUBLISH_POST', sync=True)
    require('#[cfg(test)]#[path="publication_reply_tests.rs"]modreply_tests;' in compact(flow_source(source)),
            'missing retained publication reply tests')
    check_function(source, 'publication', 'ifdispatch&&slot.receipt.is_none(){let(id,dual)=slot.binding(owner,kind)?;',
                   'db.replace_publication_slot(', 'previous.as_ref()', 'DELIVERIES.try_acquire()',
                   'original.check().is_ok()&&(!admission||!require_active||caller.check_owner_read(Some(owner)).is_ok())',
                   'reply_scope(&client,owner,scope.cache_incarnation()).await?;',
                   'letmethod=kind.method();', 'client.message_read_scope(method).await?',
                   'letfrozen=save(row,&slot,true).await?;', 'attempt.channel_attempt(slot.original.clone().ok_or(E::NotFound)?,',
                   'mutation_response::action_receipt(method,&bytes,&mutentries,).map_err(|_|E::InvalidRequest)'
                   '.and_then(|wire|slot.confirm(kind,id,dual,&wire));letsettle=async{receipt?;save(Some(frozen),&slot,true).await?;',
                   'Box::pin(finish_reply(&client,proof,entries,permit,producer,&budget,settle,)).await?;')
    check_function(source, 'confirm', 'Receipt::from_wire(kind,request_id,dual,bytes)?;',
                   'self.original=None;self.items.clear();self.receipt=Some(receipt)', sync=True)
    check_function(source, 'from_wire', 'ifdual!=r.post_id.is_some()', 'receipt.valid(kind)', sync=True)
    owner_operation(sdk, 'service_catalog/mutation_response::action_receipt', '||crate::publications::owns(method)',
                    'ifwrong_envelope{returnErr(invalid());}', 'exact_fields(output,&receipt)?;', sync=True)
    check_function(source, 'valid', 'self.daily_id.into_iter().chain(self.post_id).all(|id|id>0)', sync=True)
    check_function(source, 'load', 'slot.original.is_some()||!slot.items.is_empty()||!r.valid(kind)',
                   'slot.encode_to_vec()!=bytes', sync=True)
    storage = (sdk.parent / 'tinkle-sdk-storage/src/publications.rs').read_text()
    check_function(storage, 'replace_publication_slot', 'Self::cache_incarnation(&tx,principal)?!=incarnation',
                   'params![body,principal,source,kind,revision,original]', 'if!current(){returnErr(StorageError::CacheScopeChanged);}',
                   'tx.commit()?;', sync=True)
    check_function(source, 'reply_scope', 'client.bound_transfer_generation()', 'cache!=incarnation',
                   'self_profile::account_scope(client,owner).await?',
                   'client.capture_profile_reply_scope(owner).await?.filter(|(id,proof)|*id==owner&&proof.incarnation()==incarnation)')
    check_function(source, 'finish_reply', 'letdelivery=tokio::spawn(asyncmove{let_keep=(permit,producer);'
                   'ifletSome(rooms)=rooms', 'caller.retain_profile_reply_withdrawals(proof.0,&mutentries)?;',
                   'ifentries.is_empty()||decision.await.is_err(){returnOk(());}',
                   'if!publication_active(&worker)||worker.owner_gone().is_cancelled()',
                   'service_catalog::route_action_reply(&worker,proof,entries,true,)',
                   'letresult=settle.await;ifresult.is_ok(){let_=committed.send(());}else{drop(committed);}'
                   'crate::services::preflight(', 'delivery.await.map_err(|_|crate::cache_read::closed())')
    fixture = (sdk / 'src/publication_reply_tests.rs').read_text()
    check_function(fixture, 'siblings', 'Change::DailyRemoved(', 'Change::PostRemoved(', 'addition(52)',
                   'Change::MessagesRemoved(', 'message_id:51', sync=True)
    check_function(fixture, 'exercise', 'client.submit_prepared_publication(', 'client.publication(42,kind,Command::Retry)',
                   'ifcase==Case::WriteFailed{drop(db);drop(client);let(client,host,calls)=scripted(&dir).await;',
                   'assert_eq!(draft.snapshot.items,slot.items)', 'assert!(draft.snapshot.pending&&draft.snapshot.receipt.is_none())',
                   'assert_eq!(request.payload,original)', 'assert_eq!(saved.receipt.as_ref(),Some(&receipt))',
                   'assert!(matches!(result,Err(E::Conflict)))', 'assert!(matches!(result,Err(E::Storage)))',
                   'letdelivered=!matches!(case,Case::Denied|Case::RetryDenied|Case::Dropped|Case::Replaced);',
                   'ifcase==Case::RetryDenied{assert_eq!(read(),(rev,frozen));}',
                   'assert_eq!(visible(&db,51),!delivered,', 'visible(&db,52),matches!(case,Case::Commit|Case::ExplicitRetry)',
                   'assert_eq!(db.load_journal("user:42",ROOM).unwrap(),None)', 'assert!(calls.is_empty())')
    name = 'retained_daily_and_post_gate_live_siblings_on_exact_slot_commit'
    anchor = 'src/publication_reply_tests.rs::' + name
    _, wrapper = fixture_body(sdk, anchor)
    require(compact(RUST_TOKENS.sub(' ', wrapper)) == 'forkindin[Kind::Daily,Kind::Post]{forcasein['
            'Case::Commit,Case::ExplicitRetry,Case::Duplicate,Case::Incomplete,Case::Conflict,Case::Substituted,Case::WriteFailed,'
            'Case::Denied,Case::RetryDenied,Case::Dropped,Case::Replaced,]{timeout(WAIT,Box::pin(exercise(kind,case))).await.unwrap();}}',
            'review retained publication matrix')
    dropped = test_anchor(sdk, 'src/publication_reply_tests.rs::dropping_settlement_preserves_withdrawals_without_authorizing_additions',
                          calls=('Box::pin(finish_reply(', 'std::future::pending()', 'drop(work)', 'while visible(&db, 51)',
                                 'assert!(!visible(&db, 52))'))
    tests = 'src/sending/publication_command_tests.rs::'
    require('mod publication_command_tests;' in flow_source((sdk / 'src/sending/direct_tests.rs').read_text()),
            'missing direct publication harness')
    test_anchor(sdk, tests + 'direct_publish_loss_and_cancellation_do_not_replay',
                calls=('edits().into_iter().chain(', 'host.suspend()', 'error.is_unknown_outcome()',
                       'sticker_command_tests::interrupted(method, request)'))
    check_function(fixture, 'lost_publication', 'e.is_unknown_outcome()', 'assert_eq!(sent.payload,request)',
                   'assert_eq!(r.media,expected)', 'assert_eq!(stored.receipt.as_ref(),Some(&receipt))')
    owner_operation(sdk, 'publications/draft::local_publication_draft', 'slot.basis(owner,kind,inc,rev)',
                    'Ok(Command::Inspect)', forbidden=('Command::Submit', 'Command::Retry'))
    owner_operation(sdk, 'publications/draft::change_publication_draft', 'Sending::prepared_sources(&scope,preparations)',
                    'slot.basis(owner,kind,inc,rev)!=basis', 'Command::Retryifslot.original.is_none()=>Err(E::NotFound)')
    selection = test_anchor(sdk, 'src/chats/attachment_tests.rs::publication_selection_resolves_completed_uploads_without_reopening_the_picker',
                            calls=('prepare_photo(', 'DraftChange::Stage', 'assert_eq!(reopened.basis, staged.basis)',
                                   'Err(SendError::Conflict)', 'assert!(calls.try_recv().is_err())'))
    test_anchor(sdk, 'src/publication_reply_tests.rs::failed_freeze_keeps_the_draft_without_dispatch',
                calls=('client.submit_prepared_publication(', 'assert!(calls.is_empty())',
                       'client.local_publication_draft(42, kind)', 'DraftChange::Retry', 'Err(E::NotFound)'))
    for method in ('PublishDaily', 'PublishPost'):
        receipt = test_anchor(sdk, tests + 'direct_publications_require_every_identity_and_keep_original_media_order',
                              calls=(f'social.{snake(method)}(', 'Err(TinkleError::Codec(_))',
                                     'tokio::time::timeout(WAIT, viewer)'))
        rows['Social/' + method].update(response_handling='publication-receipt', response_owner='sending/direct::call',
                                        response_test=receipt, retained_reply_owner='publications::finish_reply',
                                        retained_reply_tests=[anchor, dropped], prepared_selection_test=selection)
    edits = (sdk / 'src/sending/publication_command_tests.rs').read_text()
    owner_operation(sdk, 'sending/direct::call', 'social::Edit::decode(method,&payload)?',
                    'edit.admit(caller).await?', 'edit.validate(method,&raw,&mutentries)')
    owner_operation(sdk, 'sending/direct/social::validate', 'mutation_response::action_receipt(method,raw,entries)',
                    'ifresult.post_id<=0', 'rooms::repair_body_hints(entries,receipt.is_ok())', sync=True)
    receipt = test_anchor(sdk, tests + 'social_edits_bind_kind_and_never_disclose_unrelated_bodies',
                          calls=('for (method, payload) in edits()', 'client.call_raw(method, payload.clone(), 3000)',
                                 'poll!(&mut daily)', 'poll!(&mut post)', 'Err(TinkleError::Codec(_))'))
    for method in ('EditDaily', 'DeleteDaily', 'MarkDailySeen', 'EditPost', 'DeletePost', 'SetPostLike', 'SaveDailyAsPost'):
        ident = 's::' + snake(method).upper()
        check_function(edits, 'edits', ident, sync=True)
        owner_operation(sdk, 'sending/direct/social::decode', ident, sync=True)
        rows['Social/' + method].update(response_handling='social-receipt', response_owner='sending/direct::call',
                                        response_test=receipt)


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
    owner_operation(sdk, 'publication_viewer::invalidate_publication_viewers', 'self.stop_publication_viewers(hints).await')
    owner_operation(sdk, 'publication_viewer::stop_publication_viewers',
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


def community_read_evidence(sdk, rows):
    """Local display, maintenance and explicit availability have different owners."""
    sweep = 'updates/room_state::'
    pages = 'updates/room_state/pages::'
    cases = 'src/updates/room_state/tests.rs::'
    group = cases + 'room_state_group_live_pages_past_400_stay_partial_and_queries_are_local'
    channel = cases + 'room_state_channel_exact_viewer_restricted_filter_and_join_requests'
    owner_operation(sdk, 'cloud::run_cloud_pass', 'rooms.turn(self,&pass)', 'bots.turn(self,&pass)')
    owner_operation(sdk, sweep + 'turn', 'db.claim_room(', 'reader.details(kind,now).await?',
                    'reader.advance(&mutroom).await?', 'claim.finish(db,value,due,expires,')
    owner_operation(sdk, sweep + 'read', 'self.client.update_rpc(method,request).await?',
                    'exact_fields(rpc.output_type,&wire)?')
    owner_operation(sdk, sweep + 'refresh_basic', 'self.confirm_route(kind).await?',
                    'fence.repair_reply_chat(db,id,true,ops.as_ref(),', 'g.room_demand.visible(id).is_some()')
    owner_operation(sdk, 'chats/room_commands::before_dispatch', 'caller.chat(ChatId::Room(basis.id))?',
                    'latest.viewer!=basis.viewer', '!latest.permits(self.owner,*right)', 'self.started.swap(true,SeqCst)')
    owner_operation(sdk, 'chats/room/local::room_selection', 'selected.bytes(&db)?',
                    'scope.resolve::<usize>(cursor.as_deref(),binding.as_bytes())?',
                    '.preference_epoch(&socket)?', 'before!=current.as_ref().and_then(|(_,lease)|*lease)',
                    forbidden=('call_raw(', 'update_rpc(', 'request_sync('))
    test_anchor(sdk, cases + 'room_action_rechecks_the_selected_actor_after_initialization',
                calls=('init.lock().await', 'room.set_history_ttl(60)', '.withdraw_room_state(&pass, Some(&[7])',
                       'assert!(rx.try_recv().is_err())'))
    test_anchor(sdk, cases + 'room_live_leaves_and_envelopes_withdraw_before_authorized_repair',
                calls=('tinkle_sdk_schema::sync::DIALOG_UPDATE_URL', 'Change::ChatRemoved(',
                       'p::ConversationAccessChanged', 'sweep.turn(&reader, &pass)'))
    test_anchor(sdk, cases + 'channel_denial_malformed_pages_and_conflicting_actor_never_prove_membership',
                calls=('channels::GET_PARTICIPANT,', 'channels::GET_PARTICIPANTS,',
                       'channels::GET_JOIN_REQUESTS,', 'Status::Failed', 'LocalCoverage::Unknown'))
    owner_operation(sdk, pages + 'advance', 'self.group_members(room,&mutlist).await',
                    'self.offset(&mutlist,Some(filter),room.chat.owner_id)', 'self.offset(&mutlist,None,room.chat.owner_id)')
    owner_operation(sdk, 'updates/room_state/tests::request', 'assert_eq!(req.method,method)',
                    'assert_eq!(req.payload,expected.encode_to_vec())')
    test_anchor(sdk, cases + 'room_state_cancelled_claim_and_denied_roster_never_prove_empty',
                'LocalCoverage::Unknown', 'room.local_room_member(3)', 'assert!(rx.try_recv().is_err())')
    test_anchor(sdk, cases + 'room_state_ordinary_viewer_skips_both_privileged_channel_reads',
                'Members::Restricted', 'LocalCoverage::Unknown', 'assert!(rx.try_recv().is_err())')
    owner_operation(sdk, 'updates/room_state/tests::channel_pages',
                    'channels::GET_PARTICIPANTS,', 'channels::GET_JOIN_REQUESTS,')
    local = 'chats/room/local::'
    for key, owner, ident, reader, fixture, result in (
        ('Messages/GetChatDetails', sweep + 'details', 'messages::GET_CHAT_DETAILS', 'local_room_details',
         group, 'detail.ttl_seconds, Some(300)'),
        ('Messages/GetRoomMembers', pages + 'group_members', 'messages::GET_ROOM_MEMBERS', 'local_room_members',
         group, 'assert_eq!(count, 501)'),
        ('Channels/GetParticipant', sweep + 'participant', 'channels::GET_PARTICIPANT,', 'local_room_details',
         channel, 'd.viewer.unwrap().admin_rights.unwrap().manage_participants'),
        ('Channels/GetParticipants', pages + 'offset', 'channels::GET_PARTICIPANTS', 'local_room_members',
         channel, 'banned.members[0].channel_restrictions.unwrap().send_media'),
        ('Channels/GetJoinRequests', pages + 'offset', 'channels::GET_JOIN_REQUESTS', 'local_join_requests',
         channel, 'assert_eq!(request_ids, [88, 89])'),
    ):
        owner_operation(sdk, owner, ident)
        owner_operation(sdk, local + reader, 'room_selection(', forbidden=('call_raw(', 'update_rpc(', 'request_sync('))
        fixture_read = 'channel_pages(&mut rx, 0).await' if key in (
            'Channels/GetParticipants', 'Channels/GetJoinRequests') else ident
        test = test_anchor(sdk, fixture, result, calls=(fixture_read, 'sweep.turn(&reader, &pass)',
                                                     '.' + reader + '(', 'assert!(rx.try_recv().is_err())'))
        row = rows[key]
        require(not row['response_updates'], f'unexpected response updates: {key}')
        row.update(execution='focused', execution_owner=owner, execution_test=test, application='focused',
                   application_scope='committed-room-observation', application_owner=local + reader,
                   application_test=test, repair_owner=owner)
    for key, owner, ident in (
        ('Messages/GetChats', sweep + 'confirm_route', 'messages::GET_CHATS,'),
        ('Channels/GetChannels', sweep + 'confirm_route', 'channels::GET_CHANNELS,'),
        ('Channels/GetFullChannel', sweep + 'details', 'channels::GET_FULL_CHANNEL,'),
        ('Bots/GetCommands', 'updates/bots::commands', 'rpc::GET_COMMANDS,'),
        ('Bots/GetLaunchTarget', 'updates/bots::launch', 'rpc::GET_LAUNCH_TARGET,'),
        ('Bots/GetBotProfile', 'updates/bots::profile', 'rpc::GET_BOT_PROFILE,'),
        ('Bots/ListOwnedBots', 'updates/bots::owned', 'rpc::LIST_OWNED_BOTS,'),
        ('Bots/CanMessageMe', 'updates/bots/display::maintain', 'rpc::CAN_MESSAGE_ME,'),
    ):
        owner_operation(sdk, owner, ident)
        rows[key]['repair_owner'] = owner
    owner_operation(sdk, 'updates/bots/display::turn', 'self.maintain(client,pass).await', 'client.check_cloud_generation()?')
    owner_operation(sdk, 'updates/bots/display::maintain', 'reader.owned().await', 'reader.commands(r).await?',
                    'reader.profile(&req).await?', 'reader.launch(r).await?', 'scope.publish(',
                    'scope_for(&caller,user).is_ok_and(|active|same_scope(&active,&expected))')
    owner_operation(sdk, 'updates/bots/display::display_bot', '.cloud_db(move|db|query_scope.local(db,key))',
                    'g.bot_demand.serial.load(Ordering::SeqCst)!=serial', 'Stamp::capture(&caller,&pass,rev)?!=stamp',
                    '!same_scope(&scope_for(&caller,user)?,&scope)',
                    forbidden=('track_bot(', 'request_sync(', 'update_rpc('))
    display = test_anchor(sdk, 'src/updates/bots/display_tests.rs::protected_bot_settings_readback_and_revision_never_replay_grant',
                          calls=('c.local_owned_bots()', 'c.local_bot_settings(permission())', 'c.allow_bot_messages(72)',
                                 'g.bot_demand.pending.lock()', 'rpc::GET_COMMANDS,', 'rpc::GET_LAUNCH_TARGET,',
                                 'rpc::GET_BOT_PROFILE,', 'rpc::CAN_MESSAGE_ME,', 'assert!(calls.is_empty())'))
    for method in ('ListOwnedBots', 'GetCommands', 'GetLaunchTarget', 'GetBotProfile', 'CanMessageMe'):
        rows['Bots/' + method].setdefault('supporting_tests', []).append(display)
    owner = 'chats/room_commands::check_channel_username'
    owner_operation(sdk, owner, '.action(channel::CHECK_USERNAME,Right::CheckUsername)',
                    '.call_initialized(channel::CHECK_USERNAME,request.encode_to_vec(),',
                    'exact_fields(".tinkle.v1.CheckUsernameResponse",&raw)?', 'latest.permits(action.owner,Right::CheckUsername)',
                    'Ok(result.available)', forbidden=('UPDATE_USERNAME', 'TOGGLE_USERNAME'))
    test = test_anchor(sdk, 'src/sending/room_management_tests.rs::channel_username_check_only_uses_the_selected_channel_and_current_rights',
                       calls=('channel.check_channel_username(request.username.clone())', 'for available in [false, true]',
                              'assert_eq!(got, available)', 'assert!(held.await.is_err())', 'crate::ErrorCode::PermissionDenied'))
    rows['Channels/CheckUsername'].update(execution='focused', execution_owner=owner, execution_test=test,
                                         application='focused', application_owner=owner, application_test=test,
                                         application_scope='explicit-channel-availability')


def rpc_rows(sdk, rows):
    trace_routes(sdk, rows)
    dispatch = test_anchor(sdk, DISPATCH, calls=(
        'let result = Box::pin(client.$get().$name(request!($req))).await;',
        'if methods::$module::$constant == methods::channelsservice::GET_CHANNEL_MESSAGES || '
        'methods::requires_invoice_provider(methods::$module::$constant) { '
        'assert!(matches!(result, Err(tinkle_sdk::TinkleError::Configuration(_)))); } else { let _: p::$resp = result.unwrap(); }',
        'tinkle_rpc_catalog!(exercise)', 'assert_eq!(expected.len(), 164); '
        'assert!(expected.remove(methods::channelsservice::GET_CHANNEL_MESSAGES)); '
        'assert!(expected.remove(methods::paymentsservice::GET_PAYMENT_FORM)); '
        'assert!(expected.remove(methods::paymentsservice::VALIDATE_PAYMENT_DETAILS)); '
        'assert!(expected.remove(methods::paymentsservice::SUBMIT_PAYMENT)); assert_eq!(*seen.lock().unwrap(), expected)'))
    for key, row in rows.items():
        route = row["route"]
        if key == 'Channels/GetChannelMessages':
            require(route == 'Unary' and not row['response_updates'], 'review exact channel route')
            raw_denial(sdk, key, row)
            row.update(unary_denial_test=dispatch, route_owner='updates/channel::refresh_channel')
        elif key in ('Payments/GetPaymentForm', 'Payments/ValidatePaymentDetails', 'Payments/SubmitPayment'):
            require(route == 'Unary', 'review invoice provider route')
            raw_denial(sdk, key, row)
            row.update(unary_denial_test=dispatch, execution='unavailable', application='blocked',
                       route_owner='client::call_initialized_tracked')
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
    transfer_evidence(sdk, rows)
    profile_application_evidence(sdk, rows)
    chat_photo_evidence(sdk, rows)
    send_application_evidence(sdk, rows)
    reader_evidence(sdk, rows)
    chat_read_evidence(sdk, rows)
    bot_evidence(sdk, rows)
    recent_read_evidence(sdk, rows["Messages/GetRecentReactions"])
    desktop_evidence(sdk, rows)
    content_evidence(sdk, rows)
    community_read_evidence(sdk, rows)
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
        ('updates/own_dialog_tests', 'dialog_delivery_tests', 'delivery'),
        ('updates/message_tests', 'message_delivery_tests', 'delivery'),
        ('updates', 'updates/thread_tests', 'thread_tests'),
        ('updates/thread_tests', 'thread_lists_tests', 'lists'),
        ('updates/thread_tests', 'unread_tests', 'unread_tests'),
        ('updates/unread_tests', 'unread_command_tests', 'commands'),
        ('updates/thread_tests', 'activity_tests', 'activity'),
        ('updates/reaction_tests', 'engagement_tests', 'engagement_tests'),
        ('updates/engagement_tests', 'engagement_command_tests', 'commands'),
        ('updates/engagement_tests', 'engagement_recipient_tests', 'recipient'),
        ('updates/engagement_command_tests', 'engagement_delivery_tests', 'delivery'),
        ('updates/engagement_tests', 'engagement_refresh_tests', 'refresh'),
        ('updates/engagement_tests', 'engagement_repair_tests', 'repair'),
        ('updates/engagement_tests', 'participants_tests', 'participants_tests'),
        ('chats/remote/tests', '../mutations/tests', 'mutations'),
        ('chats/remote/tests', '../mutations/channel_tests', 'channel_history'),
        ('chats/mutations/channel_tests', 'channel_repair_tests', 'repair'),
        ('chats/mutations/channel_receipt_tests', 'channel_delivery_tests', 'delivery'),
        ('chats/remote/tests', '../activity/send_tests', 'activity'),
        ('chats/mutations/tests', 'content_tests', 'content'),
        ('chats/mutations/tests', 'command_reply_tests', 'replies'),
        ('chats/mutations/command_reply_tests', 'content_reply_tests', 'content_replies'),
    ]:
        declaration = ('#[cfg(test)]' if parent == 'updates' else '') + f'#[path="{path}.rs"]mod{module};'
        require(declaration in compact(flow_source((sdk / f'src/{parent}.rs').read_text())),
                f'missing chat fixture module: {module}')
    project = compact(body)
    require('letselector=(target.clone(),x.message_id);if!self.applied.exact.contains(&selector){'
            'self.applied.exact.push(selector);}self.repair(target);' in project,
            'missing exact message repair demand')
    delivery = (sdk / 'src/updates/message_delivery_tests.rs').read_text()
    check_function(delivery, 'exercise', 'notify(&c,&host,"MessageEdited",&current).await;',
                   'c.messages().edit_message(request)', 'reader.update_step(&pass,true).await.unwrap()',
                   'assert_eq!(after,revision,"repeatchatchangeafter{delivery:?}");',
                   'assert_eq!(edits.load(Ordering::SeqCst),1)', 'assert_eq!(reads.load(Ordering::SeqCst),0)',
                   'assert_eq!(check(&db,&pass,&deployment,b"next",removed),revision)')
    check_function(delivery, 'check', 'assert_eq!(pos.checkpoint(),Some(checkpoint))',
                   'assert_eq!(db.load_journal(OWNER,ROOM).unwrap(),Some(101))', sync=True)
    test_anchor(sdk, rows['MessageChanged']['test'], 'assert_eq!(position.checkpoint(), Some(b"next".as_slice()))',
                calls=('assert!(db .next_channel_repair(OWNER, &deployment, 0) .unwrap() .is_none())',
                       'assert_eq!(reads.load(Ordering::SeqCst), 0)', 'let exact = db .next_channel_repair(',
                       'assert_eq!(exact.ids(), [8])'))
    check_function((sdk / 'src/updates/reaction_tests.rs').read_text(), 'run', 'security.mode=Mode::Returning',
                   'tx.send((r,reply)).await.unwrap()', 'test(&client,&reader,&pass,&db,&sql,&mutcalls)',
                   'assert!(calls.0.is_empty())')
    check_function(source, 'update_step', 'entry.change.ok_or_else(invalid).and_then(|change|page.project(change,&self.cloud_namespace))',
                   'if!page.threads.is_empty()||!page.applied.exact.is_empty(){', 'self.refresh_threads(&mutpage,pass,pos,&wire)',
                   'applied:&page.applied,', 'pos.commit(db,change,', 'ifrefresh{generation.dialogs.hint(&[]);}')
    threads = (sdk / 'src/updates/thread_tests.rs').read_text()
    check_function(threads, 'step', 'self.step_from(b"cut",b"next",changes,serve)')
    check_function(threads, 'step_from', 'self.reader.update_step(&self.pass,true)', 'assert_eq!(r.method,LIST_UPDATES)',
                   'updates:changes.into_iter().map(|c|p::Update{change:Some(c)})')
    check_function(threads, 'bodies', 'assert_eq!(r.method,GET_MESSAGES)', 'target:target(key),message_ids:ids.to_vec()')
    require('MessagePinsChanged(_hint)=>{self.threads.pins(_hint)?;}'
            in project, 'review pin replay admission')
    owner_operation(sdk, 'updates/messages::pin_target', 'if!crate::response_updates::valid_pins(hint)', sync=True)
    owner_operation(sdk, 'response_updates::valid_pins', 'hint.thread_root_id.is_none_or(|id|id>0)',
                    'hint.message_ids.len()<=tinkle_sdk_schema::MAX_MESSAGE_IDS_PER_REQUEST',
                    'id>0&&seen.insert(id)', sync=True)
    owner_operation(sdk, 'updates/threads::pins', 'Page::pin_target(&hint)?',
                    'self.scope(hint.target,root)?.pins.extend(hint.message_ids)',
                    'self.chats.entry(target).or_default().extend(hint.message_ids)', sync=True)
    owner_operation(sdk, 'updates/threads::refresh_threads', 'std::mem::take(&mutpage.threads.chats)',
                    'pos.resume_threads(db,&digest,cipher,', 'scan.fetch(self,&pass.principal,t,*root).await;',
                    'self.withdraw_denied_read(owner,move|db,current|{pos.deny_thread_read(db,&key,id,current)}).await?;returnErr(error);',
                    'scan.exact(&bytes,t,owner,*root,required,&mutdelta)',
                    'self.refresh_message_selectors(page,pos,owner,chats).await?')
    owner_operation(sdk, 'updates/threads/unread::discover_unread', '*list.count.get_or_insert(count)!=count',
                    'ifmessages.is_empty(){iflist.ids.len()!=countasusize{returnErr(invalid());}', sync=True)
    owner_operation(sdk, 'updates/messages::exact_messages', 'self.update_rpc(GET_MESSAGES,&request).await?',
                    'letmutmissing=ids.to_vec();formin&reply.messages{letindex=missing.iter().position(|id|*id==m.message_id)'
                    '.ok_or_else(invalid)?;missing.remove(index);', 'crate::chats::history_ops(owner,target,key,&reply.messages,&[],&[])?;'
                    'Ok((ops,missing,remaining))')
    owner_operation(sdk, 'updates/messages::refresh_message_selectors', 'std::mem::take(&mutpage.applied.exact)',
                    'page.repair(key.clone())', 'forbatchinids.chunks(MAX_MESSAGE_IDS_PER_REQUEST){let(ops,missing,remaining)='
                    'self.exact_messages(owner,&key,batch,budget).await?;budget=remaining;',
                    'pos.withhold_exact_messages(db,&scope,&missing,', 'page.applied.messages.push((key.clone(),ops))')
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
    aggregate = 'src/updates/engagement_recipient_tests.rs::'
    committed = test_anchor(sdk, aggregate + 'reordered_duplicate_polls_and_reactions_publish_only_after_checkpoint_commit',
                            'Some(&b"cut"[..])', 'Some(&b"next"[..])', calls=(
                            'for reverse in [false, true]', 'reader.update_step(&pass, true)', 'mixed(reverse)',
                            'Err(TinkleError::CursorStore(_))', 'assert!(poll.poll.is_none() && reactions.results.is_none())',
                            'assert!(revision > before)', 'let client = offline(db).await', 'assert_eq!(reactions.results.unwrap().len(), 3)',
                            'assert!(poll.options.iter().all(|o| o.correct.is_none()))'))
    denied = test_anchor(sdk, aggregate + 'denied_aggregate_survives_waiter_cancellation_and_reopens_unknown',
                         'Some(&b"next"[..])', calls=('reader.refresh_engagement(42, &scope, job)',
                         'server.request(rpc::GET_MESSAGES', 'server.request(rpc::GET_POLL_RESULTS',
                         'for stale in [true, false]', 'client.checkpoint_save.lock()', 'gateway::deny(reply)',
                         'drop(worker); drop(gate)', 'let client = offline(db).await', 'assert!(reactions.revision > before.revision)',
                         'assert_eq!(reactions.results.is_none(), id == 1)', 'assert_eq!(poll.poll.is_none(), id == 2)'))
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
        rows[name].update(commit_test=committed, denial_test=denied)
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
    test_anchor(sdk, ACTIVITY + 'live_only_siblings_block_complete_and_partial_pages_without_losing_withdrawals',
                'assert_eq!(pos.checkpoint(), Some(&b"cut"[..]))', calls=(
                    'Change::TypingChanged(', 'Change::RoomOnlineCountChanged(', 'for partial in [false, true]',
                    'Partial(batch)', 'Complete(batch)', 'Change::ConversationAccessChanged(',
                    'assert!(!demand.config && !demand.sessions && !demand.actions)',
                    'Fixture::open(f.close().await, 42)', 'assert!(!f.db.stream_state(USER, DM).unwrap().valid)'))
    test_anchor(sdk, ACTIVITY + 'recipient_reset_drops_live_observations_even_after_the_same_room_returns',
                calls=('Result::ResetRequired(', 'Ok(Step::Rescan)', '!actors.is_current(&held)',
                       '!counts.is_current(&sample)', 'activities.is_empty()', 'sample.is_none()'))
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
            'assert!(!counts.is_current(&count))', 'assert!(dm.is_current(&direct))',
            'assert!(!dm.is_current(&direct))', 'assert_eq!(renewed, direct)', 'assert!(dm.is_current(&renewed))')),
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


def domain_fixtures(sdk):
    anchors = {}

    def record(tags, domain, name, *markers, calls):
        anchor = test_anchor(sdk, f'src/updates/{domain}_tests.rs::{name}', *markers,
                             calls=('reader.update_step(&pass, true)', *calls))
        for tag in tags:
            require(tag not in anchors, f'duplicate domain fixture: {tag}')
            anchors[tag] = anchor

    for domain, helpers in {
        'rooms': dict(changed='ChatChanged', removed='ChatRemoved', requests='JoinRequestsChanged',
                      members='ChatMembersChanged', permission='ChatMemberPermissionsChanged'),
        'stickers': dict(pack='StickerPackChanged', asset='StickerAssetChanged', recent='RecentStickersChanged',
                         favorite='FavoriteStickersChanged'),
        'bots': dict(changed='BotCommandsChanged', launch='BotLaunchTargetChanged', metadata='BotChanged', permissions='BotPermissionsChanged'),
        'calls': dict(group_hint='GroupCallChanged', changed='CallHistoryChanged', access='GroupCallAccessChanged', signal='CallSignalsAvailable'),
        'publications': dict(daily='DailyChanged', changed='PostChanged', removed='DailyRemoved', likes='PostLikesChanged',
                             ring='DailyAvailabilityChanged'),
        'benefits': dict(payment='PaymentChanged', refund='RefundChanged', status='BoostStatusChanged'),
    }.items():
        fixture = (sdk / f'src/updates/{domain}_tests.rs').read_text()
        for helper, variant in helpers.items():
            check_function(fixture, helper, f'Change::{variant}(', sync=True)

    owner_operation(sdk, 'updates/rooms_tests::rights', 'permission(chat_id,77)', sync=True)
    owner_operation(sdk, 'updates/rooms_tests::mixed', 'changed(8),removed(9)', 'requests(8)', 'members(7,vec![99])',
                    'rights(8)', 'Change::ChatAdded(', 'Change::ChatSettingsChanged(', 's.page(b"cut",b"next",page)',
                    'messages::GET_CHATS', 'messages::GET_ROOM_MEMBERS', 'channels::GET_PARTICIPANT,',
                    'channels::GET_FULL_CHANNEL', 'channels::GET_JOIN_REQUESTS')
    record(range(20, 27), 'rooms', 'rooms_mixed_rollback_restart_and_reset', 'pos.checkpoint(), Some(b"next".as_slice())',
           calls=('mixed(&mut s, &db)', 'Err(TinkleError::CursorStore(_))', 'Ok(Step::Done)', 'facts(&sql, 7), [(1, 1)',
                  'facts(&sql, 8), [(1, 1), (2, 1), (3, 1), (4, 1), (5, 2)]', 'assert!(db.get_chat(USER, 9).unwrap().is_none())',
                  'assert!(db.upsert_chat(USER, &stale).is_err())'))
    record(range(36, 41), 'stickers', 'ordered_catalog_reopens_and_withdraws_without_losing_message_pin',
           'server.page(b"cut", b"saved", changes)', 'items(&sql, "head"), [(5, u64::MAX)]',
           'items(&sql, "exact"), [(5, 1)]', 'items(&sql, "recent"), [(2, 1), (8, 1)]',
           'items(&sql, "favorite"), [(8, 1), (2, 1)]', calls=('Change::InstalledPacksChanged(',
           'installed, pack(), asset(None), asset(Some(1)), asset(Some(1)), recent(), recent(), favorite()',
           'rpc::GET_INSTALLED_PACKS', 'rpc::GET_PACK', 'rpc::GET_STICKER_ASSETS', 'rpc::GET_RECENT_STICKERS',
           'rpc::GET_FAVORITE_STICKERS', 'Ok(Step::Rescan)', 'assert_eq!(pin(), before)'))
    owner_operation(sdk, 'updates/representations_tests::hints', 'Change::ChatPhotoRepresentationChanged(',
                    'Change::ProfilePhotoRepresentationChanged(', 'Change::StickerAssetRepresentationChanged(', sync=True)
    record(range(45, 48), 'representations', 'recipient_representations_45_46_47_commit_with_checkpoint_and_invalidate_after_restart',
           '.page(b"cut", b"next", [hints(), hints()].concat())', 'Some(&b"cut"[..])', calls=(
           'room(&mut server, vec![chat(2)])', 'profile(&mut server, gallery())', 'assets(&mut server, vec![asset()])',
           'Err(TinkleError::CursorStore(_))', 'check(&db, 1)', 'Ok(Step::Done)', 'check(&db, 2)',
           'assert_eq!(count(), 1)', 'assert_eq!(count(), 0)'))
    owner_operation(sdk, 'updates/bots_tests::mixed', 'changed(commands(', 'launch(SUBJECT)', 'metadata(None)',
                    'permissions()', 'server.page(b"cut",b"next",entries)', 'ownership(server,vec![owned()])',
                    'rpc::GET_BOT_PROFILE', 'rpc::GET_COMMANDS', 'rpc::GET_LAUNCH_TARGET', 'consent(server,false)')
    owner_operation(sdk, 'updates/bots_tests::verify', 'assert!(observe(reader,pass,read).await.unwrap()==Some(expected));')
    owner_operation(sdk, 'updates/bots_tests::populated', 'Read::Commands(commands(tag)),Observation::Commands(command_list(tag))',
                    'Read::Launch(target(user)),Observation::Launch(destination(user))',
                    'Read::Profile(profile(tag)),Observation::Profile(settings(tag).profile.unwrap())',
                    'Read::Requested(BOT),Observation::Requested(requested)', 'Read::Consent(BOT),Observation::Consent(consent)')
    record(range(48, 52), 'bots', 'mixed_checkpoint_rollback_reopen_and_reset', 'pos.checkpoint(), Some(b"cut".as_slice())',
           calls=('mixed(&mut server)', 'Err(TinkleError::CursorStore(_))', 'Ok(Step::Rescan)', 'assert_eq!(counts(&sql), (9, 1))',
                  'populated(&reader, &pass, false)', 'unknown(&reader, &pass, Read::Consent(BOT))',
                  'reader.finish_recipient_scan(pos)', 'restored(&mut server, Recovery::Full)', 'populated(&reader, &pass, true)'))
    owner_operation(sdk, 'updates/calls_tests::mixed', 'Change::CallChanged(', 'group_hint()', 'changed()',
                    'Change::GroupCallParticipantsChanged(', 'Change::GroupCallInvitationChanged(',
                    'Change::GroupCallStartReminderChanged(', 'Change::CallPresentationChanged(', sync=True)
    owner_operation(sdk, 'updates/calls_tests::mixed_reads', 'server.page(b"cut",b"next",mixed())', 'call_reads(server).await')
    owner_operation(sdk, 'updates/calls_tests::call_reads', 'rpc::GET_CALL,', 'rpc::GET_GROUP_CALL,',
                    'roster_and_shares(server).await', 'invitations(server).await', 'history(server).await')
    owner_operation(sdk, 'updates/calls_tests::invitations', 'rpc::LIST_GROUP_CALL_INVITATIONS')
    owner_operation(sdk, 'updates/calls_tests::history', 'rpc::LIST_CALL_HISTORY')
    owner_operation(sdk, 'updates/calls_tests::roster_and_shares', 'roster(server).await', 'rpc::LIST_CALL_PRESENTATIONS')
    owner_operation(sdk, 'updates/calls_tests::roster', 'rpc::LIST_GROUP_CALL_PARTICIPANTS')
    record((57, *range(60, 66)), 'calls', 'mixed_calls_rollback_retry_reopen_and_reset',
           'pos.checkpoint(), Some(b"next".as_slice())', calls=('mixed_reads(&mut server)', 'Err(TinkleError::CursorStore(_))',
           'Ok(Step::Rescan)', 'assert_eq!( evidence(&sql), [ (1, 1, 4, 3)', '(4, 1, 30, 0)', 'assert_eq!(evidence(&sql), unaffected)'))
    owner_operation(sdk, 'updates/calls_tests::signal', 'Change::CallSignalsAvailable(p::CallSignalsAvailable{call_id:7,generation:4,})', sync=True)
    owner_operation(sdk, 'updates/calls_tests::refresh', 'Change::CallConnectionRefreshRequired('
                    'p::CallConnectionRefreshRequired{call_id:7,generation:9,},)', sync=True)
    test_anchor(sdk, 'src/updates/calls_tests.rs::private_wakes_bad_scope_and_incomplete_reads_never_advance',
           'server.page(b"cut", b"next", vec![group_hint(), bad]) ); assert!(step.is_err());',
           'assert_eq!(pos.checkpoint(), Some(b"cut".as_slice()))', calls=(
           'reader.update_step(&pass, true)', 'for bad in [signal(), refresh(), update(foreign), access()]'))
    record((58, 59), 'calls', 'private_wakes_refuse_replay_across_reopen_without_signaling',
           'server.page(b"next", b"blocked", entries) ); assert!(matches!(step, Err(TinkleError::Codec(_)))); '
           'assert_eq!(evidence(&sql), before)', 'pos.checkpoint(), Some(b"next".as_slice())', calls=(
           'for wake in [signal(), refresh()]', 'for reopened in [false, true]', 'assert_eq!(before, unaffected)',
           'for entries in [vec![wake.clone()], vec![wake.clone(), wake.clone()]]', 'reader.update_step(&pass, false)',
           'Result::Partial(partial)', 'reply(&mut server, LIST_UPDATES, request, response)',
           'vec![wake.clone(), access()]', 'vec![access(), wake.clone()]', 'assert_eq!(evidence(&sql), unaffected)',
           'assert_eq!(Some(pos.config_revision()), prior)', 'assert!(pos.pending() == Pending::Refresh && !pos.partial())',
           'inbox.apply(std::slice::from_ref(&wake), epoch, revision)', 'inbox.changed.notified())).is_ready()',
           'assert!(!inbox.current(epoch, revision))', 'inbox.changed.notified())).is_pending()'))
    record((66,), 'calls', 'withdrawal_fences_held_read_even_on_blocked_page',
           'server.page(b"cut", b"next", vec![access(), access()])', 'pos.checkpoint(), Some(b"next".as_slice())',
           calls=('vec![p::Update::default(), access()]', 'assert!(other.is_err())', 'Err(TinkleError::CursorStore(_))', 'Ok(Step::Done)'))
    record((67, 68, 70, 71, 72), 'publications', 'blocked_removal_and_monotonic_seen_survive_reopen_and_reset',
           'server.page(b"cut", b"one", vec![seen, daily(t, 2), changed(3)])', 'checkpoint(&sql), b"one"',
           'server.page(b"one", b"next", entries)', 'SELECT seen AND revision=', calls=('Change::DailySeenChanged(',
           'removed(5), removed(4)', 'Change::PostRemoved(', 'assert!(step.is_err())', 'Ok(Step::Done)', 'assert_eq!(disclosed(&sql), 0)'))
    record((69, 73), 'publications', 'bounded_exact_reads_commit_together_or_not_at_all', 'checkpoint(&sql), b"cut"',
           calls=('likes(), likes(), ring(8), ring(9), ring(8)', 'rpc::BATCH_GET_DAILY_AVAILABILITY', 'rpc::GET_POST',
                  'fail_checkpoint(&sql)', 'Ok(Step::Done)', 'assert_eq!(disclosed(&sql), 3)'))
    owner_operation(sdk, 'updates/benefits_tests::mixed', 'payment(4),refund()', 'Change::MyEntitlementsChanged(',
                    'Change::MyBoostsChanged(', 'status(Room::ChannelId(7),9)', 'status(Room::ChatId(7),2)', sync=True)
    owner_operation(sdk, 'updates/benefits_tests::mixed_reads', 'server.page(b"cut",b"next",mixed())', 'read_known_benefits(server,last).await')
    owner_operation(sdk, 'updates/benefits_tests::read_known_benefits', 'coverage(server,END)',
                    'refund_read(server)', 'ledger::GET_PAYMENT', 'inventory(server).await', 'boosts::GET_BOOST_STATUS')
    owner_operation(sdk, 'updates/benefits_tests::inventory', 'boosts::GET_MY_BOOSTS')
    owner_operation(sdk, 'updates/benefits_tests::coverage', 'ledger::GET_MY_ENTITLEMENTS')
    owner_operation(sdk, 'updates/benefits_tests::refund_read', 'refund_state(server,p::RefundState::Pending).await')
    owner_operation(sdk, 'updates/benefits_tests::refund_state', 'ledger::GET_REFUND')
    test_anchor(sdk, 'src/updates/benefits_tests.rs::owner_inventory_build_precedes_poll_and_cannot_be_released_by_discovery_alone',
                'Some(b"reset".as_slice())', calls=('reader.begin_updates(&pass, &manager)',
                'raw.commit(&db, Transition::Scanned, || true).is_err()', 'fail_checkpoint(&sql)',
                'reader.finish_recipient_scan(pos)', 'empty_inventory(&mut server)', 'reader.pause_cache_write()',
                'drop(pending)', 'client.local_boost_inventory()', 'server.reset(&reader, &pass)'))
    test_anchor(sdk, 'src/updates/benefits_tests.rs::owner_inventory_denial_at_the_same_revision_withdraws_without_progress',
                'Some(b"reset".as_slice())', calls=('crate::ErrorCode::NotFound', 'client.session_state.denied()',
                'reader.finish_recipient_scan(pos)', 'coverage(&mut server, END)', 'inventory(&mut server)'))
    record(range(74, 79), 'benefits', 'benefits_mixed_rollback_reopen', 'pos.checkpoint(), Some(b"next".as_slice())',
           calls=('mixed_reads(&mut server, Some(9))', 'Err(TinkleError::CursorStore(_))', 'assert_eq!(counts(&path), (6, 0))',
                  'Ok(Step::Rescan)', 'assert_eq!(counts(&path), (6, 6))'))
    return anchors


def room_budget_evidence(sdk):
    source = (sdk / 'src/updates/rooms.rs').read_text()
    require('constLIST_PAGES:i32=4;' in compact(flow_source(source)), 'review room list page budget')
    check_function(source, 'reconcile', 'remaining:2*1024*1024,calls:LIMIT,', 'pos=reader.discover(pos,unknown).await?;',
                   'if!building{reader.calls=matchscope{Scope::Members|Scope::Requests=>LIST_PAGES,_=>1,};}letmutfact=matchscope{')
    check_function(source, 'read', 'ifself.calls==0{returnErr(invalid());}self.calls-=1;',
                   'self.remaining=self.remaining.checked_sub(wire.len()).ok_or_else(invalid)?;ifwire.len()>65536{returnErr(invalid());}')
    check_function(source, 'list', 'for_in0..LIST_PAGES{', 'ifend==offset{returnErr(invalid());}}Err(invalid())')
    check_function((sdk.parent / 'tinkle-sdk-storage/src/updates/rooms/recovery.rs').read_text(), 'selections',
                   'calls+=i32::from(prior!=Some(room))+matchscope{Scope::Basic=>0,Scope::Members|Scope::Requests=>4,_=>1,};'
                   'ifcalls>32{returnOk((selected,true));}', sync=True)
    owner_operation(sdk, 'updates/rooms_tests/continuation::roster', 'forafterin0..pages{', 'messages::GET_ROOM_MEMBERS,',
                    'next_after_user_id:ifafter+1<pages{after+1}else{0}')
    prefix = 'src/updates/rooms_tests/continuation.rs::'
    return {
        'ChatMembersChanged': test_anchor(sdk, prefix + 'full_incremental_page_keeps_multipage_rosters_hidden_until_the_last_room',
            'Some(b"cut".as_slice())', 'Some(b"next".as_slice())', calls=('reader.update_step(&pass, true)', 'let last = i64::from(LIMIT)',
            'for id in 1..last { roster(&mut s, id, 2)', 'rooms::local(&reader, &pass, 1, Scope::Members) .await .unwrap() .is_none()',
            'roster(&mut s, last, 4)', 'let count = if id == last { 4 } else { 2 }', 'rooms::local(&reader, &pass, id, Scope::Members) .await .unwrap(), Some(expected)')),
        'ChatChanged': test_anchor(sdk, prefix + 'typed_discovery_leaves_every_incremental_room_its_exact_read', calls=(
            'reader.update_step(&pass, true)', 'let ids = 1..=i64::from(LIMIT)', 's.dialogs(None)', 'for id in ids.clone() { basic(&mut s, id)',
            'db.get_chat(USER, id).unwrap().unwrap().proto, room(id, 1).encode_to_vec()', 'assert!(db.get_chat(USER, 99).unwrap().is_none())')),
    }


def recipient_recovery_evidence(sdk, rows):
    for parent, child, module in [
        ('message_tests', 'message_access_tests', 'access'),
        ('message_access_tests', 'message_access_tests/selectors', 'selectors'),
        ('thread_tests', 'thread_scratch_tests', 'scratch'),
        ('settlement_tests', 'settlement/delivery_tests', 'delivery'),
        ('calls_tests', 'calls_tests/recovery', 'recovery'),
        ('calls_tests', 'calls_tests/pages', 'pages'),
        ('rooms_tests', 'rooms_tests/recovery', 'recovery'),
        ('rooms_tests', 'rooms_tests/continuation', 'continuation'),
        ('publications_tests', 'publications_tests/recovery', 'recovery'),
        ('representations_tests', 'representations_tests/qualification', 'qualification'),
        ('representations_tests', 'representations_tests/pins', 'pins'),
        ('benefits_tests', 'benefits_tests/payments', 'payments'),
    ]:
        text = flow_source((sdk / f'src/updates/{parent}.rs').read_text())
        require(f'#[path="{child}.rs"]mod{module};' in compact(text), f'missing recovery tests: {child}')

    def recovery(names, fixture, *markers, calls):
        anchor = test_anchor(sdk, 'src/updates/' + fixture, *markers, calls=calls)
        for name in names.split():
            rows[name].setdefault('recovery_tests', []).append(anchor)

    for name, anchor in room_budget_evidence(sdk).items():
        rows[name].setdefault('recovery_tests', []).append(anchor)

    selectors = 'message_access_tests/selectors.rs::'
    recovery('MessageChanged MessagePinsChanged', selectors + 'populated_pin_and_marker_denial_reopen_at_original_token',
             'Some(b"cut".as_slice())', calls=('[(ROOM, false), (ROOM, true), (DM, false), (DM, true)]',
             'reader.update_step(&pass, true)', 'gateway::deny(server.request(rpc::GET_MESSAGES, req.clone()).await)',
             'assert!(result.is_err() && c.session_state.denied())', 'drop((db, reader)); let db = open()',
             'assert_eq!(stored(), old)', 'assert_eq!(stored(), fresh)'))
    recovery('MessageChanged', selectors + 'unknown_room_markers_survive_discovery_and_require_current_group_evidence',
             'assert_eq!(result.is_ok(), attempt == "current")', calls=('reader.update_step(&pass, true)',
             'reader.refresh_channel(42, job)', 'assert_eq!(job.ids(), [9, 8])', 'rpc::GET_MESSAGES,',
             'assert!(next().is_none())', '.quarantine(&db, &[ROOM.into()], || true)',
             'assert!(db.cached_message_ids(OWNER, ROOM).unwrap().is_empty())', 'assert_eq!(db.load_journal(OWNER, ROOM).unwrap(), Some(7))'))
    owner_operation(sdk, 'updates/thread_scratch_tests::assert_private', 'assert_eq!(count,staged,"{table}");',
                    'assert!(!bytes.windows(PRIVATE.len()).any(|w|w==PRIVATE.as_bytes()));', sync=True)
    recovery('ThreadChanged', 'thread_scratch_tests.rs::cancelled_exact_read_leaves_only_sealed_scratch_until_access_loss_or_wipe',
             'f.checkpoint(b"cut")', calls=('for wipe in [false, true]', 'f.step(vec![changed(DM)], first_turn)',
             'assert_private(&f, 1)', 'f.db.clear_principal(USER)', '.quarantine(&f.db, &[DM.to_owned()], || true)',
             'late.send(', 'assert_private(&f, 0)'))
    recovery('UnreadMentionsChanged UnreadReactionsChanged MessagePinsChanged',
             'thread_lists_tests.rs::thread_unread_resumes_at_the_durable_edge_without_publishing_a_prefix',
             'f.checkpoint(b"cut")', 'f.checkpoint(b"next")', 'f.assert_list("mentions", Some(&ids))',
             'f.assert_list("reactions", Some(&[]))', calls=('vec![mentions(), reactions(), pins(&[]), mentions()]',
             'Ok(Step::More)', 'Fixture::open(f.close().await, 44)', 'assert!(f.db.cached_message_ids(USER, DM).unwrap().is_empty())',
             'unread(calls, GET_UNREAD_MENTIONS, 10, 30, vec![])', 'unread(calls, GET_UNREAD_REACTIONS, 0, 0, vec![])',
             'bodies(calls, DM, &batch, rows)', 'Ok(Step::Done)'))
    owner_operation(sdk, 'updates/incremental_tests::run_as', 'own_dialog_tests::connected_as(db,handle).await;',
                    'client.cloud_pass(&mgr,OWNER.into(),(0,0))', 'assert_eq!(result.status,Status::CaughtUp)')
    recovery('ChatAdded ChatRemoved', 'incremental_tests.rs::offline_installations_reconcile_their_own_room_loss_without_sharing_progress',
             's.page(view, b"removed", vec![removed.clone(), removed.clone()])', calls=('Change::ChatAdded(', 'Change::ChatRemoved(',
             'run_as(open(handle), handle, Mode::Incremental,', 's.request(GET_CHATS,', 'assert!(db.get_chat(OWNER, 7).unwrap().is_some())',
             'assert!(reopened.get_chat(OWNER, 7).unwrap().is_none())', 'assert!(reopened.upsert_chat(OWNER, &stale).is_err())'))
    recovery('MessageAccepted SendStatusChanged ScheduledMessagesChanged',
             'settlement/delivery_tests.rs::committed_sender_pass_waits_for_status_and_complete_schedule',
             'assert_eq!(checkpoint().as_slice(), b"cut")', 'assert_eq!(checkpoint().as_slice(), b"next")',
             calls=('reader.cloud_pass(&manager, USER.into(), clock)', 'accepted(7, 21), status_hint(KEY, 3), scheduled(vec![])',
                    'calls.scheduled(vec![], vec![-5, 42])', 'assert_eq!(read(&db, USER, &schedule), schedule)',
                    'assert_eq!(done, CloudSyncStatus::CaughtUp)', 'assert_eq!(done.state, S::Accepted)',
                    'assert!(done.response.is_empty())', 'assert!(db.cached_message_ids(USER, ROOM).unwrap().is_empty())'))
    recovery('CallChanged GroupCallChanged CallHistoryChanged',
             'calls_tests/recovery.rs::foreground_reset_rebuilds_prior_collections_after_reopen_without_another_hint',
             'for cut in [b"cut".as_slice(), b"reset"]', calls=('reader.cloud_pass(', 'call_reads(&mut server)',
             'assert_ne!(mgr.cloud_status.borrow().status, Status::CaughtUp)', 'server.request(LIST_UPDATES,',
             'observed(&reader, false)', 'observed(&reader, true)', 'assert_eq!(done.status, Status::CaughtUp)'))
    recovery('CallChanged GroupCallParticipantsChanged GroupCallInvitationChanged',
             'calls_tests/pages.rs::reset_resumes_after_bounded_private_turn_and_releases_with_last_collection',
             calls=('server.reset(&reader, &pass)', 'calls::continue_build(&reader, &pass, pos, dialogs)', 'assert!(chunk.call_rebuild_more())',
                    'assert!(chunk.commit(&db, Transition::Scanned, || true).is_err())', 'drop((reader, db)); let db = open()',
                    'calls::rebuild(&reader, &pass, pos)', 'assert!(!rebuilt.call_rebuild_more())',
                    'rebuilt.commit(&db, Transition::Scanned, || commit).is_ok()', 'visible(&reader, commit)'))
    recovery('ChatChanged ChatSettingsChanged',
             'rooms_tests/continuation.rs::thirty_three_watches_resume_hidden_and_a_superseding_cut_retires_the_prefix',
             'Transition::Reset(b"new")', calls=('reader.update_step(&pass, true)', 'prefix(&mut s, 20)',
             'assert!(matches!(step, Ok(Step::More)))', 'assert!(pos.commit(&db, Transition::Scanned, || true).is_err())',
             'assert!(db.get_chat(USER, 17).unwrap().is_none())', 'settings(&mut s, 17, 30)', 'Some(30_i32.to_be_bytes().to_vec())'))
    recovery('GroupCallAccessChanged CallHistoryChanged',
             'calls_tests/recovery.rs::reset_skips_revoked_group_and_denial_cannot_release_remaining_history',
             'server.page(b"group", b"next", vec![access()])', calls=('server.reset(&reader, &pass)',
             'calls::rebuild(&reader, &pass, pos)', '.request(rpc::LIST_CALL_HISTORY, history_request())',
             'assert!(result.is_err())', 'assert!(client.session_state.denied())', '.checkpoint() .is_none()'))
    owner_operation(sdk, 'updates/rooms_tests/recovery::fresh_reads', 'messages::GET_ROOM_MEMBERS,group_page(0)',
                    'messages::GET_CHAT_DETAILS,', 'channels::GET_PARTICIPANT,selected()', 'channels::GET_JOIN_REQUESTS,join(0)')
    recovery('ChatMembersChanged ChatMemberPermissionsChanged ChatSettingsChanged JoinRequestsChanged',
             'rooms_tests/recovery.rs::reopened_reset_rechecks_only_held_selectors_and_publishes_with_scan',
             'Some(b"reset".as_slice())', calls=('s.reset(&reader, &pass)', 'assert!(pos.commit(&db, Transition::Scanned, || true).is_err())',
             'rooms::rebuild(&reader, &pass, pos)', '.withdraw_reply_chats(&db, &[8], || true)',
             'reader.finish_recipient_scan_at(pos, dialogs)', 'fresh_reads(&mut s)', 'Err(TinkleError::CursorStore(_))',
             'assert!(facts(&sql, 7).is_empty() && facts(&sql, 8).is_empty())', 'assert_eq!(get(7, Scope::Members).await, None)',
             'assert_eq!(get(8, rooms::permission_scope(8, 111)).await, None)', 'get(8, Scope::Requests).await, Some(101_i64.to_be_bytes().to_vec())'))
    recovery('ChatMembersChanged JoinRequestsChanged',
             'rooms_tests/recovery.rs::scoped_roster_and_review_refusals_discard_prefixes_without_claiming_empty',
             calls=('reader.update_step(&pass, true)', 'messages::GET_ROOM_MEMBERS, group_page(77)',
                    'channels::GET_JOIN_REQUESTS, join(0)', 'send(withheld())', 'assert!(!client.session_state.denied())',
                    'rooms::local(&reader, &pass, room, scope).await.unwrap(), Some(vec![])',
                    'rooms::local(&reader, &pass, room, scope).await.unwrap(), None'))
    recovery('BotPermissionsChanged', 'bots_tests.rs::reset_rechecks_owner_and_never_expands_consent_to_management',
             calls=('server.reset(&reader, &pass)', 'reader.finish_recipient_scan(pos)', 'ownership(&mut server, vec![])',
                    '.request(rpc::CAN_MESSAGE_ME,', 'write_consent(&client, &mut server)', 'assert!(result.is_err())',
                    'assert_eq!(counts(&sql), (0, 0))', 'ownership(&mut server, vec![owned()])',
                    'consent(&mut server, false)', 'assert_eq!(counts(&sql), (1, 1))'))
    owner_operation(sdk, 'updates/publications_tests/recovery::supervise', 'reader.cloud_pass(&mgr,"user:42".into(),(0,0))',
                    'assert_ne!(status.borrow().status,Status::CaughtUp)', 'assert_eq!(result.status,Status::CaughtUp)')
    owner_operation(sdk, 'updates/publications::reconcile', 'pos.due_publications()', '.update_rpc(rpc::GET_DAILY,&p::GetDailyRequest{daily_id})',
                    'daily_snapshot(v,&pass.principal,true)?')
    recovery('DailyChanged DailyAvailabilityChanged DailySeenChanged PostChanged',
             'publications_tests/recovery.rs::reset_and_quiet_reconnect_reauthorize_known_items_and_rings_without_hints',
             'assert_eq!(checkpoint(&sql), b"reset")', calls=('supervise(open(), true,', 'Page::ResetRequired(',
             'for rebuild in [true, false]', 'ring_request(s)', 's.request(rpc::GET_DAILY,', '.request(rpc::GET_POST,',
             'assert_eq!(disclosed(&sql), 0)', 'assert_eq!(active, rebuild)', 'assert_eq!(likes, rebuild)'))
    recovery('DailyChanged DailyAvailabilityChanged',
             'publications_tests/recovery.rs::newer_daily_change_while_availability_is_held_retires_the_reply',
             'assert_eq!(checkpoint(&sql), b"cut")', calls=('reader.update_step(&pass, true)', 'ring_request(&mut server)',
             '.withdraw_publications(pos, &pass, &[daily(t, 2)])', 'held.send(availability(Some(now() + 60)))',
             'assert!(step.is_err())', 'assert_eq!(disclosed(&sql), 0)'))
    require('#[path="continuation.rs"]modcontinuation;' in compact(flow_source(
            (sdk / 'src/updates/publications_tests/recovery.rs').read_text())), 'missing publication continuation tests')
    recovery('DailyAvailabilityChanged PostChanged',
             'publications_tests/continuation.rs::quiet_repair_requires_another_bounded_turn_then_a_miss_settles_once',
             'assert_eq!(checkpoint(&sql), b"next")', calls=('supervise(open(), false,', 'Page::Partial(p::UpdateBatch',
             'confirm_inactive(s, 1..=32)', 'assert_eq!(disclosed(&sql), 32)', 'confirm_inactive(s, 33..=33)',
             'code: crate::ErrorCode::NotFound as i32', 'assert_eq!(disclosed(&sql), 33)'))
    recovery('ChatPhotoRepresentationChanged ProfilePhotoRepresentationChanged',
             'representations_tests/qualification.rs::channel_and_peer_withdrawal_do_not_install_a_replacement_main',
             calls=('reader.update_step(&pass, true)', 'GET_PROFILE_PHOTOS,', 'return deny(held)',
                    'reader.foreground_sync.send_replace(Mode::Scan)', 'assert_eq!(step.is_ok(), case >= 2)',
                    'assert!(db.get_user(USER, 8).unwrap().is_none())', 'assert!(db.get_chat(USER, 7).unwrap().is_none())'))
    recovery('StickerAssetRepresentationChanged',
             'representations_tests/qualification.rs::exact_output_sets_are_independent_of_head_and_survive_only_authorized_reads',
             calls=('reader.update_step(&pass, true)', 'GET_STICKER_ASSETS,', 'pos.sticker_asset(&db, 9, Some(1)).unwrap(), Some(older.clone())',
                    'assert!(pos.sticker_asset(&db, 9, None).unwrap().is_none())', 'server.reset(&reader, &pass)',
                    'for version in [1, u64::MAX]', 'assert!(pos.sticker_asset(&db, 9, Some(version)).unwrap().is_none())'))
    recovery('StickerAssetRepresentationChanged RecentStickersChanged',
             'representations_tests/pins.rs::exact_representation_denial_withdraws_populated_catalog_at_old_position',
             'assert_eq!(pos.checkpoint(), Some(&b"saved"[..]))', calls=('reader.update_step(&pass, false)',
             'assert_eq!(before.recent_stickers(&db).unwrap(), Some(vec![asset()]))',
             'deny(server.request(GET_STICKER_ASSETS, query()).await)', 'assert!(step.is_err() && client.session_state.denied())',
             'assert!(pos.recent_stickers(&db).unwrap().is_none())', 'assert!(pos.sticker_asset(&db, 9, Some(u64::MAX)).unwrap().is_none())'))
    owner_operation(sdk, 'updates/benefits_tests/payments::ledger_reads', 'ledger::GET_MY_ENTITLEMENTS,',
                    'refund_read(server).await;', 'ledger::GET_PAYMENT,lookup()')
    recovery('PaymentChanged RefundChanged MyEntitlementsChanged',
             'benefits_tests/payments.rs::reserved_ledger_rolls_back_reopens_and_rebuilds_only_the_original_quote',
             'assert_eq!(step.is_ok(), invoice == "original")', 'Some(b"reset".as_slice())',
             calls=('fail_checkpoint(&sql)', 'reader.update_step(&pass, true)', 'Err(TinkleError::CursorStore(_))',
                    'reader.finish_recipient_scan(pos)', 'ledger_reads(&mut server, invoice)', 'check_ledger(&reader, &pass, true)',
                    'own_dialog_tests::connected_as(db.clone(), 9)', 'check_ledger(&reader, &pass, false)'))


def domain_page_evidence(sdk, rows, source, body):
    # Pinned tags, not match order. A staged withdrawal does not imply a completed read.
    domains = [
        ('rooms', 20, 'ChatAdded ChatChanged ChatRemoved ChatMembersChanged ChatMemberPermissionsChanged '
         'ChatSettingsChanged JoinRequestsChanged', '&_hint'),
        ('stickers', 36, 'InstalledPacksChanged StickerPackChanged StickerAssetChanged RecentStickersChanged '
         'FavoriteStickersChanged', '_hint'),
        ('representations', 45, 'ChatPhotoRepresentationChanged ProfilePhotoRepresentationChanged '
         'StickerAssetRepresentationChanged', '_hint'),
        ('bots', 48, 'BotCommandsChanged BotLaunchTargetChanged BotChanged BotPermissionsChanged', '&_hint,&self.principal'),
        ('calls', 57, 'CallChanged CallSignalsAvailable CallConnectionRefreshRequired GroupCallChanged '
         'GroupCallParticipantsChanged GroupCallInvitationChanged GroupCallStartReminderChanged '
         'CallPresentationChanged CallHistoryChanged GroupCallAccessChanged', '_hint,&self.principal'),
        ('publications', 67, 'DailyChanged DailyRemoved DailyAvailabilityChanged DailySeenChanged PostChanged '
         'PostRemoved PostLikesChanged', '_change,&self.principal'),
        ('benefits', 74, 'PaymentChanged RefundChanged MyEntitlementsChanged MyBoostsChanged BoostStatusChanged', '&_hint'),
    ]
    anchors = domain_fixtures(sdk)
    declarations = compact(flow_source(source))
    project = compact(body)
    storage = (sdk.parent / 'tinkle-sdk-storage/src/updates.rs').read_text()
    check_function(source, 'update_step', 'withdraw!(self.withdraw_publications(pos,pass,&batch.updates));',
                   'withdraw!(rooms::withdraw(self,pass,pos,&batch.updates,&wire));',
                   'bots::Withdrawal::begin(generation,pass,&batch.updates);',
                   'withdraw!(withdrawal.apply(self,pass,pos));',
                   *(f'withdraw!({name}::withdraw(self,pass,pos,&batch.updates));' for name in ('calls', 'benefits')),
                   'failure.get_or_insert(error);', 'ifletSome(error)=failure{letmutremovals=page.applied.messages;',
                   'iflive.is_closed()||!benefits.current(){returnfalse;}',
                   'ifphotos.as_ref().is_some_and(|guard|!guard.current()){returnfalse;}')
    owner_operation(sdk, 'updates/rooms::reconcile', 'ifscope==Scope::Removed{continue;}',
                    'reader.basic(id,kind).await?', 'matchreader.list(id,kind,scope).await{Err(e)ife.code()==crate::ErrorCode::NotFound=>{'
                    'client.check_owner_read(Some(owner))?;pos.withhold_room_list(id,scope).map_err(|_|invalid())?;continue;}result=>result?,}',
                    'reader.settings(id,kind).await?',
                    'reader.permission(id,user.ok_or_else(invalid)?).await?', 'pos.stage_room(id,kind,scope,fact)')
    owner_operation(sdk, 'updates/stickers::reconcile', 'applied.stickers=Some(Box::new(self.fetch(client,owner,views).await?));')
    owner_operation(sdk, 'updates/representations::reconcile', 'reads.asset(applied,id,version,*demand,None).await?',
                    'reads.recheck_pins(pass,pos,applied,omitted).await?',
                    'reads.chat(id,&entries).await?', 'reads.profile(id,&entries).await?', 'Representation::Sticker(id,demand.main)',
                    'Representation::WithdrawChat(id)', 'Representation::WithdrawUser(id)')
    owner_operation(sdk, 'updates/representations::asset', 'GET_STICKER_ASSETS,&p::GetStickerAssetsRequest{'
                    'references:vec![p::AssetReference{asset_id:id,asset_version:version,}],message_reference,',
                    'views.withdraw_catalog(db,current)', 'v.id!=id||v.asset_version!=version||v.file_id!=demand.main')
    owner_operation(sdk, 'updates/representations/pins::recheck_pins', 'pos.check_sender_scope(db,&original,&scope)?;',
                    'self.asset(applied,pin.id,pin.version,pin.demand,Some(pin.context)).await?')
    owner_operation(sdk, 'updates/bots/local::observe', 'letstamp=Stamp::capture(client,pass,revision)?;',
                    'pos.bot_observation(db,key)', 'stamp.open(&keys,key,sealed,|bytes|{Observation::decode(&read,bytes,user)})?',
                    'ifclient.recipient_deployment().await?!=deployment||!client.session_state.review_current(generation,demand)'
                    '||Stamp::capture(client,pass,revision)?!=stamp{returnErr(invalid());}Ok(value)')
    owner_operation(sdk, 'updates/bots/local::open', 'plain.strip_suffix(self.0.as_slice()).map(decode).transpose()', sync=True)
    owner_operation(sdk, 'updates/bots::reconcile', 'letowned=reader.owned().await?;', 'stamp.seal(&keys,key,value)',
                    'ifStamp::capture(client,pass,revision)?!=stamp{returnErr(invalid());}',
                    'if!key.recipient&&!owned.contains_key(&key.bot){continue;}', 'reader.commands(&req).await?',
                    'reader.launch(&req).await?', 'reader.profile(&req).await?', 'rpc::CAN_MESSAGE_ME', 'pos.stage_bot(')
    owner_operation(sdk, 'updates/calls::reconcile', 'ifdemand.withdrawn{continue;}', 'rpc::GET_CALL,', 'rpc::GET_GROUP_CALL,',
                    'letguard=visibility.watch_group(group_call_id);', 'guards.push(guard);guards.push(visibility.watch_snapshot(call));',
                    'reader.roster_pages(call,&guards).await?',
                    'reminder(&r,call,demand.reminder)?', 'reader.shares(Kind::GroupCallId(',
                    'reader.inbox_pages(&guards).await?', 'rpc::LIST_CALL_HISTORY',
                    'forguardinguards{guard.check()?;}client.check_owner_read(Some(id))?;pos.stage_calls(facts)')
    owner_operation(sdk, 'updates/calls/pages::complete', 'ifnext.len()>1024||self.tokens.len()>=9||!self.tokens.insert(next.to_owned())',
                    sync=True)
    for operation, rpc, items, revision in [
        ('roster_pages', 'LIST_GROUP_CALL_PARTICIPANTS', 'participants', 'page.participants_revision!=call.participants_revision'),
        ('inbox_pages', 'LIST_GROUP_CALL_INVITATIONS', 'invitations', 'all.revision!=0&&page.revision!=all.revision'),
    ]:
        owner_operation(sdk, 'updates/calls/pages::' + operation, 'loop{forguardinguards{guard.check()?;}',
                        f'self.read(rpc::{rpc},&request).await?;letdone=traversal.complete(page.{items}.len(),&page.next_page_token)?;',
                        revision, 'ifdone{forguardinguards{guard.check()?;}returnOk(all);}request.page_token=page.next_page_token;')
    owner_operation(sdk, 'updates/calls::shares', 'self.read(rpc::LIST_CALL_PRESENTATIONS,&request).await')
    owner_operation(sdk, 'updates/publications::daily_snapshot', 'scope:Scope::Daily(v.daily_id)', sync=True)
    owner_operation(sdk, 'updates/publications::add', 'daily_snapshot(x.daily.ok_or_else(invalid)?,viewer,false)?', 'Fact::Seen(x.daily_id)',
                    'post(x.post.ok_or_else(invalid)?,viewer,false)?', sync=True)
    owner_operation(sdk, 'updates/publications::withdraw_publications', 'items.push((Scope::Daily(x.daily_id),Some(x.revision)))',
                    'items.push((Scope::Post(x.post_id),Some(x.revision)))', 'pos.withdraw_publications(db,&items,all,')
    owner_operation(sdk, 'updates/publications::reconcile', '.update_rpc(rpc::BATCH_GET_DAILY_AVAILABILITY,&request)',
                    '.update_rpc(rpc::GET_POST,&p::GetPostRequest{post_id})', 'pos.stage_publications(self.facts)')
    owner_operation(sdk, 'updates/benefits::payment', 'self.read(ledger::GET_PAYMENT,&request).await',
                    'self.unavailable(pos,&Selector::Payment(key.into()))?;', 'self.unavailable(pos,&Selector::Refund(id))?;',
                    'row.payment_id!=key||refund.is_some_and(|id|row.refund_id!=Some(id))')
    owner_operation(sdk, 'updates/benefits::reconcile', 'ledger::GET_MY_ENTITLEMENTS', 'ledger::GET_REFUND',
                    'reader.payment(&mutpos,key,linked.remove(key)).await?', 'reader.payment(&mutpos,&payment,Some(refund)).await?',
                    'boosts::GET_MY_BOOSTS', 'boosts::GET_BOOST_STATUS',
                    'ifrevision<floor{returnErr(invalid());}', 'pos.stage_benefit(', 'pos.stage_inventory(',
                    'ifproof.incarnation()!=pass.incarnation{returnErr(invalid());}', '.observe_coverage(db,revision,until)')
    for domain, first, names, args in domains:
        module = f'updates/{domain}'
        code = (sdk / f'src/{module}.rs').read_text()
        require(f'#[path="{module}.rs"]mod{domain};' in declarations, f'missing module: {domain}')
        if domain in ('bots', 'publications'):
            require(f'#[cfg(test)]#[path="{domain}_tests.rs"]modtests;' in compact(flow_source(code)), f'missing tests: {domain}')
        else:
            require(f'#[cfg(test)]#[path="{module}_tests.rs"]mod{domain}_tests;' in declarations, f'missing tests: {domain}')
        tags = dict(enumerate(names.split(), first))
        accepted = [name for tag, name in tags.items() if tag not in (58, 59)]
        patterns = '|'.join(name + '(_)' for name in accepted)
        binding = '_change' if domain == 'publications' else '_hint'
        require(f'{binding}@({patterns})=>{{self.{domain}.add({args})?;}}' in project, f'review dispatch: {domain}')
        check_function(code, 'scope' if domain == 'calls' else 'add',
                       *(f'Change::{name}(' for name in accepted), sync=True)
        extra = ',&mutpage.applied' if domain in ('stickers', 'representations') else ''
        check_function(source, 'update_step', f'page.{domain}.reconcile(self,pass,pos{extra})')
        if domain == 'stickers':
            check_function(code, 'read', *(f'rpc::GET_{rpc},' for rpc in
                           ('INSTALLED_PACKS', 'PACK', 'STICKER_ASSETS', 'RECENT_STICKERS', 'FAVORITE_STICKERS')))
            check_function(flow_source(code).partition("impl Reader<'_>")[2], 'read', '.update_rpc(method,request)')
        elif domain != 'publications':
            check_function(code, 'read', '.update_rpc(method,request)')
        if domain == 'benefits':
            check_function(code, 'withdraw', 'g.billing_hint(updates);',
                           'letpayments=requests.0.keys().any(|s|matches!(s,Selector::Payment(_)|Selector::Refund(_)));',
                           'pos.withdraw_benefit_page(db,minimums,slot,payments,||{caller.check_owner_read(Some(user)).is_ok()})')
        elif domain == 'bots':
            check_function(code, 'begin', 'generation.bot_writers.fetch_add(1,Ordering::SeqCst);',
                           'generation.bot_settings.fetch_add(1,Ordering::SeqCst);generation.bot_demand.hints(entries);',
                           sync=True)
            check_function(code, 'apply', 'pos.withdraw_bots(')
        elif domain in ('rooms', 'calls'):
            check_function(code, 'withdraw', f'pos.withdraw_{domain}(')
        for tag, name in tags.items():
            row = rows[name]
            require('test' not in row and tag in anchors, f'missing or duplicate recipient evidence: {name}')
            if tag in (58, 59):
                policy = 'ephemeral-reject' if tag == 58 else 'restricted-reject'
                require(row['recipient'] == policy and f'{name}(_)=>returnErr(invalid()),' in project, f'review private wake: {name}')
            elif row['recipient'] == 'reread':
                row['reread_owner'] = module + '::reconcile'
            elif row['recipient'] == 'withdrawal':
                row['withdrawal_owner'] = module + ('::withdraw_publications' if domain == 'publications' else '::withdraw')
            else:
                require(row['recipient'] == 'project' and domain == 'publications', f'review projection: {name}')
            row.update(tag=tag, evidence='test-only', test=anchors[tag])

    check_function(storage, 'commit', 'representations::commit(&tx,self,&applied.representations)?;',
                   'ifletSome(stickers)=&applied.stickers{stickers.commit(&tx,self)?;}',
                   'ifletSome(reads)=&self.benefits{reads.commit(&tx,self)?;}',
                   *(f'ifletSome(batch)=&self.{name}{{batch.commit(&tx,self)?;}}'
                     for name in ('rooms', 'calls', 'bots', 'publications')), sync=True)


def mixed_page_evidence(sdk, source):
    account = '|'.join(name + '(_)' for name in ACCOUNT_POLICIES)
    check_function(source, 'requires_independent_withdrawal', f'!matches!(entry.change.as_ref(),Some({account}))', sync=True)
    check_function(source, 'update_step', 'ifblocked||batch.updates.iter().any(requires_independent_withdrawal){'
                   'ifletSome(work)=account.take(){pos=matchself.withdraw_recipient_account(pos,&work).await{'
                   'Ok(pos)=>pos,Err(error)=>{failure=Some(error);self.withdrawal_position(pass).await?}',
                   'pos=match$operation.await{Ok(pos)=>pos,Err(error)=>{failure.get_or_insert(error);self.withdrawal_position(pass).await?}',
                   'page.applied.account=account;}ifblocked{failure.get_or_insert_with(invalid);}'
                   'forentryinbatch.updates{iffailure.is_some()&&!matches!(entry.change,Some(p::update::Change::MessagesRemoved(_))){continue;}',
                   'removals.retain(|(_,ops)|!ops.remove_messages.is_empty());',
                   'if!removals.is_empty()&&pos.checkpoint()==Some(&prior)', 'pos.withdraw_messages(db,&removals,||',
                   '.await?;}returnErr(error);}')
    check_function(source, 'withdrawal_position', 'self.position(pass).await?', 'self.publication_fence(next,pass).await?',
                   'next.fence_bots(db)?.fence_calls(db)')
    fixture = (sdk / 'src/updates/mixed_tests.rs').read_text()
    check_function(fixture, 'blocked_page_withdraws_only_valid_message_removals_across_reopen_and_retry',
                   's.page(PRIOR,NEXT,blocked.clone()).await', 'Session::open(path,Some(binding)).await',
                   's.page(PRIOR,NEXT,blocked).await', 's.db.file_refcount(OWNER,"",91).unwrap(),0',
                   's.rolled_back(&before).await', 's.withdrawn().await.checkpoint(),Some(NEXT)')
    check_function(fixture, 'mixed', 'Change::ContentSettingsChanged(', 'Change::ConversationAccessChanged(',
                   'Change::PostLikesChanged(', 'Change::ConfigurationChanged(', 'visual()', sync=True)
    check_function(fixture, 'page', 'self.reader.update_step(&self.pass,false).await', 'std::mem::take(&mutpeer.polls),[after]')
    check_function(fixture, 'no_positives', 'assert_eq!(pos.checkpoint(),Some(PRIOR))', 'assert!(&self.job()==before,',
                   'assert!(withheld)', 'assert!(!pos.demand().config)')
    return supporting(sdk, 'src/updates/mixed_tests.rs::', [
        ('invalid_sibling_still_withdraws_chat_account_and_post_at_previous_checkpoint', 'Change::PrivacyChanged(',
         'Err(TinkleError::Codec(_))', 's.rolled_back(&before)', 'assert_eq!(s.count(method), 0,'),
        ('wrong_post_withdraws_unrepaired_preferences_without_chat_quarantine_across_retry', 'wrong_post = true',
         'assert_eq!(hidden, 0)', 'assert_eq!(due, 2)', 's.no_positives(&pos, &before)', 's.post_visible(4)',
         'assert_eq!(s.count(m::EDIT_CHAT_PHOTO), 0)'),
        ('failed_account_withdrawal_still_quarantines_chat_and_withholds_post', 'CREATE TRIGGER fail_account',
         'Err(TinkleError::CursorStore(_))', 's.assert_quarantined().await', 's.no_positives(&pos, &before)',
         'assert_eq!(s.count(socialservice::GET_POST), 0)', 'assert_eq!(pos.checkpoint(), Some(NEXT))'),
        ('publication_write_failure_must_not_skip_independent_withdrawals', 'CREATE TRIGGER fail_post',
         'Err(TinkleError::CursorStore(_))', 'assert_eq!(pos.checkpoint(), Some(PRIOR))',
         '(!readable, !valid, pref.is_none(), repair.1), (true, true, true, true)'),
        ('checkpoint_abort_retries_mixed_page_then_reopens_for_repair_without_resubmission', 'CREATE TRIGGER fail_mixed',
         's.rolled_back(&before)', 'assert_eq!(pos.checkpoint(), Some(NEXT))', 's.caught_up(NEXT).await',
         'assert_eq!(s.count(m::EDIT_CHAT_PHOTO), 0)', 'assert_eq!(clock(), before)'),
    ], 's.page(PRIOR, NEXT,')


def account_completion_evidence(sdk):
    source = flow_source((sdk / 'src/account_sync.rs').read_text())
    check_function(source, 'revision', '[&self.users,&self.settings].map(|q|q.requested.load(Ordering::SeqCst))', sync=True)
    check_function(source, 'require_initial_reads', 'self.profile_pending.store(true,Ordering::SeqCst);'
                   'self.users.requested.fetch_add(1,Ordering::SeqCst);self.settings.requested.fetch_add(1,Ordering::SeqCst);', sync=True)
    check_function(source, 'profile_refreshed', 'self.profile_pending.store(false,Ordering::SeqCst);', sync=True)
    check_function(source, 'current', 'self.disconnected.get().is_none()&&[&self.users,&self.settings]'
                   '.map(|q|q.completed.load(Ordering::SeqCst))==revision&&self.revision()==revision'
                   '&&!self.profile_pending.load(Ordering::SeqCst)', sync=True)
    owner_operation(sdk, 'self_profile/local::bind_profile_demand', 'generation.account_updates.require_initial_reads();'
                    'let_=generation.account_incarnation.set(cache);let_=generation.profile.set(profile.clone());')
    owner_operation(sdk, 'self_profile/local::profile_loop', 'ifresult.is_ok(){profile.refreshed.store(demand,std::sync::atomic::Ordering::Release);'
                    'generation.account_updates.profile_refreshed();')
    owner_operation(sdk, 'sync_status::protected_reads_pending',
                    'g.call_visibility.access.pending()||g.profile.get().is_some_and(|profile|{!profile.withdrawals.settled()||!profile.current(profile.revision())'
                    '||!g.account_updates.current(g.account_updates.revision())||g.cloud.confirmation().is_none()'
                    '||!self.session_state.preference_epoch(g).is_some_and(|(_,n)|self.session_state.review_current(g,n))', sync=True)
    owner_operation(sdk, 'sync_status::scan_status', 'proof.as_ref().is_some_and(|p|!matches!(*p.original.borrow(),Mode::Scan|Mode::Off))'
                    '&&(self.protected_reads_pending(&live.generation)||live.generation.sticker_work_pending()', sync=True)
    owner_operation(sdk, 'cloud::run_cloud_pass', '(Status::CaughtUp,_)ifcommitted&&self.protected_reads_pending(generation)=>{Status::CatchingUp}')
    check_function(source, 'drive', 'letaccount=&generation.account_updates;',
                   'letrevision=demand.requested.load(Ordering::SeqCst);letpending=account.take(users);'
                   'letcan_complete=!users||account.peer_flights.load(Ordering::SeqCst)==0;',
                   'ifresult.is_ok(){delay=1;ifmatches!(wake.has_changed(),Ok(false)){ifcan_complete{'
                   'demand.completed.store(revision,Ordering::SeqCst);}#[cfg(test)]ifusers{account.directory_sweep.send_replace(revision);}')
    check_function(source, 'hints', 'self.users.requested.fetch_add(1,Ordering::SeqCst);peers.push(v.user_id);',
                   'self.flush_disconnected();', sync=True)
    check_function(source.partition('impl Queue {')[2], 'push', 'if!pending.push(item){return;}'
                   'self.requested.fetch_add(1,Ordering::SeqCst);self.withdrawal.send_replace(());self.wake.send_replace(());', sync=True)
    check_function(source, 'claim_peers', 'peers.retain(|&id|id!=owner);ifpeers.is_empty(){returnNone;}',
                   'self.peer_flights.fetch_add(1,Ordering::SeqCst);Some(PeerBatch{demand:self,ids:std::mem::take(&mut*peers),})', sync=True)
    check_function(source.partition("impl Drop for PeerBatch<'_> {")[2].partition('\n}')[0], 'drop',
                   'self.demand.retry_peers(&self.ids);ifself.demand.peer_flights.fetch_sub(1,Ordering::SeqCst)==1{'
                   'self.demand.repair(true,false);}', sync=True)
    owner_operation(sdk, 'directory/refresh::drain_peers', 'letSome(mutbatch)=demand.claim_peers(self.owner)',
                    'letpeers=batch.ids.clone();', 'db.withdraw_during_scan(key,peers)).await?;self.withdrawn.extend(batch.ids.drain(..));')
    owner_operation(sdk, 'directory/refresh::drain_sidecar_peers', 'self.scope.drain_peers().await')
    owner_operation(sdk, 'directory/refresh::commit', 'self.drain_peers().await?;rows.retain(|r|!self.withdrawn.contains(&r.id));')
    test_anchor(sdk, 'src/account_sync.rs::empty_queues_do_not_credit_taken_withdrawals', calls=(
        'demand.claim_peers(42).unwrap()', 'assert!(demand.queues_empty())', 'assert!(!demand.current(before))',
        'drop(peers); assert!(!demand.take(true).empty()); assert!(!demand.current(demand.revision()))'))

    # Both a retained callback and a disconnected queue must wake the current reader, not its predecessor.
    owner_operation(sdk, 'client::connect_generation', 'letdisconnect=crate::account_sync::Disconnect::arm(&generation);',
                    'let_disconnect=disconnect;')
    check_function(source, 'arm', 'generation.profile.get(),generation.account_incarnation.get(),',
                   'letmutstate=profile.withdrawals.lock();ifstate.cache==cache{state.reader=Arc::downgrade(generation);}', sync=True)
    check_function(source.partition('impl Drop for Disconnect {')[2].partition('\n}')[0], 'drop',
                   'demand.disconnected.get_or_init(||Disconnected{profile:profile.clone(),cache,runtime:self.1.clone(),});'
                   'demand.flush_disconnected();', sync=True)
    check_function(source, 'flush_disconnected', 'letSome(target)=self.disconnected.get()else{return;};'
                   'target.submit(self.take(true),self.take(false),Some(self));', sync=True)
    check_function(source, 'settled', 'state.task.is_none()&&!state.pending()', sync=True)
    check_function(source, 'retain_account', 'generation.profile.get(),generation.account_incarnation.get(),',
                   'Disconnected{profile:profile.clone(),cache,runtime:runtime.clone(),}.submit(users,Pending{'
                   'slots:slots.iter().copied().collect(),..Default::default()},Some(&generation.account_updates),);', sync=True)
    check_function(source, 'submit', 'letmutstate=self.profile.withdrawals.lock();ifself.cache<state.cache{return;}',
                   'ifself.cache!=state.cache{state.cache=self.cache;state.reader=Default::default();',
                   'ifletSome(reader)=state.reader.upgrade(){letdemand=&reader.account_updates;'
                   'iforigin.is_some_and(|old|!std::ptr::eq(old,demand))&&(settings.all||settings.slots.contains(&12)'
                   '||!settings.changes.is_empty()&&preferences::affected(self.profile.owner,&settings.changes).contains(&12))'
                   '{demand.session_repair.notify_one();}'
                   'for(queue,pending)in[(&demand.users,&users),(&demand.settings,&settings)]{if!pending.empty(){'
                   'queue.requested.fetch_add(1,Ordering::SeqCst);queue.wake.send_replace(());}}}'
                   'state.users.merge(users);state.settings.merge(settings);', sync=True)
    check_function(source, 'run', 'letdemand=&generation.account_updates;tokio::join!('
                   'drive(client,generation,owner,&demand.users,true),drive(client,generation,owner,&demand.settings,false),'
                   'async{loop{demand.session_repair.notified().await;ifclient.committed_sync_enabled()'
                   '&&!client.owner_gone().is_cancelled()&&!client.is_locally_suspended()&&!generation.closed.is_cancelled()'
                   '&&client.transfer_application_fence().is_ok()&&client.session_state.active_on(generation)'
                   '{client.session_state.dirty(Some(generation.clone()));}')
    owner_operation(sdk, 'preferences::affected', 'Some(Change::SessionChanged(h))if'
                    'tinkle_sdk_schema::sync::session_id(&h.session_id)=>{slots.insert(SESSIONS);}', sync=True)
    owner_operation(sdk, 'preferences::retain_reply_hints', 'ifslots.contains(&SESSIONS){'
                    'client.session_state.dirty(Some(generation.clone()));}', sync=True)

    module = 'updates/configuration_barrier_tests::'
    prefix = 'src/updates/configuration_barrier_tests.rs::'
    owner_operation(sdk, module + 'terminal_poll', 'self.client.request_sync(42).await.unwrap();'
                    'self.held_read(LIST_UPDATES).await.send(terminal()).unwrap();')
    owner_operation(sdk, module + 'finish_terminal', 'assert!(plan.hold_poll&&plan.page.is_none());'
                    'assert_eq!(plan.polls.last().unwrap(),b"cut");plan.hold_poll=false;plan.polls.len()',
                    'reply.send(terminal()).unwrap();self.wait(b"filtered",0,Status::CaughtUp).await;',
                    'assert!(plan.polls[count..].iter().all(|after|after==b"filtered"));')
    owner_operation(sdk, module + 'after_replacement', 'while!g.account_updates.current(g.account_updates.revision())||!self.present(query)',
                    'self.client.request_sync(42).await.unwrap();letcurrent=self.held_read(LIST_UPDATES).await;'
                    'self.finish_terminal(current).await;', 'assert_eq!(self.plan.lock().unwrap().cuts,1)')
    blocked = 'f.terminal_poll().await; f.blocked(b"cut", 0).await;'
    anchors = [
        test_anchor(sdk, prefix + 'resumed_cut_waits_for_first_account_sweeps_without_live_hints',
                    'f.blocked(b"cut", 0).await;', 'f.wait(b"cut", 0, Status::CaughtUp).await;',
                    calls=('for method in [c::GET_CONTACTS, a::GET_PRIVACY, GET_USER_COMPLETE]',
                           'first.stop().await;', 'Some((false, None))', 'hold_account: Some(method)', 'hold_poll: true',
                           'poll.unwrap().send(terminal())', 'assert_eq!(plan.cuts, 0)', 'reply.send(plan.answer(&req).unwrap())')),
        test_anchor(sdk, prefix + 'live_account_hint_retires_both_status_views_before_the_next_terminal_poll',
                    'f.wait(b"cut", 0, Status::CaughtUp).await;', 'assert_eq!(f.progress(), (b"cut".to_vec(), 0, false))',
                    calls=('f.client.subscribe_sync_status(42)', 'plan.hold_account = Some(method)', 'f.host .host .notify(',
                           'assert_eq!(f.client.cloud_sync_status().await, Status::CatchingUp)',
                           'timeout(PAGE_TIME, observed.next()).await.unwrap().unwrap(), Some(Status::CatchingUp)',
                           'assert_eq!(plan.polls.len(), polls)', 'held.send(plan.answer(&request).unwrap())', 'observed.stop()')),
        test_anchor(sdk, prefix + 'terminal_waits_for_sidecar_withdrawal_and_repair_even_on_drop',
                    blocked + ' if cancel { drop(sidecar);', 'assert!(!f.present(query)); ' + blocked,
                    calls=('for cancel in [false, true]', 'ingress.drain_sidecar_peers()', 'assert!(g.account_updates.queues_empty())',
                           'sweeps.wait_for(|&n| n == revision)', 'timeout(PAGE_TIME, sidecar)', 'assert_eq!(req.method, GET_USERS)',
                           'assert_eq!(req.users[0].user_id, 7)', 'reply.send(replacement.encode_to_vec()).unwrap(); f.after_replacement(query)')),
        test_anchor(sdk, prefix + 'terminal_waits_for_retained_command_preference_reread', 'assert!(!f.present(query)); ' + blocked,
                    calls=('account.reset_notification_preferences(42)', 'Change::ContentSettingsChanged(',
                           'assert_eq!(req.method, a::GET_CONTENT_SETTINGS)', 'assert!(g.profile.get().unwrap().withdrawals.settled())',
                           'assert_eq!(g.account_updates.revision(), [before[0], before[1] + 1])', 'f.after_replacement(query)')),
    ]
    anchors.append(test_anchor(sdk, prefix + 'live_slot_12_keeps_one_review', 'assert!(!f.present(query)); ' + blocked,
        calls=('Change::SessionChanged(', 'preferences::reply_account_hints(&caller, 42, &[hint])',
               'assert_eq!(req.method, a::GET_SESSIONS)', 'reply.send(sessions()).unwrap(); f.after_replacement(query).await;',
               'caller.session_state.preference_epoch(&g), Some((epoch, review + 1))',
               'plan.reads.iter().filter(|m| *m == a::GET_SESSIONS).count(); assert_eq!(count, 1)')))
    owner_operation(sdk, module + 'delayed_withdrawal', 'letproducer=f.client.account_producer().unwrap().unwrap();',
                    'f.client.reconnect()', 'assert!(!Arc::ptr_eq(&old,&next))', 'assert!(Arc::ptr_eq(old.profile.get().unwrap(),profile))',
                    'assert_eq!(old.account_incarnation.get(),next.account_incarnation.get())', 'letstale=f.held_read(LIST_UPDATES).await;',
                    'letmethod=ifslot==12{a::GET_SESSIONS}else{a::GET_CONTENT_SETTINGS};',
                    'letfull=matches!(requeue,Some(Change::ReconciliationRequired(_)));',
                    'ifrequeue.is_some(){old.account_updates.hints(&[p::Update{change:requeue}]);}'
                    'else{crate::account_sync::retain_account(&old,&[],&[slot],&tokio::runtime::Handle::current());}drop(producer);',
                    'assert!(profile.withdrawals.settled());assert!(!f.present(&query));stale.send(terminal()).unwrap();f.blocked(b"cut",0).await;',
                    'assert_eq!(next.account_updates.revision(),[before[0]+u64::from(full),before[1]+1])',
                    'assert_eq!(req.method,method);assert!(req.payload.is_empty());f.terminal_poll().await;f.blocked(b"cut",0).await;',
                    'reply.send(Plan::default().answer(&req).unwrap()).unwrap();f.after_replacement(&query).await;',
                    'letreviews=u64::from(slot==12);assert_eq!(f.client.session_state.preference_epoch(&next),Some((epoch,review+reviews)))',
                    'plan.reads.iter().filter(|m|*m==a::GET_SESSIONS).count();assert_eq!(count,usize::from(slot==12))')
    for case, wrapper in [
        ('predecessor_withdrawal_fences_successor_terminal_poll', 'delayed_withdrawal(10,None).await;'),
        ('predecessor_requeue_fences_successor_terminal_poll', 'delayed_withdrawal(10,Some(Change::ContentSettingsChanged(Default::default()))).await;'),
        ('retained_slot_12_wakes_one_successor_review', 'delayed_withdrawal(12,None).await;'),
        ('requeued_session_wakes_one_successor_review', 'letchange=Change::SessionChanged(p::SessionChanged{session_id:SESSION.into(),});'
         'delayed_withdrawal(12,Some(change)).await;'),
        ('full_withdrawal_wakes_one_successor_review', 'delayed_withdrawal(12,Some(Change::ReconciliationRequired(Default::default()))).await;'),
    ]:
        anchor = prefix + case
        _, body = fixture_body(sdk, anchor)
        require(compact(RUST_TOKENS.sub(' ', body)) == wrapper, f'review {anchor}')
        anchors.append(anchor)
    return anchors


def completion_evidence(sdk, source):
    require('#[path="configuration_barrier_tests.rs"]modbarrier;' in
            compact(flow_source((sdk / 'src/updates/configuration_tests.rs').read_text())), 'missing completion barrier fixtures')
    check_function(source, 'update_step', 'ifscanned&&self.committed_sync_enabled(){ifletSome(after)=generation.cloud.unread_after(pass.id,dialogs)',
                   'self.discover_unread(pass,&scope,after,dialogs).await?;generation.cloud.record_unread(pass.id,dialogs,next);'
                   'ifnext.is_some(){returnOk(Step::More);}',
                   'letbarrier=configuration::Barrier::capture(self).await?;letcatalog_epoch=generation.sticker_catalog.load(Ordering::SeqCst);'
                   'letwire=self.update_rpc(LIST_UPDATES,', 'ifcatalog_changed&&g.sticker_catalog.load(Ordering::SeqCst)!=catalog_epoch{returnfalse;}',
                   'barrier.filter(|_|!partial&&!rescan&&pos.pending()==Pending::None)', 'Some(b)=>b.bind(pos,&g)?',
                   'pos.commit(db,change,||{ifbarrier.as_ref().is_some_and(|b|!b.current(&owner,&g)){returnfalse;}',
                   'iflive.is_closed()||!benefits.current(){returnfalse;}'
                   'owner.check_owner_read(None).is_ok_and(|id|principal==format!("user:{id}"))}))')
    config = (sdk / 'src/updates/configuration.rs').read_text()
    check_function(config, 'capture', 'if!client.committed_sync_enabled(){returnOk(None);}', 'g.cloud.bind_scan(&manager)',
                   'actions:manager.action_hint_revision()', 'help:g.cloud.revision()', 'config:g.cloud.confirmation()',
                   'review:client.session_state.preference_epoch(g)', 'account:g.account_updates.revision()',
                   'profile:g.profile.get().map(|p|p.revision())')
    check_function(config, 'bind', 'pos.with_read_owners(proof,profile.account_digest(),format!("{epoch:032x}:{n}"))', sync=True)
    check_function(config, 'current', '!state.requested&&client.config_owner_current()&&self.manager.cloud_hints.load(Ordering::SeqCst)==state.hint.0'
                   '&&self.manager.action_hint_revision()==self.actions&&self.help==g.cloud.revision()'
                   '&&self.review==client.session_state.preference_epoch(g)', 'profile.withdrawals.settled()',
                   'ifletSome(pause)=pause{pause.wait();}}ifadmission_changed(&self.admission){returnfalse;}'
                   'letstate=*self.manager.cloud_status.borrow();',
                   'g.cloud.fresh(p.revision())', 'client.session_state.review_current(g,n))'
                   '&&self.profile.is_some_and(|n|profile.current(n))&&g.account_updates.current(self.account)', sync=True)
    owner_operation(sdk, 'self_profile/local::settled', 'self.requested==self.cleared', sync=True)
    owner_operation(sdk, 'self_profile/local::current', 'letstate=self.state.borrow();',
                    'self.refreshed.load(std::sync::atomic::Ordering::Acquire)==revision'
                    '&&!self.failed.load(std::sync::atomic::Ordering::Acquire)&&state.requested==revision&&state.settled()', sync=True)
    owner_operation(sdk, 'self_profile/local::profile_loop', 'ifresult.is_ok(){profile.refreshed.store(demand,std::sync::atomic::Ordering::Release);')
    check_function(config, 'finish_recipient_scan_at', 'letbarrier=Barrier::capture(self).await?;',
                   'Some(b)=>b.bind(pos,g)?', 'timeout(PAGE_TIME,benefits::rebuild_inventory(self,pos))',
                   'ifbarrier.as_ref().is_some_and(|b|!b.current(&owner,g)){returnfalse;}'
                   'iflive.is_closed()||!inventory.current(){returnfalse;}')
    owner_operation(sdk, 'updates/benefits::rebuild_inventory', 'pos.inventory_build_pass(db,&deployment,&source)?',
                    'letuser=owner(client,&pass)?;', 'Requests(BTreeMap::from([(Selector::Inventory,1)]))',
                    'pos.benefit_rebuild_keys(db)?', 'ifselector.fingerprint(&pass,&deployment)!=fingerprint'
                    '||selector.recovery_key().as_deref()!=Some(wire.as_slice()){returnErr(invalid());}',
                    'requests.0.keys().map(|s|(s.fingerprint(&pass,&deployment),(1,None)))',
                    'pos.withdraw_benefits(db,minimums,', 'requests.reconcile(client,&pass,pos)',
                    forbidden=('.apply_boosts(', '.change_boost_assignment('))
    storage = sdk.parent / 'tinkle-sdk-storage/src'
    updates = (storage / 'updates.rs').read_text()
    check_function(updates, 'commit', BUILD_COMMIT,
                   'if!partial{self.check_read_owners(&tx)?;}Pending::None',
                   'if!current()||self.calls.as_ref().is_some_and(|batch|!batch.live_current())'
                   '{returnErr(StorageError::CacheScopeChanged);}tx.commit()?;', sync=True)
    check_function(updates, 'check_read_owners', 'cloud_config::check_repairs(tx,p,&self.deployment,source)?;',
                   'owners.config.check_row(tx,p,source)?;', '"SELECTEXISTS(SELECT1FROMaccount_preferences_v1'
                   'WHEREprincipal=?1ANDscope=?2ANDslot=12ANDgeneration=?3ANDpayloadISNOTNULL)',
                   'if!current{returnErr(StorageError::CacheScopeChanged);}', sync=True)
    queues = ('message_negative_v1', 'message_repairs_v1', 'message_retry_v1', 'engagement_refresh_v1',
              'engagement_dispatch_v1', 'unread_work', 'channel_reads_v1', 'channel_scans_v1')
    repairs = ''.join(f'OREXISTS(SELECT1FROM{table}WHEREprincipal=?1ANDdeployment=?2)' for table in queues)
    check_function((storage / 'cloud_config.rs').read_text(), 'check_repairs',
                   '"SELECTEXISTS(SELECT1FROMoutgoing_jobsWHEREprincipal=?1ANDsource=?3ANDstateNOTIN(0,3,4,5,6,16,17,18,19))'
                   + repairs + '",params![principal,recipient,source]', 'returnErr(StorageError::CacheScopeChanged);', sync=True)
    owner_operation(sdk, 'updates/configuration_barrier_tests::blocked', 'assert_ne!(status,Status::CaughtUp)',
                    'assert_eq!(self.progress(),(checkpoint.to_vec(),pending,false))')
    # Two wrappers assert entirely through held_read, blocked and wait.
    owner_operation(sdk, 'updates/configuration_barrier_tests::held_read', 'assert_eq!(r.method,method)',
                    'assert_eq!(req.message_ids,[8])', 'assert!(!reply.0.is_closed())')
    prefix = 'src/updates/configuration_barrier_tests.rs::'
    owner_operation(sdk, 'updates/configuration_barrier_tests::held_account_commit',
                    'let(entered,release)=f.client.pause_cache_write();poll.send(terminal()).unwrap();',
                    'assert!(f.client.checkpoint_save.try_lock().is_err());',
                    'ifchange.is_some(){g.profile_hint(&[p::Update{change}]);}else{g.invalidate_profile();}'
                    'release.send(()).unwrap();f.blocked(b"cut",0).await;',
                    'assert_eq!(present(&f),0)', 'profile.current(profile.revision())&&g.account_updates.current(g.account_updates.revision())',
                    'stale.send(terminal()).unwrap();f.blocked(b"cut",0).await;', 'f.finish_terminal(current).await;')
    anchors = account_completion_evidence(sdk)
    for name, change in [('owner', 'Some(Change::UserChanged(p::UserChanged{user_id:42}))'),
                         ('independent_profile', 'None'), ('content', 'Some(Change::ContentSettingsChanged(Default::default()))')]:
        anchor = prefix + name + '_hint_during_terminal_commit'
        _, body = fixture_body(sdk, anchor)
        require(compact(RUST_TOKENS.sub(' ', body)) == f'held_account_commit({change}).await;', f'review {anchor}')
        anchors.append(anchor)
    for name, *markers in [
        ('content_hint_during_scan_commit_preserves_pending_work', 'f.client.pause_cache_write()',
         'timeout(WAIT, entered).await.unwrap().unwrap()', 'g.profile_hint(', 'release.send(()).unwrap()',
         'f.blocked(b"next", 2)', 'recipient_account_work_v1 WHERE kind=4 AND selector=10',
         'second.send(Plan::default().answer(&req).unwrap())', 'f.wait(b"next", 0, Status::CaughtUp)'),
        ('non_broad_refresh_waits_for_unread_and_exact_channel_across_reopen',
         'for method in [m::GET_UNREAD_MENTIONS, GET_CHANNEL_MESSAGES]', 'Fixture::open(path, false, false)',
         'f.held_read(method)', 'f.wait(b"next", 0, Status::CaughtUp)', 'assert_eq!(left, 0)'),
        ('positive_dialog_count_requires_discovery_before_terminal_poll', 'unread_head = true',
         'f.held_read(m::GET_UNREAD_MENTIONS)', 'f.wait(b"next", 0, Status::CaughtUp)'),
        ('pending_action_blocks_non_broad_refresh_after_restart', 'INSERT INTO outgoing_jobs',
         'Fixture::open(path, false, false)', 'assert_eq!(state, 14)'),
        ('filtered_terminal_waits_for_replaced_engagement_read_across_reopen', 'queue(); let stale = f.held_read(GET_RECENT_REACTIONS)',
         'poll.send(terminal())', 'Fixture::open(path, false, false)', 'f.wait(b"cut", 0, Status::CaughtUp)'),
        ('newer_action_hint_fences_a_held_terminal_poll', 'poll.send(terminal())', 'manager.mark_action_hint(); drop(gate)',
         'f.finish_terminal(retry).await'),
        ('non_broad_terminal_requires_current_session_and_help_evidence', 'assert_eq!(req.method, a::GET_SESSIONS)',
         'review.send(sessions())', 'g.cloud.hint()', 'assert_eq!(f.row().1, service(311))', 'f.finish_terminal(current).await'),
    ]:
        anchor = prefix + name
        _, body = fixture_body(sdk, anchor)
        require('f.blocked(' in compact(RUST_TOKENS.sub(' ', body)) and
                all(marker in ' '.join(body.split()) for marker in markers), f'review completion barrier: {anchor}')
        anchors.append(anchor)
    return anchors


BUILD_COMMIT = ('ifself.pending==Pending::Build{self.check_discovery(&tx)?;self.finish_inventory_build(&tx)?;'
                'self.finish_call_build(&tx)?;self.finish_room_build(&tx)?;self.finish_bot_build(&tx)?;}self.check_read_owners(&tx)?;')


def discovery_evidence(sdk, source):
    require('#[path="updates/configuration.rs"]modconfiguration;' in compact(flow_source(source)), 'missing configuration module')
    check_function(source, 'position', 'ifself.committed_sync_enabled(){pos.require_discovery(self.cloud_namespace.clone())}')
    check_function(source, 'begin_updates', 'ifpos.pending()==Pending::Build{pos.resume_discovery(db)?;}')
    check_function(source, 'update_step', 'letdialogs=generation.dialogs.revision();',
                   'ifpos.pending()==Pending::Build&&!scanned{returnOk(Step::Scan);}',
                   'ifscanned&&pos.pending()!=Pending::None{letterminal=pos.pending()==Pending::Refresh&&!pos.partial();'
                   'ifpos.pending()==Pending::Refresh{let(prior,broad)=self.cloud_db(move|db|{letbroad=pos.requires_dialog_repair(db)?;'
                   'Ok((pos,broad))}).await?;ifbroad{returnOk(Step::Rescan);}pos=prior;}'
                   'ifterminal{pos=timeout(PAGE_TIME,publications::rebuild(self,pass,pos)).await.map_err(|_|invalid())??;'
                   'ifpublications::more_due(self,pass).await?{returnOk(Step::More);}}'
                   'ifpos.pending()==Pending::Build{let(next,more)=timeout(PAGE_TIME,calls::continue_build(self,pass,pos,dialogs))'
                   '.await.map_err(|_|invalid())??;ifmore{returnOk(Step::More);}'
                   'let(next,more)=timeout(PAGE_TIME,rooms::continue_build(self,pass,next,dialogs))'
                   '.await.map_err(|_|invalid())??;ifmore{returnOk(Step::More);}pos=next;}',
                   'self.finish_recipient_scan_at(pos,dialogs).await?;ifterminal{ifself.incremental_sync_enabled(){'
                   'letfinished=self.position(pass).await?;ifself.cloud_db(move|db|finished.awaiting_discovery_poll(db)).await?'
                   '{returnOk(Step::More);}}returnOk(Step::Done);}')
    owner_operation(sdk, 'updates/rooms::continue_build', 'letmore=pos.room_build_more(db)?;', 'letpos=rebuild(client,pass,pos).await?;',
                    'pos.save_room_progress(db,||{!live.is_closed()&&!admission_changed(&admission)&&caller.check_owner_read(Some(id)).is_ok()'
                    '&&caller.call_generation.as_ref().is_some_and(|g|g.dialogs.revision()==dialogs)})?;')
    owner_operation(sdk, 'updates/publications::rebuild', 'letpos=client.publication_fence(pos,pass).await?;'
                    'Requests::default().reconcile(client,pass,pos).await')
    owner_operation(sdk, 'updates/publications::more_due', 'letpos=client.publication_fence(pos,pass).await?;',
                    'Ok(!pos.due_availability().map_err(|_|invalid())?.0.is_empty()||!pos.due_publications().map_err(|_|invalid())?.is_empty())')
    owner_operation(sdk, 'updates/configuration::finish_recipient_scan_at',
                    '!admission_changed(&admission)&&owner.check_owner_read(None).is_ok()&&g.dialogs.revision()==dialogs',
                    'pos.commit(db,Transition::Scanned,current)', 'pos.commit(db,scan,||{g.cloud.fresh(proof.revision())'
                    '&&review.is_none_or(|(_,n)|owner.session_state.review_current(g,n))&&current()})')
    storage = (sdk.parent / 'tinkle-sdk-storage/src/updates.rs').read_text()
    owner_operation(sdk, 'updates/configuration::finish_recipient_scan_at',
                    'letpos=timeout(PAGE_TIME,calls::rebuild(self,&pass,pos)).await.map_err(|_|invalid())??;'
                    'letpos=timeout(PAGE_TIME,rooms::rebuild(self,&pass,pos)).await.map_err(|_|invalid())??;'
                    'bot_revision=Some(g.bot_settings.load(Ordering::SeqCst));'
                    'letpos=timeout(PAGE_TIME,bots::rebuild(self,&pass,pos)).await.map_err(|_|invalid())??;(pos,inventory)',
                    'ifbot_revision.is_some_and(|v|!crate::sending::direct::bots::current(g,v)){returnfalse;}')
    owner_operation(sdk, 'updates/calls::rebuild', 'build_turn(client,pass,pos,false).await')
    owner_operation(sdk, 'updates/calls::build_turn', 'ifnonfinal{pos.call_chunk_scopes(db,&original,&deployment)?}'
                    'else{pos.call_rebuild_scopes(db,&original,&deployment)?}',
                    'if!nonfinal&&pos.call_rebuild_more(){returnErr(invalid());}',
                    'Scope::Inbox=>requests.inbox=true,Scope::History=>requests.history=true,', 'requests.reconcile(client,pass,pos).await')
    owner_operation(sdk, 'updates/calls::continue_build', 'letpos=build_turn(client,pass,pos,true).await?;',
                    'pos.save_call_chunk(db,||{!live.is_closed()&&!admission_changed(&admission)'
                    '&&caller.check_owner_read(Some(id)).is_ok()&&caller.call_generation.as_ref().is_some_and(|g|g.dialogs.revision()==dialogs)})?;')
    owner_operation(sdk, 'updates/rooms::rebuild', 'pos.room_rebuild_scopes(db,&original,&deployment,cached_kind)?;',
                    'ifid<=0||permission_scope(s.room,id)!=s.scope{returnErr(invalid());}',
                    'requests.scopes.insert((s.room,Scope::Basic),None);requests.scopes.insert((s.room,s.scope),user);}'
                    'requests.reconcile(client,pass,pos).await')
    owner_operation(sdk, 'updates/bots::rebuild', 'pos.bot_rebuild_keys(db,&original,&deployment)?;',
                    'keys.recover(key,sealed,user)', 'Requests(reads).reconcile(client,pass,pos).await')
    reducers = sdk.parent / 'tinkle-sdk-storage/src/updates'
    check_function((reducers / 'calls.rs').read_text(), 'finish_call_build',
                   'ifbatch.rebuild!=Some(false)||batch.scopes.is_empty()||self.call_epoch(tx)?!=batch.epoch{returnErr(CacheScopeChanged);}',
                   'Batch::commit_fact(tx,self,&Fact{', 'drop(rows);batch.commit(tx,self)?;', sync=True)
    check_function((reducers / 'rooms/recovery.rs').read_text(), 'finish_room_build',
                   'ifbatch.rebuild!=selected||selected.is_empty(){returnErr(CacheScopeChanged);}',
                   'batch.commit(tx,self)?;tx.execute("DELETEFROMrecipient_room_rebuild_v1WHEREprincipal=?ANDdeployment=?"', sync=True)
    check_function((reducers / 'bots.rs').read_text(), 'finish_bot_build', 'ifletSome(batch)=&self.bots{batch.commit(tx,self)?;}',
                   'elseiftx.table_exists(None,"recipient_bot_keys_v1")?', 'returnErr(CacheScopeChanged);', sync=True)
    check_function(storage, 'commit', BUILD_COMMIT,
                   'ifunfinished{returnErr(StorageError::CacheScopeChanged);}', 'self.bind_discovery(&tx,source)?;', sync=True)
    check_function(storage, 'check_discovery', '"SELECTarmed_passIS?3ANDexhausted_passIS?3AND(?4ISNULLORsource=?4)',
                   'if!exhausted.unwrap_or(self.discovery_source.is_none())', sync=True)
    return [test_anchor(sdk, 'src/updates/configuration.rs::supervisor_cannot_release_a_cut_while_unfiltered_discovery_is_held',
                        'Some(&b"start"[..])', calls=('reader.begin_updates(&pass, &mgr)', 'server.dialogs(None)',
                        'reader.update_step(&pass, true).await', 'Err(TinkleError::CursorStore(_))',
                        'pos.pending() == Pending::Build && pos.checkpoint().is_none()', 'g.dialogs.hint(&[])',
                        '.finish_recipient_scan_at(pos, revision) .await .is_err()', 'reader.finish_recipient_scan(pos)',
                        'benefits_tests::empty_inventory(&mut server)', 'result.unwrap()')),
            test_anchor(sdk, '../tinkle-sdk-storage/src/updates.rs::supervisor_build_requires_post_cut_discovery_and_both_target_reads',
                        'list("other", true, false).unwrap(); assert!(finish().is_err())', 'Some(b"cut".as_slice())',
                        calls=('assert!(!journal.history && finish().is_err())', 'assert!(history.history && finish().is_err())',
                               'assert!(read().checkpoint().is_none())', 'finish().unwrap()'))]


def page_guard_evidence(sdk, source):
    owner_operation(sdk, 'cloud::run_cloud_pass',
                    'pos.checkpoint().is_some()&&!pos.partial()&&pos.demand().config',
                    'letmutupdate_due=ifrecovering_config{start+RETRY}else{start};',
                    'ifInstant::now()>=update_due||updates==Step::Scan&&status==Status::CaughtUp')
    test_anchor(sdk, CONFIGURATION + 'reconciliation_required_cannot_acknowledge_an_unresolved_action',
                'f.wait(b"next", 2, Status::Failed)', calls=('f.client.request_sync(42)',
                    'assert!(!retry.has_changed().unwrap())', 'assert_eq!(f.row(), config)',
                    'assert_eq!(f.plan.lock().unwrap().polls.len(), polls)'))
    check_function(source, 'single_field', 'iftag!=expected||!wire.is_empty(){returnErr(invalid());}', sync=True)
    check_function(source, 'checkpoint_bytes', 'letvalue=single_field(state,1)?;', 'if!(1..=16384).contains(&value.len())', sync=True)
    check_function(source, 'decode', '2|3=>{}_=>returnErr(invalid()),', 'updates.push(decode_entry(raw).unwrap_or_default());',
                   '(2,_)=>invalid_state=true,_=>returnErr(invalid()),', 'next_state:ifinvalid_state{None}else{state}', sync=True)
    check_function(source, 'decode_entry', '28..=35=>account_wire(tag,body)?,', sync=True)
    test_anchor(sdk, 'src/updates.rs::reject_unknown_ambiguous_and_oversized_pages_before_application',
                calls=('assert!(mixed.updates[1].change.is_none())', 'assert!(token(None).is_err())'))
    test_anchor(sdk, 'src/updates.rs::checkpoint_fields_are_single_and_opaque_before_merge', calls=(
        'assert!(starting_cut(&[cut, cut].concat()).is_err())', 'assert!(decoded.next_state.is_none())',
        'assert_eq!(decoded.updates, [change])', 'assert!(decode_entry(&raw).is_err())'))
    check_function(source, 'update_step', 'letblocked=!next.as_ref().is_ok_and(|n|n.as_ref()!=after);',
                   'matches!(&result,CaughtUp(state)ifstate.checkpoint.as_ref()==after)',
                   'ifunchanged{Transition::Unchanged}else{Transition::Page{')
    check_function((sdk.parent / 'tinkle-sdk-storage/src/updates.rs').read_text(), 'commit',
                   'ifrepeated||*next==self.checkpoint{returnErr(StorageError::CacheScopeChanged);}',
                   'Transition::Unchangedifself.checkpoint().is_some()&&self.withdrawn.is_empty()=>{',
                   '"INSERTINTOrecipient_round_v1VALUES(?,?,?)",params![p,self.deployment,self.checkpoint]', sync=True)
    test_anchor(sdk, '../tinkle-sdk-storage/src/updates.rs::partial_cycles_are_rejected_across_scans_and_reopen',
                'page(b"a", true)', 'page(b"b", false)', 'page(b"c", false)', 'assert_eq!(read().checkpoint(), Some(b"c".as_slice()))',
                calls=('drop(db); let db = Storage::open(', 'assert!(read().commit(&db, change, || true).is_err())'))
    test_anchor(sdk, CONFIGURATION + 'complete_batch_must_advance_even_when_its_only_effect_is_read_demand',
                'f.wait(b"cut", 0, Status::Failed)', 'f.wait(b"cut", 0, Status::CaughtUp)',
                calls=('ResultPage::Complete(repeated)', 'assert!(f.held.is_empty())', 'assert_eq!(f.row(), before)'))
    test_anchor(sdk, CONFIGURATION + 'superseding_broad_page_cannot_reuse_a_held_pair',
                'f.wait(b"newer", 0, Status::CaughtUp)', calls=('batch(vec![hint.clone(), hint.clone()])',
                'reader.update_step(&pass, false)', 'assert!(!commits.has_changed().unwrap())',
                'assert_eq!(f.row().1, service(412))'))
    test_anchor(sdk, CONFIGURATION + 'failed_pair_commit_cannot_notify_or_replace_the_last_known_config',
                'CREATE TRIGGER fail_pair', calls=('assert!(!commits.has_changed().unwrap())',
                'assert_eq!(f.row(), old)', 'commits.changed()'))
    test_anchor(sdk, CONFIGURATION + 'expired_service_reply_cannot_borrow_time_from_the_app_reply',
                calls=('s.send(service(1))', 'a.send(app())', 'assert_eq!(f.row(), old)',
                       'assert!(!commits.has_changed().unwrap())'))
    test_anchor(sdk, CONFIGURATION + 'enrollment_expiry_during_a_pair_prevents_commit_and_completion',
                calls=('assert!(f.client.config_owner_current())', 'assert!(!f.client.config_owner_current())',
                       'assert!(!commits.has_changed().unwrap())'))


def visual_page_evidence(sdk, rows, body):
    module = 'updates/visual_jobs::'
    project = compact(body)
    owner_operation(sdk, 'updates::decode_entry', 'validate_update_selectors(raw).map_err(|_|invalid())?;',
                    '41..=44if!visual_jobs::valid_wire(raw)=>returnErr(invalid()),',
                    'exact_fields(".tinkle.v1.Update",raw).map_err(|_|invalid())?;p::Update::decode(raw)', sync=True)
    owner_operation(sdk, module + 'valid_wire', 'raw.len()<=128&&exact_fields(".tinkle.v1.Update",raw).is_ok()'
                    '&&p::Update::decode(raw).is_ok()', sync=True)
    owner_operation(sdk, 'updates::update_step', 'page.visual.reconcile(self,pass,pos,&mutpage.applied)',
                    'ifvisual.as_ref().is_some_and(|guard|!guard.current()){returnfalse;}')
    owner_operation(sdk, module + 'select', 'Selector::original(&job,user)', 'ifid!=locator||!seen.insert(key)',
                    'ifselected.len()!=self.0.len(){returnErr(IntentConflict);}', sync=True)
    owner_operation(sdk, module + 'reconcile', 'scope.cache_incarnation()!=pass.incarnation',
                    'self.select(db,&original,&source)?', 'letwire=read.selector.read(client).await?;',
                    'if!guard.current()||wire.len()>remaining', 'read.apply(&mutwrites,snapshot(&wire)?,owner)?;',
                    'applied.visual=Some(writes);')
    owner_operation(sdk, module + 'read', 'check_status(method,&wire)?;', *(
        f'Self::{selector}=>({rpc},client.update_rpc({rpc},{"query" if tag == 43 else "q"}).await?,)'
        for tag, _, _, selector, rpc in VISUAL_READS))
    owner_operation(sdk, module + 'reduce', 'ifstatus.revision()<self.minimum||!bound(&status)',
                    '!status.follows(&prior)', '!evidence.follows(&prior)',
                    'writes.stage_asset(self.job.clone(),next,response,self.known.clone(),evidence', sync=True)
    storage = sdk.parent / 'tinkle-sdk-storage/src'
    check_function((storage / 'updates.rs').read_text(), 'commit', 'visual.settle(&tx,self)?;', 'tx.commit()', sync=True)
    check_function((storage / 'updates/visual_jobs.rs').read_text(), 'settle', 'self.revision!=pos.revision',
                   'if!Storage::write_outgoing(tx,&self.pass.principal,&r.job,r.state,&r.response,None,Some(&r.evidence),)?', sync=True)

    positive = test_anchor(sdk, VISUAL_PAGE, 'server.page(b"cut", b"next", updates.clone())',
                           'Some(&b"cut"[..])', 'position.checkpoint(), Some(&b"next"[..])',
                           'read(&db, "2").state, S::ActionProcessing', calls=(
        'exchange(&reader, &pass, true,', 'fail_checkpoint(&sql)', 'Err(TinkleError::CursorStore(_))',
        'assert_eq!(job.state, S::ActionDispatching)', 'Ok(Step::Rescan)', 'drop(db); let db = open()',
        'assert_eq!(db.cached_message_ids(USER, ROOM).unwrap(), vec![61])', 'Some(success(Some(12)).encode_to_vec())',
        'assert!(profile.photo.is_none() && profile.updates.is_empty())', 'assert_eq!(profile.gallery_revision, 8)',
        'for (uuid, asset_id) in [(UUID, None), (OTHER, Some(31))]', 'assert_eq!(status.asset_id, locator)',
        'assert_eq!(status.accepted.unwrap().asset_version, 6)',
        *(f'update(Change::{name}(' for _, name, *_ in VISUAL_READS),
        *(rpc + ',' for *_, rpc in VISUAL_READS)))
    negative = test_anchor(sdk, VISUAL_TESTS + 'malformed_or_unmatched_private_selectors_never_authorize_a_lookup',
                           'Some(&b"cut"[..])', calls=('exchange( &reader, &pass, true,', 'assert!(step.is_err())',
                           'assert!(!visual_jobs::valid_wire(&raw))', *(f'Change::{name}(' for _, name, *_ in VISUAL_READS)))
    for tag, name, method, _, _ in VISUAL_READS:
        branch = f'{name}(_hint)=>{{self.visual.{method}(_hint)?;}}'
        row = rows[name]
        require(branch in project and row['recipient'] == 'reread' and row.get('test') == positive,
                f'review visual recipient tag {tag}: {name}')
        row.update(tag=tag, reread_owner=module + 'read', negative_test=negative)
    # Both room-photo denials must exercise the actual status lookup.
    owner_operation(sdk, 'updates/own_dialog_tests::deny', 'code:ErrorCode::PermissionDeniedasi32', sync=True)
    rows['ChatPhotoUpdateChanged']['denial_test'] = test_anchor(
        sdk, VISUAL_TESTS + 'malformed_denied_and_superseded_reads_cannot_settle_or_advance',
        'assert!(matches!(step, Err(error) if error.code() == crate::ErrorCode::PermissionDenied)); '
        'assert_eq!(read(&db, "opaque"), before);', 'pass.position(&db, &deployment).unwrap().checkpoint(), Some(&b"cut"[..])',
        calls=('exchange(&reader, &pass, true,', 'deny(server.request(m::GET_CHAT_PHOTO_UPDATE, chat_query()).await)'))
    room = 'src/updates/visual_jobs_room_tests.rs::'
    require('#[path = "visual_jobs_room_tests.rs"]\nmod room;' in
            flow_source((sdk / 'src/updates/visual_jobs_tests.rs').read_text()), 'missing room photo tests')
    rows['ChannelPhotoUpdateChanged']['denial_test'] = test_anchor(
        sdk, room + 'channel_photo_duplicates_cannot_substitute_a_main_or_bypass_denial',
        'pass.position(&db, &deployment).unwrap().checkpoint(), Some(&b"cut"[..])',
        calls=('deny(channel_read(&mut server).await)', 'error.code() == crate::ErrorCode::PermissionDenied'))
    require('mod asset;' in flow_source((sdk / 'src/updates/visual_jobs_tests.rs').read_text()),
            'missing asset recipient fixtures')
    asset = 'src/updates/visual_jobs_asset_tests.rs::'
    rows['AssetChangeChanged']['denial_test'] = test_anchor(
        sdk, asset + 'asset_lookup_checks_optional_disclosure_and_preserves_withheld_identity',
        calls=('deny(lookup(&mut server).await)', 'crate::ErrorCode::PermissionDenied', 'server.reset(&reader, &pass)',
               'assert!(receipt.asset.is_none())', 'client.subscribe_chat_revisions(42)'))
    test_anchor(sdk, asset + 'asset_unchanged_receipt_cannot_survive_disposal_during_a_duplicate_lookup',
                calls=('client.sending().discard(', 'Err(TinkleError::CursorStore(_))'))


def reread_page_evidence(sdk, rows, body):
    project = compact(body)
    for tag, name, branch in [
        (10, 'ScheduledMessagesChanged', '(_hint)=>{self.sender.schedule(_hint)?;'),
        (13, 'SendStatusChanged', '(_hint)=>{self.sender.status(_hint)?;'),
        (14, 'DialogChanged', '(x)=>self.dialog(x.target)?,'),
        (15, 'DialogRemoved', '(x)=>{self.removed.insert(x.target.and_then(crate::chats::peer).ok_or_else(invalid)?);'),
        (54, 'ConfigurationChanged', '(_)=>self.applied.demand.config=true,'),
        (56, 'ReconciliationRequired', '(_)=>{self.applied.refresh=true;self.applied.demand.sessions=true;'
         'self.applied.demand.config=true;self.applied.demand.actions=true;'),
    ]:
        row = rows[name]
        require(name + branch in project and row['recipient'] == 'reread' and row['evidence'] == 'test-only',
                f'review recipient tag {tag}: {name}')
        row['tag'] = tag
    owner_operation(sdk, 'updates::update_step', 'crate::chats::confirmed_absences(self,generation,revision,page.removed)',
                    'page.sender.reconcile(self,pass,pos,&mutpage.applied)', 'if!sender.current(){returnfalse;}')
    owner_operation(sdk, 'updates/settlement/recovery::reconcile', 'idempotency_key:action.keys[0]',
                    'client.update_rpc(GET_SEND_STATUS,&query).await?', 'selectors.reserve(&scope,&mutguard)?;',
                    'selectors.read(client,owner,&target,&mutremaining,&mutpage,&guard)')
    owner_operation(sdk, 'updates/settlement/schedules::read', 'selectors.chunks(100)',
                    'client.update_rpc(GET_SCHEDULED_MESSAGES,&request).await?', 'if!guard.current(){', 'page.stage_send(job,state,vec![],evidence)',
                    'exact_fields(".tinkle.v1.ScheduledMessage",raw)?;letjob=p::ScheduledMessage::decode(raw)')
    owner_operation(sdk, 'updates/settlement_tests::scheduled',
                    'Change::ScheduledMessagesChanged(p::ScheduledMessagesChanged{target:Some(target()),message_ids:ids,})', sync=True)
    owner_operation(sdk, 'updates/settlement_tests::status_hint',
                    'Change::SendStatusChanged(p::SendStatusChanged{target:Some(target()),idempotency_key:k,revision,})', sync=True)
    for name, checks in [
        ('ScheduledMessagesChanged', ('scheduled(vec![100, ID])', 'calls.scheduled(vec![], vec![KEY])',
                                      'let observed = read(&db, USER, &original)', 'assert_eq!(observed.state, original.state)',
                                      'assert_eq!(observed.revision, original.revision + 1)', 'assert!(observed.response.is_empty())',
                                      'assert_eq!(read(&db, USER, &unsent), unsent)', 'assert!(db.cached_message_ids(USER, ROOM).unwrap().is_empty())')),
        ('SendStatusChanged', ('status_hint(KEY, 3)', 'calls.status(KEY)', 'reorder.accepted.swap(1, 2)',
                               'assert_eq!(status, Some(expected))')),
    ]:
        test_anchor(sdk, rows[name]['test'], 'Some(&b"cut"[..])', 'Some(&b"next"[..])', calls=(
            'reader.update_step(pass, true)', 'calls.page(changes())', 'assert!(result.is_err())',
            'assert_eq!(db.load_journal(USER, ROOM).unwrap(), None)', *checks))
    for name, checks in [
        ('DialogChanged', ('server.updates(vec![hint(Some(peer())), hint(None)])', 'local(&c).await.dialog, moved')),
        ('DialogRemoved', ('server.updates(hints())', 'c.local_own_dialog(42, peer()).await.unwrap().is_none()',
                           'db.load_journal(OWNER, ROOM).unwrap(), Some(71)')),
    ]:
        test_anchor(sdk, rows[name]['test'], 'Some(b"prior".as_slice())', 'Some(b"next".as_slice())', calls=(
            'Change::' + name + '(', 'reader.update_step(&pass, true)', 'fail_checkpoint(&sql)',
            'Err(TinkleError::CursorStore(_))', 'reader.repair_dialogs(', 'position.pending() == Pending::Refresh', *checks))
    owner_operation(sdk, 'updates/configuration_tests::wait', 'self.client.cloud_sync_status().await==status',
                    'self.progress()==(checkpoint.to_vec(),pending,pending!=0)', 'assert!(done.is_ok(),')
    test_anchor(sdk, rows['ConfigurationChanged']['test'], 'f.wait(b"next", 2, Status::Failed)',
                'f.wait(b"next", 0, Status::CaughtUp)', calls=('Change::ConfigurationChanged(',
                'f.send(batch(vec![hint.clone(), hint])', 'assert_eq!((body, response), (service(303), app()))'))
    test_anchor(sdk, rows['ReconciliationRequired']['test'], 'f.wait(b"next", 2, Status::Failed)',
                'f.wait(b"reset", 0, Status::CaughtUp)', calls=('Change::ReconciliationRequired(',
                'f.send(batch(vec![hint])', 'assert_eq!(r.method, a::GET_SESSIONS)', 'ResultPage::ResetRequired(', 'f.pair()'))

    # This fixture proves refusal of an entire mixed page, not a successful reread.
    restricted = rows['WorkforceUserInfoChanged']
    require(restricted['recipient'] == 'restricted-reject' and 'WorkforceUserInfoChanged(_)=>returnErr(invalid()),' in project,
            'review workforce refusal')
    rejection = test_anchor(sdk, CONFIGURATION + 'workforce_user_info_changed_blocks_mixed_page_without_delivery_or_progress',
                            'f.wait(b"cut", 0, Status::Failed).await', 'assert!(!reads.iter().any(|m| m.ends_with("/GetUserInfo")))',
                            'polls.iter().all(|p| p == b"cut")', calls=('let restricted = Change::WorkforceUserInfoChanged(',
                            'let hint = Change::ConfigurationChanged(', 'f.send(batch(vec![hint, restricted]), true, false)',
                            'assert!(f.held.is_empty())', 'assert_eq!(f.row(), old)'))
    restricted.update(tag=55, evidence='test-only', test=rejection)
    restricted['replay_test'] = test_anchor(sdk, CONFIGURATION + 'workforce_refusal_survives_held_poll_stop_and_replay_without_reauthorization',
        'assert_eq!(&*req.after_checkpoint, b"cut")', 'f.wait(b"cut", 0, Status::Failed)',
        'assert!(!reads.iter().any(|m| m.ends_with("/GetUserInfo")))', 'assert!(!reads.iter().any(|m| m.ends_with("/GetHistory")))',
        'assert!(!db.stream_state("user:42", target).unwrap().valid)', 'db.load_journal("user:42", target).unwrap(), Some(31)',
        calls=('Change::WorkforceUserInfoChanged(', 'Change::ConversationAccessChanged(', 'timeout(WAIT, f.client.stop())',
               'for replay in 0..2', 'Fixture::open(path, false, true)', 'held.send(wire.clone()).unwrap()',
               'assert!(!hints.has_changed().unwrap())'))
    for name, fixture in [('ConfigurationChanged', 'configuration_changed_denial_of_either_reader_preserves_pending_pair'),
                          ('ReconciliationRequired', 'reconciliation_required_denial_of_either_reader_preserves_all_demands')]:
        rows[name]['denial_test'] = test_anchor(sdk, CONFIGURATION + fixture,
            'resumed.wait(b"next", 2, Status::Failed).await', 'resumed.wait(b"next", 0, Status::CaughtUp).await',
            helper='denied_pair', calls=('f.send(batch(vec![change]), true, false).await;',
            'h::GET_CONFIG => (service_reply, app_reply, app())', 'h::GET_APP_CONFIG => (app_reply, service_reply, service(401))',
            'own_dialog_tests::deny(refused.0);', 'while !f.client.session_state.denied()', 'let _ = late.send(bytes);',
            'assert!(!f.client.session_state.active_on(&generation))', 'assert_eq!(f.row(), old)',
            'Fixture::start(path, true).await', 'assert_eq!(flags, (broad, broad))', 'assert!(summary.fresh)'))


def recipient_build(sdk, source):
    # Check enclosing modules and helpers too: a dispatch token alone can be in a test-only impl.
    root = compact(flow_source(source))
    modules = ('benefits', 'bots', 'calls', 'channel', 'configuration', 'daily_tray', 'engagement', 'ledger', 'messages', 'participants',
               'publications', 'representations', 'rooms', 'settlement', 'stickers', 'threads', 'unread', 'visual_jobs')
    for name in modules:
        require(f'#[path="updates/{name}.rs"]mod{name};' in root, f'missing recipient module: {name}')
    root = root.replace('#[cfg(test)]pub(crate)usebenefits_tests::empty_inventory_reply;', '', 1)
    root = root.replace('#[cfg(test)]pub(crate)useconfiguration_tests::empty_foreground_reply;', '', 1)
    children = {'calls': '#[path="calls_validation.rs"]modvalidation;usevalidation::*;#[path="calls/groups.rs"]modgroups;#[path="calls/lists.rs"]modlists;'
                         '#[path="calls/pages.rs"]modpages;',
                'rooms': '#[path="rooms/private.rs"]modprivate;',
                'representations': '#[path="representations/pins.rs"]modpins;',
                'settlement': '#[path="settlement/recovery.rs"]modrecovery;',
                'settlement/recovery': '#[path="schedules.rs"]modschedules;'}
    children['threads'] = '#[path="threads/scan.rs"]modscan;#[path="threads/seal.rs"]modseal;'
    children['threads/scan'] = '#[path="unread.rs"]modunread;'
    for name in ('updates', *modules, 'bots/local', 'calls_validation', 'calls/groups', 'calls/lists', 'calls/pages', 'rooms/private', 'representations/pins', 'settlement/recovery', 'settlement/schedules',
                 'threads/scan', 'threads/seal', 'threads/unread'):
        code = root if name == 'updates' else compact(flow_source((sdk / f'src/updates/{name}.rs').read_text()))
        if name == 'bots':
            # Only the private observation module has a lint exemption. Its stamp is used by the normal writer.
            code = code.replace('#[path="bots/local.rs"]#[cfg_attr(not(test),allow(dead_code,'
                                'reason="privatehostobservation,notanactivatedSDKread"))]pub(super)modlocal;',
                                '#[path="bots/local.rs"]pub(super)modlocal;', 1)
            require('#[path="bots/local.rs"]pub(super)modlocal;uselocal::Stamp;' in code, 'missing private bot observation')
            code = code.replace('#[cfg(test)]#[path="bots/display_tests.rs"]moddisplay_tests;', '', 1)
        if name in ('threads/scan', 'threads/unread'):
            private = ('pub(super)structScan{' if name == 'threads/scan' else 'pub(insuper::super)structUnread{')
            require(private in code, f'review thread reducer visibility: {name}')
            methods = ('new discover done resumable batch estimate exact' if name == 'threads/scan' else 'ready fetch')
            for method in methods.split():
                code = code.replace(('pubasyncfn' if method == 'fetch' else 'pubfn') + method + '(', '', 1)
        require('pubasyncfn' not in code and 'pubfn' not in code, f'review public recipient path: {name}')
        require('dead_code' not in code, f'review unused recipient logic: {name}')
        if name in children:
            require(children[name] in code, f'missing recipient submodule: {name}')
        code = re.sub(r'#\[cfg\(test\)\]#\[path="(?:updates/)?\w+_tests\.rs"\]mod\w+;', '', code)
        code = code.replace('#[cfg(test)]modtests{', '')
        if name == 'benefits':
            code = code.replace('#[cfg(test)]typeObservation=', '').replace('#[cfg(test)]pub(super)asyncfnobservation(', '')
        elif name == 'calls/groups':
            code = code.replace('#[cfg(test)]#[tokio::test]asyncfnroom_schedule_and_private_inbox_validate_complete_encrypted_pages()', '', 1)
        elif name == 'calls':
            guard = ('#[cfg(test)]if*trust!=crate::session_review_tests::support::trust(){returnErr(invalid());}'
                     '#[cfg(not(test))]if!client.committed_sync_enabled(){returnErr(invalid());}')
            require(guard in code, 'review recipient call authority')
            code = code.replace(guard, '', 1)
            code = code.replace('#[cfg(test)]pub(super)asyncfnlocal(client:&Client,scope:Scope,resource:Resource,)', '', 1)
        elif name == 'rooms':
            code = code.replace('#[cfg(test)]pub(super)asyncfnlocal(client:&Client,pass:&Pass,room:i64,scope:Scope,)', '', 1)
        elif name == 'publications':
            code = code.replace('#[cfg(test)]asyncfnpublication_revision(&self,pass:&Pass,scope:Scope,last:Option<i64>,)', '', 1)
        elif name == 'configuration':
            code = code.replace('#[cfg(test)]#[tokio::test]', '')
            code = code.replace('#[cfg(test)]{letpause=client.cache_write_pause.lock().unwrap().take();'
                                'ifletSome(pause)=pause{pause.wait();}}', '')
            code = code.replace('#[cfg(test)]pub(super)asyncfnfinish_recipient_scan(', '')
        require(not re.search(r'cfg(?:!|_attr)?\([^\]]*?\btest\b', code), f'test-gated recipient logic: {name}')


def recipient_admission(sdk):
    client = flow_source((sdk / 'src/client.rs').read_text())
    cloud = flow_source((sdk / 'src/cloud.rs').read_text()).partition('#[cfg(test)]\nmod tests {')[0]
    policy = flow_source((sdk / 'src/cloud/admission.rs').read_text()).partition('#[cfg(test)]\nmod tests {')[0]
    native, supervisor, authority = map(compact, (client, cloud, policy))
    require('#[cfg(not(target_arch="wasm32"))]#[path="cloud.rs"]pub(super)modcloud;' in native
            and '#[path="updates.rs"]modupdates;' in supervisor
            and '#[path="cloud/admission.rs"]modadmission;' in supervisor, 'review native recipient modules')
    require(native.count('foreground_sync:Default::default(),') == 2 and native.count('pass_admission:None,') == 2
            and native.count('pass_database:None,') == 2 and native.count('discovery_owner:Default::default(),') == 2
            and 'discovery_owner:Arc<tokio::sync::Mutex<Option<cloud::DiscoveryOwner>>>' in native
            and '#[cfg(not(target_arch="wasm32"))]foreground_sync:tokio::sync::watch::Sender<cloud::Mode>,' in native,
            'review default foreground authority')
    require('pub(super)enumMode{#[default]Off,Scan,Deployment(Arc<Capability>),'
            '#[cfg(test)]Committed,#[cfg(test)]Incremental,}' in supervisor
            and '#[cfg(test)]pub(crate)asyncfnstart_committed_sync(&self)->Result<(),TinkleError>{'
            'self.start_cloud(Mode::Committed).await}' in supervisor
            and 'pubasyncfnstart_foreground_sync(&self)->Result<(),TinkleError>{self.start_cloud(Mode::foreground(None)).await}'
            in supervisor and supervisor.count('.start_cloud(') == 2
            and re.findall(r'\bpub (?:async )?fn (\w+)', cloud) == ['start_foreground_sync', 'foreground_sync_enabled']
            and re.search(r'^    async fn start_cloud\(&self, mode: Mode\)', cloud, re.M),
            'review committed sync admission')
    require('pub(incrate::client)structCapability{' in authority
            and authority.count('Capability{') == 3
            and '#[cfg(test)]pub(super)fnprotected_fixture(' in authority
            and not re.search(r'\bpub (?:async )?(?:fn|struct|enum|use)\b', policy),
            'review private recipient authority')
    require(supervisor.count('#[cfg(') == 6 and authority.count('#[cfg(') == 7,
            'review recipient admission build gates')
    check_function(policy, 'protected_fixture', 'Self::foreground(Some(Capability{', 'account:profile.account_digest(),'
                   'database:database.unwrap_or_else(||profile.db.authored_cache_identity().unwrap()),',
                   'continuity:iffresh{Continuity::Fresh}else{Continuity::Existing}', sync=True)
    check_function(policy, 'foreground', 'grant.map_or(Self::Scan,|grant|Self::Deployment(Arc::new(grant)))', sync=True)
    check_function(policy, 'covers', 'self.version==1&&!view.database.is_empty()&&self.recipient_policy==1&&self.billing_partition==p::PaymentEnvironment::Lab'
                   '&&matches!(self.incremental_policy,None|Some(1))'
                   '&&Instant::now()<self.expires&&self.view==*view', sync=True)
    check_function(policy, 'recipient_billing_admitted', '#[cfg(test)]if!matches!(*self.foreground_sync.borrow(),Mode::Deployment(_)){'
                   'returnself.cloud_namespace==crate::session_review_tests::support::trust().outbox_namespace();}'
                   'self.committed_sync_enabled()&&matches!(&*self.foreground_sync.borrow(),'
                   'Mode::Deployment(grant)ifgrant.billing_partition==p::PaymentEnvironment::Lab)', sync=True)
    check_function(policy, 'current', '!profile.revoked.is_cancelled()&&client.sqlite.as_ref().is_some_and(|db|Arc::ptr_eq(db,&profile.db))'
                   '&&client.check_owner_read(Some(profile.owner)).is_ok()&&self.covers(&View{deployment:client.cloud_namespace.clone(),'
                   'account:profile.account_digest(),database:database.to_owned(),owner:profile.owner,cache,})', sync=True)
    check_function(policy, 'matches_pass', 'grant.view.cache==pass.incarnation&&pass.principal==format!("user:{}",grant.view.owner)'
                   '&&grant.current(client,database)', sync=True)
    check_function(policy, 'still_authorized', 'Mode::Deployment(grant)=>self.database.as_deref().is_some_and(|database|grant.current(caller,database)),'
                   'Mode::Off=>false,_=>true,};valid&&!admission_changed(&self.original)', sync=True)
    check_function(policy, 'committed_sync_enabled', 'ifself.pass_admission.is_some(){returnself.recipient_call_admitted();}',
                   'Mode::Off|Mode::Scan=>false,Mode::Deployment(_)=>{',
                   'if!self.call_generation.as_ref().is_some_and(|g|Arc::ptr_eq(g,&live.generation)){returnNone;}'
                   'letproof=live.sync_mgr.cloud_admission.lock().ok()?;proof.clone()})else{returnfalse;};proof.still_authorized(self)}'
                   '#[cfg(test)]Mode::Committed|Mode::Incremental=>true,', sync=True)
    check_function(policy, 'recipient_call_admitted', '#[cfg(test)]ifself.pass_admission.is_none(){returnmatches!('
                   '*self.foreground_sync.borrow(),Mode::Off|Mode::Committed|Mode::Incremental);}'
                   'letSome(original)=&self.pass_admissionelse{returnfalse;};letmode=original.borrow().clone();'
                   'letpermitted=matchmode{Mode::Deployment(grant)=>{matches!(&*self.foreground_sync.borrow(),'
                   'Mode::Deployment(active)ifArc::ptr_eq(active,&grant))&&self.pass_database.as_deref()'
                   '.is_some_and(|database|grant.current(self,database))}Mode::Off|Mode::Scan=>false,'
                   '#[cfg(test)]Mode::Committed|Mode::Incremental=>true,};permitted&&!admission_changed(original)', sync=True)
    check_function(policy, 'claim_progress', 'ifhas_history{self.continuity==Continuity::Existing||self.fresh_claim.get().is_some()}'
                   'else{self.continuity==Continuity::Fresh&&self.fresh_claim.set(()).is_ok()}', sync=True)
    check_function(policy, 'recipient_progress_allowed', 'if!self.recipient_call_admitted(){returnfalse;}matchmode{'
                   'Mode::Deployment(grant)=>grant.claim_progress(has_history),#[cfg(test)]Mode::Off|Mode::Committed|Mode::Incremental=>true,_=>false,}', sync=True)
    check_function(policy, 'refuse_recipient_progress', 'letSome(original)=&self.pass_admissionelse{return;};'
                   'letMode::Deployment(grant)=original.borrow().clone()else{return;};self.foreground_sync.send_if_modified(|current|{'
                   'iforiginal.has_changed().unwrap_or(true)||!matches!(current,Mode::Deployment(active)ifArc::ptr_eq(active,&grant))'
                   '{returnfalse;}*current=Mode::Scan;true})', sync=True)
    check_function(policy, 'incremental', 'Self::Deployment(grant)=>grant.incremental_policy==Some(1),'
                   '#[cfg(test)]Self::Incremental=>true,_=>false,', sync=True)
    check_function(policy, 'incremental_sync_enabled', 'self.committed_sync_enabled()&&self.foreground_sync.borrow().incremental()', sync=True)
    check_function(policy, 'admission_changed', 'letexpired=matches!(&*admission.borrow(),Mode::Deployment(g)ifInstant::now()>=g.expires);'
                   'expired||admission.has_changed().unwrap_or(true)', sync=True)
    check_function(policy, 'wait_for_withdrawal', 'Mode::Deployment(grant)=>Some(grant.expires)',
                   '_=admission.changed()=>{},_=tokio::time::sleep_until(deadline)=>{}')
    check_function(client, 'call_raw_cancellable', 'self.call_initialized(method,payload,timeout_ms,token).await',
                   forbidden=('GET_UPDATE_STATE', 'LIST_UPDATES', '.update_rpc('))
    check_function(client, 'call_initialized', 'self.call_initialized_tracked(method,payload,timeout_ms,token,None).await')
    check_function(client, 'call_initialized_tracked', 'ifmethod.starts_with("/tinkle.v1.UpdatesService/")'
                   '||tinkle_sdk_schema::methods::is_retired(method)||tinkle_sdk_schema::methods::route(method)'
                   '==Some(tinkle_sdk_schema::methods::Route::Unavailable){returnErr(TinkleError::Configuration(',
                   forbidden=('#[cfg(test)]', '.update_rpc('))
    check_function(client, 'check_call_admission_progress', 'self.check_provisioning_context()?;#[cfg(not(target_arch="wasm32"))]'
                   'ifmatches!(method,tinkle_sdk_schema::methods::updatesservice::GET_UPDATE_STATE'
                   '|tinkle_sdk_schema::methods::updatesservice::LIST_UPDATES)&&!self.recipient_call_admitted()'
                   '{returnErr(TinkleError::Configuration(', '#[cfg(not(target_arch="wasm32"))]'
                   'ifself.pass_admission.as_ref().is_some_and(cloud::admission_changed)'
                   '{returnErr(TinkleError::Sync(', sync=True)
    check_function(client, 'call_initialized_inner', 'None=>initialized.lock().await,};self.check_call_admission_progress(method,progress)?;')
    owner_operation(sdk, 'updates::update_rpc', 'letadmission=self.recipient_admission();ifadmission_changed(&admission)'
                    '||matches!(path,GET_UPDATE_STATE|LIST_UPDATES)&&!self.recipient_call_admitted(){returnErr(invalid());}'
                    'letprogress=CallProgress{expected_owner:Some(self.check_owner_read(None)?),..Default::default()};'
                    'letbudget=self.call_budget(5000)?;letwire=self.call_initialized_with_budget(path,Zeroizing::new(req.encode_to_vec()),'
                    '&budget,&CancelToken::new(),Some(&progress),None,).await?;self.check_call_admission_progress(path,Some(&progress))?;'
                    'ifadmission_changed(&admission){returnErr(invalid());}')
    check_function(cloud, 'start_cloud', 'ifmatches!(*self.foreground_sync.borrow(),Mode::Off|Mode::Scan){ifmode.requires_fresh_scan(){',
                   'self.foreground_sync.send_if_modified(|current|{if*current==mode{returnfalse;}*current=mode;true})')
    check_function(cloud, 'recipient_admission', 'ifletSome(original)=&self.pass_admission{returnoriginal.clone();}', sync=True)
    check_function(cloud, 'check_cloud_generation', 'ifself.pass_admission.as_ref().is_some_and(admission_changed)'
                   '||self.is_locally_suspended()||!self.call_generation.as_ref().is_some_and(|g|self.session_state.active_on(g))', sync=True)
    check_function(cloud, 'cloud_pass', 'self.retire_withdrawn_discovery().await?;letmutadmission=self.recipient_admission();',
                   'letneeds_identity=matches!(mode,Mode::Deployment(_));', 'needs_identity.then(||db.authored_cache_identity().ok()).flatten()',
                   'caller.pass_admission=Some(admission.clone());if!mode.matches_pass(self,&pass,database.as_deref().unwrap_or_default()){'
                   'caller.refuse_recipient_progress();admission=self.foreground_sync.subscribe();if*admission.borrow()!=Mode::Scan{returnOk(());}'
                   'database=None;caller.pass_admission=Some(admission.clone());}caller.pass_database=database.clone();',
                   'Some(ScanAdmission{original:admission.clone(),database,});',
                   '_=generation.closed.cancelled()=>Ok(()),result=Box::pin(caller.run_cloud_pass(mgr,pass,hint))=>result,};'
                   'ifadmission_changed(&admission){publish(mgr,Status::CatchingUp,hint);self.retire_withdrawn_discovery().await?;returnOk(());}')
    check_function(cloud, 'supervise_cloud', 'ifself.retire_withdrawn_discovery().await.is_err(){sleep(RETRY).await;continue;}')
    check_function(cloud, 'retire_withdrawn_discovery', 'letmutslot=self.discovery_owner.lock().await;',
                   'if!admission_changed(&owner.admission){returnOk(());}', 'ifowner.retiring.is_none(){',
                   'letguard=self.checkpoint_save.clone().lock_owned().await;', 'owner.retiring=Some(tokio::task::spawn_blocking(move||{'
                   'let_guard=guard;pass.retire_incremental(&db,&deployment)}));}letresult=owner.retiring.as_mut().ok_or_else(failed)?.await;'
                   'owner.retiring=None;matchresult{Ok(Ok(())|Err(StorageError::CacheScopeChanged))=>{*slot=None;Ok(())}_=>Err(failed()),}')
    check_function(client, 'stop', 'let_=self.retire_withdrawn_discovery().await;')
    check_function(client, 'start', 'let_=task_client.retire_withdrawn_discovery().await;')
    manager = (sdk / 'src/sync.rs').read_text()
    require('#[cfg(not(target_arch="wasm32"))]pub(crate)covered_hints:std::sync::Mutex<Option<(u64,u64)>>,'
            in compact(flow_source(manager)), 'review per-manager hint evidence')
    check_function(manager, 'with_calls', 'cloud_admission:Default::default(),#[cfg(not(target_arch="wasm32"))]'
                   'covered_hints:Default::default(),', sync=True)
    owner_operation(sdk, 'updates::arm_rediscovery', 'letpos=self.position(pass).await?;ifpos.pending()!=Pending::Build{'
                    'letcaller=self.background_clone();self.cloud_db(move|db|{pos.begin_rediscovery(db,||{'
                    'caller.incremental_sync_enabled()&&caller.check_cloud_generation().is_ok()})}).await?;}Ok(())')
    check_function((sdk.parent / 'tinkle-sdk-storage/src/updates.rs').read_text(), 'begin_rediscovery',
                   'letsource=self.discovery_source.as_deref().ok_or(StorageError::CacheScopeChanged)?;'
                   'if!self.retain_discovery||self.checkpoint().is_none(){returnErr(StorageError::CacheScopeChanged);}',
                   'self.check_owner(&tx)?;self.bind_discovery(&tx,source)?;if!current(){returnErr(StorageError::CacheScopeChanged);}tx.commit()?;', sync=True)
    check_function(cloud, 'run_cloud_pass', 'letcommitted=self.committed_sync_enabled();',
                   'letincremental=ifcommitted&&admission.borrow().incremental(){',
                   'letinstallation=self.recipient_deployment().await?;', 'letoriginal=admission.clone();'
                   'letmutslot=self.discovery_owner.clone().lock_owned().await;', 'ifslot.as_ref().is_some_and(|old|admission_changed(&old.admission))'
                   '{returnErr(StorageError::CacheScopeChanged);}', 'letauthorized=||{caller.check_cloud_generation().is_ok()'
                   '&&caller.incremental_sync_enabled()&&socket.dialogs.revision()==hint.1&&manager.cloud_hints.load(Ordering::SeqCst)==hint.0};'
                   'letcovered=*manager.covered_hints.lock().map_err(|_|StorageError::CacheScopeChanged)?;'
                   'letreuse=ifhint!=(0,0)&&covered!=Some(hint){false}else{letattempt=ifletSome(database_id)=caller.pass_database.as_deref(){',
                   'letaccount_digest=profile.account_digest();q.begin_protected_incremental(db,&installation,&caller.cloud_namespace,'
                   '&account_digest,database_id,authorized,)}else{#[cfg(not(test))]returnErr(StorageError::CacheScopeChanged);'
                   '#[cfg(test)]q.begin_incremental(db,&installation,&caller.cloud_namespace,authorized)};',
                   'if!reuse{ifadmission_changed(&original){returnErr(StorageError::CacheScopeChanged);}q.begin(db)?;}'
                   '*slot=Some(DiscoveryOwner{pass:q,deployment:installation,admission:original,retiring:None,});Ok(reuse)',
                   'else{letq=pass.clone();self.cloud_db(move|db|q.begin(db)).await?;false};',
                   'ifadmission_changed(&admission)||committed!=self.committed_sync_enabled(){returnOk(());}',
                   'letmutrecipient_after=ifcommitted{self.begin_updates(&pass,mgr).await?}else{None};'
                   'if!incremental&&self.incremental_sync_enabled(){self.arm_rediscovery(&pass).await?;}',
                   'ifreported==Status::CaughtUp&&self.incremental_sync_enabled(){*mgr.covered_hints.lock()'
                   '.map_err(|_|TinkleError::Sync("scanevidenceunavailable".into()))?=Some(hint);}publish(mgr,reported,hint);',
                   'letmutdiscovery=(!incremental).then(DialogScan::default);',
                   'ifadmission_changed(&admission){returnOk(());}ifcommitted&&recipient_after.is_none(){',
                   '_=admission::wait_for_withdrawal(admission.clone())=>returnOk(())')
    fixture = 'src/cloud/admission.rs::'
    test_anchor(sdk, fixture + 'missing_progress_requires_one_explicit_fresh_view', calls=(
        'assert!(!grant.claim_progress(false)); assert!(grant.claim_progress(true)); grant.continuity = Continuity::Fresh;',
        'assert!(!grant.claim_progress(true)); assert!(grant.claim_progress(false)); assert!(!grant.claim_progress(false))'))
    test_anchor(sdk, fixture + 'refusal_cannot_withdraw_reissued_or_replaced_authority', calls=(
        'for method in [GET_UPDATE_STATE, LIST_UPDATES]', 'assert!(client.check_call_admission_progress(method, None).is_err())',
        'for next in [grant.clone(), Arc::new((*grant).clone())]', 'client.refuse_recipient_progress()',
        'Mode::Deployment(active) if Arc::ptr_eq(active, &next)', 'assert!(!client.recipient_call_admitted())'))
    test_anchor(sdk, 'src/cloud.rs::reissue_hides_held_poll_and_disconnect_retires_only_discovery',
                'Some(b"settled".as_slice())', calls=('caller.cloud_pass(', 'assert!(eligible())',
                'c.foreground_sync.send_replace(Mode::Scan); c.foreground_sync.send_replace(Mode::Incremental)',
                'assert_eq!(observer.next().await.unwrap(), Some(Status::CatchingUp))', 'c.suspend().await', 'assert!(!eligible())'))
    test_anchor(sdk, 'src/cloud.rs::reissued_committed_admission_cannot_install_a_held_cut', calls=(
        'assert_eq!(r.method, GET_UPDATE_STATE)', 'control.send_replace(Mode::Scan); control.send_replace(Mode::Committed)',
        'caller.cloud_pass(', 'assert!(next.position(&db, &scope).unwrap().checkpoint().is_none())'))
    test_anchor(sdk, fixture + 'recipient_coverage_does_not_authorize_incremental_discovery',
                calls=('Mode::foreground(None), Mode::Scan', 'Mode::foreground(Some(grant.clone())).requires_fresh_scan()'))
    test_anchor(sdk, fixture + 'expired_grant_or_reissue_cannot_authorize_held_work',
                calls=('tx.send_replace(Mode::Scan); tx.send_replace(mode); assert!(admission_changed(&held))',
                       'grant.expires = Instant::now()', 'assert!(admission_changed(&tx.subscribe()))'))
    test_anchor(sdk, fixture + 'incompatible_deployment_scans_without_recipient_probe',
                calls=('assert_eq!(r.method, GET_DIALOGS)', 'assert!(matches!(*control.borrow(), Mode::Scan))',
                       'caller.cloud_pass(&manager,'))


def protected_progress(sdk, source):
    owner_operation(sdk, 'updates/configuration_tests::authorized', 'Self::with_plan(path,expiry,grant,Plan{hold,hold_poll,..Default::default()}')
    owner_operation(sdk, 'updates/configuration_tests::with_plan', 'client.bind_enrollment_store(store.clone()).await.unwrap();',
                    'letordinary=plan.ordinary;', 'assert!(!client.committed_sync_enabled());ifordinary{'
                    'assert!(grant.is_none());client.start_foreground_sync().await.unwrap();}elseifletSome((fresh,database))=grant{'
                    'client.start_cloud(Mode::protected_fixture(&client,fresh,database)).await.unwrap();}'
                    'else{client.start_committed_sync().await.unwrap();}')
    test_anchor(sdk, 'src/updates/configuration_tests.rs::protected_deployment_reopens_the_original_build_but_never_adopts_lost_progress',
                'original.wait(b"cut", 1, Status::Failed)', 'reopen.wait(b"cut", 0, Status::CaughtUp)',
                'covered.wait(b"cut", 0, Status::CaughtUp)', 'assert_eq!(fallback.progress(), (b"cut".to_vec(), 0, false))',
                calls=('Fixture::authorized(', 'assert!(original.plan.lock().unwrap().polls.is_empty())',
                       'assert_eq!(reopen.plan.lock().unwrap().cuts, 0)', 'assert!(!covered.plan.lock().unwrap().polls.is_empty())',
                       'assert!(!covered .plan .lock() .unwrap() .reads .iter() .any(|m| m == GET_DIALOGS))',
                       'assert_eq!(plan.cuts, 0)', 'assert!(plan.polls.is_empty() && plan.reads.iter().any(|m| m == GET_DIALOGS))'))
    check_function(source, 'recipient_deployment', 'letTrustSource::Returning{enrollment,..}=&*sourceelse{returnErr(invalid());};'
                   'let(handle,epoch)=enrollment.binding();', 'hash.update(self.cloud_namespace.as_bytes());'
                   'hash.update(handle);hash.update(epoch.to_be_bytes());')
    check_function(source, 'position', 'letnamespace=self.recipient_deployment().await?;letpos=ifletSome(database)=self.pass_database.clone(){'
                   'letaccount=self.call_generation.as_ref().and_then(|g|g.profile.get()).ok_or_else(invalid)?.account_digest();'
                   'self.cloud_db(move|db|q.protected_position(db,&namespace,&account,&database)).await'
                   '.inspect_err(|_|self.refuse_recipient_progress())?}')
    check_function(source, 'begin_updates', 'letpos=self.position(pass).await?;letexisting=pos.pending()==Pending::Build||pos.checkpoint().is_some();'
                   'if!self.recipient_progress_allowed(existing){self.refuse_recipient_progress();returnErr(invalid());}')
    storage = sdk.parent / 'tinkle-sdk-storage/src'
    cloud = (storage / 'cloud.rs').read_text()
    updates = (storage / 'updates.rs').read_text()
    account = (storage / 'updates/account.rs').read_text()
    check_function(cloud, 'begin_protected_incremental', 'self.claim_incremental(db,deployment,source,Some(updates::Installation{'
                   'account:account.into(),database:database.into(),}),authorized,)', sync=True)
    check_function(cloud, 'claim_incremental', 'ifletSome(view)=installation{view.check(&tx,self,deployment,true)?;}',
                   'cloud_config::check_repairs(&tx,p,deployment,source)?;',
                   '||!authorized(){returnErr(StorageError::CacheScopeChanged);}tx.commit()?;', sync=True)
    check_function(cloud, 'retire_incremental', 'self.check(&tx)?;tx.execute("DELETEFROMrecipient_discovery_v1'
                   'WHEREprincipal=?ANDdeployment=?ANDarmed_passISNULL",params![self.principal,deployment],)?;tx.commit()?;', sync=True)
    check_function(updates, 'protected_position', 'self.capture_position(db,deployment,Some(Installation{account:account.into(),'
                   'database:database.into(),}),)', sync=True)
    check_function(updates, 'capture_position', 'ifletSome(view)=&installation{view.check(&tx,self,deployment,row.is_some())?;}', sync=True)
    check_function(updates, 'check_owner', 'ifletSome(view)=&self.installation{view.check(tx,&self.pass,&self.deployment,self.revision!=0)?;}', sync=True)
    check_function(updates, 'commit', 'ifletSome(view)=&self.installation{ifself.revision==0{view.bind_cut(&tx,self)?;}}', sync=True)
    check_function(account, 'check', 'Storage::authored_database_id(tx)?!=self.database||Storage::cache_incarnation(tx,p)?!=pass.incarnation',
                   'ifexisting&&!tx.query_row("SELECTEXISTS(SELECT1FROMrecipient_installations_v1iJOINrecipient_account_scope_v1a'
                   'USING(principal,deployment)WHEREprincipal=?ANDdeployment=?ANDi.account=?ANDa.scope=i.accountANDi.database_id=?ANDi.cache=?)"',
                   'params![p,deployment,self.account,self.database,i64::try_from(pass.incarnation)', sync=True)
    check_function(account, 'bind_cut', '"INSERTINTOrecipient_installations_v1VALUES(?,?,?,?,?)"',
                   'self.check(tx,&pos.pass,&pos.deployment,true)', sync=True)
    require('#[cfg(test)]modtests{usesuper::*;modincremental;' in compact(flow_source(cloud)), 'missing incremental storage tests')
    test_anchor(sdk, '../tinkle-sdk-storage/src/cloud/tests/incremental.rs::discovery_cannot_adopt_an_unbound_or_replaced_installation',
                'assert!(claim("profile", &database).is_err())', 'assert!(claim("other", &database).is_err())',
                'assert!(claim("profile", "different").is_err())', 'claim("profile", &database).unwrap()', 'Some(b"done".as_slice())',
                calls=('pass(2).begin_protected_incremental(', 'pass(2) .protected_position('))
    test_anchor(sdk, '../tinkle-sdk-storage/src/updates/account_tests.rs::protected_cut_reopens_only_for_its_original_store_and_database',
                'assert!(commit("profile", false).is_err())', 'commit("profile", true).unwrap()', 'drop(db); let db = open()',
                'assert!(lost .protected_position(&other, "installation", "profile", &database) .is_err())',
                calls=('assert!(held.pending() == Pending::Build && held.checkpoint().is_none())', 'assert!(read().is_err())'))


def recipient_policy_evidence(sdk, rows, source):
    """Compare the normal schema match and consumer's tag oracle to the audited page handlers."""
    schema = sdk.parent / 'tinkle-sdk-schema/src'
    root = compact(flow_source((schema / 'lib.rs').read_text()))
    sync = compact(flow_source((schema / 'sync.rs').read_text()))
    require('modrpc_catalog;pubmodsync;' in root and
            'usethiserror::Error;modrecipient;modselectors;pubuserecipient::{recipient_policy,RecipientPolicy};' in sync,
            'missing normal recipient policy export')
    code = compact(RUST_TOKENS.sub(' ', (schema / 'sync/recipient.rs').read_text()))
    match = re.fullmatch(r'usecrate::proto::update::Change;#\[derive\([\w,]+\)\]pubenumRecipientPolicy\{'
                         r'Project,Reread,Receipt,Withdraw,Quarantine,LiveOnly,Restricted,\}'
                         r'pubfnrecipient_policy\(change:&Change\)->RecipientPolicy\{useChange::\*;useRecipientPolicy::\*;'
                         r'matchchange\{(.+),\}\}', code)
    require(match, 'review normal recipient classifier')
    policies = {'project': 'Project', 'reread': 'Reread', 'receipt': 'Receipt', 'withdrawal': 'Withdraw',
                'quarantine': 'Quarantine', 'ephemeral-reject': 'LiveOnly', 'restricted-reject': 'Restricted'}
    classified = {}
    for arm in match[1].split(','):
        variants, _, policy = arm.partition('=>')
        for variant in variants.split('|'):
            name = variant.removesuffix('(_)')
            require(variant == name + '(_)' and name not in classified, f'duplicate or invalid policy selector: {variant}')
            classified[name] = policy
    require(classified == {name: policies[row['recipient']] for name, row in rows.items()},
            'recipient policy diverges from page handlers')

    example = (sdk / 'examples/recipient-policy.rs').read_text()
    consumer = compact(RUST_TOKENS.sub(' ', example))
    require('#[cfg' not in consumer and 'sync::{recipient_policy,RecipientPolicy::*}' in consumer
            and consumer.count('fnmain(') == 1, 'review normal policy consumer')
    check_function(example, 'main', 'asyncfnmain(){fortagin1..=78{letmutbytes=Vec::new();'
                   'prost::encoding::encode_key(tag,prost::encoding::WireType::LengthDelimited,&mutbytes);bytes.push(0);'
                   'letchange=Update::decode(bytes.as_slice()).unwrap().change.unwrap();letexpected=matchtag{',
                   '_=>Reread,};assert_eq!(recipient_policy(&change),expected,"updatetag{tag}");}letclient=Client::new(',
                   'for(path,bytes)in[(GET_UPDATE_STATE,Vec::new()),(LIST_UPDATES,request.encode_to_vec()),]{'
                   'assert!(matches!(client.call_raw(path,bytes.clone(),1000).await,Err(TinkleError::Configuration(_))));'
                   'assert!(matches!(client.call_raw_cancellable(path,bytes,1000,&CancelToken::new()).await,'
                   'Err(TinkleError::Configuration(_))));}assert!(!client.foreground_sync_enabled());')
    oracle = consumer.partition('letexpected=matchtag{')[2].partition('_=>Reread,};')[0]
    expected = {}
    for arm in oracle.removesuffix(',').split(','):
        pattern, _, policy = arm.partition('=>')
        for selector in pattern.split('|'):
            first, _, last = selector.partition('..=')
            start, end = int(first), int(last or first)
            require(1 <= start <= end <= 78, f'invalid consumer tag: {selector}')
            for tag in range(start, end + 1):
                require(tag not in expected, f'duplicate consumer tag: {tag}')
                expected[tag] = policy
    require(expected == {row['tag']: classified[name] for name, row in rows.items() if classified[name] != 'Reread'},
            'consumer tag policy diverges from schema')
    check_function(source, 'account_withdrawal', 'usetinkle_sdk_schema::sync::{recipient_policy,RecipientPolicy};',
                   'forentryinentries{letSome(change)=&entry.changeelse{valid=false;continue;};'
                   'ifmatches!(recipient_policy(change),RecipientPolicy::LiveOnly|RecipientPolicy::Restricted)'
                   '||!valid_account_change(change,Some(owner)){valid=false;continue;}'
                   'ifprobe.project(change.clone(),"recipient-policy-probe").is_err(){valid=false;}matchchange{',
                   '}(work,valid)}', sync=True)
    check_function(source, 'update_step', 'let(mutwork,valid)=account_withdrawal(owner,&batch.updates);',
                   '((!work.is_empty()).then_some(work),blocked||!valid)', 'ifblocked||batch.updates.iter().any(requires_independent_withdrawal){')


def normal_worker_evidence(sdk, rows, gateway):
    """Check the loopback paths separately from the two isolated reducer probes."""
    fixtures = sdk.parent.parent / 'scripts/fixtures'
    families = {
        # Batch, selector, peer handler and independent observation.
        'sender': ('receipts', 'Change::SendStatusChanged(', 'GET_SCHEDULED_MESSAGES=>',
                   'assert_eq!((state,revision),(S::Acceptedasi64,2));'),
        'room': ('rooms', 'Change::ChatMemberPermissionsChanged(', 'channels::GET_JOIN_REQUESTS=>',
                 'assert!(row.proto==current(id).encode_to_vec());'),
        'catalog': ('catalog', '[36,37,38,39,40,47]', 's::GET_STICKER_ASSETS=>assets(bytes)',
                    'assert!(matches!(pins,Ok(2)));'),
        'private': ('private', '(48..=51).chain(74..=78)', 'bots::CAN_MESSAGE_ME=>',
                    'assert_eq!(counts,(5,5,3,1));'),
        'call': ('calls', 'changes.extend((61..=65).map(fixture_change));', 'calls::LIST_GROUP_CALL_PARTICIPANTS=>',
                 'client.local_call_lists().await.unwrap()'),
        'visual': ('visual', 'Change::AssetChangeChanged(', 's::GET_ASSET_CHANGE=>',
                   'S::ActionCanceledasi64,case.receipt,case.evidence,'),
    }
    includes = {}
    for name in ('application', 'admission', *(f'{family}-reads' for family in families)):
        file = f'recipient-{name}.rs'
        require(f'include!("../../../../scripts/fixtures/{file}");' in flow_source(gateway), f'missing worker include: {file}')
        includes[name] = (fixtures / file).read_text()
    # Preparing original jobs is legitimate; seeding a recipient position or
    # calling the reducer directly is not supervisor evidence.
    for name, text in [('gateway', gateway), *includes.items()]:
        if name == 'application':
            # Permit only the two failure-only SQLite triggers and their
            # removal. Check the full statements, not just a DDL prefix.
            for receiver, statement in [
                ('run', r"CREATE TRIGGER hold_private BEFORE DELETE ON recipient_call_chunks_v1\s+"
                        r"WHEN OLD\.family=2 BEGIN SELECT RAISE\(ABORT,'chunk busy'\); END;"),
                ('run', r"CREATE TRIGGER hold_private BEFORE UPDATE ON recipient_calls_v1\s+"
                        r"WHEN OLD\.family=2 BEGIN SELECT RAISE\(ABORT,'private busy'\); END;"),
                ('next', 'DROP TRIGGER hold_private'),
            ]:
                pattern = rf'\b{receiver}\.sql\s*\.execute_batch\(\s*"{statement}"\s*,?\s*\)\s*\.unwrap\(\);'
                text, found = re.subn(pattern, '', flow_source(text))
                require(found == 1, 'missing exact live call failure fixture')
        code = compact(RUST_TOKENS.sub(' ', text))
        require(not any(token in code for token in ('#[cfg', '.execute(', '.execute_batch(', '.commit(',
                '.update_step(', '.project(', '.save_journal(', '.install_snapshot(', '.after=', '.settled.insert('))
                and not re.search(r'"\s*(?:UPDATE|INSERT|DELETE|REPLACE)\s', flow_source(text), re.I),
                f'review synthetic progress or gated consumer: {name}')
    denied = sorted(row['tag'] for row in rows.values() if row['recipient'].endswith('-reject'))
    require(denied == [52, 53, 55, 58, 59] and len(rows) - len(denied) == 73, 'review worker refusal set')
    check_function(gateway, 'tags', '->std::collections::BTreeSet<u32>{changes.iter().map(|entry|{'
                   'letwire=p::Update{change:Some(entry.clone()),}.encode_to_vec();'
                   'prost::encoding::decode_key(&mutwire.as_slice()).unwrap().0}).collect()', sync=True)
    check_function(gateway, 'run', 'asyncfnrun(){admission_cases().await;',
                   'let(mutsettled,())=tokio::join!(application::exercise(),application::live_call_recovery());',
                   'letaccount_tags=tags(&changes);gate.plan.lock().unwrap().split_discovery=true;'
                   'gate.page(&client,complete(changes,b"repaired"),&DOMAINS)',
                   'assert!(plan.polls.iter().any(|p|p==b"repaired"));assert!(plan.pages.is_empty());'
                   'assert_eq!(obligations(&db),required);assert_eq!(progress(&db).1,2);plan.split_discovery=false;}gate.release(held);'
                   'caught_up(&client,&db,b"repaired").await;settled.extend(account_tags);'
                   'assert_eq!(settled,(1..=78).filter(|tag|!matches!(tag,52|53|55|58|59)).collect());')
    admission = includes['admission']
    check_function(admission, 'admission_cases', 'client.start_cloud(fresh.clone()).await.unwrap();',
                   'assert!(!grant.claim_progress(false));assert!(grant.claim_progress(true));',
                   'fortokenin[b"cut".as_slice(),b"reset"]', 'assert_eq!(durable.0,token);assert_eq!(durable.1,1);',
                   'Mode::protected_fixture(&client,false,Some(identity.clone()))', 'caught_up(&client,&db,token).await;',
                   'client.foreground_sync.send_replace(Mode::Scan);assert!(!proof.still_authorized(&caller));',
                   'assert_eq!((pending.0,pending.1),(b"reset".to_vec(),1));',
                   'Arc::make_mut(grant).incremental_policy=None;assert!(mode.requires_fresh_scan());',
                   'forcasein["missing","incompatible","expired","fresh","wrong-db","lost",]',
                   'letreplacement=matches!(case,"wrong-db"|"lost");', '.restore(ifreplacement{lost}else{path},store.clone())',
                   '"missing"=>client.start_foreground_sync().await.unwrap()', 'matches!(case,"fresh"|"wrong-db"),'
                   '(case!="lost").then(||identity.clone())', '"incompatible"=>Arc::make_mut(grant).recipient_policy+=1,'
                   '"expired"=>Arc::make_mut(grant).expires=Instant::now()', 'scan_finished(&client,&gate).await;client.stop().await;',
                   'assert_eq!(plan.cuts,0,"{case}");assert!(plan.polls.is_empty(),"{case}");'
                   'assert_eq!(progress(&db),(b"reset".to_vec(),0,0));', 'assert_eq!(committed(&db),original);')
    check_function(admission, 'scan_finished', 'm==rpc::messagesservice::GET_DIALOGS',
                   'assert!(matches!(*client.foreground_sync.borrow(),Mode::Scan));assert!(!client.committed_sync_enabled());')

    app = includes['application']
    require('modapplication{' in compact(flow_source(app)), 'missing application worker module')
    require('settled:Default::default(),' in compact(flow_source(app))
            and compact(RUST_TOKENS.sub(' ', app + gateway)).count('settled.extend(') == 2,
            'only completed application and account batches may count')
    owner_operation(sdk, '../tests/support/account_overflow::restore_intercepted', 'carrier:sc::Carrier::Tcp,',
                    'support::accept_with_security(', 'client.restore_active_enrollment(store)',
                    'accept(sc::Mode::Bootstrap).await,accept(sc::Mode::Returning).await,')
    owner_operation(sdk, 'updates/worker_tests::poll', 'ifcurrent.as_slice()!=after{letnext=matchself.pages.pop_front()',
                    'assert!(next.checkpoint.as_ref()==after,', 'self.pages.front().cloned()', sync=True)
    owner_operation(sdk, 'updates/worker_tests::page', 'plan.pages.push_back(page);', 'client.live_mgr().await.unwrap().handle_hint(&[]).await;')
    check_function(app, 'open', 'letrun=Self::launch(path,store,source,fresh,!fresh).await;'
                   'run.settled(iffresh{b"cut"}else{b"replacement"}).await;assert_eq!(run.gate.plan.lock().unwrap().cuts,usize::from(fresh));')
    check_function(app, 'launch', 'source.lock().unwrap().reads.clear();', 'ifmethod==updates::LIST_UPDATES{', 'assert!(next.send((req,tx)).is_ok());',
                   'ifprogress(db).0==b"receipts"{state.lock().unwrap().room_repair.push(req.method.clone());',
                   'Page::ResetRequired(_)=>rebuilding=true,', 'reply.send(Some(payload))',
                   'elseifmethod==messages::GET_DIALOGS&&rebuilding{assert!(hold.send(reply).is_ok());rebuilding=false;}'
                   'elseifstate.lock().unwrap().hold_call==Some(method)&&(method!=calls::LIST_GROUP_CALL_INVITATIONS'
                   '||saved_call_pair(&rusqlite::Connection::open(&file).unwrap())){state.lock().unwrap().hold_call=None;'
                   'assert!(call_reads::answer(method,&req.payload).is_some());assert!(hold.send(reply).is_ok());}',
                   'restore_intercepted(path,store,false,Some(proxy)).await;', 'ifbuilding{assert_eq!(progress(&sql).1,1);',
                   'assert!(client.local_history(OWNER,ROOM.into(),16).await.unwrap().is_empty());assert!(!client.committed_sync_enabled());',
                   'client.start_cloud(Mode::protected_fixture(&client,fresh,None)).await.unwrap();',
                   *(f'.or_else(||{name}_reads::answer(method,bytes))' for name in families))
    check_function(app, 'saved_call_pair', 'db.table_exists(None,"recipient_call_chunks_v1").unwrap()',
                   '"SELECTcount(*)=2FROMrecipient_call_chunks_v1'
                   'WHEREprincipal=\'user:42\'ANDfamilyIN(1,2)ANDparent=7ANDkind=1"', sync=True)
    check_function(app, 'withdrawn', '"SELECTcount(*)=8ANDcount(value)=2ANDcount(value)FILTER(WHEREfamilyIN(2,4))=0AND',
                   '(5u64.to_be_bytes(),4u64.to_be_bytes()),', sync=True)
    check_function(app, 'live_call_recovery', 'forbuildingin[false,true]', 'assert_eq!((chunk(&run.sql,1),chunk(&run.sql,2)),(1,1));',
                   'run.host.host.notify(prost_types::Any{type_url:tinkle_sdk_schema::sync::CALL_UPDATE_URL.into(),'
                   'value:p::Update{change:Some(change(66)),}.encode_to_vec(),',
                   'until(async||old.call_visibility.access.pending()).await;',
                   'following.check().unwrap();run.host.host.notify(prost_types::Any{type_url:tinkle_sdk_schema::sync::CALL_UPDATE_URL.into(),'
                   'value:p::Update{change:Some(change(64)),}.encode_to_vec(),',
                   'until(async||following.check().is_err()).await;assert!(old.call_visibility.access.pending());',
                   'assert_eq!(progress(&run.sql).0,token);', 'run.stop().await;',
                   'Run::launch(path,store,source,false,building).await;', 'next.client.cloud_sync_status().await==CloudSyncStatus::Failed',
                   'assert_eq!((chunk(&next.sql,1),chunk(&next.sql,2)),(1,0));', 'assert_eq!(progress(&next.sql).1,1);',
                   'assert!(next.gate.plan.lock().unwrap().polls.is_empty());', 'next.settled(token).await;',
                   'assert!(!later.iter().any(|m|m==calls::GET_CALL));',
                   'assert_eq!(later.iter().filter(|m|m.as_str()==calls::GET_GROUP_CALL).count(),usize::from(building));',
                   'assert!(!later.iter().any(|m|matches!(m.as_str(),calls::LIST_GROUP_CALL_PARTICIPANTS|calls::LIST_CALL_PRESENTATIONS)));',
                   'assert_eq!((chunk(&next.sql,1),chunk(&next.sql,2)),(0,0));', 'withdrawn(&next.sql);',
                   forbidden=('.request_sync(', '.flush_call_access('))
    check_function(app, 'settled', 'self.client.cloud_sync_status().await==CloudSyncStatus::CaughtUp&&progress(&self.sql)==(token.to_vec(),0,0)',
                   '"SELECTpartial=0FROMrecipient_updates_v1"', 'caught_up(&self.client,&self.sql,token).await;assert!(!self.relay.is_finished());')
    check_function(app, 'apply', 'letbatch=tags(&changes);self.gate.page(&self.client,complete(changes,token),&[]).await;'
                   'self.settled(token).await;self.source.lock().unwrap().settled.extend(batch);}')
    check_function(app, 'refuse', 'letbefore=progress(&self.sql);', 'complete(vec![added(14),change(tag)],b"blocked")',
                   'polls.len()>calls&&self.client.cloud_sync_status().await==CloudSyncStatus::Failed',
                   'assert_eq!(progress(&self.sql),before);assert!(!self.client.sqlite_storage().unwrap().cached_message_ids(USER,ROOM)'
                   '.unwrap().contains(&14));',
                   'assert_eq!(plan.polls.last(),Some(&before.0));', 'plan.pages.pop_front(),Some(Page::Complete(b))'
                   'ifb.next_state.as_ref().unwrap().checkpoint.as_ref()==b"blocked"', 'assert!(plan.pages.is_empty());')
    check_function(app, 'visible', 'lethistory=local_read(&self.client,&self.sql,"readscopechanged",async||{'
                   'self.client.local_history(OWNER,ROOM.into(),16).await}).await;',
                   'assert_eq!(db.list_message_files(USER,ROOM,12).unwrap().len(),1);',
                   'assert_eq!(db.load_journal(USER,ROOM).unwrap(),Some(7));', 'assert!(p::Message::decode(row.proto.as_slice()).unwrap()==current);')
    for name, (token, selector, handler, observed) in families.items():
        family = includes[name + '-reads']
        require(f'mod{name}_reads{{' in compact(flow_source(family)), f'missing worker family: {name}')
        check_function(family, 'changes', selector, sync=True)
        check_function(family, 'answer', handler, sync=True)
        check_function(family, 'verify', observed)
        check_function(app, 'exercise', f'run.apply({name}_reads::changes(),b"{token}").await;'
                       f'{name}_reads::verify(&run.client,&run.sql,&run.reads()).await;')
    check_function(includes['sender-reads'], 'prepare', 'storage.insert_outgoing(USER,&job)', 'S::Dispatching,')
    check_function(includes['room-reads'], 'verify_repair_counts',
                   '(messages::GET_CHATS,1),(messages::GET_ROOM_MEMBERS,1),(messages::GET_CHAT_DETAILS,1),',
                   '(channels::GET_CHANNELS,2),(channels::GET_JOIN_REQUESTS,1),',
                   'assert_eq!(reads.iter().filter(|m|m.as_str()==method).count(),count);', sync=True)
    check_function(includes['private-reads'], 'verify', 'client.local_bot_settings(commands("en"))',
                   'client.local_bot_settings(commands(""))', 'client.local_bot_settings(launch(OWNER))',
                   'client.local_bot_settings(launch(0))')
    check_function(includes['visual-reads'], 'prepare', '.enqueue_action_raw(', 'S::ActionDispatching,')
    jobs = 'sender_reads::verify(&run.client,&run.sql,&[]).await;visual_reads::verify(&run.client,&run.sql,&[]).await;'
    check_function(app, 'exercise', 'Run::open(path,store.clone(),source.clone(),true).await;',
                   'plan.pages.push_back(Page::Partial(', 'run.apply(contents(),b"messages").await;',
                   'run.apply([4,6,9,12,14,16,17,18,19].map(change).into(),b"conversation",)',
                   'sender_reads::prepare(&run.client).await;', 'run.apply(publications,b"social").await;',
                   'room_reads::verify_repair_counts(&source.lock().unwrap().room_repair);',
                   'run.apply(vec![change(46),change(54),change(56)],b"recheck")', 'visual_reads::prepare(&run.client).await;',
                   'fortagin[41,42,43,44,52,53,55,58,59]{run.refuse(tag).await;}',
                   'SELECTcount(*)=2ANDmax(seen)=1ANDmax(liked)=1FROMpublication_views_v1WHEREkindIN(1,2)ANDsessionISNOTNULL"',
                   'change(68),change(72),change(66),Change::ChatRemoved(', 'withdrawn(&run.sql);',
                   'SELECTcount(*)=2FROMpublication_views_v1WHEREkindIN(1,2)ANDsessionISNULLANDremoved=?"',
                   'run.visible().await;letprior=', 'Page::ResetRequired(p::UpdateResetRequired{baseline:Some(state(b"replacement")),})',
                   'letheld=timeout(DEADLINE,run.held.recv()).await.unwrap().unwrap();',
                   'assert_eq!((cut.0,cut.1),(b"replacement".to_vec(),1));assert!(prior!=db.capture_dialog_scope(USER).unwrap());',
                   'assert!(db.list_message_files(USER,ROOM,12).unwrap().is_empty());assert_eq!(db.load_journal(USER,ROOM).unwrap(),Some(7));'
                   'assert!(db.cached_message_ids(USER,ROOM).unwrap().is_empty());',
                   'SELECTEXISTS(SELECT1FROMmessage_tombstonesWHEREprincipal=?ANDconversation_key=?ANDmessage_id=13)"',
                   'assert_ne!(run.client.cloud_sync_status().await,CloudSyncStatus::CaughtUp);',
                   'assert!(run.gate.plan.lock().unwrap().polls.iter().all(|p|p!=b"replacement"));',
                   jobs + '}run.stop().await;let_=held.send(Some(vec![]));'
                   'letrun=Run::open(path,store,source.clone(),false).await;run.visible().await;' + jobs,
                   'private_reads::verify(&run.client,&run.sql,&run.reads()).await;run.apply(vec![change(27),change(15)],b"lost")',
                   'letwithdrawn=local_read(&run.client,&run.sql,"readscopechanged",async||{'
                   'run.client.local_history(OWNER,ROOM.into(),16).await}).await;assert!(withdrawn.is_empty());',
                   'run.stop().await;letsettled=source.lock().unwrap().settled.clone();settled}')
    return dict(scope='normal-build loopback source anchors only; not execution results',
                admission='scripts/fixtures/recipient-admission.rs', application='scripts/fixtures/recipient-application.rs',
                families=[f'scripts/fixtures/recipient-{name}-reads.rs' for name in families],
                expected_durable_tags=len(rows) - len(denied), rejected_tags=denied, unmatched_job_tags=[41, 42, 43, 44])


def normal_consumer_evidence(sdk, rows):
    """Audit candidate sources without executing the builder or granting RPC coverage."""
    scripts = sdk.parent.parent / 'scripts'
    runner = scripts / 'recipient-consumer.py'
    tree = ast.parse(runner.read_text())
    launches = [ast.unparse(node.func) for node in ast.walk(tree) if isinstance(node, ast.Call)
                and ast.unparse(node.func).startswith('subprocess.')]
    require(launches == ['subprocess.Popen'], 'consumer may only launch its own Cargo example')
    functions = {node.name: node for node in tree.body if isinstance(node, ast.FunctionDef)}
    for name, lines in {
        'main': ('if len(sys.argv) != 1:', 'verify = prepare(root)',
                 "command = ['cargo', 'run', '--offline', '--locked', '-p', 'tinkle-sdk', '--example', EXAMPLE.name]",
                 'child = subprocess.Popen(command, cwd=root, env=env, start_new_session=True)', 'if child.wait():', 'verify()'),
        'prepare': ("dest = EXAMPLE / ('main.rs' if path == src / 'lib.rs' else path.relative_to(src))",
                    'shutil.copyfile(root / path, root / dest)', 'for path, extra in additions(root).items():',
                    'if file.exists() and (not path.is_relative_to(EXAMPLE)):', "with file.open('ab') as stream:",
                    'stream.write(extra.encode())', 'expected[path] = hashlib.sha256(original + extra.encode()).digest()',
                    'if inventory(root, paths) != expected:', 'verify()', 'return verify'),
        'additions': ("issuer = section(src / 'cloud/admission.rs', '    pub(super) fn protected_fixture(', '\\n    }')",
                      "gateway += section(tests, 'async fn restore_intercepted(', '#[tokio::test', before=True)",
                      "gateway += '\\n' + section(worker, 'const DEADLINE:', '#[tokio::test', before=True)",
                      "gateway += '\\n' + (fixtures / 'recipient-consumer.rs').read_text()",
                      "updates = section(reducer, '// Appended inside', '// Private request observations', before=True)",
                      "observations[EXAMPLE / path] = '\\nimpl Requests {\\n' + check + '\\n}\\n'",
                      "updates += (fixtures / 'recipient-examples.rs').read_text() + '\\n}\\n'",
                      "updates += section(sdk / 'examples/recipient-policy.rs', '    let client = Client::new(', "
                      "'    assert!(!client.foreground_sync_enabled());') + '\\n}\\n'"),
    }.items():
        require(name in functions, f'missing candidate consumer operation: {name}')
        body = [line.strip() for line in ast.unparse(functions[name]).splitlines()]
        for line in lines:
            require(line in body, f'missing candidate {name} operation: {line}')
    assembly = functions['additions']
    outputs = assembly.body[-1]
    require(isinstance(outputs, ast.Return) and isinstance(outputs.value, ast.Dict), 'missing candidate outputs')
    files = {ast.unparse(k): v for k, v in zip(outputs.value.keys, outputs.value.values) if k}
    require(set(files) == {"SDK / 'tests/support/recipient-consumer.rs'", "EXAMPLE / 'main.rs'", "EXAMPLE / 'cloud.rs'",
                           "EXAMPLE / 'cloud/admission.rs'", "EXAMPLE / 'updates.rs'"}, 'review candidate-only file additions')
    require(ast.unparse(files["SDK / 'tests/support/recipient-consumer.rs'"]) == 'gateway'
            and ast.unparse(files["EXAMPLE / 'cloud/admission.rs'"]) == 'admission'
            and ast.unparse(files["EXAMPLE / 'updates.rs'"]) == "'\\n' + updates"
            and 'pub(crate)useadmission::run_consumer;pub(crate)useupdates::{empty_foreground_reply,empty_inventory_reply,fixture_change};'
            in compact(ast.literal_eval(files["EXAMPLE / 'cloud.rs'"])),
            'missing consumer gateway, admission or reducer wiring')
    require(any(isinstance(node, ast.AugAssign) and ast.unparse(node.target) == 'updates'
                and isinstance(node.value, ast.Constant) and
                'pub(crate)fnfixture_change(tag:u32)->p::update::Change{examples::example(tag)}'
                in compact(flow_source(node.value.value)) for node in assembly.body), 'missing normal worker change constructor')
    main = ast.literal_eval(files["EXAMPLE / 'main.rs'"])
    require('#[cfg(test)]compile_error!(' in compact(flow_source(main)), 'candidate must refuse a test build')
    check_function(main, 'main', 'tokio::time::timeout(Duration::from_secs(120),client::cloud::run_consumer()).await.unwrap();')
    admission = next((node.value for node in assembly.body if isinstance(node, ast.Assign)
                      and ast.unparse(node.targets[0]) == 'admission'), None)
    require(isinstance(admission, ast.BinOp) and isinstance(admission.left, ast.BinOp)
            and ast.unparse(admission.left.right) == 'issuer', 'missing private fixture constructor')
    entry = compact(flow_source(ast.literal_eval(admission.right)))
    require('include!(concat!(env!("CARGO_MANIFEST_DIR"),"/tests/support/recipient-consumer.rs"));}'
            'pub(crate)asyncfnrun_consumer(){super::updates::probe_reducer();super::updates::probe_raw().await;consumer::run().await;}'
            in entry, 'candidate must run selector, raw refusal and protected workflow probes')

    fixtures = scripts / 'fixtures'
    examples = (fixtures / 'recipient-examples.rs').read_text()
    reducer = (fixtures / 'recipient-reducer.rs').read_text()
    gateway = (fixtures / 'recipient-consumer.rs').read_text()
    require('env::' not in compact(flow_source(reducer)), 'selector probes must not use a fixture handoff')
    require(all('#[cfg' not in compact(flow_source(text)) for text in (examples, reducer, gateway)),
            'gated normal consumer fixture')
    constructors = re.findall(r'^        (\d+) => (?:hint!\((\w+)\s*\{|(daily)\()', RUST_TOKENS.sub(' ', examples), re.M)
    require(len(constructors) == 78 and {int(tag): name or 'DailyChanged' for tag, name, _ in constructors}
            == {row['tag']: name for name, row in rows.items()}, 'typed selector fixture differs from pinned routes')
    check_function(examples, 'example', 'Change::$name(p::$name{$($fields)*})', '67=>daily(1_700_000_000,2).change.unwrap()', sync=True)
    check_function(reducer, 'probe_reducer', 'fortagin1..=78{probe_example(tag);letmutraw=Vec::new();'
                   'prost::encoding::encode_key(tag,prost::encoding::WireType::LengthDelimited,&mutraw);raw.push(0);',
                   'let(_,allowed)=account_withdrawal(42,std::slice::from_ref(&entry));', 'letprojected=page.project(change,&"a".repeat(64)).is_ok();',
                   'letaccepts_empty=matches!(tag,11|29|32|33|36|39|40|54|56|65);assert_eq!((projected,allowed),(accepts_empty,accepts_empty),',
                   'RecipientPolicy::LiveOnly=>assert!(!allowed&&matches!(tag,52|53|58))',
                   'RecipientPolicy::Restricted=>assert!(!allowed&&matches!(tag,55|59))', sync=True)
    oracle = compact(flow_source((sdk / 'examples/recipient-policy.rs').read_text())).partition('letexpected=matchtag{')[2].partition('};')[0]
    observers = {'threads': 'threads', 'sender': 'recovery', 'rooms': 'rooms', 'stickers': 'stickers',
                 'visual': 'visual_jobs', 'representations': 'representations', 'bots': 'bots', 'calls': 'calls',
                 'publications': 'publications', 'benefits': 'benefits'}
    check_function(reducer, 'probe_example', 'letoriginal=p::Update{change:Some(examples::example(tag)),};',
                   'assert_eq!(actual,tag);assert!(rest.is_empty());', 'letentry=decode_entry(&raw).unwrap();assert!(entry==original);',
                   'assert!(matches!(decode_entry(&[&raw[..],&raw[..]].concat()),Err(TinkleError::Codec(_))));',
                   'letpolicy=matchtag{' + oracle + '};', 'let(work,allowed)=account_withdrawal(42,std::slice::from_ref(&entry));',
                   'assert_eq!(recipient_policy(&change),policy);', 'letresult=page.project(change,&"a".repeat(64));'
                   'letreject=matches!(policy,LiveOnly|Restricted);assert_eq!(allowed,!reject);'
                   'ifreject{assert!(matches!(result,Err(TinkleError::Codec(_))));}else{result.unwrap();}',
                   'assert!(work.slots.iter().eq(slots));', 'assert_eq!(applied.accepted.as_ref().unwrap().identities()[ROOM][&9],1)',
                   *(f'page.{field}.check_{name}(tag);' for field, name in observers.items()), sync=True)
    for name, observation in {
        'threads': 'assert_eq!(self.threads.contains_key(&(ROOM.into(),1)),tag==9)',
        'recovery': 'assert_eq!(self.statuses.contains_key(ROOM),tag==13)',
        'rooms': 'assert_eq!(self.scopes[&(7,scope)],(tag==24).then_some(8))',
        'stickers': 'assert_eq!(self.favorite,tag==40)',
        'visual_jobs': 'assert_eq!(self.0[&key],(id,2))',
        'representations': 'assert_eq!((demand.photo,demand.main,demand.minimum),',
        'bots': '51=>assert!(matches!(&self.0[..],[Read::Requested(8),Read::Consent(8)]))',
        'calls': 'assert_eq!(d.withdrawn,tag==66)',
        'publications': 'assert_eq!((item.author,item.revision,item.exact),(8,2,false))',
        'benefits': 'assert_eq!(self.0[&key],2)',
    }.items():
        check_function(reducer, 'check_' + name, observation, sync=True)
    check_function(gateway, 'run', 'assert_eq!(client.session_status().await.authorization,SessionAuthorization::Active);',
                   'assert_eq!(plan.cuts,0);assert!(plan.polls.is_empty());plan.on_cut=true;}'
                   'letfresh=Mode::protected_fixture(&client,true,Some(identity.clone()));client.start_cloud(fresh).await.unwrap();',
                   'fortokenin[b"cut".as_slice(),b"reset"]', 'Page::ResetRequired(', 'blocked(&client,&db,token,1).await;',
                   'gate.release(held);caught_up(&client,&db,token).await;', 'gate.page(&client,complete(changes,b"repaired"),&DOMAINS)',
                   'assert!(!obligations(&db).is_empty());', 'restore_intercepted(path,store,false,Some(proxy)).await;',
                   'letmode=Mode::protected_fixture(&client,false,Some(identity));client.start_cloud(mode.clone()).await.unwrap();',
                   'assert!(proof.still_authorized(&caller));client.foreground_sync.send_replace(Mode::Scan);'
                   'client.foreground_sync.send_replace(mode);assert!(!proof.still_authorized(&caller));',
                   'assert!(reply.send(Some(late.encode_to_vec())).is_ok());', 'assert!(plan.polls.iter().all(|p|p==b"repaired"));')
    return dict(scope='normal-build source probes only; fixture-issued admission', runner='scripts/recipient-consumer.py',
                policy='crates/tinkle-sdk/examples/recipient-policy.rs', selectors='scripts/fixtures/recipient-reducer.rs',
                examples='scripts/fixtures/recipient-examples.rs', loopback='scripts/fixtures/recipient-consumer.rs',
                workers=normal_worker_evidence(sdk, rows, gateway))


def dialog_refresh_evidence(sdk, source):
    # The metadata-only shortcut needs a complete, named page and a fresh,
    # unfiltered list. Neither an omitted head nor a prefix proves removal.
    check_function(source, 'update_step', 'letnames=match&result{Complete(batch)ifscanned&&self.incremental_sync_enabled()'
                   '&&!batch.updates.is_empty()=>{batch.updates.iter().map(|entry|match&entry.change{'
                   'Some(p::update::Change::DialogChanged(row))=>key(row.target).ok(),_=>None,}).collect::<Option<HashSet<_>>>()}'
                   '_=>None,};', 'let(pos,renewal)=ifletSome(names)=names{self.cloud_db(move|db|{letproof='
                   'pos.capture_dialog_refresh(db,&names.into_iter().collect::<Vec<_>>())?;Ok((pos,proof))}).await?}else{(pos,None)};',
                   'ifrefresh{generation.dialogs.hint(&[]);}ifletSome(renewal)=renewal{letexpected=revision.wrapping_add(1);'
                   'returnOk(matchtimeout(PAGE_TIME,self.recheck_dialogs(pass,renewal,expected)).await{'
                   'Ok(Ok(()))=>Step::Dialogs(expected),Ok(Err(error))iferror.recovery_decision()==RecoveryDecision::Auth'
                   '=>{returnErr(error)}_=>Step::Rescan,},);}')
    check_function(source, 'recheck_dialogs', 'letmutscan=DialogScan::default();letpage=self.load_dialogs_at_revision('
                   '&mutscan,100,Some(pass.incarnation),revision).await?;ifscan.more()||page.dialogs.len()>100'
                   '||!self.incremental_sync_enabled(){returnErr(invalid());}letmembers=page.dialogs.into_iter()'
                   '.map(|row|Ok((key(row.target)?,row.top_message,row.space_id))).collect::<Result<Vec<_>,TinkleError>>()?;'
                   'letpos=self.position(pass).await?.rechecked_dialogs(proof,members).map_err(|_|invalid())?;'
                   'self.finish_recipient_scan_at(pos,revision).await')
    owner_operation(sdk, 'chats::request', 'p::GetDialogsRequest{cursor:self.cursor.clone(),limit:Some(limit),..Default::default()}', sync=True)
    owner_operation(sdk, 'chats::more', 'self.cursor.is_some()', sync=True)
    owner_operation(sdk, 'client::load_dialogs_at_revision', 'self.fetch_dialogs(scan.request(limit),incarnation,Some(expected),true,Some(scan),)')
    owner_operation(sdk, 'client::fetch_dialogs', 'letmutresp=caller.messages().get_dialogs(req).await?;check()?;'
                    'ifletSome(scan)=scan{scan.advance(&resp)?;}', 'original.dialogs.with_revision(version,||{')
    owner_operation(sdk, 'cloud::run_cloud_pass', 'updates=matchself.update_step(&pass,status==Status::CaughtUp).await{'
                    'Ok(step)=>step,Err(error)iferror.recovery_decision()==RecoveryDecision::Auth=>{returnErr(error)}Err(_)=>Step::Failed,};'
                    'matchupdates{Step::Dialogs(confirmed)=>{ifconfirmed!=dialogs.wrapping_add(1)'
                    '||generation.dialogs.revision()!=confirmed||mgr.cloud_hints.load(Ordering::SeqCst)!=hint.0'
                    '{publish(mgr,Status::CatchingUp,hint);returnOk(());}dialogs=confirmed;hint.1=confirmed;'
                    'generation.account_updates.repair(true,false);updates=Step::More;',
                    'Step::More|Step::Scanifstatus==Status::CaughtUp=>Status::CatchingUp,')
    storage = sdk.parent / 'tinkle-sdk-storage/src'
    history = (storage / 'updates/history.rs').read_text()
    check_function(history, 'capture_dialog_refresh', 'self.check_owner(&tx)?;letSome(source)=&self.discovery_sourceelse{returnOk(None);};'
                   'letchecks=Applied{targets:named.to_vec(),..Default::default()};letSome(basis)=self.history_basis(&tx,&checks)?else{returnOk(None);};',
                   'ANDh.baseline=?3ANDh.pending=0WHEREd.principal=?1LIMIT101"', 'ifheads.len()>=100'
                   '||!covered(&tx,&self.pass.principal,&key,scan)?||heads.insert(key,(row.get(1)?,scan)).is_some(){returnOk(None);}',
                   'if!named.iter().all(|t|heads.contains_key(t)){returnOk(None);}', 'revision:self.revision.checked_add(1).ok_or(CacheScopeChanged)?', sync=True)
    check_function(history, 'rechecked_dialogs', 'ifself.pass!=proof.pass||self.deployment!=proof.deployment'
                   '||self.discovery_source.as_ref()!=Some(&proof.source)||self.revision!=proof.revision||!self.retain_discovery'
                   '||self.pending!=Pending::Refresh||self.partial||self.dialog_refresh.is_some()||members.len()!=proof.heads.len()'
                   '{returnErr(CacheScopeChanged);}for(key,top,space)inmembers{ifspace<0||!proof.heads.get(&key).is_some_and(|v|v.0==top)'
                   '||proof.spaces.insert(key,space).is_some(){returnErr(CacheScopeChanged);}}self.dialog_refresh=Some(Box::new(proof));', sync=True)
    check_function(history, 'publish_dialog_refresh', 'ifusize::try_from(count).ok()!=Some(proof.heads.len())'
                   '||Storage::dialog_scope_tx(tx,p)?!=self.proof{returnErr(CacheScopeChanged);}', 'self.bind_discovery(tx,&proof.source)?;',
                   'for(key,(top,scan))in&proof.heads{letspace=proof.spaces.get(key).ok_or(CacheScopeChanged)?;'
                   'if!covered(tx,p,key,*scan)?||!tx.query_row("SELECTEXISTS(SELECT1FROMvisible_dialog_heads'
                   'WHEREprincipal=?ANDtarget=?ANDtop_message=?ANDspace_id=?)",params![p,key,top,space],',
                   'if*scan!=self.pass.id{tx.execute("INSERTINTOrecipient_history_scans_v1VALUES(?,?,?,?,?,0)",'
                   'params![p,self.deployment,key,self.pass.id,scan],)?;}',
                   '"INSERTINTOdialog_coverage(principal,source,active,complete)VALUES(?,?,1,0)",params![p,proof.source],)?;'
                   'tx.execute("UPDATEdialog_coverageSETactive=0,complete=1WHEREprincipal=?",[p],)?;self.check_discovery(tx)', sync=True)
    check_function((storage / 'updates.rs').read_text(), 'commit', 'ifpending==Pending::None&&!partial&&matches!(change,'
                   'Transition::Page{..}|Transition::Unchanged){tx.execute("UPDATErecipient_discovery_v1SETarmed_pass=NULL,updated_at=unixepoch()'
                   'WHEREprincipal=?ANDdeployment=?ANDarmed_pass=?ANDexhausted_pass=armed_pass"', sync=True)
    owner_operation(sdk, 'updates/incremental_tests/history::dialog_change', 'Change::DialogChanged(p::DialogChanged{target:head(7).target,})', sync=True)
    prefix = 'src/updates/incremental_tests/history.rs::'
    return [
        test_anchor(sdk, prefix + 'interrupted_or_changed_placement_never_credits_the_old_history',
                    'for fault in ["withdrawn", "interrupted", "denied", "head", "evicted"]',
                    'assert_ne!( mgr.cloud_status.borrow().status, Status::CaughtUp, "{fault}" )', calls=(
                    'client.cloud_pass(&mgr, OWNER.into(), (0, 0))', 'assert!(pending())', 'drop(pass)',
                    'own_dialog_tests::deny(held)', 'client.foreground_sync.send_replace(Mode::Scan)',
                    'list.dialogs[0].top_message = 19', 'db.remove_target(OWNER, OTHER)', 'assert!(client.session_state.denied())',
                    'assert_ne!( mgr.cloud_status.borrow().status, Status::CaughtUp, )', 'reply=peer.dialogs(None)=>drop(reply)')),
        test_anchor(sdk, prefix + 'duplicate_dialog_hints_recheck_unfiltered_placement_without_replaying_covered_histories',
                    'let terminal = poll(s, b"changed")', 'poll(s, b"placed").await.send(caught_up(b"placed"))',
                    calls=('vec![dialog_change(), dialog_change()]', 's.dialogs(None)', 'list.dialogs[0].space_id = 9',
                           '.any(|d| d.peer_id == 7 && d.pinned)', 'assert_other_untouched(&db)',
                           'assert_eq!(db.load_journal(OWNER, FIRST).unwrap(), Some(2))',
                           'assert_eq!(db.history_coverage(OWNER, FIRST).unwrap(), Some(true))')),
        test_anchor(sdk, prefix + 'missing_or_moving_dialog_during_recheck_requires_discovery_and_never_prunes',
                    'rediscover(open(), b"moving", 2, 2)', calls=('for continuation in [true, false]', 'client.cloud_pass(',
                    'peer.dialogs(None)', 'dialogs(&[8])', 'list.next_cursor = continuation.then(',
                    'assert_eq!(mgr.cloud_status.borrow().status, Status::CatchingUp)',
                    'assert_eq!(db.local_dialog_heads(OWNER, 10).unwrap().len(), 2)',
                    'assert_eq!(db.cached_message_ids(OWNER, FIRST).unwrap(), [17])')),
    ]


def journal_loss_evidence(sdk):
    storage = sdk.parent / 'tinkle-sdk-storage/src'
    core = (storage / 'lib.rs').read_text()
    check_function(core, 'init', 'cloud::install(&tx)?;', sync=True)
    check_function(core, 'write_dialog_authoritative',
                   'ifgeneration.is_none(){tx.execute("INSERTINTOstream_state(principal,stream,generation)VALUES(?,?,?)",'
                   'params![principal,target,floor],)?;',
                   'elseifgeneration.is_some_and(|g|g<floor){tx.execute('
                   '"UPDATEstream_stateSETgeneration=?WHEREprincipal=?ANDstream=?ANDvalid=1",params![floor,principal,target],)?;',
                   sync=True)
    for writer in ('save_journal', 'set_replay_bounds'):
        check_function(core, writer, 'letgeneration=Self::generation_floor(&tx,principal)?;', sync=True)
    check_function(core, 'upsert_dialog_authoritative', 'letfloor=Self::generation_floor(&tx,principal)?;'
                   'Self::write_dialog_authoritative(&tx,principal,row,clear_pending,floor)?;', sync=True)
    check_function(core, 'dialog_hydration_with_unread', 'letfloor=Self::generation_floor(&tx,principal)?;'
                   'fordindialogs{Self::write_dialog_authoritative(&tx,principal,d,true,floor)?;}', sync=True)
    rearm = ('UPDATEcloud_workSETdue=max(due,0),work_version=work_version+1'
             'WHEREprincipal=OLD.principalANDtarget=OLD.streamANDhistory=0;END;')
    check_function((storage / 'cloud.rs').read_text(), 'install',
                   'tx.execute_batch("CREATETRIGGERIFNOTEXISTScloud_journal_lostAFTERDELETEONcheckpointsBEGIN' + rearm +
                   'CREATETRIGGERIFNOTEXISTScloud_journal_rewoundAFTERUPDATEOFcursorONcheckpoints'
                   'WHENNEW.cursor<OLD.cursorBEGIN' + rearm + '",)?;', sync=True)
    check_function((storage / 'cloud/tests/incremental.rs').read_text(), 'refused',
                   'pass(2).begin_incremental(db,INSTALL,SOURCE,||true),Err(StorageError::CacheScopeChanged)', sync=True)
    return test_anchor(sdk, '../tinkle-sdk-storage/src/cloud/tests/incremental.rs::'
                       'hydration_and_cursor_recreation_cannot_recertify_a_lost_journal', calls=(
                       'for lost in [false, true]', 'build(&db, true); settle(&db)', 'db.remove_target(OWNER, TARGET)',
                       'db.hydrate_messages_fenced(OWNER, TARGET, &CacheOps::default(), &scope)', 'db.save_journal(OWNER, TARGET, 0)',
                       'db.save_journal(OWNER, TARGET, 17).unwrap(); drop(db); let db = open()',
                       'assert_eq!(db.history_coverage(OWNER, TARGET).unwrap(), Some(true)); refused(&db)',
                       'assert!(!journal.history)', '.advance(&db, &journal, Progress::Complete, None, 0, None)',
                       'pass(2) .begin_incremental(&db, INSTALL, SOURCE, || true) .unwrap()'))


def history_repair_evidence(sdk, source):
    check_function(source, 'update_step', 'lethistory_only=matches!(&result,Complete(batch)if!batch.updates.is_empty()'
                   '&&batch.updates.iter().all(|entry|matches!(entry.change,Some(p::update::Change::HistoryChanged(_)))));',
                   'let(pos,scoped)=ifhistory_only&&scanned&&self.incremental_sync_enabled(){',
                   'letscoped=pos.plan_history_repair(db,&applied)?;', 'page.applied=applied;(pos,scoped)}else{(pos,false)};',
                   'letrefresh=page.applied.refresh||!scoped&&!page.applied.targets.is_empty();',
                   'ifscoped{Ok(Step::Scan)}elseifrescan{Ok(Step::Rescan)}')
    storage = sdk.parent / 'tinkle-sdk-storage/src'
    updates = (storage / 'updates.rs').read_text()
    require('modhistory;' in compact(flow_source(updates)), 'missing history repair reducer')
    check_function(updates, 'awaiting_discovery_poll', 'self.check_owner(&tx)?;Ok(tx.query_row(',
                   'WHEREprincipal=?1ANDdeployment=?2ANDsource=?3ANDarmed_pass=?4)",'
                   'params![self.pass.principal,self.deployment,self.discovery_source,self.pass.id]', sync=True)
    check_function(updates, 'commit', 'ifself.pending==Pending::Refresh{ifletSome(renewal)=&self.dialog_refresh{'
                   'self.publish_dialog_refresh(&tx,renewal)?;}scoped=self.finish_history_repair(&tx)?;'
                   'if!scoped&&self.retain_discovery&&self.discovery_source.is_some(){scoped=tx.query_row('
                   '"SELECTEXISTS(SELECT1FROMrecipient_discovery_v1WHEREprincipal=?1ANDdeployment=?2ANDsource=?3'
                   'ANDarmed_pass=?4ANDexhausted_pass=?4)",params![p,self.deployment,self.discovery_source,self.pass.id],',
                   'ifletSome(basis)=self.history_repair{ifpartial{returnErr(StorageError::CacheScopeChanged);}'
                   'self.enqueue_history_repair(&tx,applied,basis)?;scoped=true;}', sync=True)
    history = (storage / 'updates/history.rs').read_text()
    check_function(history, 'plan_history_repair', 'self.check_owner(&tx)?;self.history_repair=self.history_basis(&tx,applied)?;', sync=True)
    check_function(history, 'history_basis', 'if!self.retain_discovery||self.pending!=Pending::None||self.partial'
                   '||!(1..=32).contains(&a.targets.len())||a.refresh||!a.exact.is_empty()', 'if!covered(tx,p,target,scan)?{returnOk(None);}', sync=True)
    check_function(history, 'enqueue_history_repair', 'ifself.history_basis(tx,a)?!=Some(basis){returnErr(CacheScopeChanged);}',
                   '"UPDATEcloud_workSETpass=?,due=0,work_version=work_version+1', 'params![self.pass.id,p,target],)?!=2', sync=True)
    check_function(history, 'scoped_ready', 'iftotal>32||!self.retain_discovery||!row.get::<_,bool>(1)?'
                   '||!covered(tx,p,&row.get::<_,String>(0)?,self.pass.id)?{returnOk(Some(false));}', sync=True)
    check_function(history, 'requires_dialog_repair', 'self.check_owner(&tx)?;Ok(self.scoped_ready(&tx)?==Some(false))', sync=True)
    check_function((storage / 'cloud.rs').read_text(), 'claim_incremental',
                   '"WITHrepairedAS(SELECTtarget,scanFROMrecipient_history_scans_v1'
                   'WHEREprincipal=?1ANDdeployment=?3ANDbaseline=?2ANDpending=0)',
                   'params![p,baseline,deployment],', 'ifmissing{returnErr(StorageError::CacheScopeChanged);}', sync=True)
    check_function(history, 'finish_history_repair', 'matchself.scoped_ready(tx)?{None=>Ok(false),Some(false)=>Err(CacheScopeChanged),'
                   'Some(true)=>{tx.execute("UPDATErecipient_history_scans_v1SETpending=0', sync=True)
    check_function(history, 'covered', '"SELECTEXISTS(SELECT1FROMvisible_dialog_headsdJOINhistory_pageshONh.principal=d.principal'
                   'ANDh.conversation_key=d.targetJOINstream_statesONs.principal=d.principalANDs.stream=d.target'
                   'JOINcheckpointsjONj.principal=s.principalANDj.stream=s.streamWHEREd.principal=?1ANDd.target=?2'
                   'ANDd.read_state_pending=0ANDs.valid=1ANDj.cursor>=0ANDh.anchor=0ANDh.complete=1ANDh.scan=?3'
                   'AND((d.top_message=0ANDh.newestISNULL)OREXISTS(SELECT1FROMmessagesm', 'ANDhistoryIN(0,1)ANDdue=-1'
                   'ANDstate=0ANDoffsetISNULLANDrevisit_head=0)=2)"', sync=True)
    require('#[path="incremental_tests/history.rs"]modhistory;' in compact(flow_source(
            (sdk / 'src/updates/incremental_tests.rs').read_text())), 'missing scoped history repair tests')
    checks = 'src/updates/incremental_tests/history.rs::'
    owner_operation(sdk, 'updates/incremental_tests/history::duplicate_hint', 'Change::HistoryChanged(', 'vec![hint.clone(),hint]')
    owner_operation(sdk, 'updates/incremental_tests/history::assert_other_untouched', 'assert_eq!(db.load_journal(OWNER,OTHER).unwrap(),Some(2))',
                    'assert_eq!(db.history_coverage(OWNER,OTHER).unwrap(),Some(true))', sync=True)
    return [
        journal_loss_evidence(sdk),
        test_anchor(sdk, '../tinkle-sdk-storage/src/cloud/tests/incremental.rs::'
                    'empty_discovery_binds_the_current_generation_without_creating_or_rewinding_a_cursor',
                    calls=('for previous in [None, Some(17)]', 'assert_eq!(db.load_journal(OWNER, TARGET).unwrap(), previous)',
                           'assert!(proof.generation() > old.generation())', '.apply_journal_page_with_scope(OWNER, TARGET, &ops, cursor, &old)',
                           'assert_eq!(coverage(&db), Some(true))', 'pass(2) .begin_incremental(&db, INSTALL, SOURCE, || true)')),
        test_anchor(sdk, 'src/updates/incremental_tests.rs::covered_empty_room_retains_an_explicit_zero_journal_across_reopen',
                    'assert_eq!(db.load_journal(OWNER, "target:room:1001").unwrap(), Some(0))',
                    'poll(s, b"empty").await.send(caught_up(b"empty")).unwrap()',
                    calls=('run(open(), Mode::Incremental,', 'last_accept_seq: 0', 'more_available: Some(false)',
                           'let db = open()', 'run(db, Mode::Incremental,')),
        test_anchor(sdk, checks + 'duplicate_history_hints_read_only_the_named_pair_of_lanes', 'poll(s, b"repair")',
                    calls=('duplicate_hint(s)', 'journal(s, 7, 2).await.send(horizon(3))', 'history(s, 7).await.send(terminal(7, 1))',
                           'assert_other_untouched(&db)', 'assert_eq!(db.history_coverage(OWNER, FIRST).unwrap(), Some(true))')),
        test_anchor(sdk, checks + 'second_invalidation_rejects_held_replacement_list_before_reuse',
                    'rediscover(open(), b"next", 2, 2)', 'poll(s, b"fresh").await.send(caught_up(b"settled"))',
                    calls=('client.cloud_pass(&mgr, OWNER.into(), hint)', 'let held = s.dialogs(None).await; generation.dialogs.hint(&[])',
                           'held.send(dialogs(&[9]))', 'assert_eq!(mgr.cloud_status.borrow().status, Status::CatchingUp)',
                           'assert_eq!(db.list_dialogs(OWNER, 3).unwrap().len(), 2)')),
        test_anchor(sdk, 'src/updates/incremental_tests.rs::covered_room_restart_keeps_history_and_uses_only_the_saved_recipient_position',
                    's.page(b"end", b"repair", vec![hint.clone(), hint])', 'poll(s, b"repair").await.send(caught_up(b"quiet"))',
                    calls=('run(open(), Mode::Incremental,', 'Change::HistoryChanged(', 'LIST_MESSAGE_CHANGES,',
                           'after_accept_seq: 2', 'GET_HISTORY,', 'assert_eq!(repaired.load_journal(OWNER, key).unwrap(), Some(3))',
                           'assert_eq!(repaired.history_coverage(OWNER, key).unwrap(), Some(true))')),
        test_anchor(sdk, '../tinkle-sdk-storage/src/cloud/tests/incremental.rs::scoped_repair_claim_is_atomic_and_unfinished_or_evicted_history_forces_discovery',
                    'Some(b"done".as_slice())', 'Some(b"narrow".as_slice())', calls=('assert!(!held.plan_history_repair(&db, &work).unwrap())',
                    'assert!(held.plan_history_repair(&db, &work).unwrap())', 'assert!(commit(false).is_err())', 'commit(true).unwrap()',
                    'assert!(!journal.history)', 'drop(db); let db = open()', 'assert!(w.history)',
                    'assert!(read(&db).requires_dialog_repair(&db).unwrap())', 'assert!(read(&db).commit(&db, Transition::Scanned, || true).is_err())')),
    ]


def update_rows(sdk):
    recipient_admission(sdk)
    source = (sdk / "src/updates.rs").read_text()
    recipient_build(sdk, source)
    check_function(source, 'initial_cut', '!admission_changed(&admission)&&owner.check_owner_read(None).is_ok()')
    check_function(source, 'update_step', 'letadmission=self.recipient_admission();ifadmission_changed(&admission){returnErr(invalid());}',
                   '!admission_changed(&admission)&&owner.check_owner_read(None).is_ok()',
                   'ifadmission_changed(&admission){returnfalse;}')
    check_function(source, 'position', 'letpos=ifself.incremental_sync_enabled(){pos.retain_discovery_for_incremental()}',
                   'ifself.committed_sync_enabled()&&self.recipient_billing_admitted(){pos.require_inventory_build(self.cloud_namespace.clone())}')
    protected_progress(sdk, source)
    require('#[cfg(test)]#[path="updates/incremental_tests.rs"]modincremental_tests;' in compact(flow_source(source)),
            'missing incremental supervisor tests')
    test_anchor(sdk, 'src/updates/incremental_tests.rs::withdrawal_during_final_discovery_cannot_finish_build_or_issue_a_poll',
                'poll(s, b"building")', calls=('client.cloud_pass(', 'let held = s.dialogs(None).await;',
                'client.foreground_sync.send_replace(Mode::Scan); client.foreground_sync.send_replace(Mode::Incremental)',
                'assert_ne!(mgr.cloud_status.borrow().status, Status::CaughtUp)', 'benefits_tests::empty_inventory(s)'))
    test_anchor(sdk, 'src/updates/incremental_tests.rs::withdrawing_incremental_admission_during_a_poll_keeps_the_prior_checkpoint',
                'let held = poll(&mut s, b"settled")', 'held.send(caught_up(b"late"))', 'poll(s, b"settled")',
                calls=('client.cloud_pass(', 'client.foreground_sync.send_replace(Mode::Scan)',
                       'client.session_generation().unwrap().dialogs.hint(&[])', 's.dialogs(None)',
                       'assert_ne!(mgr.cloud_status.borrow().status, Status::CaughtUp)'))
    test_anchor(sdk, 'src/updates/incremental_tests.rs::withdrawn_admission_cannot_advance_a_partial_during_an_independent_read',
                'b"settled"', calls=('client.foreground_sync.send_replace(Mode::Scan)', 'GET_RECENT_REACTIONS',
                'p::list_updates_response::Result::Partial(batch)', 's.dialogs(None)'))
    require('#[path = "foreground_traffic.rs"]\nmod traffic;' in
            flow_source((sdk / 'src/updates/incremental_tests.rs').read_text()), 'missing foreground traffic checks')
    require('#[path="foreground_traffic/offline.rs"]modoffline;' in compact(flow_source(
            (sdk / 'src/updates/foreground_traffic.rs').read_text())), 'missing offline installation tests')
    offline = 'src/updates/foreground_traffic/offline.rs::scan_and_independent_checkpoints_recover_missed_room_edits_and_removals'
    # Check the three installation comparisons as well as the held and settled reads.
    fixture, body = fixture_body(sdk, offline)
    test_anchor(sdk, offline, calls=('assert!(oracle == first && oracle == second)', 'assert!(oracle == first)'))
    for call in ('replay(path,7,Mode::Scan,from,view)', 'replay(path,8,Mode::Incremental,from,view)',
                 'replay(path,9,Mode::Incremental,from,view)', 'scan(Some(Original),Incoming),frequent(Some(Original),Incoming)',
                 'scan(Some(Incoming),Personal),frequent(Some(Incoming),Personal)',
                 'scan(Some(Personal),Removed),frequent(Some(Personal),Removed),offline(Some(Original),Removed)',
                 'frequent(Some(Removed),Removed),offline(Some(Removed),Removed)'):
        require(call in compact(RUST_TOKENS.sub(' ', body)), f'missing offline replay: {call}')
    require('#[path="offline/membership.rs"]modmembership;' in compact(fixture), 'missing offline membership tests')
    check_function(fixture, 'check_position', '"SELECTcheckpoint=?2ANDpending=?3ANDNOTpartial'
                   'FROMrecipient_updates_v1WHEREprincipal=?1",(OWNER,expected,pending),', 'assert!(matches,', sync=True)
    check_function(fixture, 'check_visible', 'ifsettled{assert_eq!(dialogs.len(),self.targets().len());',
                   'assert!(dialogs.iter().all(|d|d.target_key==ROOM));', 'assert_eq!(items.len(),expected.len());')
    check_function(fixture, 'replay', 'tokio::join!(c.start_cloud(mode),server)', 'assert_ne!(c.cloud_sync_status().await,Status::CaughtUp);',
                   'view.check_visible(&c,&db,false).await;view.check_bodies(&db);',
                   'letcheckpoint=peer.lock().unwrap().checkpoint(view);check_position(&path,&checkpoint,Pending::Refreshasi64);',
                   'wait().await;letdialogs=view.check_visible(&c,&db,true).await;', 'assert!(committed);', 'assert!(!peer.calls.contains(&LIST_UPDATES));'
                   'assert!(!peer.calls.contains(&GET_UPDATE_STATE));', 'letreopened=open();view.check_settled(&reopened,&deployment);')
    test_anchor(sdk, 'src/updates/foreground_traffic.rs::covered_supervisor_skips_routine_reads_but_repairs_a_new_dialog_hint',
                calls=('c.start_cloud(Mode::Incremental)', 'c.request_sync(42)', 'c.suspend().await', 'c.resume().await',
                       'settled(&c, &traffic, Cause::Reconnect).await', 'dialogs.hint(&[])',
                       'settled(&c, &traffic, Cause::Hint).await; traffic.lock().unwrap().cause = Cause::AfterHint;',
                       'c.request_sync(42).await.unwrap(); settled(&c, &traffic, Cause::AfterHint).await',
                       'assert!(log.calls.contains(&(Cause::Hint, rpc::GET_DIALOGS, None)))',
                       'calls.iter().all(|x| x.1 == LIST_UPDATES)', 'c.foreground_sync.send_replace(Mode::Scan)',
                       '!log.calls.contains(&(Cause::Fallback, LIST_UPDATES, None))'))
    for module in ('reaction_tests', 'settlement_tests', 'configuration_tests', 'visual_jobs_tests', 'mixed_tests'):
        require(f'#[cfg(test)]\n#[path = "updates/{module}.rs"]\nmod {module};' in flow_source(source),
                f'missing recipient test module: {module}')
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
            require(cases.get(name) == (status in ("unsupported", "ephemeral-reject", "restricted-reject")),
                    f"missing or changed update: {name}")
            rows[name] = dict(recipient=status, evidence="source-only")
    require(len(rows) == 78 and rows.keys() == cases.keys(),
            f"update inventory drift: {sorted(rows.keys() ^ cases.keys())}")
    for name, anchor in UPDATE_TESTS:
        fixture = flow_source((sdk / anchor.split("::")[0]).read_text())  # Some variants are built by helpers.
        require(name in cases and not cases[name] and "test" not in rows[name]
                and f"Change::{name}(" in fixture, f"invalid recipient evidence: {name}")
        rows[name].update(evidence="test-only", test=test_anchor(sdk, anchor))
    rows['MessagePinsChanged']['scope_test'] = test_anchor(
        sdk, 'src/updates/thread_lists_tests.rs::thread_lists_reject_invalid_selectors_and_foreign_or_stale_bodies',
        'unscoped.thread_root_id = Some(0)', 'Change::MessagePinsChanged(unscoped)')
    page_guard_evidence(sdk, source)
    rows['ConfigurationChanged']['discovery_tests'] = discovery_evidence(sdk, source)
    rows['ReconciliationRequired']['completion_tests'] = completion_evidence(sdk, source)
    rows['ContentSettingsChanged']['mixed_tests'] = mixed_page_evidence(sdk, source)
    recent_page_evidence(sdk, rows["RecentReactionsChanged"], body)
    reread_page_evidence(sdk, rows, body)
    visual_page_evidence(sdk, rows, body)
    domain_page_evidence(sdk, rows, source, body)
    chat_page_evidence(sdk, rows, source, body)
    activity_page_evidence(sdk, rows, body)
    account_page_evidence(sdk, rows, source, body)
    recipient_recovery_evidence(sdk, rows)
    access = rows["ConversationAccessChanged"]
    access["withdrawal_test"] = test_anchor(sdk, MIXED, "Change::ConversationAccessChanged(")
    access["storage_tests"] = [
        test_anchor(sdk, "../tinkle-sdk-storage/src/updates.rs::" + name, calls=(".quarantine(", ".checkpoint()"))
        for name in ("quarantine_preserves_journal_and_dominates_snapshots_and_resets",
                     "restored_head_requires_latest_withdrawal_and_commits_with_progress")
    ]
    for tag, name in [(1, 'MessageAdded'), (2, 'MessageEdited'), (3, 'MessagesRemoved'), (4, 'HistoryChanged'),
                      (5, 'MessageAccepted'), (9, 'ThreadChanged'), (12, 'MessageChanged'),
                      (27, 'ConversationAccessChanged'), *enumerate(ACCOUNT_POLICIES, 28)]:
        rows[name]['tag'] = tag
    require({row.get('tag') for row in rows.values()} == set(range(1, 79)), 'review pinned recipient tags')
    recipient_policy_evidence(sdk, rows, source)
    rows['HistoryChanged']['repair_tests'] = history_repair_evidence(sdk, source)
    rows['DialogChanged']['repair_tests'] = dialog_refresh_evidence(sdk, source)
    return rows


def incoming_evidence(sdk):
    """Track the negotiated stream independently of unary and recipient coverage."""
    owner_operation(sdk, 'client::supervise', 'Box::pin(self.supervise_incoming())')
    owner_operation(sdk, 'client::call_raw_cancellable', 'method.starts_with("/syntra.v1.UpdateRecovery/")')
    owner_operation(sdk, 'incoming::start_direct_message_recovery',
                    'caller.check_owner_read(Some(owner))?', 'Inbox::claim(', 'DirectMessageStart::NewConsumer')
    owner_operation(sdk, 'incoming::subscribe_direct_message_recovery', 'SyncScope::capture(self,owner)?',
                    forbidden=('request_sync(', 'start_direct_message_recovery(', 'Stream::open('))
    owner_operation(sdk, 'incoming::accept_direct_message_gap',
                    'registration.status(&caller).gap_id!=Some(gap_id)', '.accept_gap(db,gap_id,')
    owner_operation(sdk, 'incoming/wire::open', 'stream.client.negotiate().await?', 'timeout(Duration::from_secs(60),stream.resume())')
    owner_operation(sdk, 'incoming/wire::install', 'SubscribeIntent::SnapshotCurrentGeneration',
                    '.pin_offer(', 'matchdirect_messages::baseline(&bytes){Ok(received)ifreceived==reason=>()',
                    'self.client.install_and_confirm(handle,state).await.map_err(|e|operation_failure(&mutself.client,handle,e))?')
    owner_operation(sdk, 'incoming/wire::resume', 'SubscribeIntent::ResumeDurable', '.replay_page(&self.handle)',
                    'current.checkpoint!=upper', 'RecoveryEvent::CaughtUp')
    owner_operation(sdk, 'incoming/wire::apply', 'batch.predecessor_checkpoint!=prior.checkpoint',
                    'direct_messages::entry(&batch.batch_payload,self.store.binding.owner)',
                    '.persist_and_confirm(&self.handle,state).await.map_err(|e|operation_failure(&mutself.client,&self.handle,e))?')
    owner_operation(sdk, 'incoming/wire::commit', 'b.inbox.commit(', 'Delivery::Human(', 'Delivery::Bot(', sync=True)
    storage = sdk.parent / 'tinkle-sdk-storage'
    owner_operation(storage, 'incoming::commit', 'record.position.as_ref()!=expected',
                    'self.project(&tx,proof,repairs,ops)?', 'bot::enqueue(&tx,self,m)?', 'tx.commit()?', sync=True)
    owner_operation(sdk, 'enrollment/bot/inbox::reply',
                    'inbox.prepare_reply(db,&pending,&text,key)).await?;self.dispatch(work).await')
    owner_operation(sdk, 'enrollment/bot/inbox::dispatch',
                    'inbox.pending_reply(db,&pending)).await?;', '.send_text(work.peer,reply.text,key)=>result?',
                    'inbox.confirm_reply(db,&work,key)')
    tests = 'src/incoming/tests.rs::'
    bot = 'src/enrollment/bot/inbox/tests.rs::'
    return dict(
        human=test_anchor(sdk, tests + 'recipient_live_and_paged_replay_share_one_arrival_without_a_reader',
                          calls=('client.start_committed_sync()', 'peer.notify(', 'peer.publish(', 'peer.append(',
                                 'assert_eq!(cache.arrivals(), 1)', 'offline.subscribe_chat_revisions(')),
        baseline=test_anchor(sdk, tests + 'retry_of_lost_offer_keeps_the_original_cut_and_recovers_its_suffix',
                             calls=('assert_eq!(trace.selectors[0], trace.selectors[1])',)),
        gap=test_anchor(sdk, tests + 'missing_and_expired_positions_require_the_current_gap_decision',
                        calls=('client.accept_direct_message_gap(42, second)', 'assert_ne!(first, second)')),
        durable=test_anchor(storage, tests + 'process_exit_cannot_separate_bot_work_from_the_checkpoint',
                            calls=('std::process::exit(71)', 'std::process::exit(72)')),
        reply=test_anchor(sdk, bot + 'uncertain_bot_reply_is_durable_before_dispatch_and_only_retries_the_original_key',
                          calls=('second.retry_reply(&pending)', 'sent[0] == sent[1]')),
        overflow=test_anchor(sdk, bot + 'overflow_resumes_from_the_last_commit_without_rebasing_or_repeating_work',
                             calls=('queue.data_messages <= 32', 'trace.pages.contains(&(1, 42))')),
    )


def check(root=ROOT) -> dict:
    sdk = root / "crates/tinkle-sdk"
    ledger = dict(schema=VERSION, rpcs=rpc_rows(sdk, inventory(root)),
                mutation_validation=mutation_evidence(sdk),
                call_delivery=call_delivery(sdk),
                chat_revisions=chat_revisions(sdk),
                incoming_direct_messages=incoming_evidence(sdk),
                publication_viewer=publication_viewer(sdk),
                recipient_scope="test-only: src/updates.rs::Page::project",
                recipient_updates=update_rows(sdk),
                empty_input_test=test_anchor(sdk, "src/updates.rs::every_pinned_arm_requires_valid_input_or_explicit_recovery",
                                             "for tag in 1..=78 {"))
    ledger['normal_probes'] = normal_consumer_evidence(sdk, ledger['recipient_updates'])
    return ledger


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
        print(VERSION, "Rust source anchors only; no tests executed. Recipient reducers compiled; positive admission is fixture-only.")
        print("RPCs with routing or refusal anchors:", len(ledger["rpcs"]), "| update-bearing typed adapters:",
              sum("typed_extractor" in r for r in ledger["rpcs"].values()))
        for group, axes in [("rpcs", ("route", "response_updates", "response_handling", "execution", "application")),
                            ("recipient_updates", ("recipient", "evidence"))]:
            rows = ledger[group]
            for axis in axes:
                print(group, len(rows), axis, dict(Counter(row[axis] for row in rows.values())))
