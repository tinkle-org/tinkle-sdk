# Native workflow evidence beyond chat reads

Use [native chat reads](native-chat-reads.md) for committed snapshots, local
paging, and live subscriptions. This guide maps explicit commands and the
[supervised reads](#supervised-chat-reads) that maintain their results.

See the [source audit](sdk-coverage.md) for current counts. A `:` suffix selects
one case of an export. A typed caller and its encoded alternative count once
per RPC. **Managed** identifies a workflow step rather than a separate command;
the [Rust route](rpc-inventory.md) describes dispatch. Test names identify
assertions to inspect, not run results.

## Shared rules

- **Base dispatch:** [Client](../crates/tinkle-sdk/src/client.rs) checks provisioning, trust rejection, restoration, sign-out, and live connection identity. [Authorization generation](../crates/tinkle-sdk/src/authorization.rs#L134) alone excludes local sign-out; it does not establish account identity. `session_generation` requires an open Returning generation. [Active](../crates/tinkle-sdk/src/session.rs#L374) additionally checks current authorization and retirement. A denial can withdraw that knowledge without erasing credentials. Server permissions still apply.
- **Owner scope:** [own_dialog_scope](../crates/tinkle-sdk/src/own_dialog.rs#L58) binds Returning, positive displayed owner, matching enrolled user and principal, reconciliation epoch, and source revision. Do not infer an `active_on` recheck from this alone. **Store scope:** [sending::Scope](../crates/tinkle-sdk/src/sending.rs#L449) requires a known principal and SQLite, captures the trust namespace and lifecycle, and rechecks principal and cache incarnation for store work. It does not itself require Returning.
- **Default lifetime:** one attempt, no automatic replay, durable result, or caller-supplied cancel token unless described below. [call_initialized_with_budget](../crates/tinkle-sdk/src/client.rs) observes budget and revocation. Dropping a Rust future stops awaiting it; it does not prove cancellation of server work, retained tasks, or blocking writes. After an interrupted mutation, inspect retained state or reread before acting. Discard stale delivery on replacement. Native task-to-future cancellation needs separate proof.
- [Named unaries](../crates/tinkle-sdk/src/service_catalog.rs) require Returning and check generation again; [facades](../crates/tinkle-sdk/src/services.rs#L453) using `call_typed` alone do not. [Response hints](sdk-coverage.md#response-updates) can request work, not settle it. [Tests](../crates/tinkle-sdk/tests/service_catalog.rs): `named_unaries_cross_returning_once_each` checks routing with mostly empty replies; `local_identity_is_not_a_returning_generation` checks one payment read and an invalid draft pair. Neither proves domain behavior.

## Connection and protected enrollment

[Enrollment exports](../bindings/tinkle-sdk-ffi/src/enrollment.rs#L378) are for the protected host. Keep challenge metadata, operations, and store callbacks there. See [device enrollment](device-enrollment.md) for the persistence contract. Test names in this section refer to [enrollment_integration.rs](../crates/tinkle-sdk/tests/enrollment_integration.rs) unless linked separately.

### Challenge and first request

- `Auth/SendCode` — `sendCode` → [Auth::send_code](../crates/tinkle-sdk/src/services.rs). Base dispatch; Bootstrap works, no owner assertion. Forwards phone and language, sanitizes RPC errors, and requires a nonblank verification ID of at most 256 bytes. Returns challenge data, not a stored enrollment. No resend on drop.
- **Managed** `Connection/InitConnect` — [call_initialized_inner](../crates/tinkle-sdk/src/client.rs) can wrap that request with the [client snapshot](../crates/tinkle-sdk/src/client_info.rs). Direct invocation is rejected. Rechecks admission after the initialization lock; marks only this connection ready after decoding the envelope, before inner response validation. The caller's budget includes the wait. A later eligible call can initialize an unready connection; this is not replay of the first payload.
- **Evidence:** `secure_persistence_precedes_bootstrap_activation_and_fresh_returning`, `client_initialization_is_once_per_connection_and_first_call_queue_is_bounded` (queued raw timeout), `queued_initialization_call_observes_sign_out_before_dispatch`. **Open:** malformed challenge IDs and an interrupted first SMS request through the host.

### Sign-in, recovery, and rotation

[Client::verify_sign_in](../crates/tinkle-sdk/src/enrollment.rs#L832) owns the combined flow; [Auth](../crates/tinkle-sdk/src/services.rs) exposes separate steps. Secret calls check the enrollment epoch and race revocation. Protected writes require host acknowledgement, not application SQLite. Standalone calls are not the retained verification task; cancellation can leave an operation or write outstanding.

| RPC and entry | Admission, validation, and recovery | Evidence and limits |
| --- | --- | --- |
| `Auth/SignIn` · `verifySignIn` | Nonempty phone and code, each ≤32 bytes, bounded nonblank verification ID. Bootstrap, exclusive flow, conditional namespace without active or pending material. Save operation before submission; check optional user against delivery, persist candidate, activate, and require Active for admission. Dropping the waiter leaves the task running. Correct a definite eligible rejection only after conditional discard; uncertainty stays pending. | `verification_rejection_allows_correction_only_after_conditional_discard`, `verification_uncertainty_never_discards_or_replays`, `verification_dropped_waiter_excludes_overlap_and_logout_fences_install`. [Projection mismatch](../crates/tinkle-sdk/tests/service_review_regressions.rs): `sign_in_checks_projection_before_candidate_commit_and_keeps_recovery`. Not a profile receipt. |
| **Managed** `Auth/ResumeEnrollment` · `resumeEnrollment` | Use retained operation and capability over pinned Bootstrap, never repeat the code. [Delivery](../crates/tinkle-sdk/src/enrollment.rs#L590) checks operation, status, trust at persistence, and a nonzero 32-byte key. Resume can accept active as well as staged delivery; writes a candidate. | `lost_sign_in_result_resumes_after_restart_without_sms_reuse`, `offline_logout_retires_keys_and_clears_active_and_all_pending_operations`. Open: interrupted resume at the host write boundary. |
| **Managed** `Auth/RotateEnrollment` · `rotateEnrollment` | Returning source and retained operation. [Rotation](../crates/tinkle-sdk/src/enrollment.rs#L1248) checks old active binding, trust, user, session, account epoch, and increasing enrollment epoch. Preserve old active slot while staging; recover the operation rather than starting another rotation. | `rotation_retains_old_active_slot_until_acknowledged_install`, `late_sign_in_rotation_and_active_install_cannot_repopulate_after_logout`. Open: lost rotation reply through native storage. |
| **Managed** `Auth/ActivateEnrollment` · `activateEnrollment` | [Pinned Bootstrap acknowledgement](../crates/tinkle-sdk/src/enrollment.rs#L1306) uses persisted material. Require exact proposed status changed to active, commit active before install. Reinspect protected state after interruption; committed status is not proof of reconnect. | `secure_persistence_precedes_bootstrap_activation_and_fresh_returning`, `failed_storage_never_acknowledges_or_attempts_staged_returning`, `active_restore_keeps_committed_status_despite_reconnect_rejection`. Host atomicity remains to verify. |

### Retirement observation

**Managed** `Auth/GetEnrollmentDisposition` — [restoreActiveEnrollment](../crates/tinkle-sdk/src/enrollment.rs#L1038) can trigger a [bounded Bootstrap probe](../crates/tinkle-sdk/src/retirement.rs#L832) for a conditional active record without pending work. Only matching `Retired` plus fresh source, namespace, revision, and identity checks starts retained local cleanup. Unknown, mismatch, and timeout do not authorize erasure or grant access; ordinary active validation still applies. The observer can retry pending loss demand. [RestorePermit](../crates/tinkle-sdk/src/enrollment.rs#L175) retains release work on cancellation.

**Evidence:** `observer_retired_restore_fences_and_conditionally_clears_before_returning`, `observer_unknown_mismatch_future_errors_and_eof_never_erase`, `review_cancelled_restore_fences_runtime_before_releasing_its_permit`. **Open:** cross-process host exclusion; legacy stores cannot establish this guarantee.

### Liveness

**Managed** `Connection/KeepAlive` — [connect](../crates/tinkle-sdk/src/client.rs) starts [liveness](../crates/tinkle-sdk/src/liveness.rs) only for Returning. One probe at a time, increasing in-memory sequence, exact echo. Local restoration can defer dispatch. Failure retires that generation; supervised recovery may reconnect, not replay the observation. Suspension, shutdown, and owner loss stop work independently of the `connect` waiter.

**[Tests](../crates/tinkle-sdk/tests/native_liveness.rs):** `exact_monotonic_sequences_initialize_once_and_renew_once`, `bootstrap_never_sends_keepalive_even_with_a_local_cache_principal`, `terminal_authorization_and_bad_echo_park_the_existing_supervisor`, `cancelled_stop_retains_join_ownership_for_the_next_stop`. **Open:** device suspension timing and host teardown.

## Account and session state

### Session review

[Account exports](../bindings/tinkle-sdk-ffi/src/account.rs) call [session facades](../crates/tinkle-sdk/src/services.rs) with a 3-second requested budget and no expected owner argument. FFI maps unknown confirmation and revocation outcomes to `Network`. Wait for authoritative review rather than repeating a mutation.

- `Account/GetSessions` directly returns decoded rows under base admission, without per-row identity validation. [Automatic review](../crates/tinkle-sdk/src/session.rs) accepts a full read only for the current Active generation and demand. The separate [SQLite summary](../crates/tinkle-sdk/src/preferences/model.rs) validates identities against the enrolled session and omits session IDs, review flags, IP, and location. Summary persistence does not gate in-memory delivery or authorize commands.
- `Account/ConfirmSession` requires Active Returning and a valid session ID. Only the same confirmed, non-current session is a valid receipt.
- `Account/RevokeSession` sends a checked UUID; `Account/RevokeSessions` sends an empty request for other sessions. Both return `revoked`, including false. They retain base admission on non-Returning connections; a Returning generation must be Active.

All three mutations use [`service_catalog::session_command`](../crates/tinkle-sdk/src/service_catalog.rs). On Active Returning, entry fences older reads and exit requests a full review even on error, drop, or an empty update list, provided the generation is still Active. Decoded sibling [hints](sdk-coverage.md#response-updates) target only the original live scope. Neither a hint nor a receipt installs rows. Socket closure alone need not discard a commit result; denial, sign-out, and replacement fence delivery.

[Review fixtures](../crates/tinkle-sdk/src/session_review_tests.rs): `session_commands_route_mixed_updates_and_refresh_from_full_reads_only`, `dropped_command_fences_older_read_and_leaves_review_due_without_replay`, `confirmation_success_survives_generation_closure`, and `replacement_fences_late_reply_and_inherited_caller`. [Source withdrawal](reconnect-sync.md#account-state-and-session-review) invalidates unread reviews and fences late command replies even on an open socket. [Recipient worker fixtures](sdk-coverage.md#account-recipient-fixtures-tags-2835) do not establish installed delivery. See [host review rules](device-enrollment.md#session-review-and-state).

### Push and sign-out

The [UniFFI push methods](../bindings/tinkle-sdk-ffi/src/mobile_push.rs) use
`PushPlatform` for consent and device storage. `capturePush` (`capture_push`)
returns an optional `PushHint`. Pass that hint and the owner to `openPush`
(`open_push`) to resolve an optional `PushRoute`. Capturing a hint alone does
not establish a route. [Opening a push](../crates/tinkle-sdk/src/mobile_push.rs)
uses the exact committed chat summary under the original consent, application
and live Returning fences. It never pages `Messages/GetDialogs`. A missing,
withdrawn or unclassified target yields no route. Wakes are separate: bounded
`Messages/GetMessages` lookups use claimed jobs, shared ingestion and the
installed foreground coordinator. A token or a durable job cannot select an owner.

- `Account/RegisterPush`, `Account/UnregisterPush` — [Client](../crates/tinkle-sdk/src/push.rs) requires the installed ACTIVE owner and verifies the returned token, kind and language. [Mobile registration](../crates/tinkle-sdk/src/mobile_push.rs) records the original before dispatch and clears it only after `removed=true` for that token. Missing, negative and uncertain replies are not revocation receipts. Local opt-out and sign-out stop delivery independently. [Synthetic provider checks](../crates/tinkle-sdk/tests/support/mobile_push.rs) do not establish device delivery.
- `Account/Logout` — [cleanup coordinator](../crates/tinkle-sdk/src/logout.rs) fences locally even offline. [retire_signed_out_transport](../crates/tinkle-sdk/src/client.rs) needs an open Returning socket and budget for remote revocation; only decoded `logged_out` confirms. Both successful boolean outcomes require local store and cache cleanup. Dropped waiters leave shared work running; retry unfinished local steps only. [Tests](../crates/tinkle-sdk/tests/enrollment_integration.rs#L3678): `confirmed_remote_revocation_is_distinct_from_acknowledged_local_clearing`, `remote_failure_or_lost_ack_never_reverses_local_logout`, `logout_storage_retry_keeps_remote_confirmation_without_another_mutation`, `dropped_logout_waiter_retains_cleanup_and_cumulative_confirmation`. **Open:** actual host clear failure across process death.
- `Account/DeleteAccount` — [accountDeleteAccount](../bindings/tinkle-sdk-ffi/src/account.rs) → [deletion owner](../crates/tinkle-sdk/src/delete_account.rs). Rechecks Returning generation, source, and enrolled principal, then sends one empty request. The task survives waiter drop. Only `deleted=true` starts `AccountDeleted` cleanup without remote Logout. With SQLite, the [reservation](device-enrollment.md#account-deletion-and-restart) survives reopen and suppresses both resubmission and remote Logout in the same scope. It cannot resolve an unknown outcome. [Command fixture](../crates/tinkle-sdk/tests/service_catalog.rs): `deletion_confirmation_and_ambiguity_do_not_issue_logout_or_replay`. [Restart fixtures](../crates/tinkle-sdk/tests/support/deletion_restart.rs) cover process exit, interrupted protected cleanup, and a replacement namespace.

### Owner identity

The [typed exports](../bindings/tinkle-sdk-ffi/src/identity.rs) use [owner-scoped commands](../crates/tinkle-sdk/src/identity.rs). The displayed positive owner must match the principal and enrolled user on the original Active Returning connection. Rust rechecks lifecycle and source, including the protected namespace when bound to local profile state. These checks are stronger than validation on the encoded adapters.

| Account RPC | Native entry | Request and receipt |
| --- | --- | --- |
| `UpdateProfile` | `patchProfile` | Supply name, about, or both. Omission preserves a field; empty about clears it. Name must be nonblank (≤100 characters), about ≤500. The returned profile must match every supplied field. |
| `ValidateUsername`, `UpdateUsername` | `checkUsername`, `changeUsername` | 5–32 ASCII letters, digits, or underscores; start with a letter and avoid consecutive underscores. Invalid syntax yields a negative local check. `valid` and `available` do not reserve the name. Assignment must match the requested spelling or its lowercase form, with a valid timestamp if present. |
| `SendChangePhoneCode`, `ChangePhoneNumber` | `beginPhoneChange`, `PhoneChangeChallenge.submitCode` | Bind the new number, language request, and [single-use challenge](../crates/tinkle-sdk/src/identity/phone.rs) to the originating scope. A newer request supersedes the old challenge. Check optional expiry and consume the verification ID before dispatch. Only the requested number confirms the change. Keep the handle and verification ID native. |
| `SelectProfilePhoto`, `DeleteProfilePhoto` | `selectOwnerPhoto`, `deleteOwnerPhoto` | Positive photo ID and displayed nonzero `u64` gallery revision. Selection requires the matching owner photo and a nondecreasing revision. Deletion requires `deleted`, a higher revision, and a selection other than the deleted ID (zero means none). A cached gallery at the supplied revision adds membership and selection checks. |

Profile, username, and phone mutations return `IdentityOutcome`; gallery edits return `OwnerPhotoReceipt` with revision and selection on confirmation. Definite refusals retain status without peer diagnostics. Missing, contradictory, lost, or stale success evidence can leave `Unconfirmed`.

On a bound cache, completion, uncertainty, or a dropped mutation can invalidate the [self profile](device-enrollment.md#self-profile). Gallery edits also withdraw the gallery before dispatch and request repair even on refusal. Reread committed state rather than replaying or treating a receipt as a cache write.

[Identity fixtures](../crates/tinkle-sdk/tests/identity.rs) cover explicit clears, taken names, mismatched receipts, interrupted edits, challenge replacement, and same-owner source changes. [Account fixtures](../crates/tinkle-sdk/tests/support/account_state.rs) distinguish gallery confirmation from a fresh snapshot. These tests do not establish device delivery.

The [Account and Contacts mutation response review](sdk-coverage.md#account-and-contacts-mutation-wire-validation)
now has independent QA host Verify closure for all 19 Account/Contacts mutation
workflows. Exact wire validation, dispatch-held cancellation with one mutation,
original-account retained negatives, SQL failure barriers, and final local-read
delivery are separate proof groups. Eleven alternate writers preserve general
sibling routing without applying account effects twice. Read repair never
replays a mutation. This closes only the 19 host Verify cells, not generated
native delivery, RN/platform gates, or recipient qualification.

### Private preferences and gallery

- [Preference commands](../crates/tinkle-sdk/src/preferences/commands.rs) serialize owner writes and withdraw affected SQLite slots before mutation. `Account/SetPrivacy` → `changePrivacyPreference` preserves exceptions by fresh read when omitted; an explicit empty list removes them. `Account/UpdateNotificationSetting` → `changeNotificationPreference` preserves omissions and distinguishes empty sound (default). `Account/ResetNotificationSettings` → `resetNotificationPreferences` checks the returned set. Commit depends on validation and the original snapshot; competing invalidations can force repair. An interrupted write leaves read work, not a queued mutation.
- [Local preference exports](../bindings/tinkle-sdk-ffi/src/preferences.rs) report freshness separately from values. `changeSensitiveContent` wraps the single-toggle path below and can commit an observed value without confirming the toggle. When present, `localOwnerPhotoGallery` wraps the same [`OwnerPhotoGallery`](../bindings/tinkle-sdk-ffi/src/account.rs) record as `ownerPhotoGallery`: photo IDs, selection, and revision, not download authority. Observe the preferences clock via [`subscribeAccountRevisions`](../bindings/tinkle-sdk-ffi/src/account_revisions.rs), independently of directory and self revisions.
- `Account/GetContentSettings`, `Account/SetContentSetting` — [content settings](../crates/tinkle-sdk/src/content_settings.rs) use [Active owner checks](../crates/tinkle-sdk/src/self_profile.rs#L77). Decode one preference, empty or sensitive only. Single writer, fresh read, skip a match, toggle at most once. No local preference write. Ambiguity permits readback, not attribution; reload after cancellation. [Tests](../crates/tinkle-sdk/tests/content_settings.rs): `reads_fresh_skips_matches_and_toggles_only_sensitive_in_both_directions`, `invalid_preflight_never_authorizes_a_toggle`, `ambiguous_or_inconsistent_toggle_only_reconciles_by_read`, `lost_reply_does_not_replay_on_reconnect`. **Open:** competing device changes between read and toggle.
- `Account/GetProfilePhotos` — [ownerPhotoGallery](../crates/tinkle-sdk/src/owner_photos.rs#L86) checks Active, enrolled owner, and principal; omits user ID. Requires positive revision, ≤10 distinct owner photos with positive file and photo IDs, and explicit selection (zero or a member). One uncached snapshot; retry by fresh read. [Tests](../crates/tinkle-sdk/tests/support/owner_photos.rs): `owner_gallery_reads_one_self_snapshot_preserving_order_presence_and_width`, `owner_gallery_rejects_invalid_snapshots_without_retrying`, `owner_gallery_discards_a_held_reply_after_account_or_source_change`. **Open:** cancellation of the gallery export itself; download cancellation is a different path.

## Contacts and viewer disclosures

[ContactScope](../crates/tinkle-sdk/src/contact_reads.rs#L280) checks the asserted viewer, enrolled user, principal, Active generation, and lifecycle. These paths bound replies to 1 MiB and do not persist collections or queue retries. Drop ends the wait, not a dispatched change. For commands, [attempt](../crates/tinkle-sdk/src/contact_reads.rs#L347) distinguishes redacted definite refusals from unconfirmed results, including invalid or stale confirmations. Reconcile before resubmitting. All tests below are in [contact_reads.rs](../crates/tinkle-sdk/tests/contact_reads.rs).

| RPCs | Owner and checks | Positive and negative evidence; open work |
| --- | --- | --- |
| `Contacts/GetContacts`, `Contacts/GetSaved`, `Contacts/GetBlocked` | [Independent reads](../crates/tinkle-sdk/src/contact_reads.rs#L444): hash zero, consistent count and positive IDs; nonblank saved phone and valid optional timestamp; nonnegative offset, limit 1–100, bounded distinct non-self peers. | `independent_reads_preserve_contact_details_and_blocked_page_order`, `malformed_or_inconsistent_replies_never_publish_partial_lists`, `concurrent_denial_withdraws_access_even_on_the_same_open_socket`. No stable multi-page snapshot established. |
| `Users/GetUsers`, `Users/GetUserComplete` | [User reads](../crates/tinkle-sdk/src/contact_reads/users.rs): positive IDs, batches of 100 under one budget, exact ordered slots including duplicates and empty disclosures. Empty input still checks viewer. Complete checks requested ID and preserves `NotFound`. No partial delivery. | `exact_slots_across_batches_preserve_duplicates_and_presence`, `complete_profile_uses_only_current_disclosures`, `rejects_foreign_missing_extra_and_ambiguous_rows`, `principal_aba_drops_pending_batch_and_stops_followups`. JPEG previews still need host disclosure review. |
| `Contacts/Block`, `Contacts/Unblock` | [Block commands](../crates/tinkle-sdk/src/contact_reads.rs#L190): positive non-self user, one true acknowledgement, no contradictory change for that user. | `commands_send_only_the_user_target_once_and_accept_optional_matching_changes`, `malformed_missing_duplicate_or_contradictory_confirmations_are_uncertain`, `late_unblock_confirmation_after_denial_is_unconfirmed_on_the_open_socket`. Test-only recipient worker repair is separate from confirmation and production qualification. |
| `Contacts/ImportContacts`, `Contacts/AddContact` | [Writes](../crates/tinkle-sdk/src/contact_reads/writes.rs) reserve one flight per method. Validate custom ID, names, and user or phone. Import 1–500 unique custom IDs; account for each once, preserving unresolved and retry entries. Add checks resolved user and selectors. | `import_contacts_preserves_unresolved_and_retry_entries_without_replay`, `add_contact_sends_both_selectors_once_and_returns_the_resolved_contact`, `imports_and_adds_reject_foreign_duplicate_or_incomplete_reports`. Retry entries are data, not automatic submissions. The [host mutation review](sdk-coverage.md#account-and-contacts-mutation-wire-validation) covers dispatch-held cancellation; native handoff remains separate. |
| `Contacts/DeleteContacts`, `Contacts/DeleteByPhones`, `Contacts/ResetSaved` | Same write guard. Distinct nonempty custom IDs or validated phone numbers; reset alone sends an empty request. [Replies](../crates/tinkle-sdk/src/contact_reads/writes/reply.rs#L121) reconcile counts and failed IDs, or require true for saved numbers. | `delete_contacts_preserves_counts_and_explicit_failures_without_replay`, `saved_contacts_delete_by_phone_and_clear_use_distinct_single_requests`, `deletions_reject_contradictions_foreign_updates_and_ambiguous_wire`, `invalid_contact_writes_and_foreign_owners_never_dispatch`. Actual directory-worker repair is host-tested separately; partial reports never authorize replay. |

### Committed viewer disclosures and repair

[`directory::UserIngress`](../crates/tinkle-sdk/src/directory.rs) shares the
captured directory fence across the reviewed ordinary carrier paths. A basic snapshot can withdraw an old extended disclosure but
cannot grant new extended fields. The [photo merge](../crates/tinkle-sdk/src/directory/refresh.rs)
compares representations only for the same selected immutable main; omission
withdraws the photo, and presence and inline preview bytes remain transient.
Legacy reads without a bound private profile demand skip private ingress; a bound
scope failure is not permission to downgrade to that optional path.

[Viewer tests](../crates/tinkle-sdk/tests/support/viewer_users.rs) check sidecars,
photo revisions, peer update 28 during a held read, directory CAS, observation,
offline withdrawal, and legacy admission. The resumed review also covers message
mutations, search, reactions, polls, threads, nested channel users, ID-only room
results, and membership withdrawal. The [descriptor inventory](../crates/tinkle-sdk/src/directory/carrier_tests.rs)
accounts for all 24 ordinary User-bearing carriers and five explicit exceptions;
see [carrier scope](sdk-coverage.md#user-and-chat-readers). The pinned host-source
review closes ordinary viewer-directory ingress only. It does not cover other
domain behavior or native acceptance.

[Repair tests](../crates/tinkle-sdk/tests/support/account_reliability.rs) check a
persistent first-basic-page failure without starving tail users or settings, and
sustained roster/privacy cancellation without publishing stale disclosures.
[`account_sync.rs`](../crates/tinkle-sdk/src/account_sync.rs) keeps directory and
preferences demand independent; their schedulers rotate before handoff. These
foreground checks do not qualify production recipient replay. Tags 28–35 now
also have [three committed-supervisor fixtures](sdk-coverage.md#account-recipient-fixtures-tags-2835)
that complete repair through actual workers, including held replies, initial
cut/reset, owner tag 28, and stop/drop/reopen. They supplement the older seeded
fixtures; production remains disabled and all Qualified cells remain unchecked.

Use the [schema 11 runtime contract](device-enrollment.md#account-runtime-recovery)
for migration, unclean reopen, and clean-stop token rules. The SDK restart
fixtures are not actual-app cold restore. The scoped runtime guard-race and final
delivery reviews are closed at host level. Public reads recheck the touched
preference slot or directory revision synchronously after the last await;
[delivery fixtures](../crates/tinkle-sdk/tests/support/account_delivery.rs) retain
negative and unchanged controls without retrieval. Fixture-only bounded scope
retries do not weaken these explicit rejection tests.

## Dialog commands and private reads

Observe [local revisions](chat-queries.md#local-revision-subscription) and repeat
the [typed local read](native-chat-reads.md#typed-local-reads) after a change.
The [session supervisor](reconnect-sync.md#session-owned-chat-synchronization)
handles dialog discovery and history repair independently of observers.

- `Messages/SetDraft`, `Messages/MarkHistoryRead`, `Messages/ReadThread`, `Messages/ReadMentions`, `Messages/ReadReactions` — [ownDialog](../bindings/tinkle-sdk-ffi/src/own_dialog.rs) → [own_dialog_command](../crates/tinkle-sdk/src/own_dialog.rs). Owner scope and valid target. Save requires nonblank text and fresh matching basis for the original dialog ID/revision. History and thread require positive maxima, thread also a positive root; mentions and reactions omit root.
  - Draft uses RPC success, markers use `success`. `scan_own_dialog` checks Active and dialog revision around each page. [`fetch_dialogs`](../crates/tinkle-sdk/src/client.rs) advances [`DialogScan`](../crates/tinkle-sdk/src/chats.rs) before hydration: follow nonempty cursors even on empty pages; reject cycles and a further token on page 256 before using a matching row. Best-effort readback cannot confirm a lost reply. No command journal or replay; refresh after interruption.
  - [Owner fixture](../crates/tinkle-sdk/tests/support/own_dialog.rs): `own_dialog_uses_original_revision_and_never_replays_an_orphan` covers draft, history, empty first page, lost reply, and stale basis. [Cycle regression](../crates/tinkle-sdk/tests/support/live_dialog_list.rs): `cyclic_page_cannot_supply_push_route_or_draft_basis` expects `Codec` for both consumers. [Boundary](../crates/tinkle-sdk/src/chats.rs): `dialog_scan_accepts_terminal_page_at_budget_but_not_another_token`.
  - [Scoped acknowledgments](../crates/tinkle-sdk/tests/support/own_dialog.rs): `owner_acknowledgments_keep_thread_mentions_and_reactions_separate` checks exact requests for all three commands, wrong-owner rejection, and invalid thread IDs before dispatch. A true or false reply confirms or rejects; malformed replies stay unconfirmed despite successful readback. Malformed readback leaves confirmation intact without a snapshot. **Open:** cancellation during readback and delivery through native hosts.
- **Local** `Messages/Search` — [`TinkleClient.searchLocalMessages`](../bindings/tinkle-sdk-ffi/src/chats/local.rs) searches disclosed SQLite content. It does not call the remote search RPC.

### Chat commands and repair

These `Messages` entries are SDK source candidates. See the
[exact request and result fixtures](sdk-coverage.md#chat-workflows) for each row.

| RPC | Entry | What the caller can conclude |
|---|---|---|
| `SetDialogPin` | `ownDialog:Pin` | Set the desired pin state. A readback after uncertainty does not confirm the write. |
| `MoveDialogToSpace` | `ownDialog:MoveToSpace` | Set the space, including zero for default. Discard stale owner or cache results. |
| `EditMessage` | `Chat.editMessage` | Preserve omitted fields and return the checked revision. `Chat.editMessageContent` shares this RPC. |
| `DeleteMessages` | `Chat.deleteMessages` | The count identifies no specific removals. |
| `SetMessagePin` | `Chat.setMessagePin` | Choose personal or shared; only shared accepts notification settings on the wire. |
| `UnpinAllMessages` | `Chat.clearSharedPins` | Clear shared pins; `MessageThread.clearSharedPins` supplies a root. Neither clears personal pins. |
| `SendVote` | `Chat.votePoll` | Use current opaque handles; empty retracts an eligible non-quiz vote. |
| `ClosePoll` | `Chat.closePoll` | The sender needs a matching closed result. |

[Dialog commands](../bindings/tinkle-sdk-ffi/src/own_dialog.rs) distinguish local
draft basis from explicit load. [Message commands](../bindings/tinkle-sdk-ffi/src/chats/mutations.rs)
accept a single-use control; cancellation cannot undo a server commit.
`Chat.startHistoryDeletion` and `Chat.resumeHistoryDeletion` use the retained
[history selection](../crates/tinkle-sdk/src/chats/history_deletion.rs), including
for explicit continuation. `deleteOwnHistory` delegates to that owner for its
own-history step. [Chat.replaceReactions](../bindings/tinkle-sdk-ffi/src/chats/engagement.rs)
adds a replacement path to `SendReaction`. None adds another RPC row.

`Chat.readThrough`, `MessageThread.readThrough`, and the two handles' explicit
`acknowledgeMentions` and `acknowledgeReactions` share [dispatch_read](../crates/tinkle-sdk/src/chats/unread.rs)
with `ownDialog` via `legacy_read`. Acknowledgments reserve repair, not optimistic
counts. Read the [committed results](#supervised-chat-reads) after a revision change.

### Channel history and live activity

The [channel management reader](../crates/tinkle-sdk/src/sending/direct/rooms/channels.rs)
checks the original request and receipt before handing the result to a caller.
These are single attempts. An uncertain creation cannot be recovered by matching
a name. An administrative acknowledgment does not prove current membership,
visibility or rights. A current channel read may repair the title; the caller's
requested text cannot. Invitation success identifies a requested active user
without granting access to their profile. For wrapped participant-history
results, a nonempty outer list takes precedence over ordinary nested hints.
Independent withdrawals still apply. A count does not select any message or
authorize a continuation.

These [channel](../bindings/tinkle-sdk-ffi/src/chats/channel.rs) and
[activity](../bindings/tinkle-sdk-ffi/src/chats/activity.rs) commands use the
account bound to `Chat`. They require SQLite and the original Active Returning
connection. Preserve positive `i64` IDs and distinguish a negative receipt from
an `FfiError`.

| RPC | Typed caller | Result |
| --- | --- | --- |
| `Channels/ReadChannelHistory` | `Chat.readChannelThrough(messageId)` | Boolean acknowledgment through a visible message, not a new local marker. |
| `Channels/DeleteChannelMessages` | `Chat.deleteChannelMessages(messageIds, control)` | `u32` affected count for 1–100 distinct IDs, not a per-ID result. |
| `Channels/DeleteChannelHistory` | `Chat.clearChannelHistory(maxId, scope, control)` | Boolean acknowledgment through a visible message. Pass `ChannelHistoryScope.ForMe` or `ForEveryone` explicitly. |
| `Messages/SetTyping` | `Chat.sendActivity(action)` or `MessageThread.sendActivity(action)` | Boolean acknowledgment for the chat or the exact thread. `ChatActivityAction.Cancel` is an explicit send. Both callers share one RPC. |

For the two deletions, omit `control` or supply a fresh
[`MessageMutationControl`](../bindings/tinkle-sdk-ffi/src/chats/mutations.rs).
Reuse returns `FfiError::Codec`. Cancelling stops the wait, not a server commit.
The [channel commands](chat-queries.md#channel-history-commands) reserve reads
before sending. After interruption, the supervisor rechecks messages and read
state without repeating the command. Activity sends are not queued or replayed.

`Chat.observeActivity` and `MessageThread.observeActivity` return
[live subscriptions](native-chat-reads.md#live-subscriptions). Neither sends
`SetTyping`. Use the original subscription's `isCurrent` before delivery.

See the [channel receipt tests](../crates/tinkle-sdk/src/chats/mutations/channel_tests.rs),
[repair and withdrawal tests](../crates/tinkle-sdk/src/chats/mutations/channel_repair_tests.rs),
and [activity send tests](../crates/tinkle-sdk/src/chats/activity/send_tests.rs).

### Supervised chat reads

Rust owns these network reads. Calling the reader in the last
column does not start the request. Use [chat revisions](chat-queries.md#local-revision-subscription)
for committed data and [live subscriptions](native-chat-reads.md#live-subscriptions)
for transient samples.

| Rust worker | RPCs | Typed readers |
| --- | --- | --- |
| [Dialog discovery and history repair](reconnect-sync.md#foreground-scan) | `Messages/GetDialogs`, `GetHistory` | `TinkleClient.localChats`, `TinkleClient.localChatPage`, `Chat.localMessages`, `Chat.localMessagePage` |
| [Message reconciliation](reconnect-sync.md#synchronization-reconciliation-contract) | `Messages/ListMessageChanges`, `GetMessages` | `Chat.localMessage`, `Chat.localMessagesById` |
| [Channel repair](../crates/tinkle-sdk/src/updates/channel.rs) | `Channels/GetChannelMessages` | `Chat.localMessagesById` |
| [Foreground sampling](../crates/tinkle-sdk/src/chats/activity/sampling.rs) | `Messages/GetRoomOnlineCount` | `Chat.observeOnlineCount` |
| [Unread and thread repair](../crates/tinkle-sdk/src/updates/unread.rs) | `Messages/GetUnreadMentions`, `GetUnreadReactions`, `ListThreadMessages` | `Chat` and `MessageThread` expose `localUnreadMentions` and `localUnreadReactions`; `MessageThread.localSummary` and `localMessages` include thread metadata. |
| [Engagement refresh](../crates/tinkle-sdk/src/updates/engagement.rs) | `Messages/GetRecentReactions`, `GetPollResults` | `TinkleClient.localRecentReactions`, `Chat.localPoll` |
| [Participant repair](../crates/tinkle-sdk/src/updates/participants.rs) | `Messages/BatchGetMessageReactions`, `ListMessageReactions`, `GetPollVotes` | `Chat.localReactions`, `Chat.localReactors`, `Chat.localPollVoters` |

## Keyed community and publication work

### Foreground mutations

Except for the separate history owner above, [community exports](../bindings/tinkle-sdk-ffi/src/community.rs) share [Attempt](../crates/tinkle-sdk/src/community.rs): owner and store scopes, one flight per subject, retain UUID and request before dispatch, compare reconstructed bytes on explicit retry, and finish the matching slot only after the method checks below. No startup replay. Drop or error can leave the slot pending; do not substitute a changed request.

The eight [community fixtures](../crates/tinkle-sdk/tests/support/community.rs) after the first row share `exercise`. It checks wrong-owner rejection before storage or dispatch, exact stored request bytes, and duplicate suppression while busy. `PermissionDenied` leaves the request pending. After SQLite reopen, the fixture checks no automatic replay, identical bytes on explicit retry, retention after malformed replies, and slot removal on confirmation.

| RPCs | Method-specific checks | Fixture in `tests/support/community.rs` |
| --- | --- | --- |
| `Messages/DeleteHistory`, `Social/SetPostLike` | Own history only (`revoke=false`): check success, echoed operation, and completion flag; retain incomplete work. Like sends a positive post ID and explicit boolean. Covers late acknowledgment, conflict, continuation, and exact retry. | `community_scope_change_late_ack_and_exact_reopen` |
| `Messages/CreateChat` | Match the trimmed title and owner. Sort distinct non-self invitees. Returned users and missing IDs must be disjoint subsets of the request. | `community_create_group_checks_owner_and_missing_members` |
| `Messages/StartBot` | Match the private bot, sender, positive message ID and acceptance position. Verify the original command text unless a current edit is disclosed. | `community_start_bot_requires_private_message` |
| `Messages/SendReaction` | Set or remove a plain reaction. Require the exact chosen set, empty for removal. Removal cannot save to recents. | `community_reaction_set_and_remove_require_matching_message` |
| `Boosts/ApplyBoosts` | Release or assign to group/channel. Require accepted revision ≥ positive requested revision and personal revision ≥ accepted. At equal revisions require the exact target or a free, eligible slot after release. | `community_boost_release_and_assignment_check_both_revisions` |
| `Social/EditDaily`, `Social/EditPost` | The fixture checks an audience-only Daily edit with sorted IDs and a caption-only Post edit. Both reject empty edits, self-selection, oversized text, and changed pending requests. | `community_edit_daily_and_post_preserve_caption_and_audience` |
| `Social/DeleteDaily`, `Social/DeletePost` | Require a positive item ID and a decodable success reply. | `community_delete_daily_and_post_require_decoded_success` |
| `Social/SaveDailyAsPost` | Omit post audience; require positive Daily and returned post IDs. | `community_save_daily_as_post_requires_positive_receipt` |
| `Social/MarkDailySeen` | Require a positive Daily ID and a decodable success reply. | `community_mark_daily_seen_requires_decoded_success` |

The [room reply owner](../crates/tinkle-sdk/src/sending/direct/rooms.rs) consumes
updates internally. User sidecars are not part of a command result. Direct calls
can publish basic users through the directory's original scope; retained group
creation and private bot starts do not publish those profiles. A successful
command does not authorize a roster, history, or files. Room management returns
one acknowledgment or the requested invitation outcome. Retrieve current state
through its authorized owner, never by repeating an unconfirmed change.

`set_message_reaction` shares a retained slot with `Chat.replaceReactions`, which requires a cached subject. On a miss, [the community writer](../crates/tinkle-sdk/src/community/engagement.rs) reserves reaction and optional recents reads before dispatch. It checks the original wire, a visible message with matching target and ID, positive sender and body revision, and a valid reaction summary. A matching removal or target access change defeats confirmation.

For a cached subject, SQLite commits the checked message and clears the intent together. For an uncached ID, it clears only the matching intent without creating a stream or caching the receipt body. Repair requires independent visibility. Both paths recheck the owner, scope, and waiting caller before commit; [positive sidecars and sibling bodies](sdk-coverage.md#exact-acknowledgments) wait for settlement.

The [boost receipt](../crates/tinkle-sdk/src/sending/direct/boosts.rs) can have
newer owner inventory than the original acceptance. A later move or expiry
does not undo that acceptance. A room count or its revision is not an owner
snapshot. Check each room independently; an assignment never grants access to
contributors. Lost replies leave the original UUID and exact arguments in the
community slot. The pinned contract has no dedicated stale-revision rejection
that safely distinguishes a failed first execution from an uncertain attempt.
Do not retire an intent merely because the inventory has changed.

The [isolated receipt checks](../PROTO_PINNING.md#offline-boosts-receipt-checks)
exercise a distinct stale-first-execution result. It must be the sole field
in the original envelope and echo the exact UUID and expected owner revision.
The [managed writer](../crates/tinkle-sdk/src/community.rs) compares the retained
body and key under the original account and cache incarnation before removing
the intent and its origin. Rejection creates no room repairs. A journal
replacement stops settlement. A new user action requires fresh preflight
and a new UUID. These checks do not enable that response on the published pin.

`Boosts/GetBoostConfiguration` is managed by the configuration worker.
The optional policy read has at most five seconds and cannot outlive the
configuration that started it. Failure leaves the [local allowance](chat-queries.md#boost-policy)
unknown without blocking the next configuration refresh.

`Boosts/GetMyBoosts` supplies the [local owner inventory](chat-queries.md#owner-boost-inventory).
The foreground reader checks coverage independently of policy. Dispatching an
assignment withdraws the display snapshot first. The worker rereads after the
attempt, even when the reply is lost. It cannot retire the pending command.

The named contributor requests pass a local page basis or an exact account ID
to Rust. A page requires a positive room revision and strictly increasing positive IDs
within the requested limit. A continuation must differ from the supplied
token and fit a new request for that room. A negative lookup still needs a
positive room revision. A denial, malformed reply or assignment during the
read cannot stand in for a negative lookup. Room access, permissions and
privacy hints invalidate overlapping reads on that session, even without a
change in the aggregate count. The [management window](chat-queries.md#boost-contributors)
also checks continuation order and revision across requests. An access change
while the connection is initializing prevents dispatch of the old continuation.
A later denial fences outstanding replies. Neither a page nor an exact lookup
discloses billing details.

### Boost assignment

Call `TinkleClient.submitBoostAssignment(owner:ownerRevision:selection:retry:)`
only for explicit intent. Use `.group(id:)`, `.channel(id:)` or `.release`.
Set `retry` to `false` for a fresh selection and `true` only for the original
from [`localBoostChange()`](native-chat-reads.md#typed-local-reads).
Rust checks the mode while holding the assignment flight. A delayed retry
cannot start a fresh command. A new intent cannot reuse an outstanding key.
At the published pin a revision error, a matching target and even slot loss
leave the original unresolved. The [encrypted peer](../crates/tinkle-sdk/tests/support/boost_peer.rs)
checks both stale and accepted originals after reopening.

Before the first [managed assignment](../crates/tinkle-sdk/src/community/boosts.rs),
Rust checks that `GetMyBoosts` still has an eligible slot at the selected
revision. A mismatch here sends no mutation. An explicit retry instead compares
the original request bytes, even if the slot has since expired. The
[journal](../crates/tinkle-sdk-storage/src/community/boosts.rs) distinguishes
a known free slot from a legacy intent without a recorded origin. A move
must advance the owner revision; a no-op must not. A legacy retry cannot
recover a missing source room from the current inventory.

Acceptance atomically replaces the intent with independent room read work.
The [foreground scan](../crates/tinkle-sdk/src/boost_repair.rs) rotates
the selected room before dispatch so a connection-ending denial cannot
starve the other room on reconnect. A scoped miss settles only that read.
Repair settlement and the room revision, count and pin limit commit together
as comparison evidence. A repair can retire an older total but cannot issue
or renew a display grant. Only the [room status reader](chat-queries.md#room-boost-status)
can publish a visible snapshot. Neither path submits an assignment. These
checks do not establish a complete rebuild of room benefits.

The [Social command owner](../crates/tinkle-sdk/src/sending/direct/social.rs)
checks the original UUID and item kind, including the difference between
`liked=false` and an omitted decision. An edit or deletion stops the matching
armed viewer before dispatch. This is a local safety measure, not a server
deletion revision. Saving a Daily returns the historical Post ID, which can
outlive the Post. Edits, deletes, likes and seen markers do not establish
resulting item state. The [FFI refusal test](../bindings/tinkle-sdk-ffi/src/service_catalog.rs)
`community_raw_adapters_require_scoped_commands` covers all 12 raw names.

### Original non-store payment lookup

The Rust-only [LAB recovery helper](../crates/tinkle-sdk/src/billing/submission.rs)
requires an already dispatched, ambiguous `OTHER_INVOICE` record from a
protected host journal. It makes one `GetPayment` read with the original submit
UUID, not the validation UUID, payment ID or store verification selector.
It checks the active owner, configured trust and product, original invoice,
environment, currency and amount. Replacing the journal record or account
invalidates a held result. A miss never authorizes a new charge.

The [loopback fixtures](../crates/tinkle-sdk/src/billing/submission/tests.rs)
use synthetic protected records. They do not invoke a payment provider,
validate tokens, submit funds, update entitlements or expose a new JS command.

### Room management

Use [local room details, member and join-request pages](community.md) through
`Chat`. The foreground supervisor maintains them without a subscriber. A
command reads the currently disclosed actor, then checks authorization again
after initialization. The server makes the final decision. A title, TTL,
moderation or approval receipt cannot install a new roster or grant access.

### Bot settings and consent

The [human-only settings owner](../crates/tinkle-sdk/src/sending/direct/bots.rs)
checks the active account, positive bot ID, exact scope and language before
dispatch. The named byte adapters preserve field order and explicit defaults.
Command lists accept at most 100 distinct names. Language selectors support
the default empty string or a bounded language, optional script and region,
and variants (63 bytes total), without normalization or extension fallback.
Mini-app URLs require HTTPS with a plain ASCII hostname, no explicit port or
credentials. Ordered usernames use at most 100 case-insensitively distinct
ASCII names of 1–64 letters, digits or underscores. Unsupported selectors fail
locally; the server checks ownership and the full active set.

An acknowledgment never applies a command list, grants chat rights, opens a
launch target or proves current DM permission. Requested scopes may be unknown.
Only `CanMessageMe` reports the recipient's current permission. A concurrent
settings write or block invalidates held reads on that connection. A missing
reply does not authorize automatic resubmission. The [five supervised reads](community.md#human-bot-settings)
maintain local snapshots; selecting a section does not issue those reads.

### Publication submission

The [prepared exports](../bindings/tinkle-sdk-ffi/src/publications.rs) use the same completed `PreparedVisualMedia` uploads as [`sendAlbum`](#attachment-sends). No encoded audience, source, or picker handle is required for these initial submissions.

| RPC | `native_path` | `mixed_path` | Required receipt IDs |
| --- | --- | --- | --- |
| `Social/PublishDaily` | `submitPreparedPublication:Daily` | `publicationCommand:Daily:Submit` | Daily, plus Post exactly when `also_post` is true |
| `Social/PublishPost` | `submitPreparedPublication:Post` | `publicationCommand:Post:Submit` | Post only |

1. `stagePreparedPublication(owner, kind, items)` stores the whole selection without sending: one item for Daily, 1–10 for Post. [Rust](../crates/tinkle-sdk/src/publications.rs) uses owner and store scopes and a revisioned SQLite slot per kind. Restaging the same ordered draft is a no-op; a different draft or pending original conflicts.
2. `submitPreparedPublication(owner, kind, items, caption, audience, also_post)` matches every staged occurrence once, allowing reordered Posts and repeated sources. A plain caption must be under 65,536 bytes; empty differs from absent. `PublicationAudience` requires `Contacts`, `Everyone`, or `Selected` with nonempty, distinct, positive non-self IDs in supplied order. Only Daily accepts `also_post`; the Post inherits its audience. The encoded request must fit 256 KiB.
3. `Slot::binding` checks UUID, policy, caption, staged media, and wire layout before saving for dispatch. A tracked attempt sends the frozen original without invoking the direct receipt owner. RPC errors retain status with `publication request failed`; definite first-submit `InvalidArgument` or `PermissionDenied` can clear the original.
4. On submit or explicit retry, Rust validates the exact receipt and required positive IDs. SQLite compares the cache incarnation, slot revision and original bytes in one transaction before replacing the draft with the receipt. Only then can [finish_reply](../crates/tinkle-sdk/src/publications.rs) release positive live sibling bodies.

The [direct caller](../crates/tinkle-sdk/src/publications/direct.rs) makes one
attempt using caller-provided intent bytes and returns IDs only. It does not
adopt, settle or retry a prepared slot. Neither path proves current visibility.

Independent withdrawals and invalidations can survive failed settlement on the original Active scope. Reading a stored receipt never replays siblings.

For an editor that releases its picker, `localPublicationDraft` returns opaque
item handles, media kinds, a pending flag, optional published IDs and a basis.
Use that basis for `stagePublicationSelection`, `removePublicationItem`,
`submitPublicationDraft` or `retryPublicationDraft`. The [draft owner](../crates/tinkle-sdk/src/publications/draft.rs)
checks the displayed slot, including the original bytes, revision and cache
incarnation. Refresh the local draft after a change or interrupted attempt.
Only staging takes native preparation keys. Submission takes ordered handles
and typed intent. Retry takes neither media nor a replacement policy.

After interruption, inspect the slot. A pending original blocks fresh submit; `publicationCommand:Daily:Retry` and `publicationCommand:Post:Retry` take no replacements. The encoded Submit alternatives still require one known audience mode, allow packed and unpacked IDs, and reject unknown fields. Legacy stage/import checks a single source selector and exact re-encoding; retained requests must be canonical or the legacy header followed by media.

Online submission checks Active authorization on the captured connection. `publication_denial_preserves_code_and_fences_an_inflight_post_and_retry` and `withdrawal_during_capture_blocks_album_and_publication_before_write` check withdrawal. `offline_album_cannot_borrow_a_later_socket_or_retry_after_denial` checks that a later connection cannot turn offline preparation into a send.

- [Core tests](../crates/tinkle-sdk/src/publications.rs): `prepared_publications_bind_owner_order_and_retry_only_frozen_media` checks both kinds, wrong owners, reordered duplicate Post sources, pending conflicts, and redacted `Unimplemented` on submit and retry with unchanged retained bytes. `publication_validation_never_widens_or_confirms_partial_dual_receipts` rejects incomplete Daily receipts. `retry_rejects_ambiguous_retained_wire_before_save_and_redacts_rpc_errors` covers legacy Post wire.
- [FFI tests](../bindings/tinkle-sdk-ffi/src/publications/tests.rs): `typed_audience_preserves_explicit_mode_and_selected_order`, `typed_publications_reject_malformed_input_and_require_returning` (disconnected). Encoded alternatives: `submit_rejects_ambiguous_or_unknown_audience_before_admission`, `stage_and_import_reject_ambiguous_or_unknown_sources_before_admission`, `publication_inputs_preserve_video_selectors_and_mixed_audience_id_order`.
- [Reopen fixture](../crates/tinkle-sdk/tests/support/publications.rs): `publication_loss_reopen_inspect_explicit_retry_and_receipt` exercises Post submission and **imported** Daily retry. [Prepared reply tests](../crates/tinkle-sdk/src/publication_reply_tests.rs) cover both kinds and sibling delivery. The [connected FFI tests](../bindings/tinkle-sdk-ffi/src/publications/tests/connected.rs) start from empty durable slots, check first Daily, dual and Post requests, reopen after a dropped waiter and compare every retry byte.

## Sends, actions, and files

### Authored text

`Messages/SendMessage` — [authoredSendRetry](../bindings/tinkle-sdk-ffi/src/authored_sends.rs#L132) → [retry_authored_send](../crates/tinkle-sdk/src/sending/authored.rs#L295). Store scope, matching owner principal, target, lane, job, and displayed revision. [resume_scoped](../crates/tinkle-sdk/src/sending.rs#L916) needs an open generation to dispatch, not an independent Active-owner check. Explicit retry uses frozen keys and bytes only for prepared, unconfirmed (including dispatching), or transient work. Records dispatch before I/O; validates disclosed target, IDs, sequence, and schedule. Withheld and pending are not history. No token on this export; rediscover after drop. Poll uses a different RPC.

**[Tests](../crates/tinkle-sdk/tests/authored_sends.rs):** `lost_reply_reopen_exact_retry_withheld_success_and_terminal_cas`, `scheduled_pending_and_withheld_results_never_become_history_or_allow_rekey`, `deployment_and_account_changes_do_not_inherit_authored_jobs`. **Open:** same-owner replacement during delivery and cancellation between receipt and hydration. See [authored sends](authored-sends.md).

### Attachment sends

The [scoped chat commands](../bindings/tinkle-sdk-ffi/src/chats/attachments.rs)
consume ordered, completed preparations from the current enrollment. The
application supplies opaque picker handles; the native provider resolves each
batch once. `localAttachment` returns the operation, revision, state and retry
eligibility without a request. Check, retry and cancel compare that exact
operation and revision. If the lane has changed, reread rather than acting on
its replacement. [Original selector import](../crates/tinkle-sdk/src/sending/attachments.rs)
requires a drained writer, independently verified scope and a matching receipt
before conditional removal. It never constructs a send from keys alone.

[Attachment exports](../bindings/tinkle-sdk-ffi/src/attachments.rs) → [attachment lanes](../crates/tinkle-sdk/src/sending/attachments.rs). Store scope plus matching Returning enrollment, principal, deployment, and target; lane identity includes enrollment handle/epoch. SQLite retains the pointer, job, and keys. [Action dispatch and reduction](../crates/tinkle-sdk/src/actions.rs#L996) record dispatch before sending, bind status to target and ordered keys, and check revision and lifecycle before storing evidence. An RPC failure can leave unconfirmed work. Retry only prepared requests; dropping a waiter is not `CancelSend`.

- `Messages/SendAlbum` — `sendAlbum(owner, target, items)` takes a positive `AlbumTarget.User` or `Room` and 2–10 ordered `PreparedVisualMedia.Photo` or `Video` items. Each declares a positive file ID and optionally a different positive thumbnail ID with dimensions 1–320. Repeated sources keep their positions. No single-item fallback, inline bytes, or upload authorization. The encoded `mixed_path`, `sendMedia`, checks total bytes and exact re-encoding; one descriptor there selects `Messages/SendMedia`.
  - `send_chat_media` returns an existing nonterminal media lane's state without replacing it. Otherwise Rust freezes an immediate job with ordered keys and attempts it once. `FfiOutgoingState` can reflect retained state after an RPC error, not delivery of the supplied items. `retryAttachment:Media` dispatches only prepared non-selector work without new sources; terminal state returns locally, and uncertain work needs query or cancel.
  - [FFI tests](../bindings/tinkle-sdk-ffi/src/attachments/tests.rs) check targets, item order and thumbnails. The [encrypted first dispatch](../bindings/tinkle-sdk-ffi/src/attachments/tests/connected.rs) covers held responses, denied and unavailable outcomes, reordered receipts and a commit winning cancellation. The [attachment fixture](../crates/tinkle-sdk/tests/support/attachment_sends.rs) checks offline preparation, two explicit retries and one dispatch.
- `Messages/SendMedia` via `sendSticker` requires one matching sticker asset/version with metadata. **Managed** `Stickers/SaveRecentSticker` — [send_chat_sticker](../crates/tinkle-sdk/src/sending/attachments.rs) attempts the [positive sticker ID](../crates/tinkle-sdk/src/services.rs) on the Returning lookup caller only after `ActionSucceeded`. It awaits but ignores the result. No separate durable retry or follow-up from later status recovery; drop may skip the save.
  - [Sticker fixtures](../crates/tinkle-sdk/tests/support/attachment_sends.rs): `save_recent_sticker_follows_committed_send_once` and `save_recent_sticker_denial_preserves_send_success` check committed success during the save and after reopen, even on `PermissionDenied`. `failed_sticker_send_skips_save_recent_sticker` and `sticker_lost_reply_reopens_without_lookup_or_resend` check no save after failed or interrupted submission. `save_recent_sticker_interruption_preserves_send_and_reads_back_once` drops the waiter after dispatch, reads back the exact version and verifies the single send and save after reopen.
- `Messages/GetSendStatus`, `Messages/CancelSend` — [chat_attachment](../crates/tinkle-sdk/src/sending/attachments.rs#L315) returns terminal state locally; prepared query is local and prepared cancel changes SQLite. Otherwise query or request cancellation using retained selectors. Selector-only imports cannot send. A cancel reply cannot remain pending but may report processing or success. Hint changes can cause one extra full-job read, not another cancellation. [Selector test](../crates/tinkle-sdk/tests/support/attachment_sends.rs#L17): `selector_only_rejects_reordered_receipts_and_accepts_withheld_cancel_decision` ends in success, not cancellation. [Core tests](../crates/tinkle-sdk/tests/domain_actions.rs): `lost_album_and_single_send_recover_current_bodies_and_all_ordered_receipts`, `delayed_action_status_is_fenced_by_account_replacement`. **Open:** interrupted remote cancel and confirmed cancellation through both attachment lanes.

### Sticker catalog commands

The [catalog commands](../crates/tinkle-sdk/src/chats/sticker_commands.rs) take a displayed library revision for installation and the shared pack order, and an owned pack revision for edits and publication. Pack order has no server CAS field: the local revision fences stale selections, but the server checks the current set, not the previous order. Pins always carry their displayed versions. Create returns only identity and revision; other commands return confirmation, not a new snapshot. Refusal, loss and cancellation never trigger another mutation. Observe committed library changes and check current owner disclosures before offering another action.

### Scheduled cancellation

[Schedule inspection](../crates/tinkle-sdk/src/sending/schedules.rs) is local.
An explicit lookup verifies the original key and target; only a pending result
can authorize a new change. The [change journal](../crates/tinkle-sdk-storage/src/authored_outbox/schedules.rs)
consumes the displayed revision before dispatch. [Interrupted change tests](../crates/tinkle-sdk/tests/authored_schedules.rs)
cover restart, omissions, conflicting evidence, processing and terminal dismissal.

The [named adapters](../bindings/tinkle-sdk-ffi/src/services.rs) preserve the original
request for Rust validation. `messagesCancelScheduledMessages` accepts explicit job
IDs for one target. It can return more members of a selected album, or omit a job.
After an uncertain outcome, `messagesGetScheduledMessages` accepts the original
IDs or signed submission keys. An empty result is not cancellation or delivery.
Do not dismiss the local submission or repeat it on that basis. The
[host fixtures](../crates/tinkle-sdk/src/sending/scheduled_tests.rs) exercise
explicit recovery after loss and reject inconsistent terminal album decisions.

### Photo and asset actions

For an existing profile replacement, `localProfilePhotoIntent(owner, jobId, request)` checks the original request bytes and returns a [single-use native operation](../bindings/tinkle-sdk-ffi/src/photo_replacement/operation.rs). Read `state()` locally. `retry()` submits only an undispatched preparation; `discard()` removes only that preparation from durable storage. `check()` queries the original operation. `cancel()` requests a decision for unresolved dispatched work. Consume one action per inspection and inspect again after a conflict. Acceptance does not establish current gallery selection or file access.

`adoptProfilePhoto(record)` requires a drained writer and independently protected original owner, trust, endpoint, wire epoch, database identity and cache incarnation. [Rust](../crates/tinkle-sdk/src/actions/profile_operation.rs) checks the record against the enrolled owner and retains the original bytes and nonterminal progress without sending. An absent mirror does not authorize submission. Keep the protected record on conflict, unknown origin or interrupted adoption. Do not pass the record or operation handle to application JavaScript.

Under `tinkle_async_actions`, the [typed exports](../bindings/tinkle-sdk-ffi/src/photo_replacement/visual.rs) separate local preparation from first dispatch. Both return `VisualActionSummary` (job ID, local revision, and outgoing state), not a server revision, disclosed body, or file grant.

1. `sendingEnqueueVisualAction(owner, job_id, command)` checks the Returning enrollment, principal, deployment, and SQLite scope. Job IDs are 1–256 bytes and cannot start with `authored:`. Rust stores the validated command and original keys or returns an identical job's retained state. **Enqueue does not dispatch** and needs no live socket.
2. `sendingDispatchVisualAction(owner, job_id, revision, command)` requires the same method, target, payload, cache incarnation, and displayed revision in `ActionPrepared`. The [visual writer](../crates/tinkle-sdk/src/actions/visual.rs) checks Active on the original Returning generation before network dispatch. It records dispatch before submitting the stored bytes, not a replacement. Concurrent attempts can return `Busy`; changed or already dispatched jobs conflict. `visual_denial_settles_unconfirmed_and_preserves_redacted_rpc` verifies settlement can retain a denial code after withdrawal without returning the peer's text.

| RPC | `VisualActionCommand` case for both steps | Encoded `mixed_path` | [Request and receipt checks](../crates/tinkle-sdk/src/actions.rs#L534) |
| --- | --- | --- | --- |
| `Messages/EditChatPhoto` | `EditChatPhoto` | `sendingEnqueueChatPhoto` | Positive chat and actor-wide operation IDs; file shorthand or full photo, not removal. |
| `Channels/EditPhoto` | `EditChannelPhoto` | `sendingEnqueueChannelPhoto` | Positive channel ID, request UUID, same photo choices. |
| `Account/SetProfilePhoto` | `SetProfilePhoto` | `sendingEnqueueProfilePhoto` | Request UUID, static PNG/WebP, positive expected revision. Successful gallery revision must be at least that high. |
| `Stickers/CreateStickerAsset` | `CreateStickerAsset` | `sendingEnqueueCreateAsset` | Request UUID and source. Custom emoji requires 1–64 bytes of fallback text; stickers omit it. |
| `Stickers/UpdateStickerAsset` | `UpdateStickerAsset` | `sendingEnqueueUpdateAsset` | Request UUID, positive asset ID and expected version. Require source or fallback (present empty differs from absent). Source replacement advances the version; a metadata-only no-op can retain it. |

These commands declare completed uploads without inline previews. Profile and [asset metadata](../crates/tinkle-sdk/src/services.rs#L1012) declare strict lossless v1; assets allow PNG, WebP, or animated WebP with duration and frame count. Optional thumbnails need a distinct positive file ID and dimensions 1–160 for photos or 1–128 for assets. Server rights and content checks still apply.

For a group photo, [lost replies](../crates/tinkle-sdk/tests/domain_actions/chat_photo.rs)
recover by the original chat and numeric operation. A key collision rejects the
local input; it does not give that job permission to query or cancel the winning
operation. Status success alone never restores a cached photo. A direct status
read can disclose the original photo only after checking the current group.

For a channel photo, SQLite [reserves the actor's request UUID](../crates/tinkle-sdk-storage/src/authored_outbox/profile_photo.rs)
under the original trust scope. Discarding the job does not free its UUID.
An older retained job can supply the original key during migration; a job
discarded before migration cannot. Conflicting retained claims do not select
a winner. Do not switch to a direct Get or Cancel to bypass a rejected or
disposed claim. A hint with no matching retained operation cannot authorize
a lookup or advance recovery.
Direct `GetPhotoUpdate` exposes only the validated status: a channel and UUID
alone cannot prove the original main file or current photo. The retained
reader checks an optional body against the original source before reducing
the receipt. Neither result authorizes file retrieval.

Sticker create and update share an actor-scoped UUID namespace. A keyed
direct call requires SQLite and an active Returning owner. The SDK retains
the original bytes before sending, including field order. After a lost reply,
query the original UUID with no asset ID for a create, or with the original
asset ID for an update. Never substitute a newly accepted ID or current head.
An ambiguous submission or cancellation does not authorize a retry. A
confirmed UUID collision cannot authorize Get or Cancel for the winning
request. The [recovery fixture](../crates/tinkle-sdk/tests/domain_actions/asset_change.rs)
uses reopened databases for both decisions. Synchronous unkeyed metadata
edits do not acquire a recovery UUID.

The [encoded enqueue alternatives](../bindings/tinkle-sdk-ffi/src/actions.rs) take request bytes and a job ID, not a displayed owner. Generic `sendingResume` is separate from the typed compare-and-dispatch step. After interruption inspect retained state; dropping a waiter does not cancel a domain action. Once dispatched, use [status or cancellation](native-adapters.md#durable-status-and-cancellation-8--actionsrun_action), not resubmission. Those eight dependencies remain compatibility-only.

- [FFI tests](../bindings/tinkle-sdk-ffi/src/actions/tests/visual.rs): `five_commands_preserve_keys_targets_and_original_versions` checks all five stored requests, disconnected dispatch, and mismatches. `wrong_owner_bootstrap_and_invalid_commands_do_not_create_work` checks rejection without jobs. [Encoded test](../bindings/tinkle-sdk-ffi/src/actions.rs): `profile_adapter_preserves_request_and_rejects_unknown_fields`.
- [Typed dispatch](../crates/tinkle-sdk/src/actions/visual_tests.rs) checks exact bytes, busy overlap, pending versus interrupted dispatch, and no second submission. [Connected FFI tests](../bindings/tinkle-sdk-ffi/src/actions/tests/visual/connected.rs) hold initial submissions through settlement for all five commands. [Shared action tests](../crates/tinkle-sdk/tests/domain_actions.rs) cover original keys, cancellation, invalid inputs and replacement metadata.

For protected room and channel photos and sticker asset changes, use
[VisualJobWrite](../bindings/tinkle-sdk-ffi/src/photo_replacement/visual_job.rs)
to mirror the exact preparation before consuming its intent. Reopen requires
the original trust, endpoint, database, incarnation, selector and request.
Importing an independently authenticated older record permits status or
cancellation, never first dispatch. The displayed snapshot binds the action
to a local revision. A successful sticker result may withhold its original
asset reference; a new catalog head cannot substitute for it.

### Protected profile photo writes

`prepareProfilePhotoWrite` binds a completed upload and displayed gallery revision to
the admitted owner. Rust creates both identifiers and claims the outstanding slot
in a [SQLite transaction](../crates/tinkle-sdk-storage/src/authored_outbox/profile_photo.rs).
The [native provider](../bindings/tinkle-sdk-ffi/src/photo_replacement/operation.rs)
can save the original record before consuming the write. A missing or changed
mirror cannot authorize a retry. Only an exact prepared operation may submit.

Use `reopenProfilePhotoWrite` for an existing mirror. `adoptProfilePhoto` accepts
independently proven records after competing writers have drained; it does not
send. A successful status lookup withdraws the gallery for a current read.
The historical receipt is neither a gallery snapshot nor a new expected revision.
The [held-write tests](../crates/tinkle-sdk/src/actions/visual_tests/profile_lookup.rs)
cover a caller leaving before SQLite commits.

### Representation refresh

`Channels/GetChannels` — [mediaRefreshRepresentation](../bindings/tinkle-sdk-ffi/src/actions.rs#L296) → [current_photo_room](../crates/tinkle-sdk/src/representation_refresh.rs#L161). This photo lookup is separate from the [named Returning unary](native-adapters.md#named-unaries). It uses store scope and base raw admission. A kindless chat photo probes channel first; only empty results permit a group lookup within the same budget. Check room kind/ID, photo/file, positive representation revision, and thumbnail before fenced SQLite hydration. Returns encoded `Any`, not file access. No retry on error; drop need not stop commit.

**[Tests](../crates/tinkle-sdk/tests/room_photo_refresh.rs):** `kindless_photo_refresh_preserves_identity_and_never_bypasses_errors`, `delayed_group_or_channel_photo_is_fenced_before_cache_publication`. **Open:** cancellation between probes and host use after replacement.

### Upload and abort

**Managed** `Files/BeginUpload`, `Files/GetUploadStatus`, `Files/UploadPart`, `Files/CompleteUpload` — [filesUploadPath](../bindings/tinkle-sdk-ffi/src/transfers.rs#L477) → [UploadManager](../crates/tinkle-sdk/src/files.rs#L1533). [TransferScope](../crates/tinkle-sdk/src/files.rs#L859) captures lifecycle and live generation; durable claim requires known principal and SQLite, not an explicit displayed owner. `TransferControl` or owner loss interrupts local work. Resume explicitly with identical input; retained disk work may finish.

1. Freeze the source, check bounds and the declared digest, and compare or create the exact Begin and digest proof before network use. Returning clients serialize the original upload across handles. A completed response skips parts.
2. Bind active ID and geometry. [Status pages](../crates/tinkle-sdk/src/files.rs#L1143) check size, part size, ordered ranges, and token cycles. Server ranges, not local checkpoints, suppress parts. Hash each missing part and check index echo.
3. Complete with the source digest. Reconcile ambiguous parts or completion against status. A missing acknowledgement never initiates a second mutation. Check positive file ID, size, and digest before saving completion.

The [path tests](../crates/tinkle-sdk/tests/file_path_regressions.rs) cover
authoritative ranges, changed sources, option presence and missing storage.
[Encrypted transfer tests](../crates/tinkle-sdk/src/files/transfers/tests.rs)
cover competing writers, partial ranges, contradictory pages, interruption,
refused aborts and ambiguous completion.

An upload without an enrollment scope is quarantined. The native-only
[adoption operation](../bindings/tinkle-sdk-ffi/src/transfers/upload_origin.rs)
requires independent evidence of the original deployment, owner, enrollment
namespace, wire epoch, database, incarnation, Begin options, source digest and
known session/file identifiers. It rotates the checkpoint token and retains
negotiated geometry. It does not transmit a request. Without that evidence
leave the original untouched; never derive ownership from the current login.

**Explicit controls.** In addition to status reconciliation during upload, [checkFileUpload](../bindings/tinkle-sdk-ffi/src/transfers/progress.rs)
can request `Files/GetUploadStatus` for a retained upload. `abortFileUpload` requests `Files/AbortUpload` and
reserves the displayed transfer and revision before one abort. A canceled
waiter never implies server abort. `checkFileUpload` can reconcile a lost
acknowledgement, including completion winning the race. Only proven
non-dispatch or a definitive refusal releases an unsuccessful reservation. The
[local snapshot and subscription](../crates/tinkle-sdk/src/files/transfers.rs)
report confirmed bytes, total bytes and artifact availability separately.
Only confirmed upload ranges or durable download prefixes count as progress.

### Protected downloads and viewing

[MediaReference](../crates/tinkle-sdk/src/files/viewer.rs) binds a message,
profile or room photo, exact sticker version, Daily or Post to its authorized
source. Only an explicit command can start a transfer. Final delivery checks
the reference again after the last range. A local copy is not an access grant.
On success, `openMedia` and `downloadMedia` record the verified size in
`TransferControl.progress()`. They do not count bytes before final delivery.
The native renderer owns a private copy and a single-use lease. Claim checks
the URI, 30-second deadline, size, digest and current scope. One invalidation
wait spans presentation; stop, waiter loss or runtime shutdown revokes it.
After claim, the issuing runtime keeps watching for withdrawal and publication
expiry even when the renderer cannot poll its waiter.
An exact sticker view subscribes before looking up its asset. Catalog invalidation,
an omitted exact pin or a representation change can discard the private copy
without waiting for another screen read. A message sticker is a different grant:
the current message and its body revision, not a catalog membership, identify
the file. Losing an owned head does not authorize a newer pin or retarget a message.
The generated native `claim` method assumes that lease holders are trusted
native code. The renderer bridge must keep both the lease and its private path
out of the application-facing API.

[Publication access](../crates/tinkle-sdk/src/publication_viewer/access.rs)
arms invalidation before reading the exact item. Viewer, kind and item
removal floors survive reopen, independent of recipient progress. A gap
requires another authorized read. See [held reads and playback](../crates/tinkle-sdk/src/files/transfers/tests/viewer.rs)
and [expiry and removal](../crates/tinkle-sdk/src/publication_viewer/access_tests.rs).

## Foreground refresh and reconciliation

- **Managed** `Help/GetConfig`, `Help/GetAppConfig` — [startForegroundSync](../crates/tinkle-sdk/src/cloud.rs#L45) enables the [configuration worker](../crates/tinkle-sdk/src/cloud_config.rs#L168). Active Returning owner, matching principal, and SQLite. Fetch together; validate expiry and endpoints, unique nonblank feature names and setting keys. Missing app body requires a matching cached validator. Commit both under principal/deployment; freshness is generation-local. Refresh on hints or expiry; failure retries without validator after 2 seconds, doubling to 60. Generation closure, revocation, or owner loss stops the loop, not necessarily an admitted commit. [Fixture](../crates/tinkle-sdk/tests/support/cloud_config.rs): `startup_hint_ttl_and_reconnect_use_only_the_current_owners_durable_body`; [validation](../crates/tinkle-sdk/src/cloud_config.rs#L282): `absent_body_with_no_validator_is_not_an_empty_or_synced_config`. **Open:** interrupted paired writes and malformed service data over the host path.
- **Managed** `Messages/ListMessageChanges` — [Client::reconcile_now](../crates/tinkle-sdk/src/client.rs) captures the application epoch and source revision before listing targets. An empty list needs no connection. Otherwise one `MessageReadScope` checks principal, original socket, and lifecycle before each target and at return, including Active authorization for Returning. Scope loss fails the pass. Individual target failures need not: inspect target status and failure events.
  - `reconcile_target_until` needs a live manager and known principal. It validates [page sequence](../crates/tinkle-sdk-schema/src/sync.rs) and commits cursor progress by shard with SQLite projection when configured. Retry-class page errors get up to two retries (200/400 ms); unknown continuation gets one bounded repage.
  - [ReconcileClaim](../crates/tinkle-sdk/src/sync.rs) shares ownership with admitted checkpoint writers. On cancellation the last holder releases only the matching generation and claim, marks it failed, attempts a failure event, and reschedules dirty demand or leaves it for the sweep. A writer can still commit before release. **Claim tests:** `dropping_pending_journal_read_allows_explicit_retry_on_same_manager`, `cancelled_run_keeps_claim_until_admitted_writer_exits`, `stale_drop_cannot_release_retracked_target_or_consume_its_hint`.
  - [Pass tests](../crates/tinkle-sdk/tests/client_integration.rs): `reconcile_now_refreshes_tracked_targets`, `reconcile_now_cannot_continue_on_a_replacement_account` (one request, `Sync`, no second target), `unknown_more_does_one_bounded_repage_then_stops`. [Schema](../crates/tinkle-sdk-schema/tests/sync_conformance.rs): `changes_page_rejects_violations`; [projection](../crates/tinkle-sdk/tests/representation_reconcile.rs): `encrypted_representation_pages_preserve_membership_or_stop_progress`. **Open:** native task cancellation during a commit and delivery after same-owner reconnect. These tests do not qualify production Updates recovery.

## Host-managed byte workflows

These links require the adjacent `messenger-mobile` checkout. The named Returning adapters supply transport, not the host policy. Evidence below is Swift source and fixtures, not Android parity or installed runtime evidence.

### Account workflows native handoff limits

The [Swift cache selector](../../messenger-mobile/modules/react-native-tinkle-sdk/ios/TinkleSession.swift)
refuses to allocate a replacement cache when retained enrollment lacks its cache
receipt. [ProtectedCache](../../messenger-mobile/modules/react-native-tinkle-sdk/ios/ProtectedCache.swift)
checks database identity and sidecars; [host fixtures](../../messenger-mobile/modules/react-native-tinkle-sdk/tests/authorization/Host.swift)
exercise protection rejection and profile/revision listener cleanup, while
[CacheHost.swift](../../messenger-mobile/modules/react-native-tinkle-sdk/tests/authorization/CacheHost.swift)
reopens an original cache and real WAL after process exit. These are host and
synthetic-provider checks, not actual app storage or final-scheduler acceptance.

The [Android scratch host](#android-account-workflows-scratch-host) has separate
build, linkage, original protected restore, Linked Devices, and device delivery gates.

### Group media

The [native endpoint](../bindings/tinkle-sdk-ffi/src/group_membership/media.rs) uses
[Rust media planning](../crates/tinkle-sdk/src/group_membership/media.rs). Call
`mediaPlan` with the requested local sources after permission. The provider gathers
a full relay-only offer for those streams. `negotiate` consumes the plan, binds
MIDs to participation and source, and returns only the accepted subset. A lost
exchange requires a fresh generation unless the identical in-flight retry succeeds.
Check `permitsTrack` before and after applying an effect. Report only actually
published local MIDs with `reportMedia`. Stop locally on revocation, even when
reporting fails. No offer, relay, session or mapping belongs in an application view.

Both direct and group endpoints have [presentation controls](../crates/tinkle-sdk/src/presentations.rs).
Capture consent, matching start admission and an independently authorized list are
separate requirements. Stopping withdraws that admission before the transport wait.
Relisting cannot recreate consent. These operations do not provide an OS capture implementation.

The [generated effect owner](../../messenger-mobile/modules/react-native-tinkle-sdk/scripts/authorization-ios/CallEffects.swift.in)
imports an eligible protected membership before handing a new peer to the
[native video provider](../../messenger-mobile/modules/react-native-tinkle-video/ios/NativeVideoPeer.swift).
The client claims a native ticket once, on the same owner, call kind and
endpoint, within 60 seconds and before the earliest relay expires. Expiry
still revokes a claimed peer. Restart retires older reports and track routes.
The UI sees a display revision and renderer names, never the session or MIDs.
The installed `GroupCallNative` and `GroupCallController` adapters are separate
dependencies of the existing artifact.

[Joined-room tests](../crates/tinkle-sdk/tests/support/group_membership.rs)
exercise lost joins and answers, private denial, rank checks and leave after
rejoin. [Presentation tests](../crates/tinkle-sdk/src/sending/group_command_tests.rs)
cover loss of access on other replies and an interrupted Stop.
The [direct fixture](../crates/tinkle-sdk/tests/support/direct_calls.rs) checks
consent, presenter identity, duplicate presentations and revision regression.
Provider fixtures substitute capture and signaling effects; no OS permission,
network media session or physical rendering is proven.

### Private billing

The [typed LAB client](../crates/tinkle-sdk/src/billing/workflow.rs) adds
`local_billing_details()` without changing `local_billing_summary()` or its
record layout. Both use the same chat revision, account, deployment, cache and
active session lease. Only the foreground sweep fetches history for display.
Each listed settlement time requires an exact receipt for the same payment;
a missing receipt is unknown, never a zero time or permission to refund. Older
databases acquire empty receipt and occurrence tables transactionally. Receipt
rows disappear with history, while a scoped digest rejects a changed occurrence
after withdrawal. Reopening without a revalidated session returns no private
history, not an empty list. Expiry hides benefits independently of settlements.

`lookup_invoice` is explicit and read-only. `reserve_premium` requests a new
Apple quote without claiming it. `buy_premium` takes the reviewed invoice ID
or `None` for a new purchase. A released or replaced quote cannot authorize
a new reservation, and a new purchase cannot adopt a competing quote. Both
paths recheck the exact invoice against fresh eligibility before claiming it.
The provider shows the actual store terms. `review_refund` cannot submit. `confirm_refund`
requires the displayed revision, matching amount, product, invoice and settlement
instant, and a second exact receipt. The [settlement selection](../crates/tinkle-sdk-storage/src/billing_summary.rs)
is scoped to the ledger epoch and live session. An unrelated message commit
can invalidate a display snapshot without invalidating a refund. Withdrawing
and reinstalling the same settlement does invalidate a pending confirmation.
A linked refund lookup cannot authorize
retry. Only authoritative absence by the original create UUID, unchanged
protected bytes and renewed confirmation can release that request again.

Register a single native `LabBillingDevice` per owner and isolated LAB
deployment. Its journal must be exclusive, insert-only, protected and stable
across restarts. Do not switch writers over unresolved classic records without
an audited handoff of keys and markers. The native adapter must fence the lease
before retirement and must not retain its client. An unavailable journal is
not absence. New evidence may be supplied only by verified native transactions.
`redeliver_purchase` never launches a purchase; it can verify a new owner-bound
occurrence or query the protected original UUID. An unbound first observation
is inadmissible; explicit `restore_premium` asks the service to establish prior
ownership. A pending or terminal nonpurchase does not authorize finish.
Verified processing is protected before the idempotent finish callback, and a
separate completion marker suppresses subsequent finish. A provider without an
independent delivery acknowledgment must decline finish. Synthetic callbacks
exercise this boundary, not real fulfillment, store accounts or provider approval.

[Private ledger receipts](../crates/tinkle-sdk/src/sending/direct/payments.rs) validate the original wire for typed, raw and named native calls. The SDK requires LAB snapshots. A held lookup that loses its scope or overlaps a later billing command cannot authorize retry, even if the old reply says `NotFound`.

`CreateInvoice` returns only a quote. [Checkout](../crates/tinkle-sdk/src/billing/checkout.rs) checks the reservation against fresh coverage, the selected product and the original deadline. Only a fresh `ClaimStoreCheckout` response can supply a one-shot launch permit. An empty duplicate response or an unresolved checkout does not permit a launch. The typed client refuses to send another command for already journaled inputs.

`CreateRefund` needs an explicit confirmation and a second matching other-invoice receipt, including amount, revision and settlement time. A linked refund or original UUID is resolved through `GetRefund`. Only a definitive miss and renewed confirmation permit reuse of the original request. Pending acceptance is not reversal.

`VerifyStorePurchase` retains the UUID, intent and signed evidence before dispatch. [Store processing](../../messenger-mobile/modules/react-native-tinkle-sdk/ios/PremiumStoreKit.swift) requires verified sandbox/Xcode evidence and the owner’s token binding. Redelivery on iOS only looks up the original UUID. The separate native exact-retry decision requires both an authoritative miss and the unchanged protected record. A verified historical occurrence is not current coverage. Pending and not-completed results do not finish the transaction.

[Scripted Rust hosts](../crates/tinkle-sdk/src/sending/payment_command_tests.rs)
and the [linked Swift consumer](../../messenger-mobile/modules/react-native-tinkle-sdk/tests/storekit/CheckoutHost.swift)
use synthetic evidence. The latter distinguishes a lost verification reply,
interrupted finish and a missing final marker. Its acknowledgment behavior
does not apply to the [opt-in StoreKit provider](../../messenger-mobile/ios/Tinkle/LabStoreProvider.swift).

## Rust call coordinators

### Direct calls

[Direct exports](../bindings/tinkle-sdk-ffi/src/direct_calls.rs) use [Commands](../crates/tinkle-sdk/src/direct_calls.rs) with owner and store scopes. SQLite retains a dial or selected ID, not peer credentials. The [direct fixture](../crates/tinkle-sdk/tests/support/direct_calls.rs) `direct_call_lost_dial_engine_receipt_redelivery_and_socket_fence` covers wrong owner, discovery, lost dial, signal checks, replacement, and terminal races. It is caller-side evidence, not every branch below.

- `Calls/StartCall`, **managed** `Calls/GetCallConfiguration` — a new non-self dial checks profile, media, and signal limit, persists a keyed request before sending, and selects a positive ID. A pending dial allows lookup by its original key only. A miss never sends another invitation, even within the first-use window. Drop can leave the dial pending.
- `Calls/AcceptCall`, **managed** `Calls/AcknowledgeIncomingCall` — [answer](../crates/tinkle-sdk/src/direct_calls.rs) checks exact call, callee, profile, unexpired ringing, and configuration. Acknowledge before selection and accept. Validate the returned session; on accept error reread state and, if connecting/active, the private connection rather than resending. Drop may leave selection.
  - [Answer tests](../crates/tinkle-sdk/tests/support/direct_calls.rs): `answer_acknowledges_before_accept_and_opens_fresh_callee_lane` checks RPC order and a fresh callee lane without restart. `answer_denied_acknowledgement_never_selects_or_accepts` stops at acknowledgment; `answer_denied_accept_releases_selection_without_unauthorized_readback` checks release after a denied accept. [Interrupted answer](../crates/tinkle-sdk/src/sending/call_command_tests.rs) drops configuration and acknowledgement waiters, rejects a competing win and reads back a lost acceptance on the private lane.

The admitted client exposes `dialDirectCall`, `acceptDirectCall`, `cancelDirectCall`, `declineDirectCall`, `hangUpDirectCall` and explicit `resumeDirectCall`. These return shared display results, not participation or capture permission. Resume is lookup-only. The [linked Swift host](../../messenger-mobile/modules/react-native-tinkle-sdk/tests/authorization/PhotoObservationHost.swift) exercises these commands, a mismatched exact reply and retired hangup. No control is a screen load or observer. The independent local call list uses chat revisions.
#### Typed discovery and terminal actions

The [summary exports](../bindings/tinkle-sdk-ffi/src/direct_calls.rs) require positive owner and supplied call IDs. [Commands::while_active](../crates/tinkle-sdk/src/direct_calls/control.rs) checks the original Active socket, enrolled owner, store, and lifecycle on each poll and before success. Returned RPC errors keep status with `direct call request failed`. The encoded alternatives return protobuf and do not use this wrapper. The table below describes SDK alternatives, not application triggers. The admitted call host observes [committed active calls](../crates/tinkle-sdk/src/updates/calls/lists.rs) instead of invoking discovery.

| RPC | `native_path` | `mixed_path` | Dispatch condition |
| --- | --- | --- | --- |
| `Calls/ListActiveCalls` | `discoverDirectCallSummary` | `discoverDirectCall` | Neither exact nor selected ID available |
| `Calls/CancelCall` | `finishDirectCall:Cancel` | `finishDirect:Cancel` | Selected caller, live ringing, no lane |
| `Calls/DeclineCall` | `finishDirectCall:Decline` | `finishDirect:Decline` | Callee, live ringing, no lane |
| `Calls/EndCall` | `finishDirectCall:End` | `finishDirect:End` | Selected connecting/active call, matching role and same-socket private session via `DirectSignalLane` |

`DirectCallSummary` carries call and participant IDs, `u64` revision, requested voice/video, optional creation time, participant media flags, and `Ringing`, `Connecting`, `Active`, or `Ended` state. Timestamps are checked and truncated to milliseconds; ringing and connecting require expiry. Ended omits live media and reports the server reason, optional end time, and optional duration. Unspecified (`Undisclosed`) differs from an unrecognized reason (`Unknown`). No session credentials or signaling payload are returned.

- `discoverDirectCallSummary(owner, exact, known)` returns at most one summary. **Managed** `Calls/GetCall` checks an exact ID first, then a selected ID if no exact ID was supplied. Otherwise `discover` validates all list rows (≤256, unique IDs, participant, profile, revision, media, and state), skipping expired ringing/connecting and ended rows. Prefer the first live incoming invitation, then the first other eligible row. Only an empty selection permits a known-ID lookup or `None`. No selection write or retry. [Regression](../crates/tinkle-sdk/tests/support/direct_calls.rs): `incoming_call_cannot_hide_a_malformed_or_duplicate_row`.
- `finishDirectCall(owner, call, intent, lane)` serializes read, dispatch, and readback on the socket. An already ended call releases matching selection without a mutation. After dispatch, confirmation requires an ended readback with higher revision and unchanged call ID, participants, requested media, and creation time. Both paths retire only the [matching lane](../crates/tinkle-sdk/src/direct_calls/terminal_tests.rs). Rediscover after interruption.
  - [SQLite](../crates/tinkle-sdk-storage/src/direct_intent.rs) reserves `(call ID, intent)` against the current selection revision before dispatch. The account/deployment journal admits 256 original shared observations; saturation refuses new attempts, not settlement. Definitive RPC refusal removes only that pair. Ambiguous entries survive socket loss and reopen. An ended read must follow every retained observation. Release compares the selection revision and commits with removal of the attempts. A later recovery read captures its own revision.
  - [Terminal tests](../crates/tinkle-sdk/tests/support/direct_calls.rs) cover role checks and duplicate suppression. [Interrupted decline](../crates/tinkle-sdk/src/sending/call_command_tests.rs) reopens SQLite after losing a reply and checks stale and mismatched readbacks without redispatch.
- [Core checks](../crates/tinkle-sdk/src/direct_calls/control.rs): `late_success_requires_original_active_owner_and_socket`, `denial_preserves_rpc_status_without_peer_text`, `exact_identity_and_terminal_revision_must_match` (helper-level identity and revision checks).
- [FFI tests](../bindings/tinkle-sdk-ffi/src/direct_calls/tests.rs): `summary_round_trips_identity_media_and_deadlines`, `terminal_summary_uses_server_outcome_not_intent`, `malformed_summaries_fail_closed`, `typed_methods_reject_invalid_ids_and_missing_sessions`.

### Direct peer lane

[Lane](../crates/tinkle-sdk/src/direct_calls/signals.rs) inherits direct scope. Session, cursor, and reports are in memory. `retire`, replacement, and socket loss invalidate use; dropping one operation does not retire the lane. The direct fixture above supplies positive and negative evidence where noted.

- **Managed** `Calls/GetCallConnection`, `Calls/RestartCallConnection` — require the original selection, a live participant, matching session, positive generation, unexpired relay-only credentials and bounded signal size. A saved session alone cannot resume a generation. After a restart, reread once for a higher generation. If the restart returned a valid receipt, the private read must match it. [Host cases](../crates/tinkle-sdk/src/sending/call_command_tests.rs) include lost reply, refused or interrupted preparation, and competing publication.
- **Managed** `Calls/SendCallSignal`, `Calls/ListCallSignals`, `Calls/AcknowledgeCallSignals` — check direction, payload limit, target, sequence echo, page continuity, recipient and expiry. The private lane reserves outbound bytes before dispatch and records local acceptance before ACK. Only identical redelivery can re-ACK. A missing prefix requires replacement.

Retain the `DirectSignalLane` returned by `directSignalLane(owner:call:previous:repair:)` on the admitted client. A nil result keeps the checked current lane; pass no previous lane after retirement. The native provider consumes `mediaTicket()` once with `claimCallPeer` on this client and call. Observe revocation immediately and recheck `isCurrent()` before and after peer effects. The earliest relay expiry ends the grant. Keep the ticket, relay values, descriptions, targets and lane native. Capture requires separate consent.

Call `sendLocalSignal` in observation order and drain `nextDelivery` on establishment, reconnect and signal wakes, even without a wake on reconnect. Stop at Empty, reschedule RetryLater with bounded backoff. Apply the single returned effect, including sending an answer while an offer is pending, then await its receipt's `applied()`. If application is uncertain call `uncertain()` and close the engine. Dropping an unresolved receipt retires the lane. Retire before teardown and on expiry, replacement or scope loss. Use `mediaObserved`/`submit` and `observeConnection` for independent reports. The client holds only a weak lane reference for hangup; a shared active result alone cannot authorize it.
- `Calls/SetCallMediaState`, **managed** `Calls/ReportCallConnectionState` — [lane reports](../crates/tinkle-sdk/src/direct_calls/signals.rs) share monotonic counters between explicit and managed writers, with independent sequences for media and connection observations. A report belongs to one lane and may be submitted once. Voice-only calls reject camera enablement. The [host fixture](../crates/tinkle-sdk/tests/support/direct_calls.rs) checks corrective media delivery and denial. These tests do not establish capture or media transport.

### Group management and membership

`localRoomCalls` and `localCallInvitations` read only committed, owner-scoped
[directory snapshots](../crates/tinkle-sdk-storage/src/call_lists/groups.rs).
Observe chat revisions and reread after a change. A missing collection is unknown.
The [supervisor](../crates/tinkle-sdk/src/updates/calls/groups.rs) traverses one room
or inbox per turn, accepting one revision and checking each displayed call by ID.
The common page and time budget bounds the traversal. Incomplete results are withheld,
not truncated to an empty list. The cache lease lasts at most five minutes and
an invitation deadline can shorten it. The scheduled time is not a deadline for
starting the call. Access loss withdraws group disclosure without changing the
membership or management journal. `localJoinedRoom` reads only the admitted
endpoint's current roster and returns no private session material.

[Membership exports](../bindings/tinkle-sdk-ffi/src/group_membership.rs#L137) use a [coordinator](../crates/tinkle-sdk/src/group_membership.rs#L43) that adds device binding, current nonretiring generation, and a writer lock to owner/store scopes. Its UniFFI method [`management(room_id, channel, legacy)`](../bindings/tinkle-sdk-ffi/src/group_membership/management.rs) returns a `GroupManagement` handle for one stored revision. Keep that exact handle through confirmation.

SQLite journals are scoped by principal, device, and cache incarnation; relay credentials stay in memory. Dropping a handle does not undo a journal transition; reacquire current evidence before recovery.

- `Calls/CreateGroupCall`, `Calls/InviteGroupCallParticipants` — [management confirmation](../crates/tinkle-sdk/src/group_membership/management.rs#L222) checks legacy clearance and group owner or channel owner/admin with video-chat scope. Save reviewed evidence by revision before dispatch. Create checks optional schedule within a year and looks up returned ID. Invite checks exact displayed scheduled/live revision, one non-self user, cleared invite slot, and one positive receipt. Explicit recovery can repeat the keyed request; known created ID needs lookup only.
- `Calls/StartScheduledGroupCall`, `Calls/CancelScheduledGroupCall` — same authority and journal, exact scheduled revision for dispatch. [Resolution](../crates/tinkle-sdk/src/group_membership/management.rs#L450) uses reread state, not the mutation reply. Recovery never resends these transitions. Dropping the handle does not cancel a scheduled call, and cancellation does not end a live call.
  - [Group management tests](../crates/tinkle-sdk/tests/support/group_management.rs): `scheduled_start_and_cancel_require_exact_revision_and_read_back_once` checks wrong owner, revision mismatch without dispatch, and one mutation followed by one readback (`Live` or `Cancelled`). The opposite command cannot reverse the observed transition. `scheduled_start_denial_reads_back_scheduled_without_retry` returns `Scheduled` after denial and clears pending evidence; this is not a successful Start.
  - `group_management_confirm_restart_race_and_stale_handles` checks exact create/invite recovery, rejection of stale handles, and one Cancel losing to a concurrent start. Channel manager checks reject merged grants. A lost transition and an unchanged schedule remain unresolved. [Raw refusal](../bindings/tinkle-sdk-ffi/src/service_catalog.rs) `group_management_raw_commands_are_refused_before_transport` covers seven names, not these outcomes.
- `Calls/JoinGroupCall`, `Calls/LeaveGroupCall` — [join](../crates/tinkle-sdk/src/group_membership.rs#L298) checks started call and media, stores selection, previous participant, and key before sending. Require changed participant and valid session. Existing selection recovers instead of rejoining; retained pending intent can support explicit retry. [Leave](../crates/tinkle-sdk/src/group_membership.rs#L554) verifies selected endpoint and private session, advances the journal and consumes the endpoint before sending, then clears selection on success. Lost waiter requires rediscovery. Local retirement is not Leave.
- **Managed** `Calls/ListGroupCallParticipants`, `Calls/GetGroupCallConnection`, `Calls/RestartGroupCallConnection` — [refresh](../crates/tinkle-sdk/src/group_membership.rs#L192) requires one positive roster revision, ordered participants including self, bounded pages and distinct continuation tokens. Recheck exact private session and relay grants; reread once if none usable. [Recovery](../crates/tinkle-sdk/src/group_membership.rs#L380) can restart an existing peer; explicit repair consumes the old endpoint. On restart error other than definitive membership loss, reread rather than repeat. Require same participant/session and increased generation. Refresh error retires the endpoint; definite membership loss can clear selection.
  - The [membership fixture](../crates/tinkle-sdk/tests/support/group_membership.rs) checks lost Join, stale Leave, revision drift, held permissions and disconnected restart. The [repair journal](../crates/tinkle-sdk-storage/src/group_membership.rs) stores a predecessor generation and binding digest, never a private session or relay credentials. When a restart was interrupted, recovery reads the still-unpublished winner; it does not restart that winner. A predecessor or mismatched binding remains unresolved. Dropping an undispatched reservation schedules a revision-checked rollback; process loss or a storage error can leave it unresolved. [FFI roster checks](../bindings/tinkle-sdk-ffi/src/group_membership.rs) cover projection only.

### Group controls, presentations and history

[Call control](../crates/tinkle-sdk/src/sending/direct/group_calls.rs) validates original request and response fields, including ordered invite IDs, exact participant incarnations, mandatory full replacements and media sequence/MID bounds. Acknowledgements do not grant permissions or prove current settings. The authenticated server must enforce room management, participant rank, media mappings and access. iOS keeps End disabled; a desktop host must review and confirm a current live call explicitly.

The [visibility checks](../crates/tinkle-sdk/src/call_updates.rs) distinguish group and direct calls with equal numeric IDs. Replacing an endpoint retires overlapping older reports for its participation. A later Stop can withdraw the same presentation across a negotiation restart. Recovery never treats an admission response as capture consent. A deletion receipt must partition every requested history reference into deleted or unavailable in relative input order. Neither list removes messages. Held pages lose to deletion even when the response omits updates. [Returning fixtures](../crates/tinkle-sdk/src/sending/group_command_tests.rs) use scripted peers.

## Compatibility backlog and review boundary

See [compatibility-only native adapters](native-adapters.md) for the remaining Mobile paths grouped by owner. Internal use does not promote a dependency. The [native audit](../scripts/native-coverage.py) tracks `retry_only` and `retry_surface` separately: the three retained album and publication retries neither replace nor add to the typed initial submission count.

[Catalog](../bindings/tinkle-sdk-ffi/src/service_catalog.rs) and [facade bytes](../bindings/tinkle-sdk-ffi/src/services.rs) overlap mapped paths. `named_adapters_decode_before_admission` checks malformed input or refusal. Neither compatibility registrations nor managed triggers measure typed coverage.

### Diagnostic containment

- **Rust boundary:** [FfiSyncEvent conversion](../bindings/tinkle-sdk-ffi/src/client.rs) replaces `ReconcileFailed` and `CheckpointFailed` details with `reconciliation failed` and `checkpoint failed`, preserving target key and checkpoint sequence where applicable. `sync_failures_keep_identity_without_forwarding_diagnostics` checks both. [FfiError](../bindings/tinkle-sdk-ffi/src/error.rs) can still carry RPC diagnostics and local text; `error_code_matrix_syntra` and `future_rpc_code_is_retained` check mapping, not containment.
- **Host source checks:** [iOS](../../messenger-mobile/modules/react-native-tinkle-sdk/scripts/test_restricted_authorization.py) `test_classic_rejections_only_use_status_and_never_attach_nserror` and [Android](../../messenger-mobile/modules/react-native-tinkle-sdk/android/test_authorization.py) `test_classic_commands_and_view_pulls_reject_without_throwables` inspect status mapping, rejection arguments, and logging patterns. The same files check generated restricted paths in `test_app_generation_is_opt_in_and_check_rejects_module_edits` and `test_exact_outputs_and_check`, respectively.
- **JS boundary:** [bridgeError.ts](../../messenger-mobile/modules/react-native-tinkle-sdk/src/bridgeError.ts) reads an allowlisted own data-property code without invoking a getter, builds a new error, and removes its stack. Unknown bridge or verification failures become `E_TINKLE_SDK`; unknown read statuses become `E_TINKLE_INVALID_RESPONSE`. [Unary tests](../../messenger-mobile/modules/react-native-tinkle-sdk/src/unary.test.ts): `keeps %s without native diagnostics or retry`, `rejects arbitrary codes, thrown strings and getters without reading diagnostics`. [Read tests](../../messenger-mobile/modules/react-native-tinkle-sdk/src/localReads.ios.test.ts): `only reviewed statuses cross the callback, including cancellation when native teardown throws`. [Account tests](../../messenger-mobile/modules/react-native-tinkle-sdk/src/account.test.ts): `deletion and retirement preserve recovery signals without carrying native error data`.

- **Application sink:** [AppPersistence.ios.test.tsx](../../messenger-mobile/__tests__/AppPersistence.ios.test.tsx) keeps the actual App root, singleton store, DI, session gate, and navigation wired together with injected native/telemetry boundaries. The [dev bridge](../../messenger-mobile/src/devBridge.ts) exposes only allowlisted UI flags with no dispatch; [store](../../messenger-mobile/src/store/index.ts) disables automatic DevTools. Raw telemetry/progress logging is removed, and rejected telemetry calls are handled without diagnostic propagation. See [mobile sink limits](../../messenger-mobile/docs/contract/sdk-api.md#application-owned-sinks).

**Open:** source checks and injected JS failures do not establish installed behavior. Verify nested exceptions, callbacks, stale delivery, and logs on both platforms with the actual bindings. Review [response updates and recipient evidence](sdk-coverage.md#response-updates) separately.

### Android account workflows scratch host

Android's [scratch candidate generator](../../messenger-mobile/modules/react-native-tinkle-sdk/android/candidate_host.py)
prepares a separate host and provider source. The [default scratch screen](../../messenger-mobile/modules/react-native-tinkle-sdk/android/candidate-host/index.js.in)
calls local self and user readers, authorization/self observers, and the existing
Linked Devices review listener after manual restore. The reported 50 Python
preparation/source/host checks include six injected JS tests and use synthetic
packaging; neither count means all 47 registered methods were exercised.
The default screen exposes no mutations. Native restore may recover enrollment,
wipe work, and synchronization.

`com.tinkle.stageonecandidate` is a fresh application namespace, not the installed
app's enrollment. No genuine candidate AAR or disposable enrollment is available
for cold testing yet. Kotlin/C++ compilation, AAR execution, original protected
restore, and actual callback delivery remain open. These Android source checks
do not change the iOS evidence. See [mobile registration](../../messenger-mobile/docs/contract/sdk-api.md#android-opt-in-registration)
and the [Android account workflows candidate runbook](../../messenger-mobile/scripts/ACCOUNT-WORKFLOWS-ANDROID-CANDIDATE.md)
for the separate build and runtime checks.
