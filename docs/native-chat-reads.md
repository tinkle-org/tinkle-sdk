# Native chat reads: typed pages and encoded alternatives

The [typed exports](../bindings/tinkle-sdk-ffi/src/views.rs) return display records for three remote reads. Each adds a `native_path` alongside the existing `mixed_path` for the same RPC. These [Rust and FFI candidates](native-workflows.md) do not establish app or JS exposure or installed Swift/Kotlin approval.

## Typed remote reads

Start with `before = None` and a `limit` of 1–100. For a conversation, obtain a [Chat](../crates/tinkle-sdk/src/views/chat.rs) with `TinkleClient.chat(ChatId.User(id))` or `ChatId.Room(id)` using a positive ID. This binds the installed account locally; the remote methods reject self-DMs and require a valid conversation stream. Use [local reads](#local-reads-and-evidence) when no fetch is intended.

| RPC | `native_path` and inputs | Result | `mixed_path` |
| --- | --- | --- | --- |
| `Messages/GetDialogs` | `loadChats(owner, before, limit)` | `ChatListPage`: owner, list snapshot, drafts, optional `OlderChats` | `loadDialogs` |
| `Messages/GetHistory` | `Chat.loadMessages(before, limit)` | `ChatHistoryPage`: owner, history snapshot, `total_count`, optional `more_available` and `OlderMessages` | `loadHistory` |
| `Messages/GetMessages` | `Chat.lookupMessages(message_ids)` | `ChatMessageLookup`: owner, history snapshot, `missing_ids` | `getMessages` |

Pass the returned `older` handle as `before`; never derive a cursor from a displayed ID. Handles bind the original admission, socket, and cache incarnation. List continuation also checks the dialog revision; history checks the exact target and stream generation. Release unused handles and restart from `None` after invalidation.

- **List:** [Rust](../crates/tinkle-sdk/src/views/remote.rs) follows up to ten pages per invocation until it finds new peers or exhausts the list. Follow `older` even after an empty window. The [scanner](../crates/tinkle-sdk/src/views.rs) rejects cycles and a further token on page 256. Duplicate targets within a page fail; later pages skip already seen targets by kind and ID. Return newly disclosed heads in live order, not the first cached rows. A supplied preview must match the exact head. `ChatDraft` includes target, reply ID, and date, with `plain_text` only for unformatted drafts; it grants no edit authority. Absence does not prove removal.
- **History:** one page per call, visible messages in ascending acceptance order. The [older anchor](../crates/tinkle-sdk/src/services.rs#L477) uses the server offset, otherwise the oldest acceptance sequence, or the last wire row if sequences are incomplete. Reject repeated anchors or more than 4,096 distinct anchors. Only `Some(false)` proves exhaustion; unknown can lack a handle. `Some(true)` without an anchor is invalid. The server count need not equal the visible count.
- **Lookup:** one request for 1–100 distinct positive IDs. Reject unrequested bodies. Both visible matches and `missing_ids` follow request order. An omitted, hidden, or tombstoned ID stays missing even if a cached copy exists. Missing discloses neither existence nor reason.

### Admission and persistence

All three require SQLite, a matching [Returning owner and principal](../crates/tinkle-sdk/src/views/revisions.rs), and Active authorization on the original socket. `Read::run` checks scope while polling and before success, including queued initialization and storage work. One capped 30-second budget covers the operation. A current RPC error retains its status but replaces peer text with `chat read rejected`. Dropping the waiter need not stop an admitted commit.

The [wire checks](../crates/tinkle-sdk/src/views/remote/wire.rs) cap each reply at 2 MiB, the requested row count, 200 users, 100 chats, and a 4,096-byte dialog cursor. They reject ambiguous selectors before decoding. Rust validates entity IDs, message identity, and DM senders. History and lookup reject foreign targets, duplicate message IDs, and duplicate supplied acceptance sequences.

Rust hydrates the selected page, then reads [display records](../crates/tinkle-sdk/src/views/snapshots.rs) and outbox summaries at the committed revision. A revision race fails delivery. Displayable messages require a positive acceptance sequence, zero TTL, and scheduling state `Unspecified`, `NotScheduled`, or `Sent`. Conversation reads use stored winners only for disclosed, displayable identities with matching sequences; they do not create dialog heads. No read acknowledges messages or advances the mutation journal.

### Typed evidence and gaps

These are source anchors, not run results. The [remote fixtures](../crates/tinkle-sdk/src/views/remote/tests.rs) exercise Rust; the [FFI tests](../bindings/tinkle-sdk-ffi/src/views.rs#L516) exercise Rust-side conversion and admission.

| Scope | Test anchors |
| --- | --- |
| Paging and visibility | `list_follows_filtered_pages_and_projects_committed_heads`, `history_and_lookup_use_visible_winners_and_survive_reopen`, `continuation_budgets_and_cycles_are_fenced_before_commit` |
| Invalid input, replies, and removal | `invalid_requests_and_malformed_pages_do_not_hydrate`, `removal_after_selection_fences_publication` |
| Cross-reader visibility and bounds | `hidden_updates_evict_older_bodies_across_all_readers`, `dialog_cursor_limit_counts_bytes_before_following` |
| Denial and interrupted reads | `denial_stops_pending_reads_without_echoing_peer_text`, `late_replies_cannot_cross_aba_replacement_wipe_or_cancellation` |
| FFI | `typed_chat_pages_round_trip_absence_and_wide_ids` (absent handles), `typed_chat_reads_reject_invalid_or_unadmitted_requests` (list only) |

Hidden bodies do not enter the shared cache. When a hidden body carries a revision, Rust also invalidates superseded copies and file references. Without a revision the response cannot establish an invalidation floor for an older cached copy.

**Open:** successful remote calls and nonempty continuation round trips through generated bindings, cancellation during a blocking commit, and stale delivery after same-owner reconnect. SQLite reopen does not establish handle survival.

## Encoded alternatives

The remaining network-read sections describe the original [TinkleClient methods](../bindings/tinkle-sdk-ffi/src/client.rs), not the typed pages. They take typed inputs but return `Result<Vec<u8>, FfiError>`: re-encoded protobuf. Both loads require `request` and `policy: FfiLoadPolicy` (`NetworkOnly` or `HydrateCache`). Fields use Rust spelling; `?` means optional, `[]` repeated.

| Field | Type | Required | Description |
| --- | --- | --- | --- |
| `loadDialogs.request` | `FfiDialogsRequest` | Yes | FFI sets `hash = 0`. |
| Dialogs: `limit` | `i32` | No | 1–100 if supplied. |
| Dialogs: `offset_date`, `offset_peer_id` | `i32`, `i64` | No | Legacy Unix seconds and positive numeric peer ID, not a typed target. |
| Dialogs: `cursor`, `space_id` | `String`, `i64` | No | Nonempty cursor excludes either legacy offset, even a present zero date. No space range check. |
| `loadHistory.request` | `FfiHistoryRequest` | Yes | Includes the target below. |
| History: `limit`, `add_offset` | `i32`, `i32` | Yes | 1–100 per page; signed shift (negative newer, positive older). |
| History: `offset_id`, `max_id`, `min_id` | `i64` | No | Positive anchor and inclusive bounds. No min/max ordering check. |
| History: `offset_date` | `i32` | No | Unix seconds; the service rejects simultaneous `offset_id`. |
| History and lookup: `target_kind`, `target_id` | `String`, `i64` | Yes | Exact `user` → `UserId`; `room` or `chat` → `ChatId`. Positive ID. |
| Lookup: `message_ids` | `Vec<i64>` | Yes | Nonempty positive IDs. `getMessages` takes the target fields and IDs directly, without policy. |

### Encoded results and persistence

The [pinned schema](../PROTO_PINNING.md) (`95f17503ad84`, `tinkle/v1/messages.proto`, prost `tinkle.v1.rs`) defines all three results with `messages: Message[]`, `users: User[]`, and `chats: Chat[]`. The server decides disclosure. Dialogs and history are human reads; the schema also permits bots to look up exact IDs in a currently readable DM, not to enumerate it.

### Messages/GetDialogs — `loadDialogs`

[Client::load_dialogs and load_dialogs_network_only](../crates/tinkle-sdk/src/client.rs) use `fetch_dialogs` for one `GetDialogsResponse`, adding `dialogs: Dialog[]` and `next_cursor: String?`. Follow a nonempty token unchanged even after an empty page, preserving `space_id` including absence. Absent/empty ends continuation; restart on invalid, expired, or repeated tokens. The wrapper does not loop; absence from a live scan cannot prove removal.

Both policies check the original open socket, dialog revision, enrollment authority, principal, close signal, reconciliation epoch, and source revision around dispatch and before success. Both validate the requested page bound, positive dialog targets, and cursor length (4096 bytes) and reject an immediate repeat. `NetworkOnly` skips SQLite and the following snapshot checks.

With cache proof, `HydrateCache` requires at most 512 bodies and nonnegative heads. [Dialog hydration](../crates/tinkle-sdk-storage/src/lib.rs) rejects invalidated scopes or tombstoned heads/bodies and writes authoritative dialogs, bodies, entities, and file references together. A head need not have a body. Dialogs and cursor remain from the reply; the other arrays come from storage.

The [dialog scanner](../crates/tinkle-sdk/src/views.rs) follows nonempty tokens across filtered-empty pages, retaining token hashes to reject cycles before hydration. Its budget is 256 pages; push routing stops after 50. Refresh starts a fresh chain. Shared heads retain continuation history and deduplicate by both peer kind and ID. A rejected page cannot supply a draft basis, push target or removal confirmation. Earlier valid pages are separate commits.

### Messages/GetHistory — `loadHistory`

`NetworkOnly` calls [Messages::get_history](../crates/tinkle-sdk/src/services.rs) once without SQLite. Both policies check the original scope and socket, window size, exact target, positive message IDs and positive supplied acceptance sequences. `GetHistoryResponse` adds `count: i32`, `offset_id_offset: i64?`, and `more_available: bool?` (absent means unknown).

`HydrateCache` follows the exact server offset, clearing the date when switching to an ID. Without an offset it uses the oldest acceptance sequence for older reads or the newest for a negative shift. If sequence data is incomplete it uses the corresponding wire edge. Only explicit false confirms exhaustion. An empty page without an anchor and no report stays unknown; true without an anchor is invalid. Repeated anchors reject the aggregate before hydration. Views track anchors across older-page requests until refresh.

The aggregate stops after ten pages or before another full window could exceed the 512-body SQLite transaction budget. It returns the last count, continuation and report. Rust combines messages and keeps the last user/chat per positive ID. An explicit follow-up starts a new operation.

With cache proof, `ingest_with` checks authority and principal, then hydrates bodies, entities, and file references once under the original target scope. Tombstones mask removed bodies.

### Messages/GetMessages — `getMessages`

`GetMessagesResponse` has only the three shared arrays. FFI rejects an empty list and passes the entire lookup to `Client::get_messages`, which checks every ID before dispatch and returns an empty result for an empty list with a valid target. `Messages::get_messages` accepts a single batch. Both use `Client::fetch_message_batches` with the [100-ID request bound](../crates/tinkle-sdk-schema/src/sync.rs).

Each returned body must match the exact target kind and ID and consume one occurrence of its ID in that batch. A missing target, extra duplicate or ID requested only in another batch rejects the whole lookup with `Codec`. Omission discloses neither existence nor deletion reason. Rust preserves the server's order within each batch and concatenates the arrays in request batch order. It does not rank copies or hydrate SQLite. Reconciliation using this RPC is separate.

The lookup binds the original socket, principal, enrollment generation, reconciliation epoch and source revision. Rust rechecks scope while polling, after each reply and before returning the aggregate. Returning sessions require active authorization to proceed or deliver a success. A current RPC denial retains its status. A replacement, even a switch away and back, cannot inherit later chunks or receive a partial result. Dropping the lookup leaves no worker to send subsequent chunks. An explicit retry starts a new lookup.

### What remains inside the bytes

- `Dialog`: target, top message, pin, space, unread count, inbox and optional outbox markers, optional mention/reaction counts, notification settings, draft (text, entities, reply ID, date), and optional `draft_dialog_id`/`draft_revision`. Absent is not zero; missing outbox sets cached `read_state_pending`.
- `Message`: ID, target, sender, timestamps, text, entities, reply/quote/thread or Daily reference, reactions, replies, shared and personal pins, TTL, scheduling, opaque album ID, preview suppression, media, and terminal call summary. Optional `accept_seq: i64?` orders within a conversation, not by ID or freshness. For the same principal, target, and message, compare `body_revision: i64?` when both report it, otherwise `edit_date`; representation revisions are independent `u64?` values.
- `User` selects `Empty` or `Data` (including optional profile fields); `Chat` carries room metadata. Photos on users, chats, and messages, and documents can include `InlinePreview.jpeg` bytes. Media selects photo, document, geo, contact, or poll. Document attributes can carry `AudioMetadata.waveform` bytes. `PollAnswer.option` and `PollAnswerResult.option` are opaque bytes, not indexes. File IDs, thumbnails, and access hashes do not confer access.

### Safeguards and gaps for encoded reads

- [Rust dispatch](../crates/tinkle-sdk/src/services.rs) caps each encoded request at 262,144 bytes. `Client::call_raw` checks provisioning, trust rejection, restoration, local sign-out, and live connection generation. These compatibility reads have no expected owner argument and do not require Returning mode. Each RPC gets up to 30 seconds capped by configuration, including initialization. Paging and batching are not retries.
- `HydrateCache` needs SQLite and a principal other than `unknown` to capture a pre-request cache proof; otherwise it skips storage. [Projection](../crates/tinkle-sdk/src/cache_projector.rs) checks positive message IDs and supplied body revisions. [Stored winners](../crates/tinkle-sdk-storage/src/views.rs) replace incoming copies; publication checks cache incarnation and, when returned, revision. Storage failure does not fall back to unfiltered data. None of these reads advances the mutation journal or marks read.
- [FfiError](../bindings/tinkle-sdk-ffi/src/error.rs): invalid input/decode → `Codec`, changed scope → `Sync`, store failure → `Storage`, signed out/trust rejected → `Auth`, missing connection → `NotConnected`. Projection errors map to `Codec` for dialogs and `Sync` for history. `Codec`, `Sync`, `Storage`, `Auth`, `Network`, `Internal`, and `Retryable` carry strings; target errors can echo input.
- Received RPC failures stay `Rpc { code: i32, raw_code: i32?, diagnostic: String, unknown_outcome: bool, recovery: FfiRpcRecovery }`. `PermissionDenied` or `Unauthenticated` withdraws authorization knowledge for the matching generation, not credentials. Treat the copied server diagnostic and local strings as untrusted, not UI or log text.
- `Aborted` → `Refetch`; `Unavailable`, `DeadlineExceeded`, `ResourceExhausted`, `Internal`, or `Unknown` → `ConditionalRetry`; other RPC codes → `DoNotRetry`. Non-RPC cancellation → `Cancelled`, elapsed budget → `Retryable`, not `Timeout`. No automatic replay: retry a permitted read explicitly with backoff under current authority.
- No cancellation token crosses FFI. Dropping the future stops awaiting work, not necessarily a dispatched request or blocking SQLite commit. A late failure does not imply rollback. Discard stale successes and failures on account/session replacement, including switch away and back. The separate [byte adapters](../bindings/tinkle-sdk-ffi/src/services.rs) use network-only dialogs, single-page hydrated history, and single-batch lookup.

## Local reads and evidence

[Local reads](app-views.md) require a matching Returning owner and cache principal. `client.local_chats` and `chat.local_messages` return revisioned SQLite snapshots in local list and conversation acceptance order, respectively; `local_dialogs` and `local_history` are smaller explicit-owner projections. None fetches missing IDs or supplies remote continuation. The [SDK audit](../scripts/sdk-coverage.py) keeps local snapshot evidence separate from the remote application fixtures.

Test references relative to `crates/tinkle-sdk/` unless noted; these are source anchors, not run results.

| Scope | Positive and negative evidence |
| --- | --- |
| Both loads | `tests/app_views.rs::history_and_dialog_return_stored_winners_and_views_render_them`; `tests/client_integration.rs::load_history_and_dialogs_do_not_forge_journal_cursors` |
| FFI inputs | SDK root: `bindings/tinkle-sdk-ffi/src/client.rs::chat_read_tests`: `dialog_cursor_preserves_space_and_excludes_legacy_offsets`, `history_preserves_signed_shift_and_wide_anchor`, `lookup_rejects_invalid_later_chunk_before_first_dispatch` (disconnected client) |
| Dialogs | `tests/dialog_snapshot_regressions.rs`: `network_only_dialogs_reject_account_switch_without_hydrating_either_account` (success, switch, and return), `held_dialog_snapshot_is_fenced_across_deletion_rebuild_wipe_and_principal_change` (including failed writes) |
| History | `tests/client_integration.rs::load_history_uses_more_available_tristate` (true then false); `tests/cache_safety_regressions.rs`: `delayed_history_is_fenced_before_fetch_and_cannot_resurrect_removed_bodies`, `history_storage_failure_cannot_bypass_a_viewer_tombstone`; `src/client.rs::followup_raw_and_typed_denials_withdraw_auth_without_retiring_credentials` (service denial) |
| Lookup | `tests/client_integration.rs::get_messages_chunks_to_100` (250 requested, 248 returned); `tests/viewer_deletion_recovery.rs::incoming_user_delete_isolated_across_network_recovery_rebuild_and_wipe` (omission); `tests/cache_safety_regressions.rs::get_messages_error_logs_emit_codes_not_remote_diagnostics` (reconciliation logs only) |
| Lookup validation | `tests/client_integration.rs`: `lookup_accepts_omissions_reordering_and_requested_duplicates`, `lookup_rejects_foreign_bodies_before_dispatching_another_batch`, `lookup_second_batch_denial_discards_first_and_stops` |
| Lookup lifetime | `tests/client_integration.rs::lookup_discards_held_replies_on_replacement_or_cancellation` (Bootstrap); `src/thread_messages/tests.rs::thread_denial_fences_a_concurrent_message_lookup` (Returning) |
| Shared helpers | SDK root: `crates/tinkle-sdk-schema/tests/sync_conformance.rs::target_keys_and_parts` (valid and invalid targets); `bindings/tinkle-sdk-ffi/src/error.rs`: `error_code_matrix_syntra`, `future_rpc_code_is_retained` |
| Local only | `src/views/snapshots/tests.rs`: `offline_snapshots_join_only_exact_visible_heads_and_preserve_order`, `chat_references_are_local_and_cannot_follow_readmission` |

The encrypted [dialog fixtures](../crates/tinkle-sdk/tests/support/live_dialog_list.rs) cover filtered-empty pages, duplicate peers, cycles, refresh, removal, push, drafts and cloud discovery. [History fixtures](../crates/tinkle-sdk/tests/client_integration.rs) cover `history_date_switches_to_exact_id_and_reports_the_page_cap`, `history_cache_budget_stops_at_a_whole_page_with_continuation`, `history_unknown_uses_directional_acceptance_edge_not_message_id` and `history_invalid_continuations_never_commit_partial_results`.

The encoded and local fixtures do not establish end-to-end host delivery across restart or same-owner replacement.
