# Rust SDK coverage audit

Run the source audit from the SDK checkout with Python 3.11 or later. The Rust
check also needs the locked dependencies in the local Cargo cache.

```sh
python3 -B scripts/sdk-coverage.py
python3 -B scripts/sdk-coverage.py --json
python3 -B scripts/native-coverage.py --source-only --json
python3 -B -m unittest discover -s tests -p 'test_*coverage.py' -v
cargo test --offline --locked -p tinkle-sdk-schema --test rpc_catalog
```

For a standalone run, use an SDK-only directory with the pinned toolchain
and cached registry dependencies. No sibling source tree, generated selector
file or external endpoint is needed. Run these checks in addition to the audit:

```sh
cargo test --offline --locked --workspace --all-features --no-fail-fast
cargo test --offline --locked -p tinkle-sdk --example native-fixture
python3 -B scripts/recipient-consumer.py
```

The audit checks local manifest paths, including build scripts, tests and
path overrides. `WorkspaceIsolationTests` also checks literal Rust includes,
ignored fixture drivers and the consumer’s input boundary. These are regression
checks, not a substitute for running from an isolated copy. Mobile caller
checks and comparisons with a deployed peer are separate.

`--json` lists 285 canonical paths across 17 services and a separate inventory of
78 `Update.change` variants. The Python counts describe **reviewed source anchors**.
They do not report test results, production admission, backend support or mobile
exposure. `open` means the audit lacks evidence for that claim.

## Native source coverage

`--source-only` checks **179 typed candidates** for 179 Mobile triggers in the
Rust FFI delegates. These include [chat commands](native-workflows.md#chat-commands-and-repair),
[room and bot commands](community.md), and conditional effects such as `wakePush`.
All 12 Mobile examples with encoded alternatives have typed paths. A mapping
identifies a source entry point, not installed support, complete caller migration
or runtime acceptance. A managed trigger can use a Facade or Unary route without
adding an application command.

`openMedia` covers `GetDaily` and `GetPost` only for exact, explicit file
authorization. `Chat.sendSticker` resolves one exact asset version. Those paths
do not expose a network query for feeds or catalogs.

`Messages/Search` is the Local replacement (`searchLocalMessages`). Its local
fixture does not qualify the remote RPC. `workers` records Rust retrieval owners for
61 of the 90 Managed rows: the [eight room reads and five bot reads](community.md),
`Account/GetPrivacy`, `Account/GetNotificationSettings`, `Account/GetContentSettings`, `Account/GetSessions`,
`Contacts/GetContacts`, `Contacts/GetSaved`, `Contacts/GetBlocked`, `Users/GetUsers`, `Users/GetUserComplete`,
[six Help reference reads](cloud-config.md), `Boosts/GetBoostConfiguration`, `Boosts/GetMyBoosts`, `Boosts/GetBoostStatus`,
`Calls/ListActiveCalls`, `Calls/ListCallHistory`, `Channels/GetChannelMessages`,
`Calls/GetGroupCall`, `Calls/ListGroupCalls`, `Calls/ListGroupCallInvitations`,
`Payments/GetMyEntitlements`, `Payments/ListPayments`,
`Social/ListDailyFeed`, `Social/BatchGetDailyAvailability`, `Social/ListDailies`,
`Social/ListDailyArchive`, `Social/ListPosts`, `Social/ListPostFeed`,
`Stickers/GetInstalledPacks`, `Stickers/GetOwnedPacks`, `Stickers/GetArchivedPacks`,
`Stickers/GetRecentStickers`, `Stickers/GetFavoriteStickers`
and `Messages` methods `GetDialogs`, `GetHistory`, `ListThreadMessages`, `GetRecentReactions`, `GetRoomOnlineCount`,
`GetUnreadMentions`, `GetUnreadReactions`, `BatchGetMessageReactions`,
`ListMessageReactions`, `GetPollVotes` and `GetPollResults`. Thread summary repair
and collection refresh are independent of `MessageThread.localMessages` and
`localRecentReactions`. The [local sticker library, call lists, Daily tray and billing summary](native-chat-reads.md#typed-local-reads)
use the chat observation clock. The local readers do not trigger retrieval.

In the source report, `candidates` maps each typed trigger to one entry point.
A suffix after `:` selects a command case. `encoded_reads` and `chat_exports`
identify separate FFI surfaces. A typed command can coexist with a byte adapter.

### Workflow entry points

The [native source audit](../scripts/native-coverage.py) distinguishes encoded
delegates from [local readers](native-chat-reads.md). Workflow entry points can
have conditional effects:

- `sendCode` can carry initial connection setup on the first eligible request.
  `connect` starts liveness for Returning sessions. `restoreActiveEnrollment`
  can request disposition for eligible protected records.
- `resumeDirectCall` uses the retained key or ID for `GetCall`. Answer acknowledges the
  invitation. The display sweep owns active call lists. `directSignalLane` can restart on repair. Group restart goes through
  the membership endpoint; its raw adapter refuses dispatch.
- `reservePremium` can create an invoice. `buyPremium` alone can claim a
  checkout. A native purchase callback can verify an occurrence. `restorePremium`
  resolves saved verification attempts through `GetPayment`. `reviewRefund`
  checks a receipt and can look up an existing refund; `confirmRefund` requires
  the same settlement. None of these operations supplies a consumer provider
  for form, validation or payment submission.
- `mediaRefreshRepresentation` checks the channel for a chat photo. Upload resume
  checks status inside `filesUploadPath`. A separate `checkFileUpload` request
  reconciles the displayed upload without sending parts. `abortFileUpload`
  reserves an explicit abort; `openMedia` checks one application reference.
  `scheduleLookup` and `scheduleCancel` operate only on retained jobs. `startForegroundSync`
  enables configuration and eligible [self-profile](#self-profile) refresh,
  `reconcileNow` uses tracked conversations, and successful sticker submission
  can update recents.

The checker verifies entry points and scope, not that a given execution reaches
the RPC. See [workflow evidence](native-workflows.md) and the [compatibility
adapter review](native-adapters.md) for policy and tests. Local preparation is
separate from dispatch, and local cancellation does not prove remote abort.

## Service counts

Exec and App count focused evidence. Open, Cache, and Blocked refer to application.
The Replies column counts direct update fields. Reply gaps count fields without a
reviewed handler, not untested workflows. Mobile and Typed paths use source scope.

| Service | RPCs | Exec | App | Open | Cache | Blocked | Replies | Reply gaps | Mobile | Typed paths |
|---|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|
| Account | 26 | 26 | 26 | 0 | 0 | 0 | 14 | 0 | 22 | 22 |
| Analytics | 8 | 8 | 8 | 0 | 0 | 0 | 0 | 0 | 8 | 8 |
| Auth | 7 | 7 | 7 | 0 | 0 | 0 | 0 | 0 | 2 | 2 |
| Boosts | 6 | 6 | 6 | 0 | 0 | 0 | 1 | 0 | 3 | 3 |
| Bots | 16 | 16 | 16 | 0 | 0 | 0 | 9 | 0 | 9 | 9 |
| Calls | 47 | 47 | 47 | 0 | 0 | 0 | 28 | 0 | 26 | 26 |
| Channels | 30 | 30 | 30 | 0 | 0 | 0 | 22 | 0 | 22 | 22 |
| Connection | 2 | 2 | 2 | 0 | 0 | 0 | 0 | 0 | 0 | 0 |
| Contacts | 10 | 10 | 10 | 0 | 0 | 0 | 7 | 0 | 7 | 7 |
| Files | 7 | 7 | 7 | 0 | 0 | 0 | 0 | 0 | 4 | 4 |
| Help | 12 | 11 | 11 | 1 | 0 | 0 | 1 | 0 | 0 | 0 |
| Messages | 52 | 52 | 51 | 1 | 0 | 0 | 31 | 0 | 36 | 36 |
| Payments | 13 | 10 | 10 | 0 | 0 | 3 | 5 | 0 | 7 | 7 |
| Social | 17 | 17 | 17 | 0 | 0 | 0 | 9 | 0 | 11 | 11 |
| Stickers | 28 | 28 | 28 | 0 | 0 | 0 | 18 | 0 | 22 | 22 |
| Updates | 2 | 0 | 0 | 0 | 0 | 2 | 0 | 0 | 0 | 0 |
| Users | 2 | 2 | 2 | 0 | 0 | 0 | 0 | 0 | 0 | 0 |
| **Total** | 285 | 279 | 278 | 2 | 0 | 5 | 145 | 0 | 179 | 179 |

## RPC ownership and execution

| Route | Paths | Direct `updates` field |
|---|---:|---:|
| Unary | 164 | 87 |
| Facade | 73 | 41 |
| Managed | 28 | 4 |
| Durable | 18 | 13 |
| Unavailable | 2 | 0 |
| **Total** | **285** | **145** |

Every `route_owner` identifies a Rust function or macro. Names are relative to
`crates/tinkle-sdk/src` without `.rs`; test paths are relative to `crates/tinkle-sdk`.
The checker follows catalog adapters to `service_catalog::impl_services!`, checks
`services::typed_methods!` declarations against service, method and payload types,
and checks explicit call sites for other facades and managed operations. Durable
routes use `sending::resume_scoped` or `actions::run_action` with the submitting
type's method, lookup and cancellation bindings. `client::call_initialized` owns
the two unavailable routes. Three additional named payment methods refuse
before dispatch without an authorized provider. A refusal is not a successful call.

Execution: **279 focused** (121 distinct primary fixtures), one dispatch-only,
two test-only, and three unavailable. Application: **278 focused** (127 distinct
primary fixtures), two open, and five blocked. `Messages/Search` has a remote
execution fixture but local browsing never consumes that reply. `Help/SaveAppLog`
has dispatch evidence only and is unavailable to consumers. Several rows can
share an `execution_test`, and `execution_owner` may be
a trigger such as `connect` for the heartbeat fixture. Raw denial and dispatch
tests alone do not qualify a row as focused.

- Enrollment checks challenge delivery, staging before activation, recovery after
  a lost reply, rotation and retirement on restore. Session and logout fixtures
  distinguish remote results from local state. Token tests exercise a Rust fixture,
  not a push provider.
- One chunked file test checks all seven calls, including duplicate part handling,
  received ranges, completion, metadata, byte reassembly and a separate abort.
- Photo and sticker asset tests exercise submission, cancellation while processing
  and subsequent status reads. A processing result does not prove cancellation.
  Send fixtures cover selected sticker, album, retry and withheld receipt cases.
- Publication tests check exact Post retry after reopen and an imported Daily
  request with a dual receipt. The [retained reply tests](#durable-reply-evidence)
  are separate from the single-attempt typed adapters.
- [Boost reads](../crates/tinkle-sdk/src/sending/boost_command_tests.rs) check the
  configured allowance, one contributor page at a time and a room-scoped lookup.
  [Policy and owner inventory](../crates/tinkle-sdk/tests/support/cloud_config.rs)
  are local. A confirmed empty slot inventory is different from a withdrawn
  snapshot. [Room totals](../crates/tinkle-sdk/src/updates/activity_tests.rs)
  require a separate current-session read. Only explicit [management reads](chat-queries.md#boost-contributors)
  can populate the current contributor page and exact lookup.

### Storage and restart

[Schema 17 opening](rpc-inventory.md#opening-sqlite-storage) distinguishes
creation from retained reopen. [`Storage::check_database`](../crates/tinkle-sdk-storage/src/lib.rs)
checks the version, media encoding, identities, and version-specific table
inventory before migration. Compatible older stores can acquire recovery tables
in the schema transaction. A partial pair of crash logs or transfer tables is
not an intact upgrade source.

- Schema 17 requires the Help clock and reference data, Daily and Post
  disclosures, saved Post identities, terminal call records, group directory
  floors, billing occurrences, receipts and boost recovery tables. A sticker
  catalog stays unallocated until first disclosure. An existing catalog must
  retain its clocks and repair records. [Migration and interruption tests](../crates/tinkle-sdk-storage/src/lifecycle_tests.rs)
  cover rollback, recovery on reopen and rejection of damaged or unmarked state.
- Schema 16 requires protected file associations, scoped transfer measurements
  and revisions, publication access floors, and pending schedule changes. The
  [transfer tests](../crates/tinkle-sdk-storage/src/media_transfers.rs) exercise
  rollback, reopen and cleanup. A completed upload is not a local download.
- Schema 15 requires the incoming stream, arrival and bot inbox tables.
- Schema 14 adds `room_state_v1` and `bot_settings_v1` in one transaction.
  An interrupted upgrade leaves both tables absent, the original version
  intact and outstanding work available for retry. Neither table stores bot
  credentials. Both are required on subsequent opens.
- Schema 13 introduced `message_negative_v1`, `engagement_dispatch_v1`,
  `outgoing_action_evidence_v1`, `file_transfer_intents_v1`,
  `file_upload_negotiations_v1`, and `recipient_round_v1` alongside the existing
  durable state. [Lifecycle tests](../crates/tinkle-sdk-storage/src/lifecycle_tests.rs)
  cover migration rollback, damaged state, eviction, explicit clear, and logout.
  [FFI tests](../bindings/tinkle-sdk-ffi/src/sqlite.rs) distinguish a missing or
  replaced database from a principal wipe in the retained file.
- [Process-exit tests](../crates/tinkle-sdk/src/updates/process_death_tests.rs)
  exercise [withdrawal recovery](../crates/tinkle-sdk-storage/src/updates/messages/recovery.rs)
  when both queues fail and [engagement recovery](../crates/tinkle-sdk-storage/src/updates/engagement.rs)
  after interrupted dispatch. Opening hides outstanding negatives and reasserts
  reads from prior-process reservations. It does not retry votes or reactions.
- [File-backed transaction tests](../crates/tinkle-sdk-storage/src/transaction_tests.rs)
  check exit before and after recipient commit, a competing writer, and
  `SQLITE_FULL` at checkpoint write. Positive effects, work, and the checkpoint
  roll back together; independently committed withdrawals can remain.

### Journal and foreground sync

`Messages/ListMessageChanges` has focused Facade execution in
`client::list_message_changes` and focused application in
[`client::reconcile_target_inner`](../crates/tinkle-sdk/src/client.rs)
(`application_scope=target-journal-to-local`). The managed `reconcileNow`
trigger operates on tracked targets. The encoded `listMessageChanges` adapter
alone does not apply the page or advance a cursor.

The [journal fixture](../crates/tinkle-sdk/tests/journal.rs)
`filtered_horizons_and_gaps_preserve_local_clocks_not_coverage` checks the exact
target, exclusive cursor, limit, principal isolation, and local message clocks
with `LocalCoverage::Unknown`. Supporting cases check missing continuation,
whole-page rejection, withholding versus terminal removal, and a failed final
shard across reopen. [Claim tests](../crates/tinkle-sdk/src/sync.rs) distinguish
a canceled read from an admitted writer and protect a newly tracked target
from a stale caller. See [journal limits](rpc-inventory.md#per-target-journal).

[Status fixtures](../crates/tinkle-sdk/src/sync_status_tests.rs) check coalesced
`request_sync` demand during a held read, independent subscriptions, transport
loss versus denial, same-owner replacement, suspension, and wipe. The
[FFI source](../bindings/tinkle-sdk-ffi/src/client.rs) exposes `requestSync`,
`cloudSyncStatus`, and `subscribeSyncStatus` with `next` and `stop`. These are
[scan controls](rpc-inventory.md#foreground-demand-and-observation), not new RPCs,
recipient admission, or proof of complete local history.

### Negotiated direct messages

`incoming_direct_messages` in the source audit tracks the [session worker](../crates/tinkle-sdk/src/incoming.rs)
separately from both RPCs and recipient tags. The [encrypted peer cases](../crates/tinkle-sdk/src/incoming/tests.rs)
exercise pinned setup, lost confirmations, overlapping live, replay and recipient
deliveries, explicit gaps and independent session progress. [Storage checks](../crates/tinkle-sdk-storage/src/incoming/tests.rs)
cover upgrade, rollback, process exit, visibility loss and the independent journal.
The [protected bot cases](../crates/tinkle-sdk/src/enrollment/bot/inbox/tests.rs)
check exact reply recovery, worker replacement and overflow. The
[native boundary](../bindings/tinkle-sdk-ffi/src/client.rs) exposes human status
and decisions, not the bot inbox or stream checkpoints. These are host checks;
no service retention window, installed bridge or production activation is implied.

### Human sign-in

`Auth/SignIn` has separate evidence for `services::sign_in` (staging) and
[`enrollment::verify_sign_in`](device-enrollment.md#human-sign-in) (application
scope `human-conditional-store`). The `verification_` tests in
[`enrollment_integration.rs`](../crates/tinkle-sdk/tests/enrollment_integration.rs)
check correction after conditional discard, durable writes before Returning,
recovery without replay, dropped waiters, overlap, logout, and trust replacement.
[`service_review_regressions.rs`](../crates/tinkle-sdk/tests/service_review_regressions.rs)
checks user mismatch before candidate storage and recovery with the same operation.

### Self profile

`Users/GetUserComplete` supplies the remote self read. The
[owner-details contract](device-enrollment.md#self-profile) requires one refresh
commit for both projections and a self revision even for details-only changes.
Check these separately from basic `SelfProfile` delivery. They add no RPC and
do not widen the sign-in receipt.

`local_profile_tests` links [enrollment fixtures](../crates/tinkle-sdk/tests/support/self_profile.rs) for
revision delivery after commit and cold offline restore, a newer hint during
refresh, and logout cleanup. They do not establish recipient replay.

Other fixtures check no-RPC misses, namespace replacement, invalidation without
sync, withheld phone numbers, and retirement. [Storage tests](../crates/tinkle-sdk-storage/src/self_profile.rs)
cover migration rollback, stale writes across reopen, and owner isolation.
[Account runtime recovery](device-enrollment.md#account-runtime-recovery) uses
disclosure withdrawal and prearmed crash markers. Its
[storage tests](../crates/tinkle-sdk-storage/src/account_runtime.rs) and
[SDK restart tests](../crates/tinkle-sdk/tests/support/account_restart.rs) cover
host recovery only.
[Native adapter tests](../bindings/tinkle-sdk-ffi/src/account.rs) check signed-out
errors, decimal IDs, and absent avatars. These source checks do not establish
test execution, mobile integration, production acceptance, or encryption at rest.

### Identity, sessions, and deletion

- [Identity fixtures](../crates/tinkle-sdk/tests/identity.rs) check requests for
  seven [owner operations](native-workflows.md#owner-identity). Read
  `application_scope` before interpreting a focused row. A valid but taken name,
  malformed assignment reply, and foreign photo are negative cases. The phone
  pair checks single-use submission and exact number matching. Neither a receipt
  nor an identity fixture proves the adapter consumed every reply update.
- `Account/GetSessions` separates direct execution (`services::get_sessions`)
  from automatic review (`session::review_loop`). The three commands have
  separate [reply evidence](#response-updates). A successful refresh does not
  attribute a change to a particular request. The [review fixture](../crates/tinkle-sdk/src/session_review_tests.rs)
  checks that retiring the source replaces even an unread list before socket
  teardown. A later subscriber sees the same missing list, without a sign-out reason.
- [Deletion restart fixtures](../crates/tinkle-sdk/tests/support/deletion_restart.rs)
  distinguish [replay prevention](device-enrollment.md#account-deletion-and-restart)
  from confirmation. They check lost replies, reopen, interrupted protected
  cleanup, and namespace replacement. The process-exit case checks one deletion
  and no remote Logout across separate clients. It does not test mobile storage.

### User and chat readers

For an admitted SQLite account with a conditional protected store, use the
[local directory](../crates/tinkle-sdk/src/directory.rs) and [preferences](../crates/tinkle-sdk/src/preferences.rs).
`subscribeAccountRevisions` returns separate directory and preferences clocks.
On change, reread the applicable projection; on termination discard the previous scope. No observer
starts synchronization. The opted-in foreground worker reconciles contacts,
saved numbers, block membership, known users, preferences and the owner gallery.
Session summaries come from the existing device review. These summaries omit
identifiers and cannot authorize device actions. The [account fixtures](../crates/tinkle-sdk/tests/support/account_state.rs)
check committed reads and live repairs, not production recipient recovery.
For `GetPrivacy` and `GetNotificationSettings`, distinguish foreground retrieval
from local reads after repair and reopen. Only an explicit [privacy edit](../crates/tinkle-sdk/src/preferences/commands.rs)
can also trigger the exception-preserving preflight. These checks alone do not qualify
[preference writes](native-workflows.md#private-preferences-and-gallery).

The [reliability fixtures](../crates/tinkle-sdk/tests/support/account_reliability.rs)
check persistent first-basic-page failure, progress to the tail of a 105-user
roster, unrelated settings, and sustained roster/privacy cancellation. The
[directory scheduler](../crates/tinkle-sdk/src/directory/refresh.rs) rotates lanes
before handoff and advances its basic-page position even when that page fails.
These are bounded foreground repair checks, not proof of difference-only recovery.

[`directory::UserIngress`](../crates/tinkle-sdk/src/directory.rs) captures the
original directory fence for authorized message, dialog, and history user
sidecars. It commits basic disclosure without granting extended-profile authority;
presence and inline previews are not persisted. If no private profile demand is
bound, legacy message hydration remains available without private-directory writes.
Once bound, a protected-scope error must fail rather than silently opt out.
[Viewer fixtures](../crates/tinkle-sdk/tests/support/viewer_users.rs) check photo
representation merging, withheld fields, held sidecars across peer update 28,
observer delivery, and offline withdrawal. The
[descriptor inventory](../crates/tinkle-sdk/src/directory/carrier_tests.rs)
`every_pinned_user_carrier_has_an_explicit_owner_or_exception` accounts for
**24 ordinary User-bearing response carriers and five explicit exceptions**:
`Users/GetUsers` has its own ordered reader, human `Auth/SignIn` has protected
admission semantics, and `Auth/SignInBot`, `Help/GetUserInfo`, and
`Help/EditUserInfo` do not supply ordinary viewer-directory authority.

[`directory/carriers.rs`](../crates/tinkle-sdk/src/directory/carriers.rs) and the
[encrypted viewer fixtures](../crates/tinkle-sdk/tests/support/viewer_users.rs)
cover ordinary message, search, reaction, poll, thread, and nested channel
carriers, ID-only room results, membership withdrawal, malformed wire, retained
negative work, and original-scope CAS. Roles, IDs, cached search entities, and
stored receipts cannot grant profile disclosure.

The [hydration fixture](../crates/tinkle-sdk/tests/chat_pages.rs) checks stored
winners, local dialog previews and a history revision after `load_history_page`.
`test_only_pages` records regression fixtures separately from focused execution
and application claims.

| RPC | Typed trigger | Current scope and evidence |
|---|---|---|
| `Messages/GetDialogs` | — | Managed: [supervised discovery](../crates/tinkle-sdk/src/cloud.rs). The [push tap](../crates/tinkle-sdk/tests/support/mobile_push.rs) checks committed membership and consent without retrieval. |
| `Messages/GetHistory` | — | Managed: [cloud_history](../crates/tinkle-sdk/src/cloud.rs) repairs queued history. The [worker fixture](../crates/tinkle-sdk/src/chats/remote/tests.rs) checks withdrawal and local visibility. `loadHistory` is a separate encoded adapter. |
| `Messages/GetMessages` | `wakePush` | Mobile: [claimed wake](../crates/tinkle-sdk/src/incoming/tests.rs) exact lookup and [reaction repair](../crates/tinkle-sdk/src/updates/engagement_repair_tests.rs) are distinct. The [typed media viewer](../crates/tinkle-sdk/src/files/transfers/tests.rs) rechecks local disclosure, not this RPC. |
| `Messages/ListThreadMessages` | — | Managed: [unread repair](../crates/tinkle-sdk/src/updates/unread_tests.rs) requests the selected root and commits the inbox marker read by `local_read_state`. |

`Users/GetUsers` links `load_users` to the 104-slot fixture, which checks both
request batches, duplicate IDs and presence. `secondary_reader` links additional
operations to existing rows without changing counts or primary evidence:

- `Users/GetUserComplete` keeps `get_self_profile` and adds `load_user_profile`
  for viewer-filtered disclosures and `NotFound`.
- `local_chats` and `local_messages` have separate cache-only fixtures that check
  stale chat references.

### Chat workflows

The following 14 `Messages` rows have focused execution and application anchors.
Check [response handling](#response-updates) separately.

| RPCs | Primary Rust test | Evidence |
|---|---|---|
| `SetDialogPin`, `MoveDialogToSpace` | [desired_pin_and_space_repair_unfiltered_without_replaying_uncertain_writes](../crates/tinkle-sdk/src/updates/own_dialog_tests.rs) | Exact desired state and encoded request; confirmed vs unconfirmed even after fresh readback. |
| `EditMessage` | [edit_preserves_presence_and_applies_exact_disclosure_only](../crates/tinkle-sdk/src/chats/mutations/tests.rs) | Omission vs empty text, returned revision and stored body. |
| `DeleteMessages` | [selected_counts_never_identify_removals](../crates/tinkle-sdk/src/chats/mutations/tests.rs) | Exact IDs, revoke mode, bounded count and explicit removal effects. |
| `SetMessagePin`, `UnpinAllMessages` | [pins_are_independent_and_clear_uses_exact_chat_or_root](../crates/tinkle-sdk/src/chats/mutations/tests.rs) | Personal vs shared fields, chat vs thread clear and returned count. |
| `SendVote`, `ClosePoll` | [opaque_multivote_retract_and_sender_close_are_fenced_and_local](../crates/tinkle-sdk/src/updates/engagement_tests.rs) | Option bytes, retraction, matching message and closed state. |
| `GetUnreadMentions` | [cold_foreground_discovers_positive_chat_membership_without_an_observer](../crates/tinkle-sdk/src/updates/unread_tests.rs) | Foreground discovery, exact page and local membership. |
| `GetUnreadReactions` | [dialog_repair_uses_absolute_counts_and_known_empty_outbox](../crates/tinkle-sdk/src/updates/unread_tests.rs) | Restart with outstanding demand; known zero vs unknown. |
| `GetPollResults` | [production_supervisor_fills_missing_poll_and_repairs_changed_aggregate](../crates/tinkle-sdk/src/updates/engagement_refresh_tests.rs) | Two exact reads, quiz disclosure and changed total. |
| `BatchGetMessageReactions` | [participants_batch_supplements_only_absent_summaries_and_caps_prefix](../crates/tinkle-sdk/src/updates/participants_tests.rs) | Direct worker with discovery enabled, exact batch and supplemental summary. |
| `ListMessageReactions`, `GetPollVotes` | [participants_repair_without_browsing_then_page_filter_and_invalidate_locally](../crates/tinkle-sdk/src/updates/participants_tests.rs) | Worker paging, unfiltered requests, ordered local identities and invalidation. |

The last six use `application_scope=repair-to-local`. Execution belongs to a
worker and application to a separate committed reader in the same test. Neither
a local miss nor a cache admission constant demonstrates an RPC. Additional
fixtures cover `SetDraft`, [read acknowledgments](#exact-acknowledgments),
`DeleteHistory`, and `SendReaction`.

### Channel history and live activity

All six rows have focused execution and application evidence. Only four have a
typed RPC trigger. `chat_exports` lists the other checked FFI paths separately.

| RPC | Typed trigger | Primary fixture and evidence |
|---|---|---|
| `Channels/GetChannelMessages` | — | [ambiguous_delete_reopens_as_exact_reads_not_command_replay](../crates/tinkle-sdk/src/chats/mutations/channel_tests.rs): after reopen, the supervisor requests the exact channel and IDs. The local lookup shows the newer body and withholds omitted and expiring bodies. |
| `Channels/ReadChannelHistory` | `Chat.readChannelThrough` | [only_visible_channel_anchors_and_bounded_selections_dispatch](../crates/tinkle-sdk/src/chats/mutations/channel_tests.rs): visible wide ID, both acknowledgments and repair demand without an inferred read marker. |
| `Channels/DeleteChannelMessages` | `Chat.deleteChannelMessages` | [affected_count_is_not_identity_and_withdrawals_survive_invalid_receipts](../crates/tinkle-sdk/src/chats/mutations/channel_tests.rs): bounded count, missing or invalid receipt, separate outer and nested withdrawals. Counts alone identify no removed messages. |
| `Channels/DeleteChannelHistory` | `Chat.clearChannelHistory` | [only_visible_channel_anchors_and_bounded_selections_dispatch](../crates/tinkle-sdk/src/chats/mutations/channel_tests.rs): explicit `ForMe` vs `ForEveryone`, false vs true, no inferred removals. |
| `Messages/SetTyping` | `Chat.sendActivity` | [exact_chat_and_thread_commands_preserve_false_and_cancel](../crates/tinkle-sdk/src/chats/activity/send_tests.rs): chat vs thread root, false acknowledgment and explicit cancellation. `MessageThread.sendActivity` is a second entry for the same RPC. |
| `Messages/GetRoomOnlineCount` | — | [sampled_zero_expires_at_observation_time_and_invalid_replies_are_ignored](../crates/tinkle-sdk/src/updates/activity_tests.rs): supervised group requests, malformed and withheld samples, observed zero and expiry. A separate channel fixture checks a late reply cannot replace a live sample. |

`GetChannelMessages` retains the catalog route `Unary`. The [unary sweep](../crates/tinkle-sdk/tests/service_catalog.rs)
checks 160 dispatches and four configuration refusals (`unary_denial_test`). Both
raw entry points refuse it too. Only [refresh_channel](../crates/tinkle-sdk/src/updates/channel.rs)
uses `update_rpc` for this repair. `Chat.localMessagesById` reads committed slots;
it does not start repair. Both this repair and `GetRoomOnlineCount` are Managed.
Sampling waits for foreground sync and yields after a page of eight, even without observers.

The [channel exports](../bindings/tinkle-sdk-ffi/src/chats/channel.rs) preserve
64-bit IDs, optional mutation controls and the two scopes checked by
`channel_history_scopes_are_distinct_and_round_trip`. The [activity exports](../bindings/tinkle-sdk-ffi/src/chats/activity.rs)
provide `Chat.observeActivity`, `MessageThread.observeActivity` and
`Chat.observeOnlineCount`. `ChatActivitySubscription` and `ChatOnlineCountSubscription`
each expose `next`, `isCurrent` and `stop`. The synchronous check compares a held
snapshot with its original delivery proof and current projection. Expiry, withdrawal
or stop can invalidate it without another pull. The FFI fixture checks owned snapshot
round trips, including absent and zero samples. An absent sample means unknown; an absent snapshot
ends observation. Observation does not trigger [sampling](../crates/tinkle-sdk/src/chats/activity/sampling.rs).

### Contact writes

Five owner-scoped `Client` operations in `contact_reads/writes.rs` have four
primary fixtures in `tests/contact_reads.rs`. Each exchange checks the RPC path
and encoded request. The two saved-contact operations share a test.

| Contacts method | Rust operation | What the fixture checks |
|---|---|---|
| `ImportContacts` | `import_contacts` | Unresolved numbers and explicit retries remain distinct. The client does not resubmit the batch. |
| `AddContact` | `add_contact` | The resolved contact matches the submitted selectors and custom ID. |
| `DeleteContacts` | `delete_contacts` | A confirmed report preserves the count and failed IDs, including partial or total failure. |
| `DeleteByPhones` | `delete_saved_contacts` | The request names specific numbers and requires a positive acknowledgement. |
| `ResetSaved` | `clear_saved_contacts` | Clearing requires a separate empty request and a positive acknowledgement. |

The audit also checks invalid inputs, owner mismatch and unconfirmed reports.
Import tests cover a held attempt, duplicate dispatch prevention and owner change.
The reset test distinguishes redacted refusals from unknown outcomes. These writes
use `contact_reads::attempt` and validate replies in `contact_reads/writes/reply.rs`.
These fixtures do not establish generated adapter delivery. See the separate
[recipient-worker tests](#account-recipient-fixtures-tags-2835) for `ContactsChanged` repair.

### Groups, channels and bots

The [room and bot APIs](community.md) separate supervised reads from local
observations. `community_read_evidence` checks both call sites. The
[room tests](../crates/tinkle-sdk/src/updates/room_state/tests.rs) compare the
exact wire requests with the committed details, member and join-request pages.
They exercise live withdrawal, page replacement, malformed and denied reads,
partial lists, and a role change during command admission. The
[management tests](../crates/tinkle-sdk/src/sending/room_management_tests.rs)
cover group changes, channel review, partial invitations and an explicit
username check. A check does not imply assignment.

The [human settings tests](../crates/tinkle-sdk/src/updates/bots/display_tests.rs)
distinguish selection, intent and committed readback. The normal-build
consumer separately checks exact recipient repairs before checkpoint advance
and the foreground views after commit and restart. The Rust-only
[bot host peer](../crates/tinkle-sdk/tests/bot_runtime.rs) verifies staged
delivery and activation, interruption, rotation, retirement, bot-self operations
and exact DM lookups. Human enrollment and session review cannot substitute
for that proof.

### Human-owner bot sessions

`Bots/GetBotSessions` and `Bots/RevokeBotSession` use the native Rust methods
`client.bots().load_bot_sessions(bot_id)` and
`client.bots().revoke_bot_session(bot_id, session_id)`. The encrypted loopback
fixture in `tests/bot_sessions.rs` checks both method paths and encoded requests.
It checks snapshot order, timestamp precision, invalid and duplicate identities,
and revocation of the selected session. Separate tests cover scope loss, redacted
denials, ambiguous replies, dropped callers and reconnect without replay.
Only a current positive reply confirms revocation. A later list is a new read.
The server decides bot ownership. Neither operation signs in a bot, and the
public raw call paths reject both methods.

### Recent reactions

`Messages/GetRecentReactions` has two distinct paths. The `services::get_recent_reactions`
facade test checks the collection limit. The focused application test calls
`Client::load_recent_reactions(42)` and checks the empty request, ordered plain
and exact-version custom choices, and absence of a recipient collection write.
The owner ID stays local. A custom choice grants no asset or file access.

The same fixture separately calls `update_step` with two `RecentReactionsChanged`
hints. In test builds they trigger one `updates::fetch_recent_reactions` reread
and an ordered replacement with the page checkpoint. Other cases check malformed
hints, rollback and retry, wipe, generation loss, and storage isolation across
reopen and reset. Non-test projection rejects this hint. The public read does not
advance replay or establish `MessageReactionsChanged` behavior.

### Desktop Rust confirmations

`Calls/EndGroupCall` and `Help/AcceptTermsOfService` are managed operations for
opted-in Rust hosts on Linux, macOS and Windows. `RestrictedHost::opt_in` binds
the displayed owner and Returning connection. Both use `restricted::submit`.
Their `raw_denial_test` covers both public raw entry points, separate from the
positive and negative cases in `tests/restricted.rs`. Neither is a named unary.

- `restricted::accept_terms_of_service` rechecks the displayed document and exact
  consent ID. Only a positive acknowledgement confirms acceptance. The tests
  distinguish refusal, malformed replies and late success after denial.
- `restricted::confirm_end_group_call` rechecks management authority and the
  reviewed live call. `restricted::verify_end` requires a newer matching ended
  snapshot with zero participants. A hint alone cannot confirm termination.
  Tests include stale review, retained work, refusal and connection loss. This
  evidence does not cover Leave or authorize mobile End.

### Sensitive content

`Account/GetContentSettings` and `Account/SetContentSetting` remain unary routes.
The focused evidence is for `content_settings::load_sensitive_content` and
`content_settings::set_sensitive_content` on the current owner. The setter reads
first, skips a match and toggles only the sensitive scope. It can reread after
an ambiguous result, but an observed value does not confirm who changed it.
`tests/content_settings.rs` checks request bytes, both directions, overlap,
malformed input, denial, owner replacement and reconnect without replay.
The operation checks the preference independently of repeated updates. Raw and
typed toggles share a writer guard. The result does not establish recipient replay.

## Response updates

The Python audit checks the schema pin, lock checksum, catalog digest and route
manifest. It joins the declared `response` to the exact generated extractor arm
using `prost_response` (for example, `SetHistoryTTLResponse` becomes
`SetHistoryTtlResponse`). It does not infer types from method names. The only
non-output arm is `UpdateBatch`, nested under `ListUpdates`. `response_updates`
is true for 145 outputs and false for 140, including `ListUpdates` itself.

The independent Rust test `response_extraction_matches_each_descriptor_output`
reads the embedded descriptor and checks every path and output. It identifies
the direct `repeated tinkle.v1.Update updates` field by name, type and cardinality.
It checks empty extraction on every default response, then encodes two distinct
entries at each matching field's declared tag and checks decoded order and content
through `tinkle_response_updates!`. This tests extraction, not domain behavior.

`response_handling` describes the reviewed route, not every way to call a method:

- `typed-hints` (37): 18 named unaries use `service_catalog::invoke_with_updates`;
  16 facades reach it through `service_catalog::invoke`. Three managed session commands use
  `service_catalog::session_command`. Selected changes can request reads or
  invalidate state. This does not establish projection or settlement.
- `room-receipt` (26): [room commands](../crates/tinkle-sdk/src/sending/direct/rooms.rs)
  bind creation, invitations, private or room bot interactions and single boolean
  acknowledgments to the original request. [Host tests](../crates/tinkle-sdk/src/sending/room_command_tests.rs)
  check withdrawal after cancellation. This is not roster or permission coverage.
  Two identical title hints for a cached group produce one `GetChats` read.
  Only that current response can replace the title, and an intervening
  withdrawal prevents replacement.
  [Scoped retries](../crates/tinkle-sdk/tests/support/community_recovery.rs)
  use the original creation or bot key only on explicit intent.
  The [17 channel commands](../crates/tinkle-sdk/src/sending/channel_command_tests.rs)
  are single attempts. Their application evidence covers independent withdrawal
  after cancellation, not completed channel management. A cached channel title
  can change through exact `GetChannels` readback, not from the requested text.
  Both alias writes are restricted on the consumer boundary. A later assignment
  snapshot cannot settle a lost unkeyed write.
- `workforce-receipt` (one): [subject and entity validation](../crates/tinkle-sdk/src/sending/direct/workforce.rs)
  exercises a synthetic workforce caller. Consumer bindings refuse both methods;
  staff information never enters the consumer directory or update feed.
- `provider-refusal` (one): `SubmitPayment` refuses along with form and
  validation requests. [Original-UUID lookup](../crates/tinkle-sdk/src/billing/submission.rs)
  can inspect an existing LAB submission without creating one or granting credit.
- `billing-receipt` (4): [private operations](../crates/tinkle-sdk/src/sending/direct/payments.rs)
  separate quotes, one-shot claims, refund status and verification from current LAB
  coverage. No charge, native launch, credit or settlement is inferred from a hint.
- `call-control-receipt` (19): [group commands, presentation and history](../crates/tinkle-sdk/src/sending/direct/group_calls.rs)
  bind the original selector before stripping updates. Pending visibility,
  generation and collection reads are fenced separately. [Tests](../crates/tinkle-sdk/src/sending/group_command_tests.rs)
  use synthetic endpoints, not media or server permission evidence.
- `direct-call-receipt` (8): [direct calls](../crates/tinkle-sdk/src/sending/direct/calls.rs)
  return only the checked call ID, private endpoint result or acknowledgement.
  Recovery is separate from dialing, answering or publishing media.
- `boost-receipt` (1): [assignment](../crates/tinkle-sdk/src/sending/direct/boosts.rs)
  checks acceptance against current inventory without equating owner and room
  revisions. The [held-read fixtures](../crates/tinkle-sdk/src/sending/boost_command_tests.rs)
  exercise independent room access. The [managed path](../crates/tinkle-sdk/src/community/boosts.rs)
  captures the prior room on first execution, and [foreground repair](../crates/tinkle-sdk/src/boost_repair.rs)
  reads affected rooms after acceptance. An ambiguous RPC is not a stale-key refusal.
  The [assignment peer](../crates/tinkle-sdk/tests/support/boost_peer.rs) checks
  fresh release and reassignment, competing moves after response loss, identical
  retry bytes and refusal of a second retry after settlement. [Offline expiry](../crates/tinkle-sdk/src/updates/benefits_tests.rs)
  withdraws the slot without erasing the local retry selection.
  [Lost-reply tests](../crates/tinkle-sdk/tests/support/boost_rejection.rs) distinguish
  published-pin refusal from [offline candidate](../PROTO_PINNING.md#offline-boosts-receipt-checks)
  settlement. Only the latter recognizes an exclusive, matching first-execution rejection.
- `bot-receipt` (9): [settings and consent](../crates/tinkle-sdk/src/sending/direct/bots.rs)
  return only a boolean. The [fixture](../crates/tinkle-sdk/src/sending/bot_command_tests.rs)
  checks request identity, withdrawal and the five scoped current reads, not
  recipient inventory or live backend ownership.
- `publication-receipt` (2): [direct publication](../crates/tinkle-sdk/src/publications/direct.rs)
  checks the required IDs separately from [retained settlement](../crates/tinkle-sdk/src/publications.rs).
  Direct callers cannot confirm a pending local slot.
- `social-receipt` (7): [existing publication commands](../crates/tinkle-sdk/src/sending/direct/social.rs)
  distinguish a Daily from a Post. Saving returns the original Post identity,
  not a visibility grant. Other commands have no identity payload. Seen state,
  like counts and viewer access require independent reconciliation.
- `sticker-receipt` (15): [collection and pack commands](../crates/tinkle-sdk/src/sending/direct/stickers.rs)
  check the original selector, order, owner and applicable revision or acknowledgment.
  The shared [withdrawal tests](../crates/tinkle-sdk/src/sending/sticker_command_tests.rs)
  do not establish current catalog membership or media permissions.
- `call-hint` (1): [desktop End](../crates/tinkle-sdk/src/restricted.rs)
  isolates original-wire hints and withdrawals. Confirmation requires a newer
  matching terminal read and an empty roster. A hint alone is never confirmation.
- `send-receipt` (3): [direct sends](../crates/tinkle-sdk/src/sending/direct.rs)
  validate the original sender, target, keys and disclosed bodies. The
  [retained writer](../crates/tinkle-sdk/src/sending/carriers.rs) separates
  withdrawal delivery from receipt settlement. `response_updates::send_dialog_hint`
  requests dialog repair on live replies only. It never proves acceptance.
- `schedule-receipt` (1): [owned schedule cancellation](../crates/tinkle-sdk/src/sending/direct/scheduled.rs)
  returns checked canceled jobs only. [Host tests](../crates/tinkle-sdk/src/sending/scheduled_tests.rs)
  cover explicit lookup after lost replies and independent withdrawals on malformed results.
- `durable-hints` (10): five visual submissions and five cancellations use
  [`service_catalog::route_action_reply`](../crates/tinkle-sdk/src/service_catalog.rs)
  for eligible live siblings. See [durable reply evidence](#durable-reply-evidence).
- `no-field` (140): no direct repeated field. This says nothing about nested data.

`typed_extractor` records **137 update-bearing typed adapters**, including six
direct alternatives for durable methods. They overlap the route inventory.
All 145 direct fields have source handlers; that does not prove every sibling
is applied or that a command succeeded.
`response_test` links the session commands, mixed `SetDraft` reducer fixture,
`EndCall` inbox fixture, `EndGroupCall` paired-room host probe and the channel
deletion compatibility fixture. `response_entries!` chains `updates` with
`affected.updates` for `DeleteChannelMessages` only.
`compatibility_reply_routes_both_lists_without_rewriting_the_receipt` checks the
unchanged valid reply and both removals. The scoped command instead appends the nested
entries in [channel.rs](../crates/tinkle-sdk/src/chats/mutations/channel.rs).
`mutation_validation.channel_methods` records field 2 for the three channel
commands separately from the Account and Contacts workflows below.

`services::call_with_withdrawals` returns an error on malformed receipts. Only
independently validated negative frames can survive, never a merged positive
receipt. The [repair fixtures](../crates/tinkle-sdk/src/chats/mutations/channel_repair_tests.rs)
check both call paths, ambiguous nested selectors, activity withdrawal on the
original generation and a history clear rechecked in batches of 100 and five
across reopen.

`ConfirmSession`, `RevokeSession`, and `RevokeSessions` share the
[mixed-reply fixture](../crates/tinkle-sdk/src/session_review_tests.rs)
`session_commands_route_mixed_updates_and_refresh_from_full_reads_only`. It
checks action hints even on `revoked=false`, holds the full read, and verifies
that only the read replaces the list. [Command review](device-enrollment.md#session-review-and-state)
requests a read independently of the extractor. Routing sibling hints is
best-effort on the original Active generation; it never confirms a command,
replays a mutation, or advances a recipient cursor.

### Exact acknowledgments

The [wire tests](../crates/tinkle-sdk/src/service_catalog/mutation_response_tests.rs)
check [exact read acknowledgments](rpc-inventory.md#exact-read-acknowledgments)
for `MarkHistoryRead`, `ReadThread`, `ReadMentions`, and `ReadReactions`:
omitted false or one boolean, never merged singular fields. [Scoped command
tests](../crates/tinkle-sdk/src/chats/mutations/command_reply_tests.rs) check
the reserved target, root, and read kind, independent withdrawals, and rejection
of duplicate success even when readback matches. `SetTyping` has no update list.

[Channel receipt tests](../crates/tinkle-sdk/src/chats/mutations/channel_receipt_tests.rs)
cover false and contradictory booleans for read-through and history clearing,
nested deletion, and interruption. The compatibility case requests the same ID
twice: zero and one pass, while two, a negative count, or missing `affected`
permit only independent withdrawals. See [count validation](rpc-inventory.md#exact-read-acknowledgments).

For retained `SendReaction`, [engagement tests](../crates/tinkle-sdk/src/updates/engagement_command_tests.rs)
cover exact message and choice validation, conflicting withdrawals, and repair
without granting access to an uncached ID. Denial or waiter drop while SQLite
is blocked preserves the frozen intent and repair demand on both paths.
[Sidecars and positive sibling bodies](../crates/tinkle-sdk/src/chats/mutations/command_reply_tests.rs)
wait for slot commit; independent withdrawals can survive rejection.

### Durable reply evidence

The [group photo fixtures](../crates/tinkle-sdk/tests/domain_actions/chat_photo.rs)
exercise actor-wide claims across SQLite handles, lost submission and cancellation
replies, exact recovery after reopen and suppression of stale photo representations.
[Two-client tests](../crates/tinkle-sdk/src/actions/visual_tests/chat_photo.rs)
hold a binding refusal across a dropped waiter. The competing client cannot
recover or cancel that key while the original rejection is waiting to commit.
[Room withdrawals](../crates/tinkle-sdk/src/profile_command/room_reply_tests.rs)
protect reads through the negative writes, not through unrelated hint retries.
The receipt stores no room body and grants no file access.

The [send status fixtures](../crates/tinkle-sdk/tests/domain_actions.rs)
separate the original acceptance from current history. `GetSendStatus` can
return original bodies only. `GetMessages` can return an edited body for
the same sender, target, message and album. `CancelSend` applies independently
valid withdrawals before waiting for settlement. Only a durable canceled
decision proves that the send was prevented.

The [route table](rpc-inventory.md#durable-replies-and-recovery) pairs every
visual submission and cancellation with its original selector and status read.
Under `tinkle_async_actions`, [`actions::run_action`](../crates/tinkle-sdk/src/actions.rs)
and the [selector-only `CancelSend` path](../crates/tinkle-sdk/src/sending/attachments.rs)
separate live delivery from job settlement:

- [`action_receipt`](../crates/tinkle-sdk/src/service_catalog/mutation_response.rs)
  finds the update tag from the declared output, limits the envelope to 4 MiB
  and 4,096 framed updates, and deduplicates independently valid changes. An
  invalid framed change need not invalidate an exact receipt. Duplicate status
  fields cannot combine into success. Status reads require one exact snapshot.
- The [delivery worker](../crates/tinkle-sdk/src/actions/reply.rs) captures the
  original scope before dispatch and limits concurrent deliveries to eight.
  Positive message, edit, poll, and reaction bodies wait for a successful
  decision against the original job and private evidence, including the SQLite
  revision check. A conflict, invalid receipt, or dropped decision can still
  leave independent withdrawals and read demand on the original ACTIVE owner.
  Bootstrap compatibility cannot publish account data.
- [Profile commands](../crates/tinkle-sdk/src/profile_command.rs) share an
  eight-delivery limit per client across direct and retained writes. An
  admitted removal blocks local message reads while storage cannot record it.
  A failed cache identity read retries without holding the commit lock; a changed
  identity retires the work. [Fault fixtures](../crates/tinkle-sdk/src/profile_command/retained.rs)
  distinguish a dropped waiter, a closed socket and replacement storage.
- The retained receipt omits result bodies and sibling updates. Private evidence
  prevents identity changes across withholding and reopen; it cannot redisclose
  a withheld result. A Get or stored receipt does not replay live siblings.
  Sibling delivery is separate from the outbox transaction and moves neither
  the target journal nor the recipient checkpoint.

[Domain action fixtures](../crates/tinkle-sdk/tests/domain_actions.rs) cover
mixed frames, stale imported cancellation, conflict after withholding, album
order, lost replies, and status-only restart. [Visual dispatch fixtures](../crates/tinkle-sdk/src/actions/visual_tests.rs)
check denial, replacement, and dropping a waiter before the decision.
`direct_cancel_test` checks all five [single-attempt cancellations](rpc-inventory.md#durable-replies-and-recovery)
with valid and ambiguous receipts, independent withdrawals, and unchanged jobs.

`Social/PublishDaily` and `Social/PublishPost` remain Unary. `retained_reply_owner`
identifies [publications::finish_reply](../crates/tinkle-sdk/src/publications.rs)
for retained submit and retry only. The [retained reply tests](../crates/tinkle-sdk/src/publication_reply_tests.rs)
check that positive siblings require an exact receipt and successful slot CAS.
Duplicate or incomplete IDs, a revision conflict, a failed write, or a dropped
decision cannot authorize additions. Valid withdrawals can survive, and stored
receipts never replay updates.

### Account and Contacts mutation wire validation

[`service_catalog/mutation_response.rs`](../crates/tinkle-sdk/src/service_catalog/mutation_response.rs)
checks the exact wire fields of 19 Account/Contacts mutation replies before
protobuf decoding can merge contradictory evidence. It rejects duplicate singular
fields recursively, conflicting or repeated oneof cases, non-boolean scalar
values, and invalid receipt enums. Legal repeated fields and repeated update
entries remain distinct; future update cases are opaque hints, not receipt proof.
The domain owner must still validate the receipt and original scope.

[Structural tests](../crates/tinkle-sdk/src/service_catalog/mutation_response_tests.rs)
enumerate all 19 replies and sampled nested singular occurrences. Encrypted
workflow checks are separate: [identity](../crates/tinkle-sdk/tests/identity.rs),
[contacts](../crates/tinkle-sdk/tests/contact_reads.rs),
[content settings](../crates/tinkle-sdk/tests/content_settings.rs),
[preference writers](../crates/tinkle-sdk/tests/support/preference_writers.rs), and
[session review](../crates/tinkle-sdk/src/session_review_tests.rs).
The sampled methods are:

| Service | Reviewed response workflows |
|---|---|
| Account (12) | `UpdateNotificationSetting`, `ResetNotificationSettings`, `SetPrivacy`, `ChangePhoneNumber`, `SetContentSetting`, `UpdateProfile`, `UpdateUsername`, `SelectProfilePhoto`, `DeleteProfilePhoto`, `ConfirmSession`, `RevokeSession`, `RevokeSessions` |
| Contacts (7) | `ImportContacts`, `AddContact`, `DeleteContacts`, `DeleteByPhones`, `ResetSaved`, `Block`, `Unblock` |

Deterministic cancellation fixtures observe dispatch, drop the held caller, and
assert exactly one mutation for every method. The eleven alternate writers reuse
`service_catalog::route_domain_hints` for configuration, actions, dialogs, calls,
and publication invalidation without applying account siblings twice. Malformed
receipts retain conservative negatives for the **original** account before any
protected-store or SQL await; no merged positive receipt is salvaged. SQL failure
or cancellation retains enrollment-owned work, blocks reads, and permits local
negative retry only, without retrieval or mutation replay.

[Final-delivery fixtures](../crates/tinkle-sdk/tests/support/account_delivery.rs)
check synchronous preference-slot and directory-revision fences after the last
await, with unchanged controls and zero extra retrieval. Internal preparation is
separate from public delivery checks so obsolete preparation does not report
spurious busy failures. Bounded fixture-only retries accept only the three exact
read-scope `Sync` errors under the original deadline; they do not retry mutations,
change semantic assertions, or turn unknown into success. See
[rechecking the evidence](#rechecking-the-evidence) for host test selections.

`call_delivery` traces `call_updates::apply` through `sync::receive` to
`client::next_event`. Admitted changes can wake the reader with `CallsChanged`;
delivery rechecks the live manager and scope. The group admission test checks
the reducer. In `examples/support/paired_room_probe.rs`, the manager observes
`CallsChanged` from a successful `EndGroupCall` reply. The original participant
receives a notification in both the success and lost-reply cases. A lost reply
leaves the manager's outcome uncertain. The probe checks one end attempt and
newer terminal reads on both clients. This is an encrypted host fixture, not
mobile acceptance or recipient replay.

## Application and recipient evidence

- **Execution:** `focused` links an operation to a behavioral fixture. `dispatch-only`
  links the named unary loopback sweep, which checks routing, not domain semantics.
  `unavailable` is a refusal; `test-only` is restricted recipient recovery. Neither
  authorizes production dispatch.
- **Application:** inspect `application_owner`, `application_scope` where present,
  and `application_test` separately from execution. Both Updates methods and
  three provider-dependent payment paths are blocked. Neither thread reads nor
  block confirmations establish `ThreadChanged` or `PeerBlockChanged` replay.
- **Cache only:** `local_snapshot` retains the no-RPC list and history tests
  separately from remote evidence. `chat_revisions` records committed snapshot
  revisions and the local observer separately, outside both inventories. It can
  coalesce commits and ends on owner loss or wipe. It is not a replay cursor.
- **Recipient replay only:** `test-only` links a fixture, which may check
  rejection rather than success. `source-only` identifies a branch without a
  focused audit anchor. Neither label enables `UpdatesService`. The reducers
  compile in native builds; only fixtures supply positive [recipient admission](rpc-inventory.md#recipient-catch-up--internal-rust-experiment-only).
  Live notifications, reply hints, and `publication_viewer` invalidations are
  separate evidence and cannot move the recipient checkpoint.

`python3 -B scripts/recipient-consumer.py` builds the [normal consumer](../scripts/recipient-consumer.py)
in a disposable workspace. It first checks empty and populated examples for
every tag and both raw-path refusals. The [encrypted application cases](../scripts/fixtures/recipient-application.rs)
count distinct durable tags only after actual supervisor settlement. They
also reject mixed pages containing live or restricted changes and visual
jobs with no retained request. They reopen a populated replacement build
and check new owner traffic separately from the prior connection.
The call cases use an encrypted access-change notification and a temporary
SQLite failure trigger. They reopen both a completed view and a hidden
reset chunk while the withdrawal is still blocked. The replacement may
reuse direct-call work, but not private group data. The page-based
withdrawal is checked independently, before any reset can hide it.

The consumer takes no arguments. It constructs its examples in memory,
starts its own encrypted loopback peers and never exports a fixture file or
launches a companion checker. The fixture grant exists only in the disposable
executable. Source checks in `normal_probes` are not run results.

### Chat recipient fixtures

- `TypingChanged` and `RoomOnlineCountChanged` reject replay.
  [recipient_rejects_both_live_cases_and_restart_has_no_activity](../crates/tinkle-sdk/src/updates/activity_tests.rs)
  checks each rejected page at the old checkpoint, delivers the same changes live,
  then reopens with neither activity nor a sample. `live_test` links separate
  expiry, cancellation, ordering, and withdrawal checks.
- `MessagePinsChanged` requests rereads for chat and thread scopes.
  [Thread list tests](../crates/tinkle-sdk/src/updates/thread_lists_tests.rs)
  include `unscoped_pins_commit_exact_bodies_and_empty_selector_repair_with_checkpoint`.
  Invalid selectors and foreign replies retain the cut. Empty selectors queue
  repair, while eligible named IDs can also fetch exact bodies.
- `MessageReactionsChanged` and `PollChanged` require eligible bodies.
  The [shared page](../crates/tinkle-sdk/src/updates/engagement_tests.rs)
  `recipient_tags_7_8_and_11_commit_once_preserving_order_and_quiz_privacy` checks
  rollback, checkpoint advance, reaction choices and withheld quiz answers. Tag 11
  remains a separate reread, with its own primary fixture. `GetRecentReactions.live_refresh_test`
  covers [session refresh without recipient progress](../crates/tinkle-sdk/src/updates/engagement_refresh_tests.rs).
- `DraftChanged` requests a reread. [The draft fixture](../crates/tinkle-sdk/src/updates/own_dialog_tests.rs)
  `recipient_draft_changed_17_commits_only_refresh_then_rereads_recreated_source`
  checks the old cut on malformed input and durable refresh demand on success.
  The prior draft stays visible until a separate dialog read after reopen.
- `ReadStateChanged`, `UnreadMentionsChanged`, and `UnreadReactionsChanged` have
  [chat demand and repair checks](../crates/tinkle-sdk/src/updates/unread_tests.rs).
  The page requests repair; it does not supply the repaired list or absolute counts.

#### Message eligibility and access

For live, reply, and recipient body projection, [`Page::body_ops`](../crates/tinkle-sdk/src/updates.rs)
requires a positive sender and body revision. [Visibility](../crates/tinkle-sdk/src/chats/snapshots.rs)
requires positive `accept_seq`, zero TTL, and scheduling state `Unspecified`,
`NotScheduled`, or `Sent`. A DM sender must be the owner or peer. A body
does not establish dialog membership. Explicit removals require 1–100 unique
positive IDs, recognized scopes, and positive revisions when supplied.

[Live and reply handling](../crates/tinkle-sdk/src/updates/messages.rs) collects
withdrawals separately. If the 2 MiB or 100-item projection budget overflows,
the worker requests target reads instead of publishing a body prefix. Storage
receives batches of up to 100 per category. Failed queue writes can back off
and retry under the original scope; the limits bound individual batches, not
total retry time. A proof captured after notifications could have queued permits
withdrawals and repair, not those queued bodies.

[Access fixtures](../crates/tinkle-sdk/src/updates/message_access_tests.rs) check
quarantine, a held head racing another withdrawal, and [conclusive hidden
outcomes](rpc-inventory.md#access-and-hidden-conversations). A definitive target
miss or explicit empty end can retire the current work without restoring access.
An ambiguous or denied read cannot. Recipient completion rolls back with the
checkpoint; the earlier withdrawal remains effective.

### Account recipient fixtures, tags 28–35

Account and people hints have test-only **reread** evidence in
[`updates/account_tests.rs`](../crates/tinkle-sdk/src/updates/account_tests.rs)
and [storage account tests](../crates/tinkle-sdk-storage/src/updates/account_tests.rs).
They cover scoped negative effects, coalescing, checkpoint transactions,
malformed and unsupported siblings, nonadvancing partial pages, rollback,
reopen/reset, isolation, and process exit. A blocked mixed page can commit valid
withdrawals and repair obligations at the **old** checkpoint without accepting
its positive effects.

The [worker tests](../crates/tinkle-sdk/src/updates/worker_tests.rs) drive
encrypted recipient RPCs through the committed supervisor and actual account
read owners, without seeding repaired rows:

- `recipient_initial_cut_and_reset_wait_for_all_actual_account_workers` checks
  initial cut and reset while directory, preferences, self, and session replies
  are held.
- `recipient_all_eight_tags_wait_for_real_replies_and_refence_inflight_hints`
  checks each tag 28–35 plus owner tag 28, including preference/self hints during
  held reads. The held repairs report `Failed`, not `CaughtUp`, until the
  workers settle the durable obligations. Denial instead yields `Unknown`.
- `recipient_interrupted_restart_reissues_durable_work_without_reseeding`
  stops and drops the client, reopens the same SQLite state, and resumes the
  original cut and work. This is **stop/drop/reopen**, not an OS-kill test.

[Owner repair](../crates/tinkle-sdk/src/updates/worker_owner_tests.rs) can finish
hidden after a definitive `GetUserComplete` `NotFound` or a valid, exact owner
reply omitting the phone. The [revision-bound hidden marker](../crates/tinkle-sdk-storage/src/updates/account_tests.rs)
survives reopen but not fresh invalidation. No profile is disclosed or sign-out
inferred. Malformed or transient replies cannot settle the read; direct
`get_self_profile` still requires a phone.

[Denial and source-loss tests](../crates/tinkle-sdk/src/updates/worker_denial_tests.rs)
check that obligations survive reopen and late successes cannot repair the old
scope or publish a stale session list. [Completion tests](../crates/tinkle-sdk/src/updates/configuration_barrier_tests.rs)
exercise the [shared checks](rpc-inventory.md#recipient-completion-test-only)
with held reads, newer hints during commit, and filtered terminal polls.
[Configuration fixtures](../crates/tinkle-sdk/src/updates/configuration_tests.rs)
cover invalid validators and broader reconciliation across restart.
`WorkforceUserInfoChanged` blocks the page without delivering administrative records.

### Domain recipient fixtures (test only)

These fixtures exercise the [domain handlers](rpc-inventory.md#domain-reads-and-projections-test-only)
inside recipient processing. A supporting read does not establish a separate
focused application route. Missing authority, conflicting evidence, and
exhausted read budgets can block progress rather than publish a partial result.

| Fixture | Evidence and limit |
|---|---|
| [Sender settlement](../crates/tinkle-sdk/src/updates/settlement_tests.rs) | Retained immediate-send identities, ordered album status, and exact schedule reads. No command replay or hydration from an original result body. |
| [Visual jobs](../crates/tinkle-sdk/src/updates/visual_jobs_tests.rs) | `ChatPhotoUpdateChanged`, `ChannelPhotoUpdateChanged`, `ProfilePhotoUpdateChanged`, and `AssetChangeChanged` select original status reads. Mixed-page restart checks reduced receipts; malformed, unmatched, denied, or superseded reads cannot settle the job. |
| [Representations](../crates/tinkle-sdk/src/updates/representations_tests.rs) | Selected avatars and exact sticker versions, withheld results, and replacement races. Separate from [job recovery](rpc-inventory.md#sender-and-visual-recovery-test-only) and file authorization. |
| [Stickers](../crates/tinkle-sdk/src/updates/stickers_tests.rs) | Ordered collections, exact pins, omission, and withdrawal across reopen. A catalog change cannot rewrite a message's version pin. |
| [Rooms](../crates/tinkle-sdk/src/updates/rooms_tests.rs) | Group and channel routing, scoped withdrawal, and complete reads. Unknown routes and incomplete lists fail. |
| [Bots](../crates/tinkle-sdk/src/updates/bots_tests.rs) | Ownership loss, command scopes, language selectors, and consent isolation. Private overrides cannot cross roles. |
| [Calls](../crates/tinkle-sdk/src/updates/calls_tests.rs) | Pinned fixture snapshots and access withdrawal. `CallSignalsAvailable` and `CallConnectionRefreshRequired` reject progress; neither can restore an endpoint. |
| [Benefits](../crates/tinkle-sdk/src/updates/benefits_tests.rs) | LAB-only payment/refund relationships, entitlement expiry and boost reads. Initial and reset builds bind the private inventory to the original installation. No billing action, entitlement grant or complete room discovery. |
| [Publications](../crates/tinkle-sdk/src/updates/publications_tests.rs) | Viewer-scoped Daily and post metadata, ordered availability, likes, and removal races. No replay of private content. |

[Mixed pages](../crates/tinkle-sdk/src/updates/mixed_tests.rs) exercise withdrawals
at the prior checkpoint, an aborted commit, retry, and repair after reopen.
[Position tests](../crates/tinkle-sdk-storage/src/updates.rs) check partial-token
cycles across reopen and pending targets beyond a single admission batch.

## Rechecking the evidence

For journal application, durable replies, sync status, and restart boundaries:

```sh
cargo test --offline --locked -p tinkle-sdk --test journal --test domain_actions
cargo test --offline --locked -p tinkle-sdk --lib -- sync_status cloud::updates:: read_acknowledgments duplicate_success
cargo test --offline --locked -p tinkle-sdk-storage --lib -- lifecycle_tests transaction_tests updates::
cargo test --offline --locked -p tinkle-sdk-ffi --lib -- sync_status retained_database
```

For owner commands, local projections, device review, and deletion recovery:

```sh
cargo test --offline --locked -p tinkle-sdk --test identity
cargo test --offline --locked -p tinkle-sdk --lib session_review_tests::
cargo test --offline --locked -p tinkle-sdk --test enrollment_integration -- self_profile:: account_state:: deletion_restart::
```

For account recipient, migration, and runtime fixtures:

```sh
cargo test --offline --locked -p tinkle-sdk --lib account_tests::
cargo test --offline --locked -p tinkle-sdk --lib recipient_workers::
cargo test --offline --locked -p tinkle-sdk-storage --lib -- updates::account::tests:: account_runtime::tests::
cargo test --offline --locked -p tinkle-sdk --test enrollment_integration -- account_state::reliability:: account_state::restart:: account_state::viewer_users::
```

For scoped acknowledgments, community commands and call transitions:

```sh
cargo test --offline --locked -p tinkle-sdk --test service_catalog -- own_dialog community:: direct_calls:: group_management::
```

The [workflow review](native-workflows.md) separates the command receipt from
readback, and durable explicit retry from automatic replay. Incoming-call
acknowledgment is a managed step of Answer. Cancel and Decline read back call
state. [Typed results](native-workflows.md#typed-discovery-and-terminal-actions)
are distinct from the encoded alternatives.

For user and chat reads, contact writes and the paired-room host probe:

```sh
cargo test --offline --locked -p tinkle-sdk --lib --test contact_reads -- \
  exact_slots_across_batches complete_profile_uses_only chat_references_are_local scoped_thread_requests \
  import_contacts_preserves add_contact_sends delete_contacts_preserves saved_contacts_delete \
  invalid_contact_writes full_import_batch imports_and_adds deletions_reject contact_writes_redact held_import
cargo test --offline --locked -p tinkle-sdk --example native-fixture paired_room_encrypted_end_and_lost_reply_notify_the_original_participant
```

For bot sessions and recent reactions, including the isolated storage test:

```sh
cargo test --offline --locked -p tinkle-sdk --test bot_sessions
cargo test --offline --locked -p tinkle-sdk --lib --test service_catalog --test reaction_contract_regressions -- \
  recent_reactions_ recents_are_bounded raw_retired_and_unimplemented every_pinned_arm
cargo test --offline --locked -p tinkle-sdk-storage --lib recent_reactions_replace_reopen_rollback_reset_and_wipe_are_scoped
```

For the desktop confirmations, content preference, call inbox and route checks:

```sh
cargo test --offline --locked -p tinkle-sdk --test restricted --test content_settings
cargo test --offline --locked -p tinkle-sdk --lib --test service_catalog -- \
  revisions_belong_to_the_resource encrypted_call_push named_unaries_cross raw_retired_and_unimplemented
```

The following host selection exercises the workflow, routing, response and
publication fixtures. It does not run every test referenced in the ledger.

```sh
cargo test --offline --locked -p tinkle-sdk --lib --test enrollment_integration \
  --test files_integration --test domain_actions --test service_catalog \
  --test native_liveness --test search_regressions -- \
  secure_persistence_precedes lost_sign_in_result rotation_retains observer_retired_restore \
  confirmed_remote_revocation account_sessions_list confirmation_success_survives \
  mobile_push_cold_receipt exact_monotonic_sequences files_chunked_upload \
  all_photo_and_asset_owners lost_album_and_single selector_only_rejects \
  publication_loss_reopen community_scope_change own_dialog_uses_original \
  reopen_and_explicit_retry sticker_lost_reply mixed_siblings_request encrypted_call_push \
  publication_viewer_requires encrypted_leaves_stop named_unaries_cross \
  raw_retired_and_unimplemented backend_is_fixed owner_gallery_reads_one status_pushes_redemand
```

In [`sdk-coverage.py`](../scripts/sdk-coverage.py), use `EXECUTION` for protocol
fixtures or `TYPED` for both execution and application evidence. Each entry names
the RPC, owner, test and literal checks. The checker normalizes whitespace and
excludes comments and quoted diagnostics from invocation checks. It does not
parse Rust or prove reachability. Review assertions and run Rust tests separately.

On pin changes, review [descriptor and route checks](rpc-inventory.md#updating-the-inventory)
and `tinkle-sdk-schema/tests/sync_conformance.rs` before updating the pin, catalog
SHA-256 and variant groups. Python compares the variant list with the exhaustive
Rust match. Only the Rust schema checks decode the descriptor.
