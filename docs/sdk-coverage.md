# Rust SDK coverage audit

Run the source audit from the SDK checkout with Python 3.11 or later. The Rust
check also needs the locked dependencies in the local Cargo cache.

```sh
python3 -B scripts/sdk-coverage.py
python3 -B scripts/sdk-coverage.py --json
python3 -B scripts/native-coverage.py --source-only --json
python3 -B scripts/native-coverage.py --source-only --mobile-ledger "$CURRENT_METHOD_LEDGER"
python3 -B -m unittest discover -s tests -p 'test_*coverage.py' -v
cargo test --offline --locked -p tinkle-sdk-schema --test rpc_catalog
```

`--json` lists 285 canonical paths across 17 services and a separate inventory of
78 `Update.change` variants. The Python counts describe **reviewed source anchors**.
They do not report test results, production admission, backend support or mobile
exposure. `open` means the audit lacks evidence for that claim.

## Native source comparison

`--source-only` lists **90 typed candidates**: 77 retained mappings, `openPush`, eight
[chat commands](native-workflows.md#chat-commands-and-repair) and four
[channel and activity commands](#channel-history-and-live-activity). It checks the
new Rust FFI delegates against focused SDK owners. With 228 Mobile
triggers, that leaves 137 compatibility-only (13 focused execution, 90 dispatch-only,
34 open) and one mixed-only (`GetMessages`). Of 14 Mobile encoded examples,
13 overlap typed rows. No generated graph is required. Set
`CURRENT_METHOD_LEDGER` to the current `docs/contract/methods.md` for the optional
source join. Without it the audit uses the fixed scope inventory. The ledger's
43 Managed rows include two bot session methods. Separating protected operations
leaves 41 Managed, three Bot host, two Desktop, two Sync, eight Gap and one Local
alongside the 228 Mobile rows. The 186 `+RN` labels do not establish access.

`Messages/Search` is the Local replacement (`searchLocalMessages`). Its local
fixture does not qualify the remote RPC. `Channels/GetChannels` has a separate
Mobile settings trigger with no typed candidate, despite the photo refresh path.
`workers` records Rust retrieval owners for eleven Managed rows: `Channels/GetChannelMessages`
and `Messages` methods `GetHistory`, `ListThreadMessages`, `GetRecentReactions`, `GetRoomOnlineCount`,
`GetUnreadMentions`, `GetUnreadReactions`, `BatchGetMessageReactions`,
`ListMessageReactions`, `GetPollVotes` and `GetPollResults`. Thread summary repair
and collection refresh are independent of `MessageThread.localMessages` and
`localRecentReactions`. Neither the old `loadRecentReactions` mapping nor the
local readers count as current typed RPC triggers.

The reported **609** and **641**
checksum counts come from separate Swift-only generations. Neither establishes
agreement between generated languages.

To reproduce the **historical paired mapping**, use the unformatted sources
matching `REVIEW` from one host library (see [check-host.py](../bindings/check-host.py)).
Set `TINKLE_HOST_BINDINGS` to that
output directory and `TINKLE_METHOD_LEDGER` to the archived 238-Mobile ledger.
The current and archived joins reject each other's scopes.

```sh
python3 -B scripts/native-coverage.py "$TINKLE_HOST_BINDINGS" "$TINKLE_METHOD_LEDGER" --json
python3 -B -m unittest discover -s tests -p 'test_native_coverage.py'
```

The comparison joins pinned catalog routes with archived trigger and reference
labels independently of the current Rust fixtures. `scope` separates mobile triggers, managed workflows,
internal sync, Rust-only bot and desktop operations, and policy gaps. The
audit checks both source digests, the contract and checksum tables before parsing.
On regeneration review the full changes before updating `REVIEW` or the mappings.
Review hashes are not installed artifact approvals or proof of source freshness.

The archived pair pinned by `REVIEW` has **600 checksums and 453 client methods**.
The original mapping covered 82 of 239 Mobile triggers. With the archived scope labels,
81 of 238 Mobile triggers have archived typed paths and 157 are compatibility-only.
The other archived path, `MessageThread.loadMessages`, appears as `historical_remote`
on the Local `ListThreadMessages` row. Its `native_path` is null. The comparison
does not look for the newer `MessageThread.localMessages` in the archive.

Only the historical join translates exact operation names to `composer*` and
`GroupManagementView.confirm`, preserving command cases. The SDK-only report uses
current names. Fifteen archived typed paths also have encoded alternatives. `Auth/SendCode` and
`Auth/SignIn` map to `sendCode` and `verifySignIn` with `native_scope` set to
`protected-host`. The mapping does not authorize JS access to enrollment metadata.

`native_path` identifies one reviewed typed entry point for a mobile trigger.
A suffix after `:` selects one command case. `mixed_path` identifies a reviewed
example still carrying encoded data. Null means not mapped in that category.
`byte_adapter` can coexist with a typed path. `refused` applies only to that raw
compatibility method, not its coordinator. None of these fields authorizes RN
access or proves that a platform compiled or invoked the API.

### Native graphs and workflow entry points

[`native_graph.py`](../scripts/native_graph.py) pairs implementations by the
UniFFI symbol they call. The checksum inventory covers methods (including
callbacks), functions, and constructors.
It compares the two languages' parameter and field order, signedness, optionality,
list nesting, enum payloads, async declarations, and declared error converters.
It also compares method interfaces against those implementations. This parser
is specific to the pinned generator's unformatted output. It does not check
serialization code, runtime exceptions, default arguments, or the meaning of
opaque data.

In historical `--json`, start at `graph.operations["TinkleClient.loadChats"]`. Follow
`inputs`, `result` and `error` into `graph.records` and `graph.enums` using Swift
type names. Object and callback references stop at a named handle; inspect
their operations separately.
The audit traces paths to bytes, strings and handles, not their values. `$result`
and `$error` distinguish outputs from arguments; `[]` marks a list element.
`nested_bytes` names the enclosing record or enum. Inspect declared error paths
through `FfiError`, `FfiSendError.Rpc`, and `Client` variants as well as results.
These paths describe native signatures, not actual disclosures.
Never forward diagnostics, exception strings or protected handles to JS.

An RPC's `surface` narrows only explicitly selected input cases. For example,
`directIntent:Answer` excludes `importLegacy.dial` without hiding it from the
full graph. `publicationCommand:Daily:Submit` still carries `action.submit.audience`.
Only the two reviewed user JPEG preview paths may carry bytes in a typed example.
Only the archive maps `loadChats`, `Chat.loadMessages` and `Chat.lookupMessages`.
`mixed_surface` describes the archived encoded signatures. `chat_read` retains
historical fixture references only. The current audit checks the remaining
encoded delegates separately from the [local readers](native-chat-reads.md).

The 31 archived managed triggers have `managed_entry` examples, separate from typed
mobile paths. `managed_owner` distinguishes 27 Rust workflows, three host
workflows using byte adapters (group negotiation, presentation listing and store
verification), and one adapter alone (`Files/AbortUpload`). Local cancellation
does not prove remote abort. Rust workflow entries include conditional effects:

- `sendCode` can carry initial connection setup on the first eligible request.
  `connect` starts liveness for Returning sessions. `restoreActiveEnrollment`
  can request disposition for eligible protected records.
- `discoverDirectCallSummary` uses an exact ID for `GetCall`. Answer acknowledges the
  invitation. `directSignalLane` can restart on repair. Group restart goes through
  the membership endpoint; its raw adapter refuses dispatch.
- `mediaRefreshRepresentation` checks the channel for a chat photo. Upload status,
  missing parts and completion belong to `filesUploadPath`. `startForegroundSync`
  enables configuration and eligible [self-profile](#self-profile) refresh,
  `reconcileNow` uses tracked conversations, and successful sticker submission
  can update recents.

The checker verifies entry points and scope, not that a given execution reaches
the RPC. See [workflow evidence](native-workflows.md) and the [compatibility
adapter review](native-adapters.md) for policy and tests. Use the current mapping
for classification. `retry_only`
marks three typed retries for retained albums and publications. `preparation_surface`
captures the local step before typed publication or visual dispatch. For the
five encoded job alternatives, `dispatch_surface` records the separate resume
step; enqueue is local. The audit rejects changes to
the selected byte paths even when an operation still carries other bytes.

## Service counts

Exec and App count focused evidence. Open, Cache and Blocked refer to application.
Replies counts direct update fields. Mobile and Typed paths use current source scope.

| Service | RPCs | Exec | App | Open | Cache | Blocked | Replies | Reply gaps | Mobile | Typed paths |
|---|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|
| Account | 26 | 26 | 21 | 5 | 0 | 0 | 14 | 2 | 26 | 22 |
| Analytics | 8 | 0 | 0 | 8 | 0 | 0 | 0 | 0 | 8 | 0 |
| Auth | 7 | 6 | 6 | 0 | 0 | 1 | 0 | 0 | 2 | 2 |
| Boosts | 6 | 1 | 1 | 5 | 0 | 0 | 1 | 0 | 6 | 1 |
| Bots | 16 | 2 | 2 | 14 | 0 | 0 | 9 | 0 | 14 | 0 |
| Calls | 47 | 7 | 4 | 43 | 0 | 0 | 28 | 0 | 32 | 13 |
| Channels | 30 | 7 | 4 | 26 | 0 | 0 | 22 | 2 | 27 | 4 |
| Connection | 2 | 2 | 2 | 0 | 0 | 0 | 0 | 0 | 0 | 0 |
| Contacts | 10 | 10 | 10 | 0 | 0 | 0 | 7 | 0 | 10 | 10 |
| Files | 7 | 7 | 0 | 7 | 0 | 0 | 0 | 0 | 2 | 0 |
| Help | 12 | 3 | 3 | 9 | 0 | 0 | 1 | 0 | 6 | 0 |
| Messages | 52 | 40 | 33 | 19 | 0 | 0 | 31 | 3 | 40 | 25 |
| Payments | 13 | 0 | 0 | 13 | 0 | 0 | 5 | 0 | 9 | 0 |
| Social | 17 | 9 | 9 | 8 | 0 | 0 | 9 | 0 | 17 | 9 |
| Stickers | 28 | 6 | 1 | 27 | 0 | 0 | 18 | 3 | 27 | 2 |
| Updates | 2 | 0 | 0 | 0 | 0 | 2 | 0 | 0 | 0 | 0 |
| Users | 2 | 2 | 2 | 0 | 0 | 0 | 0 | 0 | 2 | 2 |
| **Total** | 285 | 128 | 98 | 184 | 0 | 3 | 145 | 10 | 228 | 90 |

## RPC ownership and execution

| Route | Paths | Direct `updates` field |
|---|---:|---:|
| Unary | 164 | 87 |
| Facade | 73 | 41 |
| Managed | 27 | 4 |
| Durable | 18 | 13 |
| Unavailable | 3 | 0 |
| **Total** | **285** | **145** |

Every `route_owner` identifies a Rust function or macro. Names are relative to
`crates/tinkle-sdk/src` without `.rs`; test paths are relative to `crates/tinkle-sdk`.
The checker follows catalog adapters to `service_catalog::impl_services!`, checks
`services::typed_methods!` declarations against service, method and payload types,
and checks explicit call sites for other facades and managed operations. Durable
routes use `sending::resume_scoped` or `actions::run_action` with the submitting
type's method, lookup and cancellation bindings. `client::call_initialized` owns
the three refusals. A refusal is not an implementation.

Execution: **128 focused** (74 distinct primary fixtures), 120 dispatch-only,
34 open, two test-only and one unavailable. Application: **98 focused** (67 distinct
primary fixtures), 184 open and three blocked. Of the open applications, 30 have
focused execution, 120 have dispatch only and 34 lack both. Several rows can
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
- Publication tests check exact post retry after reopen and an imported Daily
  request with a dual receipt. `publications::publication` sends retained bytes
  through `call_raw`; this evidence does not verify the typed adapter's hints.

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
[Schema 11 runtime recovery](device-enrollment.md#account-runtime-recovery) adds
legacy disclosure withdrawal and prearmed crash markers. Its
[storage tests](../crates/tinkle-sdk-storage/src/account_runtime.rs) and
[SDK restart tests](../crates/tinkle-sdk/tests/support/account_restart.rs) are
separate from actual mobile cold-restore qualification. Independent review closed
the scoped runtime guard and final-delivery findings; this is host evidence only.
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
  attribute a change to a particular request.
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
from local reads after repair and reopen. These checks alone do not qualify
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
observer delivery, and offline withdrawal. The viewer-directory review closes
ordinary carrier ingress at the pinned source boundary. The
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
stored receipts cannot grant profile disclosure. This closes the reviewed host
source item, not actual-screen zero-retrieval or native acceptance.

The [hydration fixture](../crates/tinkle-sdk/tests/chat_pages.rs) checks stored
winners, local dialog previews and a history revision after `load_history_page`.
`test_only_pages` keeps regression anchors for the removed readers outside
focused execution and application claims.

| RPC | Typed trigger | Current scope and evidence |
|---|---|---|
| `Messages/GetDialogs` | `openPush` | Mobile: [push tap](../crates/tinkle-sdk/tests/support/mobile_push.rs) checks membership and consent, returning a route, not a page. `loadDialogs` returns bytes. |
| `Messages/GetHistory` | — | Managed: [cloud_history](../crates/tinkle-sdk/src/cloud.rs) repairs queued history. The [worker fixture](../crates/tinkle-sdk/src/chats/remote/tests.rs) checks withdrawal and local visibility. `loadHistory` is a separate encoded adapter. |
| `Messages/GetMessages` | — | Mobile: `getMessages` returns bytes. [Batching](../crates/tinkle-sdk/tests/client_integration.rs) covers execution. Only [reaction repair](../crates/tinkle-sdk/src/updates/engagement_repair_tests.rs) links an exact request to `local_reactions`, not media delivery. |
| `Messages/ListThreadMessages` | — | Managed: [unread repair](../crates/tinkle-sdk/src/updates/unread_tests.rs) requests the selected root and commits the inbox marker read by `local_read_state`. |

`Users/GetUsers` links `load_users` to the 104-slot fixture, which checks both
request batches, duplicate IDs and presence. `secondary_reader` links additional
operations to existing rows without changing counts or primary evidence:

- `Users/GetUserComplete` keeps `get_self_profile` and adds `load_user_profile`
  for viewer-filtered disclosures and `NotFound`.
- `local_chats` and `local_messages` have separate cache-only fixtures that check
  stale chat references. The old remote thread reader is test-only.

### Chat workflows

The following 14 `Messages` rows have focused execution and application anchors. The two
dialog commands previously had only the unary sweep; the other twelve were open
facades. These checks do not add response Verify cells or change routing.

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
fixtures for `SetDraft`, four read acknowledgments, `DeleteHistory` and
`SendReaction` keep the original primary claims. For example, `legacy_read`
delegates to `dispatch_read`; it no longer calls the four facades directly.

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
checks 163 dispatches and one configuration refusal (`unary_denial_test`). Both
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
These primary fixtures alone do not establish generated adapter delivery or
`ContactsChanged` recipient repair. The shared host response review and actual
recipient-worker fixtures below provide their separate evidence; neither is
production or native qualification.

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

- `typed-hints` (131): 87 named unaries use `service_catalog::invoke_with_updates`;
  41 facades reach it through `service_catalog::invoke`. Three managed session commands use
  `service_catalog::session_command`. Selected changes can request reads or
  invalidate state. This does not establish projection or settlement.
- `call-hint` (1): `EndGroupCall` passes decoded updates to the current call inbox
  when available. This path does not use the generated extractor.
- `send-dialog-hint` (3): live text, media and album replies have a separate
  `response_updates::send_dialog_hint` path. Stored receipts are not live replies.
- `open` (10): ten durable photo, asset, or cancellation routes lack reviewed
  general update handling on that route.
- `no-field` (140): no direct repeated field. This says nothing about nested data.

`typed_extractor` records **137 update-bearing typed adapters**. The six direct
alternatives for durable methods do not close gaps on the durable routes.
`response_test` links the session commands, mixed `SetDraft` reducer fixture,
`EndCall` inbox fixture, `EndGroupCall` paired-room host probe and the channel
deletion compatibility fixture. `response_entries!` chains `updates` with
`affected.updates` for `DeleteChannelMessages` only.
`compatibility_reply_routes_both_lists_without_rewriting_the_receipt` checks the
unchanged reply and both removals. The scoped command instead appends the nested
entries in [channel.rs](../crates/tinkle-sdk/src/chats/mutations/channel.rs).
`mutation_validation.channel_methods` records field 2 for the three channel
commands separately from the 19 sampled workflows below. The contradictory-wire
fixture covers selected deletion and read-through, not history clearing.

`services::call_with_withdrawals` returns an error on malformed receipts. Only
independently validated negative frames can survive, never a merged positive
receipt. The [repair fixtures](../crates/tinkle-sdk/src/chats/mutations/channel_repair_tests.rs)
check both call paths, ambiguous nested selectors, activity withdrawal on the
original generation and a history clear rechecked in batches of 100 and five
across reopen. No additional response workflow is signed off.

`ConfirmSession`, `RevokeSession`, and `RevokeSessions` share the
[mixed-reply fixture](../crates/tinkle-sdk/src/session_review_tests.rs)
`session_commands_route_mixed_updates_and_refresh_from_full_reads_only`. It
checks action hints even on `revoked=false`, holds the full read, and verifies
that only the read replaces the list. [Command review](device-enrollment.md#session-review-and-state)
requests a read independently of the extractor. Routing sibling hints is
best-effort on the original Active generation; it never confirms a command,
replays a mutation, or advances a recipient cursor.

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
Independent QA now explicitly recommends host Verify closure for **all 19**:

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
change semantic assertions, or turn unknown into success. These checks and the
independent review close the 19 manual **host** Verify cells, not RN, iOS, Android,
or the other response workflows. See [rechecking the evidence](#rechecking-the-evidence)
for host test selections and the [reported workspace and host results](../../messenger-mobile/e2e/ios/ACCOUNT-WORKFLOWS.md#current-reported-host-checks-and-evidence-availability)
for the separate workspace run. See [native handoff limits](native-workflows.md#account-workflows-native-handoff-limits)
for what remains outside host verification.

The [mobile fixture contract](../../messenger-mobile/e2e/ios/ACCOUNT-WORKFLOWS.md#fixture-handoff-required-from-the-sdk-owner)
names `account_workflows` for the `native-fixture` controls and
`account_workflows_probe` for the encrypted client probes. It describes the
request trace and quiet-window checks. Host fixture checks do not establish
installed app behavior.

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
  and `application_test` separately from execution. Bot sign-in and both Updates
  methods are blocked. Neither thread reads nor
  block confirmations establish `ThreadChanged` or `PeerBlockChanged` replay.
- **Cache only:** `local_snapshot` retains the no-RPC list and history tests
  separately from remote evidence. `chat_revisions` records committed snapshot
  revisions and the local observer separately, outside both inventories. It can
  coalesce commits and ends on owner loss or wipe. It is not a replay cursor.
- **Recipient replay only:** `Page::project` can project bodies/removals, request
  rereads, quarantine access pending fresh history or settle eligible receipts.
  Reread demand is not completion. Unsupported and ephemeral changes block the
  page. `test-only` links a focused fixture; `source-only` records a branch, not
  positive verification. The shared empty-input test is not 78 success cases.
  **26 test-only** (24 non-ephemeral and two rejection cases), 52 source-only.
  Of all 78, 22 request rereads, five project,
  one settles receipts, one quarantines, 47 are unsupported and two reject ephemeral data.
  `ConversationAccessChanged`
  also links mixed-page withdrawal and SQLite tests
  for quarantine across reset and fresh-head restoration with checkpoint commit.
  These support the same test-only case. Live notifications and mutation-response
  hints are separate. `publication_viewer` records one-shot live invalidation
  outside both inventories. It proves neither `GetDaily`/`GetPost` reads nor replay.

### Chat recipient fixtures

- **52 `TypingChanged`** and **53 `RoomOnlineCountChanged`** stay `ephemeral-reject`.
  [recipient_rejects_both_live_cases_and_restart_has_no_activity](../crates/tinkle-sdk/src/updates/activity_tests.rs)
  checks each rejected page at the old checkpoint, delivers the same changes live,
  then reopens with neither activity nor a sample. `live_test` links separate
  expiry, cancellation, ordering and withdrawal checks. The two recipient fixtures
  count rejection only, never successful replay or production qualification.
- **6 `MessagePinsChanged`** remains test-only but now requests rereads for
  both scopes. [Thread list tests](../crates/tinkle-sdk/src/updates/thread_lists_tests.rs)
  keep the scoped test and add `unscoped_pins_commit_exact_bodies_and_empty_selector_repair_with_checkpoint`.
  Invalid selectors and foreign replies retain the cut. Empty selectors queue
  repair, while eligible named IDs can also fetch exact bodies.
- **7 `MessageReactionsChanged`** and **8 `PollChanged`** each move from source-only
  to test-only projection. The [shared page](../crates/tinkle-sdk/src/updates/engagement_tests.rs)
  `recipient_tags_7_8_and_11_commit_once_preserving_order_and_quiz_privacy` checks
  rollback, checkpoint advance, reaction choices and withheld quiz answers. Tag 11
  remains a separate reread, with its own primary fixture. `GetRecentReactions.live_refresh_test`
  covers [session refresh without recipient progress](../crates/tinkle-sdk/src/updates/engagement_refresh_tests.rs).
- **17 `DraftChanged`** moves to test-only reread. [The draft fixture](../crates/tinkle-sdk/src/updates/own_dialog_tests.rs)
  `recipient_draft_changed_17_commits_only_refresh_then_rereads_recreated_source`
  checks the old cut on malformed input and durable refresh demand on success.
  The prior draft stays visible until a separate dialog read after reopen.
- Tags 16, 18 and 19 (`ReadStateChanged`, `UnreadMentionsChanged` and `UnreadReactionsChanged`) retain
  their thread tests and add [chat demand and repair checks](../crates/tinkle-sdk/src/updates/unread_tests.rs).
  The page requests repair; it does not supply the repaired list or absolute counts.

### Account recipient fixtures, tags 28–35

All eight account/people variants now have test-only **reread** evidence in
[`updates/account_tests.rs`](../crates/tinkle-sdk/src/updates/account_tests.rs)
and [storage account tests](../crates/tinkle-sdk-storage/src/updates/account_tests.rs).
They cover scoped negative effects, coalescing, checkpoint transactions,
malformed and unsupported siblings, nonadvancing partial pages, rollback,
reopen/reset, isolation, and process exit. A blocked mixed page can commit valid
withdrawals and repair obligations at the **old** checkpoint without accepting
its positive effects.

The earlier `update_step` fixtures seed repaired projections. Three additional
[real-worker tests](../crates/tinkle-sdk/src/updates/worker_tests.rs) now drive
encrypted recipient RPCs through the committed supervisor and actual account
read owners, without seeding repaired rows:

- `recipient_initial_cut_and_reset_wait_for_all_actual_account_workers` checks
  initial cut and reset while directory, preferences, self, and session replies
  are held.
- `recipient_all_eight_tags_wait_for_real_replies_and_refence_inflight_hints`
  checks each tag 28–35 plus owner tag 28, including preference/self hints during
  held reads. Pending repair remains `Failed`, never `CaughtUp`, until actual
  replies repair the projections and settle the durable obligations.
- `recipient_interrupted_restart_reissues_durable_work_without_reseeding`
  stops and drops the client, reopens the same SQLite state, and resumes the
  original cut and work. This is **stop/drop/reopen**, not an OS-kill test.

The missing session-summary slot 12 invalidation and session-owner wake are fixed
in [`preferences.rs`](../crates/tinkle-sdk/src/preferences.rs),
[`client.rs`](../crates/tinkle-sdk/src/client.rs), and the test-only recipient
repair path in [`updates.rs`](../crates/tinkle-sdk/src/updates.rs). Production
committed recipient processing is still `cfg(test)`-gated: `GetUpdateState` and
`ListUpdates` remain unavailable in production. All 78 Qualified cells
stay unchecked. Stronger host fixtures do not add variants or production policy
qualification. Keep live notifications, reply hints, and recipient processing
separate.

## Rechecking the evidence

For owner commands, local projections, device review, and deletion recovery:

```sh
cargo test --offline --locked -p tinkle-sdk --test identity
cargo test --offline --locked -p tinkle-sdk --lib session_review_tests::
cargo test --offline --locked -p tinkle-sdk --test enrollment_integration -- self_profile:: account_state:: deletion_restart::
```

For the added account recipient, migration, and runtime fixtures (these commands
are recheck instructions, not a claim of a new full workspace run):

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
