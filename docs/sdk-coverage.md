# Rust SDK coverage audit

Run the source audit from the SDK checkout with Python 3.11 or later. The Rust
check also needs the locked dependencies in the local Cargo cache.

```sh
python3 -B scripts/sdk-coverage.py
python3 -B scripts/sdk-coverage.py --json
python3 -B -m unittest discover -s tests -p 'test_sdk_coverage.py' -v
cargo test --offline --locked -p tinkle-sdk-schema --test rpc_catalog
```

`--json` lists 285 canonical paths across 17 services and a separate inventory of
78 `Update.change` variants. The Python counts describe **reviewed source anchors**.
They do not report test results, production admission, backend support or mobile
exposure. `open` means the audit lacks evidence for that claim.

## Native source comparison

From the SDK root, use a fresh unformatted host generation from the same library
as [check-host.py](../bindings/check-host.py). Set `TINKLE_HOST_BINDINGS` to its
output directory and `TINKLE_METHOD_LEDGER` to the mobile `docs/contract/methods.md`
verified with `node scripts/contract/ledger.mjs` in the mobile checkout.

```sh
python3 -B scripts/native-coverage.py "$TINKLE_HOST_BINDINGS" "$TINKLE_METHOD_LEDGER" --json
python3 -B -m unittest discover -s tests -p 'test_native_coverage.py'
```

The comparison joins canonical paths with trigger and reference labels, preserving
the Rust evidence fields. `scope` separates mobile triggers, managed workflows,
internal sync, Rust-only bot and desktop operations, and policy gaps. The
audit checks both source digests, the contract and checksum tables before parsing.
On regeneration review the full changes before updating `REVIEW` or the mappings.
Review hashes are not installed artifact approvals or proof of source freshness.

The comparison maps **72 typed candidates**. Fifteen of those RPCs also have
reviewed encoded alternatives, leaving 167 compatibility-only paths. `Auth/SendCode` and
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
UniFFI symbol they call. The 570 checksums cover 538 methods (including
callbacks), 23 functions and nine constructors. It compares the two languages'
parameter and field order, signedness, optionality, list nesting, enum payloads,
async declarations and declared error converters. It also compares method
interfaces against those implementations. This parser is specific to the pinned
generator's unformatted output. It does not check serialization code, runtime
exceptions, default arguments or the meaning of opaque data.

In `--json`, start at `graph.operations["TinkleClient.loadChats"]`. Follow
`inputs`, `result` and `error` into `graph.records` and `graph.enums` using Swift
type names. There are 90 records and 78 enums, including nine errors. Object and
callback references stop at a named handle; inspect their operations separately.
The audit traces paths to bytes, strings and handles, not their values. `$result`
and `$error` distinguish outputs from arguments; `[]` marks a list element.
`nested_bytes` names the enclosing record or enum. Of 570 exports, 362 can
carry bytes. A string in a declared error is possible on 498: 399 directly via
`FfiError`, 84 through `FfiSendError.Rpc`, and 15 through `Client` variants.
These overlapping counts measure native signatures, not actual disclosures.
Never forward diagnostics, exception strings or protected handles to JS.

An RPC's `surface` narrows only explicitly selected input cases. For example,
`directIntent:Answer` excludes `importLegacy.dial` without hiding it from the
full graph. `publicationCommand:Daily:Submit` still carries `action.submit.audience`.
Only the two reviewed user JPEG preview paths may carry bytes in a typed example.
The [three remote chat reads](native-chat-reads.md) return typed pages or lookup
results. `mixed_surface` and `chat_read` retain the encoded path's field and
fixture evidence separately from the typed `surface` and `application_test`.

The 31 managed triggers have `managed_entry` examples, separate from typed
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
  enables configuration refresh, `reconcileNow` uses tracked conversations, and
  successful sticker submission can update recents.

The checker verifies entry points and scope, not that a given execution reaches
the RPC. See [workflow evidence](native-workflows.md) and the [167 compatibility
adapters](native-adapters.md) for policy, tests and remaining gaps. `retry_only`
marks three typed retries for retained albums and publications. `preparation_surface`
captures the local step before typed publication or visual dispatch. For the
five encoded job alternatives, `dispatch_surface` records the separate resume
step; enqueue is local. The audit rejects changes to
the selected byte paths even when an operation still carries other bytes.

## RPC ownership and execution

| Route | Paths | Direct `updates` field | Focused execution | Other execution evidence |
|---|---:|---:|---:|---|
| Unary | 164 | 87 | 31 | 133 dispatch-only |
| Facade | 73 | 41 | 20 | 53 open |
| Managed | 27 | 4 | 27 | — |
| Durable | 18 | 13 | 18 | — |
| Unavailable | 3 | 0 | 0 | 1 unavailable, 2 test-only |
| **Total** | **285** | **145** | **96** | **189** |

Every `route_owner` identifies a Rust function or macro. Names are relative to
`crates/tinkle-sdk/src` without `.rs`; test paths are relative to `crates/tinkle-sdk`.
The checker follows catalog adapters to `service_catalog::impl_services!`, checks
`services::typed_methods!` declarations against service, method and payload types,
and checks explicit call sites for other facades and managed operations. Durable
routes use `sending::resume_scoped` or `actions::run_action` with the submitting
type's method, lookup and cancellation bindings. `client::call_initialized` owns
the three refusals. A refusal is not an implementation.

The 96 focused rows share 53 primary `execution_test` functions. The
`execution_owner` may be a trigger such as `connect` for the heartbeat fixture.
Raw denial and dispatch tests alone do not qualify a row as focused.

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

### User and chat readers

`Messages/GetMessages` links the [Rust lookup checks](native-chat-reads.md) to
the encrypted batching fixture and five supporting tests. Run `cargo test
--offline --locked -p tinkle-sdk --lib --test client_integration -- lookup
get_messages_chunks_to_100`. The tests cover exact chat and batch membership,
omissions and duplicates, denial, cancellation, account switches and reconnect.
`Chat.lookupMessages` and the two typed page readers have separate application
fixtures. Run `cargo test --offline --locked -p tinkle-sdk --lib views::remote::`
to check committed results, withdrawal, invalid pages and stale continuations.

`Users/GetUsers` links `load_users` to the 104-slot fixture, which checks both
request batches, duplicate IDs and presence. `secondary_reader` links additional
operations to existing rows without changing counts or primary evidence:

- `Users/GetUserComplete` keeps `get_self_profile` and adds `load_user_profile`
  for viewer-filtered disclosures and `NotFound`.
- `local_chats` and `local_messages` use cache-only snapshots. The scoped thread
  reader `MessageThread::load_messages` requests one chat and root without
  acknowledging reads. The fixtures also check stale chat references.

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
They do not exercise the generated adapter's hint path or prove `ContactsChanged`
recipient replay.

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

- `typed-hints` (128): 87 named unaries and 41 facades pass the extractor to
  `service_catalog::invoke`. On a current Returning session, selected changes can
  request reads or invalidate state. This does not establish projection or settlement.
- `call-hint` (1): `EndGroupCall` passes decoded updates to the current call inbox
  when available. This path does not use the generated extractor.
- `send-dialog-hint` (3): live text, media and album replies have a separate
  `response_updates::send_dialog_hint` path. Stored receipts are not live replies.
- `open` (13): three session mutations and ten durable photo, asset or cancellation
  routes have no reviewed general update handling on that route.
- `no-field` (140): no direct repeated field. This says nothing about nested data.

`typed_extractor` records 134 typed adapter sites, including six alternative direct
adapters for durable methods. These overlap the route counts. `response_test`
links the mixed `SetDraft` reducer fixture, the `EndCall` inbox fixture and the
`EndGroupCall` paired-room host probe.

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
- **Application:** 54 focused, 228 open and three blocked.
  Bot sign-in and both Updates methods are blocked. Neither thread reads nor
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
  Nine cases link test-only fixtures; 69 have source evidence only. Of all 78,
  55 are unsupported and two reject ephemeral data. `ConversationAccessChanged`
  also links mixed-page withdrawal and SQLite tests
  for quarantine across reset and fresh-head restoration with checkpoint commit.
  These support the same test-only case. Live notifications and mutation-response
  hints are separate. `publication_viewer` records one-shot live invalidation
  outside both inventories. It proves neither `GetDaily`/`GetPost` reads nor replay.

## Rechecking the evidence

For scoped acknowledgments, community commands and call transitions:

```sh
cargo test --offline --locked -p tinkle-sdk --test service_catalog -- own_dialog community:: direct_calls:: group_management::
```

The [workflow review](native-workflows.md) separates the command receipt from
readback, and durable explicit retry from automatic replay. Incoming-call
acknowledgment is a managed step of Answer. Cancel and Decline read back call
state but their native results still contain encoded bytes.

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
