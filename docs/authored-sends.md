# Authored sends

<a id="authored-sends-first-implementation-slice"></a>

Rust stores replies, polls, scheduled text, and private Daily replies in
`outgoing_jobs`. The [authoring API](../crates/tinkle-sdk/src/sending/authored.rs)
separates offline preparation from explicit dispatch. The mobile app still uses
the Swift room and private Daily writers and their protected journals.

## Additive native contract

Use the async [`TinkleClient` methods](../bindings/tinkle-sdk-ffi/src/authored_sends.rs)
with the admitted owner and the same target throughout. Errors use `FfiSendError`.

- `authored_send_prepare(owner: i64, peer: TargetSub, gesture_id: String,
  input: AuthoredSendInput) -> AuthoredSendSnapshot`
- `authored_send_inspect(owner: i64, peer: TargetSub) -> Vec<AuthoredSendSnapshot>`
- `authored_send_retry(owner: i64, peer: TargetSub, operation_id: String,
  revision: i64) -> AuthoredSendSnapshot`
- `authored_send_dismiss(owner: i64, peer: TargetSub, operation_id: String,
  revision: i64) -> ()`

`AuthoredSendInput` variants:

| Variant | Owned fields |
| --- | --- |
| Reply | `text: String`, `message_id: i64`, `thread_root_id: Option<i64>` |
| Poll | `question: String`, `answers: Vec<String>` |
| ScheduledText | `text: String`, `due: i32` (Unix seconds) |
| DailyReply | `text: String`, `author_id: i64`, `daily_id: i64` |

`AuthoredSendSnapshot` contains `operation_id: String`, `revision: i64`,
`state: AuthoredSendState`, `can_retry: bool`, `can_dismiss: bool`. States are
Prepared, Unconfirmed, Transient, Rejected, Accepted, AcceptedWithheld, Scheduled.
Neither accepted state promises current body visibility or peer receipt. The
snapshot contains no protobuf status, request body or fabricated message ID.

1. **Prepare offline.** Reuse one gesture ID (1–80 ASCII letters, digits, or
   hyphens) across duplicate taps. Rust freezes exact text, explicit reply and
   thread IDs, ordered poll options, target, due time, and a nonzero signed key.
   Changed input fails. Each target retains at most one operation per lane; the private
   Daily lane includes the Daily ID.
2. **Inspect locally.** Recover the current snapshot even if preparation finished
   without delivering a result. Inspection, import, reopen, and reconnect never
   submit a send. A dropped waiter does not prove rollback or permit a new key.
3. **Dispatch explicitly.** `authored_send_retry` also performs the first send.
   Use it only when `can_retry` is true (`Prepared`, `Unconfirmed`, or `Transient`).
   Rust compares the displayed operation revision in SQLite and submits only
   the retained key and bytes. After a conflict, inspect again.
4. **Dismiss explicitly.** `can_dismiss` permits a rejected operation or an
   accepted, nonscheduled operation, including one with a withheld body. Dismissal
   checks the displayed revision and retains a tombstone to prevent resurrection.

`ScheduledText` requires a future due time on first preparation. An accepted
pending job does not populate history. Success, even with a withheld result,
does not establish a terminal schedule. The authored API does not provide
schedule lookup, rescheduling, cancellation, or dismissal of a successful schedule.

For `DailyReply`, target the author directly, never the owner or a room. Supply
a positive Daily ID without a message, quote, thread, or schedule selector. The
server checks visibility and direct-message permission. This writer is separate
from [publishing a Daily or Post](../crates/tinkle-sdk/src/publications.rs).

The mobile package's `scripts/authored_send_projection.py` generates TypeScript
types and Swift conversion only. It checks source drift, not binary compatibility.
Generate and verify forwarding against matched bindings before switching callers.
Neither a [chat snapshot](chat-queries.md#scoped-chat-references) nor a media URI
authorizes a send. Keep file uploads, album status, and original publication
recovery in their own workflows.

## Protected handoff: Rust host slice only

**Do not enable production dispatch or delete a shipping journal.** The
[Rust import path](../crates/tinkle-sdk/src/sending/authored/legacy.rs) is for
a trusted provider, not an application method or UniFFI export. The mobile
package's `ios/` sources define the records to reconcile:

- `TinkleSession.swift` scopes `PaymentJournal` by app and a hash of the encoded
  host, port, scope, key ID and pin, then journal family and owner. The item account
  is a selector within that service. `PaymentJournal.swift` distinguishes a missing
  item from read failure; its remove is not a conditional delete.
- `RoomSend.swift` enqueues a lowercase UUID in SQLite **before** writing JSON
  `{id, request, key, state}` to `room-send.<owner>` under
  `<reply|poll|schedule>.<user|room>:<id>`. The signed decimal key mirrors the
  keyed request. `unconfirmed` can predate dispatch or lag a committed result.
- `PublicationFrontend.swift` writes just the private keyed SendMessage bytes
  to `publications.<owner>` under `reply.<author>.<daily>` before a direct RPC.
  No UUID, second key, SQLite job or durable success flag exists in this format.
  The Swift writer uses positive signed-range keys here, unlike room sends.
- **Neither format proves the original wire epoch or cache continuity.** The
  current `meta.media_encoding`, a successful decode, current provisioning, and
  a fresh database cannot supply missing provenance. A missing Keychain item
  does not prove the SQLite outbox is empty. Host tests supply independent
  synthetic evidence; the native provider handoff remains open.

Stop and drain all competing writers. Serialize protected reads through conditional
cleanup. Use the original file-backed cache, fixed deployment endpoint, and ACTIVE
Returning owner:

1. Await `sending().legacy_authored_slot(owner, target, account)` **before**
   reading a known canonical account. This commits a per-target/lane block.
   Drop the returned handle on missing, locked, malformed or unproven evidence.
   There is no empty-slot release. A failed call or incomplete inventory never
   authorizes cutover. The block guards authored preparation, dispatch, and
   dismissal, not generic RPCs or the installed Swift writers.
2. Only a trusted provider that authenticated the original service, account and
   record together may call `bind_origin(owner, trust, (host, port), wire_epoch,
   (database_id, principal_incarnation))`. Rust compares those values against
   the pinned deployment, build and SQLite scope. Do not populate them from
   the current client or cache. The provider must strictly decode the room
   envelope, rejecting missing, duplicate or extra fields and invalid base64.
3. Call `adopt_room(id, key, state, request)` or `adopt_daily(request)` on
   that bound handle. Rust accepts only exact bytes matching the supported
   typed shapes; noncanonical encodings are rejected, never normalized for retry.
   One immediate transaction checks collisions, retires the room UUID and moves
   its exact row (including any newer outcome), or inserts Daily as unconfirmed.
   It advances the revision, writes a receipt and releases the block together.
   Failed transactions leave the block. The operation digest binds the original
   request and selector to the cache, owner, deployment, wire and enrollment.
   Repeated imports return the current snapshot without another revision bump,
   or `None` for an exact already-dismissed receipt. Changed key, bytes, UUID
   or state cannot claim that slot. Principal cleanup removes local receipts;
   the original cache proof must still match on any later import.
4. Only after success may the provider conditionally remove that exact
   unchanged native item. A lost acknowledgement requires repeating the same
   handoff, not dispatch. The existing explicit retry uses the displayed revision
   and retained bytes. Import, inspection and reconnect never initiate a send.

## Rust fixture scope

Use the original target, signed key and exact protobuf bytes observed at dispatch;
never reconstruct retry requests from the text fields. Count denied attempts too.

1. Reply and thread reply: preserve whitespace/non-ASCII text and IDs above 2^53;
   assert exact reply ID/root and no inferred root. Changed input, duplicate taps,
   wrong target/owner/deployment and stale revision produce zero extra sends.
2. Poll: preserve ordered answer text and byte options `[0]`, `[1]`, etc. Lost
   result followed by explicit retry sends identical bytes and commits one poll.
3. Private Daily: author-target equality, positive Daily ID, no quote/message/root/
    due time. Withhold the body and identity after success; the client remains
   successful and cannot send under a new key for that retained gesture. Separately
   deny visibility and DM permission and assert no peer-visible message.
4. Persist, kill/reopen and inspect before retry: zero SendMessage/SendMedia calls.
   Explicit retry after an unknown outcome sends identical bytes. A pending
   schedule is absent from history. Terminal dismissal CAS rejects an old revision;
   dismissed gestures cannot be reinserted after SQLite reopen.

The [authoring tests](../crates/tinkle-sdk/tests/authored_sends.rs) and
[import tests](../crates/tinkle-sdk/tests/authored_legacy.rs) cover Rust host
behavior. They do not qualify schedule management, native storage migration,
peer delivery or deployed behavior. Changing production writers requires
independent [consumer qualification](platform-ios-android-wasm.md#consumer-qualification)
on both platforms, including crash recovery at each storage boundary.
