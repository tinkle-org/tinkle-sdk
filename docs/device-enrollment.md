# Native device enrollment

The Rust `Auth` facade implements the published public `AuthService` contract.
The network binding is pinned Syntra TCP. The SDK initializes every new
connection before metadata-dependent application work. Use matching peers for
`compact-wire-reset-v2` and follow the [clean cutover gate](../PROTO_PINNING.md#clean-media-cutover-gate).
Cutover does not clear protected enrollment records.

## Initialization

Construct `ClientInfo::new(device_model, platform, os_version, app_version,
app_build, options)` and pass it to `ClientConfig::new(host, info)`. All five
labels are required. Raw labels must be printable ASCII before surrounding
spaces are trimmed. Limits are 128/32/64/64/64 bytes respectively. Platform is
lowercased; build strings such as `00142` are preserved. `ClientOptions` is the
entire optional snapshot, including explicit empty/unknown values.

The Client owns an immutable snapshot. Its first public unary request on each
new transport is wrapped in `ConnectionService.InitConnect`; subsequent calls
share that connection's initialized snapshot. Concurrent first calls wait for
initialization, within their original deadline/cancellation budget. A failed or
ambiguous target is never automatically replayed. A later caller may initialize
again with the same complete snapshot. Streaming observations require a prior
public unary request. Retained observations are restored by a connection-owned,
bounded task after initialization, without delaying the confirmed target result.

## Durable enrollment flow

### Human sign-in

Start on Bootstrap with an empty, conditional secure store. After `auth().send_code`,
construct `SignInDetails` from the phone, code, and verification ID, then call
[`Client::verify_sign_in`](../crates/tinkle-sdk/src/enrollment.rs) with those
details and the store.

Rust persists the operation before one SignIn attempt, stores the validated
STAGED candidate, activates it, and persists ACTIVE before authenticating a
fresh Returning connection. Only `SessionAuthorization::Active` yields
`SignInAdmission { user_id, operation_id }`. Use these identifiers to bind the
native cache and read the [self profile](#self-profile) separately.

`send_code` and enrollment RPCs strip server diagnostic text while preserving
error codes. `SignInError` carries no server or store diagnostics:

| Error | Host action |
|---|---|
| `InvalidInput` | Correct the inputs. UniFFI maps failed `SignInDetails` construction to this error before dispatch. |
| `Rejected` | Allow code correction. A definite SignIn `InvalidArgument`, `PermissionDenied`, or `Unauthenticated` requires an acknowledged conditional discard first. |
| `Pending` | Check protected state and [recover](#enrollment-recovery) without resubmitting the code. This includes pending work, lost or malformed replies, unconfirmed discard, and activation or admission failure. |
| `Storage` | Resolve namespace or initial operation persistence failure before submission. Check the store before retrying. |
| `Unavailable` | Check client state. Verification excludes overlapping enrollment, signed-out clients, and existing ACTIVE sessions. |

Dropping the waiter does not cancel an admitted attempt or release its lock.
Logout or trust replacement prevents stale installation. Never infer rejection
from cancellation. See [sign-in fixtures](sdk-coverage.md#human-sign-in).

### Explicit staging

Use this alternative when the host controls activation. `Auth::sign_in` checks
any returned user ID against the enrollment before storing the candidate.
`SignInOutcome` contains only `is_new_user` and the receipt, not a profile.

```rust,ignore
// secure_store: Arc<dyn SecureEnrollmentStore>, implemented by the host.
client.connect().await?;
let code = client.auth().send_code(SendCodeRequest {
    phone_number: phone.clone(), lang_code: "en".into(),
}).await?;

// Generates a random UUID and 32-byte capability; waits for durable storage.
let operation = client.prepare_enrollment(secure_store.clone()).await?;
let signed_in = client.auth().sign_in(
    SignInDetails::new(phone, sms_code, code.verification_id)?,
    &operation,
).await?;
// SignIn returns only after atomic secure candidate persistence succeeds.
// This does not authenticate the Bootstrap connection or construct Returning.
let status = client.auth().activate_enrollment(&signed_in.enrollment).await?;
// ACTIVE was verified and durably installed; a fresh Returning connection exists.
```

**iOS debug regression check.** Use a Cargo **dev** `tinkle-sdk-ffi` simulator
staticlib, not a release slice linked into an Xcode Debug test. Run the flow
above through the async Swift bindings with a fresh fixture enrollment and
require a successful Returning-only RPC after activation. A host Tokio test
alone does not exercise the Swift cooperative executor's stack.

The direct-call lab's `DirectLab-2026-11-28-041920.ips` recorded a stack guard
fault in `ClientHandshake::start_with_resolver` while UniFFI polled `sign_in`.
The client now boxes the connection-generation future inside the existing
revocation race; it does not move the handshake to a detached task. On the
simulator, check the source-built debug slice through `ListActiveCalls` on
Returning. This check does not qualify media or the packaged XCFramework.

`SignInDetails`, `DurableOperation`, `PersistedEnrollment` and `SecretBlob` are
non-Clone, Debug-redacted secret owners. Generated secret-bearing protobufs stay
inside the facade. Owned buffers and decoded key/capability fields are erased
after use, including partial-decode error paths. Do not use raw protobuf calls
for enrollment or log raw protected records. Syntra and UniFFI own their own
wire/ABI buffers; foreign applications must erase their input/output copies.

The coordinator validates operation/session UUIDs, AK32, nonzero handle8,
positive enrollment/account epochs, ACCOUNT scope, future expiry and the exact
allowed state. SignIn and rotation delivery must be STAGED. Authorized recovery
may deliver STAGED or ACTIVE. The activation response must exactly match the
proposed session, handle, epoch, scope, user, account epoch and expiry, with
ACTIVE state. Rotation additionally requires the same securely stored active
session/user/account generation and a strictly greater enrollment epoch.

## Secure-store contract

Implement `SecureEnrollmentStore` in Rust, or `FfiSecureEnrollmentStore` in
the foreign host. There is no default memory/cache/database implementation.

| Transaction | Required effect before returning success |
|---|---|
| `Operation` | Create-only durable record of UUID, random capability and public trust |
| `Candidate` | Atomically replace that operation record with the complete delivered candidate; preserve the active slot |
| `Active` | Atomically install the complete ACTIVE record and replace that operation record |

### Conditional namespace contract

For restart-safe cleanup, implement `namespace_snapshot`, `commit_current`,
`begin_clear`, and `finish_clear` as atomic transactions over the same protected
namespace. UniFFI uses the same callbacks with `ProtectedEnrollmentNamespace`.

- The snapshot returns an immutable namespace **incarnation**, a **revision**,
  `cleanup_pending`, the complete opaque active record, and `has_pending` for
  recoverable operations/candidates besides that active record.
- Every operation, candidate or active write compares the expected revision and
  advances it. Tokens are nonempty, at most 256 bytes, and never reused, including
  after explicit namespace reset. Different callback wrappers for one namespace
  return the same incarnation. App/extension/process access shares this atomic
  revision authority.
- `commit_current` returns the next revision, or None with no mutation if stale.
  Conditional hosts never fall back to unconditional `commit`.
- `discard_rejected_operation(expected_revision, operation_id)` atomically removes
  only the matching operation-only record and returns a fresh durable revision.
  On conflict return None without mutation. Never discard a candidate or ACTIVE
  record, or clear the namespace to retry a code.
- `begin_clear(expected_revision)` atomically persists a durable cleanup marker
  only for that revision. It is idempotent. A marker rejects every old write and
  restoration, including after restart. False means superseded, with no change.
- `finish_clear(expected_revision)` erases secrets only under that same marker,
  retains the marker after success, and returns false without clearing when
  superseded. A failed finish leaves the marker in force. Explicit host recovery
  creates a new incarnation; the old coordinator cannot clear or write into it.

Conditional ACTIVE installation additionally requires `begin_restore` /
`end_restore` from `crates/tinkle-sdk/src/enrollment.rs`. Atomically compare the
incarnation, revision, and complete ACTIVE record, reject cleanup markers, and
exclude writes, clearing, and namespace reset until the matching permit releases.
The exclusion applies across Clients/processes. Idempotent release/cancellation
must dominate late acquisition; a lost owner releases through process-owned
resources or leaves mutations blocked for host recovery. Two separate reads or
an unchecked expiring lease do not satisfy this contract.

Rust's default `namespace_snapshot` returns None. Foreign implementations without
conditional persistence must explicitly return nil/null and reject conditional
callbacks. These stores acknowledge `clear` but report
`session_status().restart_safe_store == false`; they cannot attest restart-safe
cleanup or enable the retirement observer. The SDK supplies no default durable
host store.

`load_operation` and `load_active` return the complete opaque record. Records
include the capability, key, tuple, status and provisioned pin/key ID/context
scope; the SDK checks that binding when restoring. Rust owns zeroizing
`SecretBlob`s. FFI passes opaque `ProtectedEnrollmentRecord` objects; hosts use
`copyForSecureStorage` only for their protected storage transaction and construct
`fromSecureStorage` only after a protected read/decryption. Release handles and
erase foreign byte copies after the transaction.

Use confidential platform storage and acknowledge only after durability, not
after scheduling an asynchronous write. Host callback errors are sanitized.
Callbacks have a ten-second budget. Each Client serializes enrollment state
transitions. A protected-store namespace belongs to one coordinator; shared
app/extension/process access must use serialized or conditional transactions so
stale writes cannot replace newer active generations. Application SQLite and
journal/cursor stores are separate and must never receive these bytes.

The staging receipt `StoredEnrollment`/`PersistedEnrollment` has no
public constructor and cannot produce a Returning key. `activate_enrollment`
requires that receipt. Activation uses a separate, single-attempt pinned
Bootstrap client with the original operation capability. The parent transport is
retired and joined before that connection opens; fresh Returning waits for the
Bootstrap transport to join. It never attempts Returning with STAGED material or
promotes Bootstrap's principal. `crates/tinkle-sdk/src/client.rs` retains these
transport owners even if a host waiter is cancelled.

An active provisioning caller owns its registered child slot. Ordinary
connect/reconnect and retirement observation defer rather than cancel that
capability-bearing request. Once the caller is abandoned or the child explicitly
closes, its retained transport must join before another dial. Incomplete
carrier/policy shutdown retains the owner and blocks replacement, including
after a bounded wait returns; a later join attempt does not renew the SDK's
shutdown budget.

After a verified activation, the previous transport/key is retired even if the
local ACTIVE write fails. Automatic reconnect is parked. Only after ACTIVE
persistence succeeds does the SDK install fresh Returning and its application
principal. An activation or persistence failure must be recovered with the
retained operation, rather than by inventing a new operation or repeating SMS.

## Self profile

Self-profile data is separate from sign-in admission. Use
[`client.account()`](../crates/tinkle-sdk/src/self_profile/local.rs) or the matching
[`TinkleClient` methods](../bindings/tinkle-sdk-ffi/src/account.rs):

| Method | Behavior |
|---|---|
| `local_self_profile()` | Reads the committed owner ID, phone, and display name without an RPC, even after offline ACTIVE restore. `None` means unknown or withdrawn, not signed out. |
| `subscribe_self_profile()` | Returns an independent `SelfProfileSubscription`. Call `next()` one at a time for the current revision (zero before the first commit), then coalesced committed revisions. Reread the self projections on each revision. `stop()` ends only this observer. |
| `get_self_profile()` | Compatibility read: calls `Users/GetUserComplete` once on authenticated Returning. It neither populates the cache nor notifies observers. |

**Owner details contract.** Username and about belong to a distinct self-details
projection. `local_user_profile(owner, owner)` reads it under the same protected scope. The self-profile refresh commits or withdraws it atomically with
the basic profile from the same `Users/GetUserComplete` result. Observe **self**
revisions, including details-only changes, not the directory or preferences
clock. Do not populate these fields from a peer lookup, a mutation receipt, or
`SignInAdmission`. An omitted disclosure is not an instruction to clear a field.

Local reads and observation require SQLite, the matching ACTIVE Returning owner,
and a current [conditional namespace](#conditional-namespace-contract) with no
pending enrollment or cleanup. Rows are scoped to principal, deployment,
enrollment, and namespace incarnation. A principal or cached row alone grants
no access. Suspension, authorization denial, and pending enrollment loss block
local reads. Discard displayed data on a miss, error, or stream end (`None`).

An owner `UserChanged`, `ReconciliationRequired`, or detected notification loss
invalidates the snapshot even with sync off. Local reads and observers do not start sync. Opt in
with [`Client::start_foreground_sync()`](../crates/tinkle-sdk/src/cloud.rs) for
refresh on authenticated Returning connections and after invalidation. Newer
invalidations block stale replies. During refresh, a definite `NotFound`, a
malformed profile, or a withheld phone withdraws the snapshot without signing out.

**Storage.** The current SQLite schema is **11**, installed by
[`tinkle-sdk-storage/src/lib.rs`](../crates/tinkle-sdk-storage/src/lib.rs).
The earlier v10 self-profile tables remain, but upgrading a legacy cache now
conservatively withdraws account disclosures. See [runtime recovery](#account-runtime-recovery)
before interpreting an offline miss. Completed sign-out, retirement, or
account-deletion cleanup clears the owner's rows.

Treat phone, display name, username, and about as plaintext cache data. Protected
enrollment storage does **not** encrypt SQLite. Protect the directory, database,
and sidecars (including recreated journals, WAL, and SHM files), exclude them
from backups, and reject a missing required database or a replaced open file.
Keep snapshots out of logs and separate host caches. The [mobile candidate checks](../../messenger-mobile/docs/contract/sdk-api.md#cache-protection)
are point-in-time checks, not evidence of continuous filesystem protection.
See [self-profile coverage](sdk-coverage.md#self-profile).

## Account runtime recovery

[`account_runtime.rs`](../crates/tinkle-sdk-storage/src/account_runtime.rs) adds
`account_runtime_v1` in schema 11. Migration and the version stamp share one
transaction. Legacy caches have no clean-stop proof, so migration withdraws
**all legacy account scopes**, not just the next admitted account:

- Clear owner phone, display name, username, and about.
- Withdraw contacts, saved numbers, block membership, and basic/extended user
  disclosures, retaining known user IDs for repair.
- Withdraw all 12 preference slots, including gallery and session summaries,
  retaining gallery revision floors.
- Preserve journals, outgoing work, deletion reservations, and unrelated retained
  state; withdrawal is not credential erasure or a cache reset.

Coordinate an **exclusive upgrade**: stop every cache consumer and close old
database handles before migration. A schema-v10 implementation rejects a new open
of schema 11, but the version check does not stop an already-open old handle.
Do not treat the migration or its wipe triggers as mixed-version concurrency support.

[`bind_profile_demand`](../crates/tinkle-sdk/src/self_profile/local.rs) persists a
fresh non-secret runtime token on each bind before the notification pump starts.
It binds principal, deployment, enrollment, protected account scope, and cache
incarnation. Replacement withdraws the previous and requested scopes before
installing the new marker; an old token cannot read through or disarm it.

[`Client::stop`](../crates/tinkle-sdk/src/client.rs) captures the token before
teardown, joins runtime work, drains withdrawals, and rechecks the captured
interval under the connection gate before attempting to disarm it. Outstanding
caller-owned producers, failed or unfinished negative writes, cancellation, or
replacement cannot certify a clean interval. Producer admission and marker
removal share a lock; a final synchronous queue check closes the race after the
asynchronous drain. `Drop` does not disarm the marker. Independent review and
deterministic regressions cover the reviewed SDK-owned account workflow callers,
not every raw-call or compatibility selector or response handler outside those workflows.

On unclean offline restore, the local account scope check recovers the marker
**before exposing any account projection**. It atomically withdraws the matching
owner profile/details, directory disclosures, and preference slots, then removes
the recovered marker. Reads return unknown until an authorized read owner repairs
them. This neither wipes protected enrollment nor advances or clears message
journals, submits mutations, or retries OTP authentication.

Accepted negative work belongs to the enrollment-owned backlog before any
protected-store or SQL await. Caller cancellation and failed transactions cannot
discard it or certify a clean stop. Account reads remain behind the failed-write
barrier; retry persists negatives only, without retrieval. Local preference and
directory delivery also performs a synchronous slot/revision check after the
last await. The [delivery fixtures](../crates/tinkle-sdk/tests/support/account_delivery.rs)
check withdrawal and unchanged controls without additional application RPCs.
Internal preparation checks remain separate from public delivery checks.

[Storage fixtures](../crates/tinkle-sdk-storage/src/account_runtime.rs) cover
migration rollback, sparse scopes, retained work, token replacement, wipe fences,
and process exit before or during withdrawal. The
[SDK restart fixtures](../crates/tinkle-sdk/tests/support/account_restart.rs)
exercise an accepted encrypted hint with the negative writer held, process exit,
and offline recovery. These host fixtures do not prove cold restore with the
original Keychain/Keystore and cache in either actual app.

Independent QA closed the scoped host response and carrier items; see
[the exact 19 reviewed workflows](sdk-coverage.md#account-and-contacts-mutation-wire-validation)
and [24 ordinary carriers plus five exceptions](sdk-coverage.md#user-and-chat-readers).
The three [actual recipient-worker fixtures](../crates/tinkle-sdk/src/updates/worker_tests.rs)
add initial-cut/reset, tags 28–35 plus owner tag 28, held replies, and durable
stop/drop/reopen evidence. They do not simulate OS kill or admit production
recipient processing. Actual native readers, original protected cold restore,
final native callbacks, and zero screen-triggered retrieval remain separate gates.

## Account deletion and restart

[`client.account().delete_account()`](../crates/tinkle-sdk/src/delete_account.rs)
(`accountDeleteAccount` over FFI) is a single, non-keyed mutation. Check the
displayed owner in the host; the Rust call takes no owner argument. It binds the
Returning generation, application scope, and enrolled principal. Dropping the
waiter does not stop an admitted attempt or its cleanup.

| Result | Recovery |
|---|---|
| `NotDeleted` | A decoded false result releases the reservation. A pre-dispatch failure or definite RPC refusal also attempts release but returns an error. |
| `Unconfirmed` | An ambiguous dispatch leaves the reservation in place. Do not resend, infer success from disconnection, or treat the reservation as a sign-out. |
| `Deleted` | A positive reply starts retained local cleanup without remote Logout. Success waits for cleanup. If cleanup fails, inspect `SessionState.reason` and `status.cleanup`; retry only unfinished local work. |

With SQLite, Rust commits an [`account_deletion_v1` reservation](../crates/tinkle-sdk-storage/src/deletion.rs)
before dispatch. The key combines the principal with a digest of the deployment
and enrollment binding, including the enrollment reference and namespace
incarnation when available. Release checks the cache incarnation. Without SQLite,
the in-process reservation cannot protect a new process.

After reopen, a matching reservation blocks another deletion and suppresses
remote Logout even if the caller goes directly to `logout()`. An unreadable or
timed-out guard check also suppresses remote Logout. [Local cleanup](../crates/tinkle-sdk/src/logout.rs)
preserves the guard if protected clearing fails. The guard alone neither blocks
ACTIVE restore nor establishes the server outcome; the [mobile deletion marker](../../messenger-mobile/docs/contract/sdk-api.md#account-deletion)
separately gates admission. See [restart fixtures](../crates/tinkle-sdk/tests/support/deletion_restart.rs).

## Local sign-out and remote revocation

`crates/tinkle-sdk/src/{logout,client,push}.rs` capture one remote-eligibility
budget of `min(3s, config.connection.max_rpc_timeout)` at high-level Logout entry, before the irreversible
fence and before lifecycle, connection, or initialization waits, retaining it with
the first cleanup cause. Concurrent callers join that owner; neither joining,
waiter cancellation, local cleanup retry, nor a later Logout renews the budget or
changes a retirement or account-deletion cause into remote Logout. The remote mutation is
attempted only on the captured Returning generation while positive time remains, passing
only floored remaining milliseconds through initialization and runtime handoff.

The budget limits eligibility for the remote attempt, **not durable local
clearing or total `logout()` wall time**. Always retain/join local cleanup even
when the remote budget expires; host persistence and acknowledged invalidation
may outlast three seconds. Expiry/loss can leave the remote outcome unknown and
does not prove rollback. Raw request APIs keep their selected timeout rather than
implicitly using this high-level policy; see
[request-budget integration](architecture.md#request-budget-integration-contract).

`crates/tinkle-sdk/src/logout.rs` attaches the retained budget to the first cleanup
cause; `client.rs` consumes it without restarting the call budget after lifecycle
waits. See [qualification requirements](../PROTO_PINNING.md#sdk-pins-and-qualification)
for the separate verification lanes and evidence requirements.

`Client::logout()` first irreversibly fences this Client's authorization
generation, cancels provisioning requests, and erases registered SDK-owned AK
and capability cells, including those retained by operation/candidate receipts.
It stops the supervisor and joins live liveness work. Its only post-fence RPC is
a bounded, best-effort Logout on the previously authenticated channel; it never
dials or falls back to Bootstrap for that attempt. The channel is then retired.

Cleanup runs in a retained task. Concurrent callers join the same attempt;
dropping a Rust/foreign waiter does not cancel it. Local failures can be retried
without reconnecting or repeating Logout. Retries retain the original cache
principal, cumulative remote confirmation, and already acknowledged local steps.
Calls waiting on InitConnect are cancelled by the sign-out fence and recheck
admission after taking the initialization lock.

Every store used by prepare/load/restore is retained for invalidation. Advanced
hosts supplying ACTIVE material directly must bind their namespace first with
`bind_enrollment_store` (`bindSecureEnrollmentStore` over FFI). Without a bound
store, raw Returning material cannot claim acknowledged durable logout.

The `SecureEnrollmentStore::clear` / `FfiSecureEnrollmentStore.clear`
callback must atomically invalidate ACTIVE and **all** pending operation,
candidate and resume-capability records in the namespace. Success requires
durability and must dominate earlier writes, using serialized transactions or
a durable tombstone/conditional-write barrier. It is idempotent. The coordinator
waits for pre-fence persistence and checks generation before/after each write;
late results cannot recreate credentials or install Returning after clearing.

Logout outcomes are deliberately separate:

- `Ok(true)`: required local clearing and transport joins completed, and remote
  revocation was confirmed.
- `Ok(false)`: required local clearing and transport joins completed; remote
  revocation is unconfirmed (offline, rejected, lost reply, or unknown outcome).
- `Err`: in-memory sign-out remains in force and cleanup is `Failed`; not every
  required local step completed. Errors are sanitized, and `logout()` on this
  Client retries unfinished cleanup without another remote mutation.

`crates/tinkle-sdk/src/logout.rs:finish_logout` does not let incomplete
carrier/policy shutdown suppress protected-store invalidation. A store may have
acknowledged durable clearing while cleanup still reports `Failed` because a
retained transport has not joined. Retrying rechecks that owner and skips
acknowledged storage/cache work; it preserves the first sign-out reason and
remote outcome without renewing either the remote or SDK shutdown budget.

`session_status()` (also on `TinkleClient`) is a network-free lifecycle query:
network Available/Unavailable, authorization Unknown/Active/SignedOut, and cleanup
NotStarted/Pending/Complete/Failed. A generic PermissionDenied or Unauthenticated
RPC makes authorization unknown; it does not erase credentials. Contact
connectivity events remain a separate API. An unconditional clear acknowledgement is
not a conditional restart-safety attestation; require `restart_safe_store` and
cleanup Complete for that claim.

`is_signed_out` / `isSignedOut` remains true after a cleanup failure. This Client
cannot connect, resume authentication, replace trust, restore ACTIVE, or reuse
old enrollment receipts. Deliberate sign-in requires a new Client. If a host
clear callback fails without persisting a tombstone, no SDK can truthfully claim
durable deletion across restart: the application must resolve invalidation and
block automatic restoration before constructing a new authenticated coordinator.

## Session review and state

`crates/tinkle-sdk/src/session.rs` provides
`Client::subscribe_session_state() -> Result<SessionStateSubscription, TinkleError>`.
It registers one application consumer atomically with the latest retained state.
A second active consumer returns a subscription error. `next().await` returns
the initial/latest snapshot, coalescing intermediate revisions for a slow reader.
Cancelling a pending `next()` consumes no snapshot and does not unregister the
consumer; use `stop()` when the consumer is finished.

All lifecycle and review producers use one bounded MPSC ingress and serialized
reducer. `session_status()` reads that same authoritative lifecycle projection.
The subscription does not keep the Client alive or wait for host UI callbacks.
`stop()` synchronously releases the slot and unblocks pending `next()` calls with
`None`; dropping it has the same effect. Client stop/shutdown or release also
ends waiting. A later subscription receives the retained current state.

For authorization alone, use `Client::subscribe_authorization()` on the same
client. It reports authorization, first sign-out reason, and cleanup without
using the full-state consumer slot. Share the existing full-state reader with
device review; do not open another client or subscription to fetch the list.

```rust,no_run
use tinkle_sdk::{Client, SessionState, TinkleError};

async fn observe_account(
    client: &Client,
    mut render: impl FnMut(SessionState),
) -> Result<(), TinkleError> {
    let subscription = client.subscribe_session_state().await?;
    while let Some(state) = subscription.next().await {
        render(state); // Render the snapshot; do not reconstruct state from events.
    }
    Ok(())
}
```

| `SessionState` field | Meaning |
| --- | --- |
| `revision` | Monotonic local projection revision, not a server journal checkpoint |
| `status` | Network, authorization, cleanup, protected-store capability, and last enrollment observation |
| `reason` | First irreversible sign-out cause: `SelfLogout`, `SessionRetired`, or `AccountDeleted`; cleanup retries never replace it |
| `sessions: Option<Vec<Session>>` | Complete authoritative `GetSessions` snapshot; `None` means no current fetched list, while `Some(vec![])` is a fetched empty list |

The SDK fetches `GetSessions` on each authenticated Returning establishment,
including startup, foreground reconnection, and reconnect. Recognized
`SessionChanged` hints request a full review. Reads run sequentially on the
ordinary Returning socket and retry failures with capped backoff. Only a full
`GetSessions` read for the current Active generation and demand can replace the
list. A hint during a read supersedes that read. An unchanged snapshot need not
produce a new revision.

For confirmation and both revocations, [command entry](../crates/tinkle-sdk/src/service_catalog.rs)
on Active Returning supersedes older reads and folds queued demand into the
completion read. A new live hint can still request a read during the attempt.
Exit requests review on the original generation if still Active, including on
false, error, missing updates, or future drop. This is a read, never a retry of
the mutation. The [reply hints](sdk-coverage.md#response-updates) and command
result are independent of review completion.

Socket closure alone can leave a valid command result deliverable, but clears
the live list. Denial, local sign-out, or scope replacement prevents delivery of
a late success. Cached `local_session_summaries` omit session IDs and cannot
authorize a selection, even when fresh.

`crates/tinkle-sdk/src/services.rs` owns the account facade; native hosts use the
corresponding `TinkleClient` methods in `bindings/tinkle-sdk-ffi/src/account.rs`:

| Host action | Rust facade | Result / rule |
| --- | --- | --- |
| Display devices | `client.account().get_sessions()` | Secret-free session records, including `current`, `unconfirmed`, and descriptive device fields |
| “Yes, this was me” | `confirm_session(session_id)` | Confirm one other ACTIVE session; returns its commit-point projection, not a replacement list |
| “No, this was not me” | `revoke_session(session_id)` | Revoke only the selected session, including its staged replacements |
| Explicitly remove all other devices | `revoke_other_sessions()` | Separate action; preserves the caller's session |

Offer a review prompt only for `unconfirmed && !current`. A caller is eligible
to confirm only when its own current session is confirmed (`!unconfirmed`);
the server must enforce this against ACTIVE authority at the effect boundary. An
unconfirmed session still has ordinary access but cannot confirm itself or
another device. The enrollment that created the account starts confirmed;
other new sessions start unconfirmed. Review state belongs to the session and
does not reset or create another row on rotation.

`ConfirmSession` returns `FailedPrecondition` for an unconfirmed caller or current
target, `NotFound` for unknown, foreign, revoked, or expired targets, and
`InvalidArgument` for malformed input. Caller/workload denial and dependency
errors retain their typed categories. Repeating confirmation of an already
confirmed eligible target is idempotent, but the SDK never automatically replays
confirmation or revocation after an unknown outcome. Refresh authoritatively;
neither a denial nor a lost response proves retirement or rollback.

Account state is separate from user presence and message synchronization.
`crates/tinkle-sdk-schema/src/sync.rs` recognizes exact typed `Any` notifications:
`type.googleapis.com/tinkle.v1.SessionChanged` only demands a session read.
A hint cannot grant access, populate a session row,
erase credentials, or advance a durable message checkpoint.

## Enrollment recovery

After `Pending`, a lost result, or restart, check protected storage first. For
an operation or candidate, use the operation ID saved with the original write:

```rust,ignore
let operation = client.load_enrollment_operation(secure_store.clone(), &operation_id).await?;
let candidate = client.auth().resume_enrollment(&operation).await?;
client.auth().activate_enrollment(&candidate).await?;
```

For a normally persisted active session, call
`restore_active_enrollment(secure_store).await`; only ACTIVE, unexpired,
correctly bound material can establish Returning. The server still controls
revocation/admission. Expired, revoked or replaced keys cannot be restored by
changing client-side labels or mode.

For rotation, prepare a fresh durable operation, call
`auth().rotate_enrollment(&operation)`, then explicitly activate the returned
receipt. Delivery uses the current Returning connection; activation uses
Bootstrap. The prior secure active slot is preserved through staging.

## UniFFI surface

`ClientConfigFfi` requires `ClientInfoFfi`, with all five labels and a complete
`ClientOptionsFfi`. [`TinkleClient`](../bindings/tinkle-sdk-ffi/src/enrollment.rs)
exposes `send_code` and `verify_sign_in(phone_number, code, verification_id, store)`
for [human sign-in](#human-sign-in). Keep `CodeDelivery` (verification ID, code
type, and optional expiry), the operation ID, protected records, and store
callbacks native-only.

For explicit staging, `prepare_enrollment` returns an opaque `EnrollmentOperation`.
`sign_in` returns `EnrollmentSignInResult` with `is_new_user` and an opaque
`StoredEnrollment` for `activate_enrollment`. Recovery and rotation use
`load_enrollment_operation`, `resume_enrollment`, `restore_active_enrollment`,
and `rotate_enrollment`. The public FFI trust constructor is Bootstrap;
Returning requires validated restoration or activation.

This package supplies the asynchronous persistence contract, not an automatic
Keychain/Keystore implementation. Hosts must implement that contract before
enrollment can progress; there is no implicit persistence acknowledgement.

## Permanent retirement observation

`crates/tinkle-sdk/src/retirement.rs` uses the published
`AuthService/GetEnrollmentDisposition` API from the
[current schema pin](../PROTO_PINNING.md#current-published-schema-pin).
The request contains one reference:
session UUID, handle, enrollment epoch, scope and original account-auth epoch.
The response must echo all fields and contain RETIRED. Correlation belongs to
the channel/RPC; there is no application query identifier. An authenticated
authority supplies negative evidence only from a committed exact terminal
binding or a strictly advanced authoritative source epoch. UNKNOWN is no grant.

Observation is foreground-only and seeks evidence separately from Returning:

- Conditional ACTIVE restore performs status-first observation before attempting
  Returning. Expired records are parsed structurally for observation without
  registering an AK or constructing Returning. UNKNOWN never makes them usable.
- Explicit foreground transitions (`resume`/fresh `start`) observe first. The
  offline fallback is armed before Returning, with its first tick after 60
  seconds. Periodic ticks skip a healthy authenticated Returning socket rather
  than disconnect it to query status.
  Concurrent foreground callers wait on the same entry barrier before unblocking
  Returning; the foreground flag alone never signals completion of that barrier.
  The bounded entry task survives cancellation of its waiter, including while
  reading the namespace before any RPC. Later callers join its retained result;
  only explicit lifecycle retirement cancels and drains the entry owner.
- Current foreground Returning loss, `Unauthenticated`, `PermissionDenied`, or
  terminal KeepAlive failure coalesces one immediate bounded observation per
  generation. An ordinary per-RPC denial leaves authorization Unknown and review
  pending while the existing observation path retires the connection. Neither
  denial nor UNKNOWN disposition grants authorization; fresh authenticated
  Returning restores it and resumes automatic review under supervision. Manual
  clients still own reconnect after observation. Stale generations, local
  suspension, sign-out, unsupported storage, and parked endpoint proof cannot
  schedule it. The failure itself never authorizes erasure or another route.
  Repeated calls while already foreground do not reset the entry barrier or
  fallback timer. Suspend/stop cancel and join observation; none runs in the
  background.

Each observation retains one five-second absolute evidence budget through lock
waiting, old-transport teardown, storage snapshot, dial/proof,
InitConnect-wrapped status RPC, and evidence recheck. The old ordinary/provisioning
transport must join before status Bootstrap opens. That connection's only
application method is GetEnrollmentDisposition, on the selected TCP route and
exact trust, including a fallback selected by an initial dial failure.

The observer never changes the main mode or uses the general provisioning
client. There is no permanent second connection or extra public port. The shared
dial gate is retained through status shutdown/join; a successor Returning dial
cannot overlap it, even after the evidence budget expires. Incomplete shutdown
retains the status handle and its admission barrier for a later join attempt;
neither timeout nor method return releases that barrier. Observation also defers
while a provisioning caller actively owns its child slot.

Genuine endpoint rejection parks every use until explicit `replace_trust_source`.
An unverified Bootstrap first-flight EOF/timeout also parks conservatively because
it can conceal pin rejection.

Before local cleanup, the SDK compares the full reference, source installation
revision, protected namespace incarnation/revision, active record and pending
work again. New operations invalidate predecessor observations. A staged or
unknown activation, successor rotation, source replacement or another Client's
write makes old evidence unusable. Conditional clearing cannot cross namespace
reset. Cleanup is retained/joinable, fences before awaiting, and never sends
remote Logout or upgrades an earlier unknown Logout outcome.

UNKNOWN, unspecified/future enums, missing/mismatched references, unsupported
methods, errors, malformed replies, EOF and timeouts never erase credentials.
`session_status().enrollment_observation` exposes NotObserved, Unknown, Retired,
Superseded, Unavailable, Parked or Unsupported independently of authorization,
network availability and cleanup acknowledgement. Unconditional stores cannot enable
automatic observation or attest restart-safe cleanup.

Integration coverage uses encrypted SDK accept/connect fixtures. The
[enrollment tests](../crates/tinkle-sdk/tests/enrollment_integration.rs) verify
that the first Bootstrap request wraps `SendCode` without establishing a user
principal. They also cover held responses during rotation and a separate-process
restart reading a fsynced test-only private-file namespace. That fixture asserts CAS/tombstone persistence;
its presence does not establish execution, platform Keychain/Keystore security,
or production authority acceptance.

## Published schema checks

Run from the original tinkle-sdk workspace with the pinned Rust toolchain and
[published Cargo dependency](../PROTO_PINNING.md#current-published-schema-pin).
Required CI uses ordinary `--locked` checks without extra environment variables,
Buf, or schema-candidate generation:

```sh
cargo test --locked --workspace --all-features --verbose
cargo clippy --locked --workspace --all-targets --all-features --no-deps -- -D warnings
```

Consumer repositories build the native library, generate language bindings from
the matching revision, and verify their foreign runtime integration.

The [isolated local generator](../PROTO_PINNING.md#optional-future-schema-development)
provides descriptor evidence for unpublished schema changes only. It does not
qualify the registry build.

To exercise the shared mobile fixture in the original workspace:

```sh
python3 scripts/with-native-fixture.py --port 0 cargo test --locked -p tinkle-sdk \
  --test mobile_fixture -- --ignored
```

## Verification boundaries

Rust unit tests and encrypted TCP interoperability fixtures do not establish
foreign ABI execution, production-server acceptance, or platform protected-storage
security. Externally orchestrated acceptance requires separate qualification
against the exact source and published pins. Test presence is not execution
evidence; see [qualification requirements](../PROTO_PINNING.md#sdk-pins-and-qualification).
