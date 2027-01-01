# Reconnect and synchronization

## Reconnect

Every new transport connection requires a new Syntra handshake with
fresh channel proof under the explicit trust source. The `request_id` space dies with the
connection; transport subscriptions, live state, and in-flight RPCs do not
survive.

On transport loss, an in-flight RPC can report `UNAVAILABLE` with unknown
outcome (`is_unknown_outcome()==true`). Reconnection never replays RPCs. For
immediate file-backed sends, query the original send instead of
retrying the mutation. The reconnect policy defaults to a 500 ms base, ×2
backoff, a 30 s cap, and 10 attempts, with jitter.

Supervised apps call `start(targets)` once: the SDK establishes the
session and owns reconnection from there on (hint-driven plus a
5 s watchdog tick and bounded jittered backoff). Manual apps use
`connect` / `subscribe` / `reconnect` directly; manual `reconnect` makes one attempt.
Trust/configuration rejection parks automatic reconnect until explicit trust replacement.
The selected port remains fixed across reconnects; opaque post-ready loss cannot
authorize an alternate port. Trust replacement resets that route choice.
`suspend()` tears down
the transport and blocks supervisor reconnects until `resume()` (or a
fresh `start`); retained events still drain via `next_event`.

`crates/tinkle-sdk/src/client.rs` joins the prior transport before any ordinary,
provisioning, or status connection replaces it. Current foreground Returning
loss/denial can coalesce a negative-only status check; a failure does not itself
prove retirement. The offline status timer skips a healthy socket. See
[retirement observation](device-enrollment.md#permanent-retirement-observation).

An incomplete carrier/policy shutdown retains the transport owner and blocks
another dial until a later join completes. Ordinary admission, reconnect, and
observation defer to an active provisioning caller; abandoned children are joined
before replacement. See [connection ownership](architecture.md#establishment).

## Account state and session review

`Client::subscribe_session_state()` is independent of conversation sync and
contact presence. `crates/tinkle-sdk/src/session.rs` retains one latest account
projection for one app consumer, with local revision, lifecycle, first sign-out
reason, and `sessions: Option<Vec<Session>>`. A missing list is not a fetched
empty list. Stop the subscription to unblock `next()` and release its slot.

The SDK automatically refetches `GetSessions` on fresh Returning startup,
foreground reconnection, reconnect, and recognized `SessionChanged` hints.
Failed reads remain dirty and retry; demand during a read requires another
fetch. Confirmation results never patch the complete list. Hosts render the
retained projection and use targeted confirmation/revocation under
[the session-review contract](device-enrollment.md#session-review-and-state).

Withdrawing the [enrollment source](../crates/tinkle-sdk/src/retirement.rs)
clears the matching review before socket teardown. Even an unread snapshot
is replaced with `sessions: None`; late replies cannot restore it. This does
not itself indicate sign-out.

`crates/tinkle-sdk-schema/src/sync.rs` dispatches runtime notifications by exact typed
`Any` URL: `SessionChanged` demands review refresh. It is not a durable journal
event or authorization proof; malformed recognized payloads are discarded.

## Session-owned chat synchronization

On an ACTIVE Returning session with SQLite, the [supervisor](../crates/tinkle-sdk/src/cloud.rs)
owns dialog and message repair. No query, subscription, or waiting reader is
required. [Local queries](chat-queries.md#sqlite-only-queries) read committed
state. Subscribe to [chat revisions](chat-queries.md#local-revision-subscription)
and repeat the query on change. Neither operation requests synchronization.

| Entry point | Work performed |
| --- | --- |
| `connect()` alone | Establishes a manual connection. Admitted updates can write SQLite and record repair demand, but connecting alone does not start the repair supervisor. |
| `start(targets)` | Rechecks hinted dialog removals and scans unfiltered `GetDialogs` on dialog invalidation. Runs pending message repairs even for targets outside `targets` and the dialog list. Does not start account-wide history discovery. |
| `start_foreground_sync()` | Uses the same supervisor for account-wide discovery and the same message repair queue. Also enables configuration, [boost policy](chat-queries.md#boost-policy) and [room sampling](chat-queries.md#live-activity-and-online-counts). |
| `start_direct_message_recovery(owner, start)` | Native opt-in alongside the running foreground scan. Uses the same supervisor and a separate incoming-text position. |

Dialog hints can coalesce. Ordinary supervised repair retries failed reads and
checks for newer demand. During foreground discovery, a changed dialog revision
restarts discovery without discarding queued target work or history offsets.
An explicit removal still needs an [authoritative recheck](chat-queries.md#connected-list-invalidation).

After each committed configuration pair, the supervisor makes one bounded
`GetBoostConfiguration` read. Its result is optional display data, not part
of the paired configuration proof or a condition for `CaughtUp`. A newer
configuration demand cancels the read. Only the original account, deployment,
cache incarnation and configuration can publish the result.

The [private inventory reader](chat-queries.md#owner-boost-inventory) runs
independently on foreground startup, reconnect and owner invalidation. It
checks `GetMyEntitlements` and `GetMyBoosts` on the same authenticated
connection. Only the supported LAB partition and matching coverage deadline
can publish. An owner or entitlement hint raises its own revision floor.
A new assignment still requires a separate preflight; an exact retained
retry uses the original request. No room read follows from the slot alone.

With [recipient admission](../crates/tinkle-sdk/src/updates/benefits.rs),
the pinned LAB owner must also be rebuilt after the initial cut and each
reset. Discovery alone cannot release that checkpoint. The supervisor reads
coverage and the owner's inventory without waiting for a new hint, then
commits the paired evidence, typed snapshot and build completion together.
A denial cannot confirm an empty slot. Reopening an interrupted build
requires fresh reads, not another starting cut. Production recipient
admission remains disabled.

The [billing history worker](../crates/tinkle-sdk/src/updates/ledger.rs)
shares the validated LAB coverage observation. It traverses up to ten pages
of 100 payments, then checks eight exact payment selectors per turn and
each linked refund. A previously verified but unlisted ID still needs an
exact check; it cannot acquire a display position from that check. Both
the recipient worker and display reader check the other writer's revision
and payment/refund identity before following a link, and again at commit.
The [local display](chat-queries.md#private-billing-history) is independent
of purchase processing, store restoration and recipient progress.

The foreground [room status reader](chat-queries.md#room-boost-status)
selects bounded pages of cached dialogs independently of screen attachment.
Hints can raise a room's minimum revision or withdraw its display. Pending
withdrawals and retry delays survive a socket change, but a display grant
does not. Discovery from cached dialogs does not cover every authorized room.

### Explicit demand and scan status

After private admission, even a resumed position needs a confirmed profile
reread and completed directory and settings sweeps on the current socket.
An unchanged terminal response cannot release a pending repair. A later
account hint can retire a previously published `CaughtUp` without a dialog
change. Both [status reads and subscriptions](../crates/tinkle-sdk/src/sync_status.rs)
check those owners again. This does not turn an ordinary foreground scan
into a recipient pass.

`Client::request_sync(owner: i64).await` asks the running foreground supervisor
for a new pass. `Ok(())` means it accepted the wake, **not** that reads finished.
Requests before the next pass coalesce. A request during a read remains pending;
the earlier pass cannot establish `CaughtUp` for it. Demand belongs to this
connection. A new connection runs its own foreground scan. The request neither
starts a client nor retries a mutation or enables recipient recovery.

Use the positive installed user ID. Wrong owner, missing ACTIVE enrollment or
sign-out fails with `SignedOut`; an offline or suspended owner gets `NotConnected`.
A connected manual or ordinary supervised client gets `Sync` without foreground
admission. A changed scope or wiped cache invalidates the request. SQLite errors
are `CursorStore`. No error schedules a fallback call.

`Client::subscribe_sync_status(owner: i64).await` returns a `SyncStatusSubscription`
for one installed account and SQLite incarnation. Its first `next().await` returns
the current `CloudSyncStatus`; later pulls wait for distinct values and can skip
intermediate states. `Unknown` includes offline and suspended intervals. `Scanning`,
`CatchingUp`, `Failed` and `CaughtUp` describe only the [foreground scan](#foreground-scan).
Neither attachment nor polling requests a scan or consumes application events.
Use chat and account revisions to reread committed data.

Transport loss reports `Unknown` while retirement observation is pending. The
same subscription resumes on authenticated reconnect with unchanged enrollment
and cache. An authorization denial ends the subscription even if retirement
has not been confirmed.

One pull may wait per handle. `stop()` is synchronous, idempotent and wakes only
that handle. `Ok(None)` is terminal, including after client stop, foreground
suspension, source invalidation (even for the same user ID), logout, or a detected
wipe. Attach again after resume. Detach on runtime teardown and
check the original admission again before delivering queued callbacks.

In a protected recipient pass, a socket must finish its own initial account
and profile reads. A later directory, preference or profile invalidation
can change an already delivered `CaughtUp` to `CatchingUp` without a
dialog change. An unchanged poll cannot complete those reads.

### Incoming text DMs

The default scan works without recovery support. A trusted native host calls
`start_direct_message_recovery` on its ACTIVE, SQLite-backed client after
`start_foreground_sync`. Use `DirectMessageStart::NewConsumer` only with
independent evidence of first use. Use `Resume` on every restore. A missing
position on resume requires a gap decision, even if no messages are visible.
Reconnect resumes recovery if the opt-in is still active. `Client::stop()`
withdraws it. After stopping, reconnect, restart foreground sync, and call
`start_direct_message_recovery(owner, DirectMessageStart::Resume)` again.

`subscribe_direct_message_recovery(owner)` observes current status and distinct
changes without waking the supervisor. `Unavailable` includes no opt-in or no
supported profile. `Connecting`, `CatchingUp`, `Ready` and `Failed` refer only
to this stream. `Ready` requires reaching the fixed replay boundary. It says
nothing about foreground coverage. Only `Gap` carries a positive `gap_id`.
Report possible missed arrivals before offering `accept_direct_message_gap(owner, gap_id)`.
Acceptance durably records that decision, not completion. An earlier decision
cannot reset another gap. Detach individual observers with `stop()`.

The [binding](../crates/tinkle-sdk/src/incoming/wire.rs) negotiates the recovery
profile on a fresh, initialized Returning connection to the same authenticated
peer. The interactive connection retains ordinary notifications. The provider
must explicitly support the application selector `tinkle.v1/incoming-text/1`
followed by `/resume`, or `/initial/` or `/gap/` plus a nonzero 16-byte setup
identity. These select one stable stream per recipient. Human consumers are
bound to the enrollment session ID, bots to the logical bot worker. A version
match on the transport alone is insufficient. The provider controls retention
and must reauthorize every disclosure. Local checks do not qualify a deployment.

Each setup attempt is saved before submission. Exact retries must return the
same cut or report loss. Its single snapshot page is a
`DirectMessageRecoveryBaseline`, never history. `INITIAL` starts after that cut.
An accepted `GAP` skips the whole missing interval through the replacement cut.
Human coverage invalidation and repair requests, or the bot's gap record,
commit with that cut before confirmation. Resume then captures a new upper
boundary to cover arrivals during setup. A further loss requires another decision.

Each batch contains one `DirectMessageRecoveryEntry`. Replay and live entries
share the [same validation](../crates/tinkle-sdk-schema/src/direct_messages.rs).
Only incoming participant text in history qualifies, including direct
`StartBot` and delivered scheduled text. `advance` represents a provider-settled
filtered prefix with no disclosure; it cannot remove a message or mark it read.
An unresolved position must stop the provider. Unknown entries never confirm.
SQLite checks the exact predecessor before applying the body or
[bot work](community.md#headless-bot-runtime) and position together. A lost
confirmation resumes from that local commit. No other delivery path can move
this checkpoint. Chat observers reread committed rows; only dialog reads
establish unread totals. Newer bodies do not create another arrival.

The binding caps checkpoints at 4 KiB, the inbox at 32 entries and 256 KiB,
and replay at 16 batches and 240 KiB per page, with at most 64 pages or 60 seconds per round.
Profile calls have a five-second deadline. Local overflow or interruption
requires another round from durable progress, not a silently replaced cut.

### Message updates and repair

On a current Returning connection, recognized [live notifications](../crates/tinkle-sdk/src/client.rs)
and typed replies routed through [`service_catalog::invoke`](../crates/tinkle-sdk/src/service_catalog.rs)
can supply [message updates](../crates/tinkle-sdk/src/updates/messages.rs)
(`Update.change` tags 1–4 and 12). The SDK distinguishes disclosed data from
requests to fetch it:

| Change | Local effect |
| --- | --- |
| `MessageAdded`, `MessageEdited` | Merge an eligible disclosed body and its file references under the current scope, revision, and tombstone checks. Require positive `accept_seq` and `body_revision` and zero TTL. Do not create a dialog from the body. |
| `MessagesRemoved` | Apply explicit removals for the named target. Validate 1–100 distinct positive IDs, removal scopes, and any supplied revisions. A later stale body cannot undo a removal. |
| `HistoryChanged`, `MessageChanged` | Request authoritative target reads. Even a deletion or invalidation marker alone does not remove a body or set a revision floor. |

For these live and reply paths, the [SQLite transaction](../crates/tinkle-sdk-storage/src/updates/messages.rs)
records repair demand by principal, deployment, and target together with any
admitted changes. A changed projection can prevent stale hydration while still
allowing repair. Neither delivery advances a target journal or recipient
checkpoint. A cache failure does not authorize replaying the command.

The supervisor claims outstanding targets for `ListMessageChanges` and
`GetHistory`. A [repair claim](../crates/tinkle-sdk-storage/src/cloud.rs)
clears only when both reads finish for that pass. New demand invalidates an
in-flight claim; interrupted work can be reclaimed after restart.

In contrast, [privately admitted recipient catch-up](rpc-inventory.md#recipient-catch-up--internal-rust-experiment-only)
validates the whole page before committing message changes, requested reads,
and the next checkpoint together. The [message fixtures](../crates/tinkle-sdk/src/updates/message_tests.rs)
exercise typed replies, reordered live notifications, and recipient rollback
separately.

### Foreground scan

The following entry points can create discovery or repair work. A cache
admission check named after an RPC is not a network dispatch.

| Cause | Owner and scope |
| --- | --- |
| Start on a live session, cold start, foreground resume, reconnect or cache replacement | The [account supervisor](../crates/tinkle-sdk/src/cloud.rs) starts a new pass. A retired socket cannot finish a later pass. |
| Explicit `request_sync` | Wake the current supervisor. Repeated demand coalesces, but a wake arriving during a read survives that read. |
| Dialog, draft, placement or removal invalidation | The dialog owner checks named removals and repeats unfiltered discovery when the revision changes. It never infers a removal from an omitted row. |
| History hints, exact message changes, tracked targets or interrupted work | The [repair queue](../crates/tinkle-sdk/src/updates/messages.rs) and journal owner select the affected conversations. Foreground discovery also schedules journal and history turns for discovered targets. |
| Protected account startup, catalog invalidation and missing installed members | The [catalog worker](../crates/tinkle-sdk/src/updates/stickers.rs) checks shared pack order, recents and favorites, then selects one missing detail per turn. It never downloads sticker files. |
| Protected account startup and call changes | The [call reader](../crates/tinkle-sdk/src/updates/calls/lists.rs) checks history and active direct calls independently. It cannot ring, negotiate or join a call. Only confirmed history deletions install durable deletion guards. |
| Protected account startup, Daily changes and expiry | The [tray reader](../crates/tinkle-sdk/src/updates/daily_tray.rs) walks at most ten pages of 100 authors and rechecks each group in request order. An incomplete traversal never publishes a prefix. Expiry or session loss withdraws the ordering. |
| Daily and Post bodies, archive and viewer engagement | The [publication sweep](../crates/tinkle-sdk/src/updates/social.rs) follows each list's own tokens and compares exact disclosures before committing. Active Daily order is ascending, archive and Posts descending. The contact feed does not establish profile membership. Profile discovery includes the owner, visible authors and locally known contacts. A failed or over-budget traversal is not an empty result. |
| Protected account startup, reconnect and ledger invalidation | The [history worker](../crates/tinkle-sdk/src/updates/ledger.rs) needs current authorized coverage evidence before listing or rechecking exact payments. History withdrawal does not imply a refund. |
| Incomplete page or failed commit | Resume only the last durable range. A withheld history boundary cannot complete coverage. |
| Local list, history, search, paging, revision or status observation | No discovery or network fallback, including a cache miss. Explicit command readback is a separate path. |

The [isolated recovery tests](../crates/tinkle-sdk/src/updates/incremental_tests.rs)
also distinguish initial and replacement builds from reuse of a settled local
view. A reset, admission withdrawal or missing coverage must not silently
reuse a prior scan. These tests do not grant deployment capability.

A live group-call access change invalidates the in-flight group read and
any earlier staged reset result before waiting for SQLite. A failed write
keeps the withdrawal pending, even on a quiet poll. More than 128 distinct
pending groups withdraw all private group and invitation evidence. The
[next socket](../crates/tinkle-sdk-storage/src/updates/calls.rs) distrusts
this evidence even if the previous process could not persist a withdrawal.
It retains direct-call progress and revision floors. An interrupted build
requires a fresh group read before releasing that group.

The private [admission check](../crates/tinkle-sdk/src/cloud/admission.rs)
requires an unexpired local grant matching the account, enrollment, database
and cache. It distinguishes a new allocation from an existing checkpoint.
Permission to consume recipient pages does not permit skipping discovery.
Only a settled list with complete retained journal and history evidence can
be reused. An eligible history-only round rearms just the named targets;
quiet or filtered polls do not discharge those repairs. A changed head or
lost boundary needs fresh discovery. Neither a restored checkpoint nor a
peer response can supply the grant. No issuer is installed.

For a complete page containing only `DialogChanged`, a previously settled
view can use one unfiltered replacement list of at most 100 dialogs. Every
named dialog must be present, all heads and the exact set must match, and
the original history scans must still be complete. A continuation, changed
head, missing journal or interruption leaves full discovery pending. Even a
successful replacement requires another terminal poll. Removing or rewinding
a journal cursor retires its completion stamp; hydration cannot restore it.
An empty room still needs an explicit terminal journal and history result.
Before the list completes, Rust binds even a body-less dialog to the current
projection generation. This preserves a real zero cursor across a quiet
restart without creating one on the strength of the list alone.
These [rechecks](../crates/tinkle-sdk-storage/src/updates/history.rs) do not
apply to ordinary foreground startup.

With foreground sync enabled, each ACTIVE Returning generation scans
unfiltered `GetDialogs` with `hash=0`,
following opaque continuations even across empty pages. Exhaustion ends a live
scan; it does not authorize deleting any local dialog. Discovery interleaves
with due per-target journal and history pages. Each turn admits one discovery
page and at most one target page, with a five-second read budget per page.
Journal positions and history offsets are separate: SQLite commits history
rows, file references and the server continuation together, applying the same
tombstones and revision floors as other snapshots. No attachment download or
message submission is part of the scan. After interruption, rediscovery resumes
the unfinished tail, then revisits the head for arrivals during the interruption.

`cloud_sync_status()` reports `CaughtUp` only after discovery and repair
admission finish and queued targets reach explicit journal and history
boundaries on the current connection. A pending wake or newer message or
dialog hint changes an otherwise current `CaughtUp` to `CatchingUp`.
The [recipient completion checks](rpc-inventory.md#recipient-completion-test-only)
do not apply to public foreground sync. `CaughtUp` is not a server snapshot
or proof that no later changes exist. A missing boundary with no usable next
offset remains `Unknown`; failed reads/commits retry without discarding other
targets' work. Offline, suspended, manual and pre-admission clients report
`Unknown`, irrespective of local row count. This status is separate from
[local coverage](chat-queries.md#coverage-and-continuations).

## Synchronization (reconciliation contract)

Conversations are addressed by `Target` (`target::Kind::UserId` for
direct messages, `target::Kind::ChatId` for groups; kind names `"user"`
and `"room"`/`"chat"` on text surfaces). The canonical per-target key is
`target:user:<id>` / `target:room:<id>` (`target_key_for`). Conversations have
no global replay cursor: each carries its own mutation journal, and sync reconciles
journals per target. [Send status recovery](architecture.md#app-event-consumption-and-update-application)
is separate and never advances conversation journals. Reconnect resumes only
within a compatible wire epoch. When switching to `compact-wire-reset-v2`, follow
the [clean cutover gate](../PROTO_PINNING.md#clean-media-cutover-gate): old host
cursor checkpoints and uncertain mutations must not be carried into fresh state.

1. Authenticate and establish the principal (`user:<id>`) through acknowledged
   activation or ACTIVE secure-store restoration and fresh Returning. SignIn
   delivery alone does not establish it. Per-target accept positions are
   isolated by principal and never reused across accounts.
2. Subscribe to conversation targets (`subscribe(Vec<Target>)`; absent
   means untracked, never start-live). User presence reads and room online
   counts are separate from the conversation journal.
3. Reconcile one target with `ListMessageChanges{target, after_accept_seq,
   limit}` pages over Syntra unary RPC on the encrypted native TCP connection. The journal
   keeps mutations at acceptance order; `after_accept_seq` is the
   exclusive lower bound (zero requests everything retained).
4. [Validate the whole page](../crates/tinkle-sdk-schema/src/sync.rs) before
   applying it. Mutation positions must ascend strictly above `after_accept_seq`.
   The processed boundary `last_accept_seq` must cover the request cursor and
   every returned marker. It can advance past the last visible marker, even
   when filtering leaves no markers. An empty page that echoes the request
   cursor cannot report `more_available=true`.

   [SQLite reconciliation](../crates/tinkle-sdk/src/client.rs) commits at most
   200 markers per transaction. Each intermediate shard commits its effects
   and last marker position together. Only the final shard commits the page's
   `last_accept_seq`, including an advancing empty page. After interruption,
   resume from the last committed position. A replacement connection or cache
   generation cannot adopt a held shard from the old one. See the
   [journal fixtures](../crates/tinkle-sdk/tests/journal.rs).
5. Request the next page from `last_accept_seq` when `more_available` is
   `Some(true)`. `Some(false)` means no further settled retained positions are
   currently available. A pending mutation can hold back the boundary; poll
   again from that cursor. Absence means unknown, regardless of page length.
   Manual reconciliation allows one extra request for an unreported continuation
   per run. The foreground scan schedules another turn after an unreported
   nonempty page and retries an unreported empty page as `Unknown`.
6. Order distinct messages by conversation-local `accept_seq`, assigned once on
    acceptance and stable across edits. Copies of one body compare `body_revision`
    when both report it, otherwise only `edit_date`: a later date wins and absence
    never beats a dated copy. Acceptance positions never rank body freshness.
    Winning bodies replace their file-reference set atomically; stale bodies cannot
    add references. Dialog touches select acceptance order, not numeric message IDs.
    Filtering, retention and settled positions without mutations can all leave
    gaps. Neither a gap nor journal exhaustion proves a message absent or
    establishes [history coverage](chat-queries.md#coverage-and-continuations).
7. The SDK hydrates bodies with `GetMessages` in batches of up to 100 IDs
   for one target. Omission is not proof of deletion. The SDK applies the
   freshness rules above and uses `ListMessageChanges` for edits and
   removals rather than diffing fetched bodies.
   An explicit `body_invalidated=true` nonterminal marker is different from an
   omitted fetch result: it authorizes identity-only eviction at its positive
   `message_revision`, with no body or new presentation values. The marker
   does not trigger a body lookup. In the same transaction as the shard cursor,
   SQLite removes bodies and file references at or below that revision and
   retains a nonterminal floor across restart. Older or unversioned cache
   writes cannot restore the evicted body;
   a later authorized same-or-newer revision may hydrate. This never inserts a
   permanent viewer-deletion tombstone. Explicit Deleted/Revoked markers remain
   terminal and cannot be undone by later snapshots.
8. Journal failures are per-target, never terminal for the session: a
   failed target parks in `Failed` status and emits
   `ReconcileFailed{target_key, error}`; the supervisor keeps retrying
   it with backoff while `reconcile_now()` triggers an immediate retry.
   There is no replay distance to bound and no rebuild to enter — no
   `max_replay_distance`, no `RebuildRequired`, no snapshot fencing.
9. Dialog discovery and history repair can update SQLite without moving
   journal positions. The SDK manages server continuations. Hosts page
   through committed data using [local cursors](chat-queries.md#coverage-and-continuations).
10. Sends persist `{request, idempotency_key≠0}` before transmitting. Supervised
     immediate-media and album sends recover lost replies with
     `GetSendStatus` using the original target and key, never by submitting again.
     For albums, status recovery queries with the first original key. Manual
     clients query explicitly. Where a synchronous send supports explicit retry,
     the request and key stay unchanged within the same wire epoch.

## Demand-driven contract (hosts)

- Consume `next_event()`; reread [local snapshots](chat-queries.md#scoped-chat-references)
  on `ConversationChanged` or `MessagesChanged`, discard displayed rows on
  `ConversationRemoved`, and call `reconcile_now()` after
  `ReconcileFailed`. There is nothing to acknowledge: positions advance
  inside the SDK as journals reconcile.
- Poll `target_cursor(target_key)` for authoritative UI progress
  (informational events may drop under pressure; positions do not),
  `target_status(target_key)` for per-target demand state (`Idle` quiet,
  `Reconciling` in flight/demanded, `Failed` under supervisor backoff
  retry — `reconcile_now()` triggers an immediate retry), and
  `tracked_targets()` for the subscribed set.
  `None` from the cursor means never-reconciled for a tracked target (or
  no authenticated principal / no store entry); `None` from the status
  means untracked, or no live manager while offline/suspended — so hosts
  must not drop tracked conversations on a status `None` during
  reconnect.
- Use `cloud_sync_status()` for [foreground scan progress](#foreground-scan).
  Neither a local revision nor the end of a local page sequence establishes
  that synchronization has finished.

## What this SDK does not claim

Exactly-once delivery, cross-connection `request_id` deduplication,
infinite journal retention, or snapshot fencing. Effectively-once behavior
comes only from application idempotency with explicit keys and duplicate
handling. A journal page that starts above the requested bound discloses
nothing about the skipped past; repair it with history fetches.
