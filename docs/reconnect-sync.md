# Reconnect and synchronization

## Reconnect

Every new transport connection requires a new Syntra handshake with
fresh channel proof under the explicit trust source. The `request_id` space dies with the
connection; subscriptions, live state, and in-flight RPCs do not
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
| `start_foreground_sync()` | Uses the same supervisor for account-wide discovery and the same message repair queue. Also enables the configuration reader and [room sampling](chat-queries.md#live-activity-and-online-counts). |

Dialog hints can coalesce. Ordinary supervised repair retries failed reads and
checks for newer demand. During foreground discovery, a changed dialog revision
restarts discovery without discarding queued target work or history offsets.
An explicit removal still needs an [authoritative recheck](chat-queries.md#connected-list-invalidation).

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

In contrast, [test-only recipient catch-up](rpc-inventory.md#recipient-catch-up--internal-rust-experiment-only)
validates the whole page before committing message changes, requested reads,
and the next checkpoint together. The [message fixtures](../crates/tinkle-sdk/src/updates/message_tests.rs)
exercise typed replies, reordered live notifications, and recipient rollback
separately.

### Foreground scan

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

`cloud_sync_status()` reports `CaughtUp` only for
an exhausted discovery pass whose queued targets all have explicit journal
and history boundaries on the current connection. It is not a server snapshot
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
4. Validate each page (`validate_changes_page`): changes ascend strictly
   above `after_accept_seq`; `last_accept_seq` never moves backward (it
   equals the last change's `accept_seq` on a non-empty page and echoes
   `after_accept_seq` on an empty one); edited changes carry the current
   body while deleted/revoked changes carry identity and kind only; an
   empty page must never claim `more_available`.
5. `more_available` is authoritative when the wire carries it: `Some(true)`
   confirms a next page (request it from `last_accept_seq`); `Some(false)`
   confirms caught up to the retained head. Absence is never read as caught
   up, yet it is not paged through forever either: the client performs one
   bounded re-page from `last_accept_seq` and then stops, treating the
   journal as unreported rather than complete. A short page never implies
   completion on its own.
6. Order distinct messages by conversation-local `accept_seq`, assigned once on
    acceptance and stable across edits. Copies of one body compare `body_revision`
    when both report it, otherwise only `edit_date`: a later date wins and absence
    never beats a dated copy. Acceptance positions never rank body freshness.
    Winning bodies replace their file-reference set atomically; stale bodies cannot
    add references. Dialog touches select acceptance order, not numeric message IDs.
    Retention windows may drop older journal positions
   entirely: a page that starts higher than the requested bound does not
   imply the skipped past was disclosed — full-history repair stays the
   responsibility of history fetches, not of the journal alone.
7. The SDK hydrates bodies with `GetMessages` in batches of up to 100 IDs
   for one target. Omission is not proof of deletion. The SDK applies the
   freshness rules above and uses `ListMessageChanges` for edits and
   removals rather than diffing fetched bodies.
   An explicit `body_invalidated=true` nonterminal marker is different from an
   omitted fetch result: it authorizes identity-only eviction at its positive
   `message_revision`, with no body or new presentation values. Reconciliation
   does not fetch that withheld body. SQLite schema v9 atomically advances the
   cursor, removes old bodies/file references, and retains a nonterminal revision
   floor. Older or unversioned cache writes cannot restore the evicted body;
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
