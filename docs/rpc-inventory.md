# Device client RPC inventory

Use [`tinkle_sdk_schema::methods::RPC_INVENTORY`](../crates/tinkle-sdk-schema/src/methods.rs)
to look up each canonical path, fully qualified protobuf input and output types,
server-streaming flag, and client route. `ALL_METHODS` provides tuples with short
prost type names. Neither list grants permission to call a method.

The [route manifest](../crates/tinkle-sdk-schema/examples/rpc-routes.txt) covers
**285 RPCs across 17 services**. The response column counts only outputs with a
direct `repeated tinkle.v1.Update updates` field.

| Route | RPCs | Responses with updates | Client entry point |
| --- | ---: | ---: | --- |
| Unary | 164 | 87 | Named Returning calls and [supervised channel repair](#chat-reads) |
| Facade | 73 | 41 | Specialized service methods and SDK-owned reads |
| Managed | 28 | 4 | Connection, human and bot enrollment, account, session, push, file, bot session, and restricted desktop workflows |
| Durable | 18 | 13 | Submission, status, and cancellation workflows |
| Unavailable | 2 | 0 | `GetUpdateState` and `ListUpdates` have no ordinary client dispatch |
| **Total** | **285** | **145** | |

The mobile compatibility catalog is a separate allowlist. Neither its
size nor the Rust route count measures application coverage. Use the [source
audit](sdk-coverage.md) to distinguish focused fixtures, dispatch checks, and
missing evidence. The audit does not run tests or qualify a platform.

For example, `client.calls().start_call(request)` takes `StartCallRequest` and
returns `StartCallResponse`; `TinkleClient.calls_start_call` takes and returns
the corresponding serialized protobufs. Use the same schema revision on both
sides. The unary adapters bound input to 256 KiB, invoke the named core method
once, and do not cache private responses. Service-side validation, role checks
and idempotency rules still apply. Dropping the future or losing the reply is
not proof that a mutation did not take effect. The billing methods do not
launch store UI, and the calling methods do not implement media capture or ICE.

## Client workflows

### Opening SQLite storage

[Rust storage](../crates/tinkle-sdk-storage/src/lib.rs) owns schema **14**.
Choose the opener according to whether the host expects an existing allocation:

| Purpose | Rust | [UniFFI source](../bindings/tinkle-sdk-ffi/src/sqlite.rs) |
|---|---|---|
| Open or create | `Storage::open(path)` | `SqliteStorage.open` (blocking) or `openAsync` |
| Record the original database identity | `authored_cache_identity()` | `databaseIdentity()` |
| Reopen without creating | `Storage::open_existing(path, identity)` | `openExistingAsync(path, identity)` |

On first allocation, protect the identity separately with the host's file proof.
On restore, verify the allocation and supply that saved identity. Never derive it
from the file being checked or fall back to creation after a failure. A copied
database can carry the same identity, and a principal wipe preserves it. It
does not establish ownership, enrollment, or the current cache incarnation.

Retained reopen requires a matching, nonempty file database with compatible
media encoding and schema 11–15. Both openers check metadata and required
tables before switching journal mode and again under the write lock. Migration
and the version stamp commit together. Missing required state is an error, not
evidence of an empty outbox. See [storage checks](sdk-coverage.md#storage-and-restart).

### Chat reads

Use [local queries](chat-queries.md#sqlite-only-queries) and
[native subscriptions](native-chat-reads.md) for application reads. The
[session supervisor](reconnect-sync.md#session-owned-chat-synchronization)
handles dialog discovery, history, and message repair. A catalog route does
not imply a public fetch method. For example, `Channels/GetChannelMessages`
is a unary RPC that only [channel repair](native-adapters.md#managed-exact-channel-repair)
dispatches.

#### Foreground demand and observation

[`start_foreground_sync()`](../crates/tinkle-sdk/src/cloud.rs) opts a SQLite
client into discovery on the existing supervisor. Reads require a current
ACTIVE Returning connection and a positive owner matching the cache principal.
Manual connection alone does not start the scan. The [Rust status API](../crates/tinkle-sdk/src/sync_status.rs)
and [FFI delegates](../bindings/tinkle-sdk-ffi/src/client.rs) distinguish three operations:

| Rust / UniFFI | Behavior |
|---|---|
| `request_sync(owner)` / `requestSync` | Wake the running foreground supervisor. Success acknowledges coalesced demand on this connection, not completion. A wake during a read requires another pass. No dial, mutation retry, or recipient polling. |
| `cloud_sync_status()` / `cloudSyncStatus` | Sample the current scan. Offline, suspended, unadmitted, or mismatched source or cache returns `Unknown`. Pending demand or newer scan hints turn an otherwise current `CaughtUp` into `CatchingUp`. |
| `subscribe_sync_status(owner)` / `subscribeSyncStatus` | Observe an installed Returning owner and SQLite incarnation, even offline. `SyncStatusSubscription.next()` returns the latest status first, then distinct changes. One pull may wait per handle. Observation starts no work. |

In Rust, a wrong or missing owner, offline transport, and a missing foreground
supervisor can reject a wake with `SignedOut`, `NotConnected`, and `Sync`,
respectively. The FFI maps wrong-owner and offline errors to `FfiError::Auth`
and `FfiError::NotConnected`.

Transport loss can leave the observer attached through reconnect. Denial, owner
replacement, [source invalidation](reconnect-sync.md#account-state-and-session-review),
a detected wipe, client stop, or suspension ends the
old handle. `stop()` wakes only that handle; `None` is terminal.

`Scanning`, `CatchingUp`, `Failed`, and `CaughtUp` describe the
[foreground pass](reconnect-sync.md#foreground-scan), not local history coverage.
Each turn interleaves discovery and bounded repair admission with at most one
due target page. Completion needs exhausted discovery and explicit journal and
history boundaries for required targets. A local read or an idle target is not
that evidence.

#### Per-target journal

`Messages/ListMessageChanges` is a **Facade**. Calling `list_message_changes`
(`listMessageChanges` returns encoded data) reads a page; it does not apply it.
[`reconcile_now()`](../crates/tinkle-sdk/src/client.rs) (`reconcileNow`) tries
the tracked targets in turn. An empty set is a no-op. Check `targetStatus`,
`ReconcileFailed`, and the locally stored `targetCursor` separately. Success
of the overall request does not certify each target.

- `reconcile_target_inner` starts after the principal's last committed position
  for that target, or zero, with `limit=500`. It validates the entire page before
  applying any marker. Positions must increase strictly; `last_accept_seq` must
  cover the request and every marker. Filtering can leave gaps or an advancing
  empty page. A nonadvancing empty page cannot promise more.
- SQLite commits effects and cursor together in shards of at most 200 changes.
  Intermediate shards use their last marker; only the final shard takes the
  server horizon. For example, if the tail fails after position 230, retry from
  230, not the advertised 260. A changed connection or cache proof rejects a held
  write. An admitted writer retains the single-target claim even if its caller drops.
- Explicit `more_available=true` continues; `false` ends the current journal
  range. Absence permits one extra manual request per run. The foreground worker
  takes one page per turn, continuing after a nonempty unknown page and retrying
  an empty unknown page as `Unknown`.
- `GetMessages` can hydrate eligible changes in batches of 100 IDs. Omission
  does not mean deletion. Explicit deletion or revocation is terminal;
  `body_invalidated` instead withholds the body and references without a lookup,
  preserving a revision floor for fresh, authorized restoration. Message acceptance
  order, body freshness, history offsets, and recipient progress are independent.
  See the [reconciliation contract](reconnect-sync.md#synchronization-reconciliation-contract).

### Bot settings and sessions

The mobile compatibility catalog includes 14 `BotsService` methods for settings
and consent. Bot conversations use ordinary chat. The server decides ownership
and consent. The [settings owner](native-workflows.md#bot-settings-and-consent)
preserves the original selector and rejects ambiguous wire values. It returns
an acknowledgment without exposing private update siblings. Only the current
recipient can check effective messaging permission.

| Caller | RPCs |
| --- | --- |
| Owned bots and profile | `ListOwnedBots`, `GetBotProfile`, `UpdateBotProfile` |
| Commands | `GetCommands`, `SetCommands`, `ClearCommands` |
| Launch and requested scopes | `GetLaunchTarget`, `SetLaunchTarget`, `SetRequestedGroupScopes`, `SetRequestedBroadcastScopes` |
| Aliases | `SetUsernameActive`, `SetUsernameOrder` |
| Recipient consent | `CanMessageMe`, `AllowMessagesFrom` |

The two managed [bot session operations](../crates/tinkle-sdk/src/bot_sessions.rs)
are separate. On the human owner's ACTIVE Returning connection,
`client.bots().load_bot_sessions(bot_id)` returns an ordered snapshot with
unique session UUIDs and precise creation and expiry times.
`client.bots().revoke_bot_session(bot_id, session_id)` targets one session.
Only a current positive reply yields `Revoked`; an ambiguous attempt yields
`Unconfirmed`. A later list shows current state, not proof of that attempt.
Neither operation retries, signs in a bot, or has a mobile adapter. Both public
raw paths reject these methods.

`Auth/SignInBot` belongs to the separate Rust-only
[`BotHost`](../crates/tinkle-sdk/src/enrollment/bot.rs). It has no named human
client adapter, and both raw paths reject it. `sign_in_bot` stores the operation
and recovery secret before pinned Bootstrap. It stages the candidate, not a live
session. `activate` checks and persists ACTIVE status before a fresh Returning
proof. Neither raw refusal nor a transport allowlist test proves enrollment.

### Desktop Rust confirmations

`Calls/EndGroupCall` and `Help/AcceptTermsOfService` are separately authorized
managed operations for desktop Rust only (Linux, macOS, and Windows). Use
[`RestrictedHost::opt_in`](../crates/tinkle-sdk/src/restricted.rs) with the
displayed owner and current ACTIVE Returning connection. Neither operation is
a named unary, public raw route, UniFFI export, or RN command.

- `pending_terms_of_service()` returns an optional document. On explicit consent,
  `accept_terms_of_service` rechecks the exact ID and displayed document. Only a
  positive acknowledgement confirms acceptance. Mobile terms remain read-only.
- `review_end_group_call(room, id)` checks management authority and the live call.
  `confirm_end_group_call()` rechecks the review and requires a newer matching
  ended snapshot with zero participants. Updates alone cannot confirm End.
  Mobile offers Leave only. Retained uncertain End records allow only a fresh
  lookup of the original call, never a new End or replay.

Each confirmation consumes one prompt. Distinguish `Confirmed`, `Rejected`,
and `Uncertain`. Do not persist or retry the confirmation. Reconnect requires
a fresh review.

### Recipient catch-up — internal Rust experiment only

The native [session supervisor](../crates/tinkle-sdk/src/cloud.rs) compiles
the recipient reducers. Only fixtures supply a positive grant. The private
[deployment proof](../crates/tinkle-sdk/src/cloud/admission.rs) checks policy
versions, account and enrollment, installation database, cache incarnation,
expiry and a separate incremental permission. A stored checkpoint cannot mint
a grant. A missing checkpoint does not establish a fresh installation. The
[storage owner](../crates/tinkle-sdk-storage/src/updates/account.rs) binds
these identities with the original cut. `start_foreground_sync()` selects
the [ordinary scan](reconnect-sync.md#foreground-scan). Both public raw paths
reject `UpdatesService`. Recipient catch-up does not replace authoritative reads,
keyed command recovery, or [incoming text DM recovery](reconnect-sync.md#incoming-text-dms).
The latter negotiates a separate stream and checkpoint and adds no application RPC.

| Internal method | Trigger and verification |
|---|---|
| `GetUpdateState` | `src/updates.rs::begin_updates` on an ACTIVE Returning owner with explicit fresh-view authority and no durable position. `src/cloud_bootstrap.rs` checks cut-before-discovery and restart during unfinished history. |
| `ListUpdates` | `src/updates.rs::update_step` after the initial build, on partial continuation and subsequent polls. The encrypted fixture exercises empty partial, complete, reset, caught-up, overlap, no subscriber, late attachment, failed targets, mixed-page quarantine and an in-flight wipe. |

SQLite stores the opaque starting position (cut) with a pending build, including
on reset. The worker cannot poll until a fresh unfiltered scan, required target
reads, and any protected account and configuration work finish. A later refresh
can overlap polling, but it remains durable work even after the page commits.

The [incremental pass fixture](../crates/tinkle-sdk/src/updates/incremental_tests.rs)
exercises private scan suppression. A quiet restart can reuse a settled,
installation-bound build only if [SQLite](../crates/tinkle-sdk-storage/src/cloud.rs)
still proves dialog coverage, history boundaries and journal positions without
pending work. An ordinary scan retires that proof. Local eligibility is not
evidence that a deployment captures every change or can rebuild through a cut.
There is no public switch to bypass discovery.

The [normal-build loopback](../scripts/recipient-consumer.py) runs a
disposable executable with its own fixture issuer. It checks selector
classification separately from protected reads, rejection and restart.
Neither the package's library target nor a generated binding installs
the fixture. The [foreground rules](reconnect-sync.md#foreground-scan)
distinguish the single-page dialog recheck from history repair.

Installing a cut evicts cached conversation projections and history offsets in
the same transaction, even if the rebuild is empty. This advances the projection
generation independently of the account incarnation, preserving journals,
outgoing intents, tombstones, and positive body revision floors. A nonterminal
withholding marker also invalidates outstanding target reads. Only a fresh read
can restore the body at the same revision.

Each page commits ordered message projections, confirmed dialog absences,
required rereads, and the next position together. The position is scoped by
database, principal, provisioned trust, and ACTIVE binding. Never compare it
for order or use it as a journal position. [Storage tests](../crates/tinkle-sdk-storage/src/updates.rs)
cover rollback, reopen, stale scans, projection changes, namespace isolation, and wipe.

`ListUpdates` requests up to 32 entries. `update_rpc` allows five seconds per
call and at most 2 MiB per reply. Checkpoints are 1–16,384 bytes. Domain reads
have separate time and size limits; this is not a five-second deadline for a
mixed page or the entire scan.

Only `Partial` continues the round, even with no entries. Both `Partial` and
`Complete` must advance. Only `CaughtUp` can repeat the applied checkpoint;
it cannot carry changes or discharge outstanding repair work. The worker
allows four consecutive continuation turns per pass before a five-second pause.
SQLite remembers prior positions across scans and reopen, rejects cycles and
nonadvancing batches, and caps a round at 2,048 partial transitions. A reset
must change the current position. A terminal result or reset clears round history.

Once a checkpoint is usable, failed target reads do not prevent polling. The
worker merges pending targets across pages in SQLite, including conversations
absent from the dialog list. Each turn queues at most 100 of those targets and
attempts a due journal or history read. A new pass repeats admission from the
first key. On equal deadlines, attempted lanes yield to others across rescans.
The scan cannot finish until both reads finish for every required target.
Malformed data, oversized pages and unknown or unsupported changes block the
**whole** page and retain the checkpoint for retry. Never take a fresh baseline
to bypass a blocked page.

<a id="recipient-completion-test-only"></a>

#### Recipient completion

The committed supervisor admits unread work from positive dialog counts before
declaring completion. [Scan completion and terminal polls](../crates/tinkle-sdk/src/updates/configuration.rs)
that leave no refresh pending share the same checks, even without
`ReconciliationRequired`. A page can still advance with durable refresh work.

- [SQLite](../crates/tinkle-sdk-storage/src/updates.rs) checks for blocking
  outgoing jobs and outstanding message withdrawals, repairs, retries, engagement
  reads or dispatches, unread work, and channel reads or scans under the writer lock.
- For an enrolled account, the stored Help pair must match the fresh configuration
  revision, and the session summary (slot 12) must carry the current review stamp.
  Directory, preference, and self refreshes must cover current
  demand, and withdrawals must finish. New scan, dialog, action, configuration,
  session, or account demand can invalidate the evidence before commit.

See [completion fixtures](sdk-coverage.md#account-recipient-fixtures-tags-2835)
for hidden owner reads and interrupted work. These checks do not extend the
[public foreground scan](reconnect-sync.md#foreground-scan).

#### Access and hidden conversations

An independently valid `ConversationAccessChanged` in a decoded batch can
quarantine the target at the **old** checkpoint even if a sibling blocks the
page. Quarantine evicts disclosures and references, invalidates held reads,
and survives reopen and reset. Ordinary writes and same-page bodies cannot lift
it. [History recovery](../crates/tinkle-sdk/src/updates.rs) requests a fresh
`GetHistory` head (`limit=1`) per affected target, sharing a 2 MiB reply budget.

| Current evidence | Outcome |
|---|---|
| One [eligible](sdk-coverage.md#message-eligibility-and-access), matching head that survives removals and revision checks | Restore only that disclosure and queue target repair with the checkpoint. This does not prove older history, membership, or file access. |
| No messages, `count=0`, `more_available=false`, and no offset, or a definitive target `NotFound` | Finish **hidden**. Keep quarantine and terminal removals. Retire the matching target, unread, and repair work without scanning the hidden target. A new hint needs a new fenced read. |
| Ambiguous empty page, malformed or stale head, newer withdrawal, timeout, or authorization failure | No restoration or page advance. `PermissionDenied` and `Unauthenticated` are not target misses. |

The [ordinary repair worker](../crates/tinkle-sdk/src/updates/messages.rs) uses
the same head checks. It can finish only its current deployment and pass claim,
without consuming a recipient checkpoint.

<a id="domain-reads-and-projections-test-only"></a>

#### Domain reads and projections

[`Page::project`](../crates/tinkle-sdk/src/updates.rs) separates disclosures,
withdrawals, and requests for authoritative reads. Positive projections and
staged receipts commit with the next checkpoint. Valid withdrawals can survive
a blocked page. No raw batch, credential, or effect is replayed to subscribers.

| Family | What the worker accepts or rechecks |
|---|---|
| Messages and dialogs | Eligible bodies, edits, reactions, polls, and explicit removals. `MessageChanged` requests exact and target repair, not deletion. Dialog placement, drafts, read markers, and unread counts need fresh reads; `DialogRemoved` requires confirmed absence. Recent reaction hints coalesce into one ordered `GetRecentReactions` replacement. |
| Account and configuration | Protected account workers repair directory, self, preferences, gallery, and session summaries. `ConfigurationChanged` needs a committed `GetConfig` / `GetAppConfig` pair for this installation and pending revision. `ReconciliationRequired` adds complete dialog coverage to the [shared completion checks](#recipient-completion-test-only). |
| Rooms | [Room recovery](../crates/tinkle-sdk/src/updates/rooms.rs) needs an unambiguous group or channel route for detail, membership, permission, settings, and join-request reads. Removal withdraws evidence. Affected IDs and list prefixes do not establish a roster. |
| Stickers | [Catalog reads](../crates/tinkle-sdk/src/updates/stickers.rs) preserve installed order, pack revisions, current versus exact-version assets, recents, and favorites. Catalog membership grants no file access. |
| Bots | [Human-owner reads](../crates/tinkle-sdk/src/updates/bots.rs) recheck `ListOwnedBots` before scoped commands, launch targets, aliases, profiles, or requested defaults. Recipient `CanMessageMe` consent is separate. No bot sign-in or permission grant. |
| Calls | [Fixture-bound reads](../crates/tinkle-sdk/src/updates/calls.rs) check direct and group snapshots, participants, invitations, reminders, presentations, and history. Access loss only withdraws. Incomplete lists block; no endpoint selection, signaling, or participation replay. |
| Payments and boosts | [Pinned loopback and Lab evidence](../crates/tinkle-sdk/src/updates/benefits.rs) checks payment/refund links, entitlements, expiry, inventory, and exact room status. A validated owner inventory commits with the page. Room fingerprints grant no disclosure. No checkout, grant, or boost mutation. |
| Daily and post updates | [Viewer metadata](../crates/tinkle-sdk/src/updates/publications.rs) tracks revisions, removals, expiry, and seen state. Availability uses `BatchGetDailyAvailability`; likes use `GetPost`. No body or media authority follows from a revision. |

`TypingChanged`, `RoomOnlineCountChanged`, and `CallSignalsAvailable` are live
only. `CallConnectionRefreshRequired` lacks selected endpoint proof, and
`WorkforceUserInfoChanged` has no consumer reader. All reject recipient progress.
See [fixture coverage](sdk-coverage.md#application-and-recipient-evidence).

<a id="sender-and-visual-recovery-test-only"></a>

#### Sender and visual recovery

`MessageAccepted` can settle a retained immediate text, poll, geo, or contact
send by owner, trust namespace, incarnation, target, and signed key. It cannot
supply a body or overwrite a richer receipt. [Sender recovery](../crates/tinkle-sdk/src/updates/settlement/recovery.rs)
uses `GetSendStatus` for a retained `SendStatusChanged` selector or a matching
file/album acceptance. Any accepted member can prompt the lookup, but the query
uses the original first key and checks the whole ordered manifest on success.
Prepared or rejected jobs do not qualify. An imported selector requires its
matching enrollment-bound attachment record. An unmatched status hint or a
conflicting identity blocks the page.

`ScheduledMessagesChanged` selects `GetScheduledMessages` by explicit IDs or,
for a broad hint, retained schedule keys. Batches hold up to 100 selectors;
sender and schedule reads share at most 64 calls and 2 MiB. Only explicit
delivery of every member can settle the original retained manifest as accepted.
Neither a partial manifest nor a missing record publishes a body or supplies
history. Cancellation and failure evidence remain private.

[Visual job hints](../crates/tinkle-sdk/src/updates/visual_jobs.rs) select the
[original status RPC](#durable-replies-and-recovery), never a submission or
cancellation. Each selector must match exactly one retained, non-prepared job
for the owner, outbox namespace, target, and cache incarnation. A synchronous
photo removal has no asynchronous selector.
Duplicates with the same locator take the highest required revision; conflicting
locators, stale status, a changed job or hint generation, and missing authority
block the page. The worker checks up to 32 selectors with a 128-byte limit per
hint, 2 MiB total replies, and a 16 KiB status limit. Only reduced receipts and
[private identity evidence](../crates/tinkle-sdk-storage/src/updates/visual_jobs.rs)
are staged, not optional result bodies.

[Representation changes](../crates/tinkle-sdk/src/updates/representations.rs)
instead recheck `GetChannels` (then `GetChats` on an empty result),
`GetProfilePhotos`, or an exact `GetStickerAssets` version. The identity, main
file, and representation revision must match the request and minimum revision.
An owner gallery entry need not be selected. Only a matching selected avatar
can refresh an existing entity; a withheld avatar can invalidate it. This path
does not create entities, grant downloads, or settle a visual job.

<a id="resumable-thread-recovery-test-only"></a>

#### Resumable thread recovery

Only the test build routes `ThreadChanged` and thread-scoped `ReadStateChanged`
to [recipient thread recovery](../crates/tinkle-sdk/src/updates/threads.rs).
[Local thread queries](chat-queries.md#thread-summary-and-replies) read committed
state without starting this work.

1. Coalesce requests by target and root, retaining required read directions.
   [Discovery](../crates/tinkle-sdk/src/updates/threads/scan.rs) follows
   `ListThreadMessages` in descending acceptance order until an **empty**
   page, even after a short page or exactly the reported count. Counts and
   markers must stay consistent across pages.
2. Recheck the root, listed replies, cached members, relevant bodies from the
   update batch, and positive marker IDs with bounded `GetMessages` batches.
   List omission alone cannot withdraw a body. Exact omissions can withhold
   cached bodies without tombstoning them. A missing root withholds the known
   thread, and any missing required body blocks checkpoint advancement.
3. [SQLite](../crates/tinkle-sdk-storage/src/updates/threads/work.rs) saves the
   scan position and private body batches together. After interruption, a new
   pass can resume only for the same recipient page bytes, checkpoint revision,
   owner, deployment, database incarnation, and cache revisions. Changed evidence
   discards stale work. Positive bodies and thread summaries become visible only
   with the whole recipient page and checkpoint. Withholding can survive a later
   failure.

Work rotates among roots. Each turn has a five-second timeout, at most 32 RPCs,
and a 2 MiB response budget. `ResourceExhausted` can reduce the request size,
but failure at one selector still blocks progress. The recovery round is bounded
to 8,192 selectors and 32 MiB of staged bodies. Exceeding those limits, cyclic
pages, inconsistent evidence, or an access change for the same target can stall
the page. [Recovery tests](../crates/tinkle-sdk/src/updates/thread_tests.rs)
cover restart, rotation, withholding, and rollback. Completion does not establish
`LocalCoverage::Complete` for a thread.

### Account deletion

Use `client.account().delete_account()` (UniFFI: `account_delete_account`), not
raw dispatch. Only a Returning connection whose ACTIVE owner matches the cache
principal can submit. `Deleted` means a positive server reply and acknowledged
local cleanup. `NotDeleted` is the server's negative reply. After dispatch,
a lost or malformed reply yields `Unconfirmed`; keep the credentials, do not
retry deletion, and use the existing retirement observer where available.
There is no deletion status RPC. The one-attempt guard is in memory, not a
cross-process idempotency key. Hosts must not replay on restart.

A dropped waiter does not cancel admitted work. Positive confirmation fences
the client and joins local credential, cache and transport cleanup without a
remote Logout. On local cleanup failure the client stays signed out: retry
`logout()` to finish cleanup only. After uncertainty, deliberate local logout
also suppresses remote Logout for the captured principal. Handle `AccountDeleted`
in exhaustive sign-out switches.

### Mutation response updates

See [response evidence](sdk-coverage.md#response-updates) for the counts by
handler, overlapping adapter sites, and the descriptor check. `ListUpdates`
carries a nested `UpdateBatch`, so it does not count as a response with a
direct `updates` field.

On a current Returning connection, the [ordinary catalog route](../crates/tinkle-sdk/src/service_catalog.rs)
returns the typed response and its related entities. Dedicated command owners
can withhold bodies, sidecars and update lists as described below. With SQLite,
it can also [apply message disclosures and queue repairs](reconnect-sync.md#message-updates-and-repair)
before routing entries to the scoped call inbox and [hint reducer](../crates/tinkle-sdk/src/response_updates.rs).
Validated hints can request configuration, session, action, [dialog](chat-queries.md#connected-list-invalidation),
or tracked journal reads. Unknown oneofs and `ReconciliationRequired` request
broader tracked reads. Live text, media, and album replies have a separate
dialog hint path. Stored receipts and status reads do not replay those hints.

Read hints alone do not install bodies, erase files, settle payments or sends,
replay effects, or advance a cursor. Empty updates do not prove success, deletion, or
unchanged state. Check the actual owner for each dedicated or raw path. Test
live notifications and recipient replay separately from response handling.

Direct `Social/PublishDaily` and `Social/PublishPost` return only the required
positive IDs, including the Post ID exactly for a dual Daily. `SaveDailyAsPost`
returns the original Post ID, not a new grant. The other six Social edits
return no body. Direct publication and `Messages/SendReaction` calls neither
own nor settle a retained slot. The [publication](native-workflows.md#publication-submission) and
[reaction](native-workflows.md#foreground-mutations) workflows separately check
the frozen request and commit the slot before releasing positive sibling bodies.

#### Exact read acknowledgments

For `Messages/MarkHistoryRead`, `ReadThread`, `ReadMentions`, and `ReadReactions`,
[`mutation_response::validate`](../crates/tinkle-sdk/src/service_catalog/mutation_response.rs)
checks the wire before decoding. Field 1 (`success`) may be absent (false) or
appear once as a boolean varint, `0` or `1`. Field 2 carries repeated updates.
Duplicate success fields, even identical ones, wrong wire types, other boolean
values, and unknown receipt fields are invalid. A future, separately framed
change is not a receipt.

The scoped commands reserve repair for the exact target, optional thread root,
and read kind. A malformed reply can yield `Codec` while independently valid
withdrawals still apply. A matching readback cannot confirm an ambiguous
attempt. Even a positive acknowledgment does not advance the journal or
authorize an optimistic unread count.

`Channels/ReadChannelHistory` and `DeleteChannelHistory` also
check singular booleans. The [compatibility adapter](../crates/tinkle-sdk/src/service_catalog.rs)
for `DeleteChannelMessages` accepts a positive channel ID and 1–100 positive
message IDs, including duplicates. It requires `affected` and checks
`0 ≤ deleted_count ≤ number of distinct requested IDs`. An invalid receipt
returns `Codec`; only independently valid withdrawals from `updates` and
`affected.updates` can survive. A count identifies no removed messages.

#### Group and bot commands

[`CreateChat`, `AddChatParticipant`, and `StartBot`](../crates/tinkle-sdk/src/sending/direct/rooms.rs)
consume updates and omit user profiles from their public results. Read profiles
from the local directory. A missing invitee is not a participant, and an empty
missing list is not a current roster. A disclosed bot interaction is not
permission for the bot to send direct messages.

`EditChatTitle`, `UpdateChatDescription`, `RemoveChatParticipant`, `EditChatAdmin`,
`EditChatRestrictedScopes` and `SetHistoryTTL` return the original acknowledgment,
not a speculative projection of current state. A valid independent removal can
still invalidate local data when the acknowledgment fails. Changing a title or
description does not grant room or history access.

Use the [scoped writers](native-workflows.md#foreground-mutations) for retained
group creation and private bot interactions. Direct calls make one attempt.
Never repeat an uncertain effect with a different numeric key or changed input.

#### Scheduled jobs

`CancelScheduledMessages` makes one attempt for the selected positive IDs.
An album can expand in manifest order. A retained manifest constrains the
returned identities, not the job's current state. A missing job proves nothing:
after a lost or partial reply, explicitly call `GetScheduledMessages` for the
original IDs or signed keys, never both and never an empty list. Neither path
deletes accepted history, publishes a pending body or retries a submission.
See the [selector checks](../crates/tinkle-sdk/src/sending/direct/scheduled.rs).

#### Durable replies and recovery

The ten `durable-hints` routes are the five visual submissions and five
cancellations below. The status reads have no direct updates. `SendMessage`,
`SendMedia`, and `SendAlbum` use the separate live send path.

| Service | Visual submission | Cancellation | Status read | Original selector |
|---|---|---|---|---|
| Messages | `EditChatPhoto` | `CancelChatPhotoUpdate` | `GetChatPhotoUpdate` | Chat ID and positive operation ID |
| Channels | `EditPhoto` | `CancelPhotoUpdate` | `GetPhotoUpdate` | Channel ID and request UUID |
| Account | `SetProfilePhoto` | `CancelProfilePhotoUpdate` | `GetProfilePhotoUpdate` | Owner's request UUID |
| Stickers | `CreateStickerAsset`, `UpdateStickerAsset` | `CancelAssetChange` | `GetAssetChange` | Request UUID; no asset ID for create, exact asset ID for update |
| Messages | — | `CancelSend` | `GetSendStatus` | Target and signed key; first key for an album, with all members checked in original order |

The [visual writer](../crates/tinkle-sdk/src/actions/visual.rs) and
[FFI commands](../bindings/tinkle-sdk-ffi/src/photo_replacement/visual.rs) separate
local `sendingEnqueueVisualAction` from `sendingDispatchVisualAction`. First
dispatch requires the installed owner, matching prepared revision and entire
intent, and the original active connection. Only the stored bytes are submitted.
After dispatch, recover uncertainty by status, never by submitting again.

For a group, `operation_id` belongs to the actor across rooms. The
[chat photo writer](../crates/tinkle-sdk/src/actions/chat_photo.rs) checks the
original main and stores only the receipt. Direct attempts with an admitted
SQLite account cannot take a retained key or change the original request bytes.
The first dispatch holds a nonblocking file lock while awaiting the decision,
so a competing SQLite handle cannot settle another input before a refusal.
The lock uses a bounded set of files in the account preparation directory.
Contending keys can return a local conflict without an RPC. A binding conflict does not
authorize querying or canceling the winning job. Synchronous removal uses
`empty=true`, operation zero and no status; it does not cancel pending work.
On direct lookup an optional photo requires a matching current group read.
Replacement, removal or a withdrawn room leaves the status independent of
the photo. A later thumbnail can enrich the same main, but equal revisions
must agree. See [reopen and disclosure tests](../crates/tinkle-sdk/tests/domain_actions/chat_photo.rs).

[`run_action`](../crates/tinkle-sdk/src/actions.rs) checks the exact status,
selector, revision, transition, failure, retention, and disclosure. Chat and
channel `success` must agree with success of the status. Profile gallery
revisions must agree and cannot fall below the original expected revision.
Reselecting the current photo may keep the same revision. A disclosed asset update must
advance the expected version. A pending Cancel reply is invalid. Only canceled
status confirms cancellation; processing or success does not.

The five [direct cancellation methods](../crates/tinkle-sdk/src/action_api.rs)
make one attempt and return a checked, selector-bound status without sibling
updates. Even on success they cannot settle a retained job or publish sibling
bodies. Independent withdrawals and read hints can still reach the original
Active Returning cache.

In `run_action`, a changed hint during a query or cancellation permits one extra
Get within the original 30-second budget, never a second Cancel. The supervisor rotates one
eligible job per five-second attempt: dispatching, unconfirmed, pending, or
processing actions, excluding selector-only imports. Successful media and album
jobs qualify only for outstanding hydration. Prepared work is not auto-submitted.
See [live reply checks](sdk-coverage.md#durable-reply-evidence) for the distinction
between a committed job decision and delivery of sibling updates.

## Updating the inventory

After a pin change, review each method in the route manifest. Only `Unary`
generates named dispatch. Rebuild from the dependency's embedded descriptor,
then check the descriptor, audit, and adapters from the SDK root:

```sh
cargo run --locked -p tinkle-sdk-schema --example generate_methods -- --write
cargo test --locked -p tinkle-sdk-schema --test rpc_catalog --test auth_contract --test sync_conformance
python3 -B scripts/sdk-coverage.py
cargo test --locked -p tinkle-sdk --test service_catalog
cargo test --locked -p tinkle-sdk-ffi named_adapters_decode_before_admission
```

The generator refuses unreviewed or removed paths, duplicate assignments and
incorrect stream routing. The loopback test checks method
dispatch on an encrypted Returning connection, not acceptance of each payload
by a deployed backend. Rust adapter tests likewise do not run generated Swift.
