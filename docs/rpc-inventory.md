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
| Unary | 164 | 87 | Named, single-attempt Rust and UniFFI adapters for Returning sessions |
| Facade | 73 | 41 | Specialized service methods |
| Managed | 27 | 4 | Connection, enrollment, account, session, push, file, bot session, and restricted desktop workflows |
| Durable | 18 | 13 | Submission, status, and cancellation workflows |
| Unavailable | 3 | 0 | `SignInBot`, `GetUpdateState`, and `ListUpdates` have no production dispatch |
| **Total** | **285** | **145** | |

The 186-route mobile compatibility catalog is a separate allowlist. Neither its
size nor the Rust route count measures application coverage. Use the [source
audit](sdk-coverage.md) to distinguish focused fixtures, dispatch checks, and
open work. The audit does not run tests or qualify a platform.

For example, `client.calls().start_call(request)` takes `StartCallRequest` and
returns `StartCallResponse`; `TinkleClient.calls_start_call` takes and returns
the corresponding serialized protobufs. Use the same schema revision on both
sides. The unary adapters bound input to 256 KiB, invoke the named core method
once, and do not cache private responses. Service-side validation, role checks
and idempotency rules still apply. Dropping the future or losing the reply is
not proof that a mutation did not take effect. The billing methods do not
launch store UI, and the calling methods do not implement media capture or ICE.

## Client workflows

### Bot settings and sessions

The mobile compatibility catalog includes 14 `BotsService` methods for settings
and consent. Bot conversations use ordinary chat. The server decides ownership
and consent.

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

Only [`start_committed_sync`](../crates/tinkle-sdk/src/cloud.rs), compiled with
`#[cfg(test)]`, selects this supervisor mode. `start_foreground_sync()` selects
the ordinary scan. Both public raw paths reject `UpdatesService`. No mobile
adapter enables recipient catch-up. It does not replace authoritative reads,
keyed command recovery, or negotiated incoming DM recovery. The latter has a
separate stream and checkpoint. This SDK does not negotiate that stream.

| Internal method | Trigger and verification |
|---|---|
| `GetUpdateState` | `src/updates.rs::begin_updates` on an ACTIVE Returning owner without a durable position. `src/cloud_bootstrap.rs` checks cut-before-discovery and restart during unfinished history. |
| `ListUpdates` | `src/updates.rs::update_step` after the initial build, on partial continuation and subsequent polls. The encrypted fixture exercises empty partial, complete, reset, caught-up, overlap, no subscriber, late attachment, failed targets, mixed-page quarantine and an in-flight wipe. |

The initial view covers disclosed dialogs and history. Each installation keeps
its own progress. SQLite stores the opaque starting position (cut) with the
pending build, including on reset. Only a fresh unfiltered scan and explicit
history and journal boundaries can release that work.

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

Requests select 32 updates with a five-second RPC budget. The client limits
replies to 2 MiB and checkpoints to 16 KiB. Empty partial pages continue; at
most four pages run back-to-back within a pass before a five-second pause.
Only a partial result continues the same round, using the returned checkpoint.

Once a checkpoint is usable, failed target reads do not prevent polling. The
worker merges pending refresh requests across pages (100 distinct targets plus
32 reserved for a page restoring access). Overflow, malformed data, and unknown
or unsupported changes block the **whole** page and retain the checkpoint for
retry. Never take a fresh baseline to bypass a blocked page.

Before applying a decoded batch, the worker separately quarantines every valid
`ConversationAccessChanged` target, including alongside unsupported changes.
This evicts cached conversation disclosures and references, invalidates held
proofs and prevents ordinary writes from restoring access. It does not advance
the checkpoint. Quarantine survives reconnect, reopen and reset. On a supported
page the worker requests a fresh history head for each affected conversation.
Empty, mismatched, expired or stale evidence cannot restore access. A disclosed
head and the pending target rescan commit with the checkpoint; replayed bodies
for that target are discarded. This proves only the fresh disclosure, not access
to older bodies, membership or files. Empty or denied targets can still stall
the round. A withdrawal during recovery invalidates that recovery attempt.

For immediate text and non-file media, `MessageAccepted` matches the retained
request by owner, trust, incarnation, target and signed key. Settlement commits
with the checkpoint without replaying the command or replacing a newer body.
Conflicting identities block the page. This receipt path does not cover
scheduled sends, file-backed operations or albums.

[`Page::project`](../crates/tinkle-sdk/src/updates.rs) matches all 78 pinned
`Update.change` variants. The audit classifies five as projections, 14 as
rereads, one as settlement, and one as quarantine. The remaining 55 unsupported
variants and two ephemeral cases (`TypingChanged` and `RoomOnlineCountChanged`)
reject the page. A supported branch can still reject an invalid or unsupported
selector.

Message bodies, edits, polls, and reactions follow freshness and terminal-removal rules.
Dialog, draft and dialog-wide read/count changes request authoritative reads;
only a rechecked `DialogRemoved` can hide membership. History and message hints
retain target reads even for an unlisted target. Session, configuration, send
status, and reconciliation hints go to their respective readers. Requesting a
reread does not establish a keyed outcome or another domain's freshness.
No effect, credential or raw update batch is replayed to subscribers.

Thread changes and thread read hints request a bounded current thread page and
explicit root and reply bodies. Scoped counts and watermarks commit separately
from dialog state. A missing root withholds disclosures without a tombstone or
checkpoint advance. Threads overlapping same-target quarantine block the page.

`RecentReactionsChanged` is implemented in test-only replay. Multiple hints on
one page trigger one `GetRecentReactions` reread. The ordered replacement and
checkpoint commit together or roll back together. Non-test projection rejects
this hint. Separately, Rust and UniFFI `load_recent_reactions(owner)` return
the ACTIVE owner's choices, most recent first, without writing the collection
or advancing replay. The owner assertion stays local. A custom emoji version
does not grant file access. This is distinct from `MessageReactionsChanged`.

Thread-specific unread hints and scoped pin changes block progress rather
than being treated as filtered updates. The experiment does not establish
media revocation or deployment support. `CaughtUp` in this mode
describes the scan and last finished recipient round only. Classic callers
retain their existing scan status and pull-driven dialog behavior.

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

Of the 145 update-bearing responses, 128 use typed hints on the reviewed
route, one uses the desktop End call inbox, three use live send hints, and
13 have no reviewed general handling. The other 140 RPCs lack the direct
field. `ListUpdates` carries a nested `UpdateBatch`, so it is not one of the
145. See [response evidence](sdk-coverage.md#response-updates) for overlapping
adapter sites and the descriptor check.

On a current Returning connection, [`service_catalog::invoke`](../crates/tinkle-sdk/src/service_catalog.rs)
returns the typed response and related users and chats unchanged. It passes
entries to the scoped call inbox and [hint reducer](../crates/tinkle-sdk/src/response_updates.rs).
Validated hints can request configuration, session, action, [dialog](app-views.md#connected-list-invalidation),
or tracked journal reads. Unknown oneofs and `ReconciliationRequired` request
broader tracked reads. Live text, media, and album replies have a separate
dialog hint path. Stored receipts and status reads do not replay those hints.

Hints do not install bodies, erase files, settle payments or sends, replay
effects, or advance a cursor. Empty updates do not prove success, deletion, or
unchanged state. Check the actual owner for each dedicated or raw path. Test
live notifications and recipient replay separately from response handling.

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
