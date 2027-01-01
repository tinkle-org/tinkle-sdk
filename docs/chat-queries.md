# Chat queries and subscriptions

Rust `Client` and UniFFI `TinkleClient` read chat lists, history, and replies
from SQLite. The [session supervisor](reconnect-sync.md#session-owned-chat-synchronization)
fetches and repairs data independently. Neither selecting a chat nor reading it
marks messages as read.

| To read | Use | Network access |
| --- | --- | --- |
| Chat and thread summaries, pages, searches, or exact messages | [SQLite-only queries](#sqlite-only-queries) | None |
| Committed chat lists and history | [Scoped snapshots](#scoped-chat-references) or [smaller one-shot queries](#one-shot-local-queries) | None |
| Changes to the local cache | [Revision subscription](#local-revision-subscription), then repeat the local query | None |
| Typing, recording, uploads, or a room's online count | [Live activity and online counts](#live-activity-and-online-counts) | Requires an active connection; observing does not fetch |
| Analytics for a room, room message, poll, Daily or Post | [Pull-only reports](#pull-only-reports) | Local observation never fetches. Request and Resume require a connection. |

For read markers, edits, pins, [channel history](#channel-history-commands),
deletion, reactions, and polls, see
[Rust message queries and commands](#rust-message-queries-and-commands).

## Pull-only reports

Use [`ReportQuery`](../crates/tinkle-sdk/src/chats/analytics.rs) with 1–90 whole
UTC days, expressed as inclusive start and exclusive end in Unix seconds.
For a message or poll, supply the containing room ID and kind and the message
ID, not a poll ID. The service checks current membership, visibility and
entitlement on every request. `request_analytics_access` discovers eligible
metrics; an empty set discloses nothing about existence. Both
`request_analytics_summary` and `request_analytics_series` recheck access.
They never imply a request for another metric's chart.

Read `local_analytics(owner, query, None)` for the initial observation. A
missing access result means unknown. Repeat with `Some(revision)` to wait for
change, expiry or withdrawal without polling. Each waiter can be dropped independently. A
queued populated result must still pass `analytics_current` at delivery.
On failure discard the display. The query does not start a connection, move
a checkpoint, or authorize another request.

One selection per admitted connection is held in memory against its SQLite
owner, cache incarnation and chat revision. A new request replaces the old
selection. Final results expire within one minute; access changes, source
updates, reset or replacement can retire them earlier. No report or grant
survives reconnect or process restart. There is no durable permission lease,
so offline reads cannot establish visibility. No schema migration or journal
replay is involved.

`None` in a returned count means withheld, not zero. Use actual coverage,
generation time and source watermark separately. A pending chart contains
no measurements. Only `resume_analytics_series` with the same query and metric
can consume its continuation after the minimum delay and before expiry.
The opaque token stays in Rust. Pending has no watermark: Rust rejects a
final watermark after initial deferral, while exact cutoff preservation and
subject binding depend on the issuer. A cancelled request is not replayed.

## Scoped chat references

The [Rust client](../crates/tinkle-sdk/src/chats/chat.rs) and
[UniFFI `TinkleClient`](../bindings/tinkle-sdk-ffi/src/chats.rs) derive the
owner from the admitted Returning enrollment. A `Chat` holds an account scope
and a conversation identity, not a socket or a content grant. Creating it does
not dial, track a target, or subscribe.

```rust
let list = client.local_chats(20).await?;
let chat = client.chat(tinkle_sdk::ChatId::Room(7))?;
let history = chat.local_messages(50).await?;
```

Use `ChatId::User(id)` for the other user in a direct chat and `ChatId::Room(id)`
for a group, channel, or broadcast. IDs must be positive `i64` values. Discard references
after close or account replacement, even if the same user returns. A chat or
thread reference cannot follow a new admission.

| Operation | Result |
| --- | --- |
| `client.local_chats(limit)` | `ChatListSnapshot`: `ChatListItem` records in local list order, each with an optional `ChatMessage` preview matching the exact head. Use a limit of 1–100. |
| `chat.local_messages(limit)` | `ChatHistorySnapshot`: `ChatMessage` records from the newest cached candidates for that chat, in ascending acceptance order. Use a limit of 1–200. |
| `chat.thread(root_id)` | `MessageThread` for a positive root ID within this chat. Selection does not load or prove visibility of the root. |
| `thread.local_messages(cursor, limit)` | `LocalThreadPage` with an optional root, summary, and replies. Start with `None` and request 1–100 candidates. |

The first two operations use the same [snapshot implementation](../crates/tinkle-sdk/src/chats/snapshots.rs)
as the [explicit-owner snapshots](#local-revision-subscription). Each requires SQLite, works without a live
connection, and returns its own revision. Two successive calls need not observe
the same commit. Replace each window, including its separately bounded outbox,
even when empty. The list covers the owner's outbox for this deployment; history
filters it to the selected chat. Summaries do not authorize retries.

For account-wide discovery, enable [foreground sync](reconnect-sync.md#foreground-scan)
with `client.start_foreground_sync().await?`. Use `cloud_sync_status()` to
check progress. A local cursor describes the cache, not the supervisor's
position in a server scan.

## SQLite-only queries

These reads require SQLite and a matching Returning owner and cache principal,
but no live connection. Even on a connected client, a miss never triggers an RPC,
target tracking, synchronization, or a read acknowledgment. Each result carries
one local `revision`. Rust [rechecks admission and cache identity](../crates/tinkle-sdk/src/chats/snapshots.rs)
before delivery; scope loss is an error, not an empty result.

Rust exposes the page and search types in [`tinkle_sdk::chats`](../crates/tinkle-sdk/src/chats.rs).
The [typed UniFFI exports](native-chat-reads.md#typed-local-reads) use `TinkleClient`
for Rust `Client` and the same `Chat` and `MessageThread` receivers. Start each
traversal with `cursor = None`.

### Private billing history

`client.local_billing_summary().await?` reads the protected account's
[LAB display](../crates/tinkle-sdk-storage/src/billing_summary.rs). It never
requests a list, starts a purchase or restores a transaction. Without the
original session's authorization the list and offer are unavailable. Treat
`payments` and `coverage` independently: `None` means unknown, not an empty
ledger or an expired subscription. Only a complete authorized traversal
can produce an empty list. A refund does not rewrite the settlement.

Subscribe to [chat revisions](#local-revision-subscription) and replace the
display on each change. An expired offer can disappear while authorized
history remains readable. Neither history, an unresolved checkout nor a
positive eligibility observation is a checkout permit or proof of ownership.
An explicit purchase needs a new server decision.

### Boost policy

`client.local_boost_policy().await?` returns the local chat revision and
`extra_shared_pins`. `None` means no confirmed policy is available. A value
of 1–5 is the last recorded non-stacking allowance, not the room's effective
limit, the caller's eligibility or permission to pin.

The [foreground worker](../crates/tinkle-sdk/src/cloud_config.rs) requests
the allowance once after committing a configuration pair. Replacing that pair
withdraws the previous allowance. Both withdrawal and publication wake
[chat observers](#local-revision-subscription) without invalidating dialog
hydration or paging. Neither a miss nor subscription attachment requests it.

### Owner boost inventory

`client.local_boost_inventory().await?` returns a chat revision and a
`BoostInventoryState`. `Unknown` includes missing, withdrawn and expired
snapshots. Only a confirmed no-slot response means `Ineligible`. `Available`
and `Assigned` carry the exclusive Unix deadline in seconds. An assignment
also identifies a group or channel, without granting access to that room.

Use the confirmed `owner_revision` for an explicit assignment, not the chat
revision. The [foreground reader](../crates/tinkle-sdk/src/boost_inventory.rs)
does not retry commands. Matching inventory cannot settle an uncertain write.
Offline reads and pending chat revision subscriptions retire expired slots
locally, without asking the network for a replacement.

`client.local_boost_change().await?` returns the unresolved `BoostChange`,
if any, with the local observation revision. Its `destination` is a group,
a channel or `None` for release. Neither a pending change nor a successful
command replaces an authorized inventory read. For an [explicit retry](native-workflows.md#boost-assignment),
pass the original `owner_revision` and `destination` to `submit_boost_assignment`
with `retry` set to `true`.

### Room boost status

Use `chat.local_boost_status(channel).await?` on a room chat. Pass `false`
for a group and `true` for a channel or broadcast. A direct chat is invalid.
Compare `revision` with the chat observation, not with `room_revision`.
The latter identifies one room's aggregate. `active_boost_count` can be zero.
When the aggregate is unknown, all three room fields, including
`shared_pin_limit`, are absent.

The [room reader](../crates/tinkle-sdk/src/chats/boost_status.rs) uses the
dialog and cached chat kind to select candidates. Only `GetBoostStatus` can
authorize a display result. The local display window lasts at most 60 seconds
on the original socket and stream. It ends sooner on withdrawal or reset.
Offline reopening requires another authorized lookup by the supervisor.
Neither the total nor the limit authorizes contributor reads or pin changes.

### Boost contributors

Use `chat.local_boost_contributors(channel)` to read one committed page
and the last exact lookup. A missing `page_basis` means no page, even when
an exact lookup is available. A present basis and no IDs means a confirmed
empty page. A missing `boosting` means unknown, never false.

Only an explicit [management request](../crates/tinkle-sdk/src/chats/boost_status/contributors.rs)
can populate this window. Call `request_boost_contributors(channel, None)`
to start. When `has_more` is true, pass the displayed `page_basis` to advance.
Rust binds the continuation to the actor, room, revision and page size of 25.
Each page replaces its predecessor. Restart explicitly after a stale page.
Use `request_boost_lookup(channel, user_id)` for one account, not a search
through pages. A newer room revision retires older contributor results.

Management access is separate from membership and slot ownership. The
window lasts at most 60 seconds on the same socket. A denial withdraws both
identities and continuation, not the independently authorized aggregate.
Reopening offline cannot restore this disclosure.

### Chat list and summary

| [List operation](../crates/tinkle-sdk/src/chats/list.rs) | `LocalChatPage.chats` |
| --- | --- |
| `client.local_chat_page(space_id, cursor, limit)` | `ChatListItem` records in local list order (limit 1–100). `None` selects all spaces, `Some(0)` the default space, and a positive ID one space. Negative IDs are invalid. |
| `client.search_local_chats(query, space_id, cursor, limit)` | Same spaces, order, and limits. Matches a literal case-insensitive substring of a disclosed room title or non-deleted peer's name or username. The query must be nonblank and at most 512 UTF-8 bytes. A call examines at most 512 candidates. |
| `chat.local_summary()` | Zero or one membership for this exact chat. A preview must match the visible head; an older cached message cannot substitute. |

### Messages and search

| [Message operation](../crates/tinkle-sdk/src/chats/messages.rs) | Result |
| --- | --- |
| `chat.local_message_page(cursor, limit)` | `LocalMessagePage.messages` in ascending conversation acceptance order. Start with the newest 1–200 candidates. Pass either `older` or `newer` as the next cursor. |
| `chat.local_message(id)` | `LocalMessageLookup` with one slot for a positive message ID. |
| `chat.local_messages_by_id(ids)` | `LocalMessageLookup.messages` has one optional `ChatMessage` per requested ID, preserving order and duplicates. Supply 1–100 positive IDs. `None` does not distinguish absence from withholding. |
| `client.search_local_messages(query, cursor, limit)` | `LocalMessagePage` of matches (limit 1–100) from a scan of at most 128 candidates. Results group by chat key, newest first within each chat, with no global time ranking. Continue only with `older`. |

`LocalMessageSearch.text` matches a literal substring of disclosed message text
after Unicode lowercasing. It accepts up to 1,024 UTF-8 bytes; the empty string
removes the text constraint. Optional filters combine: `chat` (`ChatId`),
positive `sender_id`, `kind` (`ChatMessageKind`), and inclusive `min_date` and
`max_date` instants in Unix seconds. The minimum cannot exceed the maximum.
A positive `root_id` requires `chat` and selects verified replies, not the root.

### Thread summary and replies

Both [thread queries](../crates/tinkle-sdk/src/chats/threads.rs) return a
`LocalThreadPage` for the selected `root_id`. `thread.local_summary()` reads
the optional `root` and summary without paging replies. `thread.local_messages(cursor, limit)`
also selects 1–100 reply candidates in descending acceptance order. Continue
with `older` on the same chat and root.

If the root is missing or not visible as a root, the page withholds the summary,
replies, and continuation. Reply membership requires both the indexed role and
the winning body's thread header. `total_count`, `read_inbox_max_id`, and
`read_outbox_max_id` are optional thread data. A positive marker must name a
visible reply, even outside the page; an unverifiable marker or inconsistent
count suppresses the summary. Absence is distinct from zero. These queries do
not run [supervisor thread recovery](rpc-inventory.md#resumable-thread-recovery-test-only).

### Coverage and continuations

**Use the continuation to decide whether to keep paging.** List pages use
`next`; message and thread pages use the boundaries above. A bounded scan can
advance past withheld or nonmatching candidates, so even an empty page can
have a continuation. No continuation means the local traversal ended in that
direction, not that all server data is cached.

`LocalCoverage` describes the underlying records at that revision, not the
number of matches, current server freshness, or `cloud_sync_status()`. Exact
message lookups carry neither coverage nor cursors.

| Scope | Coverage evidence |
| --- | --- |
| Chat list, filtered list, chat search, and chat summary | `Complete` requires an exhausted [unfiltered foreground scan](../crates/tinkle-sdk-storage/src/cloud.rs) for the owner and source whose target and space pairs exactly match visible membership. An incomplete scan or visible heads without proof give `Partial`; no evidence gives `Unknown`. |
| History and single-chat search without a root | A [verified prefix from the history head](../crates/tinkle-sdk-storage/src/timeline.rs) gives `Partial`, or `Complete` if verified through the terminal page. Cached bodies alone give `Unknown`. |
| Global message search | Always `Unknown`. |
| Thread pages, summary, and root-filtered search | `Unknown` without a verified visible root; otherwise `Partial`. Neither conversation coverage, matching counts, nor reply exhaustion proves thread completeness. |

[Local cursors](../crates/tinkle-sdk/src/chats/pagination.rs) are opaque strings
held by the issuing client for up to five minutes, with room for 128 tokens
across queries. Issuing another can evict the oldest. Pass a token unchanged
to the same operation under the same admission, database, principal, cache
incarnation, and revisions. Keep the chat, root, space, and search predicates
unchanged where applicable; the page size may change.

Expired, evicted, foreign, or stale tokens return a [scope error](../crates/tinkle-sdk/src/cache_read.rs)
rather than silently starting over. Restart with `None` under the current scope.
Never persist a token across client recreation or use it as a server cursor,
message ID, or checkpoint.

## Rust message queries and commands

Use the [scoped references](#scoped-chat-references) above. The `local_*`
methods below read committed SQLite state, even offline. A miss does not start
a fetch. Commands require the current Returning connection and matching account
and cache scope. Use positive message IDs unless a selection explicitly allows zero.

Import the chat types from [`tinkle_sdk::chats`](../crates/tinkle-sdk/src/chats.rs)
and `RecentReaction` from [`tinkle_sdk::recent_reactions`](../crates/tinkle-sdk/src/recent_reactions.rs).
The [crate root](../crates/tinkle-sdk/src/lib.rs) exports `TinkleError` for
queries, acknowledgments, edits, selected deletions, pins, and channel commands.
[Retained history deletion](#retained-history-deletion) (including its local
lookup) and reaction and poll commands use `SendError`.

**An error after dispatch does not prove that the server made no change.**
Cancellation, a lost reply, a failed local commit, or a scope change can prevent
confirmation. Background repair reads state; it does not repeat these commands.
Recheck committed state after a [revision notification](#local-revision-subscription)
rather than retrying automatically.

### Read state and acknowledgments

Both `Chat` and `MessageThread` expose the same [read methods](../crates/tinkle-sdk/src/chats/unread.rs).
The receiver selects the chat or just the thread. For example, neither call
below acknowledges a mention:

```rust
let state = thread.local_read_state().await?;
let page = thread.local_unread_mentions(None, 25).await?;
```

`LocalReadState` reports optional `read_inbox_max_id` and `read_outbox_max_id`.
The outgoing watermark applies only to direct conversations. Its absence on
a room does not mark a fresh room snapshot as pending or imply a zero watermark.
Zero is a known empty marker. To locate a marker in history, compare its
`read_inbox_accept_seq` or `read_outbox_accept_seq` with `ChatMessage.accept_seq`
in the same conversation. Never compare IDs to determine order.
A chat marker can lack a local position; a thread withholds unverifiable markers.
Missing counts are unknown, not zero. A thread's reply count is not an
`unread_count`; `unread_mention_count` and `unread_reaction_count` can come
from committed membership lists.

`local_unread_mentions(cursor, limit)` and `local_unread_reactions(cursor, limit)`
return a `LocalUnreadPage` with `messages` in descending acceptance order.
Request 1–100 candidates, starting with `None`, and follow `older` for the
same receiver and list. Without a committed list or a required visible root,
coverage is `Unknown`. A verified list supplies `Complete` and `total_count`;
if a selected body is withheld, the page reports `Partial` and omits the count.

[Session repair](../crates/tinkle-sdk/src/updates/unread.rs) requests 32 at a
time, with limits of 8,192 members and 32 MiB across list and exact-message
responses. It rejects inconsistent or incomplete lists rather than publishing
a prefix. A positive count alone does not establish which messages belong.

| Explicit command | Scope |
| --- | --- |
| `read_through(message_id)` | Through a positive, locally visible message (`MarkHistoryRead`) or a verified reply, not the root (`ReadThread`). |
| `acknowledge_mentions()` | Mentions only (`ReadMentions`). |
| `acknowledge_reactions()` | Reactions only (`ReadReactions`). |

All three reject self-targets and require a visible root for thread commands.
`Ok(true)` confirms acceptance and `Ok(false)` means rejection. An `Err` can
also mean the SDK failed to schedule the follow-up read after dispatch.
Failure to reserve that read before dispatch blocks the command. No receipt
advances a local marker or zeros a count by itself.
See the [acknowledgment and offline paging tests](../crates/tinkle-sdk/src/updates/unread_tests.rs).

### Delivered messages and pins

These [commands](../crates/tinkle-sdk/src/chats/mutations.rs) take an optional
`tinkle_sdk::CancelToken` as `cancel` and return errors as `TinkleError`.
`chat.local_message_pins(id)` reads `Option<MessagePins>` without fetching.
No visible body gives `None`; on a visible body, `shared` and `personal` are
independent, and `personal: None` means unreported.

| Operation | Effect and receipt |
| --- | --- |
| `chat.edit_message(message_id, patch, cancel)` | `MessageEdit` changes text or caption, `suppress_link_preview`, or both. Returns the positive body revision, not a conditional-write token. |
| `chat.edit_message_content(message_id, patch, cancel)` | `MessageContentEdit` also supports entities and a replacement attachment. Returns the body revision. |
| `chat.delete_messages(message_ids, mode, cancel)` | Supply 1–100 distinct positive IDs. `RemovalMode::ForMe` requests personal removal. `RemovalMode::RevokeOwn` requests revocation of the sender's own messages; incoming messages remain personal removals. Returns the number newly removed for the caller. |
| `chat.set_message_pin(message_id, scope, pinned, silent, cancel)` | Set or clear `MessagePinScope::Personal` or `MessagePinScope::Shared`. Only shared changes forward `silent`. A negative receipt is an error. |
| `chat.clear_shared_pins(cancel)` or `thread.clear_shared_pins(cancel)` | Clear shared pins in the chat or the selected thread and return the unpinned count. |

Both edits require a visible cached message and at least one supplied field. Omit
`text` to preserve text and entities; supplying text replaces **both**, even
with an empty entity list. Use `Some(String::new())` to clear a caption.
Supply at most 65,536 UTF-8 bytes and 100 [entities](../crates/tinkle-sdk/src/chats/mutations/content.rs).
`MessageEntity.offset_utf16` and `length_utf16` must delimit whole Unicode
scalars with positive length. Crossing spans are invalid, as is any overlap
with `MessageEntityKind::Code` or `Pre`. A `CustomEmoji` entity requires a
positive `asset_id` and `version`, and its `fallback` must match the span.

`replacement_attachment_key` identifies a [completed preparation](../crates/tinkle-sdk/src/sending/retained_edit.rs)
for this account and source, not a path or file ID. The SDK checks uploader
access and the reported file digests, including any thumbnail, before sending
the edit. An unavailable preparation fails the edit without resuming uploads.
Omitting the key leaves the attachment alone.

Failure to reserve repair blocks dispatch. Cancelling or dropping a command
after dispatch does not undo it. A missing or mismatched edit body, a deletion
count outside `0..=message_ids.len()`, or a negative unpin count is an error.
Counts alone never identify rows to remove or unpin.

Even when a receipt is invalid, independent removal or
access-withdrawal updates can still apply. See the [command tests](../crates/tinkle-sdk/src/chats/mutations/tests.rs)
and [content, cancellation, and invalid receipt tests](../crates/tinkle-sdk/src/chats/mutations/content_tests.rs).

### Channel history commands

Use these [channel commands](../crates/tinkle-sdk/src/chats/mutations/channel.rs)
on a `Chat` selected with `ChatId::Room`. Rust checks the matching SQLite room
record for `Channel` or `Broadcast`, a valid conversation stream, and the
original Active Returning connection. A room ID alone is insufficient. A DM,
group, missing room, or unknown kind fails before dispatch.

| Rust operation | Selection and receipt |
| --- | --- |
| `chat.read_channel_through(message_id)` | Acknowledge through a positive, locally visible message. Returns the server's `success` boolean, including `false`. Browsing does not acknowledge. |
| `chat.delete_channel_messages(message_ids, cancel)` | Supply 1–100 distinct positive IDs. The bodies need not be cached. Returns the number newly removed for the caller (`u32`), not which IDs succeeded. A missing `affected` record or a count outside `0..=message_ids.len()` is an error. |
| `chat.clear_channel_history(max_id, scope, cancel)` | Clear through a positive, locally visible message. `ChannelHistoryScope::ForMe` sends `for_everyone = false`; `ForEveryone` sends `true` and requires server authorization. Returns `success`, including `false`, without switching scope. |

Both deletions accept `Option<CancelToken>`. A receipt alone neither advances a
cached marker nor removes messages. Independent removals and access withdrawals
can still apply from `updates` or `affected.updates` even if the receipt is
invalid. Cancellation after dispatch does not undo a change.

Before dispatch, Rust [reserves repair reads in SQLite](../crates/tinkle-sdk-storage/src/updates/channel.rs)
for the owner, deployment, and room. A failed reservation blocks dispatch.
Read-through and selected deletion recheck the specified IDs. Clearing rechecks
cached messages through the anchor's **acceptance sequence**, not through a
numeric ID range. Zero does not mean “all.”

The [session supervisor](../crates/tinkle-sdk/src/updates/channel.rs) requests
up to 100 IDs per `Channels/GetChannelMessages` call. With file-backed SQLite,
unfinished reads can resume after restart, even after a lost reply. Rust does
not retain the deletion scope or replay the command. Omission or denial can
withdraw a cached copy without permanently deleting the identity; a newer
body revision than the one selected survives omission. After a
[revision change](#local-revision-subscription), reread `chat.local_read_state()`
or `chat.local_messages_by_id(ids)`. Neither starts repair.

### Retained history deletion

Each [history deletion](../crates/tinkle-sdk/src/chats/history_deletion.rs)
command sends **at most one** `DeleteHistory` request. Starting requires
file-backed SQLite. `chat.start_history_deletion(selection)` retains the exact
`HistoryDeletionSelection` and a new `operation_id` before dispatch. A concurrent
step can return `SendError::Busy`. Once the call ends, starting again while
pending returns `SendError::Conflict`, even for the same selection.

| Field | Type | Required | Description |
| --- | --- | --- | --- |
| `max_id` | `i64` | Yes | Inclusive message reference. Zero selects through the original acceptance horizon. Negative values are invalid. |
| `revoke` | `Option<bool>` | No | `Some(true)` requests revocation only for the caller's own messages. Omission and `Some(false)` are distinct retained selections. |
| `min_date`, `max_date` | `Option<i32>` each | No | Inclusive, nonnegative Unix seconds on the original message date. The minimum cannot exceed the maximum. |

After an interruption or restart, call `chat.local_history_deletion()` even
if offline. `Ok(None)` means no retained operation in this scope. SQLite keeps
one `HistoryDeletion` per account, source, and chat, including the terminal
receipt until a new start replaces it or the principal's cache is cleared.

Start and resume return `Result<HistoryDeletion, SendError>`. Inspect `state`
even on `Ok`. The cumulative `processed_count: Option<u64>` includes already
absent messages; `None` means no confirmed count, **not** that nothing happened.
The SDK records progress and schedules a history recheck in one transaction.
Neither a count nor completion identifies deleted IDs or clears cached history
by itself.

| `HistoryDeletionState` | What to do |
| --- | --- |
| `Pending` | To continue, call `chat.resume_history_deletion(operation_id)` with the retained ID. The SDK reuses the original selection. Progress may stay unchanged. |
| `Completed` | Stop. Only an explicit successful completion confirms this state. |
| `Rejected` | Stop. A matching initial reply with `success = false` returns this state without a count. |

On the **first attempt**, a definitive `InvalidArgument`, `PermissionDenied`,
`FailedPrecondition`, `NotFound`, `AlreadyExists`, or `OutOfRange` RPC refusal
records `Rejected` but returns `SendError::Rpc`. An ambiguous outcome does not
establish rejection. Reread the retained record before continuing.

A refused **resume** preserves the pending selection and any confirmed count,
even if the first reply was lost. It does not establish operation expiry.
An RPC refusal returns `SendError::Rpc`;
`success = false` on resume returns `SendError::Conflict`. A mismatched reply
ID, missing completion flag on success, or decreasing count also conflicts.

Pass the stored `operation_id` unchanged. An invalid selection or malformed
ID gives `InvalidRequest`; no record gives `NotFound`; a different valid ID
or terminal record gives `Conflict`. See the [restart and refusal tests](../crates/tinkle-sdk/tests/support/history_deletion.rs)
and [retention, wipe, and rollback tests](../crates/tinkle-sdk-storage/src/community/history_deletion/tests.rs).

### Reactions and polls

These [local queries](../crates/tinkle-sdk/src/chats/engagement.rs) return a
revision and an optional disclosure. `None` is not an empty collection, zero
votes, or a negative choice.

| Query | Disclosure |
| --- | --- |
| `client.local_recent_reactions()` | `LocalRecentReactions.choices`: the owner's ordered private collection, up to 32 choices. |
| `chat.local_reactions(message_id)` | `LocalReactions.results`: `ReactionSummary` entries with `choice`, `count`, and the owner's `chosen` flag. |
| `chat.local_poll(message_id)` | `LocalPoll.poll`: a `ChatPoll` with 2–10 options. `total_voters` and each option's `voters`, `chosen`, and `correct` are optional. Quiz correctness can appear only after voting or closure. |

The following commands require a visible cached message and return
`Result<(), SendError>`. A missing subject gives `NotFound`. A missing,
stale, or contradictory response body gives `Conflict`. The returned body
must match the requested change and become the committed version.

- `chat.replace_reactions(message_id, choices, animate, save_to_recents)`
  replaces the caller's entire set with up to eight distinct `RecentReaction` values.
  Use `Plain { emoticon }` or `Custom { custom_emoji_id, asset_version, emoticon }`.
  Each emoticon takes 1–64 UTF-8 bytes. Custom identity uses the exact positive
  ID and version. Clear with an empty vector and both flags `false`.
- `chat.vote_poll(message_id, handles)` replaces the vote on an open poll.
  Pass distinct `PollOption.handle` strings from this message, not indices.
  Multiple selections require `multiple_choice`. An empty vector retracts a
  non-quiz vote. A quiz requires one choice and rejects a repeat vote when
  the cached results show a prior choice.
- `chat.close_poll(message_id)` requires an open poll sent by the caller.
  `can_close` reflects that local check, not a server authorization guarantee.

Reaction replacement requires file-backed SQLite. The SDK retains the request
until it commits the matching message and retires the operation ID together.
While retained, only an [exact retry](../crates/tinkle-sdk/src/community/engagement.rs)
reuses that ID; changing order, choices, or flags conflicts. Saving requests
a refresh of recents, not an immediate local insertion.

Votes and closure have no such retained retry. Poll handles share the
[local cursor lifetime and capacity](#coverage-and-continuations). A stale,
foreign, or duplicate option makes a vote fail with `InvalidRequest`;
reread the poll after invalidation.

[Session refresh](../crates/tinkle-sdk/src/updates/engagement.rs)
can fill missing poll results or refresh recents without a viewer. See the
[reaction retry and voting tests](../crates/tinkle-sdk/src/updates/engagement_tests.rs)
and [refresh tests](../crates/tinkle-sdk/src/updates/engagement_refresh_tests.rs).

### Reactor and voter pages

Both [participant queries](../crates/tinkle-sdk/src/chats/participants.rs)
page through cached disclosures in server order. Request 1–100 rows, start
with `cursor = None`, and pass `older` back with the same message and filter.
A new message body revision invalidates the prior participant list. Restart
with `None` if the [local cursor](#coverage-and-continuations) is stale.

| Query | Rows and optional filter |
| --- | --- |
| `chat.local_reactors(message_id, reaction, cursor, limit)` | `LocalReactorPage.reactors` contains `Reactor { peer_id, reaction }` entries. One peer can have several choices. Pass `None` or an exact `RecentReaction`. |
| `chat.local_poll_voters(message_id, option, cursor, limit)` | `LocalVoterPage.voters` contains distinct user IDs for a public-voter poll. Pass `None` or a current option handle. Without a visible public-voter poll, an unfiltered lookup gives `Unknown`; supplying an option fails. |

`coverage` and `total_count` describe the filtered list, not the window.
`Complete` means the cached matches account for the known total. Only
`Complete` with `Some(0)` establishes an empty list. `Unknown` means there
are neither rows nor a known total. **`Partial` can have `older = None`**:
the local prefix ends there, even if more participants exist.

[Session repair](../crates/tinkle-sdk/src/updates/participants.rs) requests up
to four pages of 100 per unfiltered list (400 rows maximum), with a 2 MiB row
budget. It can keep a valid prefix at the page limit. A failed scan, repeated
offset, or changing total cannot publish a new prefix. A denial can withdraw
the previous list.

Local paging never follows a server offset. See the
[prefix, filter, and denial tests](../crates/tinkle-sdk/src/updates/participants_tests.rs).

## Live activity and online counts

The [activity methods](../crates/tinkle-sdk/src/chats/activity.rs) require
an Active Returning connection, its original owner and SQLite cache incarnation,
and a valid conversation stream. A chat and each of its threads have separate
activity. A thread uses its positive root ID; a removed root fails the scope
check. Selecting a thread does not fetch the root.

| Receiver | Method | Result |
| --- | --- | --- |
| `Chat` or `MessageThread` | `send_activity(action)` | One `Messages/SetTyping` request. Returns `true` or `false` from the acknowledgment. Only the thread supplies `thread_root_id`. |
| `Chat` or `MessageThread` | `observe_activity()` | `ChatActivitySubscription` for that exact target and optional root. A chat observation excludes thread activity. |
| Room `Chat` | `observe_online_count()` | `ChatOnlineCountSubscription` for a visible cached dialog with matching `Group`, `Channel`, or `Broadcast` metadata. DMs are invalid. |

`ChatActivityAction` accepts `Typing`, `RecordAudio`, `UploadPhoto`,
`UploadDocument`, `RecordVideo`, `UploadVideo`, `RecordRound`, `UploadRound`,
`ChooseSticker`, or `Cancel`. Send `Cancel` on the same receiver to end an
activity explicitly. Stopping an observer does not send it. Activity sends
have no outbox entry or automatic replay.

### Pulling and expiring snapshots

Call `next()` once for the current snapshot, then again for changes. Allow one
pending pull per subscription. Replace the whole value each time, including an
empty list or missing sample. Neither creating an observer nor pulling requests
data. [Foreground sync](../crates/tinkle-sdk/src/chats/activity/sampling.rs)
samples eligible rooms independently via `Messages/GetRoomOnlineCount`, even
without observers. Ordinary connection supervision alone does not poll rooms.

If the cache was busy before connection setup, the client cannot tell which
notifications arrived before it established the account scope. It suppresses
positive live hints through initialization and a full notification queue's
worth of subsequent deliveries. Quiet connections can miss fresh hints.
Explicit sends and foreground sampling do not depend on that queue draining.

The [live state](../crates/tinkle-sdk/src/chats/activity/state.rs) uses absolute
Unix timestamps in seconds and nanoseconds. **Do not restart a timer at delivery.**

- `ChatActivitySnapshot.activities` lists other actors in `actor_id` order.
  Rust accepts `TypingChanged` only when `now < expires_at <= now + 30 seconds`.
  Remove the actor at `(expires_at_seconds, expires_at_nanos)` or on a valid
  `Cancel` for that actor and scope. An older or equal deadline cannot restore
  cancelled activity.
- `ChatOnlineCountSnapshot.sample` is optional. `None` means unknown or withheld;
  `Some` with `count = 0` is an observed zero. A sample expires **60 seconds
  after the sample time** `(sampled_at_seconds, sampled_at_nanos)`. Future, expired, or
  out-of-order samples are ignored. A late poll cannot overwrite a newer live
  `RoomOnlineCountChanged` sample.

Immediately before displaying a held result, call `subscription.is_current(&snapshot)`
on the original handle. Discard it on `false`: the check requires the last pulled
value, its cache proof, and the current unexpired projection. It can fail even
without another pull. Clear an invalid value and keep pulling: a new cache proof
can produce an identical snapshot. Clear displayed values at expiry; do not wait
for a SQLite revision or another notification.

Privacy and reconciliation notices clear live values without resetting the
timestamps used to reject stale updates. A membership or permissions change
for another member clears that room's values. A change naming the owner
withdraws the room on that connection.

`stop()` ends just that subscription. An outer `Ok(None)` is terminal: clear the
display and discard the handle. Access withdrawal, scope loss, or reconnect can
end observation. `TypingChanged` and `RoomOnlineCountChanged` are ephemeral:
they do not enter SQLite. The [recipient reader](../crates/tinkle-sdk/src/updates.rs)
rejects replay pages containing either change without advancing the checkpoint.
A new connection does not inherit the previous connection's activity.

## One-shot local queries

`Client` and `TinkleClient` also expose two [smaller projections](../crates/tinkle-sdk/src/local_reads.rs).
Neither connects, fetches missing rows, tracks a conversation, subscribes to changes,
nor advances a checkpoint. An admitted cache miss returns an empty list.

| Method | Local result |
| --- | --- |
| `local_dialogs(owner, limit)` | Up to `limit` dialog heads in SQLite list order (limit 1–100). Each row has a canonical target key, cached top message ID, pending-read-state flag, and optional mention and reaction counts. Absent counts are not zero. |
| `local_history(owner, target_key, limit)` | Up to `limit` cached candidates (limit 1–16) for `target:user:<id>` or `target:room:<id>`, newest first by conversation acceptance position. Each returned item has its message ID, sender ID, optional body revision, and typed content. |

`owner` is a positive user ID that must match **both** the installed Returning
enrollment and the current cache principal. A live socket is not required.
A missing SQLite store, failed admission, or a change in client or cache scope
produces an error, not an empty page. A later call reads the committed cache again; results are not a
subscription, server order guarantee, or proof that background sync is complete.

`local_dialogs` treats `chat` and `room` rows as one room before applying the
limit. A confirmed absence hides both spellings, not the room's history. Both
one-shot queries charge the encoded protobuf sizes of all selected rows against
one 2 MiB budget before copying each blob (including content later withheld).
Exceeding the budget fails the entire read. Retrying with a smaller limit reads
the cache again; it does not continue from the previous result.

The final SQLite read verifies the original database, principal, incarnation,
and revisions. A concurrent wipe, removal, or body invalidation committed before
that check rejects the held page. The SDK also rechecks client admission before
returning. Capture the account and session generation at request time and discard
the result if either has changed by delivery, even after a switch away and back.

History discloses unformatted text as `PlainText` and a typed poll's question as
`PollQuestion`. Poll choices and results never cross this boundary. Formatted
text, calls, other media, and unknown bodies yield `NotDisclosed`, without a
fallback caption. Expiring messages, pending or unrecognized schedule states,
and rows without a positive acceptance position are omitted. A short result is
not a completeness signal. Neither query returns drafts, outbox jobs, raw
protobufs, display labels, or dates. Keep the returned content out of logs and
discard it on owner change.

## Local revision subscription

Call [`subscribe_chat_revisions(owner)`](../crates/tinkle-sdk/src/chats/revisions.rs)
(UniFFI `subscribeChatRevisions`) before the first snapshot. The resulting
`ChatRevisionSubscription` reports changes to the owner's chat list, histories,
outbox, boost policy, owner inventory, pending boost changes, room totals and contributor windows
without connecting or starting synchronization. Its first `next()`
returns a `ChatRevision` with the current SQLite revision, including zero, not
the rows themselves. Later pulls can coalesce several commits.

Compare `revision` only within the same admission, principal, and cache
incarnation. The [SQLite revision](../crates/tinkle-sdk-storage/src/chat_queries.rs)
is shared across that principal's chats, not a counter for one chat or thread.
It can change even when the visible head and message text stay the same:
draft metadata, pins, nullable counts, thread summaries, reaction or poll
results, participant pages, names, and outbox changes all contribute.
The observation revision also includes a separate clock for boost policy,
inventory, room totals and contributor windows. Those changes do not invalidate
an in-flight dialog repair. Contributor IDs and the server continuation live
only in the original process, even though the clock persists across reopen.

Use `ChatMessage.body_revision` for a particular message and
`ChatOutboxSummary.revision` for a particular job. Neither is the snapshot
revision. A [metadata change](../crates/tinkle-sdk/src/chats/snapshots/tests/revisions/metadata.rs)
can advance a body revision without marking the message edited. Live activity
and online counts use [separate observers](#live-activity-and-online-counts).

SDK storage handles for the same database in one process share a wake signal.
It carries no content. The subscriber listens before rereading SQLite and
waits for a write, an authorization change or the earliest local expiry of
room, call, Daily, billing or boost data. No periodic read is required.
Self-profile, transfer, sync and incoming-DM observers use the same database
signal to recheck their own clocks and cache incarnation. They do not borrow
the chat revision or move any recovery position. A delayed namespace check
cannot consume a commit made by another SDK handle during that check.
External processes must hand work to the admitted coordinator, not write the
cache directly. Only one pull can wait per subscription. Cancelling a pending
pull consumes no revision. `stop()`, owner replacement, wipe, or close ends
the stream. Never use the revision as a history offset, server checkpoint,
or instruction to retry an outgoing job.

On a new revision, restart the relevant [local query](#sqlite-only-queries)
or reread the scoped snapshots or their explicit-owner forms:
`chat_list_snapshot(owner, limit)` and `chat_history_snapshot(owner, target_key, limit)`.
The latter takes a canonical `target:user:<id>` or `target:room:<id>`. Rust checks
the cache scope and admission again before returning. Discard stale results at
delivery and reread after a newer notification. A terminal `None` invalidates
the observed scope.

## Snapshot records

[`ChatMessage.kind`](../crates/tinkle-sdk/src/chats.rs) distinguishes `Audio`
from `Voice` using the document's audio attribute, not its MIME type or filename.
An ambiguous document purpose or media alongside a call summary yields `Unknown`.
`Call` is a terminal history item, not a call ID or an action.

`ChatListItem` carries `space_id: i64`, `unread_mention_count: Option<i64>`, and
`unread_reaction_count: Option<i64>` from the core dialog. An absent count is
not zero. Preserve all 64 bits and do not derive these values from `unread_count`
or message order.

Snapshots can include cached names, room titles, captions, poll questions, and
sticker emoji. File identifiers describe attachments but do not grant access
to bytes. Neither snapshots nor wake hints carry file bytes, profile records,
poll choices, drafts, or send payloads. Keep these records in memory, out of
logs, and discard them on termination.

## Connected list invalidation

The [session supervisor](reconnect-sync.md#session-owned-chat-synchronization)
handles dialog hints even without subscribers. After a committed change,
repeat `client.local_chats(limit)` or restart `client.local_chat_page` with
`cursor = None`. The supervisor manages the unfiltered server scan.

Typed reply entries and exact dialog/message leaf notification types can
request list reads. [Message disclosures and repair](reconnect-sync.md#message-updates-and-repair)
are separate from list membership.
An envelope carrying the current `Update` for this domain must explicitly
select `type.tinkle.org/syntra/dialog-updates/v2/tinkle.v1.Update`; the
v1 envelope and the unversioned `Update` name are ignored before decoding.
Producers can still send an already typed leaf instead of the envelope.

Only an explicit `DialogRemoved` followed by an unfiltered recheck can discard
list membership. A redisclosed target survives regardless of draft generation;
a failed, stale or incomplete recheck grants no deletion. Confirmation hides
the dialog, not its history, search documents or journal checkpoint. Local
message touches cannot undo it; fresh authoritative disclosure can. A hint
during a read requires a new read on the current authenticated connection.
Neither list reads nor hint revisions are message replay cursors.

## Daily and Post pages

`Client::local_dailies`, `local_daily_archive`, `local_posts` and `local_post_feed`
read [committed publications](../crates/tinkle-sdk/src/chats/social.rs). Subscribe
to chat revisions, then read from the beginning on a new revision. `total: None`
means unknown or withheld, not zero. `next` is a local continuation bound to
the viewer, collection, author and revision. It is not a server token.

Pages include the exact body, viewer-relative engagement and owner-only audience.
Opening a page does not mark a Daily seen. An active Daily disappears at expiry;
only an independent archive disclosure can show it again. Neither the archive
nor a saved Post receipt grants file access. Playback still requires an explicit
protected media operation. Session replacement requires fresh authorization;
reopening SQLite alone cannot restore a viewer lease.

Use `mark_viewed_daily`, `set_publication_like`, `edit_owned_publication`,
`delete_owned_publication` and `save_owned_daily` for explicit intents. An
omitted edit leaves the corresponding value unchanged; an empty caption clears
it. Save inherits the Daily audience. A receipt confirms the original Post ID,
not its visibility, body or current engagement.
