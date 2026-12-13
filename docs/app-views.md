# Observing cached dialogs and history

Use scoped chat references for committed local reads. A thread page is a separate
network request. Neither selecting a chat nor reading it marks messages as read.

## Scoped chat references

### Rust and UniFFI

The [Rust client](../crates/tinkle-sdk/src/views/chat.rs) and
[UniFFI `TinkleClient`](../bindings/tinkle-sdk-ffi/src/views.rs) derive the
owner from the admitted Returning enrollment. A `Chat` holds an account scope
and a conversation identity, not a socket or a content grant. Creating it does
not dial, track a target, or subscribe.

```rust
let list = client.local_chats(20).await?;
let chat = client.chat(tinkle_sdk::ChatId::Room(7))?;
let history = chat.local_messages(50).await?;
```

Use `ChatId::User(id)` for the other user in a direct chat and `ChatId::Room(id)`
for a group or channel. IDs must be positive `i64` values. Discard references
after close or account replacement, even if the same user returns. A chat or
thread reference cannot follow a new admission.

| Operation | Result |
| --- | --- |
| `client.local_chats(limit)` | `ChatListSnapshot`: up to `limit` heads in local list order, with an optional exact preview for each. Use a limit of 1–100. |
| `chat.local_messages(limit)` | `ChatHistorySnapshot`: the newest cached candidates for that chat, shown in ascending acceptance order. Use a limit of 1–200. |
| `chat.thread(root_id)` | `MessageThread` for a positive root ID within this chat. Selection does not load or prove visibility of the root. |
| `thread.load_messages(before, limit)` | One authorized `ThreadPage` from `ListThreadMessages` on the current ACTIVE Returning connection. Request 1–100 replies. |

The first two operations use the same [snapshot implementation](../crates/tinkle-sdk/src/views/snapshots.rs)
as the explicit-owner reads below. Each requires SQLite, works without a live
connection, and returns its own revision. Two successive calls need not observe
the same commit. Replace each window, including its separately bounded outbox,
even when empty. The list covers the owner's outbox for this deployment; history
filters it to the selected chat. Summaries do not authorize retries.

For a [thread page](../crates/tinkle-sdk/src/thread_messages.rs), start with
`before = None`. Replies arrive in descending acceptance order, with optional
plain text. The total count and optional read markers belong to that thread.
Pass `older_before_id` back only for the same chat and root. A short page can
have an anchor, and the anchor does not promise another nonempty page. Like
`load_thread_messages`, this read neither hydrates history nor calls `ReadThread`.

### React Native

The mobile package exports `chatClient` from `src/index.ts`. Its
`src/chatClient.ts` facade uses the restricted `chatListSnapshot` and
`chatHistorySnapshot` callbacks through `src/localReads.ts`. An explicit thread
read uses `loadThreadMessages`. No native object is exposed. The source export
does not enable the restricted native module or switch default consumers.

```ts
const client = chatClient(expectedOwner)
const list = await client.localChats({limit: 20, signal})
const history = await client.chat('room:7').localMessages({limit: 50, signal})
const replies = await client.chat('room:7').thread('101').loadMessages({limit: 20, signal})
```

- `expectedOwner` asserts the admitted account on each read. Use a canonical
  positive decimal int64 string. Use `user:71` or `room:7` as the `chatId`,
  without the internal `target:` prefix. `chat()` creates a local reference;
  the read validates the ID and required integer `limit` before native lookup.
- `localChats` returns `LocalChats` with `revision`, `chats`, and `outbox`.
  `localMessages` returns `LocalMessages` with `revision`, `chatId`, `messages`,
  and `outbox`. Limits and order match the Rust snapshots. Rows, previews, and
  outbox items use `chatId`. Int64 values stay decimal strings. Missing previews
  and absent counts stay `null`; zero is a value. Results omit target keys,
  file IDs, and media grants.
- The optional `AbortSignal` cancels a pending read (`E_TINKLE_CANCELLED`).
  Missing restricted support rejects with `E_TINKLE_UNAVAILABLE`, not an empty
  page or fallback read. Invalid inputs and mismatched results reject with
  `E_TINKLE_INVALID_REQUEST` and `E_TINKLE_INVALID_RESPONSE`, respectively.
- The client captures the JS account generation. Logout or replacement invalidates
  the client, its chats, and pending successes and failures (`E_TINKLE_STALE_ACCOUNT`).
  Discard results and create a fresh client after admission.

## One-shot local queries (native Rust and UniFFI)

`Client` and `TinkleClient` also expose two [smaller projections](../crates/tinkle-sdk/src/local_reads.rs).
Neither connects, fetches missing rows, tracks a conversation, opens a view,
nor advances a checkpoint. An admitted cache miss returns an empty list.

| Method | Local result |
| --- | --- |
| `local_dialogs(owner, limit)` | 1–100 dialog heads in SQLite list order. Each row has a canonical target key, cached top message ID, pending-read-state flag, and optional mention and reaction counts. Absent counts are not zero. |
| `local_history(owner, target_key, limit)` | One batch of 1–16 cached candidates for `target:user:<id>` or `target:room:<id>`, newest first by conversation acceptance position. Each returned item has its message ID, sender ID, optional body revision, and typed content. |

`owner` is a positive user ID that must match **both** the installed Returning
enrollment and the current cache principal. A live socket is not required. No
SQLite store, failed admission, or a changed client/cache scope is an error, not
an empty page. A later call reads the committed cache again; results are not a
subscription, server order guarantee, or proof that background sync is complete.

`local_dialogs` treats `chat` and `room` rows as one room before applying the
limit. A confirmed absence hides both spellings, not the room's history. Both
one-shot queries charge the encoded protobuf sizes of all selected rows against
one 2 MiB budget before copying each blob (including content later withheld).
Exceeding the budget fails the entire read. A smaller limit requests a new page.

The final SQLite read verifies the original database, principal, incarnation,
and revisions. A concurrent wipe,
removal or body invalidation committed before that check rejects the held page;
the SDK also rechecks client admission before returning. Neither check guarantees
freshness through UI delivery. The native consumer must capture its account/session
generation at request time and compare it again on the delivery executor before
publishing, discarding the result on mismatch (including switch away and back).

History discloses unformatted text as `PlainText` and a typed poll's question as
`PollQuestion`. Poll choices and results never cross this boundary. Formatted
text, calls, other media and unknown bodies yield `NotDisclosed`, without a
fallback caption. Expiring messages, pending or unrecognized schedule states,
and rows without a positive acceptance position are omitted. A short result is
not a completeness signal. Neither query returns drafts, outbox jobs, raw
protobufs, display labels or dates. Keep the returned content out of logs and
discard it on owner change.

## Chat snapshots and revision notifications (native Rust and UniFFI)

Call [`subscribe_chat_revisions(owner)`](../crates/tinkle-sdk/src/views/revisions.rs)
before the first snapshot. The first `next()` returns the current local
revision, including zero. Later pulls can coalesce several commits.
The observer detects changes from independent SQLite writers with a
250 ms probe while waiting. Only one pull can wait per subscription. `stop()`,
owner replacement, wipe or close ends the stream. Never use the revision as a
history offset, server checkpoint or instruction to retry an outgoing job.

On a new revision, reread the scoped snapshots or their explicit-owner forms:
`chat_list_snapshot(owner, limit)` and `chat_history_snapshot(owner, target_key, limit)`.
The latter takes a canonical `target:user:<id>` or `target:room:<id>`. Rust checks
the cache scope and admission again before returning. Discard stale results at
delivery and reread after a newer notification. A terminal `None` invalidates
the observed scope. The observer does not start synchronization.

## Classic view subscriptions

Open a dialogs view with a limit of 1–100 or a conversation view with a limit of 1–200. A conversation also takes a canonical `target:user:<id>` or `target:room:<id>`. The `principal` must match the current account.

Pull `next()` once for the initial window and again for replacements. **Replace all three lists** (`dialogs`, `messages`, `outbox`), even when empty. Dialog previews match bodies by target and top message ID; a missing match means no visible preview is cached. Conversation messages are oldest first. Outbox entries are summaries for the current account and trust source, filtered by target in a conversation. They are not instructions to send or retry.

The local revision describes a SQLite snapshot. Several changes may coalesce into one replacement. A page change can yield another replacement at the same revision. Neither the revision nor a message's body revision is a history offset. A waiting pull retains local wake hints and checks the durable revision for changes from other handles. There is no event backlog to replay.

`refresh()` explicitly requests the newest page. Each history request fetches at most 100 rows. A larger conversation window can expand on `load_older()`; once full, it moves to older rows. Messages use conversation-local acceptance order, not numeric message ID order. A dialogs view preserves the fetched page's order and opaque cursor, including when an empty page has a continuation. Use `can_load_older` rather than guessing from row count. Opening a view does not fetch. On a connected dialogs view, `next()` can issue `GetDialogs` to satisfy pending demand; use `local_dialogs` for a strictly cache-only read.

The view projects display names, room titles, head previews, captions, poll questions and sticker emoji from the account cache. File identifiers describe attachments; they do not grant access to bytes. Neither reset records nor wake hints carry file bytes, profile records, poll choices, drafts or send payloads. Display names and message text are personal data: keep replacements in memory, out of logs, and discard them on termination. This view adds no second persistent content store.

`AppViewBody.kind` is one of `text`, `photo`, `document`, `sticker`, `video`, `audio`, `voice`, `contact`, `poll`, `location`, `call`, or `unknown`. Only a typed document audio attribute selects `audio` (`voice_message = false`) or `voice` (`true`); MIME type and filename are not used. An unset or unrecognized media arm, ambiguous document purpose, or media alongside a call summary renders as `unknown`. A `call` is a terminal history item, not a call ID or an action.

`AppViewDialog` copies `space_id: i64`, `unread_mention_count: Option<i64>` and `unread_reaction_count: Option<i64>` from the core dialog. An absent count is not zero. Preserve all 64 bits when bridging these values; do not derive them from `unread_count` or message order.

`stop()` ends the handle and wakes waiting pulls. A terminal `None` means discard the displayed window. After a client close, cache wipe, or account change, open a new handle for the current scope. Cancelling a pending pull consumes no replacement.

### Connected list invalidation

A dialog view remains pull-driven: while a consumer is awaiting `next()`, a
recognized hint wakes that reader. If nobody is polling, demand is retained
on the current connection until the next pull. Identical window sizes share a
single head read for that invalidation. The replacement starts at the front,
in the order returned by unfiltered `GetDialogs` (`hash=0`); it does not keep
the peer keys or cursor of the page displayed before the hint. Short and empty
pages can have continuations. Returning to the front does not delete cached
rows that fell outside the window.

Typed reply entries and exact dialog/message leaf notification types request
reads, not assignments of counts or draft state. A successful `SetDraft`,
`SetDialogPin` or `MoveDialogToSpace` with no entries also requests a read.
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
