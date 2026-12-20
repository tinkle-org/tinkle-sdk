# Native chat reads and subscriptions

Use [typed local reads](#typed-local-reads) for committed SQLite data and
[live subscriptions](#live-subscriptions) for activity and online counts.
The [session supervisor](reconnect-sync.md#session-owned-chat-synchronization)
fetches data independently of either kind of reader.

## Typed local reads

1. With the Returning owner and matching SQLite principal installed, call
   [`TinkleClient.subscribeChatRevisions(owner)`](../bindings/tinkle-sdk-ffi/src/chats.rs)
   before taking the first snapshot. The first `next()` returns the current
   `ChatRevision`, including zero. Later pulls can coalesce commits.
2. Select a conversation with `TinkleClient.chat(ChatId.User(id))` or
   `TinkleClient.chat(ChatId.Room(id))`. Use `Chat.thread(rootId)` for replies.
   These selections neither fetch content nor mark messages read.
3. Repeat the query when the revision changes. Replace the entire snapshot,
   including an empty outbox. Compare revisions only within the
   [original account and cache scope](chat-queries.md#local-revision-subscription).
   On terminal `None`, discard the scope's data and handles.

The [snapshot exports](../bindings/tinkle-sdk-ffi/src/chats.rs) and
[page exports](../bindings/tinkle-sdk-ffi/src/chats/local.rs) use these Rust
method names. See [SQLite-only queries](chat-queries.md#sqlite-only-queries)
for arguments, ordering, and limits.

| Receiver | Methods | Result |
| --- | --- | --- |
| `TinkleClient` | `local_chats`, `chat_list_snapshot` | `ChatListSnapshot` |
| `TinkleClient` | `chat_history_snapshot` | `ChatHistorySnapshot` |
| `TinkleClient` | `local_chat_page`, `search_local_chats` | `LocalChatPage` |
| `TinkleClient` | `search_local_messages` with `LocalMessageSearch` | `LocalMessagePage` |
| `TinkleClient` | [`local_recent_reactions`](../bindings/tinkle-sdk-ffi/src/chats/engagement.rs) | `LocalRecentReactions` |
| `Chat` | `local_summary` | `LocalChatPage` |
| `Chat` | `local_messages` | `ChatHistorySnapshot` |
| `Chat` | `local_message_page` | `LocalMessagePage` |
| `Chat` | `local_message`, `local_messages_by_id` | `LocalMessageLookup` |
| `MessageThread` | `local_summary`, `local_messages` | `LocalThreadPage` |

Preserve `i64` IDs and revisions, `LocalCoverage`, and optional boundaries.
Start paging with `None`. Follow the [local continuation](chat-queries.md#coverage-and-continuations)
even after an empty page. Restart from `None` when the cursor becomes stale.
An admission or storage error is not an empty result.

`Chat.localMessagesById` returns one optional slot per requested ID, in order,
including duplicates. Do not compact the list or infer deletion from an absent
slot. After a [channel command](native-workflows.md#channel-history-and-live-activity),
reread `Chat.localReadState` for markers and repeat the lookup for visibility.

`TinkleClient.searchLocalMessages`, `MessageThread.localMessages`, and
`TinkleClient.localRecentReactions` work offline. A miss does not request
retrieval. To enable account-wide discovery, call `TinkleClient.startForegroundSync()`
and check `cloudSyncStatus()` for [scan progress](reconnect-sync.md#foreground-scan).

## Live subscriptions

The [UniFFI activity exports](../bindings/tinkle-sdk-ffi/src/chats/activity.rs)
require an Active Returning connection and matching SQLite scope. Creating a
subscription and pulling `next()` do not fetch, send activity, or mark read.

| Caller | Handle | Complete replacement from `next()` |
| --- | --- | --- |
| `Chat.observeActivity()` or `MessageThread.observeActivity()` | `ChatActivitySubscription` | `ChatActivitySnapshot`: `owner`, `target_key`, optional `thread_root_id`, and `activities`. An empty list clears all actors in that scope. |
| `Chat.observeOnlineCount()` | `ChatOnlineCountSubscription` | `ChatOnlineCountSnapshot`: `owner`, `target_key`, room `kind`, and optional `ChatOnlineCountSample`. Missing `sample` means unknown. A reported zero is a count. |

Allow only one pending `next()` per handle. Immediately before delivery, pass
the unchanged snapshot to `ChatActivitySubscription.isCurrent(snapshot)` or
`ChatOnlineCountSubscription.isCurrent(snapshot)` on the handle that returned it.
These checks are synchronous. Discard the result on `false`.

A held snapshot can expire without another pull. Preserve seconds and
nanoseconds for each actor's deadline and the room's sample time; follow the
[expiry rules](chat-queries.md#pulling-and-expiring-snapshots), not the chat
revision clock.

An absent **snapshot** ends the subscription. Clear the previous value and
release the handle. Use `stop()` to end a subscription explicitly; it neither
sends `Cancel` nor stops [foreground sampling](../crates/tinkle-sdk/src/chats/activity/sampling.rs).
See the [expiry and withdrawal fixtures](../crates/tinkle-sdk/src/updates/activity_tests.rs)
and [reconnect fixture](../crates/tinkle-sdk/src/chats/activity/send_tests.rs).
