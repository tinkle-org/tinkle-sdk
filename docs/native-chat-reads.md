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
| `TinkleClient` | [`local_billing_summary`](../bindings/tinkle-sdk-ffi/src/chats/engagement.rs) | `LocalBillingSummary` |
| `TinkleClient` | [`local_daily_tray`](../bindings/tinkle-sdk-ffi/src/chats/engagement.rs) | `LocalDailyTray` |
| `TinkleClient` | [`local_call_lists`](../bindings/tinkle-sdk-ffi/src/chats/engagement.rs) | `LocalCallLists` |
| `TinkleClient` | [`local_sticker_library`](../bindings/tinkle-sdk-ffi/src/chats/engagement.rs) | `LocalStickerLibrary` |
| `TinkleClient` | [`local_sticker_packs`](../bindings/tinkle-sdk-ffi/src/chats/sticker_packs.rs) | `LocalStickerPackPage` |
| `TinkleClient` | [`local_boost_policy`](../bindings/tinkle-sdk-ffi/src/chats/engagement.rs) | `LocalBoostPolicy` |
| `TinkleClient` | [`local_boost_inventory`](../bindings/tinkle-sdk-ffi/src/chats/engagement.rs) | `LocalBoostInventory` |
| `TinkleClient` | [`local_boost_change`](../bindings/tinkle-sdk-ffi/src/community.rs) | `LocalBoostChange` |
| `TinkleClient` | [`local_owned_bots`](../bindings/tinkle-sdk-ffi/src/chats/bot_settings.rs) | `LocalOwnedBots` |
| `TinkleClient` | [`local_bot_settings`](../bindings/tinkle-sdk-ffi/src/chats/bot_settings.rs) | `LocalBotSettings` |
| `Chat` | [`local_room_details`](../bindings/tinkle-sdk-ffi/src/chats/rooms.rs) | `LocalRoomDetails` |
| `Chat` | `local_room_member`, `local_room_members` | `LocalRoomMember`, `LocalRoomMembers` |
| `Chat` | `local_join_requests` | `LocalJoinRequests` |
| `Chat` | [`local_boost_status`](../bindings/tinkle-sdk-ffi/src/chats/engagement.rs) | `LocalBoostStatus` |
| `Chat` | [`local_boost_contributors`](../bindings/tinkle-sdk-ffi/src/chats/engagement.rs) | `LocalBoostContributors` |
| `Chat` | `local_summary` | `LocalChatPage` |
| `Chat` | `local_messages` | `ChatHistorySnapshot` |
| `Chat` | `local_message_page` | `LocalMessagePage` |
| `Chat` | `local_message`, `local_messages_by_id` | `LocalMessageLookup` |
| `MessageThread` | `local_summary`, `local_messages` | `LocalThreadPage` |

Preserve `i64` IDs and revisions, `LocalCoverage`, and optional boundaries.
Start paging with `None`. Follow the [local continuation](chat-queries.md#coverage-and-continuations)
even after an empty page. Restart from `None` when the cursor becomes stale.
An admission or storage error is not an empty result.

[Room and bot snapshots](community.md) use `subscribeChatRevisions`. Keep
`ownerId`, `about`, `ttlSeconds` and `viewer` optional. A basic room can be
visible while roles and lists are withheld. Compare a room cursor only within
the original query and admission. A changed roster invalidates that cursor;
an unrelated chat change need not. Bot settings distinguish omitted selectors
from the default language and global launch target. Only an explicit
`requestBotSettings` registers additional read work.

`Chat.localMessagesById` returns one optional slot per requested ID, in order,
including duplicates. Do not compact the list or infer deletion from an absent
slot. After a [channel command](native-workflows.md#channel-history-and-live-activity),
reread `Chat.localReadState` for markers and repeat the lookup for visibility.

`TinkleClient.localBoostPolicy()` returns an optional allowance and the
revision to compare with `subscribeChatRevisions`. Show an unknown allowance
as unavailable, not zero. Never use it to enable an assignment or a pin.

`TinkleClient.localBoostInventory()` uses that same observation revision.
Preserve its separate unsigned 64-bit `ownerRevision`. If absent the inventory
is unknown. A known revision without `expiresAt` confirms no slot. Otherwise
the slot is available if both room IDs are absent, or assigned to exactly one
of `groupId` and `channelId`. Never infer permission from the assigned room.

`TinkleClient.localBoostChange()` reads only the owner's unresolved intent.
An absent `ownerRevision` means no pending change. With a revision, one ID
identifies the original destination; two absent IDs mean an explicit release.
Insertion and settlement advance the same local chat clock as inventory.
Do not combine different observation revisions or substitute an inventory
revision for the original. Only an explicit [retry](native-workflows.md#boost-assignment)
can submit the retained bytes. The operation key stays in Rust.

`Chat.localBoostStatus(channel:)` selects a group (`false`) or a channel
(`true`). Compare the local `revision` with the chat observation. Preserve
`roomRevision` and `activeBoostCount` as unsigned 64-bit values. When the
room status is unknown both are absent, as is `sharedPinLimit`. A known
count of zero does not imply permission to change pins.

`Chat.localBoostContributors(channel:)` reads a [management window](chat-queries.md#boost-contributors).
Pass `nil` to `requestBoostContributors(channel:after:)` to start or the displayed
`pageBasis` to advance. `requestBoostLookup(channel:userId:)` checks one account
without requesting a page. Both requests return without identities. On a chat
revision, replace the display from the local read, including absent fields.

`TinkleClient.localBillingSummary()` returns independently optional
[coverage and history](chat-queries.md#private-billing-history). On a new
revision replace both, including `nil`. Keep original settlement, linked
refund and current coverage separate. A historical store payment does
not grant Premium. No list, receipt, checkout or restoration RPC originates
from this read.

`TinkleClient.localDailyTray()` reads the current viewer's ordered Daily rings.
`authors == nil` means unknown, not an empty feed. Discard the entire ordering
when the first `expiresAtMillis` is reached or the session ends. A fresh
`subscribeChatRevisions` delivery can supply another local observation. Neither
a badge nor the absence of a badge authorizes a Daily, Post or file read.

`TinkleClient.localCallLists()` reads the owner's terminal history and the
current Returning session's active direct calls. Either list can be unknown.
History distinguishes direct and group IDs even at the same numeric value.
Active rows are display data only. Recheck participation, endpoint and lifetime
in the explicit command workflow. Neither attachment nor local paging starts
discovery, signaling, ringing or capture.

`TinkleClient.localStickerPacks(collection:filter:cursor:limit:)` reads
owned or archived previews, filtered before applying the 1–100 row limit.
An owned list includes private drafts. The archive has its own order and
uninstall timestamps. Continue only with the returned `next` on the same
installation, revision, collection and filter. The [foreground reader](../crates/tinkle-sdk/src/updates/stickers/lists.rs)
keeps remote continuations private. It validates up to 512 packs and 2 MiB
per collection, then publishes the list atomically. A failed traversal cannot
publish a prefix as complete. Opening a list does not start the reader.

`TinkleClient.localStickerLibrary()` returns the ordered `installed` packs,
sticker-only `recent` items and `favorites`. Each list is independently optional. An absent
list is unknown or withheld; a present empty list is confirmed empty. A pack
without `stickers` is a preview only. Keep both pack kinds in the returned
order for reordering. Preserve unsigned `packRevision` and `version` exactly.
Use `subscribeChatRevisions` to reread committed changes. File identifiers are
not download permissions and the query never starts a preview request.
When the last disclosure disappears, Rust deletes the renderable media.
It retains a scoped [comparison digest](../crates/tinkle-sdk-storage/src/updates/stickers/clocks.rs)
of the authored preview and metadata. A later thumbnail revision cannot
change those fields. An upgrade can backfill from still-visible media,
not recover bytes withdrawn by an older build. Existing identity and
revision floors continue to apply in either case.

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
