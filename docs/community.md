# Groups, channels and bots

Use the same admitted `Client` for reading and acting on a room. A
`ChatId::Room` selects a group, channel or broadcast by its shared ID. The
reference itself does not connect, load a roster or establish membership.

## Local state

Subscribe with `client.subscribe_chat_revisions(owner)` and reread the
relevant snapshot after the initial revision and later changes. The observation
clock is not a recovery checkpoint. Stopping one listener leaves synchronization
and other observers running.

| Operation | Result |
| --- | --- |
| `chat.local_room_details()` | Room metadata, the current viewer if disclosed, group TTL or channel settings and photo identity. |
| `chat.local_room_member(user_id)` | One authorized observation. A missing row is not proof of absence. |
| `chat.local_room_members(filter, cursor, limit)` | All, administrator or restricted members, with coverage and the next local cursor. |
| `chat.local_join_requests(cursor, limit)` | The current reviewer's disclosed applicants. |

Pass `None` for the first page and use the returned `next` unchanged. Page
limits are 1–100. A page with no continuation means there are no more **local**
rows. Only `Complete` can establish an empty list. A multi-page live traversal
does not establish a consistent server snapshot, even at its end. Each list
retains at most 10,000 rows. Never reuse a cursor for another account, filter,
room or replacement observation.

The [room supervisor](../crates/tinkle-sdk/src/updates/room_state.rs) uses
`GetChats` or `GetChannels` for exact route confirmation, `GetChatDetails`
and `GetRoomMembers` for groups, and `GetFullChannel`, `GetParticipant`,
`GetParticipants` and `GetJoinRequests` for channels. A hint is not a roster
delta. Invalidate the affected observation, including on access loss, before
accepting fresh state. Private room data is sealed for the protected session.
An eligible offline basic row has no owner, description, photo, rights or TTL.
Missing TTL differs from zero; a withheld description differs from an empty one.

## Actions

Create groups with `create_owned_group` and channels with `create_channel`.
Use `join_channel` to request a public channel by ID. A creation or join
receipt is not permission to display the channel. Read the committed state.
`rename_room` selects the correct method from the observed kind. Group
description and TTL are separate actions. When changing restrictions supply
the entire desired set and preserve any applicable deadline, including nanos.

Use [explicit room actions](../crates/tinkle-sdk/src/chats/room_commands.rs)
for invitations, role changes, participant moderation, roster and history
visibility, slow mode, approval, leaving or deletion. Check `invited` and
`missing` separately. Omission establishes no membership. A participant-history
deletion reports a count and completion flag, never a list of removed IDs.
Reading a page does not acknowledge messages. [Channel history](chat-queries.md#channel-history-commands)
has its own explicit marker and deletion scope. `check_channel_username` is
an availability check, not a reservation, assignment or activation.

An interrupted command can have taken effect. The supervisor rereads current
state without resubmitting the change. New settings and current membership
never prove what happened to a lost request. Room management does not create
a durable retry job.

## Human bot settings

`local_owned_bots` returns an optional directory with ordered active aliases.
`local_bot_settings` accepts a `BotSettingKey` with one `BotSettingSection`.
`Commands` needs an explicit `BotAudience` and language. `Profile` also needs
a language. Empty selects the default; absence is not the default. A
`LaunchTarget` needs user ID zero for the global setting or the exact positive
override subject. Requested group and broadcast `Rights` are independent of
the recipient's `Permission`. Neither confers any actual room right.

The [settings supervisor](../crates/tinkle-sdk/src/updates/bots/display.rs)
maintains `ListOwnedBots`, `GetCommands`, `GetBotProfile`, `GetLaunchTarget`
and `CanMessageMe`. A miss returns unknown. Use `request_bot_settings` only
for a deliberate request for a selection. It registers read work; it does
not promise that the result is ready. Mutations return acknowledgments, not
replacement values. Only the current human recipient can grant messaging
permission. A private `start_private_bot` interaction uses ordinary chat
and never grants that permission.

The store retains up to 1,024 sealed exact read selections per installation.
It does not evict unresolved reads to accept another one. A failed selection
waits for its own retry deadline while other settings can proceed. A rejected
directory read withholds management data but does not suppress a recipient's
own permission check.

## Headless bot runtime

[`BotHost`](../crates/tinkle-sdk/src/bot_runtime.rs) has a dedicated protected
`BotStore`. Provision it separately from the human client. The store must
provide atomic, durable version checks and exclusive ownership. Keep the
token and recovery material out of logs, application databases and bindings.
Inspect `checkpoint()` after interruption: resume pending work, activate a
stored candidate or restore an active installation. Only a fresh authenticated
connection permits bot operations. A denial or outage does not prove retirement.
If a rotation is pending, `observe_retirement()` reports only the previous
binding. It preserves the pending operation for `resume()` or an exact retry.
Use `sign_in_after_token_replacement` only after independent confirmation
that the credential has been replaced.

The runtime accepts bot-self settings, immediate plain text to a currently
authorized human and exact-ID lookups in a currently readable DM. It has no
raw dispatcher, history traversal, room messaging, recipient-wide catch-up or push.
The human owner's [session review and revocation](rpc-inventory.md#bot-settings-and-sessions)
operations are separate and never confer bot authority.

After activation or restore, call `host.direct_messages(db, start)` with
`BotInboxStorage`. For a new inbox, use `BotInboxStorage::create(path)` in a
fresh host-protected directory. On restore, verify the original file and use
`BotInboxStorage::open_existing(path)`; do not fall back to creation. Bot
journals and human caches cannot be opened interchangeably. The host protects
the file, SQLite sidecars and backups and maintains exclusive ownership across
worker restarts. Apply the same [first-use and gap rules](reconnect-sync.md#incoming-text-dms)
as for humans.
The host implements `BotStore::inbox_retirement` for each active revision
and cancels that token **before** replacing or releasing the protected slot.
Without the token the SDK refuses to open the inbox. A database claim does not
cancel a reply that the previous worker has already submitted.
`BotInbox::next()` reports a persisted gap even when unfinished work is queued.
After the operator accepts the gap, it returns existing work before waiting for
more arrivals on the initialized bot connection. Only an incoming stream entry
can enqueue work. Each checkpoint commits with the arrival identity, not a copy
of its text. At 1,024 pending items, application stops rather than dropping work.
`BotError::RecoveryNeeded` calls for a fresh connection and resume; it does
not authorize a reset or another send.

For `BotDelivery::Gap`, report the possible loss to the operator. `accept_gap`
records an explicit decision. After a stream interruption or a negotiated
reset, drop the inbox, restore a fresh Returning connection and resume.
For `BotDelivery::Message`, check `reply_pending()` first. Otherwise `text()`
comes from an authorized exact lookup and can be absent. Call `finish` for
work requiring no reply. `reply` saves the exact peer, text and send key
before sending. Only `retry_reply` can resubmit that intent. If a reply
cannot be verified, `dismiss_unconfirmed_reply` permanently ends retries
without marking it delivered or freeing the key. External effects still need
application deduplication by bot, peer and message ID.
