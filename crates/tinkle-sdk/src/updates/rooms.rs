//! Room selectors are routing evidence only. Never replay a title, roster or grant.
use super::*;
use crate::service_catalog::mutation_response::exact_fields;
use p::update::Change;
use sha2::{Digest, Sha256};
use std::collections::{BTreeMap, BTreeSet};
use tinkle_sdk_schema::methods::{channelsservice as channels, messagesservice as messages};
use tinkle_sdk_storage::updates::rooms::{Fact, Scope};

#[path = "rooms/private.rs"]
mod private;
use private::Key;

const SIZE: i32 = 100;
const LIST_PAGES: i32 = 4;

pub(super) fn permission_scope(room: i64, user: i64) -> Scope {
    let mut hash = Sha256::new();
    hash.update(room.to_be_bytes());
    hash.update(user.to_be_bytes());
    Scope::Permission(hash.finalize().into())
}

fn owner(client: &Client, pass: &Pass) -> Result<i64, TinkleError> {
    let id = client.check_owner_read(None)?;
    let generation = client.call_generation.as_ref().ok_or_else(invalid)?;
    let source = client.trust_source.try_read().map_err(|_| invalid())?;
    let TrustSource::Returning { trust, .. } = &*source else {
        return Err(invalid());
    };
    if trust.outbox_namespace() != client.cloud_namespace
        || pass.principal != format!("user:{id}")
        || generation
            .account_incarnation
            .get()
            .is_some_and(|&v| v != pass.incarnation)
    {
        return Err(invalid());
    }
    Ok(id)
}

/// Spend one nonfinal turn on hidden room scratch. The last turn belongs to
/// the scan transaction so the build cannot pass a failed final read.
pub(super) async fn continue_build(
    client: &Client,
    pass: &Pass,
    pos: Position,
    dialogs: u64,
) -> Result<(Position, bool), TinkleError> {
    let admission = client.recipient_admission();
    let (pos, more) = client
        .cloud_db(move |db| {
            let more = pos.room_build_more(db)?;
            Ok((pos, more))
        })
        .await?;
    if !more {
        return Ok((pos, false));
    }
    let id = owner(client, pass)?;
    let pos = rebuild(client, pass, pos).await?;
    let caller = client.background_clone();
    let (live, _waiter) = tokio::sync::oneshot::channel::<()>();
    client
        .cloud_db(move |db| {
            pos.save_room_progress(db, || {
                !live.is_closed()
                    && !admission_changed(&admission)
                    && caller.check_owner_read(Some(id)).is_ok()
                    && caller
                        .call_generation
                        .as_ref()
                        .is_some_and(|g| g.dialogs.revision() == dialogs)
            })?;
            Ok((pos, true))
        })
        .await
}

/// Reissue exact committed selectors only after post-cut discovery. No member
/// or applicant list, affected IDs or occupancy sample is a selector source.
pub(super) async fn rebuild(
    client: &Client,
    pass: &Pass,
    mut pos: Position,
) -> Result<Position, TinkleError> {
    let original = pass.clone();
    let deployment = client.recipient_deployment().await?;
    let (pos, selected) = client
        .cloud_db(move |db| {
            let selected = pos.room_rebuild_scopes(db, &original, &deployment, cached_kind)?;
            Ok((pos, selected))
        })
        .await?;
    if selected.is_empty() {
        return Ok(pos);
    }
    let key = Key::new(client, pass).await?;
    let mut requests = Requests::default();
    for s in selected {
        let user = match (s.scope, s.subject) {
            (Scope::Permission(_), Some(bytes)) => {
                let bytes = key.open(s.room, s.route, s.scope, true, bytes)?;
                let id = i64::from_be_bytes(bytes.try_into().map_err(|_| invalid())?);
                if id <= 0 || permission_scope(s.room, id) != s.scope {
                    return Err(invalid());
                }
                Some(id)
            }
            (Scope::Permission(_), None) | (_, Some(_)) => return Err(invalid()),
            (_, None) => None,
        };
        // A supporting basic read must precede even a private-only selector.
        requests.scopes.insert((s.room, Scope::Basic), None);
        requests.scopes.insert((s.room, s.scope), user);
    }
    requests.reconcile(client, pass, pos).await
}

/// Exact historical evidence, never a capability or a source for a later read.
#[cfg(test)]
pub(super) async fn local(
    client: &Client,
    pass: &Pass,
    room: i64,
    scope: Scope,
) -> Result<Option<Vec<u8>>, TinkleError> {
    let id = owner(client, pass)?;
    let key = Key::new(client, pass).await?;
    let pos = client.position(pass).await?;
    let result = client
        .cloud_db(move |db| pos.room_observation(db, room, scope))
        .await?;
    client.check_owner_read(Some(id))?;
    result
        .map(|(kind, bytes)| key.open(room, kind, scope, false, bytes))
        .transpose()
}

#[derive(Default)]
pub(super) struct Requests {
    // Only ChatAdded has an explicit routing kind.
    added: BTreeMap<i64, i32>,
    scopes: BTreeMap<(i64, Scope), Option<i64>>,
}

pub(super) fn cached_kind(id: i64, bytes: &[u8]) -> Option<i32> {
    if bytes.len() > 65536 {
        return None;
    }
    exact_fields(".tinkle.v1.Chat", bytes).ok()?;
    let chat = p::Chat::decode(bytes).ok()?;
    (chat.chat_id == id && matches!(chat.chat_type, 1..=3)).then_some(chat.chat_type)
}

impl Requests {
    pub(super) fn add(&mut self, change: &Change) -> Result<(), TinkleError> {
        let mut user = None;
        let (id, scope) = match change {
            Change::ChatAdded(x) => {
                let c = x.chat.as_ref().ok_or_else(invalid)?;
                if c.chat_id <= 0
                    || !matches!(c.chat_type, 1..=3)
                    || c.encoded_len() > 65536
                    || *self.added.entry(c.chat_id).or_insert(c.chat_type) != c.chat_type
                {
                    return Err(invalid());
                }
                (c.chat_id, Scope::Basic)
            }
            Change::ChatChanged(x) => (x.chat_id, Scope::Basic),
            Change::ChatRemoved(x) => (x.chat_id, Scope::Removed),
            Change::ChatMembersChanged(x) => {
                let mut seen = HashSet::new();
                if x.user_ids.len() > 100 || x.user_ids.iter().any(|&v| v <= 0 || !seen.insert(v)) {
                    return Err(invalid());
                }
                (x.chat_id, Scope::Members)
            }
            Change::ChatMemberPermissionsChanged(x) if x.user_id > 0 => {
                user = Some(x.user_id);
                (x.chat_id, permission_scope(x.chat_id, x.user_id))
            }
            Change::ChatSettingsChanged(x) => (x.chat_id, Scope::Settings),
            Change::JoinRequestsChanged(x) => (x.chat_id, Scope::Requests),
            _ => return Err(invalid()),
        };
        if id <= 0 {
            return Err(invalid());
        }
        self.scopes.insert((id, scope), user);
        Ok(())
    }

    pub(super) async fn reconcile(
        self,
        client: &Client,
        pass: &Pass,
        pos: Position,
    ) -> Result<Position, TinkleError> {
        if self.scopes.is_empty() {
            return Ok(pos);
        }
        let owner = owner(client, pass)?;
        let key = Key::new(client, pass).await?;
        let building = pos.pending() == Pending::Build;
        let mut pos = if building {
            pos
        } else {
            let original = pass.clone();
            let deployment = client.recipient_deployment().await?;
            client
                .cloud_db(move |db| {
                    pos.check_sender_scope(db, &original, &deployment)?;
                    Ok(pos)
                })
                .await?
        };
        let mut reader = Reader {
            client,
            owner,
            remaining: 2 * 1024 * 1024,
            calls: LIMIT,
        };
        if !building {
            let unknown: BTreeSet<_> = self
                .scopes
                .keys()
                .filter_map(|&(id, scope)| {
                    (scope == Scope::Basic
                        && !self.added.contains_key(&id)
                        && pos.room_route(id).is_none()
                        && !self.scopes.contains_key(&(id, Scope::Removed)))
                    .then_some(id)
                })
                .collect();
            if !unknown.is_empty() {
                pos = reader.discover(pos, unknown).await?;
            }
        }
        let mut details = None;
        for (&(id, scope), &user) in &self.scopes {
            if scope == Scope::Removed {
                continue;
            }
            let route = pos.room_route(id);
            let kind = self.added.get(&id).copied().or(route).ok_or_else(invalid)?;
            if route.is_some_and(|k| k != kind) || self.scopes.contains_key(&(id, Scope::Removed)) {
                return Err(invalid());
            }
            // Reset builds reserve a whole turn in storage. Incremental selectors
            // share bytes and deadline, but not discovery or sibling read counts.
            if !building {
                reader.calls = match scope {
                    Scope::Members | Scope::Requests => LIST_PAGES,
                    _ => 1,
                };
            }
            let mut fact = match scope {
                Scope::Basic => reader.basic(id, kind).await?,
                Scope::Members | Scope::Requests => match reader.list(id, kind, scope).await {
                    Err(e) if e.code() == crate::ErrorCode::NotFound => {
                        client.check_owner_read(Some(owner))?;
                        pos.withhold_room_list(id, scope).map_err(|_| invalid())?;
                        continue;
                    }
                    result => result?,
                },
                Scope::Settings | Scope::Permission(_) if kind == 1 => {
                    if details.as_ref().map(|(room, _)| *room) != Some(id) {
                        details = Some((id, reader.group(id).await?));
                    }
                    let (_, d) = details.as_ref().ok_or_else(invalid)?;
                    if let Some(user) = user {
                        d.permission(user)?
                    } else {
                        single(d.ttl_period.to_be_bytes())
                    }
                }
                Scope::Settings => reader.settings(id, kind).await?,
                Scope::Permission(_) => reader.permission(id, user.ok_or_else(invalid)?).await?,
                Scope::Removed => unreachable!(),
            };
            fact.value = key.seal(id, kind, scope, false, fact.value)?;
            fact.subject = user
                .map(|u| key.seal(id, kind, scope, true, u.to_be_bytes().to_vec()))
                .transpose()?;
            pos.stage_room(id, kind, scope, fact)
                .map_err(|_| invalid())?;
        }
        Ok(pos)
    }
}

pub(super) async fn withdraw(
    client: &Client,
    pass: &Pass,
    pos: Position,
    entries: &[p::Update],
    wire: &[u8],
) -> Result<Position, TinkleError> {
    let mut requests = Requests::default();
    for change in entries.iter().filter_map(|u| u.change.as_ref()) {
        // Project rejects malformed siblings separately, after every valid withdrawal.
        let _ = requests.add(change);
    }
    if requests.scopes.is_empty() {
        return Ok(pos);
    }
    let owner = owner(client, pass)?;
    let caller = client.background_clone();
    let digest = threads::page_digest(wire);
    let scopes = requests.scopes.into_keys().collect();
    client
        .cloud_db(move |db| {
            pos.withdraw_rooms(db, scopes, &digest, cached_kind, || {
                caller.check_owner_read(Some(owner)).is_ok()
            })
        })
        .await
}

fn single(bytes: impl AsRef<[u8]>) -> Fact {
    Fact {
        digest: Sha256::digest(bytes.as_ref()).into(),
        items: 1,
        chat: None,
        value: bytes.as_ref().to_vec(),
        subject: None,
    }
}

pub(super) fn user_id(user: Option<&p::User>) -> Result<i64, TinkleError> {
    match user.and_then(|u| u.user_type.as_ref()) {
        Some(p::user::UserType::Data(data)) if data.id > 0 => Ok(data.id),
        _ => Err(invalid()),
    }
}

pub(super) fn participant(v: &p::ChannelParticipant) -> Result<i64, TinkleError> {
    use p::ChannelParticipantRole::*;
    let valid = match v.role() {
        Admin | Owner => v.banned_rights.is_none(),
        Member => v.admin_scopes.is_none() && v.banned_rights.is_none(),
        Banned => v.admin_scopes.is_none() && v.banned_rights.is_some(),
        Unspecified => false,
    };
    if !valid {
        return Err(invalid());
    }
    user_id(v.user.as_ref())
}

fn check_chat(chat: &p::Chat, id: i64, kind: i32) -> Result<(), TinkleError> {
    if chat.chat_id != id
        || chat.chat_type != kind
        || chat.participants_count < 0
        || chat.owner_id < 0
    {
        return Err(invalid());
    }
    Ok(())
}

struct Group {
    ttl_period: i32,
    members: BTreeMap<i64, bool>,
    restrictions: BTreeMap<i64, p::RestrictedUser>,
}

impl Group {
    fn permission(&self, user: i64) -> Result<Fact, TinkleError> {
        let member = self.members.get(&user);
        let restriction = self.restrictions.get(&user);
        if member.is_none() && restriction.is_none() {
            return Err(invalid());
        }
        // Missing member and explicitly disclosed non-admin are distinct.
        let mut bytes = vec![member.map_or(2, |admin| u8::from(*admin))];
        if let Some(row) = restriction {
            bytes.extend(row.encode_to_vec());
        }
        Ok(single(bytes))
    }
}

struct Reader<'a> {
    client: &'a Client,
    owner: i64,
    remaining: usize,
    calls: i32,
}

impl Reader<'_> {
    // Do not wait for a future page to unhide an unroutable ChatChanged.
    // This scan is network-only: ordinary hydration, including a delayed
    // same-ID sidecar, is deliberately incapable of recording this proof.
    async fn discover(
        &mut self,
        mut pos: Position,
        mut unknown: BTreeSet<i64>,
    ) -> Result<Position, TinkleError> {
        let admission = self.client.recipient_admission();
        let caller = self.client.background_clone();
        let revision = caller
            .call_generation
            .as_ref()
            .ok_or_else(invalid)?
            .dialogs
            .revision();
        let mut scan = crate::chats::DialogScan::default();
        let mut routes = BTreeMap::new();
        loop {
            let page: p::GetDialogsResponse =
                self.read(messages::GET_DIALOGS, &scan.request(100)).await?;
            let more = scan.advance(&page)?;
            if page.dialogs.len() > 100 || page.chats.len() > 100 {
                return Err(invalid());
            }
            let mut peers = HashSet::new();
            for dialog in &page.dialogs {
                crate::services::validate_target(dialog.target.as_ref())?;
                crate::chats::validate_read_state(dialog)?;
                if dialog.top_message < 0 || dialog.space_id < 0 || !peers.insert(dialog.target) {
                    return Err(invalid());
                }
            }
            let mut seen = HashSet::new();
            for chat in &page.chats {
                let id = chat.chat_id;
                if id <= 0 || !seen.insert(id) {
                    return Err(invalid());
                }
                if !peers.contains(&Some(p::Target {
                    kind: Some(p::target::Kind::ChatId(id)),
                })) {
                    continue;
                }
                if unknown.remove(&id) || routes.contains_key(&id) {
                    let kind = cached_kind(id, &chat.encode_to_vec()).ok_or_else(invalid)?;
                    check_chat(chat, id, kind)?;
                    if routes
                        .insert(id, kind)
                        .is_some_and(|previous| previous != kind)
                    {
                        return Err(invalid());
                    }
                }
            }
            if unknown.is_empty() || !more || self.calls == 0 {
                break;
            }
        }
        if routes.is_empty() {
            return Err(invalid());
        }
        let owner = self.owner;
        let (live, _waiter) = tokio::sync::oneshot::channel::<()>();
        pos = self
            .client
            .cloud_db(move |db| {
                pos.record_room_routes(db, routes, || {
                    !live.is_closed()
                        && !admission_changed(&admission)
                        && caller.check_owner_read(Some(owner)).is_ok()
                        && caller
                            .call_generation
                            .as_ref()
                            .is_some_and(|g| g.dialogs.revision() == revision)
                })?;
                Ok(pos)
            })
            .await?;
        if !unknown.is_empty() {
            return Err(invalid());
        }
        Ok(pos)
    }

    async fn read<T: Message + Default>(
        &mut self,
        method: &'static str,
        request: &impl Message,
    ) -> Result<T, TinkleError> {
        if self.calls == 0 {
            return Err(invalid());
        }
        self.calls -= 1;
        self.client.check_owner_read(Some(self.owner))?;
        let wire = self
            .client
            .update_rpc(method, request)
            .await
            .map_err(|error| {
                if error.code() == crate::ErrorCode::NotFound {
                    error
                } else {
                    invalid()
                }
            })?;
        self.client.check_owner_read(Some(self.owner))?;
        self.remaining = self.remaining.checked_sub(wire.len()).ok_or_else(invalid)?;
        if wire.len() > 65536 {
            return Err(invalid());
        }
        let rpc = tinkle_sdk_schema::methods::RPC_INVENTORY
            .iter()
            .find(|v| v.path == method)
            .ok_or_else(invalid)?;
        exact_fields(rpc.output_type, &wire)?;
        let value = T::decode(wire.as_slice()).map_err(|_| invalid())?;
        if value.encode_to_vec() != wire {
            return Err(invalid());
        }
        Ok(value)
    }

    async fn basic(&mut self, id: i64, kind: i32) -> Result<Fact, TinkleError> {
        let mut rooms = if kind == 1 {
            let req = p::GetChatsRequest { chat_ids: vec![id] };
            self.read::<p::GetChatsResponse>(messages::GET_CHATS, &req)
                .await?
                .chats
        } else {
            let req = p::GetChannelsRequest {
                channel_ids: vec![id],
            };
            self.read::<p::GetChannelsResponse>(channels::GET_CHANNELS, &req)
                .await?
                .chats
        };
        let [chat] = rooms.as_mut_slice() else {
            return Err(invalid());
        };
        check_chat(chat, id, kind)?;
        // Only the current basic read is installed as a shared metadata row.
        // A matching route alone does not make a partial projection usable.
        let valid = if kind == 1 {
            crate::sending::direct::rooms::title(&chat.title)
        } else {
            crate::sending::direct::rooms::channel_metadata(chat)
        };
        if !valid {
            return Err(invalid());
        }
        // Representation repair owns photo references, never install them from a room hint.
        chat.photo = None;
        let row = crate::cache_projector::encode_chat_row(chat).ok_or_else(invalid)?;
        let mut fact = single(&row.proto);
        fact.chat = Some(row);
        Ok(fact)
    }

    async fn group(&mut self, id: i64) -> Result<Group, TinkleError> {
        let req = p::GetChatDetailsRequest { chat_id: id };
        let r: p::GetChatDetailsResponse = self.read(messages::GET_CHAT_DETAILS, &req).await?;
        let d = r.chat_details.ok_or_else(invalid)?;
        check_chat(d.chat.as_ref().ok_or_else(invalid)?, id, 1)?;
        if d.ttl_period < 0
            || d.participants.len()
                + d.admins.len()
                + d.restricted_users.len()
                + d.invite_links.len()
                > 512
        {
            return Err(invalid());
        }
        let mut members = BTreeMap::new();
        let mut restrictions = BTreeMap::new();
        for v in d.participants {
            if v.user_id <= 0 || members.insert(v.user_id, v.is_admin).is_some() {
                return Err(invalid());
            }
        }
        let mut admins = HashSet::new();
        for v in d.admins {
            if v.user_id <= 0
                || !v.is_admin
                || !admins.insert(v.user_id)
                || members.insert(v.user_id, true) == Some(false)
            {
                return Err(invalid());
            }
        }
        for v in d.restricted_users {
            let mut seen = HashSet::new();
            if v.user_id <= 0
                || v.restricted_scopes.is_empty()
                || v.restricted_scopes
                    .iter()
                    .any(|&s| s <= 0 || !seen.insert(s))
                || restrictions.insert(v.user_id, v).is_some()
            {
                return Err(invalid());
            }
        }
        Ok(Group {
            ttl_period: d.ttl_period,
            members,
            restrictions,
        })
    }

    async fn settings(&mut self, id: i64, kind: i32) -> Result<Fact, TinkleError> {
        let req = p::GetFullChannelRequest { channel_id: id };
        let r: p::GetFullChannelResponse = self.read(channels::GET_FULL_CHANNEL, &req).await?;
        let mut full = r.full_channel.ok_or_else(invalid)?;
        crate::sending::direct::rooms::check_settings(id, &full)?;
        check_chat(&full.chat.take().ok_or_else(invalid)?, id, kind)?;
        // Management-only aliases never belong in a shared settings fingerprint.
        #[cfg(tinkle_channel_usernames)]
        {
            full.usernames = None;
        }
        Ok(single(full.encode_to_vec()))
    }

    async fn permission(&mut self, channel_id: i64, user_id: i64) -> Result<Fact, TinkleError> {
        let req = p::GetParticipantRequest {
            channel_id,
            user_id,
        };
        let r: p::GetParticipantResponse = self.read(channels::GET_PARTICIPANT, &req).await?;
        let mut v = r.participant.ok_or_else(invalid)?;
        if participant(&v)? != user_id {
            return Err(invalid());
        }
        v.user = None;
        Ok(single(v.encode_to_vec()))
    }

    // Never treat a prefix as the end, or an affected ID as a member.
    async fn list(&mut self, id: i64, kind: i32, scope: Scope) -> Result<Fact, TinkleError> {
        let mut ids = BTreeSet::new();
        let mut total = None;
        let mut after = 0;
        for _ in 0..LIST_PAGES {
            let offset = ids.len() as i32;
            let mut add = |v| ids.insert(v).then_some(()).ok_or_else(invalid);
            let count = match (kind, scope) {
                (1, Scope::Members) => {
                    let req = p::GetRoomMembersRequest {
                        target: Some(p::RoomQueryTarget {
                            room: Some(p::room_query_target::Room::ChatId(id)),
                        }),
                        after_user_id: after,
                        limit: SIZE,
                    };
                    let r: p::GetRoomMembersResponse =
                        self.read(messages::GET_ROOM_MEMBERS, &req).await?;
                    tinkle_sdk_schema::room_queries::validate_members_page(&req, &r)
                        .map_err(|_| invalid())?;
                    for v in r.members {
                        add(v.user_id)?;
                    }
                    after = r.next_after_user_id;
                    if after != 0 {
                        continue;
                    }
                    ids.len() as i32
                }
                (2 | 3, Scope::Members) => {
                    let req = p::GetParticipantsRequest {
                        channel_id: id,
                        filter: p::ChannelParticipantFilter::All as i32,
                        query: None,
                        offset,
                        limit: SIZE,
                    };
                    let r: p::GetParticipantsResponse =
                        self.read(channels::GET_PARTICIPANTS, &req).await?;
                    for v in r.participants {
                        add(participant(&v)?)?;
                    }
                    r.count
                }
                (2 | 3, Scope::Requests) => {
                    let req = p::GetJoinRequestsRequest {
                        channel_id: id,
                        offset,
                        limit: SIZE,
                    };
                    let r: p::GetJoinRequestsResponse =
                        self.read(channels::GET_JOIN_REQUESTS, &req).await?;
                    for v in r.requests {
                        add(user_id(v.user.as_ref())?)?;
                    }
                    r.count
                }
                _ => return Err(invalid()),
            };
            let end = ids.len() as i32;
            if end > offset + SIZE
                || !(end..=400).contains(&count)
                || *total.get_or_insert(count) != count
            {
                return Err(invalid());
            }
            if end == count {
                let bytes: Vec<_> = ids.into_iter().flat_map(i64::to_be_bytes).collect();
                let mut fact = single(bytes);
                fact.items = end as u32;
                return Ok(fact);
            }
            if end == offset {
                return Err(invalid());
            }
        }
        Err(invalid())
    }
}
