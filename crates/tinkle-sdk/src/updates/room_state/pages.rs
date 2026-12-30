use super::*;
use std::collections::BTreeMap;

fn group_row(v: p::Participant, owner: i64) -> RoomRow {
    let role = if v.user_id == owner {
        Role::Owner
    } else if v.is_admin {
        Role::Admin
    } else {
        Role::Member
    };
    RoomRow {
        id: v.user_id,
        role: role as i32,
        ..Default::default()
    }
}

pub(super) fn group(room: &mut RoomProjection, d: p::ChatDetails) -> Result<(), TinkleError> {
    if d.participants.len() + d.admins.len() + d.restricted_users.len() > MAX_ROWS {
        return Err(invalid());
    }
    let owner = room.chat.owner_id;
    let mut rows = BTreeMap::new();
    for v in d.participants {
        if v.user_id <= 0 || rows.insert(v.user_id, group_row(v, owner)).is_some() {
            return Err(invalid());
        }
    }
    let mut admins = HashSet::new();
    for v in d.admins {
        if v.user_id <= 0
            || !v.is_admin
            || !admins.insert(v.user_id)
            || rows
                .insert(v.user_id, group_row(v, owner))
                .is_some_and(|r| r.role() == Role::Member)
        {
            return Err(invalid());
        }
    }
    rows.entry(owner).or_insert(RoomRow {
        id: owner,
        role: Role::Owner as i32,
        ..Default::default()
    });
    let mut restricted = RoomList::default();
    for r in d.restricted_users {
        let mut scopes = HashSet::new();
        if r.user_id <= 0
            || r.restricted_scopes.is_empty()
            || r.restricted_scopes.iter().any(|&n| {
                n == 0 || p::ChatRestrictedScope::try_from(n).is_err() || !scopes.insert(n)
            })
        {
            return Err(invalid());
        }
        let row = RoomRow {
            id: r.user_id,
            role: Role::Banned as i32,
            group: Some(r),
            ..Default::default()
        };
        if rows
            .insert(row.id, row.clone())
            .is_some_and(|v| v.role() != Role::Member)
        {
            return Err(invalid());
        }
        restricted.rows.push(row);
    }
    // Details carries no completeness marker for restricted users.
    room.restricted = (!restricted.rows.is_empty()).then_some(restricted);
    room.exact = rows.into_values().collect();
    Ok(())
}

pub(super) fn participant(v: p::ChannelParticipant, owner: i64) -> Result<RoomRow, TinkleError> {
    let id = rooms::participant(&v)?;
    if (v.role() == Role::Owner) != (id == owner)
        || v.rank.len() > 512
        || v.rank.contains('\0')
        || !v.rank.is_empty() && !matches!(v.role(), Role::Owner | Role::Admin)
    {
        return Err(invalid());
    }
    Ok(RoomRow {
        id,
        role: v.role,
        rank: v.rank,
        rights: v.admin_scopes,
        banned: v.banned_rights,
        ..Default::default()
    })
}

impl Reader<'_> {
    pub(super) async fn advance(&mut self, room: &mut RoomProjection) -> Result<(), TinkleError> {
        let first = !room.more();
        let due = |list: &Option<RoomList>| first || list.as_ref().is_some_and(|v| v.next > 0);
        if room.chat.chat_type == 1 {
            if due(&room.members) {
                let mut list = room.members.take().unwrap_or_default();
                match self.group_members(room, &mut list).await {
                    Ok(()) => room.members = Some(list),
                    Err(_) => {
                        // A private roster refusal also vetoes the incidental
                        // membership and restriction rows in group details.
                        room.exact.clear();
                        room.restricted = None;
                        self.failed = true;
                    }
                }
            }
        } else {
            let settings = room.settings.as_ref().ok_or_else(invalid)?;
            let viewer = room.exact.iter().find(|row| row.id == self.owner);
            let member = viewer.is_some_and(|v| v.role() != Role::Banned);
            let owner =
                viewer.is_some_and(|v| v.role() == Role::Owner && v.id == room.chat.owner_id);
            let rights = viewer
                .filter(|v| v.role() == Role::Admin)
                .and_then(|v| v.rights);
            let restricted = owner || rights.is_some_and(|v| v.manage_participants);
            let requests = owner || rights.is_some_and(|v| v.invite_users);
            if member && settings.can_view_participants {
                for (slot, filter) in [
                    (&mut room.members, Filter::All),
                    (&mut room.restricted, Filter::Banned),
                ] {
                    if due(slot) && (filter == Filter::All || restricted) {
                        let mut list = slot.take().unwrap_or_default();
                        match self
                            .offset(&mut list, Some(filter), room.chat.owner_id)
                            .await
                        {
                            Ok(()) => *slot = Some(list),
                            Err(_) => self.failed = true,
                        }
                    }
                }
            }
            if requests && due(&room.requests) {
                let mut list = room.requests.take().unwrap_or_default();
                match self.offset(&mut list, None, room.chat.owner_id).await {
                    Ok(()) => room.requests = Some(list),
                    Err(_) => self.failed = true,
                }
            }
            // Separate reads have no common cut. Conflicting positive roles
            // cannot establish a management grant, regardless of arrival order.
            let selected: BTreeMap<_, _> = room
                .exact
                .iter()
                .chain(room.restricted.iter().flat_map(|v| &v.rows))
                .map(|v| (v.id, v))
                .collect();
            if room
                .exact
                .iter()
                .chain(room.members.iter().flat_map(|v| &v.rows))
                .any(|row| {
                    selected
                        .get(&row.id)
                        .is_some_and(|selected| *selected != row)
                })
            {
                return Err(invalid());
            }
        }
        // Never silently turn a timed restriction into an unrestricted grant.
        // Expire the whole coupled observation at its first restriction boundary.
        for t in room
            .exact
            .iter()
            .chain(
                [&room.members, &room.restricted]
                    .into_iter()
                    .flatten()
                    .flat_map(|l| &l.rows),
            )
            .filter_map(RoomRow::until)
        {
            if !(0..=253_402_300_799).contains(&t.seconds) || !(0..1_000_000_000).contains(&t.nanos)
            {
                return Err(invalid());
            }
            room.expires = room
                .expires
                .min(t.seconds * 1000 + i64::from(t.nanos / 1_000_000));
        }
        Ok(())
    }

    async fn group_members(
        &mut self,
        room: &RoomProjection,
        list: &mut RoomList,
    ) -> Result<(), TinkleError> {
        let req = p::GetRoomMembersRequest {
            target: Some(p::RoomQueryTarget {
                room: Some(p::room_query_target::Room::ChatId(self.id)),
            }),
            after_user_id: list.next,
            limit: PAGE,
        };
        let r: p::GetRoomMembersResponse = self.read(messages::GET_ROOM_MEMBERS, &req).await?;
        tinkle_sdk_schema::room_queries::validate_members_page(&req, &r).map_err(|_| invalid())?;
        // A terminal continuation proves only the end of that live suffix.
        list.complete = list.next == 0 && r.next_after_user_id == 0;
        for v in r.members {
            let mut row = group_row(v, room.chat.owner_id);
            if let Ok(i) = room.exact.binary_search_by_key(&v.user_id, |r| r.id) {
                let exact = &room.exact[i];
                if exact.group.is_some() && !v.is_admin {
                    row = exact.clone();
                }
                if row.role != exact.role {
                    return Err(invalid());
                }
            }
            list.rows.push(row);
        }
        list.rows.truncate(MAX_ROWS);
        list.next = if list.rows.len() >= MAX_ROWS {
            0
        } else {
            r.next_after_user_id
        };
        Ok(())
    }

    async fn offset(
        &mut self,
        list: &mut RoomList,
        filter: Option<Filter>,
        owner: i64,
    ) -> Result<(), TinkleError> {
        let offset = i32::try_from(list.next).map_err(|_| invalid())?;
        let channel_id = self.id;
        let mut ids: HashSet<_> = list.rows.iter().map(|r| r.id).collect();
        let (count, rows) = if let Some(filter) = filter {
            let req = p::GetParticipantsRequest {
                channel_id,
                filter: filter as i32,
                query: None,
                offset,
                limit: PAGE,
            };
            let r: p::GetParticipantsResponse = self.read(channels::GET_PARTICIPANTS, &req).await?;
            if r.participants.len() > PAGE as usize {
                return Err(invalid());
            }
            let rows = r
                .participants
                .into_iter()
                .map(|v| {
                    let row = participant(v, owner)?;
                    if filter == Filter::Banned && row.role() != Role::Banned {
                        return Err(invalid());
                    }
                    Ok(row)
                })
                .collect::<Result<Vec<_>, _>>()?;
            (r.count, rows)
        } else {
            let req = p::GetJoinRequestsRequest {
                channel_id,
                offset,
                limit: PAGE,
            };
            let r: p::GetJoinRequestsResponse =
                self.read(channels::GET_JOIN_REQUESTS, &req).await?;
            if r.requests.len() > PAGE as usize {
                return Err(invalid());
            }
            let rows = r
                .requests
                .into_iter()
                .map(|v| {
                    Ok(RoomRow {
                        id: rooms::user_id(v.user.as_ref())?,
                        ..Default::default()
                    })
                })
                .collect::<Result<Vec<_>, TinkleError>>()?;
            (r.count, rows)
        };
        let end = offset + rows.len() as i32;
        if count < end
            || rows.is_empty() && end < count
            || rows.iter().any(|v| {
                !ids.insert(v.id) || filter.is_none() && (v.id == owner || v.id == self.owner)
            })
        {
            return Err(invalid());
        }
        // The live count covers this page's cut, not the accumulated prefix.
        list.complete = offset == 0 && end == count;
        list.rows.extend(rows);
        list.rows.truncate(MAX_ROWS);
        list.next = if end < count && list.rows.len() < MAX_ROWS {
            i64::from(end)
        } else {
            0
        };
        Ok(())
    }
}
