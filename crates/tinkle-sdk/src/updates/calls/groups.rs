//! One complete private collection or room per supervisor turn. No selector
//! originates in a local query. A continuation never survives this turn.
use super::*;
use crate::group_membership::directory::Display;
use p::room_query_target::Room;
use tinkle_sdk_storage::call_lists::groups::Collection;

fn clock() -> Result<i64, TinkleError> {
    i64::try_from(crate::direct_calls::millis()?).map_err(|_| invalid())
}

impl Client {
    pub(crate) async fn pending_group_invite(
        &self,
        owner: i64,
        call: i64,
        id: i64,
        revision: u64,
    ) -> Result<bool, TinkleError> {
        let mut reader = Reader {
            client: self,
            owner,
            remaining: LIMIT,
        };
        let rows = reader.inbox_pages(&[]).await?;
        let principal = format!("user:{owner}");
        inbox(
            rows.clone(),
            &principal,
            BTreeMap::new(),
            &mut Vec::new(),
            false,
        )?;
        let now = clock()?;
        Ok(rows.invitations.into_iter().any(|i| {
            i.group_call_id == call
                && i.invitation_id == id
                && i.revision == revision
                && invitation(i, &principal).is_ok_and(|f| f.expires_ms.is_some_and(|t| t > now))
        }))
    }
}

impl Reader<'_> {
    async fn exact_group(
        &mut self,
        id: i64,
        facts: &mut Vec<Fact>,
    ) -> Result<p::GetGroupCallResponse, TinkleError> {
        let mut r: p::GetGroupCallResponse = self
            .read(
                rpc::GET_GROUP_CALL,
                &p::GetGroupCallRequest { group_call_id: id },
            )
            .await?;
        let call = r
            .group_call
            .as_ref()
            .filter(|c| c.group_call_id == id)
            .ok_or_else(invalid)?;
        let snapshot = group(call)?;
        if snapshot.terminal {
            return Err(invalid());
        }
        facts.push(snapshot);
        facts.push(reminder(&r, call, 0)?);
        // Never retain the predecessor as display data.
        r.last_participant_id = 0;
        Ok(r)
    }

    async fn room_directory(&mut self, room: Room) -> Result<Collection, TinkleError> {
        let target = Some(p::RoomQueryTarget { room: Some(room) });
        let mut req = p::ListGroupCallsRequest {
            target,
            page_token: String::new(),
            page_size: 100,
        };
        let mut all = p::ListGroupCallsResponse::default();
        let mut traversal = pages::Traversal::default();
        let mut last = 0;
        loop {
            let page: p::ListGroupCallsResponse = self.read(rpc::LIST_GROUP_CALLS, &req).await?;
            if page.revision == 0 || all.revision != 0 && page.revision != all.revision {
                return Err(invalid());
            }
            let done = traversal.complete(page.group_calls.len(), &page.next_page_token)?;
            all.revision = page.revision;
            for c in page.group_calls {
                if c.target != target || c.group_call_id <= last || group(&c)?.terminal {
                    return Err(invalid());
                }
                last = c.group_call_id;
                all.group_calls.push(c);
            }
            if done {
                break;
            }
            req.page_token = page.next_page_token;
        }
        let mut display = Display::default();
        let mut facts = Vec::new();
        for c in &all.group_calls {
            let r = self.exact_group(c.group_call_id, &mut facts).await?;
            if r.group_call.as_ref() != Some(c) {
                return Err(invalid());
            }
            display.calls.push(r);
        }
        Ok(Collection {
            revision: all.revision,
            digest: Sha256::digest(all.encode_to_vec()).into(),
            facts,
            body: display.encode_to_vec(),
            expires: clock()? + 300_000,
        })
    }

    async fn private_inbox(&mut self) -> Result<Collection, TinkleError> {
        let rows = self.inbox_pages(&[]).await?;
        let principal = format!("user:{}", self.owner);
        let mut facts = Vec::new();
        inbox(rows.clone(), &principal, BTreeMap::new(), &mut facts, true)?;
        let digest = facts.pop().ok_or_else(invalid)?.digest;
        let mut display = Display::default();
        let now = clock()?;
        let mut expires = now + 300_000;
        for i in rows.invitations {
            let Some(deadline) = invitation(i, &principal)?.expires_ms.filter(|&t| t > now) else {
                continue;
            };
            expires = expires.min(deadline);
            display
                .calls
                .push(self.exact_group(i.group_call_id, &mut facts).await?);
            display.invitations.push(i);
        }
        Ok(Collection {
            revision: rows.revision,
            digest,
            facts,
            body: display.encode_to_vec(),
            expires,
        })
    }
}

#[derive(Default)]
pub(in crate::client::cloud) struct GroupSweep {
    epoch: u64,
    after: Option<i64>,
    due: Option<Instant>,
}

#[cfg(test)]
#[tokio::test]
async fn room_schedule_and_private_inbox_validate_complete_encrypted_pages() {
    use super::super::own_dialog_tests::connected;
    use syntra_core::proto::rpc_result::Outcome;
    let (client, mut server) = connected(Arc::new(Storage::open_in_memory().unwrap())).await;
    let caller = client.own_dialog_scope(42).await.unwrap();
    let mut reader = Reader {
        client: &caller,
        owner: 42,
        remaining: LIMIT,
    };
    let room = Room::ChatId(3);
    let target = Some(p::RoomQueryTarget { room: Some(room) });
    let time = |seconds| prost_types::Timestamp { seconds, nanos: 0 };
    let scheduled = p::GroupCall {
        group_call_id: 7,
        target,
        revision: 3,
        participants_revision: 1,
        settings: Some(Default::default()),
        creator_user_id: 73,
        media_kind: 2,
        created_at: Some(time(100)),
        state: Some(p::group_call::State::ScheduledFor(time(4_000_000_000))),
        ..Default::default()
    };
    let live = p::GroupCall {
        group_call_id: 8,
        state: Some(p::group_call::State::StartedAt(time(101))),
        ..scheduled.clone()
    };
    let exact = |c: &p::GroupCall| p::GetGroupCallResponse {
        group_call: Some(c.clone()),
        start_reminder_enabled: c.group_call_id == 7,
        start_reminder_revision: 4,
        last_participant_id: 998,
    };
    for second in [4, 3] {
        let (result, ()) = tokio::join!(reader.room_directory(room), async {
            for (token, next, revision, c) in
                [("", "next", 3, &scheduled), ("next", "", second, &live)]
            {
                server
                    .request(
                        rpc::LIST_GROUP_CALLS,
                        p::ListGroupCallsRequest {
                            target,
                            page_size: 100,
                            page_token: token.into(),
                        },
                    )
                    .await
                    .send(Outcome::Payload(
                        p::ListGroupCallsResponse {
                            revision,
                            group_calls: vec![c.clone()],
                            next_page_token: next.into(),
                        }
                        .encode_to_vec(),
                    ))
                    .unwrap();
            }
            if second == 3 {
                for c in [&scheduled, &live] {
                    server
                        .request(
                            rpc::GET_GROUP_CALL,
                            p::GetGroupCallRequest {
                                group_call_id: c.group_call_id,
                            },
                        )
                        .await
                        .send(Outcome::Payload(exact(c).encode_to_vec()))
                        .unwrap();
                }
            }
        });
        if second == 4 {
            assert!(result.is_err());
            continue;
        }
        let display = Display::decode(result.unwrap().body.as_slice()).unwrap();
        assert_eq!(display.calls.len(), 2);
        assert!(display.calls[0].start_reminder_enabled);
        assert_eq!(display.calls[0].last_participant_id, 0);
    }
    for invitee_user_id in [71, 42] {
        let invite = p::GroupCallInvitation {
            invitation_id: 18,
            group_call_id: 7,
            inviter_user_id: 73,
            invitee_user_id,
            revision: 1,
            state: 1,
            created_at: Some(time(101)),
            expires_at: Some(time(4_000_000_000)),
        };
        let (result, ()) = tokio::join!(reader.private_inbox(), async {
            server
                .request(
                    rpc::LIST_GROUP_CALL_INVITATIONS,
                    p::ListGroupCallInvitationsRequest {
                        page_token: String::new(),
                        page_size: 100,
                    },
                )
                .await
                .send(Outcome::Payload(
                    p::ListGroupCallInvitationsResponse {
                        revision: 5,
                        invitations: vec![invite],
                        next_page_token: String::new(),
                    }
                    .encode_to_vec(),
                ))
                .unwrap();
            if invitee_user_id == 42 {
                server
                    .request(
                        rpc::GET_GROUP_CALL,
                        p::GetGroupCallRequest { group_call_id: 7 },
                    )
                    .await
                    .send(Outcome::Payload(exact(&scheduled).encode_to_vec()))
                    .unwrap();
            }
        });
        if invitee_user_id == 71 {
            assert!(result.is_err());
            continue;
        }
        let display = Display::decode(result.unwrap().body.as_slice()).unwrap();
        assert_eq!(display.pending().unwrap()[0].invitation_id, 18);
    }
    server.close(client).await;
}
impl GroupSweep {
    pub(in crate::client::cloud) async fn turn(
        &mut self,
        client: &Client,
        pass: &Pass,
    ) -> Result<Status, TinkleError> {
        let socket = client.call_generation.as_ref().ok_or_else(invalid)?;
        let Some(profile) = socket.profile.get() else {
            return Ok(Status::CaughtUp);
        };
        let epoch = socket.call_visibility.group_epoch();
        if self.epoch != epoch {
            *self = Self {
                epoch,
                ..Default::default()
            };
        }
        if self.due.is_some_and(|t| t > Instant::now()) {
            return Ok(Status::CaughtUp);
        }
        let owner = client.check_owner_read(Some(profile.owner))?;
        if pass.principal != format!("user:{owner}")
            || socket.account_incarnation.get() != Some(&pass.incarnation)
        {
            return Err(invalid());
        }
        client.flush_call_access().await?;
        let session = client
            .session_state
            .preference_epoch(socket)
            .ok_or_else(invalid)?
            .0;
        let scope = client.display_call_scope(owner).await?;
        let source = if let Some(after) = self.after {
            let select = scope.clone();
            let Some((id, bytes)) = client
                .cloud_db(move |db| select.next_room(db, after))
                .await?
            else {
                self.after = None;
                self.due = Some(Instant::now() + std::time::Duration::from_secs(60));
                return Ok(Status::CaughtUp);
            };
            self.after = Some(id);
            match p::Chat::decode(bytes.as_slice())
                .ok()
                .filter(|c| c.chat_id == id)
                .map(|c| c.chat_type())
            {
                Some(p::ChatType::Group) => id,
                Some(p::ChatType::Channel) => -id,
                _ => return Ok(Status::CatchingUp),
            }
        } else {
            self.after = Some(0);
            0
        };
        let denied = scope.clone();
        let target = client
            .cloud_db(move |db| scope.directory(db, source))
            .await?;
        let mut reader = Reader {
            client,
            owner,
            remaining: LIMIT,
        };
        let result = timeout(PAGE_TIME, async {
            match source {
                0 => reader.private_inbox().await,
                n if n > 0 => reader.room_directory(Room::ChatId(n)).await,
                n => reader.room_directory(Room::ChannelId(-n)).await,
            }
        })
        .await;
        if client.session_state.denied()
            && matches!(&result,Ok(Err(e)) if matches!(e.code(),crate::ErrorCode::PermissionDenied|crate::ErrorCode::Unauthenticated))
        {
            client
                .withdraw_denied_read(owner, move |db, current| {
                    denied.withdraw_groups(db, current)
                })
                .await?;
            return Err(invalid());
        }
        let collection = result.ok().and_then(Result::ok);
        let caller = client.background_clone();
        let original = socket.clone();
        let (live, _wait) = tokio::sync::oneshot::channel::<()>();
        let saved = client
            .cloud_db(move |db| {
                let current = || {
                    !live.is_closed()
                        && original.call_visibility.group_epoch() == epoch
                        && !original.call_visibility.access.pending()
                        && caller
                            .session_state
                            .preference_epoch(&original)
                            .is_some_and(|v| v.0 == session)
                        && caller.check_cloud_generation().is_ok()
                        && caller.check_owner_read(Some(owner)).is_ok()
                };
                if target.replace(db, collection, current).is_err() {
                    target.replace(db, None, current)?;
                }
                Ok(())
            })
            .await;
        if saved.is_err() {
            client.check_cloud_generation()?;
        }
        Ok(Status::CatchingUp)
    }
}
