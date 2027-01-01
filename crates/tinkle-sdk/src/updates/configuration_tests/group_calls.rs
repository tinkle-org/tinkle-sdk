use super::*;
use tinkle_sdk_schema::methods::callsservice as rpc;

pub(super) struct Inbox(pub i64);
impl Inbox {
    pub(super) fn answer(&self, r: &RpcRequest) -> Option<Vec<u8>> {
        let at = |seconds| prost_types::Timestamp { seconds, nanos: 0 };
        Some(match r.method.as_str() {
            rpc::LIST_GROUP_CALL_INVITATIONS => {
                let request =
                    p::ListGroupCallInvitationsRequest::decode(r.payload.as_slice()).unwrap();
                assert_eq!(request.page_size, 100);
                assert!(request.page_token.is_empty());
                p::ListGroupCallInvitationsResponse {
                    revision: self.0 as u64,
                    invitations: vec![p::GroupCallInvitation {
                        invitation_id: self.0,
                        group_call_id: 17,
                        inviter_user_id: 70,
                        invitee_user_id: 42,
                        created_at: Some(at(101)),
                        expires_at: Some(at(4_000_000_000)),
                        revision: 1,
                        state: 1,
                    }],
                    ..Default::default()
                }
                .encode_to_vec()
            }
            rpc::GET_GROUP_CALL => {
                assert_eq!(
                    p::GetGroupCallRequest::decode(r.payload.as_slice())
                        .unwrap()
                        .group_call_id,
                    17
                );
                p::GetGroupCallResponse {
                    group_call: Some(p::GroupCall {
                        target: Some(p::RoomQueryTarget {
                            room: Some(p::room_query_target::Room::ChatId(19)),
                        }),
                        group_call_id: 17,
                        title: "Study".into(),
                        revision: 1,
                        creator_user_id: 70,
                        created_at: Some(at(100)),
                        media_kind: 1,
                        settings: Some(Default::default()),
                        participants_revision: 1,
                        state: Some(p::group_call::State::ScheduledFor(at(4_000_000_001))),
                        ..Default::default()
                    }),
                    ..Default::default()
                }
                .encode_to_vec()
            }
            _ => return None,
        })
    }
}

#[tokio::test]
async fn detached_inbox_reinvitation_and_held_withdrawal_never_join_or_ring() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("invitations");
    let mut f = Fixture::with_plan(
        path.to_str().unwrap(),
        4_102_444_800,
        None,
        Plan {
            group_calls: Some(Inbox(8)),
            ordinary: true,
            ..Default::default()
        },
    )
    .await;
    let client = &f.client;
    let observed = |wanted| async move {
        timeout(WAIT, async {
            loop {
                if let Ok(view) = client.local_call_invitations().await {
                    if view
                        .invitations
                        .as_ref()
                        .and_then(|rows| rows.first())
                        .map(|r| r.invitation_id)
                        == wanted
                    {
                        return view;
                    }
                }
                sleep(Duration::from_millis(10)).await;
            }
        })
        .await
        .unwrap()
    };
    let initial = observed(Some(8)).await;
    assert_eq!(initial.invitations.unwrap()[0].call.reminder, Some(false));
    let first = f.client.subscribe_chat_revisions(42).await.unwrap();
    first.next().await.unwrap().unwrap();
    first.stop();
    f.plan.lock().unwrap().group_calls = Some(Inbox(9));
    let generation = f.client.session_generation().unwrap();
    generation.call_visibility.refresh_groups();
    let next = observed(Some(9)).await;
    assert!(next.revision > initial.revision);
    f.plan.lock().unwrap().hold_account = Some(rpc::GET_GROUP_CALL);
    generation.call_visibility.refresh_groups();
    let (req, held) = timeout(WAIT, f.held.recv()).await.unwrap().unwrap();
    assert_eq!(req.method, rpc::GET_GROUP_CALL);
    generation.call_visibility.access.revoke(17);
    assert!(observed(None).await.invitations.is_none());
    held.send(Inbox(9).answer(&req).unwrap()).unwrap();
    timeout(WAIT, async {
        while generation.call_visibility.access.pending() {
            sleep(Duration::from_millis(10)).await
        }
    })
    .await
    .unwrap();
    assert!(f
        .client
        .local_call_invitations()
        .await
        .unwrap()
        .invitations
        .is_none());
    assert!(f
        .plan
        .lock()
        .unwrap()
        .reads
        .iter()
        .filter(|m| m.starts_with("/tinkle.v1.CallsService/"))
        .all(|m| matches!(
            m.as_str(),
            rpc::LIST_CALL_HISTORY
                | rpc::LIST_ACTIVE_CALLS
                | rpc::LIST_GROUP_CALL_INVITATIONS
                | rpc::GET_GROUP_CALL
        )));
    f.stop().await;
}
