// Private loopback only: terminal direct history and a scheduled, empty group.
mod call_reads {
    use super::*;
    use crate::client::cloud::fixture_change;
    use p::call_reference::Kind;
    use rpc::callsservice as calls;

    fn ended() -> p::CallEnded {
        p::CallEnded {
            reason: 1,
            ended_at: Some(prost_types::Timestamp {
                seconds: 120,
                nanos: 0,
            }),
            duration_seconds: Some(15),
        }
    }

    fn direct() -> p::Call {
        let Change::CallChanged(change) = fixture_change(57) else {
            unreachable!()
        };
        let mut call = change.call.unwrap();
        call.state = Some(p::call::State::Ended(ended()));
        call
    }

    fn group() -> p::GroupCall {
        let Change::GroupCallChanged(change) = fixture_change(60) else {
            unreachable!()
        };
        let mut group = change.group_call.unwrap();
        group.participant_count = 0;
        group.state = Some(p::group_call::State::ScheduledFor(prost_types::Timestamp {
            seconds: 4_102_444_800,
            nanos: 0,
        }));
        group
    }

    pub(super) fn changes() -> Vec<Change> {
        let mut changes = vec![
            Change::CallChanged(p::CallChanged {
                call: Some(direct()),
            }),
            Change::GroupCallChanged(p::GroupCallChanged {
                group_call: Some(group()),
            }),
        ];
        changes.extend((61..=65).map(fixture_change));
        changes
    }

    pub(super) fn answer(method: &str, bytes: &[u8]) -> Option<Vec<u8>> {
        let check = |request: Vec<u8>| assert!(bytes == request, "unexpected call selector");
        Some(match method {
            calls::GET_CALL => {
                check(
                    p::GetCallRequest {
                        selector: Some(p::get_call_request::Selector::CallId(7)),
                    }
                    .encode_to_vec(),
                );
                p::GetCallResponse {
                    call: Some(direct()),
                }
                .encode_to_vec()
            }
            calls::GET_GROUP_CALL => {
                check(p::GetGroupCallRequest { group_call_id: 7 }.encode_to_vec());
                p::GetGroupCallResponse {
                    group_call: Some(group()),
                    start_reminder_revision: 2,
                    ..Default::default()
                }
                .encode_to_vec()
            }
            calls::LIST_GROUP_CALLS => {
                // The visible dialog is room 7. The independently disclosed
                // scheduled call with ID 7 belongs to room 3.
                check(
                    p::ListGroupCallsRequest {
                        target: Some(p::RoomQueryTarget {
                            room: Some(p::room_query_target::Room::ChatId(7)),
                        }),
                        page_size: 100,
                        page_token: String::new(),
                    }
                    .encode_to_vec(),
                );
                p::ListGroupCallsResponse {
                    revision: 1,
                    ..Default::default()
                }
                .encode_to_vec()
            }
            calls::LIST_GROUP_CALL_PARTICIPANTS => {
                check(
                    p::ListGroupCallParticipantsRequest {
                        group_call_id: 7,
                        page_size: 100,
                        page_token: String::new(),
                    }
                    .encode_to_vec(),
                );
                p::ListGroupCallParticipantsResponse {
                    participants_revision: 21,
                    ..Default::default()
                }
                .encode_to_vec()
            }
            calls::LIST_CALL_PRESENTATIONS => {
                check(
                    p::ListCallPresentationsRequest {
                        call: Some(p::CallReference {
                            kind: Some(Kind::GroupCallId(7)),
                        }),
                    }
                    .encode_to_vec(),
                );
                p::ListCallPresentationsResponse {
                    revision: 2,
                    presentations: vec![],
                }
                .encode_to_vec()
            }
            calls::LIST_GROUP_CALL_INVITATIONS => {
                check(
                    p::ListGroupCallInvitationsRequest {
                        page_size: 100,
                        page_token: String::new(),
                    }
                    .encode_to_vec(),
                );
                let Change::GroupCallInvitationChanged(change) = fixture_change(62) else {
                    unreachable!()
                };
                p::ListGroupCallInvitationsResponse {
                    invitations: vec![change.invitation.unwrap()],
                    revision: 30,
                    ..Default::default()
                }
                .encode_to_vec()
            }
            calls::LIST_CALL_HISTORY => {
                check(
                    p::ListCallHistoryRequest {
                        page_size: Some(100),
                        page_token: None,
                    }
                    .encode_to_vec(),
                );
                let call = direct();
                p::ListCallHistoryResponse {
                    entries: vec![p::CallHistoryEntry {
                        call: Some(p::CallReference {
                            kind: Some(Kind::CallId(call.call_id)),
                        }),
                        target: Some(p::Target {
                            kind: Some(p::target::Kind::UserId(call.caller_id)),
                        }),
                        direction: 1,
                        media_kind: call.requested_media,
                        created_at: call.created_at,
                        ended: Some(ended()),
                    }],
                    next_page_token: None,
                }
                .encode_to_vec()
            }
            calls::LIST_ACTIVE_CALLS => {
                assert!(bytes.is_empty());
                Vec::new()
            }
            _ => return None,
        })
    }

    pub(super) async fn verify(client: &Client, db: &rusqlite::Connection, reads: &[String]) {
        let mut allowed = vec![
            calls::GET_CALL,
            calls::GET_GROUP_CALL,
            calls::LIST_GROUP_CALL_PARTICIPANTS,
            calls::LIST_CALL_PRESENTATIONS,
            calls::LIST_GROUP_CALL_INVITATIONS,
            calls::LIST_CALL_HISTORY,
            calls::LIST_ACTIVE_CALLS,
        ];
        let dialog: bool = db
            .query_row(
                "SELECT EXISTS(SELECT 1 FROM visible_dialog_heads
                 WHERE principal='user:42' AND kind='room' AND peer_id=7)",
                [],
                |row| row.get(0),
            )
            .unwrap();
        if dialog {
            allowed.push(calls::LIST_GROUP_CALLS);
            let directory = client.local_room_calls(7, false).await.unwrap();
            assert!(directory.calls.unwrap().is_empty());
        }
        assert!(reads
            .iter()
            .filter(|m| m.starts_with("/tinkle.v1.CallsService/"))
            .all(|m| allowed.contains(&m.as_str())));
        for method in allowed {
            assert!(reads.iter().any(|m| m == method), "missing {method}");
        }

        let rows = db
            .prepare(
                "SELECT family,parent,kind,revision,value FROM recipient_calls_v1
             WHERE principal=?1 AND value IS NOT NULL ORDER BY family,parent,kind",
            )
            .unwrap()
            .query_map([format!("user:{OWNER}")], |r| {
                Ok((
                    r.get::<_, i64>(0)?,
                    r.get::<_, i64>(1)?,
                    r.get::<_, i64>(2)?,
                    u64::from_be_bytes(r.get(3)?),
                    r.get::<_, u32>(4)?,
                ))
            })
            .unwrap()
            .collect::<Result<Vec<_>, _>>()
            .unwrap();
        assert_eq!(
            rows,
            [
                (1, 7, 1, 4, 4),
                (2, 7, 1, 5, 1),
                (2, 7, 2, 21, 0),
                (2, 7, 3, 2, 3),
                (2, 7, 4, 2, 0),
                (2, 7, 5, 2, 0),
                (3, 0, 1, 0, 1),
                (4, 0, 1, 30, 0),
            ]
        );
        let display = client.local_call_lists().await.unwrap();
        assert!(display.active.unwrap().is_empty());
        let history = display.history.unwrap();
        assert_eq!(history.len(), 1);
        let row = &history[0];
        assert!(!row.group);
        assert_eq!(
            (row.id, row.peer_id, row.event.as_str()),
            (7, 3, "incoming")
        );
        assert_eq!(
            (row.ended_at_millis, row.duration_seconds),
            (120_000, Some(15))
        );
    }
}
