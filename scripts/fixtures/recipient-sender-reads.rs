mod sender_reads {
    use super::*;
    use rpc::messagesservice::{GET_SCHEDULED_MESSAGES, GET_SEND_STATUS, SEND_MESSAGE};
    use tinkle_sdk_storage::{updates::Acceptances, OutgoingJob, OutgoingState as S};

    const USER: &str = "user:42";
    const ROOM: &str = "target:room:7";
    const RECEIPT: i64 = 501;
    const STATUS: i64 = 502;
    const SCHEDULE: i64 = 503;
    const UNSENT: i64 = 504;
    const JOBS: [(&str, i64); 4] = [
        ("original", RECEIPT),
        ("uncertain", STATUS),
        ("scheduled", SCHEDULE),
        ("unrelated", UNSENT),
    ];

    fn target() -> Option<p::Target> {
        Some(crate::client::parse_target_key(ROOM).unwrap())
    }

    fn payload(key: i64) -> Vec<u8> {
        p::SendMessageRequest {
            target: target(),
            idempotency_key: key,
            message: format!("original {key}"),
            schedule_date: (key == SCHEDULE).then_some(123),
            ..Default::default()
        }
        .encode_to_vec()
    }

    pub(super) async fn prepare(client: &Client) {
        let storage = client.sqlite_storage().unwrap();
        let source = client.cloud_namespace.clone();
        tokio::task::spawn_blocking(move || {
            let scope = storage.capture_message_scope(USER, ROOM).unwrap();
            for (id, key) in JOBS {
                let job = OutgoingJob {
                    job_id: id.into(),
                    source: source.clone(),
                    target_key: ROOM.into(),
                    method: SEND_MESSAGE.into(),
                    payload: payload(key),
                    state: S::Prepared,
                    response: vec![],
                    last_outcome: None,
                    revision: 0,
                    cache_generation: scope.generation(),
                    cache_incarnation: scope.incarnation(),
                };
                storage.insert_outgoing(USER, &job).unwrap();
                // Model interruption after the durable dispatch fence, without sending.
                if key != UNSENT {
                    assert!(storage
                        .transition_outgoing(USER, &job, S::Dispatching, &[])
                        .unwrap());
                }
            }
        })
        .await
        .unwrap();
    }

    fn accepted(key: i64, id: i64) -> Change {
        Change::MessageAccepted(p::MessageAccepted {
            target: target(),
            idempotency_key: key,
            message_id: id,
        })
    }

    pub(super) fn changes() -> Vec<Change> {
        vec![
            accepted(RECEIPT, 5011),
            Change::ScheduledMessagesChanged(p::ScheduledMessagesChanged {
                target: target(),
                message_ids: vec![5013],
            }),
            Change::SendStatusChanged(p::SendStatusChanged {
                target: target(),
                idempotency_key: STATUS,
                revision: 3,
            }),
        ]
    }

    fn status() -> p::SendStatus {
        p::SendStatus {
            target: target(),
            idempotency_key: STATUS,
            revision: 3,
            state: 3,
            retain_until: Some(prost_types::Timestamp {
                seconds: 2_000_000_000,
                nanos: 0,
            }),
            accepted: vec![p::SendReceipt {
                idempotency_key: STATUS,
                message_id: Some(5012),
                album_id: None,
                reference_withheld: Some(false),
            }],
            ..Default::default()
        }
    }

    pub(super) fn answer(method: &str, bytes: &[u8]) -> Option<Vec<u8>> {
        Some(match method {
            SEND_MESSAGE => panic!("unexpected sender dispatch or replay"),
            GET_SEND_STATUS => {
                assert_eq!(
                    bytes,
                    p::GetSendStatusRequest {
                        target: target(),
                        idempotency_key: STATUS,
                    }
                    .encode_to_vec()
                );
                p::GetSendStatusResponse {
                    send_status: Some(status()),
                    ..Default::default()
                }
                .encode_to_vec()
            }
            GET_SCHEDULED_MESSAGES => {
                assert_eq!(
                    bytes,
                    p::GetScheduledMessagesRequest {
                        target: target(),
                        message_ids: vec![5013],
                        ..Default::default()
                    }
                    .encode_to_vec()
                );
                p::GetScheduledMessagesResponse {
                    messages: vec![p::ScheduledMessage {
                        target: target(),
                        message_id: 5013,
                        idempotency_key: SCHEDULE,
                        scheduled_at: Some(prost_types::Timestamp {
                            seconds: 123,
                            nanos: 0,
                        }),
                        state: p::ScheduleState::Delivered as i32,
                        ..Default::default()
                    }],
                }
                .encode_to_vec()
            }
            _ => return None,
        })
    }

    pub(super) async fn verify(client: &Client, db: &rusqlite::Connection, reads: &[String]) {
        assert!(!reads.iter().any(|m| m == SEND_MESSAGE));
        if !reads.is_empty() {
            for method in [GET_SEND_STATUS, GET_SCHEDULED_MESSAGES] {
                assert_eq!(reads.iter().filter(|m| m.as_str() == method).count(), 1);
            }
        }
        type Row = (i64, i64, Vec<u8>, Vec<u8>, Option<Vec<u8>>);
        let source = &client.cloud_namespace;
        for (id, key) in JOBS {
            let (state, revision, request, response, evidence): Row = db
                .query_row(
                    "SELECT state,revision,payload,response,evidence FROM outgoing_jobs
                 LEFT JOIN outgoing_action_evidence_v1 USING(principal,source,job_id)
                 WHERE principal=? AND source=? AND job_id=? AND target_key=? AND method=?",
                    (USER, source, id, ROOM, SEND_MESSAGE),
                    |r| Ok((r.get(0)?, r.get(1)?, r.get(2)?, r.get(3)?, r.get(4)?)),
                )
                .unwrap();
            assert_eq!(request, payload(key));
            if key == UNSENT {
                assert_eq!((state, revision), (S::Prepared as i64, 0));
                assert!(response.is_empty() && evidence.is_none());
                continue;
            }
            assert_eq!((state, revision), (S::Accepted as i64, 2));
            if key == SCHEDULE {
                assert!(response.is_empty() && evidence.is_some());
                continue;
            }
            let message_id = if key == RECEIPT { 5011 } else { 5012 };
            assert_eq!(
                response,
                p::SendMessageResponse {
                    updates: vec![p::Update {
                        change: Some(accepted(key, message_id))
                    }],
                    ..Default::default()
                }
                .encode_to_vec()
            );
            if key == STATUS {
                let evidence = evidence.unwrap();
                let (identity, snapshot) = Acceptances::immediate_evidence(&evidence).unwrap();
                assert_eq!(identity, Some(message_id));
                assert_eq!(snapshot, status().encode_to_vec());
            }
        }
    }
}
