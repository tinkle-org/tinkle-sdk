use super::*;
use own_dialog_tests::{connected, deny, fail_checkpoint, Gateway};
use p::{room_query_target::Room, update::Change};
use syntra_core::proto::rpc_result::Outcome;
use tinkle_sdk_schema::methods::{boostsservice as boosts, paymentsservice as ledger};

#[path = "benefits_tests/payments.rs"]
mod payments;
#[path = "benefits_tests/rebuild.rs"]
mod rebuild;

const USER: &str = "user:42";
const LAB: i32 = p::PaymentEnvironment::Lab as i32;
const PAYMENT: &str = "private-payment";
const REFUND: &str = "private-refund";
const END: i64 = 4_000_000_000;

pub(crate) fn empty_inventory_reply(method: &str, payload: &[u8]) -> Option<Vec<u8>> {
    if !payload.is_empty() {
        return None;
    }
    match method {
        ledger::GET_MY_ENTITLEMENTS => Some(
            p::GetMyEntitlementsResponse {
                entitlements: Some(p::MyEntitlements {
                    environment: LAB,
                    revision: 1,
                    ..Default::default()
                }),
                ..Default::default()
            }
            .encode_to_vec(),
        ),
        boosts::GET_MY_BOOSTS => Some(
            p::GetMyBoostsResponse {
                my_boosts: Some(p::MyBoosts {
                    revision: 1,
                    slot: None,
                }),
            }
            .encode_to_vec(),
        ),
        _ => None,
    }
}

pub(super) async fn empty_inventory(server: &mut Gateway) {
    for method in [ledger::GET_MY_ENTITLEMENTS, boosts::GET_MY_BOOSTS] {
        let (req, tx) = server.next().await;
        assert_eq!(req.method, method);
        tx.send(Outcome::Payload(
            empty_inventory_reply(method, &req.payload).unwrap(),
        ))
        .unwrap();
    }
}

async fn start(db: Arc<Storage>) -> (Client, Client, Pass, Gateway) {
    let (client, server) = connected(db.clone()).await;
    let reader = client.own_dialog_scope(42).await.unwrap();
    let pass = Pass {
        principal: USER.into(),
        incarnation: db.principal_cache_incarnation(USER).unwrap(),
        id: 51,
    };
    pass.begin(&db).unwrap();
    let position = reader.position(&pass).await.unwrap();
    if position.pending() == Pending::None && position.checkpoint().is_none() {
        for change in [Transition::Cut(b"cut"), Transition::Scanned] {
            reader
                .position(&pass)
                .await
                .unwrap()
                .commit(&db, change, || true)
                .unwrap();
        }
    }
    (client, reader, pass, server)
}

fn update(change: Change) -> p::Update {
    p::Update {
        change: Some(change),
    }
}

fn payment(revision: u64) -> p::Update {
    update(Change::PaymentChanged(p::PaymentChanged {
        payment_id: PAYMENT.into(),
        revision,
    }))
}

fn refund() -> p::Update {
    update(Change::RefundChanged(p::RefundChanged {
        refund_id: REFUND.into(),
        revision: 3,
    }))
}

fn target(room: Room) -> Option<p::RoomQueryTarget> {
    Some(p::RoomQueryTarget { room: Some(room) })
}

fn status(room: Room, revision: u64) -> p::Update {
    update(Change::BoostStatusChanged(p::BoostStatusChanged {
        target: target(room),
        revision,
    }))
}

fn queue_move(db: &Storage, source: &str) {
    use tinkle_sdk_storage::boosts::Room as Stored;
    db.begin_boost(
        USER,
        source,
        0,
        "move",
        b"original",
        Some(Stored::Group(7)),
        END,
        || true,
    )
    .unwrap();
    db.accept_boost(
        USER,
        source,
        0,
        "move",
        b"original",
        Some(Stored::Channel(7)),
        true,
        None,
        || true,
    )
    .unwrap();
}

#[tokio::test]
async fn boost_hint_during_sqlite_wait_blocks_preparation_and_room_settlement() {
    use super::super::boost_repair::Sweep;
    let dir = tempfile::tempdir().unwrap();
    let file = dir.path().join("boost");
    let db = Arc::new(Storage::open(file.to_str().unwrap()).unwrap());
    let sql = rusqlite::Connection::open(&file).unwrap();
    let (client, reader, pass, mut server) = start(db.clone()).await;
    let source = reader.enrollment_trust().await.outbox_namespace();
    let socket = reader.bound_transfer_generation().unwrap();
    let invalidate = async |revision| {
        timeout(Duration::from_secs(3), async {
            while reader.checkpoint_save.try_lock().is_ok()
                || db.try_capture_live_message_scope(USER).unwrap().is_some()
            {
                tokio::task::yield_now().await;
            }
        })
        .await
        .unwrap();
        socket.profile_hint(&[status(Room::ChatId(7), revision)]);
        sql.execute_batch("ROLLBACK").unwrap();
    };
    let (result, ()) = tokio::join!(
        client.change_boost_assignment(42, 2, p::apply_boosts_request::Assignment::Release(())),
        async {
            let held = server
                .request(boosts::GET_MY_BOOSTS, p::GetMyBoostsRequest {})
                .await;
            sql.execute_batch("BEGIN IMMEDIATE").unwrap();
            let before = p::GetMyBoostsResponse {
                my_boosts: Some(p::MyBoosts {
                    revision: 2,
                    slot: Some(p::BoostSlot {
                        target: target(Room::ChatId(7)),
                        expires_at: END,
                    }),
                }),
            };
            held.send(Outcome::Payload(before.encode_to_vec())).unwrap();
            invalidate(10).await;
        }
    );
    assert!(matches!(result, Err(crate::SendError::ScopeChanged)));
    assert!(db.pending_boost(USER, &source, 0).unwrap().is_none());
    queue_move(&db, &source);
    let mut sweep = Sweep::new(source);
    let (turn, ()) = tokio::join!(sweep.turn(&reader, &pass), async {
        let held = server
            .request(
                boosts::GET_BOOST_STATUS,
                p::GetBoostStatusRequest {
                    target: target(Room::ChatId(7)),
                },
            )
            .await;
        sql.execute_batch("BEGIN IMMEDIATE").unwrap();
        // Match the first hint so the reply reaches the blocked writer.
        // Only the newer hint during that wait should prevent settlement.
        let status = p::GetBoostStatusResponse {
            revision: 10,
            active_boost_count: 1,
            shared_pin_limit: 7,
        };
        held.send(Outcome::Payload(status.encode_to_vec())).unwrap();
        invalidate(11).await;
    });
    assert_eq!(turn.unwrap(), Status::CatchingUp);
    assert_eq!(
        sql.query_row("SELECT count(*) FROM boost_repair_v1", [], |r| r
            .get::<_, i64>(0))
            .unwrap(),
        2
    );
    assert_eq!(
        sql.query_row("SELECT count(*) FROM boost_evidence_v1", [], |r| r
            .get::<_, i64>(0))
            .unwrap(),
        0
    );
    server.close(client).await;
}

#[tokio::test]
async fn boost_selection_failure_reports_backoff_without_aborting_the_scan() {
    use super::super::boost_repair::Sweep;
    let dir = tempfile::tempdir().unwrap();
    let file = dir.path().join("boost");
    let db = Arc::new(Storage::open(file.to_str().unwrap()).unwrap());
    let (client, reader, pass, server) = start(db.clone()).await;
    let source = reader.enrollment_trust().await.outbox_namespace();
    queue_move(&db, &source);
    let sql = rusqlite::Connection::open(&file).unwrap();
    sql.execute_batch(
        "CREATE TRIGGER fail_rotation BEFORE UPDATE ON boost_repair_v1
        BEGIN SELECT RAISE(ABORT,'blocked'); END;",
    )
    .unwrap();
    let mut sweep = Sweep::new(source);
    assert_eq!(sweep.turn(&reader, &pass).await.unwrap(), Status::Failed);
    sql.execute_batch("DROP TRIGGER fail_rotation").unwrap();
    assert_eq!(sweep.turn(&reader, &pass).await.unwrap(), Status::Failed);
    assert!(matches!(pass.progress(&db).unwrap(), Progress::Complete));
    server.close(client).await;
}

#[tokio::test]
async fn boost_room_permission_loss_rotates_and_late_absence_cannot_clear_repair() {
    use super::super::boost_repair::Sweep;
    let dir = tempfile::tempdir().unwrap();
    let file = dir.path().join("boost");
    for (attempt, room) in [Room::ChatId(7), Room::ChannelId(7), Room::ChatId(7)]
        .into_iter()
        .enumerate()
    {
        let db = Arc::new(Storage::open(file.to_str().unwrap()).unwrap());
        let (client, reader, pass, mut server) = start(db.clone()).await;
        let source = reader.enrollment_trust().await.outbox_namespace();
        if attempt == 0 {
            queue_move(&db, &source);
        }
        let mut sweep = Sweep::new(source);
        let (turn, ()) = tokio::join!(sweep.turn(&reader, &pass), async {
            let held = server
                .request(
                    boosts::GET_BOOST_STATUS,
                    p::GetBoostStatusRequest {
                        target: target(room),
                    },
                )
                .await;
            if attempt == 1 {
                reader
                    .bound_transfer_generation()
                    .unwrap()
                    .profile_hint(&[status(room, 9)]);
                held.send(Outcome::Error(syntra_core::proto::RpcError {
                    code: crate::ErrorCode::NotFound as i32,
                    message: String::new(),
                }))
                .unwrap();
            } else {
                deny(held);
            }
        });
        if attempt == 1 {
            assert_eq!(turn.unwrap(), Status::CatchingUp);
        } else {
            assert!(turn.is_err());
        }
        let sql = rusqlite::Connection::open(&file).unwrap();
        assert_eq!(
            sql.query_row("SELECT count(*) FROM boost_repair_v1", [], |r| r
                .get::<_, i64>(0))
                .unwrap(),
            2
        );
        server.close(client).await;
    }
}

#[tokio::test]
async fn boost_status_cooldown_defers_one_repair_without_settling_or_starving_the_other() {
    use super::super::boost_repair::Sweep;
    use tinkle_sdk_storage::boosts::Room as Stored;
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("repair");
    let db = Arc::new(Storage::open(path.to_str().unwrap()).unwrap());
    let (client, reader, pass, mut server) = start(db.clone()).await;
    let source = reader.cloud_namespace.clone();
    queue_move(&db, &source);
    let g = reader.bound_transfer_generation().unwrap();
    let scopes = g.activity.boost_status.get().unwrap();
    assert!(scopes.reserve(Stored::Group(7)));
    let mut sweep = Sweep::new(source.clone());
    assert_eq!(
        timeout(PAGE_TIME, sweep.turn(&reader, &pass))
            .await
            .unwrap()
            .unwrap(),
        Status::CatchingUp
    );
    let (turn, ()) = tokio::join!(
        sweep.turn(&reader, &pass),
        reply(
            &mut server,
            boosts::GET_BOOST_STATUS,
            p::GetBoostStatusRequest {
                target: target(Room::ChannelId(7))
            },
            p::GetBoostStatusResponse {
                revision: 4,
                active_boost_count: 1,
                shared_pin_limit: 8
            }
        )
    );
    assert_eq!(turn.unwrap(), Status::CatchingUp);
    assert_eq!(sweep.turn(&reader, &pass).await.unwrap(), Status::Failed);
    let pending = pass.next_boost_repair(&db, source, 2).unwrap().unwrap();
    assert_eq!(pending.room, Stored::Group(7));
    server.close(client).await;
}

#[tokio::test]
async fn accepted_boost_repairs_both_rooms_despite_failure_and_resumes_without_a_write() {
    use super::super::boost_repair::Sweep;
    let dir = tempfile::tempdir().unwrap();
    let file = dir.path().join("boost");
    let open = || Arc::new(Storage::open(file.to_str().unwrap()).unwrap());
    let db = open();
    let (client, reader, pass, mut server) = start(db.clone()).await;
    let source = reader.enrollment_trust().await.outbox_namespace();
    queue_move(&db, &source);
    let mut sweep = Sweep::new(source.clone());
    for (room, code) in [
        (Room::ChatId(7), crate::ErrorCode::Unavailable),
        (Room::ChannelId(7), crate::ErrorCode::NotFound),
    ] {
        let (turn, ()) = tokio::join!(sweep.turn(&reader, &pass), async {
            let held = server
                .request(
                    boosts::GET_BOOST_STATUS,
                    p::GetBoostStatusRequest {
                        target: target(room),
                    },
                )
                .await;
            held.send(Outcome::Error(syntra_core::proto::RpcError {
                code: code as i32,
                message: "private".into(),
            }))
            .unwrap();
        });
        assert_eq!(turn.unwrap(), Status::CatchingUp);
    }
    assert_eq!(sweep.turn(&reader, &pass).await.unwrap(), Status::Failed);
    server.close(client).await;
    drop(reader);
    drop(db);
    let db = open();
    let (client, reader, pass, mut server) = start(db.clone()).await;
    let mut sweep = Sweep::new(source.clone());
    let (turn, ()) = tokio::join!(
        sweep.turn(&reader, &pass),
        reply(
            &mut server,
            boosts::GET_BOOST_STATUS,
            p::GetBoostStatusRequest {
                target: target(Room::ChatId(7))
            },
            p::GetBoostStatusResponse {
                revision: 2,
                active_boost_count: 0,
                shared_pin_limit: 7
            },
        )
    );
    assert_eq!(turn.unwrap(), Status::CatchingUp);
    assert_eq!(sweep.turn(&reader, &pass).await.unwrap(), Status::CaughtUp);
    assert!(pass.next_boost_repair(&db, source, 2).unwrap().is_none());
    server.close(client).await;
}

fn mixed() -> Vec<p::Update> {
    vec![
        payment(4),
        refund(),
        payment(1),
        update(Change::MyEntitlementsChanged(p::MyEntitlementsChanged {
            revision: 5,
        })),
        update(Change::MyBoostsChanged(p::MyBoostsChanged { revision: 2 })),
        status(Room::ChannelId(7), 9),
        status(Room::ChatId(7), 2),
        status(Room::ChannelId(7), 1),
        update(Change::HistoryChanged(p::HistoryChanged {
            target: Some(parse_target_key("target:room:11").unwrap()),
        })),
    ]
}

fn lookup() -> p::GetPaymentRequest {
    p::GetPaymentRequest {
        lookup: Some(p::get_payment_request::Lookup::PaymentId(PAYMENT.into())),
    }
}

fn row(key: &str, revision: u64, environment: i32) -> p::GetPaymentResponse {
    p::GetPaymentResponse {
        outcome: Some(p::get_payment_response::Outcome::Payment(p::Payment {
            payment_id: key.into(),
            environment,
            revision,
            origin: p::PaymentOrigin::OtherInvoice as i32,
            product_id: "private-product".into(),
            state: p::PaymentState::Succeeded as i32,
            refund_id: Some(REFUND.into()),
            invoice_id: Some("private-invoice".into()),
            ..Default::default()
        })),
        entitlements: None,
    }
}

async fn reply(server: &mut Gateway, method: &str, request: impl Message, response: impl Message) {
    assert!(server
        .request(method, request)
        .await
        .send(Outcome::Payload(response.encode_to_vec()))
        .is_ok());
}

fn covered(end: i64) -> p::GetMyEntitlementsResponse {
    p::GetMyEntitlementsResponse {
        entitlements: Some(p::MyEntitlements {
            environment: LAB,
            revision: 6,
            premium_until: Some(end),
            billing_sources: vec![p::PremiumBillingSource {
                billing_source_id: "private-source".into(),
                product_id: "private-product".into(),
                origin: p::PaymentOrigin::Play as i32,
                state: p::PremiumSourceState::Covered as i32,
                covered_until: Some(end),
                ..Default::default()
            }],
            ..Default::default()
        }),
        ..Default::default()
    }
}

async fn coverage(server: &mut Gateway, end: i64) {
    reply(
        server,
        ledger::GET_MY_ENTITLEMENTS,
        p::GetMyEntitlementsRequest {},
        covered(end),
    )
    .await;
}

fn refund_lookup() -> p::GetRefundRequest {
    p::GetRefundRequest {
        lookup: Some(p::get_refund_request::Lookup::RefundId(REFUND.into())),
    }
}

async fn refund_read(server: &mut Gateway) {
    refund_state(server, p::RefundState::Pending).await;
}

async fn refund_state(server: &mut Gateway, state: p::RefundState) {
    reply(
        server,
        ledger::GET_REFUND,
        refund_lookup(),
        p::GetRefundResponse {
            refund: Some(p::Refund {
                refund_id: REFUND.into(),
                payment_id: PAYMENT.into(),
                state: state as i32,
                revision: 3,
            }),
        },
    )
    .await;
}

async fn mixed_reads(server: &mut Gateway, last: Option<u64>) {
    server.page(b"cut", b"next", mixed()).await;
    read_known_benefits(server, last).await;
}

async fn read_known_benefits(server: &mut Gateway, last: Option<u64>) {
    coverage(server, END).await;
    refund_read(server).await;
    reply(
        server,
        ledger::GET_PAYMENT,
        lookup(),
        row(PAYMENT, u64::MAX, LAB),
    )
    .await;
    inventory(server).await;
    for (room, revision) in [(Room::ChatId(7), Some(2)), (Room::ChannelId(7), last)] {
        let request = p::GetBoostStatusRequest {
            target: target(room),
        };
        let held = server.request(boosts::GET_BOOST_STATUS, request).await;
        if let Some(revision) = revision {
            let response = p::GetBoostStatusResponse {
                revision,
                active_boost_count: 1,
                shared_pin_limit: 7,
            };
            held.send(Outcome::Payload(response.encode_to_vec()))
                .unwrap();
        } else {
            deny(held);
        }
    }
}

async fn inventory(server: &mut Gateway) {
    reply(
        server,
        boosts::GET_MY_BOOSTS,
        p::GetMyBoostsRequest {},
        p::GetMyBoostsResponse {
            my_boosts: Some(p::MyBoosts {
                revision: 2,
                slot: Some(p::BoostSlot {
                    target: target(Room::ChannelId(7)),
                    expires_at: END,
                }),
            }),
        },
    )
    .await;
}

fn counts(path: &std::path::Path) -> (i64, i64) {
    rusqlite::Connection::open(path)
        .unwrap()
        .query_row(
            "SELECT count(*),sum(confirmed) FROM recipient_benefits_v1
             WHERE principal='user:42' AND length(selector)=32 AND length(floor)=8",
            [],
            |r| Ok((r.get(0)?, r.get(1)?)),
        )
        .unwrap()
}

#[tokio::test]
async fn boost_inventory_rereads_after_an_ambiguous_move_without_retiring_or_replaying_it() {
    use crate::chats::{BoostInventoryState::*, BoostRoom};
    use p::apply_boosts_request::Assignment;
    let dir = tempfile::tempdir().unwrap();
    let db = Arc::new(Storage::open(dir.path().join("inventory").to_str().unwrap()).unwrap());
    let (client, reader, pass, mut server) = start(db.clone()).await;
    let g = reader.call_generation.as_ref().unwrap();
    let source = &reader.cloud_namespace;
    let pending = || {
        db.pending_boost(USER, source, pass.incarnation)
            .unwrap()
            .unwrap()
    };
    let changes = client.subscribe_chat_revisions(42).await.unwrap();
    let initial = changes.next().await.unwrap().unwrap();
    let observed = async |room| {
        let revision = changes.next().await.unwrap().unwrap();
        let row = client.local_boost_inventory().await.unwrap();
        assert!(revision.revision > initial.revision);
        assert_eq!(row.revision, revision.revision);
        assert!(matches!(row.state, Assigned { room: actual, .. } if actual == room));
    };
    let exercise = async {
        coverage(&mut server, END).await;
        inventory(&mut server).await;
        observed(BoostRoom::Channel(7)).await;
        let assignment = Assignment::Target(target(Room::ChatId(7)).unwrap());
        let ((), intent) = tokio::join!(
            async {
                let result = client.change_boost_assignment(42, 2, assignment).await;
                assert!(
                    matches!(&result, Err(crate::SendError::Rpc(e)) if e.code() == crate::ErrorCode::Aborted),
                    "{result:?}"
                );
            },
            async {
                inventory(&mut server).await;
                let (request, reply) = server.next().await;
                let intent = pending();
                assert_eq!(request.method, boosts::APPLY_BOOSTS);
                assert_eq!(request.payload, intent.1);
                let withdrawal = changes.next().await.unwrap().unwrap();
                let row = client.local_boost_inventory().await.unwrap();
                assert_eq!(row.revision, withdrawal.revision);
                assert_eq!(row.state, Unknown);
                reply
                    .send(Outcome::Error(syntra_core::proto::RpcError {
                        code: crate::ErrorCode::Aborted as i32,
                        message: String::new(),
                    }))
                    .unwrap();
                intent
            }
        );
        coverage(&mut server, END).await;
        reply(
            &mut server,
            boosts::GET_MY_BOOSTS,
            p::GetMyBoostsRequest {},
            p::GetMyBoostsResponse {
                my_boosts: Some(p::MyBoosts {
                    revision: 3,
                    slot: Some(p::BoostSlot {
                        target: target(Room::ChatId(7)),
                        expires_at: END,
                    }),
                }),
            },
        )
        .await;
        observed(BoostRoom::Group(7)).await;
        assert!(pending() == intent);
        changes.stop();
    };
    timeout(Duration::from_secs(10), async {
        tokio::select! {
            _ = reader.inventory_loop(g, 42) => panic!("inventory reader retired"),
            _ = exercise => (),
        }
    })
    .await
    .unwrap();
    server.close(client).await;
}

#[tokio::test]
async fn boost_inventory_denial_withdraws_without_confirming_an_empty_slot() {
    let dir = tempfile::tempdir().unwrap();
    let db = Arc::new(Storage::open(dir.path().join("inventory").to_str().unwrap()).unwrap());
    let (client, reader, _, mut server) = start(db.clone()).await;
    let source = &reader.cloud_namespace;
    let g = reader.call_generation.as_ref().unwrap();
    let previous = tinkle_sdk_storage::boosts::Inventory {
        revision: 8,
        coverage_revision: 6,
        slot: Some(tinkle_sdk_storage::boosts::InventorySlot {
            expires_at: END,
            target: None,
        }),
    };
    db.boost_inventory_read(USER, source)
        .unwrap()
        .commit(&db, previous, || true)
        .unwrap();
    let check = async {
        coverage(&mut server, END).await;
        let request = server
            .request(boosts::GET_MY_BOOSTS, p::GetMyBoostsRequest {})
            .await;
        assert_eq!(
            db.local_boost_inventory(USER, source).unwrap(),
            Some(previous)
        );
        deny(request);
        while db.local_boost_inventory(USER, source).unwrap().is_some() {
            sleep(Duration::from_millis(5)).await;
        }
        assert!(db.pending_boost(USER, source, 0).unwrap().is_none());
    };
    timeout(PAGE_TIME, async {
        tokio::select! {
            _ = reader.inventory_loop(g, 42) => panic!("inventory reader retired"),
            _ = check => (),
        }
    })
    .await
    .unwrap();
    server.close(client).await;
}

#[tokio::test]
async fn boost_inventory_failed_coverage_withdrawal_blocks_even_offline_reads() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("cache");
    let db = Arc::new(Storage::open(path.to_str().unwrap()).unwrap());
    let (client, reader, _, mut server) = start(db.clone()).await;
    let g = reader.call_generation.as_ref().unwrap();
    let scope = g.inventory.get().unwrap();
    let source = &reader.cloud_namespace;
    db.boost_inventory_read(USER, source)
        .unwrap()
        .commit(
            &db,
            tinkle_sdk_storage::boosts::Inventory {
                revision: 7,
                coverage_revision: 3,
                slot: None,
            },
            || true,
        )
        .unwrap();
    let sql = rusqlite::Connection::open(&path).unwrap();
    sql.execute_batch(
        "CREATE TRIGGER refuse_coverage BEFORE UPDATE ON boost_inventory_v1
        BEGIN SELECT RAISE(ABORT,'failed'); END;",
    )
    .unwrap();
    timeout(PAGE_TIME, async {
        tokio::select! {
            _ = reader.inventory_loop(g, 42) => panic!("inventory reader retired"),
            _ = async {
                coverage(&mut server, END).await;
                scope.withdrawal_failed().await;
            } => (),
        }
    })
    .await
    .unwrap();
    sql.execute_batch("DROP TRIGGER refuse_coverage").unwrap();
    scope.invalidate(0, 6);
    assert!(scope.pending_for(USER));
    client.close().await;
    assert!(client.local_boost_inventory().await.is_err());
    server.close(client).await;
}

#[tokio::test]
async fn boost_inventory_coalesces_hints_and_retains_failed_withdrawal_across_rebind() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("inventory");
    let db = Arc::new(Storage::open(path.to_str().unwrap()).unwrap());
    let (client, reader, pass, server) = start(db.clone()).await;
    let source = reader.cloud_namespace.clone();
    let scope = reader
        .call_generation
        .as_ref()
        .unwrap()
        .inventory
        .get()
        .unwrap();
    let prior = tinkle_sdk_storage::boosts::Inventory {
        revision: 7,
        coverage_revision: 3,
        slot: None,
    };
    db.boost_inventory_read(USER, &source)
        .unwrap()
        .commit(&db, prior, || true)
        .unwrap();
    let sql = rusqlite::Connection::open(&path).unwrap();
    sql.execute_batch(
        "CREATE TRIGGER refuse_inventory BEFORE UPDATE ON boost_inventory_v1
        BEGIN SELECT RAISE(ABORT,'failed'); END;",
    )
    .unwrap();
    scope.invalidate(8, 0);
    timeout(PAGE_TIME, scope.withdrawal_failed()).await.unwrap();
    assert!(client.local_boost_inventory().await.is_err());
    let rebound = client.bind_inventory(db.clone(), USER, pass.incarnation);
    assert!(Arc::ptr_eq(scope, &rebound));
    assert!(rebound.pending_for(USER));
    sql.execute_batch("DROP TRIGGER refuse_inventory").unwrap();
    rebound.invalidate(9, 0);
    timeout(PAGE_TIME, async {
        while scope.pending_for(USER) {
            sleep(Duration::from_millis(5)).await;
        }
    })
    .await
    .unwrap();
    assert_eq!(
        client.local_boost_inventory().await.unwrap().state,
        crate::chats::BoostInventoryState::Unknown
    );
    let proof = db.boost_inventory_read(USER, &source).unwrap();
    rebound.invalidate(9, 0);
    rebound.invalidate(8, 0);
    assert!(!scope.pending_for(USER));
    proof
        .commit(
            &db,
            tinkle_sdk_storage::boosts::Inventory {
                revision: 9,
                ..prior
            },
            || true,
        )
        .unwrap();
    server.close(client).await;
}

#[tokio::test]
async fn benefits_mixed_rollback_reopen() {
    use crate::chats::{BoostInventoryState, BoostRoom};
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("cache");
    let open = || Arc::new(Storage::open(path.to_str().unwrap()).unwrap());
    let db = open();
    let (client, reader, pass, mut server) = start(db.clone()).await;
    let sql = rusqlite::Connection::open(&path).unwrap();
    fail_checkpoint(&sql);
    let (step, ()) = tokio::join!(
        reader.update_step(&pass, true),
        mixed_reads(&mut server, Some(9))
    );
    assert!(matches!(step, Err(TinkleError::CursorStore(_))));
    assert_eq!(
        client.local_boost_inventory().await.unwrap().state,
        BoostInventoryState::Unknown
    );
    sql.execute_batch("DROP TRIGGER fail_cut").unwrap();
    drop(sql);
    server.close(client).await;
    drop((reader, db));
    assert_eq!(counts(&path), (6, 0));
    let db = open();
    let (client, reader, pass, mut server) = start(db.clone()).await;
    let pos = reader.position(&pass).await.unwrap();
    assert_eq!(pos.checkpoint(), Some(b"cut".as_slice()));
    assert!(pos.targets(&db).unwrap().is_empty());
    let changes = client.subscribe_chat_revisions(42).await.unwrap();
    let initial = changes.next().await.unwrap().unwrap();
    let (step, ()) = tokio::join!(
        reader.update_step(&pass, true),
        mixed_reads(&mut server, Some(9))
    );
    assert!(matches!(step, Ok(Step::Rescan)));
    let committed = client.local_boost_inventory().await.unwrap();
    assert!(committed.revision > initial.revision);
    assert_eq!(
        changes.next().await.unwrap().unwrap().revision,
        committed.revision
    );
    assert_eq!(
        committed.state,
        BoostInventoryState::Assigned {
            owner_revision: 2,
            expires_at: END,
            room: BoostRoom::Channel(7),
        }
    );
    changes.stop();
    server.close(client).await;
    drop((reader, db));
    assert_eq!(counts(&path), (6, 6));
    let db = open();
    let (client, reader, pass, mut server) = start(db.clone()).await;
    let pos = reader.position(&pass).await.unwrap();
    assert_eq!(pos.checkpoint(), Some(b"next".as_slice()));
    assert_eq!(
        client.local_boost_inventory().await.unwrap().state,
        committed.state
    );
    assert_eq!(pos.targets(&db).unwrap(), ["target:room:11"]);
    let (step, ()) = tokio::join!(reader.update_step(&pass, false), async {
        server.page(b"next", b"late", vec![payment(1)]).await;
        let stale = row(PAYMENT, 5, LAB);
        reply(&mut server, ledger::GET_PAYMENT, lookup(), stale).await;
    });
    assert!(step.is_err());
    assert_eq!(counts(&path), (6, 5));
    server.reset(&reader, &pass).await;
    assert_eq!(
        client.local_boost_inventory().await.unwrap().state,
        BoostInventoryState::Unknown
    );
    assert_eq!(counts(&path), (6, 0));
    server.close(client).await;
}

#[tokio::test]
async fn owner_inventory_build_precedes_poll_and_cannot_be_released_by_discovery_alone() {
    use crate::chats::BoostInventoryState::{Ineligible, Unknown};
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("baseline");
    let db = Arc::new(Storage::open(path.to_str().unwrap()).unwrap());
    let (client, mut server) = connected(db.clone()).await;
    let mut reader = client.own_dialog_scope(42).await.unwrap();
    reader.foreground_sync = tokio::sync::watch::channel(Mode::Committed).0;
    let manager = reader.live_mgr().await.unwrap();
    let pass = Pass {
        principal: USER.into(),
        incarnation: 0,
        id: 62,
    };
    pass.begin(&db).unwrap();
    let (cut, ()) = tokio::join!(
        reader.begin_updates(&pass, &manager),
        reply(
            &mut server,
            GET_UPDATE_STATE,
            p::GetUpdateStateRequest {},
            p::GetUpdateStateResponse {
                state: Some(p::UpdateState {
                    checkpoint: b"next".as_slice().into()
                })
            }
        )
    );
    assert!(cut.unwrap().is_none());
    let g = reader.call_generation.as_ref().unwrap();
    let (discovery, ()) = tokio::join!(
        reader.cloud_discover(&pass, DialogScan::default(), g.dialogs.revision(), 0),
        async {
            server
                .dialogs(None)
                .await
                .send(Outcome::Payload(Vec::new()))
                .unwrap();
        }
    );
    assert!(discovery.unwrap().is_none());
    let deployment = reader.recipient_deployment().await.unwrap();
    let raw = pass.position(&db, &deployment).unwrap();
    assert!(raw.commit(&db, Transition::Scanned, || true).is_err());
    let changes = client.subscribe_chat_revisions(42).await.unwrap();
    let initial = changes.next().await.unwrap().unwrap().revision;
    let sql = rusqlite::Connection::open(&path).unwrap();
    fail_checkpoint(&sql);
    let pos = reader.position(&pass).await.unwrap();
    let (release, ()) = tokio::join!(
        reader.finish_recipient_scan(pos),
        empty_inventory(&mut server)
    );
    assert!(matches!(release, Err(TinkleError::CursorStore(_))));
    let unknown = client.local_boost_inventory().await.unwrap();
    assert_eq!(unknown.state, Unknown);
    assert_eq!(unknown.revision, initial);
    assert_eq!(reader.position(&pass).await.unwrap().checkpoint(), None);
    sql.execute_batch("DROP TRIGGER fail_cut").unwrap();
    let pos = reader.position(&pass).await.unwrap();
    let (release, ()) = tokio::join!(reader.finish_recipient_scan(pos), async {
        let coverage = server
            .request(ledger::GET_MY_ENTITLEMENTS, p::GetMyEntitlementsRequest {})
            .await;
        coverage
            .send(Outcome::Payload(
                empty_inventory_reply(ledger::GET_MY_ENTITLEMENTS, &[]).unwrap(),
            ))
            .unwrap();
        let slot = server
            .request(boosts::GET_MY_BOOSTS, p::GetMyBoostsRequest {})
            .await;
        assert!(matches!(
            reader.update_step(&pass, false).await,
            Ok(Step::Scan)
        ));
        assert_eq!(client.local_boost_inventory().await.unwrap().state, Unknown);
        slot.send(Outcome::Payload(
            empty_inventory_reply(boosts::GET_MY_BOOSTS, &[]).unwrap(),
        ))
        .unwrap();
    });
    release.unwrap();
    let confirmed = client.local_boost_inventory().await.unwrap();
    assert_eq!(confirmed.state, Ineligible { owner_revision: 1 });
    assert_eq!(
        changes.next().await.unwrap().unwrap().revision,
        confirmed.revision
    );
    assert!(confirmed.revision > initial);
    assert_eq!(
        reader.position(&pass).await.unwrap().checkpoint(),
        Some(b"next".as_slice())
    );
    server.reset(&reader, &pass).await;
    assert_eq!(client.local_boost_inventory().await.unwrap().state, Unknown);
    assert!(changes.next().await.unwrap().unwrap().revision > confirmed.revision);
    changes.stop();
    server.close(client).await;
    drop((changes, manager, reader, sql, db));

    // Resume the actual bound build in a fresh database connection and pass.
    let db = Arc::new(Storage::open(path.to_str().unwrap()).unwrap());
    let (client, mut server) = connected(db.clone()).await;
    let mut reader = client.own_dialog_scope(42).await.unwrap();
    reader.foreground_sync = tokio::sync::watch::channel(Mode::Committed).0;
    let pass = Pass { id: 63, ..pass };
    pass.begin(&db).unwrap();
    let manager = reader.live_mgr().await.unwrap();
    let (pos, _) = reader
        .begin_updates(&pass, &manager)
        .await
        .unwrap()
        .unwrap();
    assert!(pos.pending() == Pending::Build && pos.checkpoint().is_none());
    let g = reader.call_generation.as_ref().unwrap();
    let (scan, ()) = tokio::join!(
        reader.cloud_discover(&pass, DialogScan::default(), g.dialogs.revision(), 0),
        async {
            server
                .dialogs(None)
                .await
                .send(Outcome::Payload(Vec::new()))
                .unwrap();
        }
    );
    assert!(scan.unwrap().is_none());
    let before = client.local_boost_inventory().await.unwrap();
    assert_eq!(before.state, Unknown);
    let pos = reader.position(&pass).await.unwrap();
    let (entered, release) = reader.pause_cache_write();
    let mut pending = Box::pin(reader.finish_recipient_scan(pos));
    tokio::select! {
        result = &mut pending => panic!("premature release: {result:?}"),
        () = async {
            empty_inventory(&mut server).await;
            timeout(PAGE_TIME, entered).await.unwrap().unwrap();
        } => (),
    }
    drop(pending);
    release.send(()).unwrap();
    let pos = reader.position(&pass).await.unwrap();
    assert!(pos.pending() == Pending::Build && pos.checkpoint().is_none());
    assert_eq!(client.local_boost_inventory().await.unwrap(), before);
    let (release, ()) = tokio::join!(reader.finish_recipient_scan(pos), async {
        coverage(&mut server, END).await;
        let held = server
            .request(boosts::GET_MY_BOOSTS, p::GetMyBoostsRequest {})
            .await;
        assert!(matches!(
            reader.update_step(&pass, false).await,
            Ok(Step::Scan)
        ));
        assert_eq!(client.local_boost_inventory().await.unwrap(), before);
        held.send(Outcome::Payload(
            p::GetMyBoostsResponse {
                my_boosts: Some(p::MyBoosts {
                    revision: 2,
                    slot: Some(p::BoostSlot {
                        expires_at: END,
                        target: None,
                    }),
                }),
            }
            .encode_to_vec(),
        ))
        .unwrap();
    });
    release.unwrap();
    assert_eq!(
        reader.position(&pass).await.unwrap().checkpoint(),
        Some(b"reset".as_slice())
    );
    assert_eq!(
        client.local_boost_inventory().await.unwrap().state,
        crate::chats::BoostInventoryState::Available {
            owner_revision: 2,
            expires_at: END
        }
    );
    server.close(client).await;
}

#[tokio::test]
async fn benefits_reset_rebuilds_known_ledger_and_both_rooms_before_releasing_the_cut() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("cache");
    let open = || Arc::new(Storage::open(path.to_str().unwrap()).unwrap());
    let (client, reader, pass, mut server) = start(open()).await;
    let (step, ()) = tokio::join!(
        reader.update_step(&pass, true),
        mixed_reads(&mut server, Some(9))
    );
    assert!(matches!(step, Ok(Step::Rescan)));
    server.reset(&reader, &pass).await;
    server.close(client).await;
    drop(reader);

    let (client, reader, pass, mut server) = start(open()).await;
    assert_eq!(counts(&path), (6, 0));
    let changes = client.subscribe_chat_revisions(42).await.unwrap();
    let before = changes.next().await.unwrap().unwrap().revision;
    let pos = reader.position(&pass).await.unwrap();
    assert!(pos.pending() == Pending::Build && pos.checkpoint().is_none());
    assert!(benefits::observation(&reader, &pass, &payment(1))
        .await
        .unwrap()
        .is_none());
    let (failed, ()) = tokio::join!(
        reader.finish_recipient_scan(pos),
        read_known_benefits(&mut server, Some(8))
    );
    assert!(failed.is_err());
    assert_eq!(counts(&path), (6, 0));
    let pos = reader.position(&pass).await.unwrap();
    assert_eq!(pos.checkpoint(), None);
    let (result, ()) = tokio::join!(
        reader.finish_recipient_scan(pos),
        read_known_benefits(&mut server, Some(9))
    );
    result.unwrap();
    let rebuilt = client.local_boost_inventory().await.unwrap();
    assert!(matches!(
        rebuilt.state,
        crate::chats::BoostInventoryState::Assigned {
            owner_revision: 2,
            ..
        }
    ));
    assert!(rebuilt.revision > before);
    assert_eq!(
        changes.next().await.unwrap().unwrap().revision,
        rebuilt.revision
    );
    changes.stop();
    assert_eq!(counts(&path), (6, 6));
    for (hint, revision, state, deadline) in [
        (
            payment(1),
            u64::MAX,
            p::PaymentState::Succeeded.as_str_name(),
            None,
        ),
        (refund(), 3, p::RefundState::Pending.as_str_name(), None),
        (entitlements(6), 6, "covered", Some(END)),
        (status(Room::ChatId(7), 1), 2, "observed", None),
        (status(Room::ChannelId(7), 1), 9, "observed", None),
    ] {
        assert_eq!(
            benefits::observation(&reader, &pass, &hint).await.unwrap(),
            Some((revision, state.into(), deadline))
        );
    }
    assert_eq!(
        reader.position(&pass).await.unwrap().checkpoint(),
        Some(b"reset".as_slice())
    );
    let (step, ()) = tokio::join!(reader.update_step(&pass, true), async {
        let hint = update(Change::MyBoostsChanged(p::MyBoostsChanged { revision: 2 }));
        server.page(b"reset", b"boost", vec![hint]).await;
        coverage(&mut server, END).await;
        inventory(&mut server).await;
    });
    assert!(matches!(step, Ok(Step::Done)));
    assert_eq!(counts(&path), (6, 6));
    assert!(matches!(
        client.local_boost_inventory().await.unwrap().state,
        crate::chats::BoostInventoryState::Assigned {
            owner_revision: 2,
            ..
        }
    ));
    for revision in [u64::MAX - 1, u64::MAX] {
        let (step, ()) = tokio::join!(reader.update_step(&pass, true), async {
            server.page(b"boost", b"refund", vec![refund()]).await;
            refund_read(&mut server).await;
            let payment = row(PAYMENT, revision, LAB);
            reply(&mut server, ledger::GET_PAYMENT, lookup(), payment).await;
        });
        assert_eq!(matches!(step, Ok(Step::Done)), revision == u64::MAX);
    }
    assert_eq!(counts(&path), (6, 6));
    let pos = reader.position(&pass).await.unwrap();
    assert_eq!(pos.checkpoint(), Some(b"refund".as_slice()));
    server.close(client).await;
}

#[tokio::test]
async fn benefits_linked_payment_miss_withdraws_both_observations_across_restart() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("linked");
    let open = || Arc::new(Storage::open(path.to_str().unwrap()).unwrap());
    let (client, reader, pass, mut server) = start(open()).await;
    let (step, ()) = tokio::join!(reader.update_step(&pass, true), async {
        server.page(b"cut", b"next", vec![refund()]).await;
        refund_read(&mut server).await;
        reply(
            &mut server,
            ledger::GET_PAYMENT,
            lookup(),
            row(PAYMENT, 4, LAB),
        )
        .await;
    });
    step.unwrap();
    assert_eq!(counts(&path), (2, 2));
    let (step, ()) = tokio::join!(reader.update_step(&pass, true), async {
        server.page(b"next", b"withheld", vec![refund()]).await;
        refund_read(&mut server).await;
        let held = server.request(ledger::GET_PAYMENT, lookup()).await;
        assert_eq!(counts(&path), (2, 0));
        held.send(Outcome::Error(syntra_core::proto::RpcError {
            code: crate::ErrorCode::NotFound as i32,
            message: String::new(),
        }))
        .unwrap();
    });
    step.unwrap();
    server.close(client).await;
    drop(reader);
    let (client, reader, pass, server) = start(open()).await;
    assert_eq!(
        reader.position(&pass).await.unwrap().checkpoint(),
        Some(b"withheld".as_slice())
    );
    for hint in [payment(4), refund()] {
        assert_eq!(
            benefits::observation(&reader, &pass, &hint).await.unwrap(),
            None
        );
    }
    server.close(client).await;
}

#[tokio::test]
async fn benefits_equal_ledger_revisions_cannot_replace_reopened_identity() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("ledger");
    let open = || Arc::new(Storage::open(path.to_str().unwrap()).unwrap());
    let (client, reader, pass, mut server) = start(open()).await;
    let hints = || vec![refund(), payment(4), entitlements(6)];
    let (first, ()) = tokio::join!(reader.update_step(&pass, true), async {
        server.page(b"cut", b"next", hints()).await;
        coverage(&mut server, END).await;
        refund_read(&mut server).await;
        reply(
            &mut server,
            ledger::GET_PAYMENT,
            lookup(),
            row(PAYMENT, 4, LAB),
        )
        .await;
    });
    first.unwrap();
    server.close(client).await;
    drop(reader);
    let (client, reader, pass, mut server) = start(open()).await;
    for hint in hints() {
        assert!(benefits::observation(&reader, &pass, &hint)
            .await
            .unwrap()
            .is_some());
    }
    for conflict in ["payment", "refund", "coverage", "none"] {
        let (step, ()) = tokio::join!(reader.update_step(&pass, true), async {
            server.page(b"next", b"verified", hints()).await;
            coverage(
                &mut server,
                if conflict == "coverage" { END - 1 } else { END },
            )
            .await;
            refund_state(
                &mut server,
                if conflict == "refund" {
                    p::RefundState::Succeeded
                } else {
                    p::RefundState::Pending
                },
            )
            .await;
            let mut response = row(PAYMENT, 4, LAB);
            if conflict == "payment" {
                let Some(p::get_payment_response::Outcome::Payment(p)) = &mut response.outcome
                else {
                    unreachable!()
                };
                p.product_id = "different".into();
            }
            reply(&mut server, ledger::GET_PAYMENT, lookup(), response).await;
        });
        assert_eq!(step.is_ok(), conflict == "none");
        for hint in hints() {
            assert_eq!(
                benefits::observation(&reader, &pass, &hint)
                    .await
                    .unwrap()
                    .is_some(),
                conflict == "none"
            );
        }
    }
    server.close(client).await;
}

fn entitlements(revision: u64) -> p::Update {
    update(Change::MyEntitlementsChanged(p::MyEntitlementsChanged {
        revision,
    }))
}

#[tokio::test]
async fn benefits_reservation_expires_after_reopen_and_quiet_poll_refreshes_without_checkout() {
    use std::time::{SystemTime, UNIX_EPOCH};
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("quote");
    let open = || Arc::new(Storage::open(path.to_str().unwrap()).unwrap());
    let (client, reader, pass, mut server) = start(open()).await;
    let deadline = SystemTime::now() + Duration::from_secs(4);
    let end = deadline.duration_since(UNIX_EPOCH).unwrap().as_secs() as i64;
    let quote = p::GetMyEntitlementsResponse {
        entitlements: Some(p::MyEntitlements {
            environment: LAB,
            revision: 5,
            checkout_unresolved: true,
            reserved_checkout: Some(p::Invoice {
                origin: p::PaymentOrigin::Play as i32,
                environment: LAB,
                expires_at: end,
                invoice_id: "quote".into(),
                product_id: "subscription".into(),
                amount: None,
            }),
            ..Default::default()
        }),
        ..Default::default()
    };
    let (step, ()) = tokio::join!(reader.update_step(&pass, true), async {
        server.page(b"cut", b"next", vec![entitlements(5)]).await;
        reply(
            &mut server,
            ledger::GET_MY_ENTITLEMENTS,
            p::GetMyEntitlementsRequest {},
            quote,
        )
        .await;
    });
    step.unwrap();
    assert_eq!(
        benefits::observation(&reader, &pass, &entitlements(5))
            .await
            .unwrap(),
        Some((5, "reserved".into(), Some(end)))
    );
    server.close(client).await;
    drop(reader);
    sleep(
        deadline
            .duration_since(SystemTime::now())
            .unwrap_or_default(),
    )
    .await;
    let (client, reader, pass, mut server) = start(open()).await;
    assert_eq!(
        benefits::observation(&reader, &pass, &entitlements(5))
            .await
            .unwrap(),
        None
    );
    assert_eq!(counts(&path), (1, 0));
    let (step, ()) = tokio::join!(reader.update_step(&pass, true), async {
        reply(
            &mut server,
            LIST_UPDATES,
            p::ListUpdatesRequest {
                after_checkpoint: b"next".as_slice().into(),
                limit: LIMIT,
            },
            p::ListUpdatesResponse {
                result: Some(p::list_updates_response::Result::CaughtUp(p::UpdateState {
                    checkpoint: b"fresh".as_slice().into(),
                })),
            },
        )
        .await;
        reply(
            &mut server,
            ledger::GET_MY_ENTITLEMENTS,
            p::GetMyEntitlementsRequest {},
            p::GetMyEntitlementsResponse {
                entitlements: Some(p::MyEntitlements {
                    environment: LAB,
                    revision: 6,
                    ..Default::default()
                }),
                ..Default::default()
            },
        )
        .await;
    });
    step.unwrap();
    assert_eq!(
        benefits::observation(&reader, &pass, &entitlements(6))
            .await
            .unwrap(),
        Some((6, "uncovered".into(), None))
    );
    assert_eq!(
        client.local_boost_inventory().await.unwrap().state,
        crate::chats::BoostInventoryState::Unknown
    );
    server.close(client).await;
}

#[tokio::test]
async fn owner_inventory_page_expires_offline_without_replaying_a_move() {
    use crate::chats::{BoostChange, BoostInventoryState, BoostRoom};
    use std::time::{SystemTime, UNIX_EPOCH};
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("offline");
    let open = || Arc::new(Storage::open(path.to_str().unwrap()).unwrap());
    let db = open();
    let (client, reader, pass, mut server) = start(db.clone()).await;
    let source = reader.cloud_namespace.clone();
    let request = p::ApplyBoostsRequest {
        request_id: "12345678-1234-4234-8234-123456789abc".into(),
        expected_revision: 8,
        assignment: Some(p::apply_boosts_request::Assignment::Target(
            target(Room::ChannelId(7)).unwrap(),
        )),
    };
    db.begin_boost(
        USER,
        &source,
        pass.incarnation,
        &request.request_id,
        &request.encode_to_vec(),
        None,
        END,
        || true,
    )
    .unwrap();
    let retained = db
        .pending_boost(USER, &source, pass.incarnation)
        .unwrap()
        .unwrap();
    let end = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap()
        .as_secs() as i64
        + 4;
    let (step, ()) = tokio::join!(reader.update_step(&pass, true), async {
        server
            .page(
                b"cut",
                b"next",
                vec![update(Change::MyBoostsChanged(p::MyBoostsChanged {
                    revision: u64::MAX,
                }))],
            )
            .await;
        coverage(&mut server, end).await;
        reply(
            &mut server,
            boosts::GET_MY_BOOSTS,
            p::GetMyBoostsRequest {},
            p::GetMyBoostsResponse {
                my_boosts: Some(p::MyBoosts {
                    revision: u64::MAX,
                    slot: Some(p::BoostSlot {
                        expires_at: end,
                        target: target(Room::ChatId(7)),
                    }),
                }),
            },
        )
        .await;
    });
    assert!(matches!(step, Ok(Step::Done)));
    server.close(client).await;
    drop((reader, db));
    let db = open();
    let offline = own_dialog_tests::client(
        crate::session_review_tests::support::config("127.0.0.1:1".parse().unwrap()),
        db.clone(),
        8,
    );
    offline.set_principal_user_id(42).await;
    let changes = offline.subscribe_chat_revisions(42).await.unwrap();
    let initial = changes.next().await.unwrap().unwrap();
    assert_eq!(
        offline.local_boost_inventory().await.unwrap().state,
        BoostInventoryState::Assigned {
            owner_revision: u64::MAX,
            expires_at: end,
            room: BoostRoom::Group(7),
        }
    );
    let expired = timeout(Duration::from_secs(8), changes.next())
        .await
        .unwrap()
        .unwrap()
        .unwrap();
    let local = offline.local_boost_inventory().await.unwrap();
    assert!(expired.revision > initial.revision);
    assert_eq!(expired.revision, local.revision);
    assert_eq!(local.state, BoostInventoryState::Unknown);
    let unresolved = offline.local_boost_change().await.unwrap();
    assert_eq!(unresolved.revision, expired.revision);
    assert_eq!(
        unresolved.pending,
        Some(BoostChange {
            owner_revision: 8,
            destination: Some(BoostRoom::Channel(7)),
        })
    );
    assert!(
        db.pending_boost(USER, &source, pass.incarnation)
            .unwrap()
            .unwrap()
            == retained
    );
    assert!(!offline.is_connected().await);
    changes.stop();
    offline.close().await;
}

#[tokio::test]
async fn owner_inventory_failed_withdrawal_and_same_socket_wipe_block_recovery() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("cache");
    let db = Arc::new(Storage::open(path.to_str().unwrap()).unwrap());
    let (client, reader, pass, mut server) = start(db.clone()).await;
    let scope = reader
        .call_generation
        .as_ref()
        .unwrap()
        .inventory
        .get()
        .unwrap();
    let hint = |revision| update(Change::MyBoostsChanged(p::MyBoostsChanged { revision }));
    let (step, ()) = tokio::join!(reader.update_step(&pass, true), async {
        server.page(b"cut", b"next", vec![hint(1)]).await;
        empty_inventory(&mut server).await;
    });
    step.unwrap();
    let sql = rusqlite::Connection::open(&path).unwrap();
    sql.execute_batch(
        "CREATE TRIGGER refuse_slot BEFORE UPDATE ON boost_inventory_v1
        BEGIN SELECT RAISE(ABORT,'refuse'); END",
    )
    .unwrap();
    let (failed, ()) = tokio::join!(
        reader.update_step(&pass, true),
        server.page(b"next", b"unapplied", vec![hint(3)])
    );
    assert!(failed.is_err());
    timeout(PAGE_TIME, scope.withdrawal_failed()).await.unwrap();
    assert!(client.local_boost_inventory().await.is_err());
    assert_eq!(
        reader.position(&pass).await.unwrap().checkpoint(),
        Some(b"next".as_slice())
    );
    sql.execute_batch("DROP TRIGGER refuse_slot").unwrap();
    db.clear_principal(USER).unwrap();
    let pass = Pass {
        id: 54,
        incarnation: db.principal_cache_incarnation(USER).unwrap(),
        ..pass
    };
    pass.begin(&db).unwrap();
    for change in [Transition::Cut(b"new"), Transition::Scanned] {
        reader
            .position(&pass)
            .await
            .unwrap()
            .commit(&db, change, || true)
            .unwrap();
    }
    let (result, ()) = tokio::join!(
        reader.update_step(&pass, true),
        server.page(b"new", b"blocked", vec![hint(4)])
    );
    assert!(result.is_err());
    assert_eq!(
        reader.position(&pass).await.unwrap().checkpoint(),
        Some(b"new".as_slice())
    );
    server.close(client).await;
}

#[tokio::test]
async fn owner_inventory_denial_at_the_same_revision_withdraws_without_progress() {
    use crate::chats::BoostInventoryState::{Assigned, Unknown};
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("denied");
    let open = || Arc::new(Storage::open(path.to_str().unwrap()).unwrap());
    let (client, reader, pass, mut server) = start(open()).await;
    let hint = update(Change::MyBoostsChanged(p::MyBoostsChanged { revision: 2 }));
    let (step, ()) = tokio::join!(reader.update_step(&pass, true), async {
        server
            .page(b"cut", b"next", vec![hint.clone(), hint.clone()])
            .await;
        coverage(&mut server, END).await;
        inventory(&mut server).await;
    });
    assert!(matches!(step, Ok(Step::Done)));
    let before = client.local_boost_inventory().await.unwrap();
    assert!(matches!(
        before.state,
        Assigned {
            owner_revision: 2,
            ..
        }
    ));
    let changes = client.subscribe_chat_revisions(42).await.unwrap();
    assert_eq!(
        changes.next().await.unwrap().unwrap().revision,
        before.revision
    );
    let (failed, ()) = tokio::join!(reader.update_step(&pass, true), async {
        server.page(b"next", b"forbidden", vec![hint]).await;
        coverage(&mut server, END).await;
        let held = server
            .request(boosts::GET_MY_BOOSTS, p::GetMyBoostsRequest {})
            .await;
        held.send(Outcome::Error(syntra_core::proto::RpcError {
            code: crate::ErrorCode::NotFound as i32,
            message: String::new(),
        }))
        .unwrap();
    });
    assert!(failed.is_err());
    let withdrawn = timeout(PAGE_TIME, changes.next())
        .await
        .unwrap()
        .unwrap()
        .unwrap();
    assert!(withdrawn.revision > before.revision);
    assert_eq!(client.local_boost_inventory().await.unwrap().state, Unknown);
    changes.stop();
    server.close(client).await;
    drop(reader);
    let (client, reader, pass, mut server) = start(open()).await;
    assert_eq!(client.local_boost_inventory().await.unwrap().state, Unknown);
    assert_eq!(
        reader.position(&pass).await.unwrap().checkpoint(),
        Some(b"next".as_slice())
    );
    server.reset(&reader, &pass).await;
    // A support read from another environment cannot reconstruct this owner's slot.
    let mut foreign = covered(END);
    foreign.entitlements.as_mut().unwrap().environment = p::PaymentEnvironment::Production as i32;
    let pos = reader.position(&pass).await.unwrap();
    let (failed, ()) = tokio::join!(
        reader.finish_recipient_scan(pos),
        reply(
            &mut server,
            ledger::GET_MY_ENTITLEMENTS,
            p::GetMyEntitlementsRequest {},
            foreign
        )
    );
    assert!(failed.is_err());
    assert_eq!(reader.position(&pass).await.unwrap().checkpoint(), None);
    let pos = reader.position(&pass).await.unwrap();
    let (failed, ()) = tokio::join!(reader.finish_recipient_scan(pos), async {
        coverage(&mut server, END).await;
        deny(
            server
                .request(boosts::GET_MY_BOOSTS, p::GetMyBoostsRequest {})
                .await,
        );
    });
    assert!(failed.is_err());
    assert!(client.session_state.denied());
    server.close(client).await;
    drop(reader);
    let (client, reader, pass, mut server) = start(open()).await;
    assert_eq!(client.local_boost_inventory().await.unwrap().state, Unknown);
    let pos = reader.position(&pass).await.unwrap();
    assert!(pos.pending() == Pending::Build && pos.checkpoint().is_none());
    let (result, ()) = tokio::join!(reader.finish_recipient_scan(pos), async {
        coverage(&mut server, END).await;
        inventory(&mut server).await;
    });
    result.unwrap();
    assert_eq!(
        client.local_boost_inventory().await.unwrap().state,
        before.state
    );
    assert_eq!(
        reader.position(&pass).await.unwrap().checkpoint(),
        Some(b"reset".as_slice())
    );
    server.close(client).await;
}

#[tokio::test]
async fn owner_inventory_rebuild_rejects_late_reads_and_conflicting_equal_revisions() {
    use crate::chats::BoostInventoryState::Unknown;
    let db = Arc::new(Storage::open_in_memory().unwrap());
    let (client, mut reader, pass, mut server) = start(db.clone()).await;
    reader.foreground_sync = tokio::sync::watch::channel(Mode::Off).0;
    let (step, ()) = tokio::join!(reader.update_step(&pass, true), async {
        server
            .page(
                b"cut",
                b"next",
                vec![update(Change::MyBoostsChanged(p::MyBoostsChanged {
                    revision: 2,
                }))],
            )
            .await;
        coverage(&mut server, END).await;
        inventory(&mut server).await;
    });
    step.unwrap();
    server.reset(&reader, &pass).await;
    let slot = |revision| p::GetMyBoostsResponse {
        my_boosts: Some(p::MyBoosts {
            revision,
            slot: Some(p::BoostSlot {
                expires_at: END,
                target: target(Room::ChatId(7)),
            }),
        }),
    };
    let before = client.local_boost_inventory().await.unwrap();
    assert_eq!(before.state, Unknown);
    for revision in [1, 2, 3] {
        let pos = reader.position(&pass).await.unwrap();
        let (failed, ()) = tokio::join!(reader.finish_recipient_scan(pos), async {
            coverage(&mut server, END).await;
            let held = server
                .request(boosts::GET_MY_BOOSTS, p::GetMyBoostsRequest {})
                .await;
            if revision == 3 {
                // Retiring the admission then restoring the same mode cannot
                // license the old result, even on the same Returning socket.
                reader.foreground_sync.send_replace(Mode::Scan);
                reader.foreground_sync.send_replace(Mode::Off);
            }
            held.send(Outcome::Payload(slot(revision).encode_to_vec()))
                .unwrap();
        });
        assert!(failed.is_err());
        assert_eq!(reader.position(&pass).await.unwrap().checkpoint(), None);
        assert_eq!(client.local_boost_inventory().await.unwrap(), before);
    }
    let pos = reader.position(&pass).await.unwrap();
    let mut rebuild = Box::pin(reader.finish_recipient_scan(pos));
    let held = tokio::select! {
        value = &mut rebuild => panic!("early completion: {value:?}"),
        held = async {
            coverage(&mut server, END).await;
            server.request(boosts::GET_MY_BOOSTS, p::GetMyBoostsRequest {}).await
        } => held,
    };
    drop(rebuild);
    let _ = held.send(Outcome::Payload(slot(3).encode_to_vec()));
    assert_eq!(reader.position(&pass).await.unwrap().checkpoint(), None);
    assert_eq!(client.local_boost_inventory().await.unwrap(), before);
    server.close(client).await;
}

#[tokio::test]
async fn benefits_support_epoch_race() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("cache");
    let (client, reader, pass, mut server) =
        start(Arc::new(Storage::open(path.to_str().unwrap()).unwrap())).await;
    // First race creates the dependency; the second withdraws it again while
    // still unconfirmed. Both replies cover the hint but predate withdrawal.
    for revision in [5, 6] {
        let (step, ()) = tokio::join!(reader.update_step(&pass, true), async {
            server.page(b"cut", b"next", vec![refund()]).await;
            refund_read(&mut server).await;
            let held = server.request(ledger::GET_PAYMENT, lookup()).await;
            let blocked = vec![payment(revision), p::Update::default()];
            let (other, ()) = tokio::join!(
                reader.update_step(&pass, true),
                server.page(b"cut", b"blocked", blocked)
            );
            assert!(other.is_err());
            let late = row(PAYMENT, 7, LAB).encode_to_vec();
            assert!(held.send(Outcome::Payload(late)).is_ok());
        });
        assert!(step.is_err());
        assert_eq!(counts(&path), (2, 0));
    }
    let (step, ()) = tokio::join!(reader.update_step(&pass, true), async {
        let hint = update(Change::MyBoostsChanged(p::MyBoostsChanged { revision: 2 }));
        server.page(b"cut", b"next", vec![hint]).await;
        let held = server
            .request(ledger::GET_MY_ENTITLEMENTS, p::GetMyEntitlementsRequest {})
            .await;
        let newer = update(Change::MyEntitlementsChanged(p::MyEntitlementsChanged {
            revision: 6,
        }));
        let blocked = vec![newer, p::Update::default()];
        let (other, ()) = tokio::join!(
            reader.update_step(&pass, true),
            server.page(b"cut", b"blocked", blocked)
        );
        assert!(other.is_err());
        let late = covered(END).encode_to_vec();
        assert!(held.send(Outcome::Payload(late)).is_ok());
        // The coverage proof was superseded; the owner slot must not be requested.
    });
    assert!(step.is_err());
    assert_eq!(counts(&path), (4, 0));
    let pos = reader.position(&pass).await.unwrap();
    assert_eq!(pos.checkpoint(), Some(b"cut".as_slice()));
    server.close(client).await;
}

#[tokio::test]
async fn benefits_scoped_room_miss_and_equal_revision_conflict_survive_reopen() {
    for absent in [Room::ChatId(7), Room::ChannelId(7)] {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("scoped.sqlite");
        let open = || Arc::new(Storage::open(path.to_str().unwrap()).unwrap());
        let (client, reader, pass, mut server) = start(open()).await;
        let (step, ()) = tokio::join!(
            reader.update_step(&pass, true),
            mixed_reads(&mut server, Some(9))
        );
        assert!(matches!(step, Ok(Step::Rescan)));
        assert_eq!(counts(&path), (6, 6));
        server.close(client).await;
        drop(reader);
        let (client, reader, pass, mut server) = start(open()).await;
        let revision = if matches!(absent, Room::ChatId(_)) {
            2
        } else {
            9
        };
        let other = if revision == 2 {
            Room::ChannelId(7)
        } else {
            Room::ChatId(7)
        };
        let other_revision = if revision == 2 { 10 } else { 3 };
        for count in [None, Some(2), Some(1)] {
            let after: &[u8] = if count.is_none() { b"next" } else { b"miss" };
            let next: &[u8] = if count.is_none() {
                b"miss"
            } else {
                b"repaired"
            };
            let (step, ()) = tokio::join!(reader.update_step(&pass, false), async {
                let mut hints = vec![status(absent, revision)];
                if count.is_none() {
                    hints.push(status(other, other_revision));
                }
                server.page(after, next, hints).await;
                coverage(&mut server, END).await;
                if count.is_none() && matches!(other, Room::ChatId(_)) {
                    room_read(&mut server, other, other_revision).await;
                }
                let request = p::GetBoostStatusRequest {
                    target: target(absent),
                };
                let reply = server.request(boosts::GET_BOOST_STATUS, request).await;
                let outcome = match count {
                    Some(active_boost_count) => Outcome::Payload(
                        p::GetBoostStatusResponse {
                            revision,
                            active_boost_count,
                            shared_pin_limit: 7,
                        }
                        .encode_to_vec(),
                    ),
                    None => Outcome::Error(syntra_core::proto::RpcError {
                        code: crate::ErrorCode::NotFound as i32,
                        message: String::new(),
                    }),
                };
                reply.send(outcome).unwrap();
                if count.is_none() && matches!(other, Room::ChannelId(_)) {
                    room_read(&mut server, other, other_revision).await;
                }
            });
            assert!(!client.session_state.denied());
            assert_eq!(
                benefits::observation(&reader, &pass, &status(other, 1))
                    .await
                    .unwrap(),
                Some((other_revision, "observed".into(), None))
            );
            let position = reader.position(&pass).await.unwrap();
            if count == Some(1) {
                step.unwrap();
                assert_eq!(counts(&path), (6, 6));
                assert_eq!(position.checkpoint(), Some(b"repaired".as_slice()));
            } else {
                assert_eq!(step.is_ok(), count.is_none());
                assert_eq!(counts(&path), if count.is_none() { (6, 5) } else { (6, 4) });
                assert_eq!(position.checkpoint(), Some(b"miss".as_slice()));
                assert!(benefits::observation(&reader, &pass, &status(absent, 1))
                    .await
                    .unwrap()
                    .is_none());
            }
        }
        server.close(client).await;
    }
}

async fn room_read(server: &mut Gateway, room: Room, revision: u64) {
    reply(
        server,
        boosts::GET_BOOST_STATUS,
        p::GetBoostStatusRequest {
            target: target(room),
        },
        p::GetBoostStatusResponse {
            revision,
            active_boost_count: 0,
            shared_pin_limit: 5,
        },
    )
    .await;
}

#[tokio::test]
async fn benefits_denied_or_stale_room() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("cache");
    let db = Arc::new(Storage::open(path.to_str().unwrap()).unwrap());
    let (client, reader, pass, mut server) = start(db.clone()).await;
    let deployment = reader.recipient_deployment().await.unwrap();
    for last in [Some(8), None] {
        let (step, ()) = tokio::join!(
            reader.update_step(&pass, true),
            mixed_reads(&mut server, last)
        );
        assert!(step.is_err());
        assert_eq!(counts(&path), (6, 0));
        let pos = pass.position(&db, &deployment).unwrap();
        assert_eq!(pos.checkpoint(), Some(b"cut".as_slice()));
        assert!(pos.targets(&db).unwrap().is_empty());
    }
    assert!(client.session_state.denied());
    server.close(client).await;
}

#[tokio::test]
async fn benefits_held_read_withdrawal() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("cache");
    let db = Arc::new(Storage::open(path.to_str().unwrap()).unwrap());
    let (client, reader, pass, mut server) = start(db.clone()).await;
    let deployment = reader.recipient_deployment().await.unwrap();
    let (step, ()) = tokio::join!(reader.update_step(&pass, true), async {
        server.page(b"cut", b"one", vec![payment(4)]).await;
        let good = row(PAYMENT, 5, LAB);
        reply(&mut server, ledger::GET_PAYMENT, lookup(), good).await;
    });
    assert!(matches!(step, Ok(Step::Done)));
    assert_eq!(counts(&path), (1, 1));
    let (step, ()) = tokio::join!(reader.update_step(&pass, true), async {
        server.page(b"one", b"two", vec![payment(5)]).await;
        let held = server.request(ledger::GET_PAYMENT, lookup()).await;
        assert_eq!(counts(&path), (1, 0));
        let blocked = vec![p::Update::default(), payment(6)];
        let (other, ()) = tokio::join!(
            reader.update_step(&pass, true),
            server.page(b"one", b"three", blocked)
        );
        assert!(other.is_err());
        let late = row(PAYMENT, 7, LAB).encode_to_vec();
        assert!(held.send(Outcome::Payload(late)).is_ok());
    });
    assert!(step.is_err());
    let (step, ()) = tokio::join!(reader.update_step(&pass, true), async {
        server.page(b"one", b"two", vec![payment(6)]).await;
        deny(server.request(ledger::GET_PAYMENT, lookup()).await);
    });
    assert!(step.is_err());
    assert!(client.session_state.denied());
    server.close(client).await;
    drop((reader, db));
    let db = Storage::open(path.to_str().unwrap()).unwrap();
    let pos = pass.position(&db, &deployment).unwrap();
    assert_eq!(pos.checkpoint(), Some(b"one".as_slice()));
    assert_eq!(counts(&path), (1, 0));
}

#[tokio::test]
async fn benefits_refund_requires_current_payment() {
    let db = Arc::new(Storage::open_in_memory().unwrap());
    let (client, reader, pass, mut server) = start(db).await;
    let (step, ()) = tokio::join!(reader.update_step(&pass, true), async {
        server.page(b"cut", b"one", vec![payment(4)]).await;
        let good = row(PAYMENT, 5, LAB);
        reply(&mut server, ledger::GET_PAYMENT, lookup(), good).await;
    });
    assert!(matches!(step, Ok(Step::Done)));
    for rev in [4, 6] {
        let (step, ()) = tokio::join!(reader.update_step(&pass, true), async {
            server.page(b"one", b"next", vec![refund()]).await;
            refund_read(&mut server).await;
            let linked = row(PAYMENT, rev, LAB);
            reply(&mut server, ledger::GET_PAYMENT, lookup(), linked).await;
        });
        assert_eq!(matches!(step, Ok(Step::Done)), rev == 6);
    }
    let pos = reader.position(&pass).await.unwrap();
    assert_eq!(pos.checkpoint(), Some(b"next".as_slice()));
    server.close(client).await;
}

#[tokio::test]
async fn benefits_owner_partition_and_empty_inventory() {
    let db = Arc::new(Storage::open_in_memory().unwrap());
    let (client, reader, pass, mut server) = start(db.clone()).await;
    let deployment = reader.recipient_deployment().await.unwrap();
    let hint = update(Change::MyBoostsChanged(p::MyBoostsChanged { revision: 5 }));
    let other = Pass {
        principal: "user:43".into(),
        incarnation: db.principal_cache_incarnation("user:43").unwrap(),
        id: 52,
    };
    other.begin(&db).unwrap();
    for change in [Transition::Cut(b"other"), Transition::Scanned] {
        other
            .position(&db, &deployment)
            .unwrap()
            .commit(&db, change, || true)
            .unwrap();
    }
    assert!(reader.update_step(&other, true).await.is_err());
    for environment in [p::PaymentEnvironment::Production as i32, LAB] {
        let (step, ()) = tokio::join!(reader.update_step(&pass, true), async {
            server.page(b"cut", b"next", vec![hint.clone()]).await;
            reply(
                &mut server,
                ledger::GET_MY_ENTITLEMENTS,
                p::GetMyEntitlementsRequest {},
                p::GetMyEntitlementsResponse {
                    entitlements: Some(p::MyEntitlements {
                        environment,
                        revision: 4,
                        checkout_unresolved: true,
                        ..Default::default()
                    }),
                    ..Default::default()
                },
            )
            .await;
            if environment == LAB {
                reply(
                    &mut server,
                    boosts::GET_MY_BOOSTS,
                    p::GetMyBoostsRequest {},
                    p::GetMyBoostsResponse {
                        my_boosts: Some(p::MyBoosts {
                            revision: 6,
                            slot: None,
                        }),
                    },
                )
                .await;
            }
        });
        assert_eq!(matches!(step, Ok(Step::Done)), environment == LAB);
        use crate::chats::BoostInventoryState::*;
        assert_eq!(
            client.local_boost_inventory().await.unwrap().state,
            if environment == LAB {
                Ineligible { owner_revision: 6 }
            } else {
                Unknown
            }
        );
    }
    let pos = other.position(&db, &deployment).unwrap();
    assert_eq!(pos.checkpoint(), Some(b"other".as_slice()));
    server.close(client).await;
}

#[tokio::test]
async fn benefits_reserved_checkout_is_only_an_expiring_quote() {
    let db = Arc::new(Storage::open_in_memory().unwrap());
    let (client, reader, pass, mut server) = start(db).await;
    for (end, unresolved, origin, fence, ok) in [
        (1, true, 1, vec![], false),
        (END, false, 1, vec![], false),
        (END, true, 3, vec![], false),
        (END, true, 1, vec![1], false),
        (END, true, 1, vec![], true),
    ] {
        let hint = update(Change::MyEntitlementsChanged(p::MyEntitlementsChanged {
            revision: 5,
        }));
        let snapshot = p::GetMyEntitlementsResponse {
            entitlements: Some(p::MyEntitlements {
                environment: LAB,
                revision: 5,
                checkout_unresolved: unresolved,
                reserved_checkout: Some(p::Invoice {
                    origin,
                    environment: LAB,
                    expires_at: end,
                    invoice_id: "reservation".into(),
                    product_id: "subscription".into(),
                    amount: None,
                }),
                ..Default::default()
            }),
            checkout_fence: fence.into(),
        };
        let (step, ()) = tokio::join!(reader.update_step(&pass, true), async {
            server.page(b"cut", b"next", vec![hint]).await;
            reply(
                &mut server,
                ledger::GET_MY_ENTITLEMENTS,
                p::GetMyEntitlementsRequest {},
                snapshot,
            )
            .await;
        });
        assert_eq!(matches!(step, Ok(Step::Done)), ok);
        let pos = reader.position(&pass).await.unwrap();
        assert_eq!(
            pos.checkpoint(),
            Some(if ok {
                b"next".as_slice()
            } else {
                b"cut".as_slice()
            })
        );
    }
    server.close(client).await;
}

#[tokio::test]
async fn benefits_exact_ledger_and_expiry() {
    let db = Arc::new(Storage::open_in_memory().unwrap());
    let (client, reader, pass, mut server) = start(db).await;
    for bad in [
        row("foreign", 5, LAB),
        row(PAYMENT, 3, LAB),
        row(PAYMENT, 4, 1),
    ] {
        let (step, ()) = tokio::join!(reader.update_step(&pass, true), async {
            server
                .page(b"cut", b"next", vec![payment(4), payment(1)])
                .await;
            reply(&mut server, ledger::GET_PAYMENT, lookup(), bad).await;
        });
        assert!(step.is_err());
    }
    let (step, ()) = tokio::join!(reader.update_step(&pass, true), async {
        server.page(b"cut", b"next", vec![refund()]).await;
        refund_read(&mut server).await;
        let other = row(PAYMENT, 6, 1);
        reply(&mut server, ledger::GET_PAYMENT, lookup(), other).await;
    });
    assert!(step.is_err());
    let (step, ()) = tokio::join!(reader.update_step(&pass, true), async {
        server.page(b"cut", b"next", mixed()).await;
        coverage(&mut server, 1).await;
    });
    assert!(step.is_err());
    let oversized = (1..=33).map(|n| status(Room::ChatId(n), 1)).collect();
    for entries in [oversized, vec![payment(5), p::Update::default()]] {
        let (step, ()) = tokio::join!(
            reader.update_step(&pass, true),
            server.page(b"cut", b"next", entries)
        );
        assert!(step.is_err());
    }
    let pos = reader.position(&pass).await.unwrap();
    assert_eq!(pos.checkpoint(), Some(b"cut".as_slice()));
    server.close(client).await;
}
