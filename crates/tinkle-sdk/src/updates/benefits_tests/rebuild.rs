use super::*;
use std::collections::BTreeSet;

#[path = "refund_pages.rs"]
mod refund_pages;

fn refund_hint(n: u32) -> p::Update {
    update(Change::RefundChanged(p::RefundChanged {
        refund_id: format!("r{n}"),
        revision: 3,
    }))
}

fn payment_hint(n: u32) -> p::Update {
    update(Change::PaymentChanged(p::PaymentChanged {
        payment_id: format!("p{n}"),
        revision: 4,
    }))
}

fn ledger_reply(method: &str, payload: &[u8], refunds: &mut BTreeSet<u32>) -> Vec<u8> {
    match method {
        ledger::GET_REFUND => {
            let request = p::GetRefundRequest::decode(payload).unwrap();
            let Some(p::get_refund_request::Lookup::RefundId(id)) = request.lookup else {
                panic!("not an exact refund")
            };
            let n: u32 = id.strip_prefix('r').unwrap().parse().unwrap();
            assert!(n < 18 && refunds.insert(n));
            p::GetRefundResponse {
                refund: Some(p::Refund {
                    refund_id: id,
                    payment_id: format!("p{n}"),
                    state: p::RefundState::Pending as i32,
                    revision: 3,
                }),
            }
            .encode_to_vec()
        }
        ledger::GET_PAYMENT => {
            let request = p::GetPaymentRequest::decode(payload).unwrap();
            let Some(p::get_payment_request::Lookup::PaymentId(id)) = request.lookup else {
                panic!("not an exact payment")
            };
            let n: u32 = id.strip_prefix('p').unwrap().parse().unwrap();
            assert!(n < 18);
            let mut response = row(&id, 4, LAB);
            let Some(p::get_payment_response::Outcome::Payment(payment)) = &mut response.outcome
            else {
                unreachable!()
            };
            payment.refund_id = Some(format!("r{n}"));
            response.encode_to_vec()
        }
        _ => empty_inventory_reply(method, payload).expect("no polling, enumeration or mutation"),
    }
}

async fn finish_with_ledger(
    reader: &Client,
    pos: Position,
    server: &mut Gateway,
    refunds: &mut BTreeSet<u32>,
) -> Result<(), TinkleError> {
    let finish = reader.finish_recipient_scan(pos);
    tokio::pin!(finish);
    loop {
        tokio::select! {
            result = &mut finish => return result,
            (req, tx) = server.next() => {
                let bytes = ledger_reply(&req.method, &req.payload, refunds);
                tx.send(Outcome::Payload(bytes)).unwrap();
            }
        }
    }
}

#[tokio::test]
async fn reset_resumes_retired_refund_batches_without_releasing_or_repeating_the_cut() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("many");
    let open = || Arc::new(Storage::open(path.to_str().unwrap()).unwrap());
    let (client, reader, pass, mut server) = start(open()).await;
    for (after, next, first) in [
        (b"cut".as_slice(), b"half".as_slice(), 0),
        (b"half", b"next", 9),
    ] {
        let (step, ()) = tokio::join!(reader.update_step(&pass, true), async {
            server
                .page(after, next, (first..first + 9).map(refund_hint).collect())
                .await;
            let mut refunds = BTreeSet::new();
            for _ in 0..18 {
                let (req, tx) = server.next().await;
                let bytes = ledger_reply(&req.method, &req.payload, &mut refunds);
                tx.send(Outcome::Payload(bytes)).unwrap();
            }
            assert_eq!(refunds.len(), 9);
        });
        step.unwrap();
    }
    // A rejected page can withdraw, but cannot add a new watch to the reset.
    let (blocked, ()) = tokio::join!(
        reader.update_step(&pass, true),
        server.page(
            b"next",
            b"blocked",
            vec![refund_hint(99), payment_hint(99), p::Update::default()]
        )
    );
    assert!(blocked.is_err());
    server.reset(&reader, &pass).await;
    // Abort after one retirement write in the first chunk. Its siblings
    // must all still be pending, not just the selector that hit the fault.
    let sql = rusqlite::Connection::open(&path).unwrap();
    sql.execute_batch(
        "CREATE TRIGGER fail_retirement BEFORE UPDATE OF confirmed ON recipient_benefits_v1
         WHEN NEW.confirmed=1 AND EXISTS(SELECT 1 FROM recipient_benefits_v1 WHERE confirmed=1)
         BEGIN SELECT RAISE(ABORT,'retirement'); END;",
    )
    .unwrap();
    let pos = reader.position(&pass).await.unwrap();
    let result = finish_with_ledger(&reader, pos, &mut server, &mut BTreeSet::new()).await;
    assert!(matches!(result, Err(TinkleError::CursorStore(_))));
    assert_eq!(counts(&path).1, 0);
    sql.execute_batch("DROP TRIGGER fail_retirement").unwrap();
    drop(sql);
    let pos = reader.position(&pass).await.unwrap();
    let mut refunds = BTreeSet::new();
    let (interrupted, ()) = tokio::join!(reader.finish_recipient_scan(pos), async {
        loop {
            let (req, tx) = server.next().await;
            if counts(&path).1 > 0 {
                assert!(matches!(
                    req.method.as_str(),
                    ledger::GET_REFUND | ledger::GET_PAYMENT | ledger::GET_MY_ENTITLEMENTS
                ));
                assert_eq!(reader.position(&pass).await.unwrap().checkpoint(), None);
                for &n in &refunds {
                    assert!(benefits::observation(&reader, &pass, &refund_hint(n))
                        .await
                        .unwrap()
                        .is_none());
                }
                tx.send(Outcome::Payload(Vec::new())).unwrap();
                break;
            }
            let bytes = ledger_reply(&req.method, &req.payload, &mut refunds);
            tx.send(Outcome::Payload(bytes)).unwrap();
        }
    });
    assert!(interrupted.is_err());
    assert!((15..=30).contains(&counts(&path).1));
    assert!(refunds.len() < 18);
    server.close(client).await;
    drop(reader);

    let (client, reader, pass, mut server) = start(open()).await;
    let pos = reader.position(&pass).await.unwrap();
    assert!(pos.pending() == Pending::Build && pos.checkpoint().is_none());
    finish_with_ledger(&reader, pos, &mut server, &mut refunds)
        .await
        .unwrap();
    assert_eq!(refunds.len(), 18);
    assert_eq!(
        reader.position(&pass).await.unwrap().checkpoint(),
        Some(b"reset".as_slice())
    );
    for n in 0..18 {
        for hint in [refund_hint(n), payment_hint(n)] {
            assert!(benefits::observation(&reader, &pass, &hint)
                .await
                .unwrap()
                .is_some());
        }
    }
    server.close(client).await;
}

fn missing() -> Outcome {
    Outcome::Error(syntra_core::proto::RpcError {
        code: crate::ErrorCode::NotFound as i32,
        message: String::new(),
    })
}

#[tokio::test]
async fn exact_misses_retire_only_their_watches_after_reset_even_with_a_rejected_sibling() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("rooms");
    let open = || Arc::new(Storage::open(path.to_str().unwrap()).unwrap());
    let (client, reader, pass, mut server) = start(open()).await;
    let chat = Room::ChatId(7);
    let channel = Room::ChannelId(7);
    let hints = || vec![refund(), payment(4), status(chat, 1), status(channel, 1)];
    let (step, ()) = tokio::join!(reader.update_step(&pass, true), async {
        server.page(b"cut", b"known", hints()).await;
        coverage(&mut server, END).await;
        refund_read(&mut server).await;
        reply(
            &mut server,
            ledger::GET_PAYMENT,
            lookup(),
            row(PAYMENT, 4, LAB),
        )
        .await;
        room_read(&mut server, chat, 1).await;
        room_read(&mut server, channel, 1).await;
    });
    step.unwrap();
    let (step, ()) = tokio::join!(reader.update_step(&pass, true), async {
        server.page(b"known", b"next", hints()).await;
        coverage(&mut server, END).await;
        server
            .request(ledger::GET_REFUND, refund_lookup())
            .await
            .send(missing())
            .unwrap();
        server
            .request(ledger::GET_PAYMENT, lookup())
            .await
            .send(missing())
            .unwrap();
        server
            .request(
                boosts::GET_BOOST_STATUS,
                p::GetBoostStatusRequest {
                    target: target(chat),
                },
            )
            .await
            .send(missing())
            .unwrap();
        room_read(&mut server, channel, 3).await;
    });
    step.unwrap();
    let scope = reader
        .call_generation
        .as_ref()
        .unwrap()
        .activity
        .boost_status
        .get()
        .unwrap();
    assert!(scope.saw_floor(tinkle_sdk_storage::boosts::Room::Channel(7), 3));
    // A higher aggregate comparison floor is not a display lease.
    let leases: i64 = rusqlite::Connection::open(&path)
        .unwrap()
        .query_row(
            "SELECT count(*) FROM boost_status_v1 WHERE principal=? AND lease IS NOT NULL",
            [USER],
            |r| r.get(0),
        )
        .unwrap();
    assert_eq!(leases, 0);
    let rejected = vec![
        status(chat, 2),
        status(Room::ChannelId(8), 2),
        p::Update::default(),
    ];
    let (step, ()) = tokio::join!(
        reader.update_step(&pass, true),
        server.page(b"next", b"blocked", rejected)
    );
    assert!(step.is_err());
    server.reset(&reader, &pass).await;
    server.close(client).await;
    drop(reader);
    let (client, reader, pass, mut server) = start(open()).await;
    let pos = reader.position(&pass).await.unwrap();
    let (step, ()) = tokio::join!(reader.finish_recipient_scan(pos), async {
        coverage(&mut server, END).await;
        inventory(&mut server).await;
        room_read(&mut server, channel, 3).await;
    });
    step.unwrap();
    for hint in [refund(), payment(4), status(chat, 1)] {
        assert!(benefits::observation(&reader, &pass, &hint)
            .await
            .unwrap()
            .is_none());
    }
    assert_eq!(
        benefits::observation(&reader, &pass, &status(channel, 1))
            .await
            .unwrap(),
        Some((3, "observed".into(), None))
    );
    server.close(client).await;
}

#[tokio::test]
async fn permission_loss_on_either_room_cannot_retire_a_watch_or_release_the_reset() {
    for denied in [Room::ChatId(7), Room::ChannelId(7)] {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("denied");
        let open = || Arc::new(Storage::open(path.to_str().unwrap()).unwrap());
        let (client, reader, pass, mut server) = start(open()).await;
        let rooms = [Room::ChatId(7), Room::ChannelId(7)];
        let (step, ()) = tokio::join!(reader.update_step(&pass, true), async {
            server
                .page(b"cut", b"next", rooms.map(|r| status(r, 1)).to_vec())
                .await;
            coverage(&mut server, END).await;
            for room in rooms {
                room_read(&mut server, room, 1).await;
            }
        });
        step.unwrap();
        server.reset(&reader, &pass).await;
        let pos = reader.position(&pass).await.unwrap();
        let (failed, ()) = tokio::join!(reader.finish_recipient_scan(pos), async {
            coverage(&mut server, END).await;
            inventory(&mut server).await;
            for room in rooms {
                if room == denied {
                    deny(
                        server
                            .request(
                                boosts::GET_BOOST_STATUS,
                                p::GetBoostStatusRequest {
                                    target: target(room),
                                },
                            )
                            .await,
                    );
                    break;
                }
                room_read(&mut server, room, 2).await;
            }
        });
        assert!(failed.is_err());
        server.close(client).await;
        drop(reader);
        let (client, reader, pass, mut server) = start(open()).await;
        let pos = reader.position(&pass).await.unwrap();
        assert!(pos.pending() == Pending::Build && pos.checkpoint().is_none());
        let (step, ()) = tokio::join!(reader.finish_recipient_scan(pos), async {
            coverage(&mut server, END).await;
            inventory(&mut server).await;
            for room in rooms {
                room_read(&mut server, room, 2).await;
            }
        });
        step.unwrap();
        for room in rooms {
            assert_eq!(
                benefits::observation(&reader, &pass, &status(room, 1))
                    .await
                    .unwrap(),
                Some((2, "observed".into(), None))
            );
        }
        server.close(client).await;
    }
}
