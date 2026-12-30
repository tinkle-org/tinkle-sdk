use super::*;

fn ordered(range: std::ops::Range<u32>) -> Vec<u32> {
    let mut ids: Vec<_> = range.collect();
    ids.sort_by_key(u32::to_string);
    ids
}

async fn refund_row(server: &mut Gateway, n: u32, payment: u32) {
    reply(
        server,
        ledger::GET_REFUND,
        p::GetRefundRequest {
            lookup: Some(p::get_refund_request::Lookup::RefundId(format!("r{n}"))),
        },
        p::GetRefundResponse {
            refund: Some(p::Refund {
                refund_id: format!("r{n}"),
                payment_id: format!("p{payment}"),
                state: p::RefundState::Pending as i32,
                revision: 3,
            }),
        },
    )
    .await;
}

enum Last {
    Accept,
    Conflict,
    Deny,
}

// Explicit payments are read before the remaining support keys. Checking
// every request catches both repeated reads and a lost reciprocal check.
async fn payments(server: &mut Gateway, range: std::ops::Range<u32>, last: Last) {
    let ids = ordered(range);
    for &n in &ids {
        let id = format!("p{n}");
        let tx = server
            .request(
                ledger::GET_PAYMENT,
                p::GetPaymentRequest {
                    lookup: Some(p::get_payment_request::Lookup::PaymentId(id.clone())),
                },
            )
            .await;
        let final_read = ids.last() == Some(&n);
        if final_read && matches!(last, Last::Deny) {
            deny(tx);
            return;
        }
        let mut response = row(&id, 4, LAB);
        let Some(p::get_payment_response::Outcome::Payment(payment)) = &mut response.outcome else {
            unreachable!()
        };
        payment.refund_id = Some(if final_read && matches!(last, Last::Conflict) {
            "different".into()
        } else {
            format!("r{n}")
        });
        tx.send(Outcome::Payload(response.encode_to_vec())).unwrap();
    }
}

async fn overlap(server: &mut Gateway, last: Last) {
    let hints = (0..8).map(payment_hint).chain((0..24).map(refund_hint));
    server.page(b"full", b"next", hints.collect()).await;
    for n in ordered(0..24) {
        refund_row(server, n, n).await;
    }
    if matches!(last, Last::Conflict) {
        payments(server, 0..8, last).await;
    } else {
        payments(server, 0..8, Last::Accept).await;
        payments(server, 8..24, last).await;
    }
}

#[tokio::test]
async fn full_refund_page_and_overlapping_payments_commit_once_after_denial_and_reopen() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("full");
    let open = || Arc::new(Storage::open(path.to_str().unwrap()).unwrap());
    let (client, reader, pass, mut server) = start(open()).await;
    let (step, ()) = tokio::join!(reader.update_step(&pass, true), async {
        server
            .page(b"cut", b"full", (0..32).map(refund_hint).collect())
            .await;
        for n in ordered(0..32) {
            refund_row(&mut server, n, n).await;
        }
        assert_eq!(counts(&path), (32, 0));
        payments(&mut server, 0..32, Last::Accept).await;
    });
    step.unwrap();
    assert_eq!(counts(&path), (64, 64));

    let (conflict, ()) = tokio::join!(
        reader.update_step(&pass, true),
        overlap(&mut server, Last::Conflict)
    );
    assert!(conflict.is_err());
    // Primary negatives remain; the unselected support and unrelated watches do not disappear.
    assert_eq!(counts(&path), (64, 32));
    let (denied, ()) = tokio::join!(
        reader.update_step(&pass, true),
        overlap(&mut server, Last::Deny)
    );
    assert!(denied.is_err());
    server.close(client).await;
    drop(reader);

    let (client, reader, pass, mut server) = start(open()).await;
    assert_eq!(
        reader.position(&pass).await.unwrap().checkpoint(),
        Some(b"full".as_slice())
    );
    assert_eq!(counts(&path), (64, 16));
    for n in [0, 8, 23, 24, 31] {
        for hint in [payment_hint(n), refund_hint(n)] {
            assert_eq!(
                benefits::observation(&reader, &pass, &hint)
                    .await
                    .unwrap()
                    .is_some(),
                n >= 24
            );
        }
    }
    let (step, ()) = tokio::join!(
        reader.update_step(&pass, true),
        overlap(&mut server, Last::Accept)
    );
    step.unwrap();
    assert_eq!(counts(&path), (64, 64));
    assert_eq!(
        reader.position(&pass).await.unwrap().checkpoint(),
        Some(b"next".as_slice())
    );
    server.close(client).await;
}

#[tokio::test]
async fn a_competing_binding_during_the_first_payment_prevents_the_second_lookup() {
    let db = Arc::new(Storage::open_in_memory().unwrap());
    let (client, reader, pass, mut server) = start(db.clone()).await;
    let deployment = reader.recipient_deployment().await.unwrap();
    let (step, ()) = tokio::join!(reader.update_step(&pass, true), async {
        server
            .page(b"cut", b"next", vec![refund_hint(0), refund_hint(1)])
            .await;
        refund_row(&mut server, 0, 0).await;
        refund_row(&mut server, 1, 1).await;
        let held = server
            .request(
                ledger::GET_PAYMENT,
                p::GetPaymentRequest {
                    lookup: Some(p::get_payment_request::Lookup::PaymentId("p0".into())),
                },
            )
            .await;
        // The display writer verifies a different underlying transaction
        // after the initial batch fence, before the second lookup.
        let Some(p::get_payment_response::Outcome::Payment(mut other)) =
            row("other", 4, LAB).outcome
        else {
            unreachable!()
        };
        other.refund_id = Some("r1".into());
        let refund = p::Refund {
            refund_id: "r1".into(),
            payment_id: "other".into(),
            state: p::RefundState::Pending as i32,
            revision: 3,
        };
        db.billing_summary_scope(USER, &deployment, "binding", pass.incarnation)
            .unwrap()
            .commit(
                &db,
                (1, 2),
                &p::MyEntitlements {
                    environment: LAB,
                    revision: 1,
                    ..Default::default()
                },
                false,
                Some(&[other]),
                &[refund],
                &[],
                |r| benefits::display_identity(&pass, &deployment, r),
                || true,
            )
            .unwrap();
        let mut response = row("p0", 4, LAB);
        let Some(p::get_payment_response::Outcome::Payment(value)) = &mut response.outcome else {
            unreachable!()
        };
        value.refund_id = Some("r0".into());
        held.send(Outcome::Payload(response.encode_to_vec()))
            .unwrap();
    });
    assert!(step.is_err());
    assert_eq!(
        reader.position(&pass).await.unwrap().checkpoint(),
        Some(b"cut".as_slice())
    );
    assert!(benefits::observation(&reader, &pass, &refund_hint(0))
        .await
        .unwrap()
        .is_none());
    server.close(client).await; // also asserts that no further call was queued
}

#[tokio::test]
async fn two_refunds_cannot_share_a_payment_even_when_it_is_an_explicit_selector() {
    let (client, reader, pass, mut server) =
        start(Arc::new(Storage::open_in_memory().unwrap())).await;
    let (step, ()) = tokio::join!(reader.update_step(&pass, true), async {
        server
            .page(
                b"cut",
                b"invalid",
                vec![payment_hint(0), refund_hint(0), refund_hint(1)],
            )
            .await;
        refund_row(&mut server, 0, 0).await;
        refund_row(&mut server, 1, 0).await;
    });
    assert!(step.is_err());
    assert_eq!(
        reader.position(&pass).await.unwrap().checkpoint(),
        Some(b"cut".as_slice())
    );
    server.close(client).await;
}

#[tokio::test]
async fn full_mixed_page_shares_one_coverage_read_with_reciprocal_payments() {
    let (client, reader, pass, mut server) =
        start(Arc::new(Storage::open_in_memory().unwrap())).await;
    let (step, ()) = tokio::join!(reader.update_step(&pass, true), async {
        let rooms = [Room::ChatId(9), Room::ChannelId(9)];
        let hints = (0..30)
            .map(refund_hint)
            .chain(rooms.map(|room| status(room, 1)));
        server.page(b"cut", b"next", hints.collect()).await;
        coverage(&mut server, END).await;
        for n in ordered(0..30) {
            refund_row(&mut server, n, n).await;
        }
        for room in rooms {
            room_read(&mut server, room, 1).await;
        }
        payments(&mut server, 0..30, Last::Accept).await;
    });
    step.unwrap();
    server.close(client).await;
}
