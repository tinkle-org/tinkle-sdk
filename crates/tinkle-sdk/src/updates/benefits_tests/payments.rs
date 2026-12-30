//! Known LAB selectors only. No discovery, checkout or store operation.
use super::*;

fn quote(invoice: &str) -> p::GetMyEntitlementsResponse {
    p::GetMyEntitlementsResponse {
        entitlements: Some(p::MyEntitlements {
            environment: LAB,
            revision: 5,
            checkout_unresolved: true,
            reserved_checkout: Some(p::Invoice {
                origin: p::PaymentOrigin::Apple as i32,
                environment: LAB,
                expires_at: END,
                invoice_id: invoice.into(),
                product_id: "subscription".into(),
                amount: None,
            }),
            ..Default::default()
        }),
        ..Default::default()
    }
}

fn hints() -> Vec<p::Update> {
    vec![payment(4), refund(), entitlements(5)]
}

async fn ledger_reads(server: &mut Gateway, invoice: &str) {
    reply(
        server,
        ledger::GET_MY_ENTITLEMENTS,
        p::GetMyEntitlementsRequest {},
        quote(invoice),
    )
    .await;
    refund_read(server).await;
    reply(server, ledger::GET_PAYMENT, lookup(), row(PAYMENT, 4, LAB)).await;
}

async fn check_ledger(reader: &Client, pass: &Pass, visible: bool) {
    for (hint, revision, state, end) in [
        (
            payment(4),
            4,
            p::PaymentState::Succeeded.as_str_name(),
            None,
        ),
        (refund(), 3, p::RefundState::Pending.as_str_name(), None),
        (entitlements(5), 5, "reserved", Some(END)),
    ] {
        assert_eq!(
            benefits::observation(reader, pass, &hint).await.unwrap(),
            visible.then(|| (revision, state.into(), end))
        );
    }
}

#[tokio::test]
async fn reserved_ledger_rolls_back_reopens_and_rebuilds_only_the_original_quote() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("ledger");
    let open = || Arc::new(Storage::open(path.to_str().unwrap()).unwrap());
    let (client, reader, pass, mut server) = start(open()).await;
    let sql = rusqlite::Connection::open(&path).unwrap();
    fail_checkpoint(&sql);
    let (failed, ()) = tokio::join!(reader.update_step(&pass, true), async {
        server.page(b"cut", b"next", hints()).await;
        ledger_reads(&mut server, "rolled-back").await;
    });
    assert!(matches!(failed, Err(TinkleError::CursorStore(_))));
    check_ledger(&reader, &pass, false).await;
    sql.execute_batch("DROP TRIGGER fail_cut").unwrap();
    drop(sql);
    server.close(client).await;
    drop(reader);

    let (client, reader, pass, mut server) = start(open()).await;
    check_ledger(&reader, &pass, false).await;
    let (step, ()) = tokio::join!(reader.update_step(&pass, true), async {
        server.page(b"cut", b"next", hints()).await;
        ledger_reads(&mut server, "original").await;
    });
    step.unwrap();
    check_ledger(&reader, &pass, true).await;
    server.reset(&reader, &pass).await;
    server.close(client).await;
    drop(reader);

    let (client, reader, pass, mut server) = start(open()).await;
    for invoice in ["replacement", "original"] {
        let pos = reader.position(&pass).await.unwrap();
        assert!(pos.pending() == Pending::Build && pos.checkpoint().is_none());
        let (step, ()) = tokio::join!(reader.finish_recipient_scan(pos), async {
            ledger_reads(&mut server, invoice).await;
            let held = server
                .request(boosts::GET_MY_BOOSTS, p::GetMyBoostsRequest {})
                .await;
            check_ledger(&reader, &pass, false).await;
            held.send(Outcome::Payload(
                empty_inventory_reply(boosts::GET_MY_BOOSTS, &[]).unwrap(),
            ))
            .unwrap();
        });
        assert_eq!(step.is_ok(), invoice == "original");
        check_ledger(&reader, &pass, invoice == "original").await;
    }
    assert_eq!(
        reader.position(&pass).await.unwrap().checkpoint(),
        Some(b"reset".as_slice())
    );
    server.close(client).await;
    drop(reader);

    let (client, reader, pass, server) = start(open()).await;
    check_ledger(&reader, &pass, true).await;
    let foreign = Pass {
        principal: "user:43".into(),
        ..pass.clone()
    };
    for hint in hints() {
        assert!(benefits::observation(&reader, &foreign, &hint)
            .await
            .is_err());
    }
    server.close(client).await;
    drop(reader);

    // Same account and trust, different ACTIVE installation.
    let db = open();
    let (client, server) = own_dialog_tests::connected_as(db.clone(), 9).await;
    let reader = client.own_dialog_scope(42).await.unwrap();
    pass.begin(&db).unwrap();
    check_ledger(&reader, &pass, false).await;
    server.close(client).await;
}

#[tokio::test]
async fn superseded_or_redirected_refund_cannot_select_a_payment() {
    let (client, reader, pass, mut server) =
        start(Arc::new(Storage::open_in_memory().unwrap())).await;
    let (first, ()) = tokio::join!(reader.update_step(&pass, true), async {
        server.page(b"cut", b"next", hints()).await;
        ledger_reads(&mut server, "original").await;
    });
    first.unwrap();
    for cause in ["redirect", "live", "withdrawal"] {
        let (step, ()) = tokio::join!(reader.update_step(&pass, true), async {
            server.page(b"next", b"blocked", vec![refund()]).await;
            let held = server.request(ledger::GET_REFUND, refund_lookup()).await;
            assert_eq!(
                benefits::observation(&reader, &pass, &refund())
                    .await
                    .unwrap(),
                None
            );
            let payment = match cause {
                "redirect" => "unrelated",
                "live" => {
                    reader
                        .call_generation
                        .as_ref()
                        .unwrap()
                        .billing_hint(&[refund()]);
                    PAYMENT
                }
                _ => {
                    let (other, ()) = tokio::join!(
                        reader.update_step(&pass, true),
                        server.page(b"next", b"rejected", vec![refund(), p::Update::default()])
                    );
                    assert!(other.is_err());
                    PAYMENT
                }
            };
            let response = p::GetRefundResponse {
                refund: Some(p::Refund {
                    refund_id: REFUND.into(),
                    payment_id: payment.into(),
                    state: p::RefundState::Pending as i32,
                    revision: 3,
                }),
            };
            held.send(Outcome::Payload(response.encode_to_vec()))
                .unwrap();
        });
        assert!(step.is_err());
        assert_eq!(
            reader.position(&pass).await.unwrap().checkpoint(),
            Some(b"next".as_slice())
        );
        assert!(benefits::observation(&reader, &pass, &payment(4))
            .await
            .unwrap()
            .is_some());
    }
    for reciprocal in [false, true] {
        let (step, ()) = tokio::join!(reader.update_step(&pass, true), async {
            server.page(b"next", b"recovered", vec![refund()]).await;
            refund_read(&mut server).await;
            let mut response = row(PAYMENT, if reciprocal { 4 } else { 5 }, LAB);
            if !reciprocal {
                let Some(p::get_payment_response::Outcome::Payment(payment)) =
                    &mut response.outcome
                else {
                    unreachable!()
                };
                payment.refund_id = Some("different".into());
            }
            reply(&mut server, ledger::GET_PAYMENT, lookup(), response).await;
        });
        assert_eq!(step.is_ok(), reciprocal);
    }
    check_ledger(&reader, &pass, true).await;
    server.close(client).await;
}

#[tokio::test]
async fn withheld_and_denied_ledger_reads_stay_unknown_after_reopen() {
    for method in [
        ledger::GET_PAYMENT,
        ledger::GET_REFUND,
        ledger::GET_MY_ENTITLEMENTS,
    ] {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("ledger");
        let open = || Arc::new(Storage::open(path.to_str().unwrap()).unwrap());
        let (client, reader, pass, mut server) = start(open()).await;
        let (first, ()) = tokio::join!(reader.update_step(&pass, true), async {
            server.page(b"cut", b"next", hints()).await;
            ledger_reads(&mut server, "original").await;
        });
        first.unwrap();
        for denied in [false, true] {
            let (step, ()) = tokio::join!(reader.update_step(&pass, true), async {
                server.page(b"next", b"blocked", hints()).await;
                let held = if method == ledger::GET_MY_ENTITLEMENTS {
                    server.request(method, p::GetMyEntitlementsRequest {}).await
                } else {
                    reply(
                        &mut server,
                        ledger::GET_MY_ENTITLEMENTS,
                        p::GetMyEntitlementsRequest {},
                        quote("original"),
                    )
                    .await;
                    if method == ledger::GET_REFUND {
                        server.request(method, refund_lookup()).await
                    } else {
                        refund_read(&mut server).await;
                        server.request(method, lookup()).await
                    }
                };
                check_ledger(&reader, &pass, false).await;
                if denied {
                    deny(held);
                } else {
                    held.send(Outcome::Payload(Vec::new())).unwrap();
                }
            });
            assert!(step.is_err());
        }
        server.close(client).await;
        drop(reader);
        let (client, reader, pass, server) = start(open()).await;
        assert_eq!(
            reader.position(&pass).await.unwrap().checkpoint(),
            Some(b"next".as_slice())
        );
        check_ledger(&reader, &pass, false).await;
        server.close(client).await;
    }
}
