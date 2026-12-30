//! Only the encrypted supervisor can populate a private ledger display.
use super::*;
use tinkle_sdk_schema::methods::paymentsservice as rpc;

#[derive(Default)]
pub(super) struct History {
    bad_tail: bool,
    duplicate: bool,
    revision: u64,
    wrong_link: bool,
    omit_second: bool,
    bulk: bool,
}

fn payment(id: &str, revision: u64) -> p::Payment {
    p::Payment {
        payment_id: id.into(),
        origin: p::PaymentOrigin::Play as i32,
        environment: p::PaymentEnvironment::Lab as i32,
        product_id: "monthly".into(),
        state: p::PaymentState::Succeeded as i32,
        amount: Some(p::PaymentAmount {
            currency: "USD".into(),
            minor_units: i64::MAX,
        }),
        billing_source_id: Some("retired".into()),
        refund_id: (id == "second").then(|| "linked".into()),
        revision,
        ..Default::default()
    }
}

impl History {
    pub(super) fn answer(&self, req: &RpcRequest) -> Option<Vec<u8>> {
        match req.method.as_str() {
            rpc::GET_MY_ENTITLEMENTS => {
                assert!(req.payload.is_empty());
                Some(
                    p::GetMyEntitlementsResponse {
                        entitlements: Some(p::MyEntitlements {
                            environment: p::PaymentEnvironment::Lab as i32,
                            revision: 12,
                            checkout_unresolved: true,
                            billing_sources: vec![p::PremiumBillingSource {
                                billing_source_id: "retired".into(),
                                origin: p::PaymentOrigin::Play as i32,
                                product_id: "monthly".into(),
                                state: p::PremiumSourceState::NotCovered as i32,
                                auto_renews: Some(false),
                                ..Default::default()
                            }],
                            reserved_checkout: Some(p::Invoice {
                                invoice_id: "reservation".into(),
                                origin: p::PaymentOrigin::Apple as i32,
                                environment: p::PaymentEnvironment::Lab as i32,
                                product_id: "monthly".into(),
                                expires_at: 4_000_000_000,
                                ..Default::default()
                            }),
                            ..Default::default()
                        }),
                        ..Default::default()
                    }
                    .encode_to_vec(),
                )
            }
            rpc::LIST_PAYMENTS => {
                let request = p::ListPaymentsRequest::decode(req.payload.as_slice()).unwrap();
                assert_eq!(request.limit, 100);
                let mut page = p::ListPaymentsResponse::default();
                match request.cursor.as_ref() {
                    b"" if self.bulk => {
                        for n in (1..=17).rev() {
                            page.payments.push(payment(&format!("row-{n}"), n));
                        }
                    }
                    b"" if self.omit_second => {
                        page.payments.push(payment("first", self.revision.max(1)));
                    }
                    b"" => {
                        page.payments.push(payment("second", u64::MAX));
                        page.next_cursor = b"\0older\xff".as_slice().into();
                    }
                    b"\0older\xff" => {
                        let mut row = payment(
                            if self.duplicate { "second" } else { "first" },
                            self.revision.max(1),
                        );
                        if self.bad_tail {
                            row.environment = p::PaymentEnvironment::Production as i32;
                        }
                        page.payments.push(row);
                    }
                    _ => panic!("wrong ledger continuation"),
                }
                Some(page.encode_to_vec())
            }
            rpc::GET_PAYMENT => {
                let request = p::GetPaymentRequest::decode(req.payload.as_slice()).unwrap();
                let Some(p::get_payment_request::Lookup::PaymentId(id)) = request.lookup else {
                    panic!("not an exact owner payment");
                };
                let revision = match id.as_str() {
                    "first" => self.revision.max(1),
                    "second" => u64::MAX,
                    _ if self.bulk => id.strip_prefix("row-").unwrap().parse().unwrap(),
                    _ => panic!("unrecognized payment"),
                };
                Some(
                    p::GetPaymentResponse {
                        outcome: Some(p::get_payment_response::Outcome::Payment(payment(
                            &id, revision,
                        ))),
                        ..Default::default()
                    }
                    .encode_to_vec(),
                )
            }
            rpc::GET_REFUND => {
                let request = p::GetRefundRequest::decode(req.payload.as_slice()).unwrap();
                assert_eq!(
                    request.lookup,
                    Some(p::get_refund_request::Lookup::RefundId("linked".into()))
                );
                Some(
                    p::GetRefundResponse {
                        refund: Some(p::Refund {
                            refund_id: "linked".into(),
                            payment_id: if self.wrong_link { "first" } else { "second" }.into(),
                            state: p::RefundState::Succeeded as i32,
                            revision: 5,
                        }),
                    }
                    .encode_to_vec(),
                )
            }
            _ => None,
        }
    }
}

#[tokio::test]
async fn ledger_rereads_omitted_watches_and_never_adds_an_unlisted_refund_to_the_order() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("retained");
    let path = path.to_str().unwrap();
    let f = Fixture::with_plan(
        path,
        4_102_444_800,
        Some((true, None)),
        Plan {
            ledger: Some(History::default()),
            ..Default::default()
        },
    )
    .await;
    f.wait(b"cut", 0, Status::CaughtUp).await;
    assert_eq!(
        f.client
            .local_billing_summary()
            .await
            .unwrap()
            .payments
            .unwrap()
            .len(),
        2
    );
    f.stop().await;
    let mut f = Fixture::with_plan(
        path,
        4_102_444_800,
        Some((false, None)),
        Plan {
            ledger: Some(History {
                omit_second: true,
                ..Default::default()
            }),
            hold_account: Some(rpc::GET_REFUND),
            ..Default::default()
        },
    )
    .await;
    let (req, held) = timeout(WAIT, f.held.recv()).await.unwrap().unwrap();
    assert_eq!(req.method, rpc::GET_REFUND);
    assert_ne!(f.client.cloud_sync_status().await, Status::CaughtUp);
    assert!(f
        .client
        .local_billing_summary()
        .await
        .unwrap()
        .payments
        .is_none());
    {
        let mut plan = f.plan.lock().unwrap();
        assert_eq!(
            plan.reads
                .iter()
                .filter(|s| s.as_str() == rpc::GET_PAYMENT)
                .count(),
            2
        );
        plan.hold_account = None;
        held.send(plan.answer(&req).unwrap()).unwrap();
    }
    f.wait(b"cut", 0, Status::CaughtUp).await;
    let rows = f
        .client
        .local_billing_summary()
        .await
        .unwrap()
        .payments
        .unwrap();
    assert_eq!(rows.len(), 1);
    assert!(rows[0].payment_id == "first" && rows[0].refund_id.is_none());
    f.stop().await;
}

#[tokio::test]
async fn refund_cannot_redirect_a_payment_after_the_display_writer_bound_its_identity() {
    let dir = tempfile::tempdir().unwrap();
    for (revision, payment_id, state) in [
        (5, "first", p::RefundState::Succeeded),
        (6, "first", p::RefundState::Succeeded),
        (5, "second", p::RefundState::Failed),
    ] {
        let path = dir.path().join(format!("{payment_id}-{revision}"));
        let mut f = Fixture::with_plan(
            path.to_str().unwrap(),
            4_102_444_800,
            Some((true, None)),
            Plan {
                ledger: Some(History::default()),
                ..Default::default()
            },
        )
        .await;
        f.wait(b"cut", 0, Status::CaughtUp).await;
        assert_eq!(
            f.client
                .local_billing_summary()
                .await
                .unwrap()
                .payments
                .unwrap()[0]
                .refund_revision,
            Some(5)
        );
        f.plan.lock().unwrap().hold_account = Some(rpc::GET_REFUND);
        f.send(
            batch(vec![Change::RefundChanged(p::RefundChanged {
                refund_id: "linked".into(),
                revision,
            })]),
            false,
            false,
        )
        .await;
        let (req, reply) = timeout(WAIT, f.held.recv()).await.unwrap().unwrap();
        assert_eq!(req.method, rpc::GET_REFUND);
        // Hold the independent ledger sweep so its own GetPayment traffic
        // cannot disguise a lookup selected by the disputed refund.
        f.plan.lock().unwrap().hold_account = Some(rpc::LIST_PAYMENTS);
        reply
            .send(
                p::GetRefundResponse {
                    refund: Some(p::Refund {
                        refund_id: "linked".into(),
                        payment_id: payment_id.into(),
                        revision,
                        state: state as i32,
                    }),
                }
                .encode_to_vec(),
            )
            .unwrap();
        let (req, held) = timeout(WAIT, f.held.recv()).await.unwrap().unwrap();
        assert_eq!(req.method, rpc::LIST_PAYMENTS);
        assert!(!f
            .plan
            .lock()
            .unwrap()
            .reads
            .iter()
            .any(|m| m == rpc::GET_PAYMENT));
        assert_eq!(f.progress(), (b"cut".to_vec(), 0, false));
        assert!(f
            .client
            .local_billing_summary()
            .await
            .unwrap()
            .payments
            .is_none());
        assert_ne!(f.client.cloud_sync_status().await, Status::CaughtUp);
        f.stop().await;
        drop(held);
    }
}

#[tokio::test]
async fn payment_cannot_redirect_a_refund_after_a_recipient_only_read_and_restart() {
    let dir = tempfile::tempdir().unwrap();
    for (revision, link) in [
        (u64::MAX, "different"),
        (3, "different"),
        (u64::MAX, "linked"),
    ] {
        let file = dir.path().join(format!("{link}-{revision}"));
        let path = file.to_str().unwrap();
        let mut f = Fixture::with_plan(
            path,
            4_102_444_800,
            Some((true, None)),
            Plan {
                ledger: Some(History {
                    omit_second: true,
                    ..Default::default()
                }),
                ..Default::default()
            },
        )
        .await;
        f.wait(b"cut", 0, Status::CaughtUp).await;
        f.plan.lock().unwrap().hold_account = Some(rpc::GET_PAYMENT);
        f.send(
            batch(vec![Change::PaymentChanged(p::PaymentChanged {
                payment_id: "second".into(),
                revision,
            })]),
            false,
            false,
        )
        .await;
        let (req, reply) = timeout(WAIT, f.held.recv()).await.unwrap().unwrap();
        assert_eq!(req.method, rpc::GET_PAYMENT);
        f.plan.lock().unwrap().hold_account = Some(rpc::LIST_PAYMENTS);
        let mut row = payment("second", revision);
        row.refund_id = Some(link.into());
        if link == "linked" {
            row.product_id = "other".into();
        }
        reply
            .send(
                p::GetPaymentResponse {
                    outcome: Some(p::get_payment_response::Outcome::Payment(row)),
                    ..Default::default()
                }
                .encode_to_vec(),
            )
            .unwrap();
        let (req, held) = timeout(WAIT, f.held.recv()).await.unwrap().unwrap();
        assert_eq!(req.method, rpc::LIST_PAYMENTS);
        assert_eq!(f.progress(), (b"next".to_vec(), 0, false));
        assert!(!f
            .plan
            .lock()
            .unwrap()
            .reads
            .iter()
            .any(|m| m == rpc::GET_REFUND));
        f.stop().await;
        drop(held);

        // Listing and exact lookup agree with one another but conflict with
        // the retained payment. A fresh session is not a fresh identity.
        let f = Fixture::with_plan(
            path,
            4_102_444_800,
            Some((false, None)),
            Plan {
                ledger: Some(History::default()),
                ..Default::default()
            },
        )
        .await;
        // Startup can briefly report Failed while awaiting the independent
        // coverage lease. It is not evidence that the payment was checked.
        timeout(WAIT, async {
            while !f
                .plan
                .lock()
                .unwrap()
                .reads
                .iter()
                .any(|m| m == rpc::GET_PAYMENT)
            {
                sleep(Duration::from_millis(10)).await;
            }
        })
        .await
        .unwrap();
        f.wait(b"next", 0, Status::Failed).await;
        {
            let plan = f.plan.lock().unwrap();
            assert!(plan.reads.iter().any(|m| m == rpc::GET_PAYMENT));
            assert!(!plan.reads.iter().any(|m| m == rpc::GET_REFUND));
            assert_eq!(plan.cuts, 0);
        }
        assert!(f
            .client
            .local_billing_summary()
            .await
            .unwrap()
            .payments
            .is_none());
        f.stop().await;
    }
}

#[tokio::test]
async fn quiet_coverage_support_cannot_leave_the_ledger_hidden_after_completed_replay() {
    let dir = tempfile::tempdir().unwrap();
    let f = Fixture::with_plan(
        dir.path().join("bulk").to_str().unwrap(),
        4_102_444_800,
        Some((true, None)),
        Plan {
            ledger: Some(History {
                bulk: true,
                ..Default::default()
            }),
            ..Default::default()
        },
    )
    .await;
    f.wait(b"cut", 0, Status::CaughtUp).await;
    let rows = f
        .client
        .local_billing_summary()
        .await
        .unwrap()
        .payments
        .unwrap();
    assert_eq!(rows.len(), 17);
    assert_eq!((rows[0].revision, rows[16].revision), (17, 1));
    f.send(
        batch(vec![Change::MyBoostsChanged(p::MyBoostsChanged {
            revision: 1,
        })]),
        false,
        false,
    )
    .await;
    f.wait(b"next", 0, Status::CaughtUp).await;
    let current = f.client.local_billing_summary().await.unwrap();
    assert!(current.coverage.is_some());
    assert_eq!(current.payments, Some(rows));
    assert_eq!(f.plan.lock().unwrap().cuts, 1);
    f.stop().await;
}

#[tokio::test]
async fn exact_entitlement_miss_retires_checkout_before_the_held_replacement() {
    let dir = tempfile::tempdir().unwrap();
    let mut f = Fixture::with_plan(
        dir.path().join("miss").to_str().unwrap(),
        4_102_444_800,
        Some((true, None)),
        Plan {
            ledger: Some(History::default()),
            ..Default::default()
        },
    )
    .await;
    f.wait(b"cut", 0, Status::CaughtUp).await;
    assert!(f
        .client
        .local_billing_summary()
        .await
        .unwrap()
        .coverage
        .is_some());
    f.plan.lock().unwrap().hold_account = Some(rpc::GET_MY_ENTITLEMENTS);
    let (result, ()) = tokio::join!(
        async {
            f.client
                .payments()
                .get_my_entitlements(Default::default())
                .await
        },
        async {
            let (r, held) = timeout(WAIT, f.held.recv()).await.unwrap().unwrap();
            assert_eq!(r.method, rpc::GET_MY_ENTITLEMENTS);
            held.0
                .send(Outcome::Error(syntra_core::proto::RpcError {
                    code: crate::ErrorCode::NotFound as i32,
                    ..Default::default()
                }))
                .unwrap();
        }
    );
    assert_eq!(result.unwrap_err().code(), crate::ErrorCode::NotFound);
    assert!(f
        .client
        .local_billing_summary()
        .await
        .unwrap()
        .coverage
        .is_none());
    assert_ne!(f.client.cloud_sync_status().await, Status::CaughtUp);
    let (r, held) = timeout(WAIT, f.held.recv()).await.unwrap().unwrap();
    assert_eq!(r.method, rpc::GET_MY_ENTITLEMENTS);
    assert!(f
        .client
        .local_billing_summary()
        .await
        .unwrap()
        .coverage
        .is_none());
    f.stop().await;
    drop(held);
}

fn pages(f: &Fixture) -> usize {
    f.plan
        .lock()
        .unwrap()
        .reads
        .iter()
        .filter(|m| m.as_str() == rpc::LIST_PAYMENTS)
        .count()
}

#[tokio::test]
async fn protected_ledger_preserves_order_and_checkout_uncertainty_through_repair_and_reopen() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("ledger");
    let path = path.to_str().unwrap();
    let mut f = Fixture::with_plan(
        path,
        4_102_444_800,
        Some((true, None)),
        Plan {
            ledger: Some(History::default()),
            ..Default::default()
        },
    )
    .await;
    f.wait(b"cut", 0, Status::CaughtUp).await;
    let observed = f.client.subscribe_chat_revisions(42).await.unwrap();
    let first = observed.next().await.unwrap().unwrap();
    let before = pages(&f);
    let view = f.client.local_billing_summary().await.unwrap();
    assert_eq!(view.revision, first.revision);
    let coverage = view.coverage.unwrap();
    assert!(coverage.checkout_unresolved && !coverage.can_request_checkout);
    assert_eq!(coverage.premium_until, None);
    assert_eq!(coverage.reservation_expires_at, Some(4_000_000_000));
    assert_eq!(coverage.sources[0].auto_renews, Some(false));
    let rows = view.payments.unwrap();
    assert_eq!(rows.len(), 2);
    assert_eq!(
        (rows[0].payment_id.as_str(), rows[1].payment_id.as_str()),
        ("second", "first")
    );
    assert_eq!(
        (rows[0].revision, rows[0].minor_units),
        (u64::MAX, Some(i64::MAX))
    );
    assert_eq!(rows[1].revision, 1);
    assert_eq!(rows[0].refund_revision, Some(5));
    assert_eq!(rows[0].refund_state, Some(p::RefundState::Succeeded as i32));
    assert_eq!(rows[1].refund_revision, None);
    assert_eq!(pages(&f), before);
    assert!(before >= 2);
    {
        let mut plan = f.plan.lock().unwrap();
        plan.ledger.as_mut().unwrap().revision = 2;
        plan.hold_account = Some(rpc::GET_PAYMENT);
    }
    f.send(
        batch(vec![Change::PaymentChanged(p::PaymentChanged {
            payment_id: "first".into(),
            revision: 2,
        })]),
        false,
        false,
    )
    .await;
    let (request, held) = timeout(WAIT, f.held.recv()).await.unwrap().unwrap();
    assert_eq!(request.method, rpc::GET_PAYMENT);
    assert_eq!(
        p::GetPaymentRequest::decode(request.payload.as_slice())
            .unwrap()
            .lookup,
        Some(p::get_payment_request::Lookup::PaymentId("first".into()))
    );
    assert!(f
        .client
        .local_billing_summary()
        .await
        .unwrap()
        .payments
        .is_none());
    assert_ne!(f.client.cloud_sync_status().await, Status::CaughtUp);
    assert_eq!(f.progress(), (b"cut".to_vec(), 0, false));
    {
        let mut plan = f.plan.lock().unwrap();
        plan.hold_account = None;
        held.send(plan.answer(&request).unwrap()).unwrap();
    }
    f.wait(b"next", 0, Status::CaughtUp).await;
    let repaired = f.client.local_billing_summary().await.unwrap();
    assert_eq!(repaired.payments.unwrap()[1].revision, 2);
    assert!(
        timeout(WAIT, observed.next())
            .await
            .unwrap()
            .unwrap()
            .unwrap()
            .revision
            > first.revision
    );
    observed.stop();
    f.stop().await;

    let mut f = Fixture::with_plan(
        path,
        4_102_444_800,
        Some((false, None)),
        Plan {
            ledger: Some(History {
                revision: 2,
                ..Default::default()
            }),
            hold_account: Some(rpc::LIST_PAYMENTS),
            ..Default::default()
        },
    )
    .await;
    let (request, held) = timeout(WAIT, f.held.recv()).await.unwrap().unwrap();
    assert_eq!(request.method, rpc::LIST_PAYMENTS);
    assert!(f
        .client
        .local_billing_summary()
        .await
        .unwrap()
        .payments
        .is_none());
    {
        let mut plan = f.plan.lock().unwrap();
        plan.hold_account = None;
        held.send(plan.answer(&request).unwrap()).unwrap();
    }
    f.wait(b"next", 0, Status::CaughtUp).await;
    assert_eq!(
        f.client
            .local_billing_summary()
            .await
            .unwrap()
            .payments
            .unwrap()[1]
            .revision,
        2
    );
    {
        let plan = f.plan.lock().unwrap();
        assert_eq!(plan.cuts, 0);
        assert!(plan.reads.iter().any(|m| m == rpc::GET_REFUND));
        assert_eq!(
            plan.reads
                .iter()
                .filter(|m| m.as_str() == rpc::GET_PAYMENT)
                .count(),
            2
        );
        assert!(plan.reads.iter().all(|m| !m.contains("PaymentsService")
            || matches!(
                m.as_str(),
                rpc::LIST_PAYMENTS | rpc::GET_MY_ENTITLEMENTS | rpc::GET_PAYMENT | rpc::GET_REFUND
            )));
    }
    f.stop().await;
}

#[tokio::test]
async fn repeated_or_cross_partition_ledger_never_publishes_a_prefix() {
    let dir = tempfile::tempdir().unwrap();
    for name in ["repeat", "partition", "wrong-link"] {
        let path = dir.path().join(name);
        let f = Fixture::with_plan(
            path.to_str().unwrap(),
            4_102_444_800,
            Some((true, None)),
            Plan {
                ledger: Some(History {
                    duplicate: name == "repeat",
                    bad_tail: name == "partition",
                    wrong_link: name == "wrong-link",
                    ..Default::default()
                }),
                ..Default::default()
            },
        )
        .await;
        timeout(WAIT, async {
            while pages(&f) < 2 {
                sleep(Duration::from_millis(10)).await;
            }
        })
        .await
        .unwrap();
        f.wait(b"cut", 1, Status::Failed).await;
        assert!(f
            .client
            .local_billing_summary()
            .await
            .unwrap()
            .payments
            .is_none());
        assert!(f.plan.lock().unwrap().polls.is_empty());
        f.stop().await;
    }
}
