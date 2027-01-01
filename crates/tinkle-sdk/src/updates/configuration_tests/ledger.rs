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
    other_invoice: bool,
    changed_receipt: bool,
    wrong_amount: bool,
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
        let payment = |id: &str, revision| {
            let mut row = payment(id, revision);
            if self.other_invoice {
                row.origin = p::PaymentOrigin::OtherInvoice as i32;
                row.invoice_id = Some(format!("invoice-{id}"));
                row.billing_source_id = None;
            }
            row
        };
        match req.method.as_str() {
            rpc::CREATE_REFUND if self.other_invoice => {
                let request = p::CreateRefundRequest::decode(req.payload.as_slice()).unwrap();
                assert_eq!(request.payment_id, "first");
                assert!(crate::enrollment::uuid(&request.request_id));
                Some(
                    p::CreateRefundResponse {
                        refund: Some(p::Refund {
                            payment_id: "first".into(),
                            refund_id: "pending".into(),
                            state: p::RefundState::Pending as i32,
                            revision: 1,
                        }),
                        ..Default::default()
                    }
                    .encode_to_vec(),
                )
            }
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
            rpc::GET_PAYMENT | rpc::GET_PAYMENT_RECEIPT => {
                let id = if req.method == rpc::GET_PAYMENT_RECEIPT {
                    p::GetPaymentReceiptRequest::decode(req.payload.as_slice())
                        .unwrap()
                        .payment_id
                } else {
                    let request = p::GetPaymentRequest::decode(req.payload.as_slice()).unwrap();
                    let Some(p::get_payment_request::Lookup::PaymentId(id)) = request.lookup else {
                        panic!("not an exact owner payment");
                    };
                    id
                };
                let revision = match id.as_str() {
                    "first" => self.revision.max(1),
                    "second" => u64::MAX,
                    _ if self.bulk => id.strip_prefix("row-").unwrap().parse().unwrap(),
                    _ => panic!("unrecognized payment"),
                };
                if req.method == rpc::GET_PAYMENT_RECEIPT {
                    let mut settled = payment(&id, revision);
                    if self.wrong_amount {
                        settled.amount.as_mut().unwrap().minor_units -= 1;
                    }
                    return Some(
                        p::GetPaymentReceiptResponse {
                            payment: Some(settled),
                            settled_at: if self.changed_receipt { 1000 } else { 999 },
                        }
                        .encode_to_vec(),
                    );
                }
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
async fn typed_refund_requires_the_displayed_occurrence_and_explicit_confirmation() {
    use crate::billing::{
        AppleEvidence, AppleLaunch, ApplePurchase, BillingState, DecisionError as E,
        LabBillingDevice, ProtectedStore,
    };
    #[derive(Default)]
    struct Journal(std::sync::Mutex<std::collections::HashMap<String, Vec<u8>>>);
    impl ProtectedStore for Journal {
        fn original(&self, key: &str) -> Result<Option<Vec<u8>>, E> {
            Ok(self.0.lock().unwrap().get(key).cloned())
        }
        fn insert_original(&self, key: &str, bytes: &[u8]) -> Result<bool, E> {
            let mut data = self.0.lock().unwrap();
            if data.contains_key(key) {
                return Ok(false);
            }
            data.insert(key.into(), bytes.into());
            Ok(true)
        }
        fn consume_intent(&self, _: &str, _: &str) -> Result<bool, E> {
            panic!("refund cannot launch")
        }
    }
    #[async_trait::async_trait]
    impl LabBillingDevice for Journal {
        fn current(&self, owner: i64) -> bool {
            owner == 42
        }
        fn product(&self) -> String {
            "sku".into()
        }
        async fn purchase(&self, _: AppleLaunch) -> Result<ApplePurchase, E> {
            panic!("refund cannot purchase")
        }
        async fn restore(&self) -> Result<Vec<AppleEvidence>, E> {
            panic!("refund cannot restore")
        }
    }
    let dir = tempfile::tempdir().unwrap();
    let mut f = Fixture::with_plan(
        dir.path().join("refund").to_str().unwrap(),
        4_102_444_800,
        Some((true, None)),
        Plan {
            ledger: Some(History {
                other_invoice: true,
                ..Default::default()
            }),
            ..Default::default()
        },
    )
    .await;
    f.wait(b"cut", 0, Status::CaughtUp).await;
    let device = Journal::default();
    let submissions = || {
        f.plan
            .lock()
            .unwrap()
            .reads
            .iter()
            .filter(|r| r.as_str() == rpc::CREATE_REFUND)
            .count()
    };
    assert_eq!(
        f.client
            .review_refund(42, "second".into(), u64::MAX, &device)
            .await
            .unwrap()
            .state,
        BillingState::Refunded
    );
    assert_eq!(
        f.client
            .review_refund(42, "first".into(), 1, &device)
            .await
            .unwrap()
            .state,
        BillingState::Ready
    );
    assert!(f
        .client
        .confirm_refund(42, "first".into(), 2, &device)
        .await
        .is_err());
    f.plan
        .lock()
        .unwrap()
        .ledger
        .as_mut()
        .unwrap()
        .changed_receipt = true;
    assert!(f
        .client
        .confirm_refund(42, "first".into(), 1, &device)
        .await
        .is_err());
    f.plan
        .lock()
        .unwrap()
        .ledger
        .as_mut()
        .unwrap()
        .changed_receipt = false;
    assert_eq!(submissions(), 0);
    // An unrelated dialog can commit between the two receipt checks. It
    // changes the display clock, not the payment or the review's lease.
    let db = f.client.sqlite_storage().unwrap();
    let cache = db.principal_cache_incarnation("user:42").unwrap();
    let before = db.chat_revision("user:42", cache, None).unwrap().unwrap();
    f.plan.lock().unwrap().hold_account = Some(rpc::GET_PAYMENT_RECEIPT);
    let (result, ()) = tokio::join!(
        f.client.confirm_refund(42, "first".into(), 1, &device),
        async {
            let (request, held) = timeout(WAIT, f.held.recv()).await.unwrap().unwrap();
            assert_eq!(request.method, rpc::GET_PAYMENT_RECEIPT);
            db.upsert_chat(
                "user:42",
                &tinkle_sdk_storage::ChatRow {
                    chat_id: 27,
                    proto: p::Chat {
                        chat_id: 27,
                        title: "Other room".into(),
                        chat_type: p::ChatType::Group as i32,
                        ..Default::default()
                    }
                    .encode_to_vec(),
                },
            )
            .unwrap();
            assert!(db
                .chat_revision("user:42", cache, Some(before))
                .unwrap()
                .is_some());
            let mut plan = f.plan.lock().unwrap();
            plan.hold_account = None;
            held.send(plan.ledger.as_ref().unwrap().answer(&request).unwrap())
                .unwrap();
        }
    );
    assert_eq!(result.unwrap().state, BillingState::PaymentPending);
    assert_eq!(submissions(), 1);
    assert!(device
        .0
        .lock()
        .unwrap()
        .values()
        .any(
            |v| p::CreateRefundRequest::decode(v.as_slice()).is_ok_and(|r| r.payment_id == "first")
        ));
    f.stop().await;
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

// An independent display commit can revoke an in-flight snapshot. Retry only
// that local selection, never an exposed value, a different session or an RPC.
async fn assert_history_withheld(f: &Fixture) {
    let generation = f.client.session_generation().unwrap();
    timeout(PAGE_TIME, async {
        loop {
            assert!(f.client.session_state.active_on(&generation));
            match f.client.local_billing_details().await {
                Err(TinkleError::Sync(reason)) if reason == "read scope changed" => {
                    tokio::task::yield_now().await;
                }
                result => {
                    let row = result.unwrap();
                    assert!(row.summary.payments.is_none() && row.receipts.is_empty());
                    return;
                }
            }
        }
    })
    .await
    .unwrap();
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
        assert_history_withheld(&f).await;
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
        assert_history_withheld(&f).await;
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
    let details = f.client.local_billing_details().await.unwrap();
    assert_eq!(details.receipts.len(), 2);
    assert_eq!(details.receipts[0].payment_id, "second");
    assert_eq!(details.receipts[0].settled_at, 999);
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
                rpc::LIST_PAYMENTS
                    | rpc::GET_MY_ENTITLEMENTS
                    | rpc::GET_PAYMENT
                    | rpc::GET_REFUND
                    | rpc::GET_PAYMENT_RECEIPT
            )));
    }
    f.stop().await;
}

#[tokio::test]
async fn repeated_or_cross_partition_ledger_never_publishes_a_prefix() {
    let dir = tempfile::tempdir().unwrap();
    for name in ["repeat", "partition", "wrong-link", "wrong-amount"] {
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
                    wrong_amount: name == "wrong-amount",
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
        assert_history_withheld(&f).await;
        assert!(f.plan.lock().unwrap().polls.is_empty());
        f.stop().await;
    }
}
