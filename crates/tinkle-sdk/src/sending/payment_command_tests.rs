//! Scripted Returning peer only. No store, payment processor or real evidence.
use super::*;
use p::{get_payment_request::Lookup, store_purchase_result::Outcome as ResultKind};
use tinkle_sdk_schema::methods::paymentsservice as ledger;

const KEY: &str = "44444444-4444-4444-8444-444444444444";
const END: i64 = 4_102_444_800;

mod device {
    use super::*;
    use crate::billing::{
        AppleEvidence, AppleLaunch, ApplePurchase, BillingState, DecisionError as E,
        LabBillingDevice, ProtectedStore,
    };
    use std::sync::{
        atomic::{AtomicUsize, Ordering::SeqCst},
        Mutex,
    };

    #[derive(Default)]
    struct Lab {
        records: Mutex<std::collections::HashMap<String, Vec<u8>>>,
        purchases: AtomicUsize,
        finishes: AtomicUsize,
        acknowledged: AtomicUsize,
    }
    impl ProtectedStore for Lab {
        fn original(&self, key: &str) -> Result<Option<Vec<u8>>, E> {
            Ok(self.records.lock().unwrap().get(key).cloned())
        }
        fn insert_original(&self, key: &str, bytes: &[u8]) -> Result<bool, E> {
            if key == "finished.Xcode.23" && self.finishes.load(SeqCst) == 2 {
                // The store has finished, but durable completion was interrupted.
                return Err(E::Storage);
            }
            let mut records = self.records.lock().unwrap();
            if records.contains_key(key) {
                return Ok(false);
            }
            records.insert(key.into(), bytes.into());
            Ok(true)
        }
        fn consume_intent(&self, id: &str, token: &str) -> Result<bool, E> {
            assert_eq!(token, KEY);
            self.insert_original(id, &[1])
        }
    }
    fn evidence() -> AppleEvidence {
        AppleEvidence {
            transaction: 23,
            original: 23,
            product_id: "sku".into(),
            environment: "Xcode".into(),
            signed: "synthetic".into(),
            token: Some(KEY.into()),
        }
    }
    #[async_trait::async_trait]
    impl LabBillingDevice for Lab {
        fn current(&self, owner: i64) -> bool {
            owner == 42
        }
        fn product(&self) -> String {
            "sku".into()
        }
        async fn purchase(&self, launch: AppleLaunch) -> Result<ApplePurchase, E> {
            assert_eq!(self.original(&launch.intent_id)?, Some(vec![1]));
            self.purchases.fetch_add(1, SeqCst);
            Ok(ApplePurchase::Purchased(evidence()))
        }
        async fn restore(&self) -> Result<Vec<AppleEvidence>, E> {
            Ok(vec![evidence()])
        }
        async fn finish(&self, _: &AppleEvidence) -> Result<(), E> {
            assert!(self.original("settlement.Xcode.23")?.is_some());
            if self.finishes.fetch_add(1, SeqCst) == 0 {
                return Err(E::Storage);
            }
            // Synthetic provider guarantees an already-finished occurrence
            // is an idempotent success, never a second delivery.
            self.acknowledged.fetch_max(1, SeqCst);
            Ok(())
        }
    }
    fn snapshot(reserved: bool) -> Vec<u8> {
        p::GetMyEntitlementsResponse {
            entitlements: Some(p::MyEntitlements {
                checkout_unresolved: reserved,
                reserved_checkout: reserved.then(quote),
                ..coverage()
            }),
            checkout_fence: if reserved { vec![] } else { vec![1] }.into(),
        }
        .encode_to_vec()
    }
    async fn respond(calls: &mut Calls, method: &str, bytes: Vec<u8>) -> Vec<u8> {
        let (q, tx) = tokio::time::timeout(WAIT, calls.recv())
            .await
            .unwrap()
            .unwrap();
        assert_eq!(q.method, method);
        tx.send(Outcome::Payload(bytes)).unwrap();
        q.payload
    }
    #[tokio::test]
    async fn reviewed_checkout_never_retargets_or_recreates_a_reservation() {
        let (client, host, mut calls) = connected(None).await;
        let lab = Lab::default();
        assert!(client.buy_premium(42, Some(""), &lab).await.is_err());
        for (reviewed, reserved) in [
            (Some("other"), true),
            (Some("reserved"), false),
            (None, true),
        ] {
            let (result, _) = tokio::join!(
                client.buy_premium(42, reviewed, &lab),
                respond(&mut calls, ledger::GET_MY_ENTITLEMENTS, snapshot(reserved))
            );
            assert!(result.is_err());
            assert!(calls.is_empty());
        }
        assert_eq!(lab.purchases.load(SeqCst), 0);
        assert_eq!(lab.records.lock().unwrap().len(), 1); // Account binding only.
        client.close().await;
        host.close().await;
    }
    #[tokio::test]
    async fn cancelling_a_claim_keeps_its_original_and_refuses_a_second_buy() {
        let (client, host, mut calls) = connected(None).await;
        let lab = Lab::default();
        let mut work = Box::pin(client.buy_premium(42, Some("reserved"), &lab));
        let peer = async {
            respond(&mut calls, ledger::GET_MY_ENTITLEMENTS, snapshot(true)).await;
            respond(&mut calls, ledger::GET_MY_ENTITLEMENTS, snapshot(true)).await;
            tokio::time::timeout(WAIT, calls.recv())
                .await
                .unwrap()
                .unwrap()
        };
        let (request, held) = tokio::select! {
            result=&mut work=>panic!("premature purchase: {result:?}"),
            call=peer=>call,
        };
        assert_eq!(request.method, ledger::CLAIM_STORE_CHECKOUT);
        assert!(lab
            .records
            .lock()
            .unwrap()
            .values()
            .any(|r| r == &request.payload));
        assert!(client
            .buy_premium(42, Some("reserved"), &lab)
            .await
            .is_err());
        assert!(calls.is_empty());
        drop(work);
        let _ = held.send(Outcome::Payload(commands()[1].2.clone()));
        let peer = async {
            respond(&mut calls, ledger::GET_MY_ENTITLEMENTS, snapshot(true)).await;
            respond(&mut calls, ledger::GET_MY_ENTITLEMENTS, snapshot(true)).await;
        };
        let (duplicate, _) = tokio::join!(client.buy_premium(42, Some("reserved"), &lab), peer);
        assert!(duplicate.is_err());
        assert_eq!(lab.purchases.load(SeqCst), 0);
        assert!(calls.is_empty());
        client.close().await;
        host.close().await;
    }
    #[tokio::test]
    async fn typed_purchase_recovers_only_original_occurrence_and_resumes_finish() {
        let (client, host, mut calls) = connected(None).await;
        let lab = Lab::default();
        assert!(client.buy_premium(43, None, &lab).await.is_err());
        let peer = async {
            respond(&mut calls, ledger::GET_MY_ENTITLEMENTS, snapshot(false)).await;
            let reserve =
                respond(&mut calls, ledger::CREATE_INVOICE, commands()[0].2.clone()).await;
            assert!(lab.records.lock().unwrap().values().any(|r| r == &reserve));
            respond(&mut calls, ledger::GET_MY_ENTITLEMENTS, snapshot(true)).await;
            let claim = respond(
                &mut calls,
                ledger::CLAIM_STORE_CHECKOUT,
                commands()[1].2.clone(),
            )
            .await;
            let q = p::ClaimStoreCheckoutRequest::decode(&*claim).unwrap();
            assert_eq!(
                (q.invoice_id.as_str(), q.expected_revision),
                ("reserved", 7)
            );
            let verification = respond(
                &mut calls,
                ledger::VERIFY_STORE_PURCHASE,
                verify(ResultKind::Pending(Default::default())).encode_to_vec(),
            )
            .await;
            assert_eq!(
                lab.original("verify.Xcode.23").unwrap().unwrap(),
                verification
            );
            p::VerifyStorePurchaseRequest::decode(&*verification)
                .unwrap()
                .request_id
        };
        let (result, id) = tokio::join!(client.buy_premium(42, None, &lab), peer);
        assert_eq!(result.unwrap().state, BillingState::Pending);
        let mut conflict = evidence();
        conflict.original = 99;
        assert!(client.redeliver_purchase(42, &lab, conflict).await.is_err());
        {
            let result = ResultKind::VerifiedPayment(settled());
            let reply = p::GetPaymentResponse {
                outcome: Some(p::get_payment_response::Outcome::Verification(
                    p::StorePurchaseResult {
                        outcome: Some(result),
                    },
                )),
                entitlements: Some(coverage()),
            };
            let mut redelivery = evidence();
            redelivery.signed = "re-signed".into();
            let (outcome, q) = tokio::join!(
                client.redeliver_purchase(42, &lab, redelivery),
                respond(&mut calls, ledger::GET_PAYMENT, reply.encode_to_vec())
            );
            assert_eq!(
                p::GetPaymentRequest::decode(&*q).unwrap().lookup,
                Some(Lookup::VerifyStorePurchaseRequestId(id.clone()))
            );
            assert!(outcome.is_err());
        }
        assert!(client
            .redeliver_purchase(42, &lab, evidence())
            .await
            .is_err());
        assert_eq!(lab.acknowledged.load(SeqCst), 1);
        assert!(lab.original("finished.Xcode.23").unwrap().is_none());
        for _ in 0..2 {
            assert_eq!(
                client
                    .redeliver_purchase(42, &lab, evidence())
                    .await
                    .unwrap()
                    .state,
                BillingState::Verified
            );
        }
        let (result, _) = tokio::join!(
            client.restore_premium(42, &lab),
            respond(&mut calls, ledger::GET_MY_ENTITLEMENTS, snapshot(false))
        );
        assert_eq!(result.unwrap().state, BillingState::Restored);
        assert_eq!(lab.finishes.load(SeqCst), 3);
        for n in 0..2 {
            let mut renewal = evidence();
            renewal.transaction = 24;
            let work = client.redeliver_purchase(42, &lab, renewal);
            let outcome = if n == 0 {
                tokio::join!(
                    work,
                    respond(
                        &mut calls,
                        ledger::VERIFY_STORE_PURCHASE,
                        verify(ResultKind::NotCompleted(Default::default())).encode_to_vec()
                    )
                )
                .0
            } else {
                work.await
            };
            assert_eq!(outcome.unwrap().state, BillingState::NotCompleted);
        }
        assert_eq!(lab.finishes.load(SeqCst), 3);
        assert_eq!(lab.acknowledged.load(SeqCst), 1);
        assert_eq!(lab.purchases.load(SeqCst), 1);
        assert!(calls.is_empty());
        client.close().await;
        host.close().await;
    }
}

fn quote() -> p::Invoice {
    p::Invoice {
        invoice_id: "reserved".into(),
        product_id: "sku".into(),
        origin: 1,
        environment: 2,
        expires_at: END,
        amount: None,
    }
}

fn coverage() -> p::MyEntitlements {
    p::MyEntitlements {
        environment: 2,
        revision: 7,
        ..Default::default()
    }
}

fn claim() -> p::StorePurchaseIntent {
    p::StorePurchaseIntent {
        intent_id: "intent".into(),
        expires_at: END,
        binding: Some(p::store_purchase_intent::Binding::AppleAppAccountToken(
            KEY.into(),
        )),
    }
}

fn refund() -> p::Refund {
    p::Refund {
        refund_id: "r".into(),
        payment_id: "p".into(),
        revision: 2,
        state: 1,
    }
}

fn settled() -> p::Payment {
    p::Payment {
        payment_id: "p".into(),
        environment: 2,
        origin: 1,
        product_id: "sku".into(),
        revision: 9,
        state: 2,
        refund_id: Some("later".into()),
        ..Default::default()
    }
}

fn verify(result: ResultKind) -> p::VerifyStorePurchaseResponse {
    p::VerifyStorePurchaseResponse {
        result: Some(p::StorePurchaseResult {
            outcome: Some(result),
        }),
        entitlements: Some(coverage()),
        updates: vec![],
    }
}

fn commands() -> [(&'static str, Vec<u8>, Vec<u8>, u32); 4] {
    [
        (
            ledger::CREATE_INVOICE,
            p::CreateInvoiceRequest {
                request_id: KEY.into(),
                purpose: Some(p::create_invoice_request::Purpose::Premium(
                    p::PremiumCheckoutRequest {
                        checkout_fence: vec![1].into(),
                        product: Some(p::premium_checkout_request::Product::AppleProductId(
                            "sku".into(),
                        )),
                    },
                )),
            }
            .encode_to_vec(),
            wire::message(1, quote().encode_to_vec()),
            3,
        ),
        (
            ledger::CLAIM_STORE_CHECKOUT,
            p::ClaimStoreCheckoutRequest {
                request_id: KEY.into(),
                invoice_id: "reserved".into(),
                expected_revision: 7,
            }
            .encode_to_vec(),
            wire::message(1, claim().encode_to_vec()),
            2,
        ),
        (
            ledger::CREATE_REFUND,
            p::CreateRefundRequest {
                request_id: KEY.into(),
                payment_id: "p".into(),
            }
            .encode_to_vec(),
            wire::message(1, refund().encode_to_vec()),
            2,
        ),
        (
            ledger::VERIFY_STORE_PURCHASE,
            p::VerifyStorePurchaseRequest {
                request_id: KEY.into(),
                intent_id: Some("intent".into()),
                evidence: Some(
                    p::verify_store_purchase_request::Evidence::AppleSignedTransaction(
                        "fixture".into(),
                    ),
                ),
            }
            .encode_to_vec(),
            verify(ResultKind::VerifiedPayment(settled())).encode_to_vec(),
            3,
        ),
    ]
}

#[tokio::test]
async fn billing_receipts_isolate_hints_and_reject_merged_originals() {
    let (client, host, mut calls) = connected(None).await;
    for (method, request, receipt, tag) in commands() {
        let hint = sibling(
            tag,
            Change::MyEntitlementsChanged(p::MyEntitlementsChanged { revision: 7 }),
        );
        let mixed = wire::joined([
            hint.clone(),
            wire::message(tag, [255]),
            receipt.clone(),
            wire::message(tag, wire::scalar(99, 1)),
            hint,
        ]);
        let result = exchange(&mut calls, method, &request, mixed, async {
            let api = client.payments();
            Ok(match method {
                ledger::CREATE_INVOICE => api
                    .create_invoice(p::CreateInvoiceRequest::decode(&*request).unwrap())
                    .await?
                    .encode_to_vec(),
                ledger::CLAIM_STORE_CHECKOUT => api
                    .claim_store_checkout(p::ClaimStoreCheckoutRequest::decode(&*request).unwrap())
                    .await?
                    .encode_to_vec(),
                ledger::CREATE_REFUND => api
                    .create_refund(p::CreateRefundRequest::decode(&*request).unwrap())
                    .await?
                    .encode_to_vec(),
                ledger::VERIFY_STORE_PURCHASE => api
                    .verify_store_purchase(
                        p::VerifyStorePurchaseRequest::decode(&*request).unwrap(),
                    )
                    .await?
                    .encode_to_vec(),
                _ => unreachable!(),
            })
        })
        .await
        .unwrap();
        assert_eq!(result, receipt);
        for bad in [
            receipt.repeat(2),
            wire::scalar(tag, 1),
            wire::message(1, []),
        ] {
            assert!(matches!(
                exchange(
                    &mut calls,
                    method,
                    &request,
                    bad,
                    client.call_raw(method, request.clone(), 3000)
                )
                .await,
                Err(TinkleError::Codec(_))
            ));
        }
        assert!(matches!(
            client.call_raw(method, request.repeat(2), 250).await,
            Err(TinkleError::Codec(_))
        ));
        assert!(calls.is_empty());
    }
    client.close().await;
    host.close().await;
}

#[tokio::test]
async fn billing_quotes_claims_and_refunds_do_not_infer_launch_or_settlement() {
    let (client, host, mut calls) = connected(None).await;
    let [(create, request, original, _), (claim_path, claim_req, _, _), (refund_path, refund_req, _, _), _] =
        commands();
    for bad in [
        wire::message(
            1,
            p::Invoice {
                product_id: "other".into(),
                ..quote()
            }
            .encode_to_vec(),
        ),
        wire::message(
            1,
            p::Invoice {
                environment: 1,
                ..quote()
            }
            .encode_to_vec(),
        ),
        wire::joined([original, wire::message(2, claim().encode_to_vec())]),
    ] {
        assert!(exchange(
            &mut calls,
            create,
            &request,
            bad,
            client.call_raw(create, request.clone(), 3000)
        )
        .await
        .is_err());
    }
    let order = p::CreateInvoiceRequest {
        request_id: KEY.into(),
        purpose: Some(p::create_invoice_request::Purpose::OtherOrderId(
            "order".into(),
        )),
    }
    .encode_to_vec();
    for (currency, units, ok) in [("USD", 0, true), ("US", 1, false), ("USD", -1, false)] {
        let q = p::Invoice {
            origin: 3,
            expires_at: 1,
            amount: Some(p::PaymentAmount {
                currency: currency.into(),
                minor_units: units,
            }),
            ..quote()
        };
        let reply = wire::message(1, q.encode_to_vec());
        assert_eq!(
            exchange(
                &mut calls,
                create,
                &order,
                reply,
                client.call_raw(create, order.clone(), 3000)
            )
            .await
            .is_ok(),
            ok
        );
    }
    let duplicate = exchange(
        &mut calls,
        claim_path,
        &claim_req,
        vec![],
        client.call_raw(claim_path, claim_req.clone(), 3000),
    )
    .await
    .unwrap();
    assert!(duplicate.is_empty());
    for intent in [
        p::StorePurchaseIntent {
            expires_at: 1,
            ..claim()
        },
        p::StorePurchaseIntent {
            binding: None,
            ..claim()
        },
    ] {
        assert!(exchange(
            &mut calls,
            claim_path,
            &claim_req,
            wire::message(1, intent.encode_to_vec()),
            client.call_raw(claim_path, claim_req.clone(), 3000)
        )
        .await
        .is_err());
    }
    for (payment, state, ok) in [
        ("p", 1, true),
        ("p", 2, true),
        ("p", 3, true),
        ("p", 0, false),
        ("other", 2, false),
    ] {
        let row = p::Refund {
            payment_id: payment.into(),
            state,
            ..refund()
        };
        let reply = wire::message(1, row.encode_to_vec());
        assert_eq!(
            exchange(
                &mut calls,
                refund_path,
                &refund_req,
                reply,
                client.call_raw(refund_path, refund_req.clone(), 3000)
            )
            .await
            .is_ok(),
            ok
        );
    }
    client.close().await;
    host.close().await;
}

#[tokio::test]
async fn billing_original_uuid_reads_require_the_correct_outcome_and_current_coverage() {
    let (client, host, mut calls) = connected(None).await;
    let api = client.payments();
    let get = p::GetPaymentRequest {
        lookup: Some(Lookup::VerifyStorePurchaseRequestId(KEY.into())),
    };
    let (_, req, _, _) = commands()[3].clone();
    for kind in [
        ResultKind::Pending(Default::default()),
        ResultKind::NotCompleted(Default::default()),
        ResultKind::VerifiedPayment(settled()),
    ] {
        let reply = verify(kind);
        let encoded = reply.encode_to_vec();
        let status = crate::billing::verification_reply(&encoded, "sku", false).unwrap();
        assert!(crate::billing::verification_reply(&encoded.repeat(2), "sku", false).is_err());
        let read = p::GetPaymentResponse {
            outcome: reply
                .result
                .map(p::get_payment_response::Outcome::Verification),
            entitlements: reply.entitlements,
        }
        .encode_to_vec();
        let result = exchange(
            &mut calls,
            ledger::GET_PAYMENT,
            &get.encode_to_vec(),
            read.clone(),
            async { Ok(api.get_payment(get.clone()).await?.encode_to_vec()) },
        )
        .await
        .unwrap();
        assert_eq!(result, read);
        assert_eq!(
            crate::billing::verification_reply(&result, "sku", true).unwrap(),
            status
        );
        assert!(crate::billing::verification_reply(&result.repeat(2), "sku", true).is_err());
    }
    for row in [
        p::Payment {
            origin: 2,
            ..settled()
        },
        p::Payment {
            revision: 0,
            ..settled()
        },
        p::Payment {
            state: 1,
            ..settled()
        },
        p::Payment {
            environment: 1,
            ..settled()
        },
    ] {
        assert!(exchange(
            &mut calls,
            ledger::VERIFY_STORE_PURCHASE,
            &req,
            verify(ResultKind::VerifiedPayment(row)).encode_to_vec(),
            client.call_raw(ledger::VERIFY_STORE_PURCHASE, req.clone(), 3000)
        )
        .await
        .is_err());
    }
    for bad in [
        wire::message(1, settled().encode_to_vec()),
        wire::message(2, wire::message(1, [])),
        wire::joined([
            wire::message(2, wire::message(1, [])),
            wire::message(
                3,
                p::MyEntitlements {
                    premium_until: Some(END),
                    ..coverage()
                }
                .encode_to_vec(),
            ),
        ]),
    ] {
        assert!(exchange(
            &mut calls,
            ledger::GET_PAYMENT,
            &get.encode_to_vec(),
            bad,
            client.call_raw(ledger::GET_PAYMENT, get.encode_to_vec(), 3000)
        )
        .await
        .is_err());
    }
    let lookup = p::GetRefundRequest {
        lookup: Some(p::get_refund_request::Lookup::CreateRefundRequestId(
            KEY.into(),
        )),
    };
    let read = wire::message(1, refund().encode_to_vec());
    assert_eq!(
        exchange(
            &mut calls,
            ledger::GET_REFUND,
            &lookup.encode_to_vec(),
            read.clone(),
            async { Ok(api.get_refund(lookup).await?.encode_to_vec()) }
        )
        .await
        .unwrap(),
        read
    );
    client.close().await;
    host.close().await;
}

#[tokio::test]
async fn billing_superseded_misses_cannot_authorize_retry_or_release_stale_coverage() {
    let (client, host, mut calls) = connected(None).await;
    let update = Change::MyEntitlementsChanged(p::MyEntitlementsChanged { revision: 8 });
    let (path, request, receipt, _) = commands()[3].clone();
    assert!(matches!(
        exchange(
            &mut calls,
            path,
            &request,
            wire::joined([receipt.clone(), sibling(3, update.clone())]),
            client.call_raw(path, request.clone(), 3000)
        )
        .await,
        Err(TinkleError::Sync(_))
    ));
    for (method, bytes) in [
        (ledger::GET_REFUND, wire::message(2, KEY.as_bytes())),
        (ledger::GET_PAYMENT, wire::message(3, KEY.as_bytes())),
        (path, request),
    ] {
        let mut work = Box::pin(client.call_raw(method, bytes, 3000));
        let (sent, reply) = tokio::select! {
            _ = &mut work => panic!("missing {method}"),
            received = tokio::time::timeout(WAIT, calls.recv()) => received.unwrap().unwrap(),
        };
        assert_eq!(sent.method, method);
        client
            .session_generation()
            .unwrap()
            .profile_hint(&[p::Update {
                change: Some(update.clone()),
            }]);
        let outcome = if method == path {
            Outcome::Payload(receipt.clone())
        } else {
            Outcome::Error(syntra_core::proto::RpcError {
                code: crate::ErrorCode::NotFound as i32,
                message: String::new(),
            })
        };
        reply.send(outcome).unwrap();
        assert!(matches!(work.await, Err(TinkleError::Sync(_))));
    }
    assert!(calls.is_empty());
    client.close().await;
    host.close().await;
}

#[tokio::test]
async fn billing_miss_after_denial_or_cache_replacement_is_unresolved() {
    for (method, bytes) in [
        (ledger::GET_REFUND, wire::message(2, KEY.as_bytes())),
        (ledger::GET_PAYMENT, wire::message(3, KEY.as_bytes())),
    ] {
        for retire in [None, Some(false), Some(true)] {
            let db = Arc::new(crate::Storage::open_in_memory().unwrap());
            let (client, host, mut calls) = connected(Some(db.clone())).await;
            let mut work = Box::pin(client.call_raw(method, bytes.clone(), 3000));
            let (sent, reply) = tokio::select! {
                _ = &mut work => panic!("missing {method}"),
                received = tokio::time::timeout(WAIT, calls.recv()) => received.unwrap().unwrap(),
            };
            assert_eq!(sent.payload, bytes);
            match retire {
                Some(true) => {
                    client
                        .session_state
                        .denial(client.session_generation().unwrap());
                }
                Some(false) => {
                    db.clear_principal(OWNER).unwrap();
                }
                None => {}
            }
            let _ = reply.send(Outcome::Error(syntra_core::proto::RpcError {
                code: crate::ErrorCode::NotFound as i32,
                message: String::new(),
            }));
            let error = tokio::time::timeout(WAIT, work).await.unwrap().unwrap_err();
            assert_eq!(error.code() == crate::ErrorCode::NotFound, retire.is_none());
            assert!(calls.is_empty());
            client.close().await;
            host.close().await;
        }
    }
}

#[tokio::test]
async fn billing_held_reads_lose_to_claim_and_each_selector_is_independent() {
    let (client, host, mut calls) = connected(None).await;
    let api = client.payments();
    let snapshot = wire::message(1, coverage().encode_to_vec());
    exchange(
        &mut calls,
        ledger::GET_MY_ENTITLEMENTS,
        &[],
        snapshot.clone(),
        client.call_raw(ledger::GET_MY_ENTITLEMENTS, vec![], 3000),
    )
    .await
    .unwrap();
    let mut old = Box::pin(api.get_my_entitlements(p::GetMyEntitlementsRequest {}));
    let (sent, held) = tokio::select! {
        _ = &mut old => panic!("missing snapshot"),
        received = tokio::time::timeout(WAIT, calls.recv()) => received.unwrap().unwrap(),
    };
    assert_eq!(sent.method, ledger::GET_MY_ENTITLEMENTS);
    let (path, request, claim, _) = commands()[1].clone();
    exchange(
        &mut calls,
        path,
        &request,
        claim,
        client.call_raw(path, request.clone(), 3000),
    )
    .await
    .unwrap();
    held.send(Outcome::Payload(snapshot.clone())).unwrap();
    assert!(matches!(old.await, Err(TinkleError::Sync(_))));
    assert_eq!(
        exchange(
            &mut calls,
            ledger::GET_MY_ENTITLEMENTS,
            &[],
            snapshot.clone(),
            client.call_raw(ledger::GET_MY_ENTITLEMENTS, vec![], 3000)
        )
        .await
        .unwrap(),
        snapshot
    );
    for (id, ok) in [("wrong", false), ("reserved", true)] {
        let req = p::GetInvoiceRequest {
            invoice_id: id.into(),
        };
        let read = exchange(
            &mut calls,
            ledger::GET_INVOICE,
            &req.encode_to_vec(),
            wire::message(1, quote().encode_to_vec()),
            async { Ok(api.get_invoice(req).await?.encode_to_vec()) },
        )
        .await;
        assert_eq!(read.is_ok(), ok);
    }
    for (id, ok) in [("wrong", false), ("p", true)] {
        let req = p::GetPaymentReceiptRequest {
            payment_id: id.into(),
        };
        let receipt = p::GetPaymentReceiptResponse {
            payment: Some(settled()),
            settled_at: 5,
        };
        let read = exchange(
            &mut calls,
            ledger::GET_PAYMENT_RECEIPT,
            &req.encode_to_vec(),
            receipt.encode_to_vec(),
            async { Ok(api.get_payment_receipt(req).await?.encode_to_vec()) },
        )
        .await;
        assert_eq!(read.is_ok(), ok);
    }
    client.close().await;
    host.close().await;
}

#[tokio::test]
async fn billing_refusal_loss_and_interruption_do_not_retry() {
    for (method, request, receipt, _) in commands() {
        for logout in [false, true] {
            let db = Arc::new(crate::Storage::open_in_memory().unwrap());
            let (client, host, mut calls) = connected(Some(db.clone())).await;
            let mut work = Box::pin(client.call_raw(method, request.clone(), 3000));
            let (sent, reply) = tokio::select! {
                _ = &mut work => panic!("missing {method}"),
                received = tokio::time::timeout(WAIT, calls.recv()) => received.unwrap().unwrap(),
            };
            assert_eq!(sent.payload, request);
            if logout {
                client.begin_signed_out(crate::SessionSignOutReason::SelfLogout);
            } else {
                db.clear_principal(OWNER).unwrap();
            }
            let _ = reply.send(Outcome::Payload(receipt.clone()));
            assert!(work.await.is_err());
            assert!(calls.is_empty());
            client.close().await;
            host.close().await;
        }
        let (client, host, mut calls) = connected(None).await;
        let before = crate::CancelToken::new();
        before.cancel();
        assert_eq!(
            client
                .call_raw_cancellable(method, request.clone(), 3000, &before)
                .await
                .unwrap_err()
                .code(),
            crate::ErrorCode::Cancelled
        );
        assert!(calls.is_empty());
        for refused in [true, false] {
            let mut work = Box::pin(client.call_raw(method, request.clone(), 3000));
            let (sent, reply) = tokio::select! {
                _ = &mut work => panic!("missing {method}"),
                received = tokio::time::timeout(WAIT, calls.recv()) => received.unwrap().unwrap(),
            };
            assert_eq!(sent.payload, request);
            assert_eq!(sent.method, method);
            if refused {
                reply
                    .send(Outcome::Error(syntra_core::proto::RpcError {
                        code: crate::ErrorCode::Aborted as i32,
                        message: "private".into(),
                    }))
                    .unwrap();
            } else {
                host.suspend();
            }
            let error = work.await.unwrap_err();
            assert_eq!(error.is_unknown_outcome(), !refused);
            assert!(!error.to_string().contains("private"));
            assert!(calls.is_empty());
        }
        client.close().await;
        host.close().await;
        tokio::time::timeout(WAIT, sticker_command_tests::interrupted(method, request))
            .await
            .unwrap();
    }
}
