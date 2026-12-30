use super::*;
use crate::session_review_tests::{mutation_response as wire, support};
use std::{cell::RefCell, sync::Arc, time::Duration};
use syntra_core::{
    proto::{frame, rpc_result::Outcome as Reply, Frame, RpcError, RpcRequest, RpcResult},
    secure_channel::{self, Secret32},
    ErrorCode,
};
use tokio::sync::{mpsc, oneshot};

const SUBMIT: &str = "D5bd87d0-f7f3-4532-9a76-5ea1e21a9714";
const PRODUCT: &str = "fixture-order";
const INVOICE: &str = "fixture-invoice";

fn quote() -> p::Invoice {
    p::Invoice {
        invoice_id: INVOICE.into(),
        product_id: PRODUCT.into(),
        origin: p::PaymentOrigin::OtherInvoice as i32,
        environment: p::PaymentEnvironment::Lab as i32,
        amount: Some(p::PaymentAmount {
            currency: "USD".into(),
            minor_units: 123,
        }),
        expires_at: 1, // Too late to start checkout; still eligible for lookup.
    }
}

fn original() -> AmbiguousSubmission {
    AmbiguousSubmission {
        revision: 1,
        owner: 42,
        trust: support::trust(),
        submit_request_id: SUBMIT.into(),
        invoice: quote().encode_to_vec(),
    }
}

type Journal = RefCell<Option<AmbiguousSubmission>>;

impl ProtectedSubmissions for Journal {
    fn ambiguous(&self, owner: i64, invoice_id: &str) -> Result<Option<AmbiguousSubmission>, E> {
        assert_eq!((owner, invoice_id), (42, INVOICE));
        Ok(self.borrow().clone())
    }
}

fn row() -> p::Payment {
    let invoice = quote();
    p::Payment {
        invoice_id: Some(invoice.invoice_id),
        product_id: invoice.product_id,
        origin: invoice.origin,
        environment: invoice.environment,
        amount: invoice.amount,
        payment_id: "fixture-payment".into(),
        revision: u64::MAX,
        state: p::PaymentState::Succeeded as i32,
        ..Default::default()
    }
}

fn response(payment: p::Payment) -> Vec<u8> {
    wire::message(1, payment.encode_to_vec())
}

fn pending() -> Vec<u8> {
    response(p::Payment {
        revision: 1,
        state: p::PaymentState::Pending as i32,
        ..row()
    })
}

#[test]
fn rejects_foreign_rows_store_lineage_and_ambiguous_original_wire() {
    let check = |bytes: Vec<u8>| settlement(&quote(), &bytes);
    let good = response(row());
    assert_eq!(check(good.clone()).unwrap(), Outcome::Settled);
    for bytes in [
        vec![],
        vec![0xff],
        vec![0; LIMIT + 1],
        good.repeat(2),
        wire::joined([pending(), good.clone()]),
        wire::joined([good.clone(), pending()]),
        wire::message(2, []),
        wire::joined([wire::message(2, []), good.clone()]),
        wire::joined([good.clone(), wire::message(3, [])]),
        wire::joined([good, wire::scalar(99, 1)]),
        wire::message(1, wire::joined([wire::scalar(2, 1), row().encode_to_vec()])),
        wire::message(
            1,
            wire::joined([wire::message(5, wire::scalar(2, 1)), row().encode_to_vec()]),
        ),
    ] {
        assert!(matches!(check(bytes), Err(E::Invalid)));
    }
    let changes: &[fn(&mut p::Payment)] = &[
        |r| r.payment_id.clear(),
        |r| r.revision = 0,
        |r| r.state = 0,
        |r| r.state = 99,
        |r| r.environment = p::PaymentEnvironment::Production as i32,
        |r| r.origin = p::PaymentOrigin::Apple as i32,
        |r| r.origin = p::PaymentOrigin::Play as i32,
        |r| r.billing_source_id = Some("lineage".into()),
        |r| r.product_id = "premium".into(),
        |r| r.invoice_id = None,
        |r| r.invoice_id = Some("other".into()),
        |r| r.amount = None,
        |r| r.amount.as_mut().unwrap().minor_units += 1,
        |r| r.amount.as_mut().unwrap().currency = "EUR".into(),
        |r| r.refund_id = Some(" ".into()),
        |r| {
            r.state = p::PaymentState::Pending as i32;
            r.refund_id = Some("refund".into());
        },
    ];
    for change in changes {
        let mut payment = row();
        change(&mut payment);
        assert!(matches!(check(response(payment)), Err(E::Invalid)));
    }
}

struct Keys;
impl secure_channel::KeyStore for Keys {
    fn lookup(&self, _: &secure_channel::Context) -> Result<Secret32, secure_channel::Error> {
        Ok(Secret32::new([9; 32]))
    }
}

struct Gateway {
    host: syntra_net::tcp::HostHandle,
    calls: mpsc::Receiver<(RpcRequest, oneshot::Sender<Reply>)>,
}

impl Gateway {
    async fn connect() -> (Client, Self) {
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let mut enrollment = crate::Enrollment::new([9; 32], [8; 8], 1).unwrap();
        enrollment.active_user_id = Some(42);
        let client = Client::new(
            support::config(listener.local_addr().unwrap()),
            crate::TrustSource::Returning {
                trust: support::trust(),
                enrollment,
            },
            crate::InMemoryCursorStore::new(),
        );
        client.set_principal_user_id(42).await;
        let (tx, calls) = mpsc::channel(2);
        let accept = async {
            let mut security = support::server_security();
            security.mode = secure_channel::Mode::Returning;
            security.store = Some(Arc::new(Keys));
            support::accept_with_security(
                listener.accept().await.unwrap().0,
                security,
                move |r, _| {
                    let tx = tx.clone();
                    async move {
                        let outcome = if r.method
                            == tinkle_sdk_schema::methods::accountservice::GET_SESSIONS
                        {
                            Reply::Payload(vec![])
                        } else {
                            let (reply, rx) = oneshot::channel();
                            tx.send((r, reply)).await.unwrap();
                            rx.await.unwrap_or(Reply::Payload(vec![]))
                        };
                        Frame {
                            body: Some(frame::Body::Result(RpcResult {
                                outcome: Some(outcome),
                            })),
                            ..Default::default()
                        }
                    }
                },
            )
            .await
            .unwrap()
        };
        let (result, host) = tokio::join!(client.connect(), accept);
        result.unwrap();
        (client, Self { host, calls })
    }

    async fn lookup(&mut self) -> oneshot::Sender<Reply> {
        let (request, reply) = tokio::time::timeout(Duration::from_secs(5), self.calls.recv())
            .await
            .unwrap()
            .unwrap();
        assert_eq!(request.method, GET_PAYMENT);
        // Field 2 only, byte for byte. Neither payment ID nor verify UUID.
        assert_eq!(request.payload, wire::message(2, SUBMIT));
        reply
    }

    async fn close(self, client: Client) {
        client.close().await;
        self.host.close().await;
        assert!(self.calls.is_empty());
    }
}

#[tokio::test]
async fn invoice_handles_never_authorize_unconfigured_provider_operations() {
    use tinkle_sdk_schema::methods::paymentsservice as pay;
    let (client, server) = Gateway::connect().await;
    let form = p::GetPaymentFormRequest {
        invoice_id: INVOICE.into(),
    };
    let validate = p::ValidatePaymentDetailsRequest {
        request_id: SUBMIT.into(),
        form_id: "form".into(),
        provider_token: vec![1, 2, 3].into(),
    };
    let submit = p::SubmitPaymentRequest {
        request_id: SUBMIT.into(),
        invoice_id: INVOICE.into(),
        validated_details_id: "protected".into(),
    };
    let billing = client.payments();
    for (method, bytes, err) in [
        (
            pay::GET_PAYMENT_FORM,
            form.encode_to_vec(),
            billing.get_payment_form(form).await.unwrap_err(),
        ),
        (
            pay::VALIDATE_PAYMENT_DETAILS,
            validate.encode_to_vec(),
            billing
                .validate_payment_details(validate)
                .await
                .unwrap_err(),
        ),
        (
            pay::SUBMIT_PAYMENT,
            submit.encode_to_vec(),
            billing.submit_payment(submit).await.unwrap_err(),
        ),
    ] {
        assert!(matches!(err, TinkleError::Configuration(_)));
        for result in [
            client.call_raw(method, bytes.clone(), 100).await,
            client
                .call_raw_cancellable(method, bytes, 100, &crate::CancelToken::new())
                .await,
        ] {
            assert!(matches!(result, Err(TinkleError::Configuration(_))));
        }
        assert!(server.calls.is_empty());
    }
    server.close(client).await;
}

#[tokio::test]
async fn refuses_missing_foreign_or_corrupt_protected_records_before_lookup() {
    let (client, server) = Gateway::connect().await;
    let mut lab = LabProduct {
        trust: &support::trust(),
        product_id: PRODUCT,
    };
    let journal = Journal::new(None);
    assert!(matches!(
        lab.recover(&client, &journal, 42, INVOICE).await,
        Err(E::Storage)
    ));
    let bad_records: &[fn(&mut AmbiguousSubmission)] = &[
        |r| r.owner = 43,
        |r| r.trust.server_key_id += 1,
        |r| r.revision = 0,
        |r| r.submit_request_id = "00000000-0000-0000-0000-000000000000".into(),
        |r| r.submit_request_id = "not-a-uuid".into(),
        |r| r.invoice = vec![0xff],
        |r| r.invoice = r.invoice.repeat(2),
        |r| r.invoice = vec![0; LIMIT + 1],
    ];
    for change in bad_records {
        let mut record = original();
        change(&mut record);
        journal.replace(Some(record));
        assert!(matches!(
            lab.recover(&client, &journal, 42, INVOICE).await,
            Err(E::Storage)
        ));
    }
    let bad_quotes: &[fn(&mut p::Invoice)] = &[
        |q| q.invoice_id.clear(),
        |q| q.product_id = "premium".into(),
        |q| q.environment = p::PaymentEnvironment::Production as i32,
        |q| q.origin = p::PaymentOrigin::Apple as i32,
        |q| q.origin = p::PaymentOrigin::Play as i32,
        |q| q.amount = None,
        |q| q.amount.as_mut().unwrap().minor_units = -1,
        |q| q.amount.as_mut().unwrap().currency = "usd".into(),
        |q| q.expires_at = 0,
    ];
    for change in bad_quotes {
        let mut invoice = quote();
        change(&mut invoice);
        journal.replace(Some(AmbiguousSubmission {
            invoice: invoice.encode_to_vec(),
            ..original()
        }));
        assert!(matches!(
            lab.recover(&client, &journal, 42, INVOICE).await,
            Err(E::Storage)
        ));
    }
    journal.replace(Some(original()));
    assert!(matches!(
        lab.recover(&client, &journal, 43, INVOICE).await,
        Err(E::Invalid)
    ));
    let mut other = support::trust();
    other.scope.push('x');
    lab.trust = &other;
    assert!(matches!(
        lab.recover(&client, &journal, 42, INVOICE).await,
        Err(E::Invalid)
    ));
    server.close(client).await;
}

#[tokio::test]
async fn only_the_original_selector_is_sent_even_on_miss_or_uncertainty() {
    let lab = LabProduct {
        trust: &support::trust(),
        product_id: PRODUCT,
    };
    let error = |code: ErrorCode| {
        Reply::Error(RpcError {
            code: code as i32,
            message: "private diagnostic".into(),
        })
    };
    for (reply, expected) in [
        (error(ErrorCode::Unavailable), Outcome::Unresolved),
        (error(ErrorCode::NotFound), Outcome::NotFound),
        (Reply::Payload(pending()), Outcome::Pending),
        (
            Reply::Payload(response(p::Payment {
                state: p::PaymentState::Failed as i32,
                ..row()
            })),
            Outcome::Failed,
        ),
        (Reply::Payload(response(row())), Outcome::Settled),
        (
            Reply::Payload(response(p::Payment {
                refund_id: Some("linked".into()),
                ..row()
            })),
            Outcome::SettledWithRefundRecord,
        ),
    ] {
        let journal = Journal::new(Some(original()));
        let (client, mut server) = Gateway::connect().await;
        let (result, ()) = tokio::join!(lab.recover(&client, &journal, 42, INVOICE), async {
            server.lookup().await.send(reply).unwrap();
        });
        assert_eq!(result.unwrap(), expected);
        server.close(client).await;
        assert!(journal.into_inner() == Some(original()));
    }
}

#[tokio::test]
async fn competing_original_lookups_cannot_deliver_pending_after_journal_retirement() {
    let (client, mut server) = Gateway::connect().await;
    let lab = LabProduct {
        trust: &support::trust(),
        product_id: PRODUCT,
    };
    let journal = Journal::new(Some(original()));
    let recover = || lab.recover(&client, &journal, 42, INVOICE);
    let (first, ()) = tokio::join!(recover(), async {
        let reply = server.lookup().await;
        reply.send(Reply::Payload(pending())).unwrap();
    });
    assert_eq!(first.unwrap(), Outcome::Pending);

    // Delay polling this caller, not the gateway, while two explicit reads finish.
    let mut delayed = Box::pin(recover());
    let reply = tokio::select! {
        _ = &mut delayed => panic!("lookup completed before the reply"),
        reply = server.lookup() => reply,
    };
    reply.send(Reply::Payload(pending())).unwrap();
    for _ in 0..2 {
        let (result, ()) = tokio::join!(recover(), async {
            let reply = server.lookup().await;
            reply.send(Reply::Payload(response(row()))).unwrap();
        });
        assert_eq!(result.unwrap(), Outcome::Settled);
        assert!(*journal.borrow() == Some(original()));
    }
    assert!(journal.replace(None) == Some(original()));
    assert!(matches!(delayed.await, Err(E::Storage)));
    assert!(journal.into_inner().is_none());
    server.close(client).await;
}

#[tokio::test]
async fn stale_miss_cannot_transfer_to_a_different_submit_uuid_at_the_same_revision() {
    let (client, mut server) = Gateway::connect().await;
    let lab = LabProduct {
        trust: &support::trust(),
        product_id: PRODUCT,
    };
    let journal = Journal::new(Some(original()));
    let replacement = AmbiguousSubmission {
        submit_request_id: "45361c17-9121-41a1-b118-573408a1ecaa".into(),
        ..original()
    };
    let (result, ()) = tokio::join!(lab.recover(&client, &journal, 42, INVOICE), async {
        let reply = server.lookup().await;
        // Even a faulty host reusing a revision cannot redirect the keyed miss.
        journal.replace(Some(replacement.clone()));
        reply
            .send(Reply::Error(RpcError {
                code: ErrorCode::NotFound as i32,
                message: String::new(),
            }))
            .unwrap();
    });
    assert!(matches!(result, Err(E::Storage)));
    assert!(journal.into_inner() == Some(replacement));
    server.close(client).await;
}

#[test]
fn dropped_lookup_reopens_the_same_synthetic_host_record_on_a_fresh_runtime() {
    // Test data only. The SDK never serializes this projection or owns a file store.
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("synthetic-slot");
    let slot = original();
    let bytes = serde_json::to_vec(&(
        slot.revision,
        slot.owner,
        slot.trust.server_public_key,
        slot.trust.server_key_id,
        slot.trust.scope,
        slot.submit_request_id,
        slot.invoice,
    ))
    .unwrap();
    std::fs::write(&path, &bytes).unwrap();
    for interrupt in [true, false] {
        let (revision, owner, server_public_key, server_key_id, scope, submit_request_id, invoice) =
            serde_json::from_slice(&std::fs::read(&path).unwrap()).unwrap();
        let journal = Journal::new(Some(AmbiguousSubmission {
            revision,
            owner,
            trust: ServerTrust {
                server_public_key,
                server_key_id,
                scope,
            },
            submit_request_id,
            invoice,
        }));
        tokio::runtime::Builder::new_current_thread()
            .enable_all()
            .build()
            .unwrap()
            .block_on(async {
                let lab = LabProduct {
                    trust: &support::trust(),
                    product_id: PRODUCT,
                };
                let (client, mut server) = Gateway::connect().await;
                let mut read = Box::pin(lab.recover(&client, &journal, 42, INVOICE));
                let reply = tokio::select! {
                    _ = &mut read => panic!("lookup completed before the reply"),
                    reply = server.lookup() => reply,
                };
                if interrupt {
                    drop(read);
                    let _ = reply.send(Reply::Payload(response(row())));
                } else {
                    reply.send(Reply::Payload(response(row()))).unwrap();
                    assert_eq!(read.await.unwrap(), Outcome::Settled);
                }
                server.close(client).await;
            });
        assert!(journal.into_inner() == Some(original()));
        assert!(std::fs::read(&path).unwrap() == bytes);
    }
}

#[tokio::test]
async fn rejects_merged_reply_and_fences_held_success_on_journal_or_principal_replacement() {
    let (client, mut server) = Gateway::connect().await;
    let lab = LabProduct {
        trust: &support::trust(),
        product_id: PRODUCT,
    };
    let journal = Journal::new(Some(original()));
    let recover = || lab.recover(&client, &journal, 42, INVOICE);
    let (malformed, ()) = tokio::join!(recover(), async {
        server
            .lookup()
            .await
            .send(Reply::Payload(response(row()).repeat(2)))
            .unwrap();
    });
    assert!(matches!(malformed, Err(E::Invalid)));
    let (replaced, ()) = tokio::join!(recover(), async {
        let reply = server.lookup().await;
        journal.borrow_mut().as_mut().unwrap().revision += 1;
        reply.send(Reply::Payload(response(row()))).unwrap();
    });
    assert!(matches!(replaced, Err(E::Storage)));
    let (retired, ()) = tokio::join!(recover(), async {
        let reply = server.lookup().await;
        client.set_principal_user_id(43).await;
        client.set_principal_user_id(42).await;
        let _ = reply.send(Reply::Payload(response(row())));
    });
    assert_eq!(retired.unwrap(), Outcome::Unresolved);
    server.close(client).await;
}
