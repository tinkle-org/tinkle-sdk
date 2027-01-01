//! Deterministic LAB receipts. The host owns the substituted store and journal.
use super::*;
use store_purchase_result::Outcome;
use tinkle_sdk_schema::methods::paymentsservice as rpc;

#[derive(Default)]
pub(super) struct Store {
    claims: u8,
    reserved: Option<Invoice>,
    verification: Option<String>,
    recovered: bool,
    refused: bool,
    refund: Option<String>,
    keys: BTreeSet<String>,
}

const END: i64 = 4_102_444_800;

fn settlement() -> Payment {
    Payment {
        payment_id: "delivery".into(),
        product_id: "parcel".into(),
        invoice_id: Some("other".into()),
        origin: PaymentOrigin::OtherInvoice as i32,
        environment: PaymentEnvironment::Lab as i32,
        state: PaymentState::Succeeded as i32,
        revision: u64::MAX,
        amount: Some(PaymentAmount {
            currency: "USD".into(),
            minor_units: i64::MAX,
        }),
        ..Default::default()
    }
}

fn refund(reversed: bool) -> Refund {
    Refund {
        payment_id: "delivery".into(),
        refund_id: "refund".into(),
        revision: 1 + u64::from(reversed),
        state: if reversed {
            RefundState::Succeeded
        } else {
            RefundState::Pending
        } as i32,
    }
}

impl Store {
    fn coverage(&self) -> MyEntitlements {
        MyEntitlements {
            environment: PaymentEnvironment::Lab as i32,
            revision: 7 + 2 * u64::from(self.claims) + u64::from(self.reserved.is_some()),
            checkout_unresolved: self.reserved.is_some(),
            reserved_checkout: self.reserved.clone(),
            ..Default::default()
        }
    }

    fn original(&mut self, id: &str) -> bool {
        id.len() == 36 && self.keys.insert(id.to_owned())
    }

    pub(super) fn reply(&mut self, method: &str, bytes: &[u8]) -> Option<HandlerOutcome> {
        use get_payment_request::Lookup;
        Some(match method {
            rpc::GET_MY_ENTITLEMENTS if bytes.is_empty() => payload(GetMyEntitlementsResponse {
                entitlements: Some(self.coverage()),
                checkout_fence: if self.reserved.is_none() && self.claims < 2 {
                    vec![self.claims + 1].into()
                } else {
                    Default::default()
                },
            }),
            rpc::CREATE_INVOICE if self.reserved.is_none() && self.claims < 2 => {
                let request = CreateInvoiceRequest::decode(bytes).ok()?;
                let create_invoice_request::Purpose::Premium(selection) = request.purpose? else {
                    return None;
                };
                if selection.product
                    != Some(premium_checkout_request::Product::AppleProductId(
                        "monthly".into(),
                    ))
                    || selection.checkout_fence[..] != [self.claims + 1]
                    || !self.original(&request.request_id)
                {
                    return None;
                }
                self.reserved = Some(Invoice {
                    invoice_id: format!("quote-{}", self.claims + 1),
                    product_id: "monthly".into(),
                    environment: PaymentEnvironment::Lab as i32,
                    origin: PaymentOrigin::Apple as i32,
                    expires_at: END,
                    amount: None,
                });
                payload(CreateInvoiceResponse {
                    invoice: self.reserved.clone(),
                    ..Default::default()
                })
            }
            rpc::CLAIM_STORE_CHECKOUT if self.claims < 2 => {
                let claim = ClaimStoreCheckoutRequest::decode(bytes).ok()?;
                if claim.invoice_id != self.reserved.as_ref()?.invoice_id
                    || claim.expected_revision != self.coverage().revision
                    || !self.original(&claim.request_id)
                {
                    return None;
                }
                self.reserved = None;
                self.claims += 1;
                payload(ClaimStoreCheckoutResponse {
                    store_intent: Some(StorePurchaseIntent {
                        intent_id: format!("launch-{}", self.claims),
                        expires_at: END,
                        binding: Some(store_purchase_intent::Binding::AppleAppAccountToken(
                            format!("44444444-4444-4444-8444-44444444444{}", self.claims),
                        )),
                    }),
                    ..Default::default()
                })
            }
            rpc::VERIFY_STORE_PURCHASE if self.claims == 2 => {
                let request = VerifyStorePurchaseRequest::decode(bytes).ok()?;
                let verify_store_purchase_request::Evidence::AppleSignedTransaction(signed) =
                    request.evidence?
                else {
                    return None;
                };
                if !self.original(&request.request_id) {
                    return None;
                }
                let outcome = match (signed.as_str(), request.intent_id.as_deref()) {
                    ("local-purchase", Some("launch-2")) if self.verification.is_none() => {
                        self.verification = Some(request.request_id);
                        Outcome::Pending(Default::default())
                    }
                    ("local-restore", None) if self.recovered && !self.refused => {
                        self.refused = true;
                        Outcome::NotCompleted(Default::default())
                    }
                    _ => return None,
                };
                payload(VerifyStorePurchaseResponse {
                    result: Some(StorePurchaseResult {
                        outcome: Some(outcome),
                    }),
                    entitlements: Some(self.coverage()),
                    updates: vec![],
                })
            }
            rpc::GET_PAYMENT => {
                let key = GetPaymentRequest::decode(bytes).ok()?.lookup?;
                let mut response = GetPaymentResponse::default();
                let outcome = match key {
                    Lookup::VerifyStorePurchaseRequestId(id)
                        if !self.recovered && Some(&id) == self.verification.as_ref() =>
                    {
                        self.recovered = true;
                        response.entitlements = Some(self.coverage());
                        get_payment_response::Outcome::Verification(StorePurchaseResult {
                            outcome: Some(Outcome::VerifiedPayment(Payment {
                                payment_id: "monthly-paid".into(),
                                product_id: "monthly".into(),
                                origin: PaymentOrigin::Apple as i32,
                                environment: PaymentEnvironment::Lab as i32,
                                state: PaymentState::Succeeded as i32,
                                revision: 1,
                                ..Default::default()
                            })),
                        })
                    }
                    Lookup::PaymentId(id) if id == "delivery" => {
                        get_payment_response::Outcome::Payment(settlement())
                    }
                    _ => return None,
                };
                response.outcome = Some(outcome);
                payload(response)
            }
            rpc::LIST_PAYMENTS if self.refused => {
                let req = ListPaymentsRequest::decode(bytes).ok()?;
                if req.limit != 100 || !req.cursor.is_empty() {
                    return None;
                }
                payload(ListPaymentsResponse {
                    payments: vec![settlement()],
                    ..Default::default()
                })
            }
            rpc::GET_PAYMENT_RECEIPT
                if GetPaymentReceiptRequest::decode(bytes).ok()?.payment_id == "delivery" =>
            {
                payload(GetPaymentReceiptResponse {
                    payment: Some(settlement()),
                    settled_at: 123,
                })
            }
            rpc::CREATE_REFUND if self.refund.is_none() => {
                let req = CreateRefundRequest::decode(bytes).ok()?;
                if req.payment_id != "delivery" || !self.original(&req.request_id) {
                    return None;
                }
                self.refund = Some(req.request_id);
                payload(CreateRefundResponse {
                    refund: Some(refund(false)),
                    ..Default::default()
                })
            }
            rpc::GET_REFUND => {
                let expected =
                    get_refund_request::Lookup::CreateRefundRequestId(self.refund.clone()?);
                if GetRefundRequest::decode(bytes).ok()?.lookup != Some(expected) {
                    return None;
                }
                payload(GetRefundResponse {
                    refund: Some(refund(true)),
                })
            }
            _ => return None,
        })
    }
}
