//! A checkout quote, a single launch permit and historical settlement are distinct.
use super::*;
use crate::{billing::validation as valid, enrollment::uuid};
use p::{
    get_payment_request::Lookup, get_refund_request::Lookup as RefundLookup,
    PaymentOrigin as Origin,
};
use std::{
    sync::atomic::AtomicU64,
    time::{SystemTime, UNIX_EPOCH},
};
use tinkle_sdk_schema::methods::paymentsservice as ledger;

fn invalid() -> TinkleError {
    TinkleError::Codec("invalid billing selector or receipt".into())
}

pub(super) enum Selection {
    Create(Origin, Option<String>),
    Claim,
    Refund(String),
    Verify(Origin),
    Coverage,
    Quote(String),
    Receipt(String),
    Payment(Lookup),
    RefundRead(RefundLookup),
}

pub(super) struct Fence<'a> {
    clock: &'a AtomicU64,
    read: Option<u64>,
    verification: Option<u64>,
    expires: Option<i64>,
}

impl Drop for Fence<'_> {
    fn drop(&mut self) {
        if self.read.is_none() {
            // Even a cancelled or lost command may have changed the ledger.
            self.clock.fetch_add(1, Ordering::SeqCst);
        }
    }
}

impl Fence<'_> {
    /// An unavailable entitlement cannot keep advertising checkout. Do not
    /// invalidate a successor or turn an overlapping command's odd epoch even.
    pub(super) fn withdraw_coverage(&self) {
        if let Some(epoch) = self.read {
            let _ = self.clock.compare_exchange(
                epoch,
                epoch.wrapping_add(2),
                Ordering::SeqCst,
                Ordering::SeqCst,
            );
        }
    }

    pub(super) fn check(&self) -> Result<(), TinkleError> {
        if self
            .read
            .or(self.verification)
            .is_some_and(|epoch| self.clock.load(Ordering::SeqCst) != epoch)
            || self.expires.is_some_and(|end| {
                end <= 0
                    || !SystemTime::now()
                        .duration_since(UNIX_EPOCH)
                        .is_ok_and(|now| now.as_secs() < end as u64)
            })
        {
            return Err(TinkleError::Sync(
                "billing snapshot no longer current".into(),
            ));
        }
        Ok(())
    }
}

impl Selection {
    pub(super) fn decode(method: &str, bytes: &[u8]) -> Result<(Self, Vec<u8>), TinkleError> {
        use p::{
            create_invoice_request::Purpose, premium_checkout_request::Product,
            verify_store_purchase_request::Evidence,
        };
        macro_rules! request {
            ($ty:ident, $r:ident, $select:expr) => {{
                let $r = p::$ty::decode(bytes).map_err(|_| invalid())?;
                let encoded = $r.encode_to_vec();
                Ok(($select, encoded))
            }};
        }
        match method {
            ledger::CREATE_INVOICE => request!(CreateInvoiceRequest, r, {
                if !uuid(&r.request_id) {
                    return Err(invalid());
                }
                match r.purpose {
                    Some(Purpose::Premium(q)) if !q.checkout_fence.is_empty() => match q.product {
                        Some(Product::AppleProductId(id)) if valid::id(&id) => {
                            Self::Create(Origin::Apple, Some(id))
                        }
                        Some(Product::PlayProductId(id)) if valid::id(&id) => {
                            Self::Create(Origin::Play, Some(id))
                        }
                        _ => return Err(invalid()),
                    },
                    Some(Purpose::OtherOrderId(id)) if valid::id(&id) => {
                        Self::Create(Origin::OtherInvoice, None)
                    }
                    _ => return Err(invalid()),
                }
            }),
            ledger::CLAIM_STORE_CHECKOUT => request!(ClaimStoreCheckoutRequest, r, {
                if !uuid(&r.request_id) || !valid::id(&r.invoice_id) || r.expected_revision == 0 {
                    return Err(invalid());
                }
                Self::Claim
            }),
            ledger::CREATE_REFUND => request!(CreateRefundRequest, r, {
                if !uuid(&r.request_id) || !valid::id(&r.payment_id) {
                    return Err(invalid());
                }
                Self::Refund(r.payment_id)
            }),
            ledger::VERIFY_STORE_PURCHASE => request!(VerifyStorePurchaseRequest, r, {
                if !uuid(&r.request_id) || r.intent_id.as_deref().is_some_and(|v| !valid::id(v)) {
                    return Err(invalid());
                }
                Self::Verify(match r.evidence {
                    Some(Evidence::AppleSignedTransaction(s)) if !s.trim().is_empty() => {
                        Origin::Apple
                    }
                    Some(Evidence::PlayPurchaseToken(s)) if !s.trim().is_empty() => Origin::Play,
                    _ => return Err(invalid()),
                })
            }),
            ledger::GET_MY_ENTITLEMENTS if bytes.is_empty() => Ok((Self::Coverage, vec![])),
            ledger::GET_INVOICE => request!(GetInvoiceRequest, r, {
                if !valid::id(&r.invoice_id) {
                    return Err(invalid());
                }
                Self::Quote(r.invoice_id)
            }),
            ledger::GET_PAYMENT_RECEIPT => request!(GetPaymentReceiptRequest, r, {
                if !valid::id(&r.payment_id) {
                    return Err(invalid());
                }
                Self::Receipt(r.payment_id)
            }),
            ledger::GET_PAYMENT => request!(GetPaymentRequest, r, {
                Self::Payment(
                    r.lookup
                        .filter(|key| match key {
                            Lookup::PaymentId(id) => valid::id(id),
                            Lookup::VerifyStorePurchaseRequestId(id)
                            | Lookup::SubmitPaymentRequestId(id) => uuid(id),
                        })
                        .ok_or_else(invalid)?,
                )
            }),
            ledger::GET_REFUND => request!(GetRefundRequest, r, {
                Self::RefundRead(
                    r.lookup
                        .filter(|key| match key {
                            RefundLookup::RefundId(id) => valid::id(id),
                            RefundLookup::CreateRefundRequestId(id) => uuid(id),
                        })
                        .ok_or_else(invalid)?,
                )
            }),
            _ => Err(invalid()),
        }
    }

    pub(super) fn bind<'a>(&self, caller: &'a Client) -> Result<Fence<'a>, TinkleError> {
        caller.check_owner_read(None)?;
        let clock = &caller
            .bound_transfer_generation()
            .ok_or_else(closed)?
            .billing_changes;
        let epoch = clock.load(Ordering::SeqCst);
        let write = matches!(
            self,
            Self::Create(..) | Self::Claim | Self::Refund(_) | Self::Verify(_)
        );
        if epoch & 1 != 0
            || write
                && clock
                    .compare_exchange(epoch, epoch + 1, Ordering::SeqCst, Ordering::SeqCst)
                    .is_err()
        {
            return Err(TinkleError::Sync("billing operation in progress".into()));
        }
        Ok(Fence {
            clock,
            read: (!write).then_some(epoch),
            verification: matches!(self, Self::Verify(_)).then_some(epoch + 1),
            expires: None,
        })
    }

    pub(super) fn validate(
        self,
        rpc: &MethodInfo,
        raw: &[u8],
        entries: &mut Vec<p::Update>,
        fence: &mut Fence<'_>,
    ) -> Result<Checked, TinkleError> {
        let wire = if fence.read.is_some() {
            mutation_response::exact_fields(rpc.output_type, raw).map(|()| raw.to_vec())
        } else {
            mutation_response::action_receipt(rpc.path, raw, entries)
        };
        let result = wire.and_then(|wire| {
            self.check_result(&wire, entries, fence)?;
            fence.check()?;
            Ok(wire)
        });
        rooms::repair_body_hints(entries, result.is_ok());
        Ok(Checked {
            bytes: result?,
            positives: vec![],
            bodies: vec![],
        })
    }

    fn check_result(
        self,
        bytes: &[u8],
        entries: &[p::Update],
        fence: &mut Fence<'_>,
    ) -> Result<(), TinkleError> {
        use p::{get_payment_response::Outcome, store_purchase_intent::Binding};
        macro_rules! reply {
            ($ty:ident) => {
                p::$ty::decode(bytes).map_err(|_| invalid())?
            };
        }
        let ok = match self {
            Self::Create(origin, product) => {
                let r = reply!(CreateInvoiceResponse);
                // Exact retries can return a historical, already expired quote.
                #[allow(deprecated)]
                let reserve_only = r.store_intent.is_none();
                reserve_only
                    && r.invoice.is_some_and(|q| {
                        valid::invoice(&q)
                            && q.origin() == origin
                            && product.is_none_or(|id| q.product_id == id)
                    })
            }
            Self::Claim => reply!(ClaimStoreCheckoutResponse)
                .store_intent
                .is_none_or(|intent| {
                    fence.expires = Some(intent.expires_at);
                    valid::id(&intent.intent_id)
                        && match intent.binding {
                            Some(Binding::AppleAppAccountToken(token)) => uuid(&token),
                            Some(Binding::PlayObfuscatedAccountId(id)) => valid::id(&id),
                            None => false,
                        }
                }),
            Self::Refund(id) => reply!(CreateRefundResponse)
                .refund
                .is_some_and(|r| valid::refund(&r) && r.payment_id == id),
            Self::Verify(origin) => {
                let r = reply!(VerifyStorePurchaseResponse);
                let e = r.entitlements.ok_or_else(invalid)?;
                // Do not expose an obsolete grant or synthesize a new one from
                // a hint. The retained verify UUID still names the occurrence.
                if entries.iter().any(|u| match &u.change {
                    Some(Change::MyEntitlementsChanged(h)) => h.revision > e.revision,
                    Some(Change::ReconciliationRequired(_)) => true,
                    _ => false,
                }) {
                    return Err(TinkleError::Sync("newer billing snapshot required".into()));
                }
                fence.expires = valid::coverage(&e, &[]).map_err(|_| invalid())?;
                r.result
                    .is_some_and(|result| valid::store_result(&result, Some(origin)))
            }
            Self::Coverage => {
                let r = reply!(GetMyEntitlementsResponse);
                fence.expires =
                    valid::coverage(&r.entitlements.ok_or_else(invalid)?, &r.checkout_fence)
                        .map_err(|_| invalid())?;
                true
            }
            Self::Quote(id) => reply!(GetInvoiceResponse)
                .invoice
                .is_some_and(|q| valid::invoice(&q) && q.invoice_id == id),
            Self::Receipt(id) => {
                let r = reply!(GetPaymentReceiptResponse);
                r.settled_at > 0
                    && r.payment.is_some_and(|row| {
                        valid::payment(&row)
                            && row.payment_id == id
                            && row.state() == p::PaymentState::Succeeded
                    })
            }
            Self::RefundRead(key) => reply!(GetRefundResponse).refund.is_some_and(|r| {
                valid::refund(&r) && !matches!(key, RefundLookup::RefundId(id) if id != r.refund_id)
            }),
            Self::Payment(key) => {
                let r = reply!(GetPaymentResponse);
                match (key, r.outcome.ok_or_else(invalid)?) {
                    (Lookup::VerifyStorePurchaseRequestId(_), Outcome::Verification(result)) => {
                        fence.expires = valid::coverage(&r.entitlements.ok_or_else(invalid)?, &[])
                            .map_err(|_| invalid())?;
                        valid::store_result(&result, None)
                    }
                    (Lookup::PaymentId(id), Outcome::Payment(row)) => {
                        r.entitlements.is_none() && valid::payment(&row) && row.payment_id == id
                    }
                    (Lookup::SubmitPaymentRequestId(_), Outcome::Payment(row)) => {
                        r.entitlements.is_none()
                            && valid::payment(&row)
                            && row.origin() == Origin::OtherInvoice
                    }
                    _ => false,
                }
            }
        };
        ok.then_some(()).ok_or_else(invalid)
    }
}
