//! Pure lab checkout decision. Command bodies omit the host-journaled UUID.
use super::{uuid, DecisionError as E};
use prost::Message;
use tinkle_sdk_schema::proto as p;

#[derive(Clone)]
pub enum Step {
    Blocked,
    Reserve(Vec<u8>),
    Claim { body: Vec<u8>, deadline: u64 },
}

fn reservation(r: &p::CreateInvoiceRequest) -> bool {
    matches!(&r.purpose, Some(p::create_invoice_request::Purpose::Premium(q))
        if !q.checkout_fence.is_empty() && matches!(&q.product,
            Some(p::premium_checkout_request::Product::AppleProductId(id)) if super::validation::id(id)))
}

fn claim(r: &p::ClaimStoreCheckoutRequest) -> bool {
    super::validation::id(&r.invoice_id) && r.expected_revision > 0
}

/// Reuse the exact old command for the same server inputs. A different, valid
/// fence or reservation revision starts a different command; corruption does not.
impl Step {
    pub fn command(self, saved: Option<Vec<u8>>, candidate: String) -> Result<Vec<u8>, E> {
        macro_rules! encode_command {
            ($body:expr, $ty:ty, $valid:ident) => {{
                let mut req = <$ty>::decode($body.as_slice()).map_err(|_| E::Invalid)?;
                if !req.request_id.is_empty() || !$valid(&req) || req.encode_to_vec() != $body {
                    return Err(E::Invalid);
                }
                if let Some(saved) = saved {
                    let old = <$ty>::decode(saved.as_slice()).map_err(|_| E::Storage)?;
                    if !uuid(&old.request_id) || !$valid(&old) || old.encode_to_vec() != saved {
                        return Err(E::Storage);
                    }
                    req.request_id = old.request_id;
                    if req.encode_to_vec() == saved {
                        return Ok(saved);
                    }
                }
                if !uuid(&candidate) || req.request_id == candidate {
                    return Err(E::Invalid);
                }
                req.request_id = candidate;
                Ok(req.encode_to_vec())
            }};
        }
        match self {
            Step::Reserve(body) => encode_command!(body, p::CreateInvoiceRequest, reservation),
            Step::Claim { body, .. } => encode_command!(body, p::ClaimStoreCheckoutRequest, claim),
            Step::Blocked => Err(E::Invalid),
        }
    }
}

pub fn step(
    snapshot: &[u8],
    sku: String,
    now: u64,
    created_invoice: Option<&[u8]>,
) -> Result<Step, E> {
    super::exact(".tinkle.v1.GetMyEntitlementsResponse", snapshot)?;
    if let Some(quote) = created_invoice {
        super::exact(".tinkle.v1.Invoice", quote)?;
    }
    let r = p::GetMyEntitlementsResponse::decode(snapshot).map_err(|_| E::Invalid)?;
    let e = r.entitlements.ok_or(E::Invalid)?;
    if !super::validation::id(&sku)
        || super::validation::coverage(&e, &r.checkout_fence).is_err()
        || e.premium_until.is_some()
    {
        return Ok(Step::Blocked);
    }
    match (e.checkout_unresolved, e.reserved_checkout) {
        (false, None) if !r.checkout_fence.is_empty() && created_invoice.is_none() => {
            let product = p::PremiumCheckoutRequest {
                checkout_fence: r.checkout_fence,
                product: Some(p::premium_checkout_request::Product::AppleProductId(sku)),
            };
            Ok(Step::Reserve(
                p::CreateInvoiceRequest {
                    request_id: String::new(),
                    purpose: Some(p::create_invoice_request::Purpose::Premium(product)),
                }
                .encode_to_vec(),
            ))
        }
        (true, Some(q))
            if r.checkout_fence.is_empty()
                && q.origin == p::PaymentOrigin::Apple as i32
                && q.environment == p::PaymentEnvironment::Lab as i32
                && q.product_id == sku
                && !q.invoice_id.is_empty() =>
        {
            let deadline = u64::try_from(q.expires_at).unwrap_or(0);
            if deadline <= now
                || created_invoice
                    .map(p::Invoice::decode)
                    .transpose()
                    .map_err(|_| E::Invalid)?
                    .is_some_and(|expected| expected != q)
            {
                return Ok(Step::Blocked);
            }
            Ok(Step::Claim {
                body: p::ClaimStoreCheckoutRequest {
                    request_id: String::new(),
                    invoice_id: q.invoice_id,
                    expected_revision: e.revision,
                }
                .encode_to_vec(),
                deadline,
            })
        }
        _ => Ok(Step::Blocked),
    }
}
