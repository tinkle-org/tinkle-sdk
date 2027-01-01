//! Private historical display only. Neither a ledger row nor a coverage
//! observation can launch checkout, transfer a purchase or settle a command.
use super::*;
use crate::{
    billing::{display::Coverage, validation},
    service_catalog::mutation_response::exact_fields,
};
use tinkle_sdk_schema::methods::paymentsservice::GET_PAYMENT_RECEIPT;
use tinkle_sdk_schema::methods::paymentsservice::{GET_PAYMENT, GET_REFUND, LIST_PAYMENTS};
use tinkle_sdk_storage::billing_summary::{BillingSummaryScope, LocalSettlement};

fn identifier(id: &str) -> bool {
    id.len() <= 256 && validation::id(id)
}

fn payment(row: &p::Payment) -> bool {
    validation::payment(row)
        && identifier(&row.payment_id)
        && identifier(&row.product_id)
        && row.refund_id.as_deref().is_none_or(identifier)
        && row.invoice_id.as_deref().is_none_or(identifier)
        && row.billing_source_id.as_deref().is_none_or(identifier)
}

fn eligible(basis: &Coverage) -> bool {
    let view = &basis.value;
    view.billing_sources.len() <= 100
        && view
            .billing_sources
            .iter()
            .all(|s| identifier(&s.billing_source_id) && identifier(&s.product_id))
        && view
            .reserved_checkout
            .as_ref()
            .is_none_or(|q| identifier(&q.invoice_id) && identifier(&q.product_id))
        && basis.fresh()
}

#[derive(Default)]
pub(in crate::client::cloud) struct LedgerSweep {
    loaded: Option<u64>,
    requested: Option<u64>,
    retry: Option<Instant>,
    pending: Option<Traversal>,
}

// Only complete, reciprocally linked observations can reach SQLite. The
// bounded work in progress belongs to this pass, never to a screen or cursor.
struct Traversal {
    scope: BillingSummaryScope,
    serial: u64,
    rows: Vec<p::Payment>,
    refunds: Vec<p::Refund>,
    receipts: Vec<LocalSettlement>,
    detached: Vec<p::Payment>,
    known: Vec<String>,
    missing: Vec<String>,
    checked: usize,
}

impl Traversal {
    async fn verify(
        &mut self,
        client: &Client,
        owner: i64,
        basis: &Coverage,
        pass: &Pass,
        deployment: &str,
    ) -> Result<bool, TinkleError> {
        let g = client.call_generation.as_ref().ok_or_else(invalid)?;
        let current = || {
            client.check_owner_read(Some(owner))?;
            if !basis.current(g) || !eligible(basis) {
                return Err(invalid());
            }
            Ok(())
        };
        for _ in 0..8 {
            current()?;
            let previous = self.rows.get(self.checked);
            let id = match previous {
                Some(row) => row.payment_id.clone(),
                None => match self.known.pop() {
                    Some(id) => id,
                    None => return Ok(true),
                },
            };
            let request = p::GetPaymentRequest {
                lookup: Some(p::get_payment_request::Lookup::PaymentId(id.clone())),
            };
            let raw = match client.update_rpc(GET_PAYMENT, &request).await {
                Err(error)
                    if previous.is_none()
                        && !error.is_unknown_outcome()
                        && error.code() == crate::ErrorCode::NotFound =>
                {
                    self.missing.push(id);
                    continue;
                }
                result => Zeroizing::new(result?),
            };
            if raw.len() > 16 * 1024 {
                return Err(invalid());
            }
            exact_fields(".tinkle.v1.GetPaymentResponse", &raw)?;
            let r = p::GetPaymentResponse::decode(raw.as_slice()).map_err(|_| invalid())?;
            let Some(p::get_payment_response::Outcome::Payment(row)) = r.outcome else {
                return Err(invalid());
            };
            if r.entitlements.is_some() || row.payment_id != id || !payment(&row) {
                return Err(invalid());
            }
            if previous.is_some_and(|old| {
                row.revision < old.revision
                    || row.revision == old.revision && row != *old
                    || row.origin != old.origin
                    || row.product_id != old.product_id
                    || row.invoice_id != old.invoice_id
                    || row.billing_source_id != old.billing_source_id
                    || old.amount.is_some() && row.amount != old.amount
                    || old.refund_id.is_some() && row.refund_id != old.refund_id
                    || old.state() != p::PaymentState::Pending && row.state != old.state
            }) {
                return Err(invalid());
            }
            if let Some(link) = &row.refund_id {
                if self.refunds.iter().any(|r| r.refund_id == *link) {
                    return Err(invalid());
                }
                current()?;
                let identity = benefits::display_identity(
                    pass,
                    deployment,
                    tinkle_sdk_storage::billing_summary::BillingRecord::Payment(&row),
                );
                let selector = benefits::refund_selector(pass, deployment, link);
                let revision = row.revision;
                let scope = self.scope.clone();
                client
                    .cloud_db(move |db| scope.check_payment_link(db, identity, revision, selector))
                    .await?;
                current()?;
                let q = p::GetRefundRequest {
                    lookup: Some(p::get_refund_request::Lookup::RefundId(link.clone())),
                };
                let raw = Zeroizing::new(client.update_rpc(GET_REFUND, &q).await?);
                if raw.len() > 4096 {
                    return Err(invalid());
                }
                exact_fields(".tinkle.v1.GetRefundResponse", &raw)?;
                let refund = p::GetRefundResponse::decode(raw.as_slice())
                    .map_err(|_| invalid())?
                    .refund
                    .ok_or_else(invalid)?;
                if !validation::refund(&refund)
                    || refund.payment_id != id
                    || refund.refund_id != *link
                {
                    return Err(invalid());
                }
                self.refunds.push(refund);
            }
            if previous.is_some() {
                if row.state() == p::PaymentState::Succeeded {
                    current()?;
                    let q = p::GetPaymentReceiptRequest {
                        payment_id: id.clone(),
                    };
                    match client.update_rpc(GET_PAYMENT_RECEIPT, &q).await {
                        Ok(bytes) => {
                            let raw = Zeroizing::new(bytes);
                            if raw.len() > 16 * 1024 {
                                return Err(invalid());
                            }
                            exact_fields(".tinkle.v1.GetPaymentReceiptResponse", &raw)?;
                            let receipt = p::GetPaymentReceiptResponse::decode(raw.as_slice())
                                .map_err(|_| invalid())?;
                            if receipt.payment.as_ref() != Some(&row) || receipt.settled_at <= 0 {
                                return Err(invalid());
                            }
                            self.receipts.push(LocalSettlement {
                                payment_id: id,
                                settled_at: receipt.settled_at,
                            });
                        }
                        Err(e)
                            if matches!(
                                e.code(),
                                crate::ErrorCode::NotFound | crate::ErrorCode::Unimplemented
                            ) && !e.is_unknown_outcome() => {}
                        Err(e) => return Err(e),
                    }
                }
                self.rows[self.checked] = row;
                self.checked += 1;
            } else {
                // A readable but unlisted payment has no authorized ordinal.
                self.detached.push(row);
            }
        }
        Ok(self.checked == self.rows.len() && self.known.is_empty())
    }
}

impl LedgerSweep {
    async fn collect(
        client: &Client,
        owner: i64,
        basis: &Coverage,
    ) -> Result<Vec<p::Payment>, TinkleError> {
        let g = client.call_generation.as_ref().ok_or_else(invalid)?;
        let mut cursor = bytes::Bytes::new();
        let mut cursors = HashSet::new();
        let mut ids = HashSet::new();
        let mut rows = Vec::new();
        let mut remaining = 2_usize * 1024 * 1024;
        for _ in 0..10 {
            client.check_owner_read(Some(owner))?;
            if !basis.current(g) || !eligible(basis) {
                return Err(invalid());
            }
            let wire = Zeroizing::new(
                client
                    .update_rpc(
                        LIST_PAYMENTS,
                        &p::ListPaymentsRequest { limit: 100, cursor },
                    )
                    .await?,
            );
            remaining = remaining.checked_sub(wire.len()).ok_or_else(invalid)?;
            if wire.len() > 256 * 1024 {
                return Err(invalid());
            }
            exact_fields(".tinkle.v1.ListPaymentsResponse", &wire)?;
            let page = p::ListPaymentsResponse::decode(wire.as_slice()).map_err(|_| invalid())?;
            if page.payments.len() > 100 {
                return Err(invalid());
            }
            for row in page.payments {
                if !payment(&row) || !ids.insert(row.payment_id.clone()) {
                    return Err(invalid());
                }
                rows.push(row);
            }
            cursor = page.next_cursor;
            if cursor.is_empty() {
                return Ok(rows);
            }
            if cursor.len() > 1024 || !cursors.insert(cursor.clone()) {
                return Err(invalid());
            }
        }
        Err(invalid())
    }

    pub(in crate::client::cloud) async fn turn(
        &mut self,
        client: &Client,
        pass: &Pass,
    ) -> Result<Status, TinkleError> {
        let g = client.call_generation.as_ref().ok_or_else(invalid)?;
        let Some(profile) = g.profile.get() else {
            return Ok(Status::CaughtUp);
        };
        let owner = client.check_owner_read(Some(profile.owner))?;
        if pass.principal != format!("user:{owner}")
            || g.account_incarnation.get() != Some(&pass.incarnation)
            || profile.revoked.is_cancelled()
        {
            return Err(invalid());
        }
        let session = client
            .session_state
            .preference_epoch(g)
            .ok_or_else(invalid)?
            .0;
        let changes = g.billing_changes.load(Ordering::SeqCst);
        let Some(basis) = g.billing_basis(session) else {
            self.pending = None;
            if changes & 1 == 0 && self.requested != Some(changes) {
                self.requested = Some(changes);
                if changes != 0 {
                    if let Some(scope) = g.inventory.get() {
                        scope.refresh();
                    }
                }
            }
            // No partition evidence. Do not enumerate even a single row.
            if self.loaded.take().is_some() {
                let principal = pass.principal.clone();
                client
                    .cloud_db(move |db| db.retire_billing_session(&principal, session))
                    .await?;
            }
            return Ok(Status::Failed);
        };
        if !eligible(&basis) {
            // Coverage expiry invalidates the offer, not historical payments.
            self.pending = None;
            let p = pass.principal.clone();
            let cache = pass.incarnation;
            client
                .cloud_db(move |db| db.chat_revision(&p, cache, None))
                .await?;
            return Ok(Status::Failed);
        }
        self.requested = None;
        let unsupported = g.billing_supply.unavailable.load(Ordering::SeqCst);
        if self.loaded == Some(basis.serial) && unsupported
            || !g.billing_pending() && Self::present(client, pass).await?
        {
            self.loaded = Some(basis.serial);
            self.pending = None;
            return Ok(if unsupported {
                Status::Failed
            } else {
                Status::CaughtUp
            });
        }
        if self.retry.is_some_and(|t| Instant::now() < t) {
            return Ok(Status::Failed);
        }
        g.bind_display();
        let source = client.recipient_deployment().await?;
        let keys = pass.clone();
        let mut stage =
            if let Some(stage) = self.pending.take().filter(|s| s.serial == basis.serial) {
                stage
            } else {
                let account = profile.account_digest();
                let original = pass.clone();
                let deployment = source.clone();
                let (scope, known) = client
                    .cloud_db(move |db| {
                        let scope = db.billing_summary_scope(
                            &original.principal,
                            &deployment,
                            &account,
                            original.incarnation,
                        )?;
                        let known = scope.known_payments(db)?;
                        Ok((scope, known))
                    })
                    .await?;
                Traversal {
                    scope,
                    serial: basis.serial,
                    rows: Vec::new(),
                    refunds: Vec::new(),
                    receipts: Vec::new(),
                    detached: Vec::new(),
                    known,
                    missing: Vec::new(),
                    checked: 0,
                }
            };
        let complete = if unsupported {
            false
        } else {
            let turn = async {
                if stage.checked == 0 && stage.missing.is_empty() && stage.detached.is_empty() {
                    stage.rows = Self::collect(client, owner, &basis).await?;
                    let listed: HashSet<_> = stage
                        .rows
                        .iter()
                        .map(|row| row.payment_id.as_str())
                        .collect();
                    stage.known.retain(|id| !listed.contains(id.as_str()));
                }
                stage.verify(client, owner, &basis, pass, &source).await
            };
            match timeout(PAGE_TIME, turn).await {
                Ok(Ok(true)) => true,
                Ok(Ok(false)) => {
                    self.pending = Some(stage);
                    return Ok(Status::CatchingUp);
                }
                Ok(Err(error))
                    if matches!(
                        error.code(),
                        crate::ErrorCode::PermissionDenied | crate::ErrorCode::Unauthenticated
                    ) && client.session_state.denied() =>
                {
                    client
                        .withdraw_denied_read(owner, move |db, current| {
                            stage.scope.withdraw(db, current)
                        })
                        .await?;
                    return Err(invalid());
                }
                Ok(Err(error)) if error.code() == crate::ErrorCode::Unimplemented => {
                    g.billing_supply.unavailable.store(true, Ordering::SeqCst);
                    false
                }
                _ => false,
            }
        };
        let socket = g.clone();
        let serial = basis.serial;
        let caller = client.background_clone();
        let (live, _waiter) = tokio::sync::oneshot::channel::<()>();
        client
            .cloud_db(move |db| {
                stage.scope.commit_details(
                    db,
                    (session, serial),
                    &basis.value,
                    basis.offer,
                    complete.then_some(stage.rows.as_slice()),
                    if complete { &stage.refunds } else { &[] },
                    if complete { &stage.missing } else { &[] },
                    if complete { &stage.detached } else { &[] },
                    if complete { &stage.receipts } else { &[] },
                    |row| benefits::display_identity(&keys, &source, row),
                    || {
                        !live.is_closed()
                            && basis.current(&socket)
                            && eligible(&basis)
                            && caller
                                .session_state
                                .preference_epoch(&socket)
                                .is_some_and(|v| v.0 == session)
                            && caller.check_cloud_generation().is_ok()
                            && caller.check_owner_read(Some(owner)).is_ok()
                    },
                )?;
                if complete {
                    basis.published(&socket);
                }
                Ok(())
            })
            .await?;
        if complete || g.billing_supply.unavailable.load(Ordering::SeqCst) {
            self.loaded = Some(serial);
            self.retry = None;
        } else {
            self.retry = Some(Instant::now() + RETRY);
        }
        Ok(if complete {
            Status::CaughtUp
        } else {
            Status::Failed
        })
    }

    // Supporting recipient reads can withdraw the SQLite projection without
    // changing the live hint revision. Memory alone must never attest it.
    pub(in crate::client::cloud) async fn present(
        client: &Client,
        pass: &Pass,
    ) -> Result<bool, TinkleError> {
        let g = client.call_generation.as_ref().ok_or_else(invalid)?;
        if g.profile.get().is_none() {
            return Ok(true);
        }
        let session = client
            .session_state
            .preference_epoch(g)
            .ok_or_else(invalid)?
            .0;
        let Some(basis) = g.billing_basis(session) else {
            return Ok(false);
        };
        let p = pass.principal.clone();
        let d = client.recipient_deployment().await?;
        let lease = (session, basis.serial);
        let ready = client
            .cloud_db(move |db| db.billing_summary_present(&p, &d, lease))
            .await?;
        Ok(ready && basis.current(g) && eligible(&basis))
    }
}
