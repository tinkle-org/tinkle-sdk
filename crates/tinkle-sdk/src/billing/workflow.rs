//! Explicit LAB intents. One Returning scope covers all awaits of each intent.
use super::*;
use crate::{client::MessageReadScope, Client, TinkleError};
use sha2::{Digest, Sha256};
use std::sync::atomic::Ordering;
use tinkle_sdk_schema::methods::paymentsservice as rpc;
use tinkle_sdk_storage::billing_summary::RefundSettlement;

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct InvoiceDetails {
    pub invoice_id: String,
    pub product_id: String,
    pub origin: i32,
    pub expires_at: i64,
    pub currency: Option<String>,
    pub minor_units: Option<i64>,
}
impl From<p::Invoice> for InvoiceDetails {
    fn from(q: p::Invoice) -> Self {
        Self {
            invoice_id: q.invoice_id,
            product_id: q.product_id,
            origin: q.origin,
            expires_at: q.expires_at,
            currency: q.amount.as_ref().map(|a| a.currency.clone()),
            minor_units: q.amount.map(|a| a.minor_units),
        }
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum BillingState {
    Ready,
    Retry,
    PaymentPending,
    Refunded,
    FailedPayment,
    Cancelled,
    Pending,
    NotCompleted,
    Verified,
    Restored,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct BillingResult {
    pub state: BillingState,
}

/// Supplied only by a verified, native LAB transaction, never by the UI.
pub struct AppleEvidence {
    pub transaction: u64,
    pub original: u64,
    pub environment: String,
    pub product_id: String,
    pub token: Option<String>,
    pub signed: String,
}
impl AppleEvidence {
    fn validate(&self, sku: &str) -> Result<(), TinkleError> {
        if self.transaction == 0
            || self.original == 0
            || self.product_id != sku
            || !validation::id(sku)
            || !matches!(self.environment.as_str(), "Sandbox" | "Xcode")
            || self.signed.trim().is_empty()
            || self.signed.len() > UNARY_REQUEST_LIMIT
            || self.token.as_deref().is_some_and(|s| !uuid(s))
        {
            Err(invalid())
        } else {
            Ok(())
        }
    }
}

pub enum ApplePurchase {
    Cancelled,
    Pending,
    Purchased(AppleEvidence),
}

/// Bind one device to one deployment/account. Storage must be insert-only,
/// durable and refuse reads and writes after retirement. Never call back into
/// the client from a synchronous storage callback.
#[async_trait::async_trait]
pub trait LabBillingDevice: ProtectedStore + Send + Sync {
    fn current(&self, owner: i64) -> bool;
    fn product(&self) -> String;
    async fn purchase(&self, launch: AppleLaunch) -> Result<ApplePurchase, DecisionError>;
    async fn restore(&self) -> Result<Vec<AppleEvidence>, DecisionError>;
    /// Only a host with an independent acknowledgment guarantee may implement
    /// this idempotent effect. A missing guarantee leaves the work outstanding.
    async fn finish(&self, _evidence: &AppleEvidence) -> Result<(), DecisionError> {
        Err(DecisionError::Invalid)
    }
}

fn invalid() -> TinkleError {
    TinkleError::Codec("invalid LAB billing operation".into())
}
fn decision<T>(v: Result<T, DecisionError>) -> Result<T, TinkleError> {
    v.map_err(|e| match e {
        DecisionError::Storage => TinkleError::SecureStore,
        DecisionError::Invalid => invalid(),
    })
}
fn key() -> Result<String, TinkleError> {
    Ok(crate::direct_calls::new_key(crate::direct_calls::millis()?))
}
fn now() -> Result<u64, TinkleError> {
    Ok(crate::direct_calls::millis()? / 1000)
}
fn digest(bytes: &[u8]) -> String {
    format!("{:x}", Sha256::digest(bytes))
}

struct Session<'a, D> {
    scope: MessageReadScope,
    _operation: tokio::sync::OwnedMutexGuard<()>,
    owner: i64,
    device: &'a D,
    sku: String,
}
impl<'a, D: LabBillingDevice> Session<'a, D> {
    async fn open(client: &Client, owner: i64, device: &'a D) -> Result<Self, TinkleError> {
        let scope = client.message_read_scope(rpc::GET_MY_ENTITLEMENTS).await?;
        // Reject concurrent intent rather than queueing a second Buy behind UI.
        let operation = scope
            .caller
            .bound_transfer_generation()
            .ok_or_else(invalid)?
            .billing_supply
            .operation
            .clone()
            .try_lock_owned()
            .map_err(|_| TinkleError::Sync("billing operation in progress".into()))?;
        let s = Self {
            scope,
            _operation: operation,
            owner,
            device,
            sku: device.product(),
        };
        s.check()?;
        let deployment = &s.scope.caller.cloud_namespace;
        let namespace = digest(format!("{deployment}\0{owner}").as_bytes());
        s.remember("billing.scope.v1", namespace.as_bytes())?;
        s.check()?;
        Ok(s)
    }
    fn check(&self) -> Result<(), TinkleError> {
        self.scope.caller.check_read_owner(self.owner)?;
        if !self.device.current(self.owner) || self.sku != self.device.product() {
            return Err(invalid());
        }
        Ok(())
    }
    fn epoch(&self) -> Result<u64, TinkleError> {
        self.check()?;
        let epoch = self
            .scope
            .caller
            .bound_transfer_generation()
            .ok_or_else(invalid)?
            .billing_changes
            .load(Ordering::SeqCst);
        if epoch & 1 != 0 {
            return Err(invalid());
        }
        Ok(epoch)
    }
    async fn rpc(&self, method: &'static str, body: Vec<u8>) -> Result<Vec<u8>, TinkleError> {
        self.check()?;
        let result = self
            .scope
            .read(self.scope.caller.call_raw(method, body, 30_000))
            .await;
        self.check()?;
        result
    }
    fn remember(&self, k: &str, bytes: &[u8]) -> Result<(), TinkleError> {
        self.check()?;
        if let Some(old) = decision(self.device.original(k))? {
            if old == bytes {
                return Ok(());
            }
        } else if decision(self.device.insert_original(k, bytes))? {
            return Ok(());
        }
        Err(TinkleError::SecureStore)
    }
    async fn settlement(&self, id: &str) -> Result<RefundSettlement, TinkleError> {
        self.check()?;
        let client = &self.scope.caller;
        let socket = client.bound_transfer_generation().ok_or_else(invalid)?;
        let session = client
            .session_state
            .preference_epoch(socket)
            .ok_or_else(invalid)?
            .0;
        let basis = socket.billing_basis(session).ok_or_else(invalid)?;
        let lease = (session, basis.serial);
        let cache = *socket.account_incarnation.get().ok_or_else(invalid)?;
        let account = client
            .local_collection_account(self.owner)?
            .ok_or_else(invalid)?;
        let expected = account.clone();
        let principal = format!("user:{}", self.owner);
        client.cache_read_admission(rpc::LIST_PAYMENTS, &principal)?;
        let deployment = client.recipient_deployment().await?;
        let db = client.sqlite_storage().ok_or_else(invalid)?;
        let id = id.to_owned();
        let selection = self
            .scope
            .read(crate::cache_read::read_db(move || {
                db.refund_settlement(&principal, &deployment, &expected, cache, lease, &id)
            }))
            .await?;
        self.check()?;
        if !basis.current(socket)
            || client.session_state.preference_epoch(socket).map(|v| v.0) != Some(session)
            || client.local_collection_account(self.owner)?.as_ref() != Some(&account)
        {
            return Err(invalid());
        }
        Ok(selection)
    }
    fn command(&self, step: checkout::Step) -> Result<Vec<u8>, TinkleError> {
        let (kind, body) = match &step {
            checkout::Step::Reserve(b) => ("reserve", b),
            checkout::Step::Claim { body, .. } => ("claim", body),
            checkout::Step::Blocked => return Err(invalid()),
        };
        let name = format!("{kind}.{}", digest(body));
        // The single-slot journal predates per-input records. It can veto a
        // duplicate, never supply a new launch or authorize a replay.
        if let Some(old) = decision(self.device.original(kind))? {
            if decision(step.clone().command(Some(old.clone()), key()?))? == old {
                return Err(invalid());
            }
        }
        let original = decision(self.device.original(&name))?;
        let command = decision(step.command(original.clone(), key()?))?;
        if original.is_some() || !decision(self.device.insert_original(&name, &command))? {
            return Err(TinkleError::SecureStore);
        }
        Ok(command)
    }
    async fn quote(&self, reserved: Option<&str>) -> Result<p::Invoice, TinkleError> {
        if reserved.is_some_and(|id| !validation::id(id)) {
            return Err(invalid());
        }
        let epoch = self.epoch()?;
        let snapshot = self.rpc(rpc::GET_MY_ENTITLEMENTS, vec![]).await?;
        let step = decision(checkout::step(&snapshot, self.sku.clone(), now()?, None))?;
        let invoice = match step {
            // A reviewed reservation cannot be replaced by another invoice,
            // even if the store, product and expiration are identical.
            checkout::Step::Reserve(_) if reserved.is_none() => {
                let request = self.command(step)?;
                if self.epoch()? != epoch {
                    return Err(invalid());
                }
                let raw = self.rpc(rpc::CREATE_INVOICE, request).await?;
                p::CreateInvoiceResponse::decode(&*raw)
                    .map_err(|_| invalid())?
                    .invoice
            }
            checkout::Step::Claim { .. } => p::GetMyEntitlementsResponse::decode(&*snapshot)
                .map_err(|_| invalid())?
                .entitlements
                .and_then(|e| e.reserved_checkout)
                .filter(|q| reserved == Some(q.invoice_id.as_str())),
            checkout::Step::Reserve(_) | checkout::Step::Blocked => None,
        }
        .ok_or_else(invalid)?;
        if !validation::invoice(&invoice)
            || invoice.origin() != p::PaymentOrigin::Apple
            || invoice.product_id != self.sku
            || invoice.expires_at as u64 <= now()?
        {
            return Err(invalid());
        }
        Ok(invoice)
    }
    async fn buy(&self, reserved: Option<&str>) -> Result<BillingState, TinkleError> {
        let quote = self.quote(reserved).await?;
        let epoch = self.epoch()?;
        let snapshot = self.rpc(rpc::GET_MY_ENTITLEMENTS, vec![]).await?;
        let step = decision(checkout::step(
            &snapshot,
            self.sku.clone(),
            now()?,
            Some(&quote.encode_to_vec()),
        ))?;
        let checkout::Step::Claim { deadline, .. } = step else {
            return Err(invalid());
        };
        let command = self.command(step)?;
        if self.epoch()? != epoch || now()? >= deadline {
            return Err(invalid());
        }
        let raw = self.rpc(rpc::CLAIM_STORE_CHECKOUT, command).await?;
        let permit =
            decision(consume_claim(&raw, deadline, now()?, self.device))?.ok_or_else(invalid)?;
        let token = permit.token.to_ascii_uppercase();
        self.remember(&format!("binding.{token}"), permit.intent_id.as_bytes())?;
        self.check()?;
        if now()? >= permit.deadline {
            return Err(invalid());
        }
        let reply = decision(
            self.scope
                .read(async { Ok(self.device.purchase(permit).await) })
                .await?,
        )?;
        self.check()?;
        match reply {
            ApplePurchase::Cancelled => Ok(BillingState::Cancelled),
            ApplePurchase::Pending => Ok(BillingState::Pending),
            ApplePurchase::Purchased(e) => self.verify(e, Some(&token), false).await,
        }
    }
    async fn verify(
        &self,
        e: AppleEvidence,
        buy: Option<&str>,
        restore: bool,
    ) -> Result<BillingState, TinkleError> {
        self.check()?;
        e.validate(&self.sku)?;
        let token = e.token.as_deref().unwrap_or_default().to_ascii_uppercase();
        if buy.is_some_and(|expected| expected != token || e.transaction != e.original) {
            return Err(invalid());
        }
        let binding = if token.is_empty() {
            None
        } else {
            decision(self.device.original(&format!("binding.{token}")))?
        };
        let intent = binding
            .map(String::from_utf8)
            .transpose()
            .map_err(|_| invalid())?;
        if intent.as_deref().is_some_and(|i| !validation::id(i)) {
            return Err(invalid());
        }
        let suffix = format!("{}.{}", e.environment, e.transaction);
        let original = format!("verify.{suffix}");
        let context_key = format!("occurrence.{suffix}");
        let prior = decision(self.device.original(&context_key))?;
        if prior.is_none()
            && (decision(self.device.original(&format!("processed.{suffix}")))?.is_some()
                || decision(self.device.original(&original))?.is_some())
        {
            // Legacy verification records have no matching typed fingerprint.
            // Do not adopt their UUID or start a second operation.
            return Err(TinkleError::SecureStore);
        }
        if intent.is_none()
            && !restore
            && (prior.is_none() || decision(self.device.original(&original))?.is_none())
        {
            return Err(invalid());
        }
        let context = format!(
            "{}\0{}\0{}\0{}",
            e.product_id,
            e.original,
            token,
            intent.as_deref().unwrap_or_default()
        );
        self.remember(&context_key, digest(context.as_bytes()).as_bytes())?;
        let processed = format!("settlement.{suffix}");
        let finished = format!("finished.{suffix}");
        let saved = decision(self.device.original(&processed))?;
        if saved.is_none() {
            let plan = decision(plan_verification(
                self.device,
                &original,
                key()?,
                intent.filter(|_| e.original == e.transaction),
                e.signed.clone(),
            ))?;
            let before = Zeroizing::new(
                decision(self.device.original(&original))?.ok_or(TinkleError::SecureStore)?,
            );
            let (method, request, recovery) = match plan {
                VerificationPlan::Submit(bytes) if bytes == *before => {
                    (rpc::VERIFY_STORE_PURCHASE, bytes, false)
                }
                VerificationPlan::Recover(v) if v.bytes == before => {
                    (rpc::GET_PAYMENT, v.lookup(), true)
                }
                _ => return Err(TinkleError::SecureStore),
            };
            let reply = self.rpc(method, request).await?;
            if decision(self.device.original(&original))?.as_ref() != Some(&*before) {
                return Err(TinkleError::SecureStore);
            }
            match decision(verification_reply(&reply, &self.sku, recovery))? {
                VerificationOutcome::Pending => return Ok(BillingState::Pending),
                VerificationOutcome::NotCompleted => {
                    self.remember(&processed, format!("ended.{}", digest(&before)).as_bytes())?;
                    return Ok(BillingState::NotCompleted);
                }
                VerificationOutcome::Verified => {
                    self.remember(&processed, digest(&before).as_bytes())?
                }
            }
        }
        let bytes = decision(self.device.original(&original))?.ok_or(TinkleError::SecureStore)?;
        if saved == Some(format!("ended.{}", digest(&bytes)).into_bytes()) {
            return Ok(BillingState::NotCompleted);
        }
        if decision(self.device.original(&processed))? != Some(digest(&bytes).into_bytes()) {
            return Err(TinkleError::SecureStore);
        }
        self.check()?;
        match decision(self.device.original(&finished))? {
            Some(marker) if marker == [1] => (),
            Some(_) => return Err(TinkleError::SecureStore),
            None => {
                decision(
                    self.scope
                        .read(async { Ok(self.device.finish(&e).await) })
                        .await?,
                )?;
                self.remember(&finished, &[1])?;
            }
        }
        Ok(BillingState::Verified)
    }
}

impl Client {
    pub async fn review_refund(
        &self,
        owner: i64,
        payment_id: String,
        revision: u64,
        device: &impl LabBillingDevice,
    ) -> Result<BillingResult, TinkleError> {
        self.refund_decision(owner, payment_id, revision, false, device)
            .await
    }
    pub async fn confirm_refund(
        &self,
        owner: i64,
        payment_id: String,
        revision: u64,
        device: &impl LabBillingDevice,
    ) -> Result<BillingResult, TinkleError> {
        self.refund_decision(owner, payment_id, revision, true, device)
            .await
    }
    async fn refund_decision(
        &self,
        owner: i64,
        id: String,
        revision: u64,
        confirmed: bool,
        device: &impl LabBillingDevice,
    ) -> Result<BillingResult, TinkleError> {
        let s = Session::open(self, owner, device).await?;
        let epoch = s.epoch()?;
        let local = s.settlement(&id).await?;
        let row = &local.payment;
        if row.revision != revision {
            return Err(invalid());
        }
        let current = async || {
            if s.settlement(&id).await? != local || s.epoch()? != epoch {
                return Err(invalid());
            }
            Ok(())
        };
        let selector = p::GetPaymentReceiptRequest {
            payment_id: id.clone(),
        }
        .encode_to_vec();
        let wire = s.rpc(rpc::GET_PAYMENT_RECEIPT, selector.clone()).await?;
        let fresh = p::GetPaymentReceiptResponse::decode(&*wire).map_err(|_| invalid())?;
        let payment = fresh.payment.as_ref().ok_or_else(invalid)?;
        if fresh.settled_at != local.settled_at
            || payment.payment_id != row.payment_id
            || payment.state != row.state
            || payment.billing_source_id != row.billing_source_id
            || payment.revision != revision
            || payment.product_id != row.product_id
            || payment.origin != row.origin
            || payment.invoice_id != row.invoice_id
            || payment.refund_id != row.refund_id
            || payment.amount.as_ref().map(|a| &a.currency) != row.currency.as_ref()
            || payment.amount.as_ref().map(|a| a.minor_units) != row.minor_units
        {
            return Err(invalid());
        }
        let name = format!("refund.lab.{}", digest(id.as_bytes()));
        let review = decision(refund::Review::new(
            device,
            name.clone(),
            &id,
            &wire,
            confirmed.then_some(revision),
        ))?;
        let status = |response: &[u8]| -> Result<BillingResult, TinkleError> {
            Ok(BillingResult {
                state: match decision(review.status_reply(response))? {
                    refund::Status::Pending => BillingState::PaymentPending,
                    refund::Status::Succeeded => BillingState::Refunded,
                    refund::Status::Failed => BillingState::FailedPayment,
                },
            })
        };
        let failure = if let Some(request) = review.lookup() {
            match s.rpc(rpc::GET_REFUND, request).await {
                Ok(bytes) => {
                    current().await?;
                    return status(&bytes);
                }
                Err(
                    ref e @ TinkleError::Syntra(syntra_core::SyntraError::Rpc {
                        code, raw_code, ..
                    }),
                ) => Some(lookup_failure(
                    code as i32,
                    raw_code,
                    e.is_unknown_outcome(),
                )),
                Err(e) => return Err(e),
            }
        } else {
            None
        };
        let next = decision(review.next(failure))?;
        if !matches!(next, refund::Next::Recheck) {
            current().await?;
        }
        let record = format!("{name}.receipt");
        let identity = digest(&fresh.encode_to_vec());
        if failure.is_some()
            && decision(device.original(&record))?.as_deref() != Some(identity.as_bytes())
        {
            return Err(TinkleError::SecureStore);
        }
        match next {
            refund::Next::Ready => Ok(BillingResult {
                state: BillingState::Ready,
            }),
            refund::Next::Retry => Ok(BillingResult {
                state: BillingState::Retry,
            }),
            refund::Next::Recheck => {
                let other = s.rpc(rpc::GET_PAYMENT_RECEIPT, selector).await?;
                current().await?;
                s.remember(&record, identity.as_bytes())?;
                let request = decision(review.submit(device, failure, &other, key()?))?;
                if s.epoch()? != epoch {
                    return Err(invalid());
                }
                status(&s.rpc(rpc::CREATE_REFUND, request).await?)
            }
        }
    }
    /// Read-only. Store invoices have no quoted amount; the store displays price.
    pub async fn lookup_invoice(
        &self,
        owner: i64,
        invoice_id: String,
    ) -> Result<InvoiceDetails, TinkleError> {
        if !validation::id(&invoice_id) {
            return Err(invalid());
        }
        let scope = self.message_read_scope(rpc::GET_INVOICE).await?;
        scope.caller.check_read_owner(owner)?;
        let request = p::GetInvoiceRequest { invoice_id }.encode_to_vec();
        let bytes = scope
            .read(scope.caller.call_raw(rpc::GET_INVOICE, request, 30_000))
            .await?;
        scope.caller.check_read_owner(owner)?;
        Ok(p::GetInvoiceResponse::decode(&*bytes)
            .map_err(|_| invalid())?
            .invoice
            .ok_or_else(invalid)?
            .into())
    }
    pub async fn reserve_premium(
        &self,
        owner: i64,
        device: &impl LabBillingDevice,
    ) -> Result<InvoiceDetails, TinkleError> {
        Ok(Session::open(self, owner, device)
            .await?
            .quote(None)
            .await?
            .into())
    }
    /// Buy the reviewed reservation, or request a new quote when no reservation
    /// was shown. Neither choice may silently switch to the other.
    pub async fn buy_premium(
        &self,
        owner: i64,
        reserved_invoice_id: Option<&str>,
        device: &impl LabBillingDevice,
    ) -> Result<BillingResult, TinkleError> {
        Ok(BillingResult {
            state: Session::open(self, owner, device)
                .await?
                .buy(reserved_invoice_id)
                .await?,
        })
    }
    pub async fn redeliver_purchase(
        &self,
        owner: i64,
        device: &impl LabBillingDevice,
        evidence: AppleEvidence,
    ) -> Result<BillingResult, TinkleError> {
        Ok(BillingResult {
            state: Session::open(self, owner, device)
                .await?
                .verify(evidence, None, false)
                .await?,
        })
    }
    pub async fn restore_premium(
        &self,
        owner: i64,
        device: &impl LabBillingDevice,
    ) -> Result<BillingResult, TinkleError> {
        let s = Session::open(self, owner, device).await?;
        if !validation::id(&s.sku) {
            return Err(invalid());
        }
        s.rpc(rpc::GET_MY_ENTITLEMENTS, vec![]).await?;
        let rows = decision(s.scope.read(async { Ok(device.restore().await) }).await?)?;
        if rows.is_empty()
            || rows.len() > 1000
            || rows
                .windows(2)
                .any(|pair| pair[0].environment != pair[1].environment)
        {
            return Err(invalid());
        }
        // Inspect the complete native batch before dispatch. A newly signed
        // duplicate can name the same occurrence, never a different lineage.
        let mut occurrences = std::collections::HashMap::new();
        let mut unique = Vec::new();
        for e in rows {
            e.validate(&s.sku)?;
            let context = (e.original, e.token.as_deref().map(str::to_ascii_uppercase));
            match occurrences.insert(e.transaction, context.clone()) {
                None => unique.push(e),
                Some(prior) if prior == context => (),
                _ => return Err(invalid()),
            }
        }
        let mut state = BillingState::Restored;
        let mut unresolved = false;
        for e in unique {
            match s.verify(e, None, true).await {
                Ok(BillingState::Pending) => state = BillingState::Pending,
                Ok(BillingState::NotCompleted) if state != BillingState::Pending => {
                    state = BillingState::NotCompleted
                }
                Err(e) if e.code() == crate::ErrorCode::PermissionDenied => {
                    s.check()?;
                    unresolved = true;
                }
                Err(e) => return Err(e),
                _ => (),
            }
        }
        if unresolved {
            return Err(invalid());
        }
        Ok(BillingResult { state })
    }
}
