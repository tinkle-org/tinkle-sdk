//! Only the native owner installs device effects; no provider arguments on RN methods.
use super::{core, Arc, BillingSecureStore, FfiError, Host};
use crate::{runtime::controlled, MessageMutationControl, TinkleClient};
use std::sync::{
    atomic::{AtomicBool, Ordering},
    Mutex,
};
use tinkle_sdk::billing::DecisionError;
pub use tinkle_sdk::billing::{
    AppleEvidence, AppleLaunch, ApplePurchase, BillingResult, BillingState, InvoiceDetails,
};
pub use tinkle_sdk::chats::{LocalBillingDetails, LocalBillingSummary, LocalSettlement};

#[uniffi::remote(Record)]
struct InvoiceDetails {
    invoice_id: String,
    product_id: String,
    origin: i32,
    expires_at: i64,
    currency: Option<String>,
    minor_units: Option<i64>,
}
#[uniffi::remote(Record)]
struct LocalSettlement {
    payment_id: String,
    settled_at: i64,
}
#[uniffi::remote(Record)]
struct LocalBillingDetails {
    summary: LocalBillingSummary,
    receipts: Vec<LocalSettlement>,
}
#[uniffi::remote(Record)]
struct BillingResult {
    state: BillingState,
}
#[uniffi::remote(Enum)]
enum BillingState {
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
#[uniffi::remote(Record)]
struct AppleEvidence {
    transaction: u64,
    original: u64,
    environment: String,
    product_id: String,
    token: Option<String>,
    signed: String,
}
#[uniffi::remote(Record)]
struct AppleLaunch {
    intent_id: String,
    token: String,
    deadline: u64,
}
#[uniffi::remote(Enum)]
enum ApplePurchase {
    Cancelled,
    Pending,
    Purchased(AppleEvidence),
}

#[uniffi::export(with_foreign)]
#[async_trait::async_trait]
pub trait LabAppleStore: Send + Sync {
    fn is_current(&self, owner: i64) -> bool;
    async fn purchase(&self, launch: AppleLaunch) -> Result<ApplePurchase, FfiError>;
    async fn restore(&self) -> Result<Vec<AppleEvidence>, FfiError>;
    async fn finish(&self, environment: String, transaction: u64) -> Result<(), FfiError>;
}

#[derive(Default)]
pub(crate) struct Registration(Mutex<Option<Arc<Device>>>);
struct Device {
    owner: i64,
    sku: String,
    host: Host,
    store: Arc<dyn LabAppleStore>,
    active: AtomicBool,
}
impl Device {
    fn valid(&self) -> bool {
        self.active.load(Ordering::Acquire) && self.store.is_current(self.owner)
    }
    fn check(&self) -> Result<(), DecisionError> {
        self.valid().then_some(()).ok_or(DecisionError::Storage)
    }
}
impl core::ProtectedStore for Device {
    fn original(&self, key: &str) -> Result<Option<Vec<u8>>, DecisionError> {
        self.check()?;
        self.host.original(key)
    }
    fn insert_original(&self, key: &str, bytes: &[u8]) -> Result<bool, DecisionError> {
        self.check()?;
        self.host.insert_original(key, bytes)
    }
    fn consume_intent(&self, id: &str, token: &str) -> Result<bool, DecisionError> {
        self.check()?;
        self.host.consume_intent(id, token)
    }
}
#[async_trait::async_trait]
impl core::LabBillingDevice for Device {
    fn current(&self, owner: i64) -> bool {
        owner == self.owner && self.valid()
    }
    fn product(&self) -> String {
        self.sku.clone()
    }
    async fn purchase(&self, launch: AppleLaunch) -> Result<ApplePurchase, DecisionError> {
        self.check()?;
        self.store
            .purchase(launch)
            .await
            .map_err(|_| DecisionError::Invalid)
    }
    async fn restore(&self) -> Result<Vec<AppleEvidence>, DecisionError> {
        self.check()?;
        self.store
            .restore()
            .await
            .map_err(|_| DecisionError::Invalid)
    }
    async fn finish(&self, e: &AppleEvidence) -> Result<(), DecisionError> {
        self.check()?;
        self.store
            .finish(e.environment.clone(), e.transaction)
            .await
            .map_err(|_| DecisionError::Invalid)
    }
}
impl TinkleClient {
    fn billing_device(&self, owner: i64) -> Result<Arc<Device>, FfiError> {
        let device = self
            .billing
            .0
            .lock()
            .map_err(|_| FfiError::Cancelled)?
            .clone();
        device
            .filter(|d| d.owner == owner && d.valid())
            .ok_or(FfiError::Cancelled)
    }
}

#[uniffi::export(async_runtime = "tokio")]
impl TinkleClient {
    pub fn install_lab_billing(
        &self,
        owner: i64,
        product_id: String,
        host: Arc<dyn BillingSecureStore>,
        store: Arc<dyn LabAppleStore>,
    ) -> Result<(), FfiError> {
        if owner <= 0 || product_id.trim().is_empty() || !store.is_current(owner) {
            return Err(FfiError::Cancelled);
        }
        let mut registration = self.billing.0.lock().map_err(|_| FfiError::Cancelled)?;
        if registration.is_some() {
            return Err(FfiError::Cancelled);
        }
        *registration = Some(Arc::new(Device {
            owner,
            sku: product_id,
            host: Host(host),
            store,
            active: AtomicBool::new(true),
        }));
        Ok(())
    }
    pub fn retire_lab_billing(&self) -> Result<(), FfiError> {
        let prior = self
            .billing
            .0
            .lock()
            .map_err(|_| FfiError::Cancelled)?
            .take();
        if let Some(d) = prior {
            d.active.store(false, Ordering::Release)
        }
        Ok(())
    }
    pub async fn lab_billing_available(&self, owner: i64) -> bool {
        self.billing_device(owner).is_ok()
    }
    pub async fn local_billing_details(&self) -> Result<LocalBillingDetails, FfiError> {
        Ok(self.core_client().local_billing_details().await?)
    }
    pub async fn lookup_invoice(
        &self,
        owner: i64,
        invoice_id: String,
        control: Option<Arc<MessageMutationControl>>,
    ) -> Result<InvoiceDetails, FfiError> {
        let client = self.core_client().clone();
        controlled(control, async move {
            client.lookup_invoice(owner, invoice_id).await
        })
        .await
    }
    pub async fn reserve_premium(
        &self,
        owner: i64,
        control: Option<Arc<MessageMutationControl>>,
    ) -> Result<InvoiceDetails, FfiError> {
        let client = self.core_client().clone();
        let device = self.billing_device(owner)?;
        controlled(control, async move {
            client.reserve_premium(owner, &*device).await
        })
        .await
    }
    pub async fn buy_premium(
        &self,
        owner: i64,
        reserved_invoice_id: Option<String>,
        control: Option<Arc<MessageMutationControl>>,
    ) -> Result<BillingResult, FfiError> {
        let client = self.core_client().clone();
        let device = self.billing_device(owner)?;
        controlled(control, async move {
            client
                .buy_premium(owner, reserved_invoice_id.as_deref(), &*device)
                .await
        })
        .await
    }
    pub async fn restore_premium(
        &self,
        owner: i64,
        control: Option<Arc<MessageMutationControl>>,
    ) -> Result<BillingResult, FfiError> {
        let client = self.core_client().clone();
        let device = self.billing_device(owner)?;
        controlled(control, async move {
            client.restore_premium(owner, &*device).await
        })
        .await
    }
    pub async fn redeliver_purchase(
        &self,
        owner: i64,
        evidence: AppleEvidence,
    ) -> Result<BillingResult, FfiError> {
        let client = self.core_client().clone();
        let device = self.billing_device(owner)?;
        controlled(None, async move {
            client.redeliver_purchase(owner, &*device, evidence).await
        })
        .await
    }
    pub async fn review_refund(
        &self,
        owner: i64,
        payment_id: String,
        revision: u64,
        control: Option<Arc<MessageMutationControl>>,
    ) -> Result<BillingResult, FfiError> {
        let client = self.core_client().clone();
        let device = self.billing_device(owner)?;
        controlled(control, async move {
            client
                .review_refund(owner, payment_id, revision, &*device)
                .await
        })
        .await
    }
    pub async fn confirm_refund(
        &self,
        owner: i64,
        payment_id: String,
        revision: u64,
        control: Option<Arc<MessageMutationControl>>,
    ) -> Result<BillingResult, FfiError> {
        let client = self.core_client().clone();
        let device = self.billing_device(owner)?;
        controlled(control, async move {
            client
                .confirm_refund(owner, payment_id, revision, &*device)
                .await
        })
        .await
    }
}

#[cfg(test)]
#[tokio::test]
async fn billing_control_never_polls_a_cancelled_or_reused_intent() {
    let cancel = MessageMutationControl::new();
    cancel.cancel();
    let refused = || {
        controlled::<()>(Some(cancel.clone()), async {
            panic!("cancelled intent dispatched")
        })
    };
    assert!(matches!(refused().await, Err(FfiError::Cancelled)));
    assert!(matches!(refused().await, Err(FfiError::Codec(_))));
    let active = MessageMutationControl::new();
    let wait = controlled::<()>(Some(active.clone()), std::future::pending());
    let (result, ()) = tokio::join!(wait, async {
        tokio::task::yield_now().await;
        active.cancel()
    });
    assert!(matches!(result, Err(FfiError::Cancelled)));
}
