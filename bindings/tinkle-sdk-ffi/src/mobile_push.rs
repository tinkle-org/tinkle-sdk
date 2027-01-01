use crate::{FfiError, TinkleClient};
use std::{sync::Arc, time::Duration};
use tinkle_sdk::{
    mobile_push::{Hint, PushPlatform as CorePushPlatform},
    TinkleError,
};

#[uniffi::export(with_foreign)]
#[async_trait::async_trait]
pub trait PushPlatform: Send + Sync {
    async fn granted_since(&self, owner: i64) -> Result<Option<f64>, FfiError>;
    fn read_device(&self, owner: i64) -> Result<Option<Vec<u8>>, FfiError>;
    fn write_device(&self, owner: i64, device: Option<Vec<u8>>) -> Result<(), FfiError>;
}
struct Platform(Arc<dyn PushPlatform>);
#[async_trait::async_trait]
impl CorePushPlatform for Platform {
    async fn consent(&self, owner: i64) -> Result<Option<f64>, TinkleError> {
        self.0
            .granted_since(owner)
            .await
            .map_err(|_| TinkleError::SecureStore)
    }
    fn token(&self, owner: i64) -> Result<Option<Vec<u8>>, TinkleError> {
        self.0
            .read_device(owner)
            .map_err(|_| TinkleError::SecureStore)
    }
    fn store_token(&self, owner: i64, t: Option<Vec<u8>>) -> Result<(), TinkleError> {
        self.0
            .write_device(owner, t)
            .map_err(|_| TinkleError::SecureStore)
    }
}

#[derive(uniffi::Object)]
pub struct PushHint(Hint);
#[derive(uniffi::Record)]
pub struct PushRoute {
    pub id: String,
    pub kind: String,
    pub title: String,
}

#[uniffi::export(async_runtime = "tokio")]
impl TinkleClient {
    pub async fn check_push_owner(&self, owner: i64) -> Result<(), FfiError> {
        Ok(self.core_client().check_push_owner(owner).await?)
    }

    pub async fn capture_push(
        &self,
        payload: Vec<u8>,
        delivered: f64,
        selected: Option<i64>,
        platform: Arc<dyn PushPlatform>,
    ) -> Result<Option<Arc<PushHint>>, FfiError> {
        Ok(Hint::capture(
            self.core_client(),
            &payload,
            delivered,
            selected,
            &Platform(platform),
        )
        .await?
        .map(|h| Arc::new(PushHint(h))))
    }
    pub async fn open_push(
        &self,
        owner: i64,
        hint: Arc<PushHint>,
        platform: Arc<dyn PushPlatform>,
    ) -> Result<Option<PushRoute>, FfiError> {
        Ok(self
            .core_client()
            .mobile_open(owner, &hint.0, &Platform(platform))
            .await?
            .map(|r| PushRoute {
                id: r.id,
                kind: r.kind,
                title: r.title,
            }))
    }
    pub async fn take_push_notice(
        &self,
        owner: i64,
        hint: Arc<PushHint>,
        platform: Arc<dyn PushPlatform>,
    ) -> Result<bool, FfiError> {
        Ok(self
            .core_client()
            .take_push_notice(owner, &hint.0, &Platform(platform))
            .await?)
    }

    pub async fn wake_push(
        &self,
        owner: i64,
        hint: Arc<PushHint>,
        platform: Arc<dyn PushPlatform>,
        budget_ms: u64,
    ) -> Result<bool, FfiError> {
        Ok(self
            .core_client()
            .mobile_wake(
                owner,
                &hint.0,
                &Platform(platform),
                Duration::from_millis(budget_ms),
            )
            .await?)
    }
    pub async fn update_apns(
        &self,
        owner: i64,
        device: Option<Vec<u8>>,
        language: String,
        platform: Arc<dyn PushPlatform>,
    ) -> Result<(), FfiError> {
        self.core_client()
            .mobile_apns(owner, device, language, &Platform(platform))
            .await
            .map_err(Into::into)
    }
}
