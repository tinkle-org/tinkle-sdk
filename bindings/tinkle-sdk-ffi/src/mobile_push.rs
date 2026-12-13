use crate::{FfiError, TinkleClient};
use std::{sync::Arc, time::Duration};
use tinkle_sdk::{
    mobile_push::{Hint, PushPlatform},
    TinkleError,
};

#[uniffi::export(with_foreign)]
#[async_trait::async_trait]
pub trait AppPushPlatform: Send + Sync {
    async fn granted_since(&self, owner: i64) -> Result<Option<f64>, FfiError>;
    fn read_device(&self, owner: i64) -> Result<Option<Vec<u8>>, FfiError>;
    fn write_device(&self, owner: i64, device: Option<Vec<u8>>) -> Result<(), FfiError>;
}
struct Platform(Arc<dyn AppPushPlatform>);
#[async_trait::async_trait]
impl PushPlatform for Platform {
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
pub struct AppPushHint(Hint);
#[derive(uniffi::Record)]
pub struct AppPushRoute {
    pub id: String,
    pub kind: String,
    pub title: String,
}

#[uniffi::export(async_runtime = "tokio")]
impl TinkleClient {
    pub async fn capture_app_push(
        &self,
        payload: Vec<u8>,
        delivered: f64,
        selected: Option<i64>,
        platform: Arc<dyn AppPushPlatform>,
    ) -> Result<Option<Arc<AppPushHint>>, FfiError> {
        Ok(Hint::capture(
            self.core_client(),
            &payload,
            delivered,
            selected,
            &Platform(platform),
        )
        .await?
        .map(|h| Arc::new(AppPushHint(h))))
    }
    pub async fn open_app_push(
        &self,
        owner: i64,
        hint: Arc<AppPushHint>,
        platform: Arc<dyn AppPushPlatform>,
    ) -> Result<Option<AppPushRoute>, FfiError> {
        Ok(self
            .core_client()
            .mobile_open(owner, &hint.0, &Platform(platform))
            .await?
            .map(|r| AppPushRoute {
                id: r.id,
                kind: r.kind,
                title: r.title,
            }))
    }
    pub async fn wake_app_push(
        &self,
        owner: i64,
        hint: Arc<AppPushHint>,
        platform: Arc<dyn AppPushPlatform>,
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
    pub async fn update_app_apns(
        &self,
        owner: i64,
        device: Option<Vec<u8>>,
        language: String,
        platform: Arc<dyn AppPushPlatform>,
    ) -> Result<(), FfiError> {
        self.core_client()
            .mobile_apns(owner, device, language, &Platform(platform))
            .await
            .map_err(Into::into)
    }
}
