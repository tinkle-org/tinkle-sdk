use crate::{FfiError, TinkleClient};

/// Display only. None means unknown; a non-fresh snapshot is last-known, not synced.
#[derive(uniffi::Record)]
pub struct CloudConfigSummary {
    pub fresh: bool,
    pub data_centers: u32,
    pub enabled_features: u32,
    pub settings: u32,
}

#[uniffi::export(async_runtime = "tokio")]
impl TinkleClient {
    pub async fn cloud_config_summary(
        &self,
        owner: i64,
    ) -> Result<Option<CloudConfigSummary>, FfiError> {
        Ok(self
            .core_client()
            .cloud_config(owner)
            .await?
            .map(|s| CloudConfigSummary {
                fresh: s.fresh,
                data_centers: s.data_centers,
                enabled_features: s.enabled_features,
                settings: s.settings,
            }))
    }
}
