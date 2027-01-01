use super::{Chat, FfiError, TinkleClient};
pub use tinkle_sdk::call_history::{CallQuality, TerminalCall};
use tinkle_sdk::chats::{LocalCallLists, LocalCallSummary};

#[uniffi::remote(Record)]
struct TerminalCall {
    group: bool,
    id: i64,
}

#[uniffi::remote(Record)]
struct CallQuality {
    round_trip_ms: Option<u32>,
    packet_loss_per_mille: Option<u32>,
    jitter_ms: Option<u32>,
}

#[uniffi::remote(Record)]
struct LocalCallSummary {
    revision: i64,
    group: bool,
    video: bool,
    outcome: String,
    ended_at_millis: i64,
    duration_seconds: Option<u32>,
}

#[uniffi::export(async_runtime = "tokio")]
impl TinkleClient {
    pub async fn local_call_page(&self, page: u32) -> Result<LocalCallLists, FfiError> {
        Ok(self.core_client().local_call_page(page).await?)
    }
    pub async fn remove_call_entry(
        &self,
        owner: i64,
        call: TerminalCall,
    ) -> Result<bool, FfiError> {
        Ok(self.core_client().remove_call_entry(owner, call).await?)
    }
    pub async fn rate_call(
        &self,
        owner: i64,
        call: TerminalCall,
        stars: u32,
    ) -> Result<(), FfiError> {
        Ok(self.core_client().rate_call(owner, call, stars).await?)
    }
    pub async fn has_call_quality(&self, call: TerminalCall) -> Result<bool, FfiError> {
        Ok(self.core_client().has_call_quality(call).await?)
    }
    pub async fn share_call_quality(
        &self,
        owner: i64,
        call: TerminalCall,
        consent: bool,
    ) -> Result<(), FfiError> {
        Ok(self
            .core_client()
            .share_call_quality(owner, call, consent)
            .await?)
    }
}

#[uniffi::export(async_runtime = "tokio")]
impl Chat {
    pub async fn local_call_summary(
        &self,
        message_id: i64,
    ) -> Result<Option<LocalCallSummary>, FfiError> {
        Ok(self.inner.local_call_summary(message_id).await?)
    }
}
