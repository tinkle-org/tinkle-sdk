//! Native provider handoff. These methods are not part of the application bridge.
use crate::{FfiError, TinkleClient};
use std::sync::Arc;
use tinkle_sdk::call_media::{CallEffectChange, MediaCall, PeerConfiguration, PeerRelay};

#[uniffi::remote(Enum)]
enum MediaCall {
    Direct { id: i64 },
    Group { id: i64 },
}

#[uniffi::remote(Record)]
struct PeerRelay {
    urls: Vec<String>,
    username: String,
    credential: String,
    expires_at_millis: i64,
}

#[uniffi::remote(Record)]
struct PeerConfiguration {
    generation: u64,
    video: bool,
    relays: Vec<PeerRelay>,
}

#[derive(uniffi::Object)]
pub struct CallMediaTicket(pub(crate) Arc<tinkle_sdk::call_media::CallMediaTicket>);

#[uniffi::remote(Record)]
struct CallEffectChange {
    status: bool,
    signals: bool,
    roster: bool,
    presentations: bool,
}

#[derive(uniffi::Object)]
pub struct CallEffectSubscription(tinkle_sdk::call_media::CallEffectSubscription);

#[uniffi::export(async_runtime = "tokio")]
impl CallEffectSubscription {
    pub fn stop(&self) {
        self.0.stop();
    }
    pub async fn next(&self) -> Result<Option<CallEffectChange>, FfiError> {
        Ok(self.0.next().await?)
    }
}

#[uniffi::export(async_runtime = "tokio")]
impl TinkleClient {
    pub async fn subscribe_call_effects(
        &self,
        owner: i64,
        call: MediaCall,
    ) -> Result<Arc<CallEffectSubscription>, FfiError> {
        Ok(Arc::new(CallEffectSubscription(
            self.core_client()
                .subscribe_call_effects(owner, call)
                .await?,
        )))
    }
}

#[uniffi::export]
impl TinkleClient {
    pub fn claim_call_peer(
        &self,
        owner: i64,
        call: MediaCall,
        ticket: Arc<CallMediaTicket>,
    ) -> Result<PeerConfiguration, FfiError> {
        Ok(ticket.0.claim(self.core_client(), owner, call)?)
    }
}

#[uniffi::export(async_runtime = "tokio")]
impl CallMediaTicket {
    pub fn is_current(&self) -> bool {
        self.0.current()
    }
    pub fn revoke(&self) {
        self.0.revoke()
    }
    pub async fn wait_for_revocation(&self) {
        self.0.revoked().await
    }
}
