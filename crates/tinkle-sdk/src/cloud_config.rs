//! Display-only Help configuration. Neither body participates in RPC admission or routing.
use crate::{
    liveness::{AbortTask, LiveGeneration},
    Client, Storage, TinkleError, TrustSource,
};
use prost::Message;
use std::{
    collections::HashSet,
    sync::{Arc, Mutex},
    time::Duration,
};
use tinkle_sdk_schema::proto::{
    AppConfigData, GetAppConfigRequest, GetAppConfigResponse, GetConfigResponse,
};
use tinkle_sdk_storage::cloud_config::{ConfigRow, ConfigSlot};
use tokio::{sync::watch, time::Instant};

pub(crate) fn namespace(source: &TrustSource) -> String {
    match source {
        TrustSource::Returning { trust, .. }
        | TrustSource::Bootstrap(trust)
        | TrustSource::SignedOut(trust) => trust.outbox_namespace(),
    }
}

/// None from `cloud_config` means unknown. A last-known snapshot is still useful offline.
pub struct CloudConfigSummary {
    pub fresh: bool,
    pub data_centers: u32,
    pub enabled_features: u32,
    pub settings: u32,
}

#[derive(Default)]
pub(crate) struct RefreshState {
    demand: watch::Sender<u64>,
    confirmed: Mutex<Option<(u64, i64, Instant)>>,
}
impl RefreshState {
    pub(crate) fn hint(&self) {
        self.demand.send_modify(|n| *n = n.wrapping_add(1));
    }
    fn fresh(&self, revision: i64) -> bool {
        self.confirmed
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .is_some_and(|(n, r, until)| {
                n == *self.demand.borrow() && r == revision && Instant::now() < until
            })
    }
}

fn invalid() -> TinkleError {
    TinkleError::Codec("invalid cloud configuration".into())
}
fn storage_error() -> TinkleError {
    TinkleError::CursorStore("cloud configuration unavailable".into())
}

fn valid_service(s: &GetConfigResponse) -> bool {
    s.expires > 0
        && s.dc_options
            .iter()
            .all(|d| d.id > 0 && !d.ip_address.trim().is_empty() && (1..=65535).contains(&d.port))
}
fn valid_app(app: &AppConfigData) -> bool {
    let mut names = HashSet::new();
    let mut keys = HashSet::new();
    app.features
        .iter()
        .all(|f| !f.name.trim().is_empty() && names.insert(&f.name))
        && app
            .settings
            .iter()
            .all(|s| !s.key.trim().is_empty() && keys.insert(&s.key))
}

fn cached_app(row: &ConfigRow) -> Option<GetAppConfigResponse> {
    let app = GetAppConfigResponse::decode(row.app_response.as_slice()).ok()?;
    app.config.as_ref().filter(|a| valid_app(a))?;
    Some(app)
}

fn full_reply(
    response: GetAppConfigResponse,
    sent: Option<GetAppConfigResponse>,
) -> Result<GetAppConfigResponse, TinkleError> {
    match response.config.as_ref() {
        Some(body) if valid_app(body) => Ok(response),
        Some(_) => Err(invalid()),
        None => sent.filter(|r| r.hash == response.hash).ok_or_else(invalid),
    }
}

async fn load(
    db: Arc<Storage>,
    principal: String,
    deployment: String,
) -> Result<ConfigSlot, TinkleError> {
    tokio::task::spawn_blocking(move || db.config_slot(&principal, &deployment))
        .await
        .map_err(|_| storage_error())?
        .map_err(|_| storage_error())
}

impl Client {
    /// Local-only; requires the installed enrollment owner even to display a stale row.
    pub async fn cloud_config(
        &self,
        owner: i64,
    ) -> Result<Option<CloudConfigSummary>, TinkleError> {
        let fence = self.transfer_application_fence()?;
        let principal = format!("user:{owner}");
        if owner <= 0
            || self.principal().await != principal
            || !matches!(&*self.trust_source.read().await,TrustSource::Returning{enrollment,..} if enrollment.active_user_id == Some(owner))
        {
            return Err(TinkleError::Configuration("config owner mismatch".into()));
        }
        let db = self.sqlite_storage().ok_or_else(storage_error)?;
        let slot = load(db, principal.clone(), self.cloud_namespace.clone()).await?;
        let _commit = self.checkpoint_save.lock().await;
        if self.principal().await != principal || self.transfer_application_fence()? != fence {
            return Err(storage_error());
        }
        let Some(row) = slot.row else { return Ok(None) };
        let service = GetConfigResponse::decode(row.service.as_slice()).map_err(|_| invalid())?;
        if !valid_service(&service) {
            return Err(invalid());
        }
        let body = cached_app(&row)
            .and_then(|r| r.config)
            .ok_or_else(invalid)?;
        let fresh = self.session_state.generation().is_some_and(|g| {
            self.session_state.active_on(&g)
                && g.source_revision == fence.1
                && g.cloud.fresh(row.revision)
        });
        Ok(Some(CloudConfigSummary {
            fresh,
            data_centers: service.dc_options.len() as u32,
            enabled_features: body.features.iter().filter(|f| f.enabled).count() as u32,
            settings: body.settings.len() as u32,
        }))
    }

    // Scope switches hold the connection gate. Keep the commit gate on the blocking worker
    // even if its waiter is cancelled. Logout uses clear_principal instead.
    pub(crate) async fn forget_cloud_config(&self) -> Result<(), TinkleError> {
        let Some(db) = self.sqlite_storage() else {
            return Ok(());
        };
        let principal = self.principal().await;
        if principal == crate::sync::UNKNOWN_PRINCIPAL {
            return Ok(());
        }
        let deployment = self.cloud_namespace.clone();
        let guard = self.checkpoint_save.clone().lock_owned().await;
        tokio::task::spawn_blocking(move || {
            let _guard = guard;
            db.forget_config(&principal, &deployment)
        })
        .await
        .map_err(|_| storage_error())?
        .map_err(|_| storage_error())
    }

    pub(crate) fn start_cloud_config(
        &self,
        generation: Arc<LiveGeneration>,
        owner: i64,
    ) -> Option<AbortTask> {
        let db = self.sqlite_storage()?;
        let caller = self
            .for_view_scope(self.reconcile_epoch(), generation.source_revision)
            .for_session_generation(generation.clone());
        let gone = self.owner_gone();
        let disconnect = crate::account_sync::Disconnect::arm(&generation);
        Some(AbortTask::new(tokio::spawn(async move {
            let _disconnect = disconnect;
            tokio::select! { biased;
                _ = gone.cancelled() => (),
                _ = generation.closed.cancelled() => (),
                _ = caller.authorization.revoked.cancelled() => (),
                _ = async {
                    tokio::join!(
                        async {
                            caller.wait_foreground_sync().await;
                            tokio::join!(caller.cloud_loop(db, &generation, format!("user:{owner}")), caller.profile_loop(&generation, owner));
                        },
                        crate::account_sync::run(&caller, &generation, owner),
                    );
                } => (),
            }
        })))
    }

    async fn cloud_loop(
        &self,
        db: Arc<Storage>,
        generation: &Arc<LiveGeneration>,
        principal: String,
    ) {
        let mut hints = generation.cloud.demand.subscribe();
        let mut retry = Duration::from_secs(2);
        let mut unconditional = false;
        loop {
            let demand = *hints.borrow_and_update();
            if !self.session_state.active_on(generation)
                || self.transfer_application_fence().is_err()
                || self.principal().await != principal
            {
                return;
            }
            match self
                .refresh_cloud(db.clone(), generation, &principal, unconditional)
                .await
            {
                Ok((revision, ttl)) => {
                    let until = Instant::now() + ttl;
                    *generation
                        .cloud
                        .confirmed
                        .lock()
                        .unwrap_or_else(|e| e.into_inner()) = Some((demand, revision, until));
                    retry = Duration::from_secs(2);
                    unconditional = false;
                    tokio::select! { _ = tokio::time::sleep_until(until) => (), _ = hints.changed() => tokio::time::sleep(Duration::from_millis(250)).await }
                }
                Err(_) => {
                    // A bad not-modified reply recovers with a full read; hints cannot skip backoff.
                    unconditional = true;
                    tokio::time::sleep(retry).await;
                    retry = (retry * 2).min(Duration::from_secs(60));
                }
            }
        }
    }

    async fn refresh_cloud(
        &self,
        db: Arc<Storage>,
        generation: &Arc<LiveGeneration>,
        principal: &str,
        unconditional: bool,
    ) -> Result<(i64, Duration), TinkleError> {
        let slot = load(db.clone(), principal.into(), self.cloud_namespace.clone()).await?;
        let prior = slot
            .row
            .as_ref()
            .filter(|_| !unconditional)
            .and_then(cached_app);
        let help = self.help();
        let (service, app) = tokio::try_join!(
            help.get_config(Default::default()),
            help.get_app_config(GetAppConfigRequest {
                hash: prior.as_ref().map(|r| r.hash)
            })
        )?;
        if !valid_service(&service) {
            return Err(invalid());
        }
        let app = full_reply(app, prior)?;
        let ttl = Duration::from_secs(service.expires.min(86400) as u64);
        let revision = rand::random();
        let row = ConfigRow {
            revision,
            service: service.encode_to_vec(),
            app_response: app.encode_to_vec(),
        };
        let guard = self.checkpoint_save.clone().lock_owned().await;
        self.transfer_application_fence()?;
        if !self.session_state.active_on(generation) || self.principal().await != principal {
            return Err(storage_error());
        }
        tokio::task::spawn_blocking(move || {
            let _guard = guard;
            db.commit_config(slot, row)
        })
        .await
        .map_err(|_| storage_error())?
        .map_err(|_| storage_error())?;
        Ok((revision, ttl))
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn absent_body_with_no_validator_is_not_an_empty_or_synced_config() {
        assert!(full_reply(Default::default(), None).is_err());
        assert!(!valid_service(&GetConfigResponse::default()));
        let invalid_row = ConfigRow {
            revision: 1,
            service: vec![],
            app_response: vec![0xff],
        };
        assert!(cached_app(&invalid_row).is_none());
    }
}
