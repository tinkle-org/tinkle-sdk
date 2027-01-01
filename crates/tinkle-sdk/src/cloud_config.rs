//! Read-only Help configuration. Neither body participates in RPC admission or routing.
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
use tinkle_sdk_storage::cloud_config::{ConfigProof, ConfigRow, ConfigSlot};
use tokio::{sync::watch, time::Instant};

mod reference;
pub use reference::*;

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
    recipient: Mutex<Option<(u64, i64)>>,
    // Only the committed supervisor registers its status channel. Do not keep
    // the live connection or manager alive through the generation.
    scan: std::sync::OnceLock<std::sync::Weak<crate::sync::SyncManager>>,
    // Bounded cold unread discovery belongs to a single supervisor pass.
    unread: Mutex<Option<(i64, u64, Option<i64>)>>,
    confirmed: watch::Sender<Option<(u64, Arc<ConfigProof>, Instant)>>,
}
impl RefreshState {
    pub(crate) fn bind_scan(&self, manager: &Arc<crate::sync::SyncManager>) {
        self.scan.get_or_init(|| Arc::downgrade(manager));
    }

    pub(crate) fn unread_after(&self, pass: i64, dialogs: u64) -> Option<i64> {
        match *self.unread.lock().unwrap_or_else(|e| e.into_inner()) {
            Some((id, revision, next)) if id == pass && revision == dialogs => next,
            _ => Some(0),
        }
    }

    pub(crate) fn record_unread(&self, pass: i64, dialogs: u64, next: Option<i64>) {
        *self.unread.lock().unwrap_or_else(|e| e.into_inner()) = Some((pass, dialogs, next));
    }

    pub(crate) fn revision(&self) -> u64 {
        *self.demand.borrow()
    }

    pub(crate) fn hint(&self) {
        self.demand.send_modify(|n| *n = n.wrapping_add(1));
        if let Some(manager) = self.scan.get().and_then(std::sync::Weak::upgrade) {
            manager.cloud_status.send_if_modified(|state| {
                if state.status != crate::CloudSyncStatus::CaughtUp || state.requested {
                    return false;
                }
                state.requested = true;
                true
            });
        }
    }
    // Restarting discovery must not invalidate the same pending pair repeatedly.
    pub(crate) fn repair(&self, revision: (u64, i64)) {
        let mut last = self.recipient.lock().unwrap_or_else(|e| e.into_inner());
        if last.replace(revision) != Some(revision) {
            self.hint();
        }
    }
    #[cfg(test)]
    pub(crate) fn hints(&self) -> watch::Receiver<u64> {
        self.demand.subscribe()
    }
    #[cfg(test)]
    pub(crate) fn commits(&self) -> watch::Receiver<Option<(u64, Arc<ConfigProof>, Instant)>> {
        self.confirmed.subscribe()
    }
    pub(crate) fn confirmation(&self) -> Option<Arc<ConfigProof>> {
        self.confirmed
            .borrow()
            .as_ref()
            .filter(|(n, _, until)| *n == *self.demand.borrow() && Instant::now() < *until)
            .map(|(_, proof, _)| proof.clone())
    }
    pub(crate) fn fresh(&self, revision: i64) -> bool {
        self.confirmation()
            .is_some_and(|p| p.revision() == revision)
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
    installation: Option<String>,
) -> Result<ConfigSlot, TinkleError> {
    tokio::task::spawn_blocking(move || {
        db.config_read(&principal, &deployment, installation.as_deref())
    })
    .await
    .map_err(|_| storage_error())?
    .map_err(|_| storage_error())
}

impl Client {
    // Hosts without a protected enrollment still use the socket admission.
    // A retained binding, when present, must remain live through publication.
    pub(crate) fn config_owner_current(&self) -> bool {
        let Some(binding) = self.retirement.current() else {
            return true;
        };
        self.trust_source.try_read().is_ok_and(|source| {
            matches!(&*source, TrustSource::Returning { trust, enrollment }
                if enrollment.active_user_id == Some(binding.user_id)
                    && self.retirement.push_enrollment(trust, binding.user_id, enrollment.binding())
                        .is_some_and(|active| Arc::ptr_eq(&active, &binding)))
        })
    }

    /// Local-only; requires the installed enrollment owner even to read a stale row.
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
        let installation = if self.committed_sync_enabled() {
            Some(self.recipient_deployment().await?)
        } else {
            None
        };
        let _commit = self.checkpoint_save.lock().await;
        let slot = load(
            db,
            principal.clone(),
            self.cloud_namespace.clone(),
            installation,
        )
        .await?;
        if self.principal().await != principal || self.transfer_application_fence()? != fence {
            return Err(storage_error());
        }
        let Some(row) = &slot.row else {
            return Ok(None);
        };
        let service = GetConfigResponse::decode(row.service.as_slice()).map_err(|_| invalid())?;
        if !valid_service(&service) {
            return Err(invalid());
        }
        let body = cached_app(row).and_then(|r| r.config).ok_or_else(invalid)?;
        let fresh = self.session_state.generation().is_some_and(|g| {
            self.session_state.active_on(&g)
                && g.source_revision == fence.1
                && self.config_owner_current()
                && g.cloud
                    .confirmation()
                    .is_some_and(|proof| proof.covers(&slot))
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
            .for_read_scope(self.reconcile_epoch(), generation.source_revision)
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
                            tokio::join!(
                                caller.cloud_loop(db, &generation, format!("user:{owner}")),
                                Box::pin(caller.help_loop(&generation)),
                                caller.profile_loop(&generation, owner),
                                caller.inventory_loop(&generation, owner),
                                caller.boost_status_loop(&generation, owner),
                            );
                        },
                        crate::account_sync::run(&caller, &generation, owner),
                        caller.withdraw_room_statuses(&generation),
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
                .refresh_cloud(db.clone(), generation, &principal, demand, unconditional)
                .await
            {
                Ok((proof, until)) => {
                    // A demand wake is not a commit. Do not publish a held
                    // result after this socket or demand has been replaced.
                    let proof = Arc::new(proof);
                    if self.session_state.active_on(generation)
                        && self.config_owner_current()
                        && generation.cloud.revision() == demand
                        && self.transfer_application_fence().is_ok()
                        && !self.is_locally_suspended()
                        && !self.owner_gone().is_cancelled()
                        && Instant::now() < until
                    {
                        generation.cloud.confirmed.send_replace(Some((
                            demand,
                            proof.clone(),
                            until,
                        )));
                    }
                    retry = Duration::from_secs(2);
                    unconditional = false;
                    // Policy is optional. Its failure cannot undo Help or delay a
                    // new configuration demand. A screen never starts this read.
                    tokio::select! {
                        _ = hints.changed() => tokio::time::sleep(Duration::from_millis(250)).await,
                        _ = async {
                            if generation.cloud.fresh(proof.revision()) {
                                let deadline = until.min(Instant::now() + Duration::from_secs(5));
                                let _ = tokio::time::timeout_at(
                                    deadline,
                                    self.refresh_boost_policy(generation, proof, deadline),
                                ).await;
                            }
                            tokio::time::sleep_until(until).await;
                        } => (),
                    }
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

    async fn refresh_boost_policy(
        &self,
        generation: &Arc<LiveGeneration>,
        proof: Arc<ConfigProof>,
        deadline: Instant,
    ) -> Result<(), TinkleError> {
        let allowance = self
            .boosts()
            .get_boost_configuration(Default::default())
            .await?;
        let caller = self.background_clone();
        let g = generation.clone();
        let (live, _waiter) = tokio::sync::oneshot::channel::<()>();
        self.cloud_db(move |db| {
            proof.commit_boost_policy(db, allowance.extra_shared_pins, || {
                !live.is_closed()
                    && Instant::now() < deadline
                    && g.cloud.fresh(proof.revision())
                    && caller.transfer_application_fence().is_ok()
                    && caller.session_state.active_on(&g)
                    && caller.config_owner_current()
                    && !caller.is_locally_suspended()
                    && !caller.owner_gone().is_cancelled()
            })
        })
        .await
    }

    async fn refresh_cloud(
        &self,
        db: Arc<Storage>,
        generation: &Arc<LiveGeneration>,
        principal: &str,
        demand: u64,
        unconditional: bool,
    ) -> Result<(ConfigProof, Instant), TinkleError> {
        if !self.config_owner_current() {
            return Err(storage_error());
        }
        let installation = if self.committed_sync_enabled() {
            Some(self.recipient_deployment().await?)
        } else {
            None
        };
        let user = principal.to_owned();
        let deployment = self.cloud_namespace.clone();
        let slot = tokio::task::spawn_blocking(move || {
            db.config_read(&user, &deployment, installation.as_deref())
        })
        .await
        .map_err(|_| storage_error())?
        .map_err(|_| storage_error())?;
        let prior = slot
            .row
            .as_ref()
            .filter(|_| !unconditional)
            .and_then(cached_app);
        let help = self.help();
        let ((service, until), app) = tokio::try_join!(
            async {
                let service = help.get_config(Default::default()).await?;
                if !valid_service(&service) {
                    return Err(invalid());
                }
                // Waiting on the app response must not restart the service TTL.
                let until = Instant::now() + Duration::from_secs(service.expires.min(86400) as u64);
                Ok((service, until))
            },
            help.get_app_config(GetAppConfigRequest {
                hash: prior.as_ref().map(|r| r.hash)
            })
        )?;
        if Instant::now() >= until {
            return Err(invalid());
        }
        let app = full_reply(app, prior)?;
        let revision = rand::random();
        let row = ConfigRow {
            revision,
            service: service.encode_to_vec(),
            app_response: app.encode_to_vec(),
        };
        if self.principal().await != principal {
            return Err(storage_error());
        }
        let caller = self.background_clone();
        let g = generation.clone();
        let proof = self
            .cloud_db(move |db| {
                db.commit_config_fenced(slot, row, || {
                    *g.cloud.demand.borrow() == demand
                        && Instant::now() < until
                        && caller.transfer_application_fence().is_ok()
                        && caller.session_state.active_on(&g)
                        && caller.config_owner_current()
                        && !caller.is_locally_suspended()
                        && !caller.owner_gone().is_cancelled()
                })
            })
            .await?;
        Ok((proof, until))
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
