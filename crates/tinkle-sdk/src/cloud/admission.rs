//! Local deployment authority only. A successful RPC, server configuration,
//! existing checkpoint or discovery record cannot mint this grant.
use super::*;
use tokio::sync::watch;

/// The protected account digest includes the enrollment and store incarnation.
/// The cache incarnation separately fences a wipe under the same enrollment.
#[derive(Clone, PartialEq, Eq)]
struct View {
    deployment: String,
    account: String,
    database: String,
    owner: i64,
    cache: u64,
}

#[derive(Clone, Copy, PartialEq, Eq)]
enum Continuity {
    Fresh,
    Existing,
}

/// Compatibility identifiers, not evidence of policy or deployment approval.
/// No issuer is installed in this build.
#[derive(Clone, PartialEq, Eq)]
pub(in crate::client) struct Capability {
    version: u16,
    recipient_policy: u16,
    billing_partition: p::PaymentEnvironment,
    incremental_policy: Option<u16>,
    view: View,
    continuity: Continuity,
    fresh_claim: std::sync::OnceLock<()>,
    expires: Instant,
}

impl Capability {
    // A missing checkpoint is never authority to start again. Even a failed
    // first attempt requires renewed local evidence before another empty cut.
    fn claim_progress(&self, has_history: bool) -> bool {
        if has_history {
            self.continuity == Continuity::Existing || self.fresh_claim.get().is_some()
        } else {
            self.continuity == Continuity::Fresh && self.fresh_claim.set(()).is_ok()
        }
    }

    fn covers(&self, view: &View) -> bool {
        self.version == 1
            && !view.database.is_empty()
            && self.recipient_policy == 1
            && self.billing_partition == p::PaymentEnvironment::Lab
            && matches!(self.incremental_policy, None | Some(1))
            && Instant::now() < self.expires
            && self.view == *view
    }

    fn current(&self, client: &Client, database: &str) -> bool {
        let Some(g) = client.call_generation.as_ref() else {
            return false;
        };
        let (Some(profile), Some(&cache)) = (g.profile.get(), g.account_incarnation.get()) else {
            return false;
        };
        !profile.revoked.is_cancelled()
            && client
                .sqlite
                .as_ref()
                .is_some_and(|db| Arc::ptr_eq(db, &profile.db))
            && client.check_owner_read(Some(profile.owner)).is_ok()
            && self.covers(&View {
                deployment: client.cloud_namespace.clone(),
                account: profile.account_digest(),
                database: database.to_owned(),
                owner: profile.owner,
                cache,
            })
    }
}

impl Mode {
    #[cfg(test)]
    pub(super) fn protected_fixture(
        client: &Client,
        fresh: bool,
        database: Option<String>,
    ) -> Self {
        let socket = client.session_generation().unwrap();
        let profile = socket.profile.get().unwrap();
        Self::foreground(Some(Capability {
            version: 1,
            recipient_policy: 1,
            billing_partition: p::PaymentEnvironment::Lab,
            incremental_policy: Some(1),
            view: View {
                deployment: client.cloud_namespace.clone(),
                account: profile.account_digest(),
                database: database.unwrap_or_else(|| profile.db.authored_cache_identity().unwrap()),
                owner: profile.owner,
                cache: *socket.account_incarnation.get().unwrap(),
            },
            continuity: if fresh {
                Continuity::Fresh
            } else {
                Continuity::Existing
            },
            fresh_claim: Default::default(),
            expires: Instant::now() + Duration::from_secs(90),
        }))
    }

    pub(super) fn foreground(grant: Option<Capability>) -> Self {
        grant.map_or(Self::Scan, |grant| Self::Deployment(Arc::new(grant)))
    }

    pub(super) fn matches_pass(&self, client: &Client, pass: &Pass, database: &str) -> bool {
        match self {
            Self::Deployment(grant) => {
                grant.view.cache == pass.incarnation
                    && pass.principal == format!("user:{}", grant.view.owner)
                    && grant.current(client, database)
            }
            _ => true,
        }
    }

    pub(super) fn incremental(&self) -> bool {
        match self {
            Self::Deployment(grant) => grant.incremental_policy == Some(1),
            #[cfg(test)]
            Self::Incremental => true,
            _ => false,
        }
    }

    pub(super) fn requires_fresh_scan(&self) -> bool {
        !matches!(self, Self::Off | Self::Scan) && !self.incremental()
    }
}

impl ScanAdmission {
    pub(super) fn still_authorized(&self, caller: &Client) -> bool {
        let mode = self.original.borrow().clone();
        let valid = match mode {
            Mode::Deployment(grant) => self
                .database
                .as_deref()
                .is_some_and(|database| grant.current(caller, database)),
            Mode::Off => false,
            _ => true,
        };
        valid && !admission_changed(&self.original)
    }
}

/// Watch versions reject withdrawal followed by reissue of the same grant.
/// Expiration needs no sender wake or side task, including inside a DB commit.
pub(in crate::client) fn admission_changed(admission: &watch::Receiver<Mode>) -> bool {
    let expired =
        matches!(&*admission.borrow(), Mode::Deployment(g) if Instant::now() >= g.expires);
    expired || admission.has_changed().unwrap_or(true)
}

/// Wake an idle pass without consuming the version used by its commit fences.
pub(super) async fn wait_for_withdrawal(mut admission: watch::Receiver<Mode>) {
    let expiry = match &*admission.borrow() {
        Mode::Deployment(grant) => Some(grant.expires),
        _ => None,
    };
    if let Some(deadline) = expiry {
        tokio::select! {
            _ = admission.changed() => {},
            _ = tokio::time::sleep_until(deadline) => {},
        }
    } else {
        let _ = admission.changed().await;
    }
}

impl Client {
    /// Check the original supervisor lease, including after initialization waits.
    pub(in crate::client) fn recipient_call_admitted(&self) -> bool {
        #[cfg(test)]
        if self.pass_admission.is_none() {
            // Inline reducer fixtures never grant access to a deployment.
            return matches!(
                *self.foreground_sync.borrow(),
                Mode::Off | Mode::Committed | Mode::Incremental
            );
        }
        let Some(original) = &self.pass_admission else {
            return false;
        };
        let mode = original.borrow().clone();
        let permitted = match mode {
            Mode::Deployment(grant) => {
                matches!(&*self.foreground_sync.borrow(), Mode::Deployment(active) if Arc::ptr_eq(active, &grant))
                    && self
                        .pass_database
                        .as_deref()
                        .is_some_and(|database| grant.current(self, database))
            }
            Mode::Off | Mode::Scan => false,
            #[cfg(test)]
            Mode::Committed | Mode::Incremental => true,
        };
        permitted && !admission_changed(original)
    }

    /// Check the durable position before dispatching any cut or resume work.
    pub(in crate::client) fn recipient_progress_allowed(&self, has_history: bool) -> bool {
        let mode = self.foreground_sync.borrow().clone();
        if !self.recipient_call_admitted() {
            return false;
        }
        match mode {
            Mode::Deployment(grant) => grant.claim_progress(has_history),
            #[cfg(test)]
            Mode::Off | Mode::Committed | Mode::Incremental => true,
            _ => false,
        }
    }

    /// Refusal belongs only to the exact admission that captured the position.
    /// Check the version inside the replacement lock as well as identity, since
    /// the same allocation could have been withdrawn and reissued.
    pub(in crate::client) fn refuse_recipient_progress(&self) {
        let Some(original) = &self.pass_admission else {
            return;
        };
        let Mode::Deployment(grant) = original.borrow().clone() else {
            return;
        };
        self.foreground_sync.send_if_modified(|current| {
            if original.has_changed().unwrap_or(true)
                || !matches!(current, Mode::Deployment(active) if Arc::ptr_eq(active, &grant))
            {
                return false;
            }
            *current = Mode::Scan;
            true
        });
    }

    /// The current billing reducer accepts LAB evidence only. It cannot infer
    /// a partition from a grant for a different view or from a server response.
    pub(super) fn recipient_billing_admitted(&self) -> bool {
        #[cfg(test)]
        if !matches!(*self.foreground_sync.borrow(), Mode::Deployment(_)) {
            return self.cloud_namespace
                == crate::session_review_tests::support::trust().outbox_namespace();
        }
        self.committed_sync_enabled()
            && matches!(&*self.foreground_sync.borrow(),
            Mode::Deployment(grant) if grant.billing_partition == p::PaymentEnvironment::Lab)
    }

    pub(crate) fn committed_sync_enabled(&self) -> bool {
        if self.pass_admission.is_some() {
            return self.recipient_call_admitted();
        }
        let mode = self.foreground_sync.borrow().clone();
        match mode {
            Mode::Off | Mode::Scan => false,
            Mode::Deployment(_) => {
                // Ancillary workers can observe an admitted scan, not establish
                // a database binding from the capability's own expected value.
                let Some(proof) = self.live.try_read().ok().and_then(|live| {
                    let live = live.as_ref()?;
                    if !self
                        .call_generation
                        .as_ref()
                        .is_some_and(|g| Arc::ptr_eq(g, &live.generation))
                    {
                        return None;
                    }
                    let proof = live.sync_mgr.cloud_admission.lock().ok()?;
                    proof.clone()
                }) else {
                    return false;
                };
                proof.still_authorized(self)
            }
            #[cfg(test)]
            Mode::Committed | Mode::Incremental => true,
        }
    }

    pub(super) fn incremental_sync_enabled(&self) -> bool {
        self.committed_sync_enabled() && self.foreground_sync.borrow().incremental()
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn candidate() -> Capability {
        Capability {
            version: 1,
            recipient_policy: 1,
            billing_partition: p::PaymentEnvironment::Lab,
            incremental_policy: None,
            view: View {
                deployment: "deployment".into(),
                account: "installation".into(),
                database: "original".into(),
                owner: 42,
                cache: 7,
            },
            continuity: Continuity::Existing,
            fresh_claim: Default::default(),
            expires: Instant::now() + PAGE_TIME,
        }
    }

    #[test]
    fn recipient_coverage_does_not_authorize_incremental_discovery() {
        assert!(matches!(Mode::foreground(None), Mode::Scan));
        let mut grant = candidate();
        assert!(grant.covers(&grant.view));
        assert!(Mode::foreground(Some(grant.clone())).requires_fresh_scan());
        grant.incremental_policy = Some(1);
        assert!(Mode::foreground(Some(grant)).incremental());
    }

    #[test]
    fn incompatible_policy_or_replaced_view_refuses_admission() {
        let mut grant = candidate();
        let original = grant.view.clone();
        grant.version += 1;
        assert!(!grant.covers(&original));
        grant = candidate();
        grant.recipient_policy += 1;
        assert!(!grant.covers(&original));
        grant = candidate();
        grant.billing_partition = p::PaymentEnvironment::Production;
        assert!(!grant.covers(&original));
        grant = candidate();
        grant.incremental_policy = Some(2);
        assert!(!grant.covers(&original));
        grant = candidate();
        for replace in [
            |v: &mut View| v.deployment.clear(),
            |v: &mut View| v.account.clear(),
            |v: &mut View| v.database = "replacement".into(),
            |v: &mut View| v.owner += 1,
            |v: &mut View| v.cache += 1,
        ] {
            let mut view = original.clone();
            replace(&mut view);
            assert!(!grant.covers(&view));
        }
    }

    #[test]
    fn missing_progress_requires_one_explicit_fresh_view() {
        let mut grant = candidate();
        assert!(!grant.claim_progress(false));
        assert!(grant.claim_progress(true));
        grant.continuity = Continuity::Fresh;
        assert!(!grant.claim_progress(true));
        assert!(grant.claim_progress(false));
        assert!(!grant.claim_progress(false));
        assert!(grant.claim_progress(true));
    }

    #[tokio::test]
    async fn refusal_cannot_withdraw_reissued_or_replaced_authority() {
        use crate::session_review_tests::support;
        use tinkle_sdk_schema::methods::updatesservice::{GET_UPDATE_STATE, LIST_UPDATES};

        let mut client = Client::new_sqlite(
            support::config("127.0.0.1:1".parse().unwrap()),
            support::source(),
            Arc::new(Storage::open_in_memory().unwrap()),
        );
        let grant = Arc::new(candidate());
        client
            .foreground_sync
            .send_replace(Mode::Deployment(grant.clone()));
        assert!(!client.recipient_call_admitted());
        client.pass_admission = Some(client.foreground_sync.subscribe());
        // An unchanged watch without an ACTIVE protected view is not admission.
        for method in [GET_UPDATE_STATE, LIST_UPDATES] {
            assert!(client.check_call_admission_progress(method, None).is_err());
        }
        for next in [grant.clone(), Arc::new((*grant).clone())] {
            client.foreground_sync.send_replace(Mode::Scan);
            client
                .foreground_sync
                .send_replace(Mode::Deployment(next.clone()));
            client.refuse_recipient_progress();
            assert!(matches!(&*client.foreground_sync.borrow(),
                Mode::Deployment(active) if Arc::ptr_eq(active, &next)));
        }
        client.pass_admission = Some(client.foreground_sync.subscribe());
        client.refuse_recipient_progress();
        assert!(matches!(*client.foreground_sync.borrow(), Mode::Scan));
        client.pass_admission = Some(client.foreground_sync.subscribe());
        assert!(!client.recipient_call_admitted());
    }

    #[test]
    fn expired_grant_or_reissue_cannot_authorize_held_work() {
        let mut grant = candidate();
        let mode = Mode::foreground(Some(grant.clone()));
        let (tx, held) = watch::channel(mode.clone());
        assert!(!admission_changed(&held));
        tx.send_replace(Mode::Scan);
        tx.send_replace(mode);
        assert!(admission_changed(&held));
        grant.expires = Instant::now();
        assert!(!grant.covers(&grant.view));
        tx.send_replace(Mode::foreground(Some(grant)));
        assert!(admission_changed(&tx.subscribe()));
    }

    #[tokio::test]
    async fn incompatible_deployment_scans_without_recipient_probe() {
        use syntra_core::proto::rpc_result::Outcome;
        use tinkle_sdk_schema::methods::messagesservice::GET_DIALOGS;

        let mut grant = candidate();
        grant.incremental_policy = Some(1);
        let (tx, _) = watch::channel(Mode::foreground(Some(grant)));
        let control = tx.clone();
        let db = Arc::new(Storage::open_in_memory().unwrap());
        let (mut client, host, _) = super::super::tests::fixture(db, move |r| {
            assert_eq!(r.method, GET_DIALOGS);
            assert!(matches!(*control.borrow(), Mode::Scan));
            // End the inline scan after its first request.
            control.send_replace(Mode::Off);
            Outcome::Payload(vec![])
        })
        .await;
        client.foreground_sync = tx;
        let caller = client.for_session_generation(client.session_generation().unwrap());
        let manager = caller.live_mgr().await.unwrap();
        timeout(
            PAGE_TIME,
            caller.cloud_pass(&manager, "user:42".into(), (0, 0)),
        )
        .await
        .unwrap()
        .unwrap();
        assert!(matches!(*client.foreground_sync.borrow(), Mode::Off));
        client.close().await;
        host.close().await;
    }
}
