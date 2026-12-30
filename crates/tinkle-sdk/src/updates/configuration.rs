//! Only a current read owner may release its part of a recipient scan.
use super::*;

/// Snapshot volatile demand before a poll or commit wait. The SQLite side
/// checks the matching rows after acquiring the writer lock.
pub(super) struct Barrier {
    admission: tokio::sync::watch::Receiver<Mode>,
    manager: Arc<SyncManager>,
    actions: u64,
    help: u64,
    config: Option<Arc<tinkle_sdk_storage::cloud_config::ConfigProof>>,
    review: Option<(u128, u64)>,
    account: [u64; 2],
    profile: Option<u64>,
}

impl Barrier {
    pub(super) async fn capture(client: &Client) -> Result<Option<Self>, TinkleError> {
        if !client.committed_sync_enabled() {
            return Ok(None);
        }
        let g = client.call_generation.as_ref().ok_or_else(invalid)?;
        let manager = client.live_mgr().await?;
        g.cloud.bind_scan(&manager);
        Ok(Some(Self {
            admission: client.recipient_admission(),
            actions: manager.action_hint_revision(),
            manager,
            help: g.cloud.revision(),
            config: g.cloud.confirmation(),
            review: client.session_state.preference_epoch(g),
            account: g.account_updates.revision(),
            profile: g.profile.get().map(|p| p.revision()),
        }))
    }

    pub(super) fn bind(&self, pos: Position, g: &LiveGeneration) -> Result<Position, StorageError> {
        let Some(profile) = g.profile.get() else {
            return Ok(pos);
        };
        let (epoch, n) = self.review.ok_or(StorageError::CacheScopeChanged)?;
        let proof = self.config.clone().ok_or(StorageError::CacheScopeChanged)?;
        Ok(pos.with_read_owners(proof, profile.account_digest(), format!("{epoch:032x}:{n}")))
    }

    pub(super) fn current(&self, client: &Client, g: &Arc<LiveGeneration>) -> bool {
        #[cfg(test)]
        {
            // Position has staged progress but has not authorized the commit yet.
            let pause = client.cache_write_pause.lock().unwrap().take();
            if let Some(pause) = pause {
                pause.wait();
            }
        }
        if admission_changed(&self.admission) {
            return false;
        }
        let state = *self.manager.cloud_status.borrow();
        !state.requested
            && client.config_owner_current()
            && self.manager.cloud_hints.load(Ordering::SeqCst) == state.hint.0
            && self.manager.action_hint_revision() == self.actions
            && self.help == g.cloud.revision()
            && self.review == client.session_state.preference_epoch(g)
            && (self.help == 0 || g.cloud.confirmation().is_some())
            && g.profile.get().is_none_or(|profile| {
                profile.withdrawals.settled()
                    && self
                        .config
                        .as_ref()
                        .is_some_and(|p| g.cloud.fresh(p.revision()))
                    && self
                        .review
                        .is_some_and(|(_, n)| client.session_state.review_current(g, n))
                    && self.profile.is_some_and(|n| profile.current(n))
                    && g.account_updates.current(self.account)
            })
    }
}

impl Client {
    #[cfg(test)]
    pub(super) async fn finish_recipient_scan(&self, pos: Position) -> Result<(), TinkleError> {
        let g = self.call_generation.as_ref().ok_or_else(invalid)?;
        self.finish_recipient_scan_at(pos, g.dialogs.revision())
            .await
    }

    pub(super) async fn finish_recipient_scan_at(
        &self,
        pos: Position,
        dialogs: u64,
    ) -> Result<(), TinkleError> {
        // The read-owner barrier can be absent after a mode change. It must
        // never be the only guard on releasing the original build.
        let admission = self.recipient_admission();
        let barrier = Barrier::capture(self).await?;
        let mut bot_revision = None;
        let (pos, inventory) = if pos.pending() == Pending::Build {
            let g = self.call_generation.as_ref().ok_or_else(invalid)?;
            if admission_changed(&admission) || g.dialogs.revision() != dialogs {
                return Err(invalid());
            }
            let pass = pos.scan_pass().clone();
            let (pos, inventory) = timeout(PAGE_TIME, benefits::rebuild_inventory(self, pos))
                .await
                .map_err(|_| invalid())??;
            let pos = timeout(PAGE_TIME, calls::rebuild(self, &pass, pos))
                .await
                .map_err(|_| invalid())??;
            let pos = timeout(PAGE_TIME, rooms::rebuild(self, &pass, pos))
                .await
                .map_err(|_| invalid())??;
            bot_revision = Some(g.bot_settings.load(Ordering::SeqCst));
            let pos = timeout(PAGE_TIME, bots::rebuild(self, &pass, pos))
                .await
                .map_err(|_| invalid())??;
            (pos, inventory)
        } else {
            (pos, benefits::Expiry::default())
        };
        let (live, _waiter) = tokio::sync::oneshot::channel::<()>();
        let owner = self.background_clone();
        self.cloud_db(move |db| {
            let g = owner
                .call_generation
                .as_ref()
                .ok_or(StorageError::CacheScopeChanged)?;
            let pos = match &barrier {
                Some(b) => b.bind(pos, g)?,
                None => pos,
            };
            let current = || {
                if barrier.as_ref().is_some_and(|b| !b.current(&owner, g)) {
                    return false;
                }
                if live.is_closed() || !inventory.current() {
                    return false;
                }
                if bot_revision.is_some_and(|v| !crate::sending::direct::bots::current(g, v)) {
                    return false;
                }
                !admission_changed(&admission)
                    && owner.check_owner_read(None).is_ok()
                    && g.dialogs.revision() == dialogs
            };
            let demand = pos.demand();
            if !demand.config {
                return pos.commit(db, Transition::Scanned, current);
            }
            let proof = g
                .cloud
                .confirmation()
                .ok_or(StorageError::CacheScopeChanged)?;
            // Match the session worker's persisted slot, not its in-memory review wake.
            let review = demand
                .sessions
                .then(|| owner.session_state.preference_epoch(g))
                .flatten();
            let stamp = review.map(|(epoch, n)| format!("{epoch:032x}:{n}"));
            let scan = Transition::ConfigScanned {
                proof: &proof,
                session: stamp.as_deref(),
            };
            pos.commit(db, scan, || {
                g.cloud.fresh(proof.revision())
                    && review.is_none_or(|(_, n)| owner.session_state.review_current(g, n))
                    && current()
            })
        })
        .await
    }
}

#[cfg(test)]
#[tokio::test]
async fn supervisor_cannot_release_a_cut_while_unfiltered_discovery_is_held() {
    use prost::Message;
    use syntra_core::proto::rpc_result::Outcome;

    let db = Arc::new(Storage::open_in_memory().unwrap());
    let (client, mut server) = own_dialog_tests::connected(db.clone()).await;
    let mut reader = client.own_dialog_scope(42).await.unwrap();
    // Drive the coordinator inline without waking unrelated background workers.
    reader.foreground_sync = tokio::sync::watch::channel(Mode::Committed).0;
    let pass = Pass {
        principal: "user:42".into(),
        incarnation: 0,
        id: 41,
    };
    pass.begin(&db).unwrap();
    let mgr = reader.live_mgr().await.unwrap();
    let (cut, ()) = tokio::join!(reader.begin_updates(&pass, &mgr), async {
        let reply = server
            .request(GET_UPDATE_STATE, p::GetUpdateStateRequest {})
            .await;
        let response = p::GetUpdateStateResponse {
            state: Some(p::UpdateState {
                checkpoint: b"start".as_slice().into(),
            }),
        };
        reply
            .send(Outcome::Payload(response.encode_to_vec()))
            .unwrap();
    });
    assert!(cut.unwrap().is_none());
    let g = reader.call_generation.as_ref().unwrap();
    let revision = g.dialogs.revision();
    let (discovery, ()) = tokio::join!(
        reader.cloud_discover(&pass, DialogScan::default(), revision, 0),
        async {
            let held = server.dialogs(None).await;
            assert!(pass.next(&db, 0).unwrap().is_none());
            assert!(matches!(
                reader.update_step(&pass, true).await,
                Err(TinkleError::CursorStore(_))
            ));
            let pos = reader.position(&pass).await.unwrap();
            assert!(pos.pending() == Pending::Build && pos.checkpoint().is_none());
            held.send(Outcome::Payload(Vec::new())).unwrap();
        }
    );
    assert!(discovery.unwrap().is_none());
    let pos = reader.position(&pass).await.unwrap();
    g.dialogs.hint(&[]);
    assert!(reader
        .finish_recipient_scan_at(pos, revision)
        .await
        .is_err());
    let revision = g.dialogs.revision();
    let (list, ()) = tokio::join!(
        reader.cloud_discover(&pass, DialogScan::default(), revision, 1),
        async {
            server
                .dialogs(None)
                .await
                .send(Outcome::Payload(Vec::new()))
                .unwrap();
        }
    );
    assert!(list.unwrap().is_none());
    let mut withdrawn = reader.background_clone();
    withdrawn.foreground_sync = tokio::sync::watch::channel(Mode::Incremental).0;
    withdrawn.pass_admission = Some(withdrawn.foreground_sync.subscribe());
    let pos = withdrawn.position(&pass).await.unwrap();
    withdrawn.foreground_sync.send_replace(Mode::Scan);
    assert!(withdrawn
        .finish_recipient_scan_at(pos, revision)
        .await
        .is_err());
    assert!(reader.position(&pass).await.unwrap().pending() == Pending::Build);
    let pos = reader.position(&pass).await.unwrap();
    let (result, ()) = tokio::join!(
        reader.finish_recipient_scan(pos),
        benefits_tests::empty_inventory(&mut server)
    );
    result.unwrap();
    assert_eq!(
        reader.position(&pass).await.unwrap().checkpoint(),
        Some(&b"start"[..])
    );
    server.close(client).await;
}
