//! Live command replies only. Status lookups and retained receipts never enter this router.
use super::*;
use crate::service_catalog::mutation_response;
use syntra_runtime::elapsed::ElapsedDeadline;
use tinkle_sdk_storage::DialogCacheFence;
use tokio::sync::{oneshot, OwnedSemaphorePermit, Semaphore};

// A dropped caller releases its attempt, but not an already received withdrawal.
static DELIVERIES: std::sync::LazyLock<Arc<Semaphore>> =
    std::sync::LazyLock::new(|| Arc::new(Semaphore::new(8)));

pub(crate) struct ActionReply {
    scope: Arc<Scope>,
    proof: Option<(i64, DialogCacheFence)>,
    reply_budget: Option<ElapsedDeadline>,
    _producer: Option<crate::client::self_profile::AccountProducer>,
    _permit: OwnedSemaphorePermit,
}

/// Dropping the waiter closes the gate without authorizing any positive bodies.
pub(in crate::sending) struct Delivery {
    committed: oneshot::Sender<()>,
    worker: tokio::task::JoinHandle<Result<(), SendError>>,
    reply_budget: Option<ElapsedDeadline>,
}

fn reply_deadline() -> SendError {
    TinkleError::from(syntra_core::SyntraError::DeadlineExceeded(
        "retained reply budget elapsed".into(),
    ))
    .into()
}

/// Bound the caller's wait, not already admitted storage work or the withdrawal worker.
pub(in crate::sending) async fn wait_for_reply<T>(
    budget: Option<&ElapsedDeadline>,
    work: impl Future<Output = Result<T, SendError>>,
) -> Result<T, SendError> {
    if let Some(budget) = budget {
        tokio::select! { biased;
            _ = budget.expired() => Err(reply_deadline()),
            result = work => result,
        }
    } else {
        work.await
    }
}

impl Delivery {
    pub(in crate::sending) async fn resolve<T>(
        delivery: Option<Self>,
        result: Result<T, SendError>,
    ) -> Result<T, SendError> {
        if let Some(Self {
            committed,
            worker,
            reply_budget,
        }) = delivery
        {
            wait_for_reply(reply_budget.as_ref(), async move {
                if result.is_ok() {
                    let _ = committed.send(());
                } else {
                    drop(committed);
                }
                worker.await.map_err(|_| SendError::Storage)??;
                result
            })
            .await
        } else {
            result
        }
    }
}

impl Scope {
    /// Bootstrap compatibility can retain a receipt but cannot publish account data.
    pub(in crate::sending) fn check_action(&self) -> Result<(), SendError> {
        self.check()?;
        let generation = self.generation.as_ref().ok_or(SendError::ScopeChanged)?;
        if generation.returning {
            if !self.client.session_state.active_on(generation)
                || generation
                    .account_incarnation
                    .get()
                    .is_some_and(|&cache| cache != self.incarnation)
            {
                return Err(SendError::ScopeChanged);
            }
            visual::check_owner(self, actor(self)?)?;
        }
        Ok(())
    }
}

fn photo_rooms(
    method: &str,
    entries: &mut Vec<p::Update>,
) -> Option<crate::response_updates::PhotoRooms> {
    match method {
        p::EditChatPhotoRequest::METHOD
        | p::EditChatPhotoRequest::CANCEL
        | p::EditPhotoRequest::METHOD
        | p::EditPhotoRequest::CANCEL => crate::response_updates::photo_rooms(entries),
        _ => None,
    }
}

impl ActionReply {
    /// A binding refusal is a negative for the exact local intent. Retain the
    /// dispatch lock and admission permit even if the caller or socket retires.
    pub(super) fn reject_chat_photo(
        self,
        job: OutgoingJob,
        outcome: tinkle_sdk_storage::OutgoingOutcome,
        guard: std::fs::File,
    ) -> tokio::task::JoinHandle<Result<(), SendError>> {
        tokio::spawn(async move {
            let _guard = guard;
            let _permit = self._permit;
            let scope = self.scope;
            let mut delay = std::time::Duration::from_millis(10);
            let job = Arc::new(job);
            loop {
                let original = job.clone();
                let outcome = outcome.clone();
                let writer = scope.clone();
                let result = {
                    let _connection = scope.client.connect_lock.lock().await;
                    let _checkpoint = scope.client.checkpoint_save.lock().await;
                    // The CAS includes principal, deployment, incarnation, original
                    // bytes and revision. It can never write to a replacement job.
                    tokio::task::spawn_blocking(move || {
                        writer.storage.transition_outgoing_action(
                            &writer.principal,
                            &original,
                            OutgoingState::Rejected,
                            &[],
                            Some(&outcome),
                        )
                    })
                    .await
                    .map_err(|_| SendError::Storage)?
                };
                match result {
                    Ok(true) => return Ok(()),
                    Ok(false) => return Err(SendError::Conflict),
                    Err(_) => {
                        tokio::time::sleep(delay).await;
                        delay = (delay * 2).min(std::time::Duration::from_secs(1));
                    }
                }
            }
        })
    }

    /// Direct selectors have no retained intent, but can withdraw on an admitted cache.
    pub(crate) async fn capture_direct(
        caller: &Client,
        budget: &ElapsedDeadline,
    ) -> Result<Option<Self>, TinkleError> {
        if caller.sqlite_storage().is_none()
            || !caller
                .bound_transfer_generation()
                .is_some_and(|g| g.returning)
        {
            return Ok(None);
        }
        let scope = Scope::capture(caller).await.map_err(direct_error)?;
        Self::capture_inner(&scope, Some(budget))
            .await
            .map(Some)
            .map_err(direct_error)
    }

    pub(crate) async fn reserve_chat_photo(
        &self,
        operation: i64,
        payload: &[u8],
    ) -> Result<(), TinkleError> {
        let fingerprint: [u8; 32] = Sha256::digest(payload).into();
        let incarnation = self.scope.incarnation;
        let claim = PhotoClaim::Chat(operation);
        self.scope
            .store(move |db, p, source| {
                db.reserve_direct_chat_photo(
                    p,
                    source,
                    incarnation,
                    operation,
                    &fingerprint,
                    |other| claim.conflicts(other),
                )
            })
            .await
            .map_err(direct_error)?;
        self.scope.check_action().map_err(direct_error)
    }

    /// A direct command cannot signal a successful outbox decision.
    pub(crate) async fn withdraw_direct(
        self,
        method: &str,
        mut entries: Vec<p::Update>,
        token: &crate::CancelToken,
    ) -> Result<(), TinkleError> {
        self.scope.check_action().map_err(direct_error)?;
        let Some(proof) = self.proof.clone() else {
            return Err(crate::cache_read::closed());
        };
        let caller = self.scope.caller();
        entries.retain(|entry| crate::response_updates::valid_action_sibling(proof.0, entry));
        let rooms = photo_rooms(method, &mut entries);
        let negatives = caller.retain_profile_reply_withdrawals(proof.0, &mut entries)?;
        let budget = self
            .reply_budget
            .clone()
            .ok_or_else(crate::cache_read::closed)?;
        if negatives.is_empty() {
            let incarnation =
                crate::services::preflight(&budget, token, caller.dialog_incarnation(proof.0))
                    .await?;
            if incarnation != Some(proof.1.incarnation()) {
                return Err(crate::cache_read::closed());
            }
            return self.scope.check_action().map_err(direct_error);
        }
        let barrier = caller.guard_room_withdrawals(&negatives, rooms.as_ref());
        // Transfer the permit before observing cancellation of the caller's wait.
        let worker = tokio::spawn(async move {
            let _keep = self;
            if let Some(rooms) = rooms {
                let budget = _keep
                    .reply_budget
                    .as_ref()
                    .ok_or_else(crate::cache_read::closed)?;
                caller
                    .deliver_photo_room_reply(proof, &negatives, barrier, rooms, budget)
                    .await
            } else {
                caller
                    .deliver_profile_reply_withdrawals(proof, &negatives, barrier)
                    .await
            }
        });
        crate::services::preflight(&budget, token, async {
            worker
                .await
                .map_err(|_| TinkleError::Sync("action delivery interrupted".into()))?
        })
        .await
    }

    pub(in crate::sending) async fn capture(scope: &Arc<Scope>) -> Result<Self, SendError> {
        Self::capture_inner(scope, None).await
    }

    pub(in crate::sending) async fn capture_command(
        scope: &Arc<Scope>,
        method: &str,
        budget: &ElapsedDeadline,
        token: &crate::CancelToken,
    ) -> Result<Self, SendError> {
        if !matches!(
            method,
            p::SetProfilePhotoRequest::METHOD
                | p::EditChatPhotoRequest::METHOD
                | p::EditChatPhotoRequest::CANCEL
                | p::EditPhotoRequest::METHOD
                | p::EditPhotoRequest::CANCEL
                | p::CreateStickerAssetRequest::METHOD
                | p::UpdateStickerAssetRequest::METHOD
                | p::CreateStickerAssetRequest::CANCEL
                | p::SetProfilePhotoRequest::CANCEL
                | p::SendMediaRequest::CANCEL
        ) {
            return Self::capture(scope).await;
        }
        crate::services::preflight(budget, token, async {
            Ok(Self::capture_inner(scope, Some(budget)).await)
        })
        .await?
    }

    async fn capture_inner(
        scope: &Arc<Scope>,
        reply_budget: Option<&ElapsedDeadline>,
    ) -> Result<Self, SendError> {
        scope.check_action()?;
        let pool = if reply_budget.is_some() {
            &scope.client.photo_deliveries
        } else {
            &*DELIVERIES
        };
        let permit = pool
            .clone()
            .try_acquire_owned()
            .map_err(|_| SendError::Busy)?;
        let owner = actor(scope)?;
        let caller = scope.caller();
        let producer = caller.account_producer()?;
        let proof = if scope.generation.as_ref().is_some_and(|g| g.returning) {
            if producer.is_some() {
                crate::client::self_profile::account_scope(&caller, owner).await?;
            }
            let proof = if reply_budget.is_some() {
                caller.capture_profile_reply_scope(owner).await?
            } else {
                caller.message_update_scope().await?
            };
            let (id, proof) = proof.ok_or(SendError::NoStorage)?;
            if id != owner || proof.incarnation() != scope.incarnation {
                return Err(SendError::ScopeChanged);
            }
            Some((owner, proof))
        } else {
            None
        };
        scope.check_action()?;
        Ok(Self {
            scope: scope.clone(),
            proof,
            reply_budget: reply_budget.cloned(),
            _producer: producer,
            _permit: permit,
        })
    }

    /// The imported lane has keys but no original request body. Keep the wire
    /// until duplicate status fields and the entire album have been checked.
    pub(in crate::sending) async fn cancel_send(
        self,
        request: p::CancelSendRequest,
        keys: &[i64],
    ) -> Result<(p::SendStatus, Option<Delivery>), SendError> {
        let method = p::SendMediaRequest::CANCEL;
        let budget = self.reply_budget.as_ref().ok_or(SendError::ScopeChanged)?;
        let bytes = self
            .scope
            .caller()
            .call_initialized(
                method,
                request.encode_to_vec(),
                Client::remaining_timeout_ms(budget)?,
                &crate::CancelToken::new(),
            )
            .await?;
        self.finish(method, &bytes, |receipt| {
            let status = decode::<p::CancelSendResponse>(receipt)?
                .send_status
                .ok_or(SendError::InvalidRequest)?;
            status.validate()?;
            if status.state == 1 || !send_bound(&status, request.target, keys) {
                return Err(SendError::InvalidRequest);
            }
            Ok(status)
        })
        .await
    }

    pub(super) async fn finish<S>(
        self,
        method: &str,
        bytes: &[u8],
        decode_status: impl FnOnce(&[u8]) -> Result<S, SendError>,
    ) -> Result<(S, Option<Delivery>), SendError> {
        self.scope.check_action()?;
        let mut entries = Vec::new();
        let status = mutation_response::action_receipt(method, bytes, &mut entries)
            .map_err(|_| SendError::InvalidRequest)
            .and_then(|receipt| decode_status(&receipt));
        if self.proof.is_none() || entries.is_empty() {
            return Ok((status?, None));
        }
        let (committed, decision) = oneshot::channel();
        let reply_budget = self.reply_budget.clone();
        let worker = if let Some(budget) = &reply_budget {
            let proof = self.proof.clone().ok_or(SendError::NoStorage)?;
            entries.retain(|entry| crate::response_updates::valid_action_sibling(proof.0, entry));
            let rooms = photo_rooms(method, &mut entries);
            let caller = self.scope.caller();
            let negatives = caller.retain_profile_reply_withdrawals(proof.0, &mut entries)?;
            let barrier = caller.guard_room_withdrawals(&negatives, rooms.as_ref());
            let budget = budget.clone();
            // The original permit and producer cover both phases, even when the waiter drops.
            tokio::spawn(async move {
                if let Some(rooms) = rooms {
                    caller
                        .deliver_photo_room_reply(proof, &negatives, barrier, rooms, &budget)
                        .await?;
                } else if !negatives.is_empty() {
                    caller
                        .deliver_profile_reply_withdrawals(proof, &negatives, barrier)
                        .await?;
                }
                // A decision sent before the cutoff does not start positives after a stalled withdrawal.
                if !entries.is_empty() && decision.await.is_ok() {
                    budget.check().map_err(|_| reply_deadline())?;
                    return self.deliver(entries, true).await;
                }
                self.scope.check_action()
            })
        } else {
            tokio::spawn(async move {
                let valid = decision.await.is_ok();
                self.deliver(entries, valid).await
            })
        };
        let delivery = Some(Delivery {
            committed,
            worker,
            reply_budget,
        });
        match status {
            Ok(status) => Ok((status, delivery)),
            Err(error) => Delivery::resolve(delivery, Err(error)).await,
        }
    }

    async fn deliver(self, entries: Vec<p::Update>, valid: bool) -> Result<(), SendError> {
        self.scope.check_action()?;
        let caller = self.scope.caller();
        if let Some(proof) = self.proof {
            crate::service_catalog::route_action_reply(&caller, proof, entries, valid).await?;
        }
        self.scope.check_action()
    }
}

fn direct_error(error: SendError) -> TinkleError {
    match error {
        SendError::Rpc(error) => error,
        SendError::Storage => TinkleError::CursorStore("action cache unavailable".into()),
        _ => TinkleError::Sync("action scope unavailable".into()),
    }
}

/// An interrupted profile command can have committed even without any siblings.
/// Only invalidate the original owner's gallery; never install the returned photo.
pub(super) struct GalleryRepair<'a>(Option<&'a Scope>);

impl<'a> GalleryRepair<'a> {
    pub(super) fn arm<A: Action>(scope: &'a Scope, command: bool) -> Self {
        Self((command && A::METHOD == p::SetProfilePhotoRequest::METHOD).then_some(scope))
    }

    pub(super) fn settle(&mut self, status: &Result<(impl Status, Option<Delivery>), SendError>) {
        if status.as_ref().is_ok_and(|(s, _)| s.state() != 3) {
            self.0 = None;
        }
    }
}

impl Drop for GalleryRepair<'_> {
    fn drop(&mut self) {
        let Some(scope) = self.0 else { return };
        let (Some(generation), Ok(user_id)) = (&scope.generation, actor(scope)) else {
            return;
        };
        if !generation.returning {
            return;
        }
        let changes = [p::Update {
            change: Some(p::update::Change::ProfilePhotosChanged(
                p::ProfilePhotosChanged { user_id },
            )),
        }];
        if generation.profile.get().is_some() {
            let slots: Vec<_> = crate::preferences::affected(user_id, &changes)
                .into_iter()
                .collect();
            crate::account_sync::retain_account(
                generation,
                &[],
                &slots,
                &tokio::runtime::Handle::current(),
            );
        } else {
            generation.account_updates.hints(&changes);
        }
    }
}
