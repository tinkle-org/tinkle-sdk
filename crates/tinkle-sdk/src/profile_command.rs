//! Single-attempt Account photo submission and typed cancellation.
use super::{CallProgress, Client};
use crate::{
    liveness::LiveGeneration,
    response_updates::valid_action_sibling,
    sending::actions::{
        profile_receipt::{direct_request, direct_submission},
        Status,
    },
    service_catalog::{mutation_response::action_receipt, route_action_reply, route_message_hints},
    services::preflight,
    CancelToken, TinkleError,
};
use prost::Message;
use std::sync::{atomic::Ordering, Arc};
use syntra_core::SyntraError;
use syntra_runtime::elapsed::ElapsedDeadline;
use tinkle_sdk_schema::{
    methods::accountservice::{CANCEL_PROFILE_PHOTO_UPDATE, SET_PROFILE_PHOTO},
    proto as p,
};
use tinkle_sdk_storage::DialogCacheFence;
use tokio::runtime::Handle;
use zeroize::Zeroizing;

#[path = "profile_command/rooms.rs"]
mod rooms;

fn message_withdrawal(entry: &p::Update) -> bool {
    matches!(
        entry.change,
        Some(
            p::update::Change::MessagesRemoved(_) | p::update::Change::ConversationAccessChanged(_)
        )
    )
}

/// The worker owns this read fence from handoff until the removal or guard commits.
pub(crate) struct WithdrawalBarrier(Arc<std::sync::atomic::AtomicUsize>);

impl Drop for WithdrawalBarrier {
    fn drop(&mut self) {
        self.0.fetch_sub(1, Ordering::SeqCst);
    }
}

/// Losing the waiter after handoff does not prove that the gallery stayed unchanged.
struct GalleryRepair<'a> {
    generation: &'a LiveGeneration,
    progress: &'a CallProgress,
    owner: i64,
    runtime: Handle,
    armed: bool,
}

impl Drop for GalleryRepair<'_> {
    fn drop(&mut self) {
        if self.armed && self.progress.dispatched.load(Ordering::SeqCst) {
            retain_gallery(self.generation, self.owner, &self.runtime);
        }
    }
}

fn retain_gallery(generation: &LiveGeneration, owner: i64, runtime: &Handle) {
    let change = [p::Update {
        change: Some(p::update::Change::ProfilePhotosChanged(
            p::ProfilePhotosChanged { user_id: owner },
        )),
    }];
    let slots: Vec<_> = crate::preferences::affected(owner, &change)
        .into_iter()
        .collect();
    crate::account_sync::retain_account(generation, &[], &slots, runtime);
}

fn retain_account_withdrawals(
    caller: &Client,
    generation: &Arc<LiveGeneration>,
    owner: i64,
    entries: &[p::Update],
) {
    use p::update::Change::*;
    let slots: Vec<_> = crate::preferences::affected(owner, entries)
        .into_iter()
        .collect();
    let directory: Vec<_> = entries
        .iter()
        .filter(|entry| {
            matches!(
                entry.change,
                Some(
                    UserChanged(_)
                        | ContactsChanged(_)
                        | PeerBlockChanged(_)
                        | ReconciliationRequired(_)
                )
            )
        })
        .cloned()
        .collect();
    crate::account_sync::retain_account(generation, &directory, &slots, &Handle::current());
    if generation.profile.get().is_some()
        && entries.iter().any(|entry| {
            matches!(&entry.change, Some(UserChanged(user)) if user.user_id == owner)
                || matches!(entry.change, Some(ReconciliationRequired(_)))
        })
    {
        generation.invalidate_profile();
    }
    if entries.iter().any(|entry| {
        matches!(
            entry.change,
            Some(SessionChanged(_) | ReconciliationRequired(_))
        )
    }) {
        caller.session_state.dirty(Some(generation.clone()));
    }
}

impl Client {
    /// Capture before dispatch: a snapshot proof would be invalidated by this reply's withdrawals.
    pub(crate) async fn capture_profile_reply_scope(
        &self,
        owner: i64,
    ) -> Result<Option<(i64, DialogCacheFence)>, TinkleError> {
        // Capture the installation namespace before dispatch. A detached writer must
        // not derive its repair destination from a replacement connection.
        let generation = self
            .bound_transfer_generation()
            .ok_or_else(crate::cache_read::closed)?;
        if generation.message_deployment.get().is_none() && self.sqlite_storage().is_some() {
            let deployment = self.recipient_deployment().await?;
            self.check_owner_read(Some(owner))?;
            let _ = generation.message_deployment.set(deployment);
        }
        loop {
            let proof = self.live_message_scope(Some(owner)).await?;
            if proof.is_some() || self.sqlite_storage().is_none() {
                return Ok(proof);
            }
            self.check_owner_read(Some(owner))?;
            tokio::time::sleep(std::time::Duration::from_millis(10)).await;
        }
    }

    /// Split already validated siblings and hand account negatives to their enrollment owner.
    pub(crate) fn retain_profile_reply_withdrawals(
        &self,
        owner: i64,
        entries: &mut Vec<p::Update>,
    ) -> Result<Vec<p::Update>, TinkleError> {
        self.check_owner_read(Some(owner))?;
        let generation = self
            .bound_transfer_generation()
            .ok_or_else(crate::cache_read::closed)?;
        let (negatives, remaining): (Vec<_>, Vec<_>) = std::mem::take(entries)
            .into_iter()
            .partition(Self::cancel_hints);
        *entries = remaining;
        if !negatives.is_empty() {
            retain_account_withdrawals(self, generation, owner, &negatives);
            generation.activity.withdraw(&negatives);
        }
        Ok(negatives)
    }

    pub(crate) fn guard_message_withdrawals(
        &self,
        entries: &[p::Update],
    ) -> Option<WithdrawalBarrier> {
        self.guard_room_withdrawals(entries, None)
    }

    /// Arm before spawning the delivery worker, including a standalone ChatRemoved
    /// only for callers that also own the corresponding room write.
    pub(crate) fn guard_room_withdrawals(
        &self,
        entries: &[p::Update],
        rooms: Option<&crate::response_updates::PhotoRooms>,
    ) -> Option<WithdrawalBarrier> {
        (entries.iter().any(message_withdrawal)
            || rooms.is_some_and(|rooms| !rooms.removed.is_empty()))
        .then(|| {
            self.pending_message_withdrawals
                .fetch_add(1, Ordering::SeqCst);
            WithdrawalBarrier(self.pending_message_withdrawals.clone())
        })
    }

    /// The bounded caller-owned worker handles messages and hints, not the account backlog again.
    pub(crate) async fn deliver_profile_reply_withdrawals(
        &self,
        proof: (i64, DialogCacheFence),
        entries: &[p::Update],
        barrier: Option<WithdrawalBarrier>,
    ) -> Result<(), TinkleError> {
        self.deliver_withdrawals(proof, entries, barrier, &[]).await
    }

    /// Retry the two protective writes independently. Never hold the read
    /// fence while queueing unrelated repairs (which can themselves retry).
    async fn deliver_withdrawals(
        &self,
        proof: (i64, DialogCacheFence),
        entries: &[p::Update],
        barrier: Option<WithdrawalBarrier>,
        rooms: &[p::Update],
    ) -> Result<(), TinkleError> {
        let generation = self
            .bound_transfer_generation()
            .ok_or_else(crate::cache_read::closed)?;
        let (owner, cache) = (proof.0, proof.1.incarnation());
        let (withdrawals, hints): (Vec<_>, Vec<_>) =
            entries.iter().cloned().partition(message_withdrawal);
        if !rooms.is_empty() {
            let (rooms, messages) = tokio::join!(
                self.persist_reply_withdrawals(owner, &proof.1, rooms),
                self.persist_reply_withdrawals(owner, &proof.1, &withdrawals)
            );
            rooms?;
            messages?;
        } else if !withdrawals.is_empty() {
            self.persist_reply_withdrawals(owner, &proof.1, &withdrawals)
                .await?;
        }
        drop(barrier);
        let mgr = self.live_mgr().await?;
        self.check_owner_read(Some(owner))?;
        if !withdrawals.is_empty() {
            mgr.cloud_hints.fetch_add(1, Ordering::SeqCst);
        }
        self.apply_message_updates(Some(proof), &hints, &mgr).await;
        if self.dialog_incarnation(owner).await? != Some(cache) {
            return Err(crate::cache_read::closed());
        }
        route_message_hints(self, generation, entries).await
    }

    pub(crate) async fn call_set_profile_photo(
        &self,
        payload: Vec<u8>,
        timeout_ms: u32,
        token: &CancelToken,
    ) -> Result<p::SetProfilePhotoResponse, TinkleError> {
        let budget = self.call_budget(timeout_ms)?;
        let payload = Zeroizing::new(payload);
        let request = direct_request(&payload)
            .map_err(|_| TinkleError::Codec("invalid profile photo request".into()))?;
        self.call_profile_command(SET_PROFILE_PHOTO, payload, budget, token, |owner, wire| {
            // Siblings are inputs to the cache, never an independent disclosure channel.
            let response = direct_submission(&request, Some(owner), wire)
                .map_err(|_| TinkleError::Codec("invalid profile photo receipt".into()))?;
            let succeeded = response.photo_update.as_ref().is_some_and(|s| s.state == 3);
            Ok((response, succeeded))
        })
        .await
    }

    pub(crate) async fn call_cancel_profile_photo_update(
        &self,
        payload: Vec<u8>,
        timeout_ms: u32,
        token: &CancelToken,
    ) -> Result<p::CancelProfilePhotoUpdateResponse, TinkleError> {
        let budget = self.call_budget(timeout_ms)?;
        let payload = Zeroizing::new(payload);
        let invalid = || TinkleError::Codec("invalid profile photo selector".into());
        if payload.len() > tinkle_sdk_schema::methods::UNARY_REQUEST_LIMIT {
            return Err(invalid());
        }
        crate::service_catalog::mutation_response::exact_fields(
            ".tinkle.v1.CancelProfilePhotoUpdateRequest",
            &payload,
        )?;
        let request = p::CancelProfilePhotoUpdateRequest::decode(payload.as_slice())
            .map_err(|_| invalid())?;
        if !tinkle_sdk_schema::sync::session_id(&request.request_id) {
            return Err(invalid());
        }
        self.call_profile_command(
            CANCEL_PROFILE_PHOTO_UPDATE,
            payload,
            budget,
            token,
            |_, wire| {
                let invalid = || TinkleError::Codec("invalid profile photo cancellation".into());
                let response =
                    p::CancelProfilePhotoUpdateResponse::decode(wire).map_err(|_| invalid())?;
                let status = response.photo_update.as_ref().ok_or_else(invalid)?;
                status.validate().map_err(|_| invalid())?;
                if status.request_id != request.request_id
                    || status.state == p::ProfilePhotoUpdateState::Pending as i32
                {
                    return Err(invalid());
                }
                let succeeded = status.state == p::ProfilePhotoUpdateState::Succeeded as i32;
                Ok((response, succeeded))
            },
        )
        .await
    }

    /// Cancel has no later positive phase. Keep the same independent hints as
    /// route_action_reply(..., false), including pins and action rereads.
    fn cancel_hints(entry: &p::Update) -> bool {
        use p::update::Change::*;
        !matches!(
            entry.change,
            Some(MessageAdded(_) | MessageEdited(_) | PollChanged(_) | MessageReactionsChanged(_))
        )
    }

    /// After admission the enrollment owns withdrawals, even if its socket closes.
    async fn retain_cancel_withdrawals(
        &self,
        owner: i64,
        cache: u64,
        entries: &[p::Update],
        missing_gallery: bool,
    ) -> Result<(), TinkleError> {
        let generation = self
            .bound_transfer_generation()
            .ok_or_else(crate::cache_read::closed)?;
        let profile = generation.profile.get();
        if profile.is_some_and(|profile| {
            profile.owner != owner || generation.account_incarnation.get() != Some(&cache)
        }) {
            return Err(crate::cache_read::closed());
        }
        // A failed read proves neither a wipe nor a safe release of the withdrawal.
        let mut delay = std::time::Duration::from_millis(10);
        let _checkpoint = loop {
            let checkpoint = self.checkpoint_save.lock().await;
            let incarnation = self.dialog_incarnation(owner).await;
            if self.authorization.is_signed_out()
                || profile.is_some_and(|profile| profile.revoked.is_cancelled())
                || self.retirement.revision() != generation.source_revision
            {
                return Err(crate::cache_read::closed());
            }
            match incarnation {
                Ok(Some(current)) if current == cache => break checkpoint,
                Ok(_) => return Err(crate::cache_read::closed()),
                Err(TinkleError::CursorStore(_)) => {
                    drop(checkpoint);
                    tokio::time::sleep(delay).await;
                    delay = (delay * 2).min(std::time::Duration::from_secs(1));
                }
                Err(error) => return Err(error),
            }
        };
        if !entries.is_empty() {
            retain_account_withdrawals(self, generation, owner, entries);
            generation.activity.withdraw(entries);
        }
        if missing_gallery {
            retain_gallery(generation, owner, &Handle::current());
        }
        Ok(())
    }

    /// Both commands own withdrawals. Only Set owns positive siblings or an ambiguous dispatch.
    async fn call_profile_command<T>(
        &self,
        method: &'static str,
        payload: Zeroizing<Vec<u8>>,
        budget: ElapsedDeadline,
        token: &CancelToken,
        decode: impl FnOnce(i64, &[u8]) -> Result<(T, bool), TinkleError>,
    ) -> Result<T, TinkleError> {
        let submission = method == SET_PROFILE_PHOTO;
        let scope = preflight(&budget, token, self.message_read_scope(method)).await?;
        let caller = &scope.caller;
        let generation = caller
            .bound_transfer_generation()
            .ok_or_else(crate::cache_read::closed)?;
        let owner = caller.check_owner_read(None)?;
        let permit = preflight(&budget, token, async {
            caller
                .photo_deliveries
                .clone()
                .acquire_owned()
                .await
                .map_err(|_| crate::cache_read::closed())
        })
        .await?;
        caller.check_owner_read(Some(owner))?;
        let ownership = Arc::new((permit, caller.account_producer()?));
        let proof = preflight(&budget, token, async {
            if generation.profile.get().is_some() {
                super::self_profile::account_scope(caller, owner).await?;
            }
            let proof = caller.capture_profile_reply_scope(owner).await?;
            if proof.as_ref().is_some_and(|(id, fence)| {
                *id != owner
                    || generation
                        .account_incarnation
                        .get()
                        .is_some_and(|&cache| cache != fence.incarnation())
            }) {
                return Err(crate::cache_read::closed());
            }
            Ok(proof)
        })
        .await?;
        let cache = proof.as_ref().map(|(_, fence)| fence.incarnation());
        let check_cache = async || {
            caller.check_owner_read(Some(owner))?;
            if let Some(profile) = generation.profile.get() {
                super::self_profile::account_scope(caller, owner).await?;
                profile.negative_ready().await?;
            }
            if cache.is_some() && caller.dialog_incarnation(owner).await? != cache {
                return Err(crate::cache_read::closed());
            }
            caller.check_owner_read(Some(owner))?;
            Ok::<(), TinkleError>(())
        };
        let progress = CallProgress {
            expected_owner: Some(owner),
            ..Default::default()
        };
        scope
            .read(Box::pin(async move {
                let _gallery = generation.profile.get().filter(|_| submission).map(|p| p.begin_gallery_command());
                let mut repair = GalleryRepair {
                    generation,
                    progress: &progress,
                    owner,
                    runtime: Handle::current(),
                    armed: submission,
                };
                let bytes = caller
                    .call_initialized_with_budget(
                        method,
                        payload,
                        &budget,
                        token,
                        Some(&progress),
                        None,
                    )
                    .await?;
                let mut entries = Vec::new();
                let wire = action_receipt(method, &bytes, &mut entries);
                entries.retain(|entry| valid_action_sibling(owner, entry));
                let receipt = wire.and_then(|wire| decode(owner, &wire));
                let succeeded = receipt.as_ref().is_ok_and(|(_, succeeded)| *succeeded);
                repair.armed = submission && (receipt.is_err() || succeeded);
                // Register gallery invalidation before a caller can be dropped at a cache wait.
                // A successful/ambiguous Set already accounts for its own gallery hint.
                if repair.armed {
                    entries.retain(|entry| {
                        !matches!(entry.change, Some(p::update::Change::ProfilePhotosChanged(_)))
                    });
                }
                drop(repair);
                if let Some(proof) = proof {
                    let negatives = if submission {
                        caller.retain_profile_reply_withdrawals(owner, &mut entries)?
                    } else {
                        caller.check_owner_read(Some(owner))?;
                        entries.retain(Self::cancel_hints);
                        std::mem::take(&mut entries)
                    };
                    let missing_gallery = !submission
                        && succeeded
                        && generation.profile.get().is_some()
                        && !negatives.iter().any(|entry| matches!(
                            entry.change,
                            Some(p::update::Change::ProfilePhotosChanged(_)
                                | p::update::Change::ReconciliationRequired(_))
                        ));
                    if !negatives.is_empty() || missing_gallery {
                        let worker = caller.background_clone();
                        let original = proof.clone();
                        let keep = ownership.clone();
                        let barrier = worker.guard_message_withdrawals(&negatives);
                        // Transfer only negative work before any cache or store wait.
                        let delivery = tokio::spawn(async move {
                            let _keep = keep;
                            let original = if submission {
                                original
                            } else {
                                worker.retain_cancel_withdrawals(
                                    owner, original.1.incarnation(), &negatives, missing_gallery,
                                ).await?;
                                (owner, original.1.for_message_repair())
                            };
                            if negatives.is_empty() {
                                return Ok(());
                            }
                            worker.deliver_profile_reply_withdrawals(original, &negatives, barrier).await
                        });
                        #[cfg(test)]
                        let _ = tests::NEGATIVES_HANDED_OFF.try_with(|signal| signal.notify_one());
                        // The cutoff bounds only the join; the worker still owns the permit.
                        tokio::select! { biased;
                            _ = budget.expired() => return Err(Self::call_budget_elapsed()),
                            _ = token.cancelled() => return Err(cancelled()),
                            _ = generation.closed.cancelled() => return Err(crate::cache_read::closed()),
                            result = delivery => result.map_err(|_| crate::cache_read::closed())??,
                        }
                    }
                    if submission && receipt.is_ok() && !entries.is_empty() {
                        tokio::select! { biased;
                            _ = budget.expired() => return Err(Self::call_budget_elapsed()),
                            _ = token.cancelled() => return Err(cancelled()),
                            result = async {
                                check_cache().await?;
                                route_action_reply(caller, proof, entries, true).await
                            } => result?,
                        }
                    }
                } else {
                    caller.check_owner_read(Some(owner))?;
                }
                tokio::select! { biased;
                    _ = budget.expired() => return Err(Self::call_budget_elapsed()),
                    _ = token.cancelled() => return Err(cancelled()),
                    result = check_cache() => result?,
                }
                drop(ownership);
                receipt.map(|(response, _)| response)
            }))
            .await
    }
}

fn cancelled() -> TinkleError {
    SyntraError::Cancelled("profile photo reply cancelled".into()).into()
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::{enrollment::review_tests::fixture_store, session_review_tests::support, Storage};
    use std::time::Duration;
    use syntra_core::{
        proto::{frame, rpc_result::Outcome, Frame, RpcRequest, RpcResult},
        secure_channel::{self, Mode, Secret32},
    };
    use tinkle_sdk_schema::methods::{accountservice::GET_SESSIONS, connectionservice::KEEP_ALIVE};
    use tinkle_sdk_storage::preferences::Value;
    use tokio::{
        sync::{mpsc, oneshot, Notify, Semaphore},
        time::timeout,
    };

    const WAIT: Duration = Duration::from_secs(5);
    const OWNER: &str = "user:42";

    tokio::task_local! {
        pub(super) static NEGATIVES_HANDED_OFF: Arc<Notify>;
    }

    struct Keys;
    impl secure_channel::KeyStore for Keys {
        fn lookup(&self, _: &secure_channel::Context) -> Result<Secret32, secure_channel::Error> {
            Ok(Secret32::new([9; 32]))
        }
    }

    type Requests = mpsc::Receiver<(RpcRequest, oneshot::Sender<Vec<u8>>)>;

    async fn connected(db: Arc<Storage>) -> (Client, syntra_net::tcp::HostHandle, Requests) {
        connected_with_provider(db, true).await
    }

    async fn connected_with_provider(
        db: Arc<Storage>,
        protected: bool,
    ) -> (Client, syntra_net::tcp::HostHandle, Requests) {
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let mut enrollment = crate::Enrollment::new([9; 32], [8; 8], 1).unwrap();
        enrollment.active_user_id = Some(42);
        let client = Client::new_sqlite(
            support::config(listener.local_addr().unwrap()),
            crate::TrustSource::Returning {
                trust: support::trust(),
                enrollment,
            },
            db,
        );
        client.set_principal_user_id(42).await;
        let (store, status) = fixture_store(&client, 4_102_444_800).await;
        if protected {
            client.bind_enrollment_store(store.clone()).await.unwrap();
            client
                .retirement
                .bind(support::trust(), &status, store, false, false);
            client.arm_retirement_schedule().await;
        }
        let (tx, calls) = mpsc::channel(4);
        let server = async {
            let mut security = support::server_security();
            security.mode = Mode::Returning;
            security.store = Some(Arc::new(Keys));
            support::accept_with_security(
                listener.accept().await.unwrap().0,
                security,
                move |r, _| {
                    let tx = tx.clone();
                    let session_id = status.session_id.clone();
                    async move {
                        let bytes = match r.method.as_str() {
                            GET_SESSIONS => p::GetSessionsResponse {
                                sessions: vec![p::Session {
                                    id: session_id,
                                    current: true,
                                    ..Default::default()
                                }],
                            }
                            .encode_to_vec(),
                            KEEP_ALIVE => p::KeepAliveResponse {
                                sequence: p::KeepAliveRequest::decode(r.payload.as_slice())
                                    .unwrap()
                                    .sequence,
                            }
                            .encode_to_vec(),
                            SET_PROFILE_PHOTO | CANCEL_PROFILE_PHOTO_UPDATE
                            | tinkle_sdk_schema::methods::messagesservice::EDIT_CHAT_PHOTO
                            | tinkle_sdk_schema::methods::messagesservice::CANCEL_CHAT_PHOTO_UPDATE
                            | tinkle_sdk_schema::methods::messagesservice::GET_CHATS
                            | tinkle_sdk_schema::methods::channelsservice::EDIT_PHOTO
                            | tinkle_sdk_schema::methods::channelsservice::CANCEL_PHOTO_UPDATE
                            | tinkle_sdk_schema::methods::channelsservice::GET_CHANNELS => {
                                let (reply, wait) = oneshot::channel();
                                tx.send((r, reply)).await.unwrap();
                                wait.await.unwrap_or_default()
                            }
                            other => panic!("unexpected RPC {other}"),
                        };
                        Frame {
                            body: Some(frame::Body::Result(RpcResult {
                                outcome: Some(Outcome::Payload(bytes)),
                            })),
                            ..Default::default()
                        }
                    }
                },
            )
            .await
            .unwrap()
        };
        let (result, host) = tokio::join!(client.connect(), server);
        result.unwrap();
        let review = client.subscribe_session_state().await.unwrap();
        crate::session_review_tests::review(&review).await;
        review.stop();
        (client, host, calls)
    }

    fn request() -> p::SetProfilePhotoRequest {
        p::SetProfilePhotoRequest {
            request_id: "11111111-1111-4111-8111-111111111111".into(),
            expected_revision: 7,
            source: Some(p::ProfilePhotoSource {
                file_id: 9,
                metadata: Some(p::ImageMetadata {
                    width: 2,
                    height: 2,
                    format: 1,
                    validation: Some(p::MediaValidation {
                        profile: 1,
                        version: 1,
                    }),
                    ..Default::default()
                }),
                ..Default::default()
            }),
        }
    }

    fn succeeded(request: &p::SetProfilePhotoRequest) -> p::ProfilePhotoUpdate {
        p::ProfilePhotoUpdate {
            request_id: request.request_id.clone(),
            state: p::ProfilePhotoUpdateState::Succeeded as i32,
            revision: 1,
            gallery_revision: request.expected_revision,
            reference_withheld: Some(true),
            retain_until: Some(prost_types::Timestamp {
                seconds: 4_102_444_800,
                nanos: 0,
            }),
            ..Default::default()
        }
    }

    fn success(request: &p::SetProfilePhotoRequest, updates: Vec<p::Update>) -> Vec<u8> {
        p::SetProfilePhotoResponse {
            gallery_revision: request.expected_revision,
            photo_update: Some(succeeded(request)),
            updates,
            ..Default::default()
        }
        .encode_to_vec()
    }

    #[tokio::test]
    async fn direct_profile_photo_withdraws_gallery_on_hintless_success_or_ambiguity() {
        for outcome in ["success", "malformed", "drop", "disconnect", "pending"] {
            timeout(WAIT, async {
                let db = Arc::new(Storage::open_in_memory().unwrap());
                let (client, host, mut calls) = connected(db.clone()).await;
                let generation = client.session_generation().unwrap();
                let profile = generation.profile.get().unwrap();
                let scope = profile.account_digest();
                let gallery = crate::preferences::affected(
                    42,
                    &[p::Update {
                        change: Some(p::update::Change::ProfilePhotosChanged(
                            p::ProfilePhotosChanged { user_id: 42 },
                        )),
                    }],
                )
                .into_iter()
                .next()
                .unwrap();
                let before = db.preference_snapshot(OWNER, &scope).unwrap();
                db.commit_preferences(
                    &before,
                    "fixture",
                    &[Value {
                        slot: gallery,
                        payload: vec![8, 7], // Local gallery at revision 7, with no selection.
                        gallery_revision: Some(7),
                    }],
                )
                .unwrap();
                assert!(client
                    .account()
                    .local_owner_photo_gallery(42)
                    .await
                    .unwrap()
                    .is_some());
                let held_read = db.preference_snapshot(OWNER, &scope).unwrap();

                let request = request();
                let account = client.account();
                let mut set = Box::pin(account.set_profile_photo(request.clone()));
                let (seen, respond) = tokio::select! {
                    call = calls.recv() => call.unwrap(),
                    result = &mut set => panic!("Set completed before dispatch: {result:?}"),
                };
                assert_eq!(seen.payload, request.encode_to_vec());
                assert!(account
                    .local_owner_photo_gallery(42)
                    .await
                    .unwrap()
                    .is_none());
                let mut host = Some(host);
                match outcome {
                    "pending" => {
                        respond
                            .send(
                                p::SetProfilePhotoResponse {
                                    photo_update: Some(p::ProfilePhotoUpdate {
                                        request_id: request.request_id,
                                        state: 1,
                                        revision: 1,
                                        ..Default::default()
                                    }),
                                    ..Default::default()
                                }
                                .encode_to_vec(),
                            )
                            .unwrap();
                        assert!(set.await.is_ok());
                        assert!(account
                            .local_owner_photo_gallery(42)
                            .await
                            .unwrap()
                            .is_some());
                        db.check_preference_slot(&held_read, gallery).unwrap();
                        client.close().await;
                        host.unwrap().close().await;
                        return;
                    }
                    "success" => {
                        respond.send(success(&request, vec![])).unwrap();
                        assert!(set.await.unwrap().updates.is_empty());
                    }
                    "malformed" => {
                        respond.send(vec![]).unwrap();
                        assert!(matches!(set.await, Err(TinkleError::Codec(_))));
                    }
                    "disconnect" => {
                        host.take().unwrap().close().await;
                        assert!(set.await.is_err());
                        drop(respond);
                    }
                    _ => {
                        drop(set);
                        drop(respond);
                    }
                }
                profile.withdrawals.ready().await.unwrap();
                assert!(matches!(
                    db.commit_preferences(
                        &held_read,
                        "fixture",
                        &[Value {
                            slot: gallery,
                            payload: vec![8, 7],
                            gallery_revision: Some(7),
                        }],
                    ),
                    Err(tinkle_sdk_storage::StorageError::CacheScopeChanged)
                ));
                assert!(
                    account
                        .local_owner_photo_gallery(42)
                        .await
                        .unwrap()
                        .is_none(),
                    "{outcome}"
                );
                assert!(client.sending().jobs().await.unwrap().is_empty());
                assert!(calls.is_empty());
                client.close().await;
                if let Some(host) = host {
                    host.close().await;
                }
            })
            .await
            .unwrap();
        }
    }

    fn added(id: i64) -> p::Update {
        p::Update {
            change: Some(p::update::Change::MessageAdded(p::MessageAdded {
                message: Some(p::Message {
                    target: Some(room()),
                    message_id: id,
                    from_id: 3,
                    message: "sibling".into(),
                    body_revision: Some(1),
                    accept_seq: Some(id),
                    ..Default::default()
                }),
            })),
        }
    }

    fn room() -> p::Target {
        p::Target {
            kind: Some(p::target::Kind::ChatId(7)),
        }
    }

    fn mixed_updates() -> Vec<p::Update> {
        vec![
            added(52),
            p::Update {
                change: Some(p::update::Change::MessagesRemoved(p::MessagesRemoved {
                    target: Some(room()),
                    removals: vec![p::MessageRemoval {
                        message_id: 51,
                        scope: 1,
                        message_revision: None,
                    }],
                })),
            },
        ]
    }

    fn cancel_request() -> p::CancelProfilePhotoUpdateRequest {
        p::CancelProfilePhotoUpdateRequest {
            request_id: request().request_id,
        }
    }

    fn cancel_rereads(valid: bool) -> Vec<p::Update> {
        use p::update::Change;
        vec![
            added(52),
            p::Update {
                change: Some(Change::MessagePinsChanged(p::MessagePinsChanged {
                    target: Some(room()),
                    thread_root_id: None,
                    message_ids: if valid { vec![51] } else { vec![51, 51] },
                })),
            },
            p::Update {
                change: Some(Change::ProfilePhotoUpdateChanged(
                    p::ProfilePhotoUpdateChanged {
                        request_id: cancel_request().request_id,
                        revision: u64::from(valid),
                    },
                )),
            },
        ]
    }

    #[tokio::test]
    async fn profile_cancel_raw_and_generic_share_selector_and_receipt_checks() {
        timeout(WAIT, async {
            let db = Arc::new(Storage::open_in_memory().unwrap());
            let (client, host, mut calls) = connected(db.clone()).await;
            let method = CANCEL_PROFILE_PHOTO_UPDATE;
            let selector = cancel_request();
            let bytes = selector.encode_to_vec();
            for invalid in [bytes.repeat(2), vec![], vec![0x0a, 1, b'x']] {
                assert!(matches!(
                    client.call_raw(method, invalid, 3000).await,
                    Err(TinkleError::Codec(_))
                ));
            }
            assert!(calls.is_empty());
            for generic in [false, true] {
                for case in ["wrong", "pending", "duplicate", "success"] {
                    let mut status = succeeded(&request());
                    if case == "wrong" {
                        status.request_id = "22222222-2222-4222-8222-222222222222".into();
                    } else if case == "pending" {
                        status = p::ProfilePhotoUpdate {
                            request_id: selector.request_id.clone(),
                            state: 1,
                            revision: 1,
                            ..Default::default()
                        };
                    }
                    let wire = p::CancelProfilePhotoUpdateResponse {
                        photo_update: Some(status.clone()),
                        updates: cancel_rereads(true),
                    }
                    .encode_to_vec();
                    let mgr = client.live_mgr().await.unwrap();
                    let before = mgr.action_hint_revision();
                    let (result, ()) = tokio::join!(
                        async {
                            if generic {
                                client.messages().call(method, &selector, 3000).await
                            } else {
                                client.call_raw(method, bytes.clone(), 3000).await.map(|v| {
                                    p::CancelProfilePhotoUpdateResponse::decode(v.as_slice())
                                        .unwrap()
                                })
                            }
                        },
                        async {
                            let (rpc, reply) = calls.recv().await.unwrap();
                            assert_eq!(rpc.method, method);
                            assert_eq!(rpc.payload, bytes);
                            reply
                                .send(wire.repeat(if case == "duplicate" { 2 } else { 1 }))
                                .unwrap();
                        }
                    );
                    if case == "success" {
                        let receipt = result.unwrap();
                        assert_eq!(receipt.photo_update, Some(status));
                        assert!(receipt.updates.is_empty());
                    } else {
                        assert!(matches!(result, Err(TinkleError::Codec(_))));
                    }
                    assert_eq!(mgr.action_hint_revision(), before + 1);
                    assert!(db
                        .cached_message_ids(OWNER, "target:room:7")
                        .unwrap()
                        .is_empty());
                }
            }
            assert!(calls.is_empty());
            client.close().await;
            host.close().await;
        })
        .await
        .unwrap();
    }

    #[tokio::test]
    async fn direct_profile_cancel_keeps_independent_rereads_not_bodies() {
        for (valid, duplicate) in [(false, false), (true, false), (true, true)] {
            timeout(WAIT, async {
                let db = Arc::new(Storage::open_in_memory().unwrap());
                let (client, host, mut calls) = connected(db.clone()).await;
                let deployment = client.recipient_deployment().await.unwrap();
                let manager = client.live_mgr().await.unwrap();
                let before = manager.action_hint_revision();
                let generation = client.session_generation().unwrap();
                let profile = generation.profile.get().unwrap();
                let revision = profile.revision();
                assert!(!db.message_repairs_pending(OWNER, &deployment).unwrap());
                let mut updates = cancel_rereads(valid);
                updates.push(p::Update {
                    change: Some(p::update::Change::UserChanged(p::UserChanged {
                        user_id: 42,
                    })),
                });
                let wire = p::CancelProfilePhotoUpdateResponse {
                    photo_update: Some(succeeded(&request())),
                    updates,
                }
                .encode_to_vec();
                let account = client.account();
                let (result, ()) = tokio::join!(
                    account.cancel_profile_photo_update(cancel_request(), None),
                    async {
                        let (rpc, respond) = calls.recv().await.unwrap();
                        assert_eq!(rpc.method, CANCEL_PROFILE_PHOTO_UPDATE);
                        respond
                            .send(wire.repeat(if duplicate { 2 } else { 1 }))
                            .unwrap();
                    }
                );
                if duplicate {
                    assert!(matches!(result, Err(TinkleError::Codec(_))));
                } else {
                    assert!(result.unwrap().updates.is_empty());
                }
                assert_eq!(
                    db.message_repairs_pending(OWNER, &deployment).unwrap(),
                    valid
                );
                assert_eq!(manager.action_hint_revision(), before + u64::from(valid));
                assert_eq!(profile.revision(), revision + 1);
                assert!(db
                    .cached_message_ids(OWNER, "target:room:7")
                    .unwrap()
                    .is_empty());
                assert!(db.load_journal(OWNER, "target:room:7").unwrap().is_none());
                assert!(client.sending().jobs().await.unwrap().is_empty());
                assert!(calls.is_empty());
                client.close().await;
                host.close().await;
            })
            .await
            .unwrap();
        }
    }

    #[tokio::test]
    async fn direct_profile_cancel_fences_owner_hints_after_delayed_wipe() {
        use p::update::Change;
        use tinkle_sdk_storage::self_profile::ProfileRow;

        for change in [
            Change::UserChanged(p::UserChanged { user_id: 42 }),
            Change::ReconciliationRequired(p::ReconciliationRequired {}),
        ] {
            timeout(WAIT, async {
                let dir = tempfile::tempdir().unwrap();
                let path = dir.path().join("cache.db");
                let db = Arc::new(Storage::open(path.to_str().unwrap()).unwrap());
                let (client, host, mut calls) = connected(db.clone()).await;
                let generation = client.session_generation().unwrap();
                let profile = generation.profile.get().unwrap();
                let manager = client.live_mgr().await.unwrap();
                let action = manager.action_hint_revision();
                let deployment = client.recipient_deployment().await.unwrap();
                let (namespace, enrollment): (String, String) = rusqlite::Connection::open(&path)
                    .unwrap()
                    .query_row(
                        "SELECT deployment,enrollment FROM account_runtime_v1 WHERE principal=?",
                        [OWNER],
                        |r| Ok((r.get(0)?, r.get(1)?)),
                    )
                    .unwrap();
                let slot = || db.profile_slot(OWNER, &namespace, &enrollment).unwrap();
                let revision = profile.revision();
                let demand = generation.account_updates.revision();
                let handed_off = Arc::new(Notify::new());
                let account = client.account();
                let mut attempt = Box::pin(NEGATIVES_HANDED_OFF.scope(
                    handed_off.clone(),
                    account.cancel_profile_photo_update(cancel_request(), None),
                ));
                let (_, respond) = tokio::select! {
                    call = calls.recv() => call.unwrap(),
                    result = &mut attempt => panic!("Cancel completed before dispatch: {result:?}"),
                };
                let checkpoint = client.checkpoint_save.lock().await;
                let mut updates = cancel_rereads(true);
                updates.push(p::Update {
                    change: Some(change),
                });
                let response = p::CancelProfilePhotoUpdateResponse {
                    photo_update: Some(succeeded(&request())),
                    updates,
                };
                respond.send(response.encode_to_vec()).unwrap();
                tokio::select! {
                    _ = handed_off.notified() => (),
                    result = &mut attempt => panic!("Cancel completed before handoff: {result:?}"),
                }
                // Recreate the same enrollment's row while the original worker is queued.
                db.clear_principal(OWNER).unwrap();
                db.commit_profile(
                    slot(),
                    Some(ProfileRow {
                        phone: "+1234567890".into(),
                        display_name: "replacement".into(),
                        username: None,
                        about: None,
                    }),
                )
                .unwrap();
                let replacement = slot();
                drop(checkpoint);
                assert!(attempt.await.is_err());
                profile.negative_ready().await.unwrap();
                profile.withdrawals.ready().await.unwrap();
                let current = slot();
                assert_eq!(current.revision, replacement.revision);
                assert_eq!(current.row.unwrap().display_name, "replacement");
                assert_eq!(profile.revision(), revision);
                assert_eq!(generation.account_updates.revision(), demand);
                assert_eq!(manager.action_hint_revision(), action);
                assert!(!db.message_repairs_pending(OWNER, &deployment).unwrap());
                assert!(calls.is_empty());
                client.close().await;
                host.close().await;
            })
            .await
            .unwrap();
        }
    }

    fn seed_gallery(db: &Storage, key: &str) -> tinkle_sdk_storage::preferences::Snapshot {
        let snapshot = db.preference_snapshot(OWNER, key).unwrap();
        db.commit_preferences(
            &snapshot,
            "fixture",
            &[Value {
                slot: 11,
                payload: vec![8, 7],
                gallery_revision: Some(7),
            }],
        )
        .unwrap();
        db.preference_snapshot(OWNER, key).unwrap()
    }

    #[tokio::test]
    async fn direct_profile_cancel_repairs_only_a_bound_success_or_independent_hint() {
        timeout(WAIT, async {
            let db = Arc::new(Storage::open_in_memory().unwrap());
            let (client, host, mut calls) = connected(db.clone()).await;
            let generation = client.session_generation().unwrap();
            let profile = generation.profile.get().unwrap();
            let key = profile.account_digest();
            let account = client.account();
            let selector = cancel_request();
            let success = succeeded(&request());
            let mut wrong = success.clone();
            wrong.request_id = "22222222-2222-4222-8222-222222222222".into();
            let pending = p::ProfilePhotoUpdate {
                request_id: selector.request_id.clone(),
                state: p::ProfilePhotoUpdateState::Pending as i32,
                revision: 1,
                ..Default::default()
            };
            let processing = p::ProfilePhotoUpdate {
                state: p::ProfilePhotoUpdateState::Processing as i32,
                ..pending.clone()
            };
            let hint = |user_id| p::Update {
                change: Some(p::update::Change::ProfilePhotosChanged(
                    p::ProfilePhotosChanged { user_id },
                )),
            };
            for (status, updates, valid, repairs) in [
                (processing, vec![hint(43)], true, false),
                (pending, vec![], false, false),
                (wrong.clone(), vec![added(52)], false, false),
                (wrong, vec![hint(42), added(52)], false, true),
                (success.clone(), vec![], true, true),
                (success, vec![hint(42), added(52)], true, true),
            ] {
                let held = seed_gallery(&db, &key);
                let before = generation.account_updates.revision();
                let response = p::CancelProfilePhotoUpdateResponse {
                    photo_update: Some(status.clone()),
                    updates,
                };
                let (result, ()) = tokio::join!(
                    account.cancel_profile_photo_update(selector.clone(), None),
                    async {
                        let (rpc, respond) = calls.recv().await.unwrap();
                        assert_eq!(rpc.method, CANCEL_PROFILE_PHOTO_UPDATE);
                        assert_eq!(rpc.payload, selector.encode_to_vec());
                        respond.send(response.encode_to_vec()).unwrap();
                    }
                );
                if valid {
                    let receipt = result.unwrap();
                    assert_eq!(receipt.photo_update, Some(status));
                    assert!(receipt.updates.is_empty());
                } else {
                    assert!(matches!(result, Err(TinkleError::Codec(_))));
                }
                profile.withdrawals.ready().await.unwrap();
                assert_eq!(
                    generation.account_updates.revision()[1],
                    before[1] + u64::from(repairs)
                );
                let local = account.local_owner_photo_gallery(42).await.unwrap();
                assert_eq!(local.is_none(), repairs);
                assert_eq!(db.check_preference_slot(&held, 11).is_err(), repairs);
                assert!(db
                    .cached_message_ids(OWNER, "target:room:7")
                    .unwrap()
                    .is_empty());
            }
            assert!(client.sending().jobs().await.unwrap().is_empty());
            assert!(calls.is_empty());
            client.close().await;
            host.close().await;
        })
        .await
        .unwrap();
    }

    #[tokio::test]
    async fn direct_profile_cancel_hintless_success_withdraws_after_socket_close() {
        let slots = Arc::new(Semaphore::new(1));
        timeout(WAIT, async {
            let db = Arc::new(Storage::open_in_memory().unwrap());
            let (mut client, host, mut calls) = connected(db.clone()).await;
            client.photo_deliveries = slots.clone();
            let generation = client.session_generation().unwrap();
            let profile = generation.profile.get().unwrap();
            let key = profile.account_digest();
            let held = seed_gallery(&db, &key);
            let handed_off = Arc::new(Notify::new());
            let account = client.account();
            let mut attempt = Box::pin(NEGATIVES_HANDED_OFF.scope(
                handed_off.clone(),
                account.cancel_profile_photo_update(cancel_request(), None),
            ));
            let (rpc, respond) = tokio::select! {
                call = calls.recv() => call.unwrap(),
                result = &mut attempt => panic!("Cancel completed before dispatch: {result:?}"),
            };
            assert_eq!(rpc.method, CANCEL_PROFILE_PHOTO_UPDATE);
            let checkpoint = client.checkpoint_save.lock().await;
            let success = p::CancelProfilePhotoUpdateResponse {
                photo_update: Some(succeeded(&request())),
                updates: vec![],
            };
            respond.send(success.encode_to_vec()).unwrap();
            tokio::select! {
                _ = handed_off.notified() => (),
                result = &mut attempt => panic!("Cancel completed before handoff: {result:?}"),
            }
            host.close().await;
            generation.closed.cancelled().await;
            assert!(attempt.await.is_err());
            assert!(slots.try_acquire().is_err());
            db.check_preference_slot(&held, 11).unwrap();
            drop(checkpoint);
            drop(slots.acquire().await.unwrap());
            profile.withdrawals.ready().await.unwrap();

            // Inspect storage directly: a closed socket alone can deny a public read.
            let after = db.preference_snapshot(OWNER, &key).unwrap();
            assert!(after.entry(11).unwrap().payload().is_none());
            assert!(matches!(
                db.check_preference_slot(&held, 11),
                Err(tinkle_sdk_storage::StorageError::CacheScopeChanged)
            ));
            db.check_preference_slot(&held, 10).unwrap();
            assert!(calls.is_empty());
            client.close().await;
        })
        .await
        .unwrap();
    }

    #[tokio::test]
    async fn direct_profile_cancel_fences_held_success_after_cache_wipe() {
        timeout(WAIT, async {
            let db = Arc::new(Storage::open_in_memory().unwrap());
            let (client, host, mut calls) = connected(db.clone()).await;
            let generation = client.session_generation().unwrap();
            let before = generation.account_updates.revision();
            let account = client.account();
            let success = p::CancelProfilePhotoUpdateResponse {
                photo_update: Some(succeeded(&request())),
                updates: vec![],
            };
            let (result, ()) = tokio::join!(
                account.cancel_profile_photo_update(cancel_request(), None),
                async {
                    let (_, respond) = calls.recv().await.unwrap();
                    db.clear_principal(OWNER).unwrap();
                    respond.send(success.encode_to_vec()).unwrap();
                }
            );
            assert!(result.is_err());
            assert_eq!(generation.account_updates.revision(), before);
            assert!(calls.is_empty());
            client.close().await;
            host.close().await;
        })
        .await
        .unwrap();
    }

    #[tokio::test]
    async fn direct_profile_cancel_requires_active_returning_owner_before_dispatch() {
        timeout(WAIT, async {
            let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
            let client = Client::new(
                support::config(listener.local_addr().unwrap()),
                support::source(),
                crate::InMemoryCursorStore::new(),
            );
            client.set_principal_user_id(42).await;
            let server = async {
                support::accept(listener.accept().await.unwrap().0, |_, _| async {
                    panic!("unexpected Bootstrap RPC")
                })
                .await
                .unwrap()
            };
            let (result, host) = tokio::join!(client.connect(), server);
            result.unwrap();
            assert!(matches!(
                client
                    .account()
                    .cancel_profile_photo_update(cancel_request(), None)
                    .await,
                Err(TinkleError::NotConnected(_))
            ));
            client.close().await;
            host.close().await;

            let (client, host, calls) =
                connected(Arc::new(Storage::open_in_memory().unwrap())).await;
            // A live socket and a cache principal alone do not prove the same owner.
            *client.principal.write().await = "user:43".into();
            assert!(matches!(
                client
                    .account()
                    .cancel_profile_photo_update(cancel_request(), None)
                    .await,
                Err(TinkleError::Configuration(_))
            ));
            *client.principal.write().await = OWNER.into();
            client
                .session_state
                .denial(client.session_generation().unwrap());
            assert!(client
                .account()
                .cancel_profile_photo_update(cancel_request(), None)
                .await
                .is_err());
            assert!(calls.is_empty());
            client.close().await;
            host.close().await;
        })
        .await
        .unwrap();
    }

    #[tokio::test]
    async fn direct_profile_cancel_deadline_keeps_only_admitted_withdrawals() {
        let slots = Arc::new(Semaphore::new(1));
        let budget = Duration::from_secs(4);
        for (duplicate, cancel) in [(false, false), (true, false), (true, true)] {
            timeout(WAIT + budget, async {
                let db = Arc::new(Storage::open_in_memory().unwrap());
                let (mut client, host, mut calls) = connected(db.clone()).await;
                client.config.connection.max_rpc_timeout = budget;
                client.photo_deliveries = slots.clone();
                let generation = client.session_generation().unwrap();
                let profile = generation.profile.get().unwrap();
                let held = seed_gallery(&db, &profile.account_digest());
                let caller = client.for_session_generation(generation.clone());
                caller
                    .apply_message_updates(
                        caller.message_update_scope().await.unwrap(),
                        &[added(51)],
                        &caller.live_mgr().await.unwrap(),
                    )
                    .await;
                let visible = || db.cached_message_ids(OWNER, "target:room:7").unwrap();
                assert_eq!(visible(), vec![51]);
                let token = CancelToken::new();
                let handed_off = Arc::new(Notify::new());
                let account = client.account();
                let mut attempt = Box::pin(NEGATIVES_HANDED_OFF.scope(
                    handed_off.clone(),
                    account.cancel_profile_photo_update(cancel_request(), Some(token.clone())),
                ));
                let (rpc, respond) = tokio::select! {
                    call = calls.recv() => call.unwrap(),
                    result = &mut attempt => panic!("Cancel completed before dispatch: {result:?}"),
                };
                assert_eq!(rpc.method, CANCEL_PROFILE_PHOTO_UPDATE);
                // Spend half before handoff; a renewed worker budget would outlive the probe.
                tokio::time::pause();
                tokio::time::advance(budget / 2).await;
                tokio::time::resume();
                let checkpoint = client.checkpoint_save.lock().await;
                let mut updates = mixed_updates();
                let manager = client.live_mgr().await.unwrap();
                let action = manager.action_hint_revision();
                updates.extend(cancel_rereads(true));
                if duplicate {
                    updates.push(p::Update {
                        change: Some(p::update::Change::ProfilePhotosChanged(
                            p::ProfilePhotosChanged { user_id: 42 },
                        )),
                    });
                }
                let wire = p::CancelProfilePhotoUpdateResponse {
                    photo_update: Some(succeeded(&request())),
                    updates,
                }
                .encode_to_vec();
                respond
                    .send(wire.repeat(if duplicate { 2 } else { 1 }))
                    .unwrap();
                tokio::select! {
                    _ = handed_off.notified() => (),
                    result = &mut attempt => panic!("Cancel completed before handoff: {result:?}"),
                }
                let expected = if cancel {
                    token.cancel();
                    crate::ErrorCode::Cancelled
                } else {
                    tokio::time::pause();
                    tokio::time::advance(budget / 2).await;
                    tokio::time::resume();
                    crate::ErrorCode::DeadlineExceeded
                };
                let result = timeout(budget / 4, attempt).await.unwrap();
                assert_eq!(result.unwrap_err().code(), expected);
                assert!(slots.try_acquire().is_err());
                assert_eq!(visible(), vec![51]);
                drop(checkpoint);
                drop(slots.acquire().await.unwrap());
                profile.withdrawals.ready().await.unwrap();
                assert!(visible().is_empty());
                assert_eq!(manager.action_hint_revision(), action + 1);
                let local = account.local_owner_photo_gallery(42).await.unwrap();
                assert!(local.is_none());
                assert!(db.check_preference_slot(&held, 11).is_err());
                assert!(calls.is_empty());
                client.close().await;
                host.close().await;
            })
            .await
            .unwrap();
        }
    }

    #[tokio::test]
    async fn profile_withdrawals_survive_socket_close_and_blocked_queues() {
        let slots = Arc::new(Semaphore::new(1));
        for cancel in [false, true] {
            for (failure, disconnect, protected) in [
                (false, true, true),
                (true, false, true),
                (true, true, true),
                (true, true, false),
            ] {
                timeout(WAIT, async {
                    let dir = tempfile::tempdir().unwrap();
                    let path = dir.path().join("cache");
                    let db = Arc::new(Storage::open(path.to_str().unwrap()).unwrap());
                    let (mut client, host, mut calls) =
                        connected_with_provider(db.clone(), protected).await;
                    client.photo_deliveries = slots.clone();
                    let generation = client.session_generation().unwrap();
                    assert_eq!(generation.profile.get().is_some(), protected);
                    let caller = client.for_session_generation(generation.clone());
                    let deployment = caller.recipient_deployment().await.unwrap();
                    caller
                        .apply_message_updates(
                            caller.message_update_scope().await.unwrap(),
                            &[added(51)],
                            &caller.live_mgr().await.unwrap(),
                        )
                        .await;
                    let visible = || db.cached_message_ids(OWNER, "target:room:7").unwrap();
                    assert_eq!(visible(), [51]);
                    if failure {
                        rusqlite::Connection::open(&path)
                            .unwrap()
                            .execute_batch(
                                "CREATE TRIGGER block_primary BEFORE INSERT ON message_repairs_v1
                             BEGIN SELECT RAISE(ABORT,'blocked'); END;
                             CREATE TRIGGER block_retry BEFORE INSERT ON message_retry_v1
                             BEGIN SELECT RAISE(ABORT,'blocked'); END;",
                            )
                            .unwrap();
                    }
                    let handed_off = Arc::new(Notify::new());
                    let account = client.account();
                    let mut attempt =
                        Box::pin(NEGATIVES_HANDED_OFF.scope(handed_off.clone(), async {
                            if cancel {
                                account
                                    .cancel_profile_photo_update(cancel_request(), None)
                                    .await
                                    .map(drop)
                            } else {
                                account.set_profile_photo(request()).await.map(drop)
                            }
                        }));
                    let (_, respond) = tokio::select! {
                        call = calls.recv() => call.unwrap(),
                        result = &mut attempt => panic!("early reply: {result:?}"),
                    };
                    let checkpoint = client.checkpoint_save.lock().await;
                    // A missing receipt cannot authorize the addition or veto the removal.
                    let mut updates = mixed_updates();
                    if failure && disconnect {
                        updates.push(p::Update {
                            change: Some(p::update::Change::ConversationAccessChanged(
                                p::ConversationAccessChanged {
                                    target: Some(room()),
                                },
                            )),
                        });
                    }
                    respond
                        .send(if cancel {
                            p::CancelProfilePhotoUpdateResponse {
                                updates,
                                ..Default::default()
                            }
                            .encode_to_vec()
                        } else {
                            p::SetProfilePhotoResponse {
                                updates,
                                ..Default::default()
                            }
                            .encode_to_vec()
                        })
                        .unwrap();
                    tokio::select! {
                        _ = handed_off.notified() => (),
                        result = &mut attempt => panic!("missing handoff: {result:?}"),
                    }
                    drop(attempt);
                    if disconnect {
                        host.close().await;
                        generation.closed.cancelled().await;
                    } else {
                        drop(checkpoint);
                        drop(slots.acquire().await.unwrap());
                        host.close().await;
                        assert!(visible().is_empty());
                        client.close().await;
                        return;
                    }
                    assert!(slots.try_acquire().is_err());
                    drop(checkpoint);
                    drop(slots.acquire().await.unwrap());
                    assert!(visible().is_empty(), "cancel={cancel}, failure={failure}");
                    assert!(db.message_repairs_pending(OWNER, &deployment).unwrap());
                    assert!(calls.is_empty());
                    client.close().await;
                    drop((caller, generation, client, db));
                    let reopened = Storage::open(path.to_str().unwrap()).unwrap();
                    assert!(reopened
                        .cached_message_ids(OWNER, "target:room:7")
                        .unwrap()
                        .is_empty());
                    assert!(reopened
                        .message_repairs_pending(OWNER, &deployment)
                        .unwrap());
                })
                .await
                .unwrap();
            }
        }
    }

    #[tokio::test]
    async fn dropping_direct_profile_photo_after_handoff_keeps_only_withdrawals() {
        interrupt_after_handoff(None).await;
    }

    #[tokio::test]
    async fn direct_profile_photo_deadline_leaves_withdrawal_worker_holding_permit() {
        let slots = Arc::new(Semaphore::new(1));
        interrupt_after_handoff(Some(&slots)).await;
    }

    async fn interrupt_after_handoff(slots: Option<&Arc<Semaphore>>) {
        timeout(WAIT, async {
            let db = Arc::new(Storage::open_in_memory().unwrap());
            let (mut client, host, mut calls) = connected(db.clone()).await;
            if let Some(slots) = slots {
                client.photo_deliveries = slots.clone();
            }
            let caller = client.for_session_generation(client.session_generation().unwrap());
            caller
                .apply_message_updates(
                    caller.message_update_scope().await.unwrap(),
                    &[added(51)],
                    &caller.live_mgr().await.unwrap(),
                )
                .await;
            let visible = |id| {
                db.cached_message_ids(OWNER, "target:room:7")
                    .unwrap()
                    .contains(&id)
            };
            assert!(visible(51));
            let request = request();
            let token = CancelToken::new();
            let timeout_ms = if slots.is_some() { 2_000 } else { 30_000 };
            let handed_off = Arc::new(Notify::new());
            let mut set = Box::pin(NEGATIVES_HANDED_OFF.scope(
                handed_off.clone(),
                client.call_set_profile_photo(request.encode_to_vec(), timeout_ms, &token),
            ));
            let (_, respond) = tokio::select! {
                call = calls.recv() => call.unwrap(),
                result = &mut set => panic!("Set completed before dispatch: {result:?}"),
            };
            let checkpoint = client.checkpoint_save.lock().await;
            respond.send(success(&request, mixed_updates())).unwrap();
            tokio::select! {
                _ = handed_off.notified() => (),
                result = &mut set => panic!("Set completed before handoff: {result:?}"),
            }
            assert!(visible(51) && !visible(52));
            if slots.is_some() {
                assert_eq!(
                    set.as_mut().await.unwrap_err().code(),
                    crate::ErrorCode::DeadlineExceeded
                );
            }
            drop(set);
            if let Some(slots) = slots {
                assert!(slots.try_acquire().is_err());
            }
            drop(checkpoint);
            if let Some(slots) = slots {
                // Acquiring the lone slot proves the detached worker has finished.
                drop(slots.acquire().await.unwrap());
                assert!(!visible(51));
            } else {
                while visible(51) {
                    tokio::time::sleep(Duration::from_millis(10)).await;
                }
            }
            assert!(!visible(52));
            assert!(calls.is_empty());
            client.close().await;
            host.close().await;
        })
        .await
        .unwrap();
    }

    mod retained {
        include!("profile_command/retained.rs");
    }

    mod room_reply {
        include!("profile_command/room_reply_tests.rs");
    }
}
