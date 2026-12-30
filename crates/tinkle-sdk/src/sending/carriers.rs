//! Separate live withdrawals from receipt evidence before either outbox decoder runs.
use super::*;
use crate::service_catalog::mutation_response;
use p::update::Change;
use tinkle_sdk_schema::methods::messagesservice as rpc;

static DELIVERIES: tokio::sync::Semaphore = tokio::sync::Semaphore::const_new(8);

pub(super) struct Ingress {
    pub users: Option<UserIngress>,
    pub owner: i64,
    caller: Client,
    pub(super) proof: tinkle_sdk_storage::DialogCacheFence,
    pub(super) room_budget: Option<syntra_runtime::elapsed::ElapsedDeadline>,
    pub(super) repair_rooms: bool,
    permit: Arc<tokio::sync::SemaphorePermit<'static>>,
    producer: Arc<Option<crate::client::self_profile::AccountProducer>>,
}

impl Ingress {
    pub async fn capture(
        caller: &Client,
        users: Option<UserIngress>,
    ) -> Result<Option<Self>, TinkleError> {
        let Some(g) = caller
            .bound_transfer_generation()
            .filter(|g| g.returning && caller.sqlite_storage().is_some())
        else {
            return Ok(None);
        };
        let permit = DELIVERIES
            .try_acquire()
            .map_err(|_| TinkleError::Sync("send delivery busy".into()))?;
        let producer = caller.account_producer()?;
        let owner = caller
            .principal()
            .await
            .strip_prefix("user:")
            .and_then(|id| id.parse().ok())
            .ok_or_else(crate::cache_read::closed)?;
        caller.check_read_owner(owner)?;
        let (_, proof) = caller
            .capture_profile_reply_scope(owner)
            .await?
            .filter(|(id, _)| *id == owner)
            .ok_or_else(crate::cache_read::closed)?;
        if g.account_incarnation
            .get()
            .is_some_and(|&n| n != proof.incarnation())
        {
            return Err(crate::cache_read::closed());
        }
        Ok(Some(Self {
            users,
            owner,
            caller: caller.background_clone(),
            proof,
            room_budget: None,
            repair_rooms: false,
            permit: Arc::new(permit),
            producer: Arc::new(producer),
        }))
    }

    /// Bind target validity and generation to the predispatch withdrawal proof.
    pub(super) async fn capture_target(
        &self,
        target: p::Target,
    ) -> Result<tinkle_sdk_storage::MessageCacheFence, TinkleError> {
        let db = self
            .caller
            .sqlite_storage()
            .ok_or_else(crate::cache_read::closed)?;
        let principal = format!("user:{}", self.owner);
        let key = crate::client::target_key_of(&target)?;
        let cache = self.proof.incarnation();
        crate::cache_read::read_db(move || {
            let fence = db.capture_message_scope(&principal, &key)?;
            if fence.incarnation() != cache {
                return Err(tinkle_sdk_storage::StorageError::CacheScopeChanged);
            }
            Ok(fence)
        })
        .await
    }

    /// An uncached channel may be selected directly. Never route a channel
    /// command or its fallback read through contradictory cached group data.
    pub(super) async fn check_channel(
        &self,
        id: i64,
        kind: Option<i32>,
    ) -> Result<(), TinkleError> {
        let db = self
            .caller
            .sqlite_storage()
            .ok_or_else(crate::cache_read::closed)?;
        let principal = format!("user:{}", self.owner);
        let cache = self.proof.incarnation();
        crate::cache_read::read_db(move || {
            if db.get_chat(&principal, id)?.is_some_and(|row| {
                crate::chats::is_channel(&row) != Some(true)
                    || kind.is_some_and(|expected| {
                        !p::Chat::decode(&*row.proto).is_ok_and(|c| c.chat_type == expected)
                    })
            }) || db.cache_principal_incarnation(&principal)? != cache
            {
                return Err(tinkle_sdk_storage::StorageError::CacheScopeChanged);
            }
            Ok(())
        })
        .await
    }

    /// Body-free receipts still require the original account, not current body access.
    pub(super) async fn check_target(
        &self,
        fence: &tinkle_sdk_storage::MessageCacheFence,
        bodies: &[(i64, i64, Option<i64>)],
    ) -> Result<(), TinkleError> {
        let db = self
            .caller
            .sqlite_storage()
            .ok_or_else(crate::cache_read::closed)?;
        let principal = format!("user:{}", self.owner);
        let fence = fence.clone();
        let origin = self.proof.clone();
        let bodies = bodies.to_vec();
        crate::cache_read::read_db(move || {
            if !bodies.is_empty() {
                db.check_send_page(&fence, &origin, &bodies)
            } else if db.cache_principal_incarnation(&principal)? != fence.incarnation() {
                Err(tinkle_sdk_storage::StorageError::CacheScopeChanged)
            } else {
                Ok(())
            }
        })
        .await
    }

    pub(super) fn withdraw(
        &self,
        entries: &mut Vec<p::Update>,
    ) -> Result<Option<Withdrawal>, TinkleError> {
        if entries.is_empty() {
            return Ok(None);
        }
        // Scheduled cancellation authorizes room withdrawals, not photo reads.
        let rooms = self.room_budget.as_ref().and_then(|budget| {
            let mut rooms = crate::response_updates::photo_rooms(entries)?;
            if !self.repair_rooms {
                rooms.reads.clear();
            }
            (!rooms.removed.is_empty() || !rooms.reads.is_empty()).then(|| (rooms, budget.clone()))
        });
        let negatives = self
            .caller
            .retain_profile_reply_withdrawals(self.owner, entries)?;
        if negatives.is_empty() {
            return Ok(None);
        }
        let proof = (self.owner, self.proof.clone());
        let caller = self.caller.background_clone();
        let keep = (self.permit.clone(), self.producer.clone());
        let barrier = caller.guard_room_withdrawals(&negatives, rooms.as_ref().map(|(r, _)| r));
        let worker = tokio::spawn(async move {
            let _keep = keep;
            if let Some((rooms, budget)) = rooms {
                return caller
                    .deliver_photo_room_reply(proof, &negatives, barrier, rooms, &budget)
                    .await;
            }
            caller
                .deliver_profile_reply_withdrawals(proof, &negatives, barrier)
                .await
        });
        Ok(Some(worker))
    }
}

type Withdrawal = tokio::task::JoinHandle<Result<(), TinkleError>>;

pub(super) struct Reply {
    pub bytes: Vec<u8>,
    withdrawals: Vec<p::Update>,
    worker: std::sync::Mutex<Option<Withdrawal>>,
}

// The existing action decoder sees only the checked receipt, never the live siblings.
impl std::ops::Deref for Reply {
    type Target = [u8];
    fn deref(&self) -> &[u8] {
        &self.bytes
    }
}

impl Reply {
    pub async fn withdraw(&self, budget: &syntra_runtime::elapsed::ElapsedDeadline) -> bool {
        let worker = self.worker.lock().unwrap_or_else(|e| e.into_inner()).take();
        let Some(worker) = worker else { return true };
        tokio::select! {
            result = worker => matches!(result, Ok(Ok(()))),
            _ = budget.expired() => false,
        }
    }

    pub fn revoked(&self, body: &p::Message) -> bool {
        receipt::revoked(body, &self.withdrawals)
    }

    pub fn disclosed(&self, method: &str, request: &[u8], owner: i64) -> bool {
        let (request, messages) = match method {
            rpc::SEND_MEDIA => {
                let (Ok(req), Ok(r)) = (
                    p::SendMediaRequest::decode(request),
                    p::SendMediaResponse::decode(&*self.bytes),
                ) else {
                    return false;
                };
                if r.send_status.is_none() {
                    return true;
                }
                (OutgoingRequest::Media(req), r.message.into_iter().collect())
            }
            rpc::SEND_ALBUM => {
                let (Ok(req), Ok(r)) = (
                    p::SendAlbumRequest::decode(request),
                    p::SendAlbumResponse::decode(&*self.bytes),
                ) else {
                    return false;
                };
                if r.send_status.is_none() {
                    return true;
                }
                (OutgoingRequest::Album(req), r.messages)
            }
            _ => return true,
        };
        messages.is_empty()
            || messages
                .iter()
                .all(|m| m.from_id == owner && !self.revoked(m))
                && receipt::bodies(&request, &messages, None)
    }
}

/// Preserve independently framed negatives even when the receipt itself is malformed.
pub(super) fn received(
    method: &str,
    result: Result<Vec<u8>, TinkleError>,
    ingress: Option<&Ingress>,
) -> Result<Reply, TinkleError> {
    let users = ingress.and_then(|i| i.users.as_ref());
    let raw = directory::received(method, result, users)?;
    if !matches!(
        method,
        rpc::SEND_MESSAGE | rpc::SEND_MEDIA | rpc::SEND_ALBUM
    ) {
        return Ok(Reply {
            bytes: raw,
            withdrawals: vec![],
            worker: None.into(),
        });
    }
    let mut entries = vec![];
    let receipt = mutation_response::send_receipt(method, &raw, &mut entries);
    let (accepted, mut withdrawals): (Vec<_>, Vec<_>) = entries
        .into_iter()
        .partition(|u| matches!(u.change, Some(Change::MessageAccepted(_))));
    withdrawals.retain(|entry| {
        ingress.is_some_and(|i| crate::response_updates::valid_action_sibling(i.owner, entry))
            && match &entry.change {
                Some(Change::MessagesRemoved(x)) => {
                    crate::response_updates::valid_removals(x)
                        && crate::services::validate_target(x.target.as_ref()).is_ok()
                }
                Some(
                    Change::MessageAdded(_)
                    | Change::MessageEdited(_)
                    | Change::PollChanged(_)
                    | Change::MessageReactionsChanged(_),
                ) => false,
                _ => true,
            }
    });
    let worker = match ingress {
        Some(i) => i.withdraw(&mut withdrawals.clone())?,
        None => None,
    };
    let mut bytes =
        receipt.inspect_err(|_| directory::retain_rejected(method, Some(&raw), users))?;
    if !accepted.is_empty() {
        match method {
            rpc::SEND_MESSAGE => bytes.extend(
                p::SendMessageResponse {
                    updates: accepted,
                    ..Default::default()
                }
                .encode_to_vec(),
            ),
            rpc::SEND_MEDIA => bytes.extend(
                p::SendMediaResponse {
                    updates: accepted,
                    ..Default::default()
                }
                .encode_to_vec(),
            ),
            _ => (),
        }
    }
    Ok(Reply {
        bytes,
        withdrawals,
        worker: worker.into(),
    })
}

// Only the original submission future can release these users. Neither recovery
// reads nor a later operation on the same task inherit the disclosure.
tokio::task_local! {
    pub(super) static FILE_USERS: std::cell::RefCell<Option<FileUsers>>;
}

pub(super) struct FileUsers {
    users: Option<UserIngress>,
    generation: Option<Arc<crate::liveness::LiveGeneration>>,
    bytes: Vec<u8>,
    budget: syntra_runtime::elapsed::ElapsedDeadline,
    token: crate::CancelToken,
    runtime: tokio::runtime::Handle,
}

impl Drop for FileUsers {
    fn drop(&mut self) {
        if let Some(g) = &self.generation {
            retain_send_withdrawal(g, &self.runtime);
        }
    }
}

pub(super) fn defer_file_users(
    users: UserIngress,
    method: &str,
    bytes: &[u8],
    budget: &syntra_runtime::elapsed::ElapsedDeadline,
    token: &crate::CancelToken,
) {
    let (has_body, has_users) = match method {
        rpc::SEND_MEDIA => {
            p::SendMediaResponse::decode(bytes).map(|r| (r.message.is_some(), !r.users.is_empty()))
        }
        rpc::SEND_ALBUM => p::SendAlbumResponse::decode(bytes)
            .map(|r| (!r.messages.is_empty(), !r.users.is_empty())),
        _ => return,
    }
    .unwrap_or((false, true));
    if !has_users {
        return;
    }
    if !has_body {
        directory::retain_rejected(method, Some(bytes), Some(&users));
        return;
    }
    let pending = FileUsers {
        generation: users.caller().bound_send_generation(),
        users: Some(users),
        bytes: bytes.to_vec(),
        budget: budget.clone(),
        token: token.clone(),
        runtime: tokio::runtime::Handle::current(),
    };
    let _ = FILE_USERS.try_with(|slot| slot.replace(Some(pending)));
}

pub(super) async fn publish_file_users(scope: &Scope, job: &OutgoingJob) {
    let Ok(Some(mut pending)) = FILE_USERS.try_with(|slot| slot.take()) else {
        return;
    };
    if scope.check_action().is_err()
        || pending.token.is_cancelled()
        || pending.budget.check().is_err()
    {
        return;
    }
    let caller = scope.caller();
    let mut finish = Box::pin(directory::finish(
        &caller,
        &job.method,
        &job.payload,
        &pending.bytes,
        pending.users.take(),
    ));
    tokio::select! { biased;
        _ = pending.budget.expired() => {},
        _ = pending.token.cancelled() => {},
        () = &mut finish => pending.generation = None,
    }
}
