use super::{p, Attempt, Client, Scope, E};
use crate::chats::engagement::{
    active, delivered, poll, rejected, valid_engagement, vote_matches, Subject,
};
use crate::directory::{carriers, UserIngress};
use crate::service_catalog::mutation_response;
use crate::TinkleError;
use prost::Message;
use tinkle_sdk_schema::methods::messagesservice::{CLOSE_POLL, SEND_REACTION, SEND_VOTE};
use tinkle_sdk_storage::updates::{EngagementRead, ReactionIntent};

// An uncached ID grants no access. The repair worker must independently find a
// visible subject before fetching a body. Never create a stream for this ID.
pub(super) async fn reserve_uncached(
    attempt: &Attempt,
    request: &p::SendReactionRequest,
) -> Result<(), E> {
    let deployment = attempt.caller.recipient_deployment().await?;
    let key = crate::client::target_key_of(&request.target.ok_or(E::InvalidRequest)?)?;
    let id = request.message_id;
    let read = EngagementRead::Reactions {
        recents: request.save_to_recents == Some(true),
    };
    let caller = attempt.caller.background_clone();
    attempt
        .scope
        .store(move |db, principal, _| {
            let proof = db.capture_dialog_scope(principal)?;
            proof.reserve_engagement_read(db, &deployment, &key, id, read, || {
                active(&caller).is_ok()
            })?;
            Ok(())
        })
        .await
}

// Both callers validate the summary (including uniqueness) before comparing
// the complete chosen set. Unchosen counts can belong to other participants.
pub(super) fn check_choices(reply: &p::Message, requested: &[p::Reaction]) -> Result<(), E> {
    let summary = reply.reactions.as_ref().ok_or(E::Conflict)?;
    let mut chosen = 0;
    for result in summary.results.iter().filter(|r| r.chosen) {
        if !requested.contains(result.reaction.as_ref().ok_or(E::Conflict)?) {
            return Err(E::Conflict);
        }
        chosen += 1;
    }
    (chosen == requested.len()).then_some(()).ok_or(E::Conflict)
}

pub(crate) struct Prepared {
    pub(super) attempt: Attempt,
    pub(super) frozen: p::SendReactionRequest,
}

pub(crate) async fn prepare(
    client: &Client,
    owner: i64,
    request: p::SendReactionRequest,
) -> Result<Prepared, E> {
    let target = request.target.ok_or(E::InvalidRequest)?;
    let key = crate::client::target_key_of(&target)?;
    let slot = format!("reaction/{key}/{}", request.message_id);
    let (attempt, frozen) = Attempt::prepare(client, owner, slot, |id| p::SendReactionRequest {
        operation_id: id.into(),
        ..request.clone()
    })
    .await?;
    Ok(Prepared { attempt, frozen })
}

pub(crate) async fn replace(
    chat: &crate::chats::Chat,
    owner: i64,
    subject: Subject,
    prepared: Prepared,
) -> Result<(), E> {
    let attempt = &prepared.attempt;
    subject.check(&attempt.caller, &attempt.scope)?;
    let recents = prepared.frozen.save_to_recents == Some(true);
    let repair = chat
        .reserve_engagement(
            &attempt.caller,
            &subject,
            EngagementRead::Reactions { recents },
        )
        .await?;
    let result = Box::pin(dispatch(owner, &prepared, Some(subject))).await;
    repair.complete(result).await?;
    delivered(&attempt.caller, owner, &attempt.scope).await
}

pub(super) async fn dispatch(
    owner: i64,
    prepared: &Prepared,
    subject: Option<Subject>,
) -> Result<(), E> {
    let attempt = &prepared.attempt;
    let uncached = subject.is_none();
    send_checked(
        &attempt.caller,
        owner,
        &attempt.scope,
        SEND_REACTION,
        attempt.body.clone(),
        async move |message| settle(owner, prepared, subject, &message).await,
    )
    .await?;
    if uncached {
        delivered(&attempt.caller, owner, &attempt.scope).await?;
    }
    Ok(())
}

fn decode(method: &str, bytes: &[u8]) -> Result<(Option<p::Message>, Vec<p::Update>), TinkleError> {
    mutation_response::validate(method, bytes)?;
    match method {
        SEND_REACTION => p::SendReactionResponse::decode(bytes).map(|r| (r.message, r.updates)),
        SEND_VOTE => p::SendVoteResponse::decode(bytes).map(|r| (r.message, r.updates)),
        CLOSE_POLL => p::ClosePollResponse::decode(bytes).map(|r| (r.message, r.updates)),
        _ => return Err(TinkleError::Codec("invalid engagement method".into())),
    }
    .map_err(|_| TinkleError::Codec("invalid engagement reply".into()))
}

fn withdrawn(m: &p::Message, updates: &[p::Update]) -> bool {
    updates.iter().any(|entry| match &entry.change {
        Some(p::update::Change::MessagesRemoved(v)) => {
            v.target == m.target && v.removals.iter().any(|r| r.message_id == m.message_id)
        }
        Some(p::update::Change::ConversationAccessChanged(v)) => v.target == m.target,
        _ => false,
    })
}

/// A direct RPC has no retained slot. Bind any disclosure to the actual outbound
/// bytes and original enrollment, without looking up a new subject after I/O.
pub(crate) struct Direct {
    owner: Option<i64>,
    target: Option<p::Target>,
    id: i64,
    change: Change,
}

enum Change {
    Reaction(Vec<p::Reaction>),
    Vote(Vec<bytes::Bytes>),
    Close,
}

impl Direct {
    pub(crate) fn capture(
        client: &Client,
        method: &str,
        request: &[u8],
    ) -> Result<Option<Self>, TinkleError> {
        let invalid = |_| TinkleError::Codec("invalid engagement request".into());
        let (target, id, change) = match method {
            SEND_REACTION => {
                let r = p::SendReactionRequest::decode(request).map_err(invalid)?;
                (r.target, r.message_id, Change::Reaction(r.reactions))
            }
            SEND_VOTE => {
                let r = p::SendVoteRequest::decode(request).map_err(invalid)?;
                (r.target, r.message_id, Change::Vote(r.options))
            }
            CLOSE_POLL => {
                let r = p::ClosePollRequest::decode(request).map_err(invalid)?;
                (r.target, r.message_id, Change::Close)
            }
            _ => return Ok(None),
        };
        let source = client
            .trust_source
            .try_read()
            .map_err(|_| crate::cache_read::closed())?;
        let owner = match &*source {
            crate::TrustSource::Returning { enrollment, .. } => enrollment.active_user_id,
            _ => None,
        };
        Ok(Some(Self {
            owner,
            target,
            id,
            change,
        }))
    }

    /// Absence is not an acknowledgment of a chosen set. Direct callers may
    /// receive only sidecars and updates; retained commands still require proof.
    pub(crate) fn validate(self, method: &str, bytes: &[u8]) -> Result<(), TinkleError> {
        let (message, updates) = decode(method, bytes)?;
        let Some(m) = message else { return Ok(()) };
        let invalid = || TinkleError::Codec("inconsistent engagement disclosure".into());
        if m.target != self.target
            || m.message_id != self.id
            || m.from_id <= 0
            || m.body_revision.is_some_and(|r| r <= 0)
            || !crate::chats::visible_for(&format!("user:{}", self.owner.unwrap_or_default()), &m)
            || !valid_engagement(&m)
            || withdrawn(&m, &updates)
        {
            return Err(invalid());
        }
        let matches = match self.change {
            Change::Reaction(requested) => check_choices(&m, &requested).is_ok(),
            Change::Vote(options) => match poll(&m) {
                Some(p) => vote_matches(p, &options),
                // An unversioned legacy retraction may carry just the message
                // identity and no media. It discloses no aggregate or choice.
                None => options.is_empty() && m.media.is_none() && m.body_revision.is_none(),
            },
            Change::Close => {
                self.owner == Some(m.from_id)
                    && poll(&m).is_some_and(|p| p.closed && p.results.is_some())
            }
        };
        matches.then_some(()).ok_or_else(invalid)
    }
}

/// Unlike the ordinary facade, keep both original proofs and the wire until the
/// caller's chosen set or closed poll has actually won the storage transaction.
pub(crate) async fn send_checked(
    caller: &Client,
    owner: i64,
    scope: &Scope,
    method: &'static str,
    request: Vec<u8>,
    commit: impl AsyncFnOnce(p::Message) -> Result<(), E>,
) -> Result<(), E> {
    static DELIVERIES: tokio::sync::Semaphore = tokio::sync::Semaphore::const_new(8);
    if !matches!(method, SEND_REACTION | SEND_VOTE | CLOSE_POLL) {
        return Err(E::InvalidRequest);
    }
    let permit = DELIVERIES.try_acquire().map_err(|_| E::Busy)?;
    let producer = caller.account_producer()?;
    let db = caller.sqlite_storage().ok_or(E::NoStorage)?;
    let budget = caller.call_budget(30_000)?;
    let (proof, ingress) = crate::services::preflight(&budget, &crate::CancelToken::new(), async {
        let ingress = if carriers::owns(method) {
            UserIngress::capture(caller).await?
        } else {
            None
        };
        // A snapshot fence would reject every sibling after our own receipt
        // changes the search revision. Capture the per-body withdrawal boundary
        // before dispatch, never a fresh grant after committing the receipt.
        loop {
            let db = db.clone();
            let fence = crate::cache_read::read_db(move || {
                db.try_capture_live_message_scope(&format!("user:{owner}"))
            })
            .await?;
            if let Some(proof) = fence {
                return Ok((proof, ingress));
            }
            caller.check_read_owner(owner)?;
            tokio::time::sleep(std::time::Duration::from_millis(10)).await;
        }
    })
    .await?;
    if proof.incarnation() != scope.cache_incarnation() {
        return Err(E::ScopeChanged);
    }
    scope.check()?;
    caller
        .check_read_owner(owner)
        .map_err(|_| E::ScopeChanged)?;
    let result = Box::pin(caller.call_raw(
        method,
        request.clone(),
        Client::remaining_timeout_ms(&budget)?,
    ))
    .await;
    let bytes = carriers::received(method, result, ingress.as_ref()).map_err(rejected)?;
    active(caller)?;
    let reply = decode(method, &bytes).map_err(rejected);
    let worker = caller.background_clone();
    let (committed, decision) = tokio::sync::oneshot::channel::<Vec<p::Update>>();
    // Cancellation while the commit is queued still delivers independent negatives.
    let delivery = tokio::spawn(async move {
        let _keep = (permit, producer);
        let entries = decision.await;
        // Activity and profile hints do not go through the message transaction.
        let inc = crate::cache_read::read_db(move || {
            db.cache_principal_incarnation(&format!("user:{owner}"))
        })
        .await?;
        if inc != proof.incarnation() {
            return Err(E::ScopeChanged);
        }
        worker
            .check_read_owner(owner)
            .map_err(|_| E::ScopeChanged)?;
        let generation = worker.bound_transfer_generation().ok_or(E::ScopeChanged)?;
        let updates = match entries {
            Ok(updates) => {
                if carriers::owns(method) {
                    Box::pin(carriers::finish(&worker, method, &request, &bytes, ingress)).await;
                } else {
                    // ClosePoll has no user carrier to route profile/activity hints.
                    generation.profile_hint(&updates);
                }
                updates
            }
            Err(_) => {
                carriers::retain_rejected(method, Some(&bytes), ingress.as_ref());
                let negatives = mutation_response::channel_negatives(method, &bytes);
                generation.activity.withdraw(&negatives);
                negatives
            }
        };
        if !updates.is_empty() {
            let mgr = worker.live_mgr().await?;
            worker
                .apply_message_updates(Some((owner, proof)), &updates, &mgr)
                .await;
            // Same ordinary hint path after profile hints have already been routed.
            crate::service_catalog::route_reaction_hints(&worker, generation, &updates).await?;
        }
        Ok::<_, E>(())
    });
    let result = async {
        let (message, updates) = reply?;
        let m = message.ok_or(E::Conflict)?;
        if withdrawn(&m, &updates) {
            return Err(E::Conflict);
        }
        commit(m).await?;
        committed.send(updates).map_err(|_| E::ScopeChanged)
    }
    .await;
    let delivered = delivery.await;
    result?;
    delivered.map_err(|_| E::Storage)??;
    active(caller)
}

async fn settle(
    owner: i64,
    Prepared { attempt, frozen }: &Prepared,
    subject: Option<Subject>,
    m: &p::Message,
) -> Result<(), E> {
    if m.target != frozen.target || m.message_id != frozen.message_id {
        return Err(E::Conflict);
    }
    let cached = if let Some(subject) = subject {
        let ops = subject.reply_ops(owner, m)?;
        Some((subject.fence, ops))
    } else {
        if m.from_id <= 0
            || !matches!(m.body_revision, Some(1..))
            || !crate::chats::visible_for(&format!("user:{owner}"), m)
            || !crate::chats::engagement::valid_engagement(m)
        {
            return Err(E::Conflict);
        }
        None
    };
    check_choices(m, &frozen.reactions)?;
    let deployment = if cached.is_some() && frozen.save_to_recents == Some(true) {
        Some(attempt.caller.recipient_deployment().await?)
    } else {
        None
    };
    let caller = attempt.caller.background_clone();
    let inc = attempt.scope.cache_incarnation();
    let (slot, uuid, body) = (
        attempt.slot.clone(),
        attempt.uuid.clone(),
        attempt.body.clone(),
    );
    // The blocking worker can outlive this waiter while SQLite is busy.
    let (live, _waiter) = tokio::sync::oneshot::channel::<()>();
    let scope = attempt.scope.clone();
    attempt
        .scope
        .store(move |db, principal, source| {
            let current = || {
                !live.is_closed() && scope.check().is_ok() && caller.check_read_owner(owner).is_ok()
            };
            if !current() {
                return Err(tinkle_sdk_storage::StorageError::CacheScopeChanged);
            }
            match cached {
                Some((fence, ops)) => fence.commit_engagement_fenced(
                    db,
                    &ops,
                    Some(ReactionIntent {
                        source,
                        uuid: &uuid,
                        body: &body,
                        refresh_recents: deployment.as_deref(),
                    }),
                    current,
                ),
                None => {
                    db.finish_community_fenced(principal, source, inc, &slot, &uuid, &body, current)
                }
            }
        })
        .await?;
    active(&attempt.caller)
}
