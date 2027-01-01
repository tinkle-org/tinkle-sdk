//! Reactions and polls are projections of the same authorized, revisioned message.
use super::{
    revisions::ChatScope,
    snapshots::{canonical, visible_for, Cache},
    Chat,
};
use crate::{recent_reactions::RecentReaction, sending::Scope, Client, SendError, TinkleError};
use bytes::Bytes;
use prost::Message;
use std::collections::HashSet;
use tinkle_sdk_schema::{methods::messagesservice as rpc, proto as p};
use tinkle_sdk_storage::updates::EngagementRead;
use tinkle_sdk_storage::{updates::RecentReactions, CacheOps, MessageCacheFence, StorageError};
use tokio::sync::{oneshot, Semaphore};

pub struct LocalRecentReactions {
    pub revision: i64,
    /// None means no authoritative collection has been committed.
    pub choices: Option<Vec<RecentReaction>>,
}

/// A conversation body is not a private history or participation grant.
pub struct LocalCallSummary {
    pub revision: i64,
    pub group: bool,
    pub video: bool,
    pub outcome: String,
    pub ended_at_millis: i64,
    pub duration_seconds: Option<u32>,
}

pub(super) fn terminal_summary(m: &p::Message, revision: i64) -> Option<LocalCallSummary> {
    use p::{call_reference::Kind as Call, target::Kind as Target};
    let body = m.call_summary?;
    if !m.message.is_empty()
        || !m.entities.is_empty()
        || m.media.is_some()
        || !matches!(body.media_kind, 1 | 2)
    {
        return None;
    }
    let group = match (body.call?.kind?, m.target?.kind?) {
        (Call::CallId(1..), Target::UserId(1..)) => false,
        (Call::GroupCallId(1..), Target::ChatId(1..)) => true,
        _ => return None,
    };
    let end = body.ended?;
    let outcome = match p::CallEndReason::try_from(end.reason).ok()? {
        p::CallEndReason::Completed => "completed",
        p::CallEndReason::Declined => "declined",
        p::CallEndReason::Cancelled => "cancelled",
        p::CallEndReason::NoAnswer => "unanswered",
        p::CallEndReason::Busy => "busy",
        p::CallEndReason::Failed => "failed",
        p::CallEndReason::Unspecified => "unknown",
    };
    Some(LocalCallSummary {
        revision,
        group,
        video: body.media_kind == 2,
        outcome: outcome.into(),
        ended_at_millis: crate::direct_calls::control::timestamp_ms(end.ended_at?).ok()?,
        duration_seconds: end.duration_seconds,
    })
}

impl Chat {
    pub async fn local_call_summary(
        &self,
        message_id: i64,
    ) -> Result<Option<LocalCallSummary>, TinkleError> {
        self.engagement(message_id, |_, revision, message| {
            Ok(message.and_then(|m| terminal_summary(&m, revision)))
        })
        .await
    }
}

pub struct ReactionSummary {
    pub choice: RecentReaction,
    pub count: i32,
    pub chosen: bool,
}

pub struct LocalReactions {
    pub revision: i64,
    /// An omitted summary is not proof that nobody reacted.
    pub results: Option<Vec<ReactionSummary>>,
}

pub struct LocalPoll {
    pub revision: i64,
    pub poll: Option<ChatPoll>,
}

pub struct ChatPoll {
    pub id: i64,
    pub question: String,
    pub closed: bool,
    pub public_voters: bool,
    pub multiple_choice: bool,
    pub quiz: bool,
    pub can_close: bool,
    pub total_voters: Option<i32>,
    pub options: Vec<PollOption>,
}

pub struct PollOption {
    /// Short-lived, bound to the local snapshot. Reread the poll after invalidation.
    pub handle: String,
    pub text: String,
    pub voters: Option<i32>,
    pub chosen: Option<bool>,
    pub correct: Option<bool>,
}

impl Client {
    pub async fn local_recent_reactions(&self) -> Result<LocalRecentReactions, TinkleError> {
        let owner = self.chat_owner()?;
        let scope = ChatScope::capture(self, owner, rpc::GET_RECENT_REACTIONS)?;
        scope.check(self)?;
        let deployment = self.recipient_deployment().await?;
        scope.check(self)?;
        let result = self
            .chat_snapshot(owner, rpc::GET_RECENT_REACTIONS, move |cache, revision| {
                let choices = cache
                    .db
                    .local_recent_reactions(cache.principal, &deployment)?
                    .map(RecentReactions::into_items);
                Ok(LocalRecentReactions { revision, choices })
            })
            .await?;
        scope.check(self)?;
        if self.session_state.denied() {
            return Err(super::closed());
        }
        Ok(result)
    }
}

fn invalid() -> StorageError {
    StorageError::Corrupt("invalid message engagement".into())
}

pub(super) fn summary(m: &p::Message) -> Result<Option<Vec<ReactionSummary>>, StorageError> {
    let Some(s) = &m.reactions else {
        return Ok(None);
    };
    if s.message_id != m.message_id {
        return Err(invalid());
    }
    let mut seen = HashSet::new();
    let mut results = Vec::with_capacity(s.results.len());
    for item in &s.results {
        let r = item.reaction.as_ref().ok_or_else(invalid)?;
        if item.count <= 0 || !(1..=64).contains(&r.emoticon.len()) {
            return Err(invalid());
        }
        let emoticon = r.emoticon.clone();
        let choice = match (r.custom_emoji_id, r.asset_version) {
            (0, None) if seen.insert((0, 0, r.emoticon.as_str())) => {
                RecentReaction::Plain { emoticon }
            }
            (id @ 1.., Some(v @ 1..)) if seen.insert((id, v, "")) => RecentReaction::Custom {
                custom_emoji_id: id,
                asset_version: v,
                emoticon,
            },
            _ => return Err(invalid()),
        };
        results.push(ReactionSummary {
            choice,
            count: item.count,
            chosen: item.chosen,
        });
    }
    Ok(Some(results))
}

pub(super) fn reaction(choice: RecentReaction) -> p::Reaction {
    match choice {
        RecentReaction::Plain { emoticon } => p::Reaction {
            emoticon,
            ..Default::default()
        },
        RecentReaction::Custom {
            emoticon,
            custom_emoji_id,
            asset_version,
        } => p::Reaction {
            emoticon,
            custom_emoji_id,
            asset_version: Some(asset_version),
        },
    }
}

pub(crate) fn poll(m: &p::Message) -> Option<&p::Poll> {
    match m.media.as_ref()?.media.as_ref()? {
        p::media::Media::Poll(poll) => Some(poll),
        _ => None,
    }
}

fn voted(poll: &p::Poll) -> bool {
    poll.results
        .as_ref()
        .is_some_and(|r| r.results.iter().any(|v| v.chosen))
}

pub(super) fn valid_poll(poll: &p::Poll) -> bool {
    let mut seen = HashSet::new();
    if poll.id <= 0
        || poll.question.trim().is_empty()
        || !(2..=10).contains(&poll.answers.len())
        || (poll.quiz && poll.multiple_choice)
        || !poll.answers.iter().all(|a| {
            !a.text.is_empty() && (1..=1024).contains(&a.option.len()) && seen.insert(&a.option)
        })
    {
        return false;
    }
    let Some(r) = &poll.results else { return true };
    let total = i64::from(r.total_voters);
    let sum: i64 = r.results.iter().map(|v| i64::from(v.voters)).sum();
    let disclose = poll.quiz && (poll.closed || voted(poll));
    total >= 0
        && r.results.len() == poll.answers.len()
        && sum >= total
        && (poll.multiple_choice
            || (sum == total && r.results.iter().filter(|v| v.chosen).count() <= 1))
        && r.results.iter().zip(&poll.answers).all(|(v, a)| {
            v.option == a.option
                && (i32::from(v.chosen)..=r.total_voters).contains(&v.voters)
                && (disclose || v.correct.is_none())
        })
        && r.results.iter().filter(|v| v.correct == Some(true)).count() <= 1
}

pub(crate) fn valid_engagement(m: &p::Message) -> bool {
    summary(m).is_ok() && poll(m).is_none_or(valid_poll)
}

pub(crate) fn valid_poll_change(m: &p::Message) -> bool {
    poll(m).is_some_and(|p| p.results.is_some()) && valid_engagement(m)
}

/// Compare opaque option identities in both directions, even without a cached poll.
pub(crate) fn vote_matches(poll: &p::Poll, options: &[Bytes]) -> bool {
    poll.results.as_ref().is_some_and(|r| {
        r.results.iter().filter(|v| v.chosen).count() == options.len()
            && r.results
                .iter()
                .all(|v| v.chosen == options.contains(&v.option))
    })
}

fn binding(cache: &Cache<'_>, key: &str, message_id: i64, poll: &p::Poll) -> String {
    format!("poll:{}:{key}:{message_id}:{}", cache.principal, poll.id)
}

/// Caller must independently check disclosure, including public_voters for voter lists.
pub(super) fn resolve_poll_option(
    cache: &Cache<'_>,
    key: &str,
    message_id: i64,
    poll: &p::Poll,
    handle: &str,
) -> Result<Bytes, StorageError> {
    let binding = binding(cache, key, message_id, poll);
    cache
        .pages
        .resolve::<Bytes>(Some(handle), binding.as_bytes())?
        .filter(|bytes| poll.answers.iter().any(|a| a.option == bytes))
        .ok_or(StorageError::CacheScopeChanged)
}

impl Chat {
    pub(super) async fn engagement<T: Send + 'static>(
        &self,
        id: i64,
        select: impl FnOnce(&Cache<'_>, i64, Option<p::Message>) -> Result<T, StorageError>
            + Send
            + 'static,
    ) -> Result<T, TinkleError> {
        if id <= 0 {
            return Err(TinkleError::Codec("invalid message ID".into()));
        }
        self.scope.check(&self.client)?;
        if self.client.session_state.denied() {
            return Err(super::closed());
        }
        let key = self.key.clone();
        let target = canonical(&key)?;
        let result = self
            .client
            .chat_snapshot(
                self.scope.owner,
                rpc::GET_MESSAGES,
                move |cache, revision| {
                    let row = cache.db.local_message_candidate(
                        cache.principal,
                        &key,
                        id,
                        cache.remaining,
                    )?;
                    let message = match row {
                        Some(r) => cache.visible_message(
                            target,
                            id,
                            r.sender_id,
                            Some(r.accept_seq),
                            &r.proto,
                        )?,
                        None => None,
                    };
                    select(cache, revision, message)
                },
            )
            .await?;
        self.scope.check(&self.client)?;
        if self.client.session_state.denied() {
            return Err(super::closed());
        }
        Ok(result)
    }

    pub async fn local_reactions(&self, message_id: i64) -> Result<LocalReactions, TinkleError> {
        let deployment = self.client.recipient_deployment().await?;
        let key = self.key.clone();
        self.engagement(message_id, move |cache, revision, mut message| {
            if let Some(m) = message.as_mut().filter(|m| m.reactions.is_none()) {
                super::participants::supplement(cache, &deployment, &key, m)?;
            }
            let results = message.as_ref().map(summary).transpose()?.flatten();
            Ok(LocalReactions { revision, results })
        })
        .await
    }

    pub async fn local_poll(&self, message_id: i64) -> Result<LocalPoll, TinkleError> {
        let owner = self.scope.owner;
        let key = self.key.clone();
        self.engagement(message_id, move |cache, revision, message| {
            let Some(m) = message else {
                return Ok(LocalPoll {
                    revision,
                    poll: None,
                });
            };
            let Some(p) = poll(&m) else {
                return Ok(LocalPoll {
                    revision,
                    poll: None,
                });
            };
            if !valid_poll(p) {
                return Err(invalid());
            }
            let binding = binding(cache, &key, message_id, p);
            let mut options = Vec::new();
            for (index, answer) in p.answers.iter().enumerate() {
                let result = p.results.as_ref().and_then(|r| r.results.get(index));
                options.push(PollOption {
                    handle: cache
                        .pages
                        .issue(binding.as_bytes(), answer.option.clone())?,
                    text: answer.text.clone(),
                    voters: result.map(|r| r.voters),
                    chosen: result.map(|r| r.chosen),
                    correct: result.and_then(|r| r.correct),
                });
            }
            Ok(LocalPoll {
                revision,
                poll: Some(ChatPoll {
                    id: p.id,
                    question: p.question.clone(),
                    closed: p.closed,
                    public_voters: p.public_voters,
                    multiple_choice: p.multiple_choice,
                    quiz: p.quiz,
                    can_close: !p.closed && owner == m.from_id,
                    total_voters: p.results.as_ref().map(|r| r.total_voters),
                    options,
                }),
            })
        })
        .await
    }

    pub(crate) async fn subject(
        &self,
        id: i64,
        handles: Vec<String>,
    ) -> Result<Subject, SendError> {
        if id <= 0 || handles.len() > 10 || handles.iter().any(|s| s.len() > 64) {
            return Err(SendError::InvalidRequest);
        }
        let key = self.key.clone();
        self.engagement(id, move |cache, _, message| {
            let Some(message) = message else {
                return Ok(Err(SendError::NotFound));
            };
            let mut options = Vec::new();
            for handle in handles {
                let Some(p) = poll(&message) else {
                    return Ok(Err(SendError::InvalidRequest));
                };
                let Ok(option) = resolve_poll_option(cache, &key, id, p, &handle) else {
                    return Ok(Err(SendError::InvalidRequest));
                };
                if options.contains(&option) {
                    return Ok(Err(SendError::InvalidRequest));
                }
                options.push(option);
            }
            Ok(Ok(Subject {
                fence: cache.db.capture_message_scope(cache.principal, &key)?,
                key,
                message,
                options,
            }))
        })
        .await?
    }

    /// Replace the complete set. An empty set removes all choices without side effects.
    pub async fn replace_reactions(
        &self,
        message_id: i64,
        choices: Vec<RecentReaction>,
        animate: bool,
        save_to_recents: bool,
    ) -> Result<(), SendError> {
        if choices.len() > 8 || (choices.is_empty() && (animate || save_to_recents)) {
            return Err(SendError::InvalidRequest);
        }
        let reactions = RecentReactions::new(choices)
            .map_err(|_| SendError::InvalidRequest)?
            .into_items()
            .into_iter()
            .map(reaction)
            .collect();
        let subject = self.subject(message_id, vec![]).await?;
        let request = p::SendReactionRequest {
            target: subject.message.target,
            message_id,
            reactions,
            animate: animate.then_some(true),
            save_to_recents: save_to_recents.then_some(true),
            ..Default::default()
        };
        let prepared =
            crate::community::engagement::prepare(&self.client, self.scope.owner, request).await?;
        crate::community::engagement::replace(self, self.scope.owner, subject, prepared).await?;
        self.scope.check(&self.client)?;
        Ok(())
    }

    /// Replace the caller's vote. Empty handles retract a non-quiz vote.
    pub async fn vote_poll(&self, message_id: i64, handles: Vec<String>) -> Result<(), SendError> {
        self.change_poll(message_id, Some(handles)).await
    }

    pub async fn close_poll(&self, message_id: i64) -> Result<(), SendError> {
        self.change_poll(message_id, None).await
    }

    async fn change_poll(
        &self,
        message_id: i64,
        handles: Option<Vec<String>>,
    ) -> Result<(), SendError> {
        let closing = handles.is_none();
        let caller = self.client.own_dialog_scope(self.scope.owner).await?;
        let scope = Scope::capture(&caller).await?;
        let _flight = scope.flight(&format!("poll/{}/{message_id}", self.key))?;
        let subject = self
            .subject(message_id, handles.unwrap_or_default())
            .await?;
        let old = poll(&subject.message).ok_or(SendError::InvalidRequest)?;
        let eligible = if closing {
            subject.message.from_id == self.scope.owner
        } else {
            (old.multiple_choice || subject.options.len() <= 1)
                && (!old.quiz || (!subject.options.is_empty() && !voted(old)))
        };
        if !valid_poll(old) || old.closed || !eligible {
            return Err(SendError::InvalidRequest);
        }
        subject.check(&caller, &scope)?;
        let repair = self
            .reserve_engagement(&caller, &subject, EngagementRead::Poll)
            .await?;
        let owner = self.scope.owner;
        let target = subject.message.target;
        let (method, request) = if closing {
            (
                rpc::CLOSE_POLL,
                p::ClosePollRequest { target, message_id }.encode_to_vec(),
            )
        } else {
            (
                rpc::SEND_VOTE,
                p::SendVoteRequest {
                    target,
                    message_id,
                    options: subject.options.clone(),
                }
                .encode_to_vec(),
            )
        };
        let commit = async |reply: p::Message| {
            let old = poll(&subject.message).ok_or(SendError::InvalidRequest)?;
            let current = poll(&reply).ok_or(SendError::Conflict)?;
            if !same_poll(old, current)
                || (closing && (!current.closed || current.results.is_none()))
                || (!closing && !vote_matches(current, &subject.options))
            {
                return Err(SendError::Conflict);
            }
            let ops = subject.reply_ops(owner, &reply)?;
            subject.check(&caller, &scope)?;
            let origin = caller.background_clone();
            let original = scope.clone();
            let (live, _waiter) = oneshot::channel::<()>();
            let fence = subject.fence;
            scope
                .store(move |db, _, _| {
                    fence.commit_engagement_fenced(db, &ops, None, || {
                        !live.is_closed()
                            && original.check().is_ok()
                            && origin.check_read_owner(owner).is_ok()
                    })
                })
                .await
        };
        let result = Box::pin(crate::community::engagement::send_checked(
            &caller, owner, &scope, method, request, commit,
        ))
        .await;
        repair.complete(result).await?;
        delivered(&caller, owner, &scope).await?;
        self.scope.check(&self.client)?;
        Ok(())
    }

    /// Reserve an exact read before dispatch. Only the caller sends the mutation;
    /// the bounded worker can reassert reads even if the caller is never polled again.
    pub(crate) async fn reserve_engagement(
        &self,
        caller: &Client,
        subject: &Subject,
        read: EngagementRead,
    ) -> Result<EngagementRepair, SendError> {
        static FINALIZERS: Semaphore = Semaphore::const_new(8);
        let permit = FINALIZERS.try_acquire().map_err(|_| SendError::Busy)?;
        let producer = caller.account_producer()?;
        let socket = caller
            .bound_transfer_generation()
            .cloned()
            .ok_or(SendError::ScopeChanged)?;
        // Commands may run concurrently, but this socket's repair scan must
        // not consume their reservations while dispatch is outstanding.
        let dispatch = socket.engagement_dispatch.clone().read_owned().await;
        let deployment = caller.recipient_deployment().await?;
        let (owner, proof) = caller
            .message_update_scope()
            .await?
            .ok_or(SendError::NoStorage)?;
        if owner != self.scope.owner || proof.incarnation() != subject.fence.incarnation() {
            return Err(SendError::ScopeChanged);
        }
        let repair = self.message_repair(deployment.clone(), proof.clone());
        let id = subject.message.message_id;
        let key = self.key.clone();
        let fence = proof.clone();
        let namespace = deployment.clone();
        let origin = caller.background_clone();
        let db = caller.sqlite_storage().ok_or(SendError::NoStorage)?;
        let caller = caller.background_clone();
        let (ready, reserved) = oneshot::channel();
        let (done, receipt) = oneshot::channel();
        let finish = tokio::spawn(async move {
            let _keep = (permit, producer, dispatch);
            // Own the write even if the caller is dropped while SQLite is busy.
            let reservation = caller
                .cloud_db(move |db| {
                    fence.reserve_engagement_dispatch(db, &namespace, &key, id, read, || {
                        active(&origin).is_ok()
                    })
                })
                .await;
            let serial = match reservation {
                Ok(serial) => serial,
                Err(error) => {
                    let _ = ready.send(Err(error));
                    return Ok(());
                }
            };
            let _ = ready.send(Ok(()));
            let committed = tokio::select! { biased;
                result = receipt => result.unwrap_or(false),
                _ = socket.closed.cancelled() => false,
            };
            if committed {
                // Only optional cleanup remains. A redundant reread is safe; a
                // cleanup failure must not invite retry of an acknowledged write.
                let _ = super::read_db(move || {
                    proof.settle_engagement_read(&db, &deployment, serial, read)
                })
                .await;
                Ok(())
            } else {
                repair.rearm_with_engagement(Some((id, read))).await?;
                super::read_db(move || proof.release_rearmed_dispatch(&db, &deployment, serial))
                    .await
            }
        });
        reserved.await.map_err(|_| SendError::ScopeChanged)??;
        Ok(EngagementRepair { done, finish })
    }
}

pub(crate) struct EngagementRepair {
    done: oneshot::Sender<bool>,
    finish: tokio::task::JoinHandle<Result<(), TinkleError>>,
}

impl EngagementRepair {
    pub(crate) async fn complete(self, result: Result<(), SendError>) -> Result<(), SendError> {
        let _ = self.done.send(result.is_ok());
        let finalized = self.finish.await;
        result?;
        finalized.map_err(|_| SendError::ScopeChanged)??;
        Ok(())
    }
}

pub(crate) fn same_poll(old: &p::Poll, current: &p::Poll) -> bool {
    current.id == old.id
        && current.answers == old.answers
        && current.quiz == old.quiz
        && current.question == old.question
        && current.multiple_choice == old.multiple_choice
        && current.public_voters == old.public_voters
        && (!old.closed || current.closed)
}

pub(crate) struct Subject {
    pub(crate) key: String,
    pub(crate) fence: MessageCacheFence,
    pub(crate) message: p::Message,
    options: Vec<Bytes>,
}

impl Subject {
    pub(crate) fn check(&self, caller: &Client, scope: &Scope) -> Result<(), SendError> {
        scope.check()?;
        if scope.cache_incarnation() != self.fence.incarnation() {
            return Err(SendError::ScopeChanged);
        }
        active(caller)
    }

    pub(crate) fn reply_ops(&self, owner: i64, reply: &p::Message) -> Result<CacheOps, SendError> {
        let before = &self.message;
        if reply.target != before.target
            || reply.message_id != before.message_id
            || reply.from_id != before.from_id
            || reply.accept_seq != before.accept_seq
            || !matches!(reply.body_revision, Some(1..))
            || reply.body_revision < before.body_revision
            || (reply.body_revision == before.body_revision && reply != before)
            || !visible_for(&format!("user:{owner}"), reply)
            || !valid_engagement(reply)
        {
            return Err(SendError::Conflict);
        }
        let mut ops = crate::cache_projector::project_message_to_ops(&self.key, reply)
            .map_err(|_| SendError::Conflict)?;
        ops.dialogs.clear();
        Ok(ops)
    }
}

// Cleanup and sibling delivery both wait after commit. A cache wipe need not
// replace the socket or change the account, so check the original incarnation too.
pub(crate) async fn delivered(caller: &Client, owner: i64, scope: &Scope) -> Result<(), SendError> {
    let db = caller.sqlite_storage().ok_or(SendError::NoStorage)?;
    let inc = scope.cache_incarnation();
    if super::read_db(move || db.cache_principal_incarnation(&format!("user:{owner}"))).await?
        != inc
    {
        return Err(SendError::ScopeChanged);
    }
    scope.check()?;
    caller
        .check_read_owner(owner)
        .map_err(|_| SendError::ScopeChanged)
}

#[cfg(test)]
pub(crate) async fn held_revision(
    gates: (
        super::Arc<tokio::sync::Notify>,
        super::Arc<tokio::sync::Notify>,
    ),
    sub: &super::ChatRevisionSubscription,
) -> Result<Option<super::ChatRevision>, TinkleError> {
    super::snapshots::tests::HOLD.scope(gates, sub.next()).await
}

pub(crate) fn active(caller: &Client) -> Result<(), SendError> {
    let (_, revision) = caller.transfer_application_fence()?;
    if caller.retirement.has_pending_loss()
        || !caller
            .bound_transfer_generation()
            .is_some_and(|g| g.source_revision == revision && caller.session_state.active_on(g))
    {
        return Err(SendError::ScopeChanged);
    }
    Ok(())
}

pub(crate) fn rejected(mut error: TinkleError) -> SendError {
    if let TinkleError::Syntra(syntra_core::SyntraError::Rpc { message, .. }) = &mut error {
        *message = "message change rejected".into();
    }
    SendError::Rpc(error)
}
