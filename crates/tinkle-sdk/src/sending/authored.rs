//! Typed authoring over the existing exact-key outbox. Inspection never transmits.
use super::*;

mod legacy;
pub(super) use legacy::check_old_writer;
pub use legacy::LegacySlot;

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum AuthoredSendInput {
    Reply {
        text: String,
        message_id: i64,
        thread_root_id: Option<i64>,
    },
    Poll {
        question: String,
        answers: Vec<String>,
    },
    ScheduledText {
        text: String,
        due: i32,
    },
    DailyReply {
        text: String,
        author_id: i64,
        daily_id: i64,
    },
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum AuthoredSendState {
    Prepared,
    Unconfirmed,
    Transient,
    Rejected,
    Accepted,
    AcceptedWithheld,
    Scheduled,
}

/// Only local state/options cross this boundary; a retained body is not a new disclosure.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct AuthoredSendSnapshot {
    pub operation_id: String,
    pub revision: i64,
    pub state: AuthoredSendState,
    pub can_retry: bool,
    pub can_dismiss: bool,
}

impl AuthoredSendInput {
    fn request(&self, target: p::Target, owner: i64) -> Result<OutgoingRequest, SendError> {
        let mut request = p::SendMessageRequest {
            target: Some(target),
            ..Default::default()
        };
        match self {
            Self::Reply {
                text,
                message_id,
                thread_root_id,
            } => {
                request.message = text.clone();
                request.reply_to = Some(p::ReplyInput {
                    reply_to_message_id: *message_id,
                    thread_root_id: *thread_root_id,
                    ..Default::default()
                });
            }
            Self::ScheduledText { text, due } => {
                if *due <= 0 {
                    return Err(SendError::InvalidRequest);
                }
                request.message = text.clone();
                request.schedule_date = Some(*due);
            }
            Self::DailyReply {
                text,
                author_id,
                daily_id,
            } => {
                if *author_id <= 0
                    || *author_id == owner
                    || target.kind != Some(p::target::Kind::UserId(*author_id))
                {
                    return Err(SendError::InvalidRequest);
                }
                request.message = text.clone();
                request.reply_to = Some(p::ReplyInput {
                    daily_id: Some(*daily_id),
                    ..Default::default()
                });
            }
            Self::Poll { question, answers } => {
                if question.trim().is_empty()
                    || question.len() > 1024
                    || !(2..=10).contains(&answers.len())
                    || answers
                        .iter()
                        .collect::<std::collections::HashSet<_>>()
                        .len()
                        != answers.len()
                    || answers.iter().any(|s| s.trim().is_empty() || s.len() > 256)
                {
                    return Err(SendError::InvalidRequest);
                }
                return Ok(OutgoingRequest::Media(p::SendMediaRequest {
                    target: Some(target),
                    media: Some(p::MediaSource {
                        media: Some(p::media_source::Media::Poll(p::PollSource {
                            question: question.clone(),
                            answers: answers
                                .iter()
                                .enumerate()
                                .map(|(i, text)| p::PollAnswer {
                                    text: text.clone(),
                                    option: vec![i as u8].into(),
                                })
                                .collect(),
                            ..Default::default()
                        })),
                    }),
                    ..Default::default()
                }));
            }
        }
        Ok(OutgoingRequest::Text(request))
    }

    fn lane(&self) -> String {
        match self {
            Self::Reply { .. } => "reply".into(),
            Self::Poll { .. } => "poll".into(),
            Self::ScheduledText { .. } => "schedule".into(),
            Self::DailyReply { daily_id, .. } => format!("daily-{daily_id}"),
        }
    }
}

fn snapshot(job: &OutgoingJob) -> Result<AuthoredSendSnapshot, SendError> {
    use AuthoredSendState as S;
    let state = match job.state {
        OutgoingState::Prepared => S::Prepared,
        OutgoingState::Dispatching | OutgoingState::Unconfirmed => S::Unconfirmed,
        OutgoingState::Transient => S::Transient,
        OutgoingState::Rejected => S::Rejected,
        OutgoingState::Accepted => {
            let present = if job.method.ends_with("/SendMessage") {
                p::SendMessageResponse::decode(job.response.as_slice())
                    .map_err(|_| SendError::Storage)?
                    .message
                    .is_some()
            } else {
                p::SendMediaResponse::decode(job.response.as_slice())
                    .map_err(|_| SendError::Storage)?
                    .message
                    .is_some()
            };
            if present {
                S::Accepted
            } else {
                S::AcceptedWithheld
            }
        }
        OutgoingState::AcceptedPending => S::Scheduled,
        _ => return Err(SendError::Conflict),
    };
    let schedule = tinkle_sdk_storage::authored_send_lane(&job.job_id) == Some("schedule");
    Ok(AuthoredSendSnapshot {
        operation_id: job.job_id.clone(),
        revision: job.revision,
        state,
        can_retry: matches!(state, S::Prepared | S::Unconfirmed | S::Transient),
        // A successful scheduled send is not evidence that its job is terminal.
        can_dismiss: state == S::Rejected
            || (!schedule && matches!(state, S::Accepted | S::AcceptedWithheld)),
    })
}

impl Sending<'_> {
    /// Inspect one lane without taking another lane's pending handoff as evidence.
    pub(crate) async fn local_authored(
        &self,
        owner: i64,
        target: p::Target,
        lane: String,
    ) -> Result<Option<AuthoredSendSnapshot>, SendError> {
        let scope = self.authored_scope(owner, &target).await?;
        let key = tinkle_sdk_schema::sync::target_key_for(
            target.kind.as_ref().ok_or(SendError::InvalidRequest)?,
        );
        let id = scope
            .store(move |s, p, source| {
                let mut ids = s.list_outgoing(p, source)?.into_iter().filter(|job| {
                    job.target_key == key
                        && tinkle_sdk_storage::authored_send_lane(&job.job_id)
                            == Some(lane.as_str())
                });
                let first = ids.next().map(|job| job.job_id);
                if ids.next().is_some() {
                    return Err(tinkle_sdk_storage::StorageError::IntentConflict);
                }
                Ok(first)
            })
            .await?;
        match id {
            Some(id) => snapshot(&Self::authored_job(&scope, target, id).await?).map(Some),
            None => Ok(None),
        }
    }

    /// A new gesture submits its own prepared row once. Never dispatch an earlier gesture.
    pub(crate) async fn submit_authored(
        &self,
        owner: i64,
        target: p::Target,
        input: AuthoredSendInput,
    ) -> Result<AuthoredSendSnapshot, SendError> {
        let scope = self.authored_scope(owner, &target).await?;
        let gesture = crate::publications::key().map_err(|_| SendError::Random)?;
        let pending = self
            .prepare_authored_send(owner, target, gesture, input)
            .await?;
        if pending.state != AuthoredSendState::Prepared || pending.revision != 0 {
            return Err(SendError::Conflict);
        }
        scope.check()?;
        let id = pending.operation_id;
        match self
            .resume_scoped(
                scope.clone(),
                id.clone(),
                SendRetry::Never,
                None,
                Some(pending.revision),
            )
            .await
        {
            Ok(job) => snapshot(&job),
            Err(SendError::Rpc(_)) => snapshot(&Self::authored_job(&scope, target, id).await?),
            Err(e) => Err(e),
        }
    }

    async fn authored_scope(
        &self,
        owner: i64,
        target: &p::Target,
    ) -> Result<Arc<Scope>, SendError> {
        crate::services::validate_target(Some(target))?;
        let scope = Scope::capture(self.client).await?;
        if owner <= 0 || scope.principal != format!("user:{owner}") {
            return Err(SendError::ScopeChanged);
        }
        Ok(scope)
    }

    async fn authored_job(
        scope: &Arc<Scope>,
        target: p::Target,
        id: String,
    ) -> Result<OutgoingJob, SendError> {
        if tinkle_sdk_storage::authored_send_lane(&id).is_none() {
            return Err(SendError::InvalidRequest);
        }
        let job = scope
            .store(move |s, p, source| {
                let job = s.outgoing(p, source, &id)?;
                if let Some(job) = &job {
                    s.check_authored_lane(p, job)?;
                }
                Ok(job)
            })
            .await?
            .ok_or(SendError::NotFound)?;
        let key = tinkle_sdk_schema::sync::target_key_for(
            target.kind.as_ref().ok_or(SendError::InvalidRequest)?,
        );
        if job.target_key != key {
            return Err(SendError::Conflict);
        }
        if job.job_id.contains(":legacy.") {
            legacy::verify_job(scope, &job).await?;
        }
        snapshot(&job)?;
        Ok(job)
    }

    /// `gesture_id` is retained by the caller across duplicate submissions of one send operation.
    /// This API does not adopt legacy platform records; hosts must complete that handoff first.
    pub async fn prepare_authored_send(
        &self,
        owner: i64,
        target: p::Target,
        gesture_id: String,
        input: AuthoredSendInput,
    ) -> Result<AuthoredSendSnapshot, SendError> {
        if gesture_id.is_empty()
            || gesture_id.len() > 80
            || !gesture_id
                .bytes()
                .all(|b| b.is_ascii_alphanumeric() || b == b'-')
        {
            return Err(SendError::InvalidRequest);
        }
        let scope = self.authored_scope(owner, &target).await?;
        let id = format!("authored:{}:{gesture_id}", input.lane());
        let lookup = id.clone();
        let old = scope
            .store(move |s, p, source| s.outgoing(p, source, &lookup))
            .await?;
        // Once frozen, a due date passing cannot invalidate exact-byte comparison of a repeat.
        if old.is_none() {
            if let AuthoredSendInput::ScheduledText { due, .. } = &input {
                let now = std::time::SystemTime::now()
                    .duration_since(std::time::UNIX_EPOCH)
                    .map_err(|_| SendError::InvalidRequest)?
                    .as_secs();
                if i64::from(*due) <= i64::try_from(now).map_err(|_| SendError::InvalidRequest)? {
                    return Err(SendError::InvalidRequest);
                }
            }
        }
        let job = self
            .enqueue_scoped(&scope, id, input.request(target, owner)?, false, None)
            .await?;
        let job = scope
            .store(move |s, p, _| {
                s.check_authored_lane(p, &job)?;
                Ok(job)
            })
            .await?;
        snapshot(&job)
    }

    /// Discovery reads SQLite, including a prepared job whose result never reached the host.
    pub async fn authored_sends(
        &self,
        owner: i64,
        target: p::Target,
    ) -> Result<Vec<AuthoredSendSnapshot>, SendError> {
        let scope = self.authored_scope(owner, &target).await?;
        let key = tinkle_sdk_schema::sync::target_key_for(
            target.kind.as_ref().ok_or(SendError::InvalidRequest)?,
        );
        let jobs = scope
            .store(move |s, p, source| s.list_outgoing(p, source))
            .await?;
        let mut result = Vec::new();
        for job in jobs.into_iter().filter(|j| {
            j.target_key == key && tinkle_sdk_storage::authored_send_lane(&j.job_id).is_some()
        }) {
            result.push(snapshot(
                &Self::authored_job(&scope, target, job.job_id).await?,
            )?);
        }
        Ok(result)
    }

    /// Explicit dispatch/retry uses only the original request, under the displayed revision CAS.
    pub async fn retry_authored_send(
        &self,
        owner: i64,
        target: p::Target,
        id: String,
        revision: i64,
        cancel: Option<crate::CancelToken>,
    ) -> Result<AuthoredSendSnapshot, SendError> {
        let scope = self.authored_scope(owner, &target).await?;
        let job = Self::authored_job(&scope, target, id.clone()).await?;
        if job.revision != revision || !snapshot(&job)?.can_retry {
            return Err(SendError::Conflict);
        }
        match self
            .resume_scoped(
                scope.clone(),
                id.clone(),
                SendRetry::ExactKeyedRequest,
                cancel,
                Some(revision),
            )
            .await
        {
            Ok(job) => snapshot(&job),
            Err(SendError::Rpc(_)) => snapshot(&Self::authored_job(&scope, target, id).await?),
            Err(error) => Err(error),
        }
    }

    /// Explicit terminal dismissal retains a scoped tombstone; an old gesture cannot rekey.
    pub async fn dismiss_authored_send(
        &self,
        owner: i64,
        target: p::Target,
        id: String,
        revision: i64,
    ) -> Result<(), SendError> {
        let scope = self.authored_scope(owner, &target).await?;
        let job = Self::authored_job(&scope, target, id).await?;
        if job.revision != revision || !snapshot(&job)?.can_dismiss {
            return Err(SendError::Conflict);
        }
        scope
            .store(move |s, p, _| s.dismiss_authored_send(p, &job))
            .await
    }
}
