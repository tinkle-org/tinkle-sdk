//! Explicit single-job operations. Only an exact owned lookup grants the next action.
use super::*;
pub(crate) mod evidence;
use evidence::{Lifecycle, Observation, SCHEDULE_V1};

/// Last known job lifecycle, independent of history or current body visibility.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ScheduleJobState {
    Unknown,
    Pending,
    Processing,
    Delivered,
    Canceled,
    Failed,
}

/// Journaled changes are requests, not evidence that the service applied them.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ScheduleSnapshot {
    pub operation_id: String,
    pub revision: i64,
    pub state: ScheduleJobState,
    pub due: Option<i32>,
    pub requested_due: Option<i32>,
    pub cancel_requested: bool,
    pub can_change: bool,
    pub can_dismiss: bool,
}

#[derive(Clone, Copy)]
enum Command {
    Lookup,
    Cancel,
    Reschedule(i32),
}

const TERMINAL: i32 = -2;
const PENDING: i32 = -1;
const CANCEL: i32 = 0;

struct Schedule {
    job: OutgoingJob,
    key: i64,
    id: Option<i64>,
    position: Option<i64>,
    observation: Option<Observation>,
    intent: Option<i32>,
}

impl Schedule {
    fn snapshot(&self) -> Result<ScheduleSnapshot, SendError> {
        use ScheduleJobState::*;
        let state = match self.observation.as_ref().map(|o| o.state) {
            None => Unknown,
            Some(1) => Pending,
            Some(2) => Processing,
            Some(3) => Delivered,
            Some(4) => Canceled,
            Some(5) => Failed,
            _ => return Err(SendError::Conflict),
        };
        Ok(ScheduleSnapshot {
            operation_id: self.job.job_id.clone(),
            revision: self.job.revision,
            state,
            due: self
                .observation
                .as_ref()
                .and_then(|o| o.due)
                .map(seconds)
                .transpose()?,
            requested_due: self.intent.filter(|n| *n > 0),
            cancel_requested: self.intent == Some(CANCEL),
            can_change: self.intent == Some(PENDING) && state == Pending,
            can_dismiss: self.intent == Some(TERMINAL)
                && matches!(state, Delivered | Canceled | Failed),
        })
    }

    fn validate(&self, row: &Observation) -> Result<(), SendError> {
        seconds(row.due.ok_or(SendError::Conflict)?)?;
        if row.key != self.key
            || row.id <= 0
            || row.album.is_some()
            || self.id.is_some_and(|id| id != row.id)
            || !(1..=5).contains(&row.state)
            || row.position.is_some_and(|seq| seq <= 0 || row.state != 3)
            || self
                .position
                .is_some_and(|seq| row.state != 3 || row.position.is_some_and(|v| v != seq))
            || self.observation.as_ref().is_some_and(|old| {
                old.state >= 3 && (old.state != row.state || old.due != row.due)
                    || old.state == 2 && row.state == 1
            })
        {
            return Err(SendError::Conflict);
        }
        Ok(())
    }

    // A canceled waiter or a missing/malformed receipt leaves this revision consumed.
    async fn advance(
        &mut self,
        scope: &Arc<Scope>,
        intent: Option<i32>,
        row: Option<Observation>,
    ) -> Result<(), SendError> {
        let job = self.job.clone();
        let evidence = row.as_ref().map(encode);
        self.job = scope
            .store(move |s, p, _| s.advance_schedule(p, &job, intent, evidence.as_deref()))
            .await?;
        self.intent = intent;
        if row.is_some() {
            self.observation = row;
        }
        Ok(())
    }
}

fn encode(row: &Observation) -> Vec<u8> {
    let payload = Lifecycle {
        rows: vec![row.clone()],
    }
    .encode_to_vec();
    [SCHEDULE_V1, &payload].concat()
}

pub(crate) fn seconds(due: prost_types::Timestamp) -> Result<i32, SendError> {
    if due.nanos != 0 || due.seconds <= 0 {
        return Err(SendError::Conflict);
    }
    i32::try_from(due.seconds).map_err(|_| SendError::Conflict)
}

impl Sending<'_> {
    async fn schedule(
        &self,
        scope: &Arc<Scope>,
        owner: i64,
        target: p::Target,
        id: String,
    ) -> Result<Schedule, SendError> {
        if owner <= 0 || scope.principal != format!("user:{owner}") {
            return Err(SendError::ScopeChanged);
        }
        if tinkle_sdk_storage::authored_send_lane(&id) != Some("schedule") {
            return Err(SendError::InvalidRequest);
        }
        let legacy = id.contains(":legacy.");
        let (job, bytes, intent) = scope
            .store(move |s, p, source| {
                let job = s
                    .outgoing(p, source, &id)?
                    .ok_or(tinkle_sdk_storage::StorageError::IntentConflict)?;
                let (bytes, intent) = s.schedule_record(p, &job)?;
                Ok((job, bytes, intent))
            })
            .await?;
        let OutgoingRequest::Text(request) = receipt::original(&job)? else {
            return Err(SendError::Conflict);
        };
        if request.target != Some(target)
            || request.idempotency_key == 0
            || request.schedule_date.is_none()
        {
            return Err(SendError::Conflict);
        }
        // Reuse the protected import verifier, including cache and enrollment provenance.
        if legacy
            && !self
                .authored_sends(owner, target)
                .await?
                .iter()
                .any(|v| v.operation_id == job.job_id && v.revision == job.revision)
        {
            return Err(SendError::Conflict);
        }
        scope.check()?;
        let body = if matches!(
            job.state,
            OutgoingState::Accepted | OutgoingState::AcceptedPending
        ) {
            scope.retained_bodies(&job)?.0.into_iter().next()
        } else {
            None
        };
        let mut schedule = Schedule {
            job,
            key: request.idempotency_key,
            id: body.as_ref().map(|m| m.message_id),
            position: body.and_then(|m| m.accept_seq),
            observation: None,
            intent,
        };
        if let Some(bytes) = bytes {
            let rows =
                Lifecycle::decode(bytes.strip_prefix(SCHEDULE_V1).ok_or(SendError::Conflict)?)
                    .map_err(|_| SendError::Conflict)?
                    .rows;
            let [row] = rows.as_slice() else {
                return Err(SendError::Conflict);
            };
            schedule.validate(row)?;
            // Recovery can supersede a lost change reply without granting any action.
            // Only a pending job can still have an unresolved change.
            if row.state != p::ScheduleState::Pending as i32 {
                schedule.intent = schedule.intent.filter(|&v| v == TERMINAL);
            }
            schedule.id = Some(row.id);
            schedule.position = row.position.or(schedule.position);
            schedule.observation = Some(row.clone());
        }
        Ok(schedule)
    }

    /// Read only the local job, including an unresolved change across restart.
    pub async fn schedule_inspect(
        &self,
        owner: i64,
        target: p::Target,
        id: String,
    ) -> Result<ScheduleSnapshot, SendError> {
        let scope = Scope::capture(self.client).await?;
        self.schedule(&scope, owner, target, id).await?.snapshot()
    }

    /// Resolve the original signed key exactly once, never by enumerating jobs.
    pub async fn schedule_lookup(
        &self,
        owner: i64,
        target: p::Target,
        id: String,
        revision: i64,
    ) -> Result<ScheduleSnapshot, SendError> {
        self.schedule_command(owner, target, id, revision, Command::Lookup)
            .await
    }

    /// Cancel a displayed pending job. A separate lookup verifies terminal dismissal.
    pub async fn schedule_cancel(
        &self,
        owner: i64,
        target: p::Target,
        id: String,
        revision: i64,
    ) -> Result<ScheduleSnapshot, SendError> {
        self.schedule_command(owner, target, id, revision, Command::Cancel)
            .await
    }

    /// Change only the displayed pending job's future due time.
    pub async fn schedule_reschedule(
        &self,
        owner: i64,
        target: p::Target,
        id: String,
        revision: i64,
        due: i32,
    ) -> Result<ScheduleSnapshot, SendError> {
        self.schedule_command(owner, target, id, revision, Command::Reschedule(due))
            .await
    }

    async fn schedule_command(
        &self,
        owner: i64,
        target: p::Target,
        id: String,
        revision: i64,
        command: Command,
    ) -> Result<ScheduleSnapshot, SendError> {
        let _permit = SEND_ATTEMPTS.try_acquire().map_err(|_| SendError::Busy)?;
        let scope = Scope::capture(self.client).await?;
        let generation = self
            .client
            .session_state
            .generation()
            .filter(|g| scope.generation.as_ref().is_none_or(|b| Arc::ptr_eq(b, g)))
            .ok_or_else(|| {
                SendError::Rpc(TinkleError::NotConnected(
                    "connect before schedule action".into(),
                ))
            })?;
        let scope = scope.with_generation(generation);
        scope.check_action()?;
        let _flight = scope.flight(&id)?;
        let mut schedule = self.schedule(&scope, owner, target, id).await?;
        let snapshot = schedule.snapshot()?;
        if snapshot.revision != revision
            || !matches!(command, Command::Lookup) && !snapshot.can_change
        {
            return Err(SendError::Conflict);
        }
        let intent = match command {
            Command::Lookup => schedule.intent.filter(|n| *n >= 0),
            Command::Cancel => Some(CANCEL),
            Command::Reschedule(due) => {
                let now = std::time::SystemTime::now()
                    .duration_since(std::time::UNIX_EPOCH)
                    .map_err(|_| SendError::InvalidRequest)?
                    .as_secs();
                if !u64::try_from(due).is_ok_and(|v| v > now) || Some(due) == snapshot.due {
                    return Err(SendError::InvalidRequest);
                }
                Some(due)
            }
        };
        schedule.advance(&scope, intent, None).await?;
        scope.check_action()?;
        let caller = scope.caller();
        let api = caller.messages();
        let messages = match command {
            Command::Lookup => {
                api.get_scheduled_messages(p::GetScheduledMessagesRequest {
                    target: Some(target),
                    idempotency_keys: vec![schedule.key],
                    message_ids: vec![],
                })
                .await?
                .messages
            }
            Command::Cancel => {
                api.cancel_scheduled_messages(p::CancelScheduledMessagesRequest {
                    target: Some(target),
                    message_ids: vec![schedule.id.ok_or(SendError::Conflict)?],
                })
                .await?
                .messages
            }
            Command::Reschedule(due) => {
                let message_id = schedule.id.ok_or(SendError::Conflict)?;
                let edit = api
                    .edit_message(p::EditMessageRequest {
                        target: Some(target),
                        message_id,
                        schedule_date: Some(due),
                        ..Default::default()
                    })
                    .await?;
                let body = edit.message.ok_or(SendError::Conflict)?;
                if body.album_id.is_some()
                    || body.from_id != owner
                    || body.message_id != message_id
                    || body.target != Some(target)
                    || body.schedule_date != Some(due)
                    || body.scheduled_state() != p::MessageScheduledState::Pending
                    || body.accept_seq.is_some()
                {
                    return Err(SendError::Conflict);
                }
                let mut row = schedule.observation.clone().ok_or(SendError::Conflict)?;
                row.due = Some(prost_types::Timestamp {
                    seconds: i64::from(due),
                    nanos: 0,
                });
                scope.check_action()?;
                schedule.advance(&scope, Some(PENDING), Some(row)).await?;
                return schedule.snapshot();
            }
        };
        scope.check_action()?;
        let [descriptor] = messages.as_slice() else {
            return Err(SendError::Conflict);
        };
        if descriptor.target != Some(target) {
            return Err(SendError::Conflict);
        }
        let row = Observation {
            id: descriptor.message_id,
            key: descriptor.idempotency_key,
            album: descriptor.album_id,
            state: descriptor.state,
            due: descriptor.scheduled_at,
            position: descriptor
                .message
                .as_ref()
                .and_then(|m| m.accept_seq)
                .or(schedule.position),
        };
        schedule.validate(&row)?;
        let grant = if matches!(command, Command::Cancel) {
            if row.state != p::ScheduleState::Canceled as i32
                || row.due != schedule.observation.as_ref().and_then(|o| o.due)
            {
                return Err(SendError::Conflict);
            }
            None
        } else {
            match row.state {
                1 => Some(PENDING),
                2 => None,
                _ => Some(TERMINAL),
            }
        };
        schedule.advance(&scope, grant, Some(row)).await?;
        schedule.snapshot()
    }

    /// Retire only a terminal descriptor verified at the displayed revision.
    pub async fn schedule_dismiss(
        &self,
        owner: i64,
        target: p::Target,
        id: String,
        revision: i64,
    ) -> Result<(), SendError> {
        let scope = Scope::capture(self.client).await?;
        let _flight = scope.flight(&id)?;
        let schedule = self.schedule(&scope, owner, target, id).await?;
        if schedule.job.revision != revision || !schedule.snapshot()?.can_dismiss {
            return Err(SendError::Conflict);
        }
        let bytes = encode(schedule.observation.as_ref().ok_or(SendError::Conflict)?);
        scope
            .store(move |s, p, _| s.dismiss_schedule(p, &schedule.job, &bytes))
            .await
    }
}
