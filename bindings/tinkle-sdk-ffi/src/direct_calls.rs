use crate::{runtime::on_worker, FfiError, TinkleClient};
use prost::Message;
use std::sync::Arc;
use tinkle_sdk::direct_calls::signals::LocalSignal as DirectLocalSignal;
use tinkle_sdk::direct_calls::signals::{Effect, Lane};
use tinkle_sdk::direct_calls::{
    control::{timestamp_ms, Terminal},
    signals::{MediaChange, Report},
};
use tinkle_sdk_schema::proto as p;

#[derive(uniffi::Enum)]
pub enum DirectIntentCommand {
    ImportLegacy {
        dial: Option<Vec<u8>>,
        selected: Option<i64>,
    },
    Start {
        peer: i64,
        video: bool,
    },
    Recover,
    Selected,
    Answer {
        call: i64,
    },
    Release {
        call: i64,
    },
}
#[derive(uniffi::Enum)]
pub enum DirectHostEffect {
    Empty,
    RetryLater,
    ApplyOffer {
        position: u64,
        sdp: String,
    },
    ApplyAnswer {
        position: u64,
        sdp: String,
    },
    ApplyCandidate {
        position: u64,
        candidate: String,
        mid: Option<String>,
        line: Option<u32>,
        ufrag: String,
    },
    EndCandidates {
        position: u64,
        mid: Option<String>,
        line: Option<u32>,
        ufrag: String,
    },
}
#[derive(uniffi::Object)]
pub struct DirectSignalLane(Arc<Lane>);

#[derive(uniffi::Enum)]
pub enum DirectPhase {
    Ringing,
    Connecting,
    Active,
    Ended,
}

/// Display only. A shared call is never permission to use an endpoint.
#[derive(uniffi::Record)]
pub struct DirectCallResult {
    pub call_id: i64,
    pub revision: u64,
    pub peer_id: i64,
    pub outgoing: bool,
    pub video: bool,
    pub phase: DirectPhase,
    pub deadline_ms: Option<i64>,
    pub ended_at_ms: Option<i64>,
    pub duration_seconds: Option<u32>,
    pub reason: Option<DirectCallEndReason>,
}
impl DirectCallResult {
    fn project(owner: i64, row: p::Call) -> Result<Self, FfiError> {
        let summary = DirectCallSummary::project(row)?;
        let outgoing = summary.caller_id == owner;
        let mut result = Self {
            call_id: summary.call_id,
            revision: summary.revision,
            peer_id: if outgoing {
                summary.callee_id
            } else {
                summary.caller_id
            },
            outgoing,
            video: summary.requested_media == DirectCallMedia::Video,
            phase: DirectPhase::Active,
            deadline_ms: None,
            ended_at_ms: None,
            duration_seconds: None,
            reason: None,
        };
        match summary.state {
            DirectCallState::Ringing { expires_at_ms, .. } => {
                result.phase = DirectPhase::Ringing;
                result.deadline_ms = Some(expires_at_ms);
            }
            DirectCallState::Connecting { expires_at_ms, .. } => {
                result.phase = DirectPhase::Connecting;
                result.deadline_ms = Some(expires_at_ms);
            }
            DirectCallState::Active { .. } => {}
            DirectCallState::Ended {
                reason,
                ended_at_ms,
                duration_seconds,
            } => {
                result.phase = DirectPhase::Ended;
                result.ended_at_ms = ended_at_ms;
                result.duration_seconds = duration_seconds;
                result.reason = Some(reason);
            }
        }
        Ok(result)
    }
}
#[derive(uniffi::Enum)]
pub enum DirectFinish {
    Cancel,
    Decline,
    End,
}
impl From<DirectFinish> for Terminal {
    fn from(intent: DirectFinish) -> Self {
        match intent {
            DirectFinish::Cancel => Self::Cancel,
            DirectFinish::Decline => Self::Decline,
            DirectFinish::End => Self::End,
        }
    }
}

#[derive(Debug, PartialEq, Eq, uniffi::Enum)]
pub enum DirectCallMedia {
    Voice,
    Video,
}

#[derive(Debug, PartialEq, Eq, uniffi::Record)]
pub struct DirectCallMediaState {
    pub microphone_enabled: bool,
    pub camera_enabled: bool,
}

impl From<p::CallMediaState> for DirectCallMediaState {
    fn from(media: p::CallMediaState) -> Self {
        Self {
            microphone_enabled: media.microphone_enabled,
            camera_enabled: media.camera_enabled,
        }
    }
}

#[derive(Debug, PartialEq, Eq, uniffi::Enum)]
pub enum DirectCallEndReason {
    Undisclosed,
    Completed,
    Declined,
    Cancelled,
    NoAnswer,
    Busy,
    Failed,
    Unknown,
}

#[derive(Debug, PartialEq, Eq, uniffi::Enum)]
pub enum DirectCallState {
    Ringing {
        expires_at_ms: i64,
        received_at_ms: Option<i64>,
    },
    Connecting {
        expires_at_ms: i64,
        accepted_at_ms: Option<i64>,
    },
    Active {
        started_at_ms: Option<i64>,
    },
    Ended {
        reason: DirectCallEndReason,
        ended_at_ms: Option<i64>,
        duration_seconds: Option<u32>,
    },
}

#[derive(PartialEq, Eq, uniffi::Record)]
pub struct DirectCallSummary {
    pub call_id: i64,
    pub revision: u64,
    pub caller_id: i64,
    pub callee_id: i64,
    pub requested_media: DirectCallMedia,
    pub created_at_ms: Option<i64>,
    pub caller_media: Option<DirectCallMediaState>,
    pub callee_media: Option<DirectCallMediaState>,
    pub state: DirectCallState,
}

fn invalid_call() -> FfiError {
    FfiError::Codec("invalid direct call".into())
}

impl DirectCallSummary {
    fn project(row: p::Call) -> Result<Self, FfiError> {
        use p::{call::State, CallEndReason as Reason, CallMediaKind};
        let requested_media = match CallMediaKind::try_from(row.requested_media) {
            Ok(CallMediaKind::Voice) => DirectCallMedia::Voice,
            Ok(CallMediaKind::Video) => DirectCallMedia::Video,
            _ => return Err(invalid_call()),
        };
        let state = match row.state.ok_or_else(invalid_call)? {
            State::Ringing(r) => {
                let expiry = r.expires_at.ok_or_else(invalid_call)?;
                DirectCallState::Ringing {
                    expires_at_ms: timestamp_ms(expiry)?,
                    received_at_ms: r.received_at.map(timestamp_ms).transpose()?,
                }
            }
            State::Connecting(c) => {
                let expiry = c.expires_at.ok_or_else(invalid_call)?;
                DirectCallState::Connecting {
                    expires_at_ms: timestamp_ms(expiry)?,
                    accepted_at_ms: c.accepted_at.map(timestamp_ms).transpose()?,
                }
            }
            State::Active(a) => DirectCallState::Active {
                started_at_ms: a.started_at.map(timestamp_ms).transpose()?,
            },
            State::Ended(e) => DirectCallState::Ended {
                reason: match Reason::try_from(e.reason) {
                    Ok(Reason::Unspecified) => DirectCallEndReason::Undisclosed,
                    Ok(Reason::Completed) => DirectCallEndReason::Completed,
                    Ok(Reason::Declined) => DirectCallEndReason::Declined,
                    Ok(Reason::Cancelled) => DirectCallEndReason::Cancelled,
                    Ok(Reason::NoAnswer) => DirectCallEndReason::NoAnswer,
                    Ok(Reason::Busy) => DirectCallEndReason::Busy,
                    Ok(Reason::Failed) => DirectCallEndReason::Failed,
                    Err(_) => DirectCallEndReason::Unknown,
                },
                ended_at_ms: e.ended_at.map(timestamp_ms).transpose()?,
                duration_seconds: e.duration_seconds,
            },
        };
        let ended = matches!(state, DirectCallState::Ended { .. });
        Ok(Self {
            call_id: row.call_id,
            revision: row.revision,
            caller_id: row.caller_id,
            callee_id: row.callee_id,
            requested_media,
            created_at_ms: row.created_at.map(timestamp_ms).transpose()?,
            caller_media: row.caller_media.filter(|_| !ended).map(Into::into),
            callee_media: row.callee_media.filter(|_| !ended).map(Into::into),
            state,
        })
    }
}

#[derive(uniffi::Enum)]
pub enum DirectObservation {
    Microphone,
    Camera,
    Stopped,
    Reconcile,
}
#[derive(uniffi::Object)]
pub struct DirectMediaReport {
    lane: Arc<DirectSignalLane>,
    report: Arc<Report>,
    used: std::sync::atomic::AtomicBool,
}
#[uniffi::export(async_runtime = "tokio")]
impl DirectMediaReport {
    pub async fn submit(&self) -> Result<(), FfiError> {
        if self.used.swap(true, std::sync::atomic::Ordering::AcqRel) {
            return Err(malformed());
        }
        let lane = self.lane.clone();
        let report = self.report.clone();
        on_worker(async move { Ok(lane.0.deliver(&report).await?) }).await
    }
    pub fn stop_required(&self) -> bool {
        self.lane.0.stop_required(&self.report)
    }
}
fn malformed() -> FfiError {
    FfiError::Codec("invalid direct effect".into())
}

#[uniffi::export(async_runtime = "tokio")]
impl TinkleClient {
    pub async fn dial_direct_call(
        &self,
        owner: i64,
        peer: i64,
        video: bool,
    ) -> Result<DirectCallResult, FfiError> {
        let cmd = self.core_client().direct_commands(owner).await?;
        on_worker(async move {
            DirectCallResult::project(
                owner,
                cmd.while_active(cmd.dial_summary(peer, video)).await?,
            )
        })
        .await
    }
    pub async fn accept_direct_call(
        &self,
        owner: i64,
        call: i64,
    ) -> Result<DirectCallResult, FfiError> {
        let cmd = self.core_client().direct_commands(owner).await?;
        on_worker(async move { DirectCallResult::project(owner, cmd.answer_summary(call).await?) })
            .await
    }
    pub async fn resume_direct_call(
        &self,
        owner: i64,
    ) -> Result<Option<DirectCallResult>, FfiError> {
        let cmd = self.core_client().direct_commands(owner).await?;
        on_worker(async move {
            cmd.while_active(cmd.resume_selected())
                .await?
                .map(|row| DirectCallResult::project(owner, row))
                .transpose()
        })
        .await
    }
    pub async fn decline_direct_call(
        &self,
        owner: i64,
        call: i64,
    ) -> Result<DirectCallResult, FfiError> {
        let cmd = self.core_client().direct_commands(owner).await?;
        on_worker(async move {
            DirectCallResult::project(
                owner,
                cmd.while_active(cmd.finish(call, Terminal::Decline, None))
                    .await?,
            )
        })
        .await
    }
    pub async fn cancel_direct_call(
        &self,
        owner: i64,
        call: i64,
    ) -> Result<DirectCallResult, FfiError> {
        let cmd = self.core_client().direct_commands(owner).await?;
        on_worker(async move {
            DirectCallResult::project(
                owner,
                cmd.while_active(cmd.finish(call, Terminal::Cancel, None))
                    .await?,
            )
        })
        .await
    }
    pub async fn hang_up_direct_call(
        &self,
        owner: i64,
        call: i64,
    ) -> Result<DirectCallResult, FfiError> {
        let cmd = self.core_client().direct_commands(owner).await?;
        on_worker(async move {
            DirectCallResult::project(owner, cmd.while_active(cmd.hang_up(call)).await?)
        })
        .await
    }
    pub async fn discover_direct_call_summary(
        &self,
        owner: i64,
        exact: Option<i64>,
        known: Option<i64>,
    ) -> Result<Option<DirectCallSummary>, FfiError> {
        if owner <= 0 || exact.is_some_and(|id| id <= 0) || known.is_some_and(|id| id <= 0) {
            return Err(invalid_call());
        }
        let cmd = self.core_client().direct_commands(owner).await?;
        on_worker(async move {
            cmd.while_active(cmd.discover(exact, known))
                .await?
                .map(DirectCallSummary::project)
                .transpose()
        })
        .await
    }

    pub async fn finish_direct_call(
        &self,
        owner: i64,
        call: i64,
        intent: DirectFinish,
        lane: Option<Arc<DirectSignalLane>>,
    ) -> Result<DirectCallSummary, FfiError> {
        if owner <= 0 || call <= 0 || (!matches!(intent, DirectFinish::End) && lane.is_some()) {
            return Err(invalid_call());
        }
        let cmd = self.core_client().direct_commands(owner).await?;
        on_worker(async move {
            let lane = lane.as_deref().map(|l| l.0.as_ref());
            if let Some(lane) = lane {
                if !lane.on_socket(&cmd) {
                    return Err(invalid_call());
                }
                lane.previous(owner, call)?;
            }
            let row = cmd
                .while_active(cmd.finish(call, intent.into(), lane))
                .await?;
            DirectCallSummary::project(row)
        })
        .await
    }

    pub async fn discover_direct_call(
        &self,
        owner: i64,
        exact: Option<i64>,
        known: Option<i64>,
    ) -> Result<Option<Vec<u8>>, FfiError> {
        Ok(self
            .core_client()
            .direct_commands(owner)
            .await?
            .discover(exact, known)
            .await?
            .map(|row| row.encode_to_vec()))
    }
    pub async fn finish_direct(
        &self,
        owner: i64,
        call: i64,
        intent: DirectFinish,
        lane: Option<Arc<DirectSignalLane>>,
    ) -> Result<Vec<u8>, FfiError> {
        let cmd = self.core_client().direct_commands(owner).await?;
        Ok(cmd
            .finish(call, intent.into(), lane.as_ref().map(|v| v.0.as_ref()))
            .await?
            .encode_to_vec())
    }
    pub async fn direct_intent(
        &self,
        owner: i64,
        command: DirectIntentCommand,
    ) -> Result<Option<i64>, FfiError> {
        use DirectIntentCommand::*;
        let c = self.core_client().direct_commands(owner).await?;
        Ok(match command {
            ImportLegacy { dial, selected } => {
                c.import(dial, selected).await?;
                None
            }
            Start { peer, video } => Some(c.start(peer, video).await?),
            Recover => c.recover().await?,
            Selected => c.selected().await?,
            Answer { call } => {
                c.answer(call).await?;
                None
            }
            Release { call } => {
                c.release(call).await?;
                None
            }
        })
    }
    pub async fn direct_signal_lane(
        &self,
        owner: i64,
        call: i64,
        previous: Option<Arc<DirectSignalLane>>,
        repair: bool,
    ) -> Result<Option<Arc<DirectSignalLane>>, FfiError> {
        let c = self.core_client().direct_commands(owner).await?;
        let old = previous
            .as_ref()
            .map(|lane| lane.0.previous(owner, call))
            .transpose()?;
        // A retired socket cannot keep its engine even when GetConnection returns the same key.
        let repair = repair || previous.as_ref().is_some_and(|p| !p.0.on_socket(&c));
        on_worker(async move {
            Ok(c.prepare_lane(call, old, repair)
                .await?
                .map(Lane::attach)
                .transpose()?
                .map(|lane| Arc::new(DirectSignalLane(lane))))
        })
        .await
    }
}
#[uniffi::remote(Enum)]
enum DirectLocalSignal {
    Offer {
        sdp: String,
    },
    Answer {
        sdp: String,
    },
    Candidate {
        candidate: String,
        mid: Option<String>,
        line: u32,
    },
    Gathered,
}
#[derive(uniffi::Object)]
pub struct DirectEffectReceipt {
    lane: Arc<DirectSignalLane>,
    position: u64,
    resolved: std::sync::atomic::AtomicBool,
}

/// Dropping a waiter while the worker owns the cursor leaves it unclear
/// whether an engine effect was issued or already accepted.
struct PendingEffect<'a>(Option<&'a DirectSignalLane>);
impl Drop for PendingEffect<'_> {
    fn drop(&mut self) {
        if let Some(lane) = self.0 {
            lane.retire();
        }
    }
}

impl Drop for DirectEffectReceipt {
    fn drop(&mut self) {
        if !*self.resolved.get_mut() {
            self.lane.retire();
        }
    }
}
#[uniffi::export(async_runtime = "tokio")]
impl DirectEffectReceipt {
    pub fn uncertain(&self) {
        if !self
            .resolved
            .swap(true, std::sync::atomic::Ordering::AcqRel)
        {
            self.lane.retire();
        }
    }
    pub async fn applied(&self) -> Result<(), FfiError> {
        if self
            .resolved
            .swap(true, std::sync::atomic::Ordering::AcqRel)
        {
            return Err(malformed());
        }
        let mut pending = PendingEffect(Some(&self.lane));
        self.lane.accept_effect(self.position).await?;
        pending.0 = None;
        Ok(())
    }
}
#[derive(uniffi::Record)]
pub struct DirectDelivery {
    pub effect: DirectHostEffect,
    pub receipt: Option<Arc<DirectEffectReceipt>>,
}

#[uniffi::export(async_runtime = "tokio")]
impl DirectSignalLane {
    pub fn media_ticket(&self) -> Arc<crate::call_media::CallMediaTicket> {
        Arc::new(crate::call_media::CallMediaTicket(self.0.media_ticket()))
    }

    pub fn video_allowed(&self) -> bool {
        self.is_current() && self.0.video()
    }
    pub async fn send_local_signal(&self, signal: DirectLocalSignal) -> Result<(), FfiError> {
        let lane = self.0.clone();
        on_worker(async move { Ok(lane.send_local(signal).await?) }).await
    }
    pub async fn next_delivery(self: Arc<Self>) -> Result<DirectDelivery, FfiError> {
        let effect = {
            let mut pending = PendingEffect(Some(&self));
            let lane = self.0.clone();
            let result = on_worker(async move { Ok(lane.next_for_engine().await?) }).await;
            pending.0 = None;
            self.0.check()?;
            DirectHostEffect::project(result?)?
        };
        use DirectHostEffect::*;
        let receipt = match effect {
            Empty | RetryLater => None,
            ApplyOffer { position, .. }
            | ApplyAnswer { position, .. }
            | ApplyCandidate { position, .. }
            | EndCandidates { position, .. } => Some(Arc::new(DirectEffectReceipt {
                lane: self,
                position,
                resolved: Default::default(),
            })),
        };
        Ok(DirectDelivery { effect, receipt })
    }
    pub fn record_quality(
        &self,
        value: crate::chats::call_history::CallQuality,
    ) -> Result<(), FfiError> {
        Ok(self.0.record_quality(value)?)
    }
    pub async fn list_presentations(
        &self,
    ) -> Result<Vec<tinkle_sdk::presentations::Share>, FfiError> {
        let lane = self.0.clone();
        on_worker(async move { Ok(lane.list_presentations().await?) }).await
    }
    pub async fn start_presentation(&self, consent: bool) -> Result<String, FfiError> {
        let lane = self.0.clone();
        on_worker(async move { Ok(lane.start_presentation(consent).await?) }).await
    }
    pub fn permits_presentation(&self, id: String) -> bool {
        self.0.permits_presentation(&id)
    }
    pub async fn stop_presentation(&self, id: String) -> Result<(), FfiError> {
        let lane = self.0.clone();
        on_worker(async move { Ok(lane.stop_presentation(id).await?) }).await
    }
    pub fn media_observed(
        self: Arc<Self>,
        change: DirectObservation,
        microphone: bool,
        camera: bool,
    ) -> Result<Option<Arc<DirectMediaReport>>, FfiError> {
        let change = match change {
            DirectObservation::Microphone => MediaChange::Microphone,
            DirectObservation::Camera => MediaChange::Camera,
            DirectObservation::Stopped => MediaChange::Stopped,
            DirectObservation::Reconcile => MediaChange::Reconcile,
        };
        Ok(self
            .0
            .media_observed(change, microphone, camera)?
            .map(|report| {
                Arc::new(DirectMediaReport {
                    lane: self,
                    report: Arc::new(report),
                    used: Default::default(),
                })
            }))
    }
    pub async fn observe_connection(&self, state: i32) -> Result<(), FfiError> {
        let lane = self.0.clone();
        on_worker(async move { Ok(lane.observe_connection(state).await?) }).await
    }
    pub fn is_current(&self) -> bool {
        self.0.check().is_ok()
    }
    pub async fn report_media(
        &self,
        sequence: u64,
        microphone: bool,
        camera: bool,
    ) -> Result<(), FfiError> {
        Ok(self.0.report_media(sequence, microphone, camera).await?)
    }
    pub async fn report_connection(&self, sequence: u64, state: i32) -> Result<(), FfiError> {
        Ok(self.0.report_connection(sequence, state).await?)
    }
    pub fn retire(&self) {
        self.0.close()
    }
    pub fn offerer(&self) -> bool {
        self.0.caller()
    }
    pub fn configuration(&self) -> Result<Vec<u8>, FfiError> {
        Ok(self.0.connection()?)
    }
    pub async fn send_signal(&self, payload: Vec<u8>) -> Result<(), FfiError> {
        let lane = self.0.clone();
        on_worker(async move { Ok(lane.send(payload).await?) }).await
    }
    pub async fn accept_effect(&self, position: u64) -> Result<(), FfiError> {
        let lane = self.0.clone();
        on_worker(async move { Ok(lane.accepted(position).await?) }).await
    }
    pub async fn next_effect(&self) -> Result<DirectHostEffect, FfiError> {
        let lane = self.0.clone();
        let effect = on_worker(async move { Ok(lane.next().await?) }).await?;
        self.0.check()?;
        DirectHostEffect::project(effect)
    }
}

impl DirectHostEffect {
    fn project(effect: Effect) -> Result<Self, FfiError> {
        use p::call_signal_payload::Kind::*;
        use DirectHostEffect::*;
        Ok(match effect {
            Effect::Empty => Empty,
            Effect::RetryLater => RetryLater,
            Effect::Apply { position, payload } => match payload.kind.ok_or_else(malformed)? {
                Offer(sdp) => ApplyOffer { position, sdp },
                Answer(sdp) => ApplyAnswer { position, sdp },
                Candidate(c) => {
                    let t = c.target.ok_or_else(malformed)?;
                    ApplyCandidate {
                        position,
                        candidate: c.candidate,
                        mid: t.mid,
                        line: t.line,
                        ufrag: t.ufrag,
                    }
                }
                EndOfCandidates(t) => EndCandidates {
                    position,
                    mid: t.mid,
                    line: t.line,
                    ufrag: t.ufrag,
                },
            },
        })
    }
}

#[cfg(test)]
mod tests;
