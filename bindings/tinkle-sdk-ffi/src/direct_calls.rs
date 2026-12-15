use crate::{FfiError, TinkleClient};
use prost::Message;
use std::sync::Arc;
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
pub struct DirectSignalLane(Lane);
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
    report: Report,
    used: std::sync::atomic::AtomicBool,
}
#[uniffi::export(async_runtime = "tokio")]
impl DirectMediaReport {
    pub async fn submit(&self) -> Result<(), FfiError> {
        if self.used.swap(true, std::sync::atomic::Ordering::AcqRel) {
            return Err(malformed());
        }
        Ok(self.lane.0.deliver(&self.report).await?)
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
        cmd.while_active(cmd.discover(exact, known))
            .await?
            .map(DirectCallSummary::project)
            .transpose()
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
        let lane = lane.as_deref().map(|l| &l.0);
        let row = cmd
            .while_active(cmd.finish(call, intent.into(), lane))
            .await?;
        DirectCallSummary::project(row)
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
            .finish(call, intent.into(), lane.as_ref().map(|v| &v.0))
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
        Ok(c.prepare_lane(call, old, repair)
            .await?
            .map(|lane| Arc::new(DirectSignalLane(lane))))
    }
}
#[uniffi::export(async_runtime = "tokio")]
impl DirectSignalLane {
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
                    report,
                    used: Default::default(),
                })
            }))
    }
    pub async fn observe_connection(&self, state: i32) -> Result<(), FfiError> {
        Ok(self.0.observe_connection(state).await?)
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
        Ok(self.0.send(payload).await?)
    }
    pub async fn accept_effect(&self, position: u64) -> Result<(), FfiError> {
        Ok(self.0.accepted(position).await?)
    }
    pub async fn next_effect(&self) -> Result<DirectHostEffect, FfiError> {
        use p::call_signal_payload::Kind::*;
        use DirectHostEffect::*;
        Ok(match self.0.next().await? {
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
