use crate::{FfiError, TinkleClient};
use prost::Message;
use std::sync::Arc;
use tinkle_sdk::direct_calls::signals::{Effect, Lane};
use tinkle_sdk::direct_calls::{
    control::Terminal,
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
        let intent = match intent {
            DirectFinish::Cancel => Terminal::Cancel,
            DirectFinish::Decline => Terminal::Decline,
            DirectFinish::End => Terminal::End,
        };
        Ok(cmd
            .finish(call, intent, lane.as_ref().map(|v| &v.0))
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
