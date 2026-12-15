//! Per-peer (not per-account) receive and send positions. A host completion can
//! consume only the one outstanding effect from this particular lane.
use super::{invalid, Commands};
use crate::TinkleError;
use prost::Message;
use std::sync::atomic::{AtomicBool, Ordering};
use tinkle_sdk_schema::proto as p;
use tokio::sync::Mutex;

pub struct Lane {
    incarnation: u64,
    media: std::sync::Mutex<MediaLedger>,
    commands: Commands,
    connection: p::CallConnection,
    session: p::CallSession,
    caller_id: i64,
    callee_id: i64,
    limit: usize,
    closed: AtomicBool,
    cursor: Mutex<Cursor>,
}
#[derive(Default)]
struct Cursor {
    sent: u64,
    applied: u64,
    pending: Option<u64>,
    // Set before dispatch: dropping a future must not reuse this sequence for different bytes.
    outbound: Option<Vec<u8>>,
}
pub enum Effect {
    Empty,
    RetryLater,
    Apply {
        position: u64,
        payload: p::CallSignalPayload,
    },
}

impl Commands {
    /// A socket-local admission is consumed once. Restoring a selected ID cannot authorize
    /// resuming an engine with unknown cursors, even on the same account and device.
    pub async fn prepare_lane(
        self,
        call: i64,
        previous: Option<p::CallSession>,
        repair: bool,
    ) -> Result<Option<Lane>, TinkleError> {
        if self.selected().await? != Some(call) || call <= 0 {
            return Err(invalid());
        }
        let api = self.client.calls();
        let row = api
            .get_call(p::GetCallRequest {
                selector: Some(p::get_call_request::Selector::CallId(call)),
            })
            .await?
            .call
            .ok_or_else(invalid)?;
        if row.call_id != call
            || ![row.caller_id, row.callee_id].contains(&self.owner)
            || row.profile != 1
            || !matches!(
                row.state,
                Some(p::call::State::Connecting(_) | p::call::State::Active(_))
            )
        {
            return Err(invalid());
        }
        let read = || api.get_call_connection(p::GetCallConnectionRequest { call_id: call });
        let mut connection = read().await?.connection.ok_or_else(invalid)?;
        let current = connection.session.clone().ok_or_else(invalid)?;
        if current.call_id != call || current.generation == 0 || current.session_id.is_empty() {
            return Err(invalid());
        }
        if let Some(old) = &previous {
            if old.call_id != call
                || current.generation < old.generation
                || current.generation == old.generation && current != *old
            {
                return Err(invalid());
            }
            if old == &current && !repair {
                return Ok(None);
            }
        }
        let fresh = self
            .client
            .bound_send_generation()
            .ok_or_else(invalid)?
            .fresh_direct_call
            .compare_exchange(call, 0, Ordering::AcqRel, Ordering::Acquire)
            .is_ok();
        if previous.as_ref() == Some(&current) || previous.is_none() && !fresh {
            // A lost CAS response or competing restart is resolved by reading, never by a second CAS.
            let _ = api
                .restart_call_connection(p::RestartCallConnectionRequest {
                    session: Some(current.clone()),
                })
                .await;
            connection = read().await?.connection.ok_or_else(invalid)?;
            if !connection.session.as_ref().is_some_and(|s| {
                s.call_id == call && s.generation > current.generation && !s.session_id.is_empty()
            }) {
                return Err(invalid());
            }
        }
        let session = connection.session.clone().ok_or_else(invalid)?;
        let cfg = api.get_call_configuration(Default::default()).await?;
        let limit = cfg.max_signal_bytes.min(1_048_576) as usize;
        if !connection.relay_only || limit == 0 {
            return Err(invalid());
        }
        let incarnation = self
            .client
            .bound_send_generation()
            .ok_or_else(invalid)?
            .direct_peer
            .fetch_add(1, Ordering::AcqRel)
            .wrapping_add(1);
        Ok(Some(Lane {
            incarnation,
            media: Default::default(),
            caller_id: row.caller_id,
            callee_id: row.callee_id,
            commands: self,
            connection,
            session,
            limit,
            closed: AtomicBool::new(false),
            cursor: Default::default(),
        }))
    }
}
impl Lane {
    /// Reserve synchronously, in engine observation order, before launching any network work.
    pub fn media_observed(
        &self,
        change: MediaChange,
        mic: bool,
        cam: bool,
    ) -> Result<Option<Report>, TinkleError> {
        self.check()?;
        self.media
            .lock()
            .map_err(|_| invalid())?
            .plan(change, mic, cam)
    }
    pub async fn deliver(&self, report: &Report) -> Result<(), TinkleError> {
        let result = self
            .report_media(report.sequence, report.mic, report.cam)
            .await;
        self.media
            .lock()
            .map_err(|_| invalid())?
            .completed(report, result.is_ok());
        result
    }
    pub fn stop_required(&self, report: &Report) -> bool {
        self.media.lock().map_or(true, |m| m.stop_required(report))
    }
    pub async fn observe_connection(&self, state: i32) -> Result<(), TinkleError> {
        if !(1..=4).contains(&state) {
            return Err(invalid());
        }
        let seq = {
            let mut ledger = self.media.lock().map_err(|_| invalid())?;
            ledger.connection = ledger.connection.checked_add(1).ok_or_else(invalid)?;
            ledger.connection
        };
        self.report_connection(seq, state).await
    }
    pub fn on_socket(&self, commands: &Commands) -> bool {
        self.check().is_ok()
            && self
                .commands
                .client
                .bound_send_generation()
                .zip(commands.client.bound_send_generation())
                .is_some_and(|(a, b)| std::sync::Arc::ptr_eq(&a, &b))
    }
    pub(super) fn matches_call(&self, commands: &Commands, row: &p::Call) -> bool {
        self.commands.owner == commands.owner
            && self.session.call_id == row.call_id
            && self.caller_id == row.caller_id
            && self.callee_id == row.callee_id
            && self.on_socket(commands)
    }
    pub async fn report_media(
        &self,
        sequence: u64,
        microphone: bool,
        camera: bool,
    ) -> Result<(), TinkleError> {
        self.check()?;
        self.commands
            .client
            .calls()
            .set_call_media_state(p::SetCallMediaStateRequest {
                session: Some(self.session.clone()),
                sequence,
                state: Some(p::CallMediaState {
                    microphone_enabled: microphone,
                    camera_enabled: camera,
                }),
            })
            .await?;
        self.check()
    }
    pub async fn report_connection(&self, sequence: u64, state: i32) -> Result<(), TinkleError> {
        self.check()?;
        self.commands
            .client
            .calls()
            .report_call_connection_state(p::ReportCallConnectionStateRequest {
                session: Some(self.session.clone()),
                sequence,
                state,
            })
            .await?;
        self.check()
    }
    pub fn previous(&self, owner: i64, call: i64) -> Result<p::CallSession, TinkleError> {
        if self.commands.owner != owner || self.session.call_id != call {
            return Err(invalid());
        }
        Ok(self.session.clone())
    }
    pub fn close(&self) {
        self.closed.store(true, Ordering::Release)
    }
    pub fn check(&self) -> Result<(), TinkleError> {
        if self.closed.load(Ordering::Acquire)
            || !self
                .commands
                .client
                .bound_send_generation()
                .is_some_and(|socket| {
                    socket.direct_peer.load(Ordering::Acquire) == self.incarnation
                })
        {
            return Err(invalid());
        }
        self.commands.store.check().map_err(|_| super::conflict())
    }
    pub fn caller(&self) -> bool {
        self.caller_id == self.commands.owner
    }
    pub fn connection(&self) -> Result<Vec<u8>, TinkleError> {
        self.check()?;
        Ok(self.connection.encode_to_vec())
    }
    pub async fn send(&self, bytes: Vec<u8>) -> Result<(), TinkleError> {
        let mut c = self.cursor.lock().await;
        self.check()?;
        if bytes.len() > self.limit {
            return Err(invalid());
        }
        let payload = p::CallSignalPayload::decode(bytes.as_slice()).map_err(|_| invalid())?;
        use p::call_signal_payload::Kind::*;
        let valid = match payload.kind.as_ref() {
            Some(Offer(_)) => c.sent == 0 && self.caller(),
            Some(Answer(_)) => c.sent == 0 && !self.caller() && c.pending.is_some(),
            Some(Candidate(_) | EndOfCandidates(_)) => c.sent > 0,
            None => false,
        };
        if !valid || c.outbound.as_ref().is_some_and(|b| *b != bytes) {
            return Err(invalid());
        }
        let sequence = c.sent.checked_add(1).ok_or_else(invalid)?;
        c.outbound = Some(bytes);
        let req = p::SendCallSignalRequest {
            session: Some(self.session.clone()),
            sequence,
            payload: Some(payload),
        };
        let api = self.commands.client.calls();
        let result = match api.send_call_signal(req.clone()).await {
            Err(e) if transient(&e) => {
                self.check()?;
                api.send_call_signal(req).await?
            }
            r => r?,
        };
        self.check()?;
        if result.sequence != sequence {
            return Err(invalid());
        }
        c.sent = sequence;
        c.outbound = None;
        Ok(())
    }
    async fn ack(&self, position: u64) -> Result<(), TinkleError> {
        self.check()?;
        self.commands
            .client
            .calls()
            .acknowledge_call_signals(p::AcknowledgeCallSignalsRequest {
                session: Some(self.session.clone()),
                through_position: position,
            })
            .await?;
        self.check()
    }
    pub async fn next(&self) -> Result<Effect, TinkleError> {
        let mut c = self.cursor.lock().await;
        if c.pending.is_some() {
            return Err(invalid());
        }
        for _ in 0..3 {
            self.check()?;
            let page = match self
                .commands
                .client
                .calls()
                .list_call_signals(p::ListCallSignalsRequest {
                    session: Some(self.session.clone()),
                })
                .await
            {
                Err(e) if transient(&e) => continue,
                r => r?,
            };
            self.check()?;
            if page.acknowledged_through > c.applied || page.signals.len() > 256 {
                return Err(invalid());
            }
            let Some(first) = page.signals.into_iter().next() else {
                return if page.acknowledged_through == c.applied {
                    Ok(Effect::Empty)
                } else {
                    Err(invalid())
                };
            };
            let position = first.position;
            if page.acknowledged_through.checked_add(1) != Some(position)
                || first.session.as_ref() != Some(&self.session)
            {
                return Err(invalid());
            }
            if position <= c.applied {
                match self.ack(position).await {
                    Err(e) if transient(&e) => (),
                    r => r?,
                };
                continue;
            }
            let payload = first.payload.ok_or_else(invalid)?;
            let expiry = first.expires_at.ok_or_else(invalid)?;
            let now = SystemTimeNow::now()?;
            if expiry.seconds < 0
                || !(0..1_000_000_000).contains(&expiry.nanos)
                || (expiry.seconds, expiry.nanos) <= now
                || payload.encoded_len() > self.limit
            {
                return Err(invalid());
            }
            use p::call_signal_payload::Kind::*;
            if !match &payload.kind {
                Some(Offer(_)) => position == 1 && !self.caller(),
                Some(Answer(_)) => position == 1 && self.caller() && c.sent > 0,
                // The host cannot apply or acknowledge a candidate without its target.
                Some(Candidate(candidate)) => position > 1 && candidate.target.is_some(),
                Some(EndOfCandidates(_)) => position > 1,
                None => false,
            } {
                return Err(invalid());
            }
            c.pending = Some(position);
            return Ok(Effect::Apply { position, payload });
        }
        Ok(Effect::RetryLater)
    }
    pub async fn accepted(&self, position: u64) -> Result<(), TinkleError> {
        let mut c = self.cursor.lock().await;
        self.check()?;
        c.accept(position)?;
        // Retain applied before attempting ACK. On uncertainty next() re-lists and only re-ACKs.
        match self.ack(position).await {
            Err(e) if transient(&e) || matches!(e, TinkleError::Codec(_)) => Ok(()),
            r => r,
        }
    }
}
#[derive(Clone, Copy)]
pub enum MediaChange {
    Microphone,
    Camera,
    Stopped,
    Reconcile,
}
pub struct Report {
    sequence: u64,
    source: Option<usize>,
    mic: bool,
    cam: bool,
}
#[derive(Default)]
struct MediaLedger {
    connection: u64,
    sequence: u64,
    sources: [u64; 2],
    dirty: bool,
}
impl MediaLedger {
    fn plan(
        &mut self,
        change: MediaChange,
        mic: bool,
        cam: bool,
    ) -> Result<Option<Report>, TinkleError> {
        let source = match change {
            MediaChange::Microphone => Some(0),
            MediaChange::Camera => Some(1),
            MediaChange::Stopped => None,
            MediaChange::Reconcile if !self.dirty => return Ok(None),
            MediaChange::Reconcile => None,
        };
        self.sequence = self.sequence.checked_add(1).ok_or_else(invalid)?;
        if let Some(s) = source {
            self.sources[s] = self.sequence
        } else if matches!(change, MediaChange::Stopped) {
            if !mic {
                self.sources[0] = self.sequence
            }
            if !cam {
                self.sources[1] = self.sequence
            }
        }
        self.dirty = false;
        Ok(Some(Report {
            sequence: self.sequence,
            source,
            mic,
            cam,
        }))
    }
    fn completed(&mut self, r: &Report, ok: bool) {
        if r.sequence == self.sequence {
            // A rejected enable is not a retryable observation. Wait for the host's
            // actual stop before offering a corrected full-state report.
            self.dirty = !ok && !self.stop_required(r)
        }
    }
    fn stop_required(&self, r: &Report) -> bool {
        r.source
            .is_some_and(|s| self.sources[s] == r.sequence && [r.mic, r.cam][s])
    }
}
impl Cursor {
    fn accept(&mut self, n: u64) -> Result<(), TinkleError> {
        if self.pending != Some(n) || self.applied.checked_add(1) != Some(n) {
            return Err(invalid());
        }
        self.pending = None;
        self.applied = n;
        Ok(())
    }
}
struct SystemTimeNow;
impl SystemTimeNow {
    fn now() -> Result<(i64, i32), TinkleError> {
        let t = std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .map_err(|_| invalid())?;
        Ok((t.as_secs() as i64, t.subsec_nanos() as i32))
    }
}
fn transient(e: &TinkleError) -> bool {
    e.is_unknown_outcome()
        || matches!(
            e.code(),
            syntra_core::ErrorCode::Unavailable
                | syntra_core::ErrorCode::DeadlineExceeded
                | syntra_core::ErrorCode::ResourceExhausted
        )
}

#[cfg(test)]
mod tests {
    use super::*;
    #[test]
    fn direct_media_late_failure_does_not_stop_replacement_or_duplicate_correction() {
        let mut m = MediaLedger::default();
        let old = m.plan(MediaChange::Camera, false, true).unwrap().unwrap();
        let stop = m.plan(MediaChange::Camera, false, false).unwrap().unwrap();
        m.completed(&old, false);
        assert!(!m.stop_required(&old));
        m.completed(&stop, false);
        let correction = m
            .plan(MediaChange::Reconcile, false, false)
            .unwrap()
            .unwrap();
        assert_eq!(correction.sequence, 3);
        assert!(!correction.cam);
        assert!(m
            .plan(MediaChange::Reconcile, false, false)
            .unwrap()
            .is_none());
        m.completed(&correction, true);
        assert!(m
            .plan(MediaChange::Reconcile, false, false)
            .unwrap()
            .is_none());
    }
    #[test]
    fn direct_signal_receipt_requires_the_issued_effect() {
        let mut c = Cursor::default();
        assert!(c.accept(1).is_err());
        c.pending = Some(1);
        assert!(c.accept(2).is_err());
        assert_eq!(c.applied, 0);
        c.accept(1).unwrap();
        assert!(c.accept(1).is_err());
        assert_eq!(c.applied, 1);
    }
}
