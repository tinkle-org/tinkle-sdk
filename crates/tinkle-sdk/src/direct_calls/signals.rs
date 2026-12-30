//! Per-peer (not per-account) receive and send positions. A host completion can
//! consume only the one outstanding effect from this particular lane.
use super::{conflict, invalid, Commands, EndpointState};
use crate::TinkleError;
use prost::Message;
use std::sync::{
    atomic::{AtomicBool, AtomicU64, Ordering},
    Arc,
};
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
    video: bool,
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

/// A release, reselection or competing publication invalidates the original
/// preparation. Never recapture the current selection after a network wait.
struct Preparation<'a> {
    commands: &'a Commands,
    call: i64,
    revision: i64,
    peer: &'a AtomicU64,
    incarnation: u64,
}

impl Preparation<'_> {
    fn current(&self) -> Result<(), TinkleError> {
        self.commands.check_active()?;
        if self.peer.load(Ordering::Acquire) != self.incarnation {
            return Err(conflict());
        }
        Ok(())
    }

    async fn check(&self) -> Result<(), TinkleError> {
        self.current()?;
        let selection = self.commands.row().await?;
        if selection.revision != self.revision || selection.selected != Some(self.call) {
            return Err(conflict());
        }
        self.current()
    }

    fn advance(&mut self) -> Result<(), TinkleError> {
        self.current()?;
        let next = self.incarnation.checked_add(1).ok_or_else(conflict)?;
        self.peer
            .compare_exchange(self.incarnation, next, Ordering::AcqRel, Ordering::Acquire)
            .map_err(|_| conflict())?;
        self.incarnation = next;
        Ok(())
    }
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
        self.check_active()?;
        let socket = self.client.bound_send_generation().ok_or_else(conflict)?;
        let incarnation = socket.direct_peer.load(Ordering::Acquire);
        let selection = self.row().await?;
        if selection.selected != Some(call) || call <= 0 {
            return Err(invalid());
        }
        let mut preparation = Preparation {
            commands: &self,
            call,
            revision: selection.revision,
            peer: &socket.direct_peer,
            incarnation,
        };
        preparation.current()?;
        let api = self.client.calls();
        let row = api
            .get_call(p::GetCallRequest {
                selector: Some(p::get_call_request::Selector::CallId(call)),
            })
            .await?
            .call
            .ok_or_else(invalid)?;
        preparation.check().await?;
        if row.call_id != call || !super::valid_call_identity(&row, self.owner) {
            return Err(invalid());
        }
        super::control::check_endpoint_lifetime(&row)?;
        let read = || api.get_call_connection(p::GetCallConnectionRequest { call_id: call });
        let mut connection = read().await?.connection.ok_or_else(invalid)?;
        preparation.check().await?;
        let current = connection.session.clone().ok_or_else(invalid)?;
        if current.call_id != call || current.generation == 0 || current.session_id.is_empty() {
            return Err(invalid());
        }
        if let Some(old) = &previous {
            if old.call_id != call
                || old.generation == 0
                || old.session_id.is_empty()
                || current.generation < old.generation
                || current.generation == old.generation && current != *old
            {
                return Err(invalid());
            }
        }
        let restart = {
            let slot = socket.fresh_direct_call.lock().map_err(|_| conflict())?;
            preparation.current()?;
            if let Some((id, revision, state)) = slot
                .as_ref()
                .filter(|(_, rev, _)| *rev >= selection.revision)
            {
                if *id != call || *revision != selection.revision {
                    return Err(conflict());
                }
                match state {
                    EndpointState::Dial { peer, media }
                        if row.caller_id == self.owner
                            && row.callee_id == *peer
                            && row.requested_media == *media =>
                    {
                        false
                    }
                    EndpointState::Answer(before, accepted)
                        if super::follows(before, &row) && accepted == &current =>
                    {
                        false
                    }
                    EndpointState::Installed(before, issued)
                        if super::follows(before, &row)
                            && (current.generation > issued.generation
                                || &current == issued
                                    && previous.as_ref().is_none_or(|s| s == issued)) =>
                    {
                        if previous.as_ref() == Some(&current) && !repair {
                            return Ok(None);
                        }
                        current.generation == issued.generation
                    }
                    _ => return Err(conflict()),
                }
            } else {
                // A caller-supplied older session is not continuity. A restored
                // selection has no trusted receive or report cursors.
                true
            }
        };
        if restart || previous.as_ref() == Some(&current) && repair {
            super::control::check_endpoint_lifetime(&row)?;
            // Even cancellation after dispatch could leave the old generation
            // replaced. Retire it before the CAS, never restore or repeat it.
            preparation.advance()?;
            let restart = api
                .restart_call_connection(p::RestartCallConnectionRequest {
                    session: Some(current.clone()),
                })
                .await;
            preparation.check().await?;
            let issued = match restart {
                Ok(reply) => Some(
                    reply
                        .connection
                        .and_then(|c| c.session)
                        .ok_or_else(invalid)?,
                ),
                // A competing CAS or an ambiguous reply permits a current
                // private read, never a second restart or overriding a denial.
                Err(e)
                    if e.is_unknown_outcome()
                        || e.code() == syntra_core::ErrorCode::Aborted
                        || matches!(e, TinkleError::Codec(_)) =>
                {
                    None
                }
                Err(e) => return Err(e),
            };
            connection = read().await?.connection.ok_or_else(invalid)?;
            preparation.check().await?;
            if !connection.session.as_ref().is_some_and(|s| {
                s.call_id == call
                    && s.generation > current.generation
                    && !s.session_id.is_empty()
                    && issued.as_ref().is_none_or(|expected| expected == s)
            }) {
                return Err(invalid());
            }
        }
        let session = connection.session.clone().ok_or_else(invalid)?;
        let cfg = api.get_call_configuration(Default::default()).await?;
        preparation.check().await?;
        let limit = cfg.max_signal_bytes.min(1_048_576) as usize;
        super::control::check_endpoint_lifetime(&row)?;
        super::check_relays(&connection)?;
        if limit == 0 {
            return Err(invalid());
        }
        {
            let mut slot = socket.fresh_direct_call.lock().map_err(|_| conflict())?;
            preparation.advance()?;
            *slot = Some((
                call,
                selection.revision,
                EndpointState::Installed(row, session.clone()),
            ));
        }
        Ok(Some(Lane {
            incarnation: preparation.incarnation,
            media: Default::default(),
            caller_id: row.caller_id,
            callee_id: row.callee_id,
            video: row.requested_media == 2,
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
        if cam && !self.video {
            return Err(invalid());
        }
        self.media
            .lock()
            .map_err(|_| invalid())?
            .plan(change, mic, cam)
    }
    pub async fn deliver(&self, report: &Report) -> Result<(), TinkleError> {
        self.check()?;
        // Consume before the first await: losing the waiter is not permission
        // to resubmit an observation, even if no reply was received.
        self.media.lock().map_err(|_| invalid())?.claim(report)?;
        let result = self
            .send_media(report.sequence, report.mic, report.cam)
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
        self.send_connection(None, state).await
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
        if camera && !self.video {
            return Err(invalid());
        }
        self.media
            .lock()
            .map_err(|_| invalid())?
            .explicit(sequence)?;
        self.send_media(sequence, microphone, camera).await
    }
    async fn send_media(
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
        if self.media.lock().map_err(|_| invalid())?.sequence != sequence {
            return Err(conflict());
        }
        self.check()
    }
    pub async fn report_connection(&self, sequence: u64, state: i32) -> Result<(), TinkleError> {
        self.send_connection(Some(sequence), state).await
    }
    async fn send_connection(&self, sequence: Option<u64>, state: i32) -> Result<(), TinkleError> {
        self.check()?;
        if !(1..=4).contains(&state) {
            return Err(invalid());
        }
        let sequence = {
            let mut ledger = self.media.lock().map_err(|_| invalid())?;
            let next = match sequence {
                Some(n) if n > ledger.connection => n,
                Some(_) => return Err(invalid()),
                None => ledger.connection.checked_add(1).ok_or_else(invalid)?,
            };
            ledger.connection = next;
            next
        };
        self.commands
            .client
            .calls()
            .report_call_connection_state(p::ReportCallConnectionStateRequest {
                session: Some(self.session.clone()),
                sequence,
                state,
            })
            .await?;
        if self.media.lock().map_err(|_| invalid())?.connection != sequence {
            return Err(conflict());
        }
        self.check()
    }
    pub fn previous(&self, owner: i64, call: i64) -> Result<p::CallSession, TinkleError> {
        self.check()?;
        if self.commands.owner != owner || self.session.call_id != call {
            return Err(invalid());
        }
        Ok(self.session.clone())
    }
    pub fn close(&self) {
        self.closed.store(true, Ordering::Release);
        // Close also fences a preparation still waiting on this lane. Closing
        // an older handle must not advance the newer lane's incarnation.
        if let (Some(socket), Some(next)) = (
            self.commands.client.bound_send_generation(),
            self.incarnation.checked_add(1),
        ) {
            let _ = socket.direct_peer.compare_exchange(
                self.incarnation,
                next,
                Ordering::AcqRel,
                Ordering::Acquire,
            );
        }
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
        self.commands.check_active()
    }
    pub fn caller(&self) -> bool {
        self.caller_id == self.commands.owner
    }
    pub fn connection(&self) -> Result<Vec<u8>, TinkleError> {
        self.check()?;
        super::check_relays(&self.connection)?;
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
            Err(e) if transient(&e) || matches!(e, TinkleError::Codec(_)) => self.check(),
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
    lane: Arc<()>,
    sequence: u64,
    source: Option<usize>,
    mic: bool,
    cam: bool,
}
#[derive(Default)]
struct MediaLedger {
    // Identity is local to this exact lane, not an account, socket or sequence.
    lane: Arc<()>,
    connection: u64,
    sequence: u64,
    pending: Option<u64>,
    sources: [u64; 2],
    dirty: bool,
}
impl MediaLedger {
    fn claim(&mut self, report: &Report) -> Result<(), TinkleError> {
        if !Arc::ptr_eq(&self.lane, &report.lane) || self.pending != Some(report.sequence) {
            return Err(invalid());
        }
        self.pending = None;
        Ok(())
    }

    /// Explicit full-state observations share the managed media high-water mark.
    fn explicit(&mut self, sequence: u64) -> Result<(), TinkleError> {
        if sequence <= self.sequence {
            return Err(invalid());
        }
        self.sequence = sequence;
        self.sources = [sequence; 2];
        self.pending = None;
        self.dirty = false;
        Ok(())
    }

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
        self.pending = Some(self.sequence);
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
            lane: self.lane.clone(),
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
        Arc::ptr_eq(&self.lane, &r.lane)
            && r.source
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
