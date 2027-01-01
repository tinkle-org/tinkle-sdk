//! Private feedback is independent of shared conversation items and call controls.
use crate::{
    call_updates::{Scope, Watch},
    Client, TinkleError,
};
use std::future::{poll_fn, Future};
use std::sync::Mutex;
use tinkle_sdk_schema::proto::{self as p, call_reference::Kind};

fn unavailable() -> TinkleError {
    TinkleError::Sync("call feedback unavailable".into())
}

// A queued sender must not outlive a competing deletion. Preserve structured
// transport codes without forwarding any server-provided diagnostic text.
async fn feedback<T>(
    watch: &Watch,
    request: impl Future<Output = Result<T, TinkleError>>,
) -> Result<T, TinkleError> {
    let mut request = std::pin::pin!(request);
    poll_fn(|cx| {
        watch.check()?;
        request.as_mut().poll(cx)
    })
    .await
    .map_err(|mut e| {
        if let TinkleError::Syntra(syntra_core::SyntraError::Rpc { message, .. }) = &mut e {
            *message = "call feedback unavailable".into();
        }
        e
    })
}

#[derive(Clone, Copy)]
pub struct TerminalCall {
    pub group: bool,
    pub id: i64,
}

impl TerminalCall {
    fn reference(self) -> p::CallReference {
        p::CallReference {
            kind: Some(if self.group {
                Kind::GroupCallId(self.id)
            } else {
                Kind::CallId(self.id)
            }),
        }
    }
}

/// Final aggregate from an admitted media endpoint. Never persisted or logged.
#[derive(Clone, Copy, Default)]
pub struct CallQuality {
    pub round_trip_ms: Option<u32>,
    pub packet_loss_per_mille: Option<u32>,
    pub jitter_ms: Option<u32>,
}

// Connection-local, single-use slots. Retain the consumed key so a duplicate
// provider callback cannot arm a second submission.
#[derive(Default)]
pub(crate) struct Measurements(Mutex<std::collections::HashMap<(bool, i64), Option<CallQuality>>>);

impl Measurements {
    pub(crate) fn record(
        &self,
        group: bool,
        id: i64,
        value: CallQuality,
    ) -> Result<(), TinkleError> {
        let CallQuality {
            round_trip_ms,
            packet_loss_per_mille,
            jitter_ms,
        } = value;
        if id <= 0
            || [round_trip_ms, packet_loss_per_mille, jitter_ms]
                .iter()
                .all(Option::is_none)
            || round_trip_ms.is_some_and(|n| n > 60000)
            || packet_loss_per_mille.is_some_and(|n| n > 1000)
            || jitter_ms.is_some_and(|n| n > 60000)
        {
            return Err(unavailable());
        }
        let mut slots = self.0.lock().map_err(|_| unavailable())?;
        if slots.len() >= 128 || slots.contains_key(&(group, id)) {
            return Err(unavailable());
        }
        slots.insert((group, id), Some(value));
        Ok(())
    }

    pub(crate) fn discard(&self, key: (bool, i64)) {
        let mut slots = self.0.lock().unwrap_or_else(|e| e.into_inner());
        if let Some(slot) = slots.get_mut(&key) {
            *slot = None;
        }
    }

    pub(crate) fn retire(&self) {
        let mut slots = self.0.lock().unwrap_or_else(|e| e.into_inner());
        for value in slots.values_mut() {
            *value = None;
        }
    }

    fn read(&self, call: TerminalCall, consume: bool) -> Option<CallQuality> {
        let mut slots = self.0.lock().ok()?;
        let slot = slots.get_mut(&(call.group, call.id))?;
        if consume {
            slot.take()
        } else {
            *slot
        }
    }
}

impl Client {
    /// One-based, local pages. A page belongs only to its returned revision.
    pub async fn local_call_page(
        &self,
        page: u32,
    ) -> Result<crate::chats::LocalCallLists, TinkleError> {
        if !(1..=63).contains(&page) {
            return Err(unavailable());
        }
        let mut lists = self.local_call_lists().await?;
        lists.history = lists.history.map(|rows| {
            rows.into_iter()
                .skip((page as usize - 1) * 50)
                .take(50)
                .collect()
        });
        Ok(lists)
    }

    async fn visible_terminal(&self, call: TerminalCall) -> Result<(), TinkleError> {
        if call.id <= 0
            || !self.local_call_lists().await?.history.is_some_and(|rows| {
                rows.iter()
                    .any(|r| r.id == call.id && r.group == call.group)
            })
        {
            return Err(unavailable());
        }
        Ok(())
    }

    /// True only for a confirmed deletion; unavailable never creates a floor.
    pub async fn remove_call_entry(
        &self,
        owner: i64,
        call: TerminalCall,
    ) -> Result<bool, TinkleError> {
        let client = self.own_dialog_scope(owner).await?;
        client.visible_terminal(call).await?;
        let reply = client
            .calls()
            .delete_call_history(p::DeleteCallHistoryRequest {
                calls: vec![call.reference()],
            })
            .await?;
        Ok(!reply.deleted.is_empty())
    }

    pub async fn rate_call(
        &self,
        owner: i64,
        call: TerminalCall,
        stars: u32,
    ) -> Result<(), TinkleError> {
        if !(1..=5).contains(&stars) {
            return Err(unavailable());
        }
        let client = self.own_dialog_scope(owner).await?;
        let socket = client.session_generation()?;
        let watch = socket.call_visibility.watch(Scope::History);
        client.visible_terminal(call).await?;
        watch.check()?;
        feedback(
            &watch,
            client.calls().set_call_rating(p::SetCallRatingRequest {
                call: Some(call.reference()),
                stars,
            }),
        )
        .await?;
        watch.check()?;
        client.visible_terminal(call).await?;
        watch.check()
    }

    /// Local availability only; neither a rating nor a read grants consent.
    pub async fn has_call_quality(&self, call: TerminalCall) -> Result<bool, TinkleError> {
        self.visible_terminal(call).await?;
        Ok(self
            .session_generation()
            .is_ok_and(|s| s.call_visibility.quality.read(call, false).is_some()))
    }

    pub async fn share_call_quality(
        &self,
        owner: i64,
        call: TerminalCall,
        consent: bool,
    ) -> Result<(), TinkleError> {
        let client = self.own_dialog_scope(owner).await?;
        let socket = client.session_generation()?;
        let watch = socket.call_visibility.watch(Scope::History);
        if !consent {
            socket
                .call_visibility
                .quality
                .discard((call.group, call.id));
            return Err(unavailable());
        }
        client.visible_terminal(call).await?;
        watch.check()?;
        let q = socket
            .call_visibility
            .quality
            .read(call, true)
            .ok_or_else(unavailable)?;
        feedback(
            &watch,
            client
                .calls()
                .submit_call_diagnostics(p::SubmitCallDiagnosticsRequest {
                    call: Some(call.reference()),
                    consent,
                    diagnostics: Some(p::CallDiagnostics {
                        round_trip_ms: q.round_trip_ms,
                        packet_loss_per_mille: q.packet_loss_per_mille,
                        jitter_ms: q.jitter_ms,
                    }),
                }),
        )
        .await?;
        watch.check()?;
        client.visible_terminal(call).await?;
        watch.check()
    }
}
