//! Presentation admission is distinct from local capture consent. A list may
//! withdraw a grant but can never recreate it, even for the same presenter.
use crate::{
    call_updates::{Scope, Watch},
    Client, TinkleError,
};
use p::{call_presentation_endpoint::Endpoint, call_reference::Kind};
use std::sync::Mutex;
use tinkle_sdk_schema::proto as p;

#[derive(Clone, PartialEq, Eq)]
pub struct Share {
    pub id: String,
    pub participant_id: Option<i64>,
    pub presenter_id: i64,
}

#[derive(Default)]
struct State {
    revision: u64,
    rows: Vec<Share>,
    admissions: Vec<(String, i64, i32)>,
    spent: std::collections::HashSet<String>,
    listed: Option<Watch>,
    local: Option<(String, Watch)>,
    blocked: bool,
}

#[derive(Default)]
pub(crate) struct Presentations {
    state: Mutex<State>,
    writer: tokio::sync::Mutex<()>,
}
fn stale() -> TinkleError {
    TinkleError::Sync("presentation changed".into())
}
fn kind(endpoint: &Endpoint) -> Kind {
    match endpoint {
        Endpoint::Group(s) => Kind::GroupCallId(s.group_call_id),
        Endpoint::Direct(s) => Kind::CallId(s.call_id),
    }
}
impl Presentations {
    pub(crate) fn withhold(&self) {
        if let Ok(mut s) = self.state.lock() {
            s.blocked = true;
            s.listed = None;
        }
    }
    pub(crate) fn share_for(&self, participant: i64) -> Option<String> {
        let state = self.state.lock().ok()?;
        state
            .rows
            .iter()
            .find(|r| r.participant_id == Some(participant))
            .map(|r| r.id.clone())
    }
    pub(crate) fn permits(&self, participant: i64, id: &str, local: bool) -> bool {
        self.state.lock().is_ok_and(|s| {
            s.listed.as_ref().is_some_and(|w| w.check().is_ok())
                && s.rows
                    .iter()
                    .any(|v| v.id == id && v.participant_id.unwrap_or_default() == participant)
                && (!local
                    || !s.blocked
                        && s.local
                            .as_ref()
                            .is_some_and(|(key, w)| key == id && w.check().is_ok()))
        })
    }

    pub(crate) async fn list(
        &self,
        client: &Client,
        endpoint: Endpoint,
        allowed: impl Fn(&p::CallPresentation) -> bool,
    ) -> Result<Vec<Share>, TinkleError> {
        let _writer = self.writer.try_lock().map_err(|_| stale())?;
        let call = kind(&endpoint);
        let socket = client.bound_send_generation().ok_or_else(stale)?;
        let guard = socket.call_visibility.watch(Scope::Shares(call));
        guard.check()?;
        self.state.lock().map_err(|_| stale())?.listed = None;
        let response = client
            .calls()
            .list_call_presentations(p::ListCallPresentationsRequest {
                call: Some(p::CallReference { kind: Some(call) }),
            })
            .await?;
        let mut rows = Vec::new();
        let mut admissions = Vec::new();
        for v in response.presentations {
            if !allowed(&v) {
                return Err(stale());
            }
            let t = v.started_at.ok_or_else(stale)?;
            admissions.push((v.presentation_id.clone(), t.seconds, t.nanos));
            rows.push(Share {
                id: v.presentation_id,
                participant_id: v.participant_id,
                presenter_id: v.presenter_user_id,
            });
        }
        rows.sort_by_key(|s| s.presenter_id);
        admissions.sort_unstable();
        guard.check()?;
        let mut s = self.state.lock().map_err(|_| stale())?;
        if response.revision < s.revision
            || response.revision == s.revision && (s.rows != rows || s.admissions != admissions)
            || rows.iter().any(|r| {
                s.spent.contains(&r.id) || s.rows.iter().any(|prior| prior.id == r.id && prior != r)
            })
            || admissions.iter().any(|a| {
                s.admissions
                    .iter()
                    .any(|prior| prior.0 == a.0 && prior != a)
            })
        {
            return Err(stale());
        }
        if s.local
            .as_ref()
            .is_some_and(|(id, _)| !rows.iter().any(|v| &v.id == id))
        {
            s.local = None
        }
        s.revision = response.revision;
        s.admissions = admissions;
        s.rows = rows.clone();
        s.listed = Some(guard);
        Ok(rows)
    }

    pub(crate) async fn start(
        &self,
        client: &Client,
        endpoint: Endpoint,
        consent: bool,
    ) -> Result<String, TinkleError> {
        let _writer = self.writer.try_lock().map_err(|_| stale())?;
        let id = crate::direct_calls::new_key(crate::direct_calls::millis()?);
        let socket = client.bound_send_generation().ok_or_else(stale)?;
        let guard = socket
            .call_visibility
            .watch(Scope::AdmittedShare(endpoint.clone(), id.clone()));
        guard.check()?;
        {
            let mut state = self.state.lock().map_err(|_| stale())?;
            if !consent || state.local.is_some() || state.spent.len() >= 256 {
                return Err(stale());
            }
            state.listed = None;
        }
        client
            .calls()
            .start_call_presentation(p::StartCallPresentationRequest {
                endpoint: Some(p::CallPresentationEndpoint {
                    endpoint: Some(endpoint),
                }),
                presentation_id: id.clone(),
            })
            .await?;
        guard.check()?;
        let mut s = self.state.lock().map_err(|_| stale())?;
        s.local = Some((id.clone(), guard));
        s.blocked = false;
        Ok(id)
    }

    pub(crate) async fn stop(
        &self,
        client: &Client,
        endpoint: Endpoint,
        id: String,
    ) -> Result<(), TinkleError> {
        let owner = client.check_owner_read(None)?;
        {
            let mut state = self.state.lock().map_err(|_| stale())?;
            if state.local.as_ref().is_none_or(|(key, _)| *key != id)
                && !state.rows.iter().any(|r| {
                    r.presenter_id == owner
                        && r.id == id
                        && r.participant_id
                            == match &endpoint {
                                Endpoint::Group(s) => Some(s.participant_id),
                                Endpoint::Direct(_) => None,
                            }
                })
            {
                return Err(stale());
            }
            if state.local.as_ref().is_some_and(|(key, _)| *key == id) {
                state.local = None
            }
            state.listed = None;
            if state.spent.len() < 256 {
                state.spent.insert(id.clone());
            }
        }
        client
            .calls()
            .stop_call_presentation(p::StopCallPresentationRequest {
                endpoint: Some(p::CallPresentationEndpoint {
                    endpoint: Some(endpoint),
                }),
                presentation_id: id,
            })
            .await?;
        Ok(())
    }
}
