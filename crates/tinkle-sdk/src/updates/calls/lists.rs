//! Terminal history is durable. Active calls are display-only observations of
//! the current Returning session, never requests to ring, negotiate or join.
use super::*;
use crate::call_updates::{Scope as Interest, Watch};
use crate::direct_calls::control::timestamp_ms;
use tinkle_sdk_storage::call_lists::{CallListScope, LocalActiveCall, LocalCallHistoryEntry};

struct Display {
    history: Option<Vec<LocalCallHistoryEntry>>,
    active: Option<Vec<LocalActiveCall>>,
    facts: Vec<Fact>,
}

impl Reader<'_> {
    pub(super) async fn history_pages(
        &mut self,
        mut page: p::ListCallHistoryResponse,
    ) -> Result<p::ListCallHistoryResponse, TinkleError> {
        let watch = self
            .client
            .call_generation
            .as_ref()
            .ok_or_else(invalid)?
            .call_visibility
            .watch(Interest::History);
        let mut seen = BTreeSet::new();
        let mut entries = Vec::new();
        loop {
            watch.check()?;
            if page.entries.len() > 100 || page.next_page_token.is_some() && page.entries.is_empty()
            {
                return Err(invalid());
            }
            entries.append(&mut page.entries);
            let Some(token) = page.next_page_token else {
                break;
            };
            // Reserve one of the 32 reads for active invitations. Never
            // publish a prefix as a complete authorized traversal.
            if !(1..=1024).contains(&token.len()) || !seen.insert(token.clone()) {
                return Err(invalid());
            }
            if seen.len() > 30 {
                // The recipient validator rejects any remaining continuation.
                // The display reader can still refresh the independent active list.
                return Ok(p::ListCallHistoryResponse {
                    entries: Vec::new(),
                    next_page_token: Some(token),
                });
            }
            page = self
                .read(
                    rpc::LIST_CALL_HISTORY,
                    &p::ListCallHistoryRequest {
                        page_size: Some(100),
                        page_token: Some(token),
                    },
                )
                .await?;
        }
        // Check ordering and duplicate identities across page boundaries.
        crate::call_updates::history_entries(&entries, self.owner)?;
        Ok(p::ListCallHistoryResponse {
            entries,
            next_page_token: None,
        })
    }

    async fn display_lists(
        &mut self,
        guard: &Watch,
        reading_history: &mut bool,
    ) -> Result<Display, TinkleError> {
        guard.check()?;
        let visibility = &self
            .client
            .call_generation
            .as_ref()
            .ok_or_else(invalid)?
            .call_visibility;
        let first = if visibility.list_available(true) {
            match self
                .read(
                    rpc::LIST_CALL_HISTORY,
                    &p::ListCallHistoryRequest {
                        page_size: Some(100),
                        page_token: None,
                    },
                )
                .await
            {
                Err(e) if e.code() == crate::ErrorCode::Unimplemented => {
                    visibility.unavailable(true);
                    None
                }
                result => Some(result?),
            }
        } else {
            None
        };
        let history = match first {
            Some(page) => {
                let all = self.history_pages(page).await?;
                if all.next_page_token.is_some() {
                    None
                } else {
                    Some(
                        all.entries
                            .into_iter()
                            .map(history_row)
                            .collect::<Result<Vec<_>, _>>()?,
                    )
                }
            }
            None => None,
        };
        guard.check()?;
        *reading_history = false;
        let mut display = Display {
            history,
            active: None,
            facts: Vec::new(),
        };
        if !visibility.list_available(false) {
            return Ok(display);
        }
        let active: p::ListActiveCallsResponse = match self
            .read(rpc::LIST_ACTIVE_CALLS, &p::ListActiveCallsRequest {})
            .await
        {
            Err(e) if e.code() == crate::ErrorCode::Unimplemented => {
                visibility.unavailable(false);
                return Ok(display);
            }
            result => result?,
        };
        if active.calls.len() > 100 {
            return Err(invalid());
        }
        let mut seen = BTreeSet::new();
        let mut current = Vec::new();
        let principal = format!("user:{}", self.owner);
        for call in active.calls {
            let fact = validation::direct(call, &principal)?;
            if fact.terminal || !seen.insert(call.call_id) {
                return Err(invalid());
            }
            let state = match fact.value {
                1 => "ringing",
                2 => "connecting",
                3 => "active",
                _ => return Err(invalid()),
            };
            let incoming = call.callee_id == self.owner;
            current.push(LocalActiveCall {
                id: call.call_id,
                peer_id: if incoming {
                    call.caller_id
                } else {
                    call.callee_id
                },
                incoming,
                state: state.into(),
                expires_at_millis: fact.expires_ms,
                video: call.requested_media == 2,
                relay_supported: call.profile == 1,
            });
            display.facts.push(fact);
        }
        guard.check()?;
        display.active = Some(current);
        Ok(display)
    }
}

fn history_row(row: p::CallHistoryEntry) -> Result<LocalCallHistoryEntry, TinkleError> {
    let (group, id) = match row.call.and_then(|r| r.kind).ok_or_else(invalid)? {
        Kind::CallId(id) => (false, id),
        Kind::GroupCallId(id) => (true, id),
    };
    let peer_id = match row.target.and_then(|t| t.kind).ok_or_else(invalid)? {
        p::target::Kind::UserId(id) | p::target::Kind::ChatId(id) => id,
    };
    let end = row.ended.ok_or_else(invalid)?;
    let reason = p::CallEndReason::try_from(end.reason).map_err(|_| invalid())?;
    let event = match row.direction {
        0 => "unknown",
        1 if reason == p::CallEndReason::NoAnswer => "missed",
        1 => "incoming",
        2 => "outgoing",
        3 => "group",
        _ => return Err(invalid()),
    };
    Ok(LocalCallHistoryEntry {
        id,
        group,
        peer_id,
        event: event.into(),
        ended_at_millis: timestamp_ms(end.ended_at.ok_or_else(invalid)?)?,
        duration_seconds: end.duration_seconds,
    })
}

impl Client {
    pub(super) async fn display_call_scope(
        &self,
        owner: i64,
    ) -> Result<CallListScope, TinkleError> {
        let socket = self.bound_transfer_generation().ok_or_else(invalid)?;
        let profile = socket.profile.get().ok_or_else(invalid)?;
        let incarnation = *socket.account_incarnation.get().ok_or_else(invalid)?;
        if profile.revoked.is_cancelled() || profile.owner != owner {
            return Err(invalid());
        }
        let account = profile.account_digest();
        let deployment = self.recipient_deployment().await?;
        self.cloud_db(move |db| {
            db.call_list_scope(&format!("user:{owner}"), &deployment, &account, incarnation)
        })
        .await
    }

    /// Only a validated deleted partition creates a tombstone. A missing row
    /// is cause to recheck, not evidence that this command deleted it.
    pub(crate) async fn commit_history_deletion(&self, bytes: &[u8]) -> Result<(), TinkleError> {
        let socket = self.bound_transfer_generation().ok_or_else(invalid)?;
        socket.call_visibility.refresh_lists();
        if socket.profile.get().is_none() {
            return Ok(());
        }
        let owner = self.check_owner_read(None)?;
        let reply = p::DeleteCallHistoryResponse::decode(bytes).map_err(|_| invalid())?;
        let references = |rows: Vec<p::CallReference>| {
            rows.into_iter()
                .map(|r| match r.kind {
                    Some(Kind::CallId(n)) => Ok((false, n)),
                    Some(Kind::GroupCallId(n)) => Ok((true, n)),
                    None => Err(invalid()),
                })
                .collect::<Result<Vec<_>, _>>()
        };
        let deleted = references(reply.deleted)?;
        let unavailable = references(reply.unavailable)?;
        let caller = self.background_clone();
        tokio::spawn(async move {
            let scope = caller.display_call_scope(owner).await?;
            let check = caller.background_clone();
            caller
                .cloud_db(move |db| {
                    let current = || check.check_owner_read(Some(owner)).is_ok();
                    scope.partition(db, &deleted, &unavailable, current)?;
                    // A concurrent sweep may have consumed the pre-write
                    // wake. Only fresh reads can replace withheld history.
                    if let Some(generation) = check.bound_transfer_generation() {
                        for &key in deleted.iter().chain(&unavailable) {
                            generation.call_visibility.quality.discard(key);
                        }
                        generation.call_visibility.refresh_lists();
                    }
                    Ok(())
                })
                .await
        })
        .await
        .map_err(|_| invalid())?
    }
}

#[derive(Default)]
pub(in crate::client::cloud) struct CallListSweep {
    loaded: bool,
    pub(in crate::client::cloud) truncated: bool,
    retry: Option<Instant>,
}

impl CallListSweep {
    pub(in crate::client::cloud) async fn turn(
        &mut self,
        client: &Client,
        pass: &Pass,
    ) -> Result<Status, TinkleError> {
        let socket = client.call_generation.as_ref().ok_or_else(invalid)?;
        let Some(profile) = socket.profile.get() else {
            return Ok(Status::CaughtUp);
        };
        if self.loaded && !socket.call_visibility.lists_pending() {
            return Ok(
                if socket.call_visibility.list_available(true)
                    && socket.call_visibility.list_available(false)
                {
                    Status::CaughtUp
                } else {
                    Status::Failed
                },
            );
        }
        if self.retry.is_some_and(|t| Instant::now() < t) {
            return Ok(Status::Failed);
        }
        let owner = client.check_owner_read(Some(profile.owner))?;
        if pass.principal != format!("user:{owner}")
            || socket.account_incarnation.get() != Some(&pass.incarnation)
        {
            return Err(invalid());
        }
        let session = client
            .session_state
            .preference_epoch(socket)
            .ok_or_else(invalid)?
            .0;
        let epoch = socket.call_visibility.list_epoch();
        socket.bind_display();
        let guard = socket.call_visibility.watch(Interest::History);
        let scope = client.display_call_scope(owner).await?;
        let read = async {
            let mut reader = Reader {
                client,
                owner,
                remaining: LIMIT,
            };
            let mut reading_history = true;
            let display = match reader.display_lists(&guard, &mut reading_history).await {
                Err(error)
                    if matches!(
                        error.code(),
                        crate::ErrorCode::PermissionDenied | crate::ErrorCode::Unauthenticated
                    ) && client.session_state.denied() =>
                {
                    client
                        .withdraw_denied_read(owner, move |db, current| {
                            scope.withdraw(db, reading_history, !reading_history, current)
                        })
                        .await?;
                    return Err(invalid());
                }
                result => result?,
            };
            self.truncated =
                display.history.is_none() && socket.call_visibility.list_available(true);
            let caller = client.background_clone();
            let original = socket.clone();
            let (live, _waiter) = tokio::sync::oneshot::channel::<()>();
            client
                .cloud_db(move |db| {
                    let current = || {
                        !live.is_closed()
                            && guard.check().is_ok()
                            && original.call_visibility.list_epoch() == epoch
                            && caller
                                .session_state
                                .preference_epoch(&original)
                                .is_some_and(|v| v.0 == session)
                            && caller.check_cloud_generation().is_ok()
                            && caller.check_owner_read(Some(owner)).is_ok()
                    };
                    if display.history.is_none() || display.active.is_none() {
                        scope.withdraw(
                            db,
                            display.history.is_none(),
                            display.active.is_none(),
                            current,
                        )?;
                    }
                    let active = display
                        .active
                        .as_deref()
                        .map(|rows| (session, rows, display.facts.as_slice()));
                    if display.history.is_some() || active.is_some() {
                        scope.commit_observed(db, display.history.as_deref(), active, current)?;
                    }
                    Ok(())
                })
                .await
        };
        if matches!(timeout(PAGE_TIME, read).await, Ok(Ok(()))) {
            socket.call_visibility.confirm_lists(epoch);
            self.loaded = true;
            self.retry = None;
            Ok(
                if socket.call_visibility.list_available(true)
                    && socket.call_visibility.list_available(false)
                {
                    Status::CaughtUp
                } else {
                    Status::Failed
                },
            )
        } else {
            client.check_cloud_generation()?;
            self.retry = Some(Instant::now() + RETRY);
            Ok(Status::Failed)
        }
    }
}
