//! One bounded repair at a time inside the Returning session supervisor.
use super::*;
use crate::chats::{
    engagement,
    participants::{public_poll, subject, Projection},
};
use std::collections::HashMap;
use tinkle_sdk_schema::methods::messagesservice as rpc;
use tinkle_sdk_storage::participants::{Position as Scan, Repair};

const PAGE_SIZE: i32 = 100;
const MAX_PAGES: usize = 4;

fn denied(e: &TinkleError) -> bool {
    matches!(
        e,
        TinkleError::Syntra(syntra_core::SyntraError::Rpc {
            code: syntra_core::ErrorCode::PermissionDenied
                | syntra_core::ErrorCode::Unauthenticated
                | syntra_core::ErrorCode::NotFound,
            ..
        })
    )
}

impl Client {
    pub(super) async fn run_participants(&self) -> Result<(), TinkleError> {
        let owner = self.check_owner_read(None)?;
        let deployment = self.recipient_deployment().await?;
        let checked = rand::random();
        let mut after = Scan::default();
        loop {
            self.check_owner_read(Some(owner))?;
            let scope = deployment.clone();
            let (jobs, next) = self
                .cloud_db(move |db| {
                    db.participant_repairs(&format!("user:{owner}"), &scope, checked, &after)
                })
                .await?;
            if !jobs.is_empty() {
                self.discover_missing_polls(owner, &jobs).await?;
                // Committed catch-up already owns discovery for its replayed bodies.
                let discover = self.foreground_sync_enabled() && !self.committed_sync_enabled();
                let _ = self.repair_participants(owner, jobs, discover).await;
            }
            let pause = if next.is_some() {
                Duration::from_millis(100)
            } else {
                RETRY
            };
            after = next.unwrap_or_default();
            sleep(pause).await;
        }
    }

    pub(super) async fn repair_participants(
        &self,
        owner: i64,
        jobs: Vec<Repair>,
        discover: bool,
    ) -> Result<(), TinkleError> {
        // Only foreground sync owns broad discovery. Ordinary supervision repairs
        // disclosed collections, not every plain message with no reaction field.
        let bodies: Vec<_> = jobs
            .into_iter()
            .filter_map(|job| {
                let m = subject(&job, owner)?;
                (m.reactions.is_some()
                    || public_poll(&m).is_some()
                    || (discover && engagement::poll(&m).is_none()))
                .then_some((Arc::new(job), m))
            })
            .collect();
        let Some((_, first)) = bodies.first() else {
            return Ok(());
        };
        let target = first.target;
        // Batch only missing summaries. Never let an unversioned result replace a
        // body summary, nor make poll identity reads depend on a reaction request.
        let missing = |m: &p::Message| m.reactions.is_none() && engagement::poll(m).is_none();
        let ids: Vec<_> = bodies
            .iter()
            .filter(|(_, m)| missing(m))
            .map(|(_, m)| m.message_id)
            .collect();
        let mut summaries = HashMap::new();
        if !ids.is_empty() {
            let req = p::BatchGetMessageReactionsRequest {
                target,
                message_ids: ids,
            };
            self.check_owner_read(Some(owner))?;
            match self
                .update_rpc(rpc::BATCH_GET_MESSAGE_REACTIONS, &req)
                .await
            {
                Ok(bytes) => {
                    let batch = p::BatchGetMessageReactionsResponse::decode(bytes.as_slice())
                        .map_err(|_| invalid())?;
                    for mut s in batch.reactions {
                        s.recent_reactions.clear();
                        if !req.message_ids.contains(&s.message_id)
                            || summaries.insert(s.message_id, s).is_some()
                        {
                            return Err(invalid());
                        }
                    }
                }
                Err(e) if denied(&e) => {
                    // Hand off every requested ID together, before an unrelated job
                    // can fail its ACTIVE check or a sibling can cancel this turn.
                    let requested = bodies
                        .iter()
                        .filter(|(_, m)| missing(m))
                        .map(|(job, _)| job.clone())
                        .collect();
                    self.withdraw_participants(owner, requested).await?;
                    if self.session_state.denied() {
                        return Ok(());
                    }
                }
                Err(_) => {}
            }
        }
        for (job, mut m) in bodies {
            let mut data = Projection::default();
            if missing(&m) {
                data.summary = summaries.remove(&m.message_id);
                if data.summary.is_none() {
                    continue; // omission cannot withdraw a previous disclosure
                }
            }
            let mut body = m.clone();
            if data.validate(&mut body).is_err() {
                continue;
            }
            let fetch = self.participant_lists(owner, &job, &body, &mut data);
            let result = timeout(PAGE_TIME, fetch).await;
            let projection = match result {
                Ok(Ok(())) if data.validate(&mut m).is_ok() => {
                    (data.encoded_len() > 0).then(|| data.encode_to_vec())
                }
                Ok(Err(e)) if denied(&e) => {
                    self.withdraw_participants(owner, vec![job]).await?;
                    if self.session_state.denied() {
                        return Ok(());
                    }
                    continue;
                }
                _ => continue,
            };
            let caller = self.background_clone();
            self.cloud_db(move |db| {
                job.commit(db, projection, || {
                    caller.check_owner_read(Some(owner)).is_ok()
                })
            })
            .await?;
        }
        Ok(())
    }

    /// A denial can end the supervisor turn immediately. Only the scoped negative
    /// survives that cancellation, including the wait for the checkpoint gate.
    async fn withdraw_participants(
        &self,
        owner: i64,
        jobs: Vec<Arc<Repair>>,
    ) -> Result<(), TinkleError> {
        let db = self.sqlite_storage().ok_or_else(invalid)?;
        let caller = self.background_clone();
        let socket = self
            .bound_transfer_generation()
            .cloned()
            .ok_or_else(invalid)?;
        // NotFound withdraws a resource without withdrawing session admission.
        let session_denied = self.session_state.denied();
        let authority = self.authorization.generation()?;
        let principal = format!("user:{owner}");
        let withdrawal = tokio::spawn(async move {
            let gate = caller.checkpoint_save.clone().lock_owned().await;
            crate::cache_read::read_db(move || {
                let _gate = gate;
                let current = || {
                    authority.check(&caller).is_ok()
                        && caller.transfer_application_fence().is_ok()
                        && caller.principal.try_read().is_ok_and(|p| *p == principal)
                        && caller
                            .session_state
                            .generation()
                            .is_some_and(|g| Arc::ptr_eq(&g, &socket))
                        && if session_denied {
                            caller.session_state.denied()
                        } else {
                            caller.check_owner_read(Some(owner)).is_ok()
                        }
                };
                // A stale body must not veto withdrawal of its batch siblings.
                let mut result = Ok(());
                for job in jobs {
                    result = result.and(job.commit(&db, None, current));
                }
                result
            })
            .await
        });
        withdrawal.await.map_err(|_| invalid())?
    }

    async fn participant_lists(
        &self,
        owner: i64,
        job: &Arc<Repair>,
        m: &p::Message,
        data: &mut Projection,
    ) -> Result<(), TinkleError> {
        let target = m.target;
        let message_id = m.message_id;
        let check = || async {
            let guard = job.clone();
            self.cloud_db(move |db| guard.check(db)).await?;
            self.check_read_owner(owner)
        };
        if let Some(s) = &m.reactions {
            let mut list = p::ListMessageReactionsResponse::default();
            if !s.results.is_empty() {
                let (count, rows) = collect(|offset| async move {
                    check().await?;
                    let req = p::ListMessageReactionsRequest {
                        target,
                        message_id,
                        offset,
                        limit: PAGE_SIZE,
                        reaction: None,
                    };
                    let bytes = self.update_rpc(rpc::LIST_MESSAGE_REACTIONS, &req).await?;
                    let mut page = p::ListMessageReactionsResponse::decode(bytes.as_slice())
                        .map_err(|_| invalid())?;
                    for row in &mut page.reactions {
                        row.date = None;
                    }
                    Ok((page.count, page.reactions, page.next_offset))
                })
                .await?;
                list.count = count;
                list.reactions = rows;
            }
            data.reactors = Some(list);
        }
        if public_poll(m).is_some() {
            let (count, voters) = collect(|offset| async move {
                check().await?;
                let req = p::GetPollVotesRequest {
                    target,
                    message_id,
                    offset,
                    limit: PAGE_SIZE,
                    option: None,
                };
                let bytes = self.update_rpc(rpc::GET_POLL_VOTES, &req).await?;
                let mut page =
                    p::GetPollVotesResponse::decode(bytes.as_slice()).map_err(|_| invalid())?;
                for row in &mut page.voters {
                    row.date = None;
                }
                Ok((page.count, page.voters, page.next_offset))
            })
            .await?;
            data.voters = Some(p::GetPollVotesResponse {
                count,
                voters,
                ..Default::default()
            });
        }
        Ok(())
    }
}

/// Offsets are single-scan only. Keep a partial prefix at the page budget, not
/// on errors, cycling continuations or a changing aggregate.
async fn collect<T: Message, F>(
    fetch: impl Fn(Option<String>) -> F,
) -> Result<(i32, Vec<T>), TinkleError>
where
    F: std::future::Future<Output = Result<(i32, Vec<T>, Option<String>), TinkleError>>,
{
    let mut seen = HashSet::new();
    let mut offset = None;
    let mut total = None;
    let mut rows = Vec::new();
    let mut budget = 2 * 1024 * 1024;
    for step in 1..=MAX_PAGES {
        let (count, page, next) = fetch(offset).await?;
        if count < 0
            || total.replace(count).is_some_and(|n| n != count)
            || page.len() > PAGE_SIZE as usize
            || rows.len() + page.len() > count as usize
        {
            return Err(invalid());
        }
        for item in &page {
            budget = usize::checked_sub(budget, item.encoded_len() + 5).ok_or_else(invalid)?;
        }
        rows.extend(page);
        let Some(token) = next.filter(|t| !t.is_empty()) else {
            return (rows.len() == count as usize)
                .then_some((count, rows))
                .ok_or_else(invalid);
        };
        if rows.len() == count as usize || token.len() > 16384 || !seen.insert(token.clone()) {
            return Err(invalid());
        }
        if step == MAX_PAGES {
            return Ok((count, rows));
        }
        offset = Some(token);
    }
    Err(invalid())
}
