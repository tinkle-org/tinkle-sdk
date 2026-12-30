//! Session work only. Neither local queries nor subscriptions enqueue reads.
use super::*;
use crate::chats::engagement::{poll, same_poll, valid_engagement, valid_poll_change};
use p::update::Change;
use tinkle_sdk_schema::methods::messagesservice::{GET_MESSAGES, GET_POLL_RESULTS};
use tinkle_sdk_schema::MAX_MESSAGE_IDS_PER_REQUEST;
use tinkle_sdk_storage::{participants::Repair, updates::EngagementRefresh, DialogCacheFence};

impl Client {
    pub(super) async fn engagement_hints(
        &self,
        owner: i64,
        proof: &DialogCacheFence,
        entries: &[p::Update],
    ) -> Result<(), TinkleError> {
        let mut recent = false;
        let mut polls: Vec<(String, i64, i64)> = Vec::new();
        for entry in entries {
            let (target, id, revision) = match &entry.change {
                Some(Change::RecentReactionsChanged(_)) => {
                    recent = true;
                    continue;
                }
                Some(Change::MessageChanged(m))
                    if m.change_kind() == p::TargetChangeKind::Poll && valid_marker(m) =>
                {
                    (m.target, m.message_id, m.body_revision)
                }
                Some(Change::PollChanged(x)) => {
                    let Some(m) = &x.message else { continue };
                    // A complete disclosure already follows the ordinary message reducer.
                    if valid_poll_change(m) {
                        continue;
                    }
                    (m.target, m.message_id, m.body_revision.unwrap_or_default())
                }
                _ => continue,
            };
            if id <= 0 || revision <= 0 {
                continue;
            }
            let Ok(target) = key(target) else { continue };
            if let Some((_, _, minimum)) =
                polls.iter_mut().find(|(t, i, _)| *t == target && *i == id)
            {
                *minimum = (*minimum).max(revision);
                continue;
            }
            if polls.len() == MAX_MESSAGE_IDS_PER_REQUEST {
                self.persist_engagement_hints(owner, proof, false, polls)
                    .await?;
                polls = Vec::new();
            }
            polls.push((target, id, revision));
        }
        if !recent && polls.is_empty() {
            return Ok(());
        }
        self.persist_engagement_hints(owner, proof, recent, polls)
            .await
    }

    async fn persist_engagement_hints(
        &self,
        owner: i64,
        proof: &DialogCacheFence,
        recent: bool,
        polls: Vec<(String, i64, i64)>,
    ) -> Result<(), TinkleError> {
        self.check_owner_read(Some(owner))?;
        let deployment = self.recipient_deployment().await?;
        let proof = proof.clone();
        self.cloud_db(move |db| proof.queue_engagement(db, &deployment, recent, &polls))
            .await
    }

    // Share the bounded scan, including anonymous polls. No voter lookup is implied.
    pub(super) async fn discover_missing_polls(
        &self,
        owner: i64,
        jobs: &[Repair],
    ) -> Result<(), TinkleError> {
        let mut polls = Vec::new();
        for job in jobs {
            if let Some(m) = crate::chats::participants::subject(job, owner) {
                if poll(&m).is_some_and(|p| p.results.is_none()) {
                    polls.push((job.target().to_owned(), m.message_id, job.identity().3));
                }
            }
        }
        if !polls.is_empty() {
            let scope = self.recipient_deployment().await?;
            self.check_owner_read(Some(owner))?;
            self.cloud_db(move |db| {
                db.capture_dialog_scope(&format!("user:{owner}"))?
                    .queue_engagement(db, &scope, false, &polls)
            })
            .await?;
        }
        Ok(())
    }

    pub(super) async fn run_engagement(&self) -> Result<(), TinkleError> {
        let owner = self.check_owner_read(None)?;
        let deployment = self.recipient_deployment().await?;
        let mut wakes = self.sqlite_storage().ok_or_else(invalid)?.chat_wakes();
        let socket = self.bound_transfer_generation().ok_or_else(invalid)?;
        let mut after = 0;
        let mut failed = false;
        let mut discovered = false;
        let grace = Instant::now() + RETRY;
        loop {
            self.check_owner_read(Some(owner))?;
            let scope = deployment.clone();
            // Hold only while selecting work, never through network I/O. A
            // later dispatch changes the serial of any already selected job.
            let selection = socket.engagement_dispatch.write().await;
            let job = self
                .cloud_db(move |db| {
                    db.next_engagement_refresh(&format!("user:{owner}"), &scope, after)
                })
                .await?;
            drop(selection);
            if let Some(job) = job {
                after = job.serial;
                discovered |= job.message_id == 0;
                if self
                    .refresh_engagement(owner, &deployment, job)
                    .await
                    .is_err()
                {
                    failed = true;
                }
                sleep(Duration::from_millis(25)).await;
                continue;
            }
            if !discovered
                && self.foreground_sync_enabled()
                && !self.committed_sync_enabled()
                && Instant::now() >= grace
            {
                let scope = deployment.clone();
                self.cloud_db(move |db| {
                    db.capture_dialog_scope(&format!("user:{owner}"))?
                        .queue_engagement(db, &scope, true, &[])
                })
                .await?;
                discovered = true;
                continue;
            }
            after = 0;
            if failed {
                sleep(RETRY).await;
            } else {
                let _ = timeout(RETRY, wakes.changed()).await;
            }
            failed = false;
        }
    }

    pub(super) async fn refresh_engagement(
        &self,
        owner: i64,
        deployment: &str,
        job: EngagementRefresh,
    ) -> Result<(), TinkleError> {
        self.check_owner_read(Some(owner))?;
        let principal = format!("user:{owner}");
        let scope = deployment.to_owned();
        if job.message_id == 0 {
            let d = scope.clone();
            let proof = self
                .cloud_db(move |db| db.reaction_scope(&format!("user:{owner}"), &d))
                .await?;
            let items = self.fetch_recent_reactions(owner).await?;
            let caller = self.background_clone();
            return self
                .cloud_db(move |db| {
                    db.commit_recent_reactions(
                        &principal,
                        &scope,
                        job.serial,
                        &proof,
                        &items,
                        || caller.check_owner_read(Some(owner)).is_ok(),
                    )
                })
                .await;
        }
        let target = parse_target_key(&job.target)?;
        let id = match target.kind {
            Some(p::target::Kind::UserId(id)) if id != owner => crate::ChatId::User(id),
            Some(p::target::Kind::ChatId(id)) => crate::ChatId::Room(id),
            _ => return Err(invalid()),
        };
        let chat = self.chat(id)?;
        let subject = match chat.subject(job.message_id, vec![]).await {
            Ok(s) => Some(s),
            Err(crate::SendError::NotFound) => None,
            Err(_) => return Err(invalid()),
        };
        if !job.force_reactions
            && subject
                .as_ref()
                .is_some_and(|s| !valid_engagement(&s.message))
        {
            return Err(invalid());
        }
        let subject = subject.filter(|s| {
            job.force_reactions
                || poll(&s.message).is_some_and(|old| {
                    job.force_poll
                        || old.results.is_none()
                        || s.message.body_revision < Some(job.minimum)
                })
        });
        if let Some(subject) = subject {
            let revision = subject.message.body_revision.ok_or_else(invalid)?;
            let result = if job.force_reactions {
                // A reaction can be on a poll too. GetMessages returns the full
                // revisioned body, unlike the unversioned batch summaries.
                let request = p::GetMessagesRequest {
                    target: Some(target),
                    message_ids: vec![job.message_id],
                };
                self.update_rpc(GET_MESSAGES, &request).await
            } else {
                let req = p::GetPollResultsRequest {
                    target: Some(target),
                    message_id: job.message_id,
                };
                self.update_rpc(GET_POLL_RESULTS, &req).await
            };
            if let Err(
                error @ TinkleError::Syntra(syntra_core::SyntraError::Rpc {
                    code: crate::ErrorCode::PermissionDenied,
                    ..
                }),
            ) = result
            {
                self.withdraw_denied_read(owner, move |db, current| {
                    job.commit_body(
                        db,
                        &scope,
                        &subject.fence,
                        (revision, &subject.message.encode_to_vec()),
                        None,
                        current,
                    )
                })
                .await?;
                return Err(error);
            }
            let ops = if job.force_reactions {
                let bytes = result?;
                crate::service_catalog::mutation_response::exact_fields(
                    ".tinkle.v1.GetMessagesResponse",
                    &bytes,
                )?;
                let response =
                    p::GetMessagesResponse::decode(bytes.as_slice()).map_err(|_| invalid())?;
                match response.messages.as_slice() {
                    [] if response.users.is_empty() && response.chats.is_empty() => None,
                    [reply]
                        if reply.body_revision >= Some(job.minimum)
                            && (!(job.force_poll || job.minimum > 0)
                                || valid_poll_change(reply))
                            && poll(&subject.message).is_none_or(|old| {
                                poll(reply).is_some_and(|p| same_poll(old, p))
                            }) =>
                    {
                        Some(subject.reply_ops(owner, reply).map_err(|_| invalid())?)
                    }
                    _ => return Err(invalid()),
                }
            } else {
                let old = poll(&subject.message).ok_or_else(invalid)?;
                match result {
                    Err(TinkleError::Syntra(syntra_core::SyntraError::Rpc {
                        code: crate::ErrorCode::NotFound,
                        ..
                    })) => None,
                    result => {
                        let wire = result?;
                        crate::service_catalog::mutation_response::exact_fields(
                            ".tinkle.v1.GetPollResultsResponse",
                            &wire,
                        )?;
                        let reply = p::GetPollResultsResponse::decode(wire.as_slice())
                            .map_err(|_| invalid())?
                            .message
                            .ok_or_else(invalid)?;
                        if !valid_poll_change(&reply)
                            || reply.body_revision < Some(job.minimum)
                            || !poll(&reply).is_some_and(|p| same_poll(old, p))
                        {
                            return Err(invalid());
                        }
                        if old.results.is_none()
                            && subject.message.body_revision == reply.body_revision
                        {
                            let mut stripped = reply.clone();
                            if let Some(p::media::Media::Poll(p)) =
                                stripped.media.as_mut().and_then(|m| m.media.as_mut())
                            {
                                p.results = None;
                            }
                            if stripped != subject.message {
                                return Err(invalid());
                            }
                            let mut ops =
                                crate::cache_projector::project_message_to_ops(&job.target, &reply)
                                    .map_err(|_| invalid())?;
                            ops.dialogs.clear();
                            Some(ops)
                        } else {
                            Some(subject.reply_ops(owner, &reply).map_err(|_| invalid())?)
                        }
                    }
                }
            };
            let caller = self.background_clone();
            return self
                .cloud_db(move |db| {
                    job.commit_body(
                        db,
                        &scope,
                        &subject.fence,
                        (revision, &subject.message.encode_to_vec()),
                        ops.as_ref(),
                        || caller.check_owner_read(Some(owner)).is_ok(),
                    )
                })
                .await;
        }
        self.cloud_db(move |db| db.finish_poll_refresh(&principal, &scope, job.serial))
            .await
    }
}
