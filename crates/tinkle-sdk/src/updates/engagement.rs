//! Session work only. Neither local queries nor subscriptions enqueue reads.
use super::*;
use crate::chats::engagement::{poll, same_poll, valid_engagement, valid_poll_change};
use p::update::Change;
use tinkle_sdk_schema::methods::messagesservice::{GET_MESSAGES, GET_POLL_RESULTS};
use tinkle_sdk_storage::{participants::Repair, updates::EngagementRefresh, DialogCacheFence};

impl Client {
    pub(super) async fn engagement_hints(
        &self,
        owner: i64,
        proof: &DialogCacheFence,
        entries: &[p::Update],
    ) -> Result<(), TinkleError> {
        let mut recent = false;
        let mut polls = Vec::new();
        for entry in entries {
            let (target, id, revision) = match &entry.change {
                Some(Change::RecentReactionsChanged(_)) => {
                    recent = true;
                    continue;
                }
                Some(Change::MessageChanged(m)) if m.change_kind() == p::TargetChangeKind::Poll => {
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
            if let Ok(target) = key(target) {
                polls.push((target, id, revision));
            }
        }
        if !recent && polls.is_empty() {
            return Ok(());
        }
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
        if let Some(subject) = subject {
            if job.force_reactions {
                // A reaction can be on a poll too. GetMessages returns the full
                // revisioned body, unlike the unversioned batch summaries.
                let request = p::GetMessagesRequest {
                    target: Some(target),
                    message_ids: vec![job.message_id],
                };
                let bytes = self.update_rpc(GET_MESSAGES, &request).await?;
                let response =
                    p::GetMessagesResponse::decode(bytes.as_slice()).map_err(|_| invalid())?;
                let [reply] = response.messages.as_slice() else {
                    return Err(invalid());
                };
                if reply.reactions.is_none()
                    || reply.body_revision < Some(job.minimum)
                    || ((job.force_poll || job.minimum > 0) && !valid_poll_change(reply))
                    || poll(&subject.message)
                        .is_some_and(|old| !poll(reply).is_some_and(|p| same_poll(old, p)))
                {
                    return Err(invalid());
                }
                let ops = subject.reply_ops(owner, reply).map_err(|_| invalid())?;
                self.check_owner_read(Some(owner))?;
                self.cloud_db(move |db| subject.fence.commit_engagement(db, &ops, None))
                    .await?;
            } else if let Some(old) = poll(&subject.message) {
                if !valid_engagement(&subject.message) {
                    return Err(invalid());
                }
                if job.force_poll
                    || old.results.is_none()
                    || subject.message.body_revision < Some(job.minimum)
                {
                    let req = p::GetPollResultsRequest {
                        target: Some(target),
                        message_id: job.message_id,
                    };
                    let bytes = self.update_rpc(GET_POLL_RESULTS, &req).await?;
                    let reply = p::GetPollResultsResponse::decode(bytes.as_slice())
                        .map_err(|_| invalid())?
                        .message
                        .ok_or_else(invalid)?;
                    if !valid_poll_change(&reply)
                        || reply.body_revision < Some(job.minimum)
                        || !poll(&reply).is_some_and(|p| same_poll(old, p))
                    {
                        return Err(invalid());
                    }
                    self.check_owner_read(Some(owner))?;
                    if old.results.is_none() && subject.message.body_revision == reply.body_revision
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
                        let revision = reply.body_revision.ok_or_else(invalid)?;
                        self.cloud_db(move |db| {
                            subject.fence.fill_poll_results(
                                db,
                                reply.message_id,
                                revision,
                                &stripped.encode_to_vec(),
                                &reply.encode_to_vec(),
                            )
                        })
                        .await?;
                    } else {
                        let ops = subject.reply_ops(owner, &reply).map_err(|_| invalid())?;
                        self.cloud_db(move |db| subject.fence.commit_engagement(db, &ops, None))
                            .await?;
                    }
                }
            }
        }
        self.cloud_db(move |db| db.finish_poll_refresh(&principal, &scope, job.serial))
            .await
    }
}
