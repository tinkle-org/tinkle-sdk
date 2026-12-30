//! Exact revalidation runs only inside the admitted session. No consumer drives this queue.
use super::*;
use tinkle_sdk_schema::methods::channelsservice::GET_CHANNEL_MESSAGES;
use tinkle_sdk_schema::methods::messagesservice::GET_MESSAGES;
use tinkle_sdk_storage::updates::ChannelRepair;

impl Client {
    pub(super) async fn run_channel_repairs(
        &self,
        generation: &Arc<LiveGeneration>,
    ) -> Result<(), TinkleError> {
        let owner = self.check_owner_read(None)?;
        let deployment = self.recipient_deployment().await?;
        let mut wakes = self.sqlite_storage().ok_or_else(invalid)?.chat_wakes();
        let mut after = 0;
        let mut failed = false;
        loop {
            self.check_owner_read(Some(owner))?;
            let scope = deployment.clone();
            // Never spend a reservation while its command is awaiting a reply.
            let selection = generation.channel_dispatch.write().await;
            let job = self
                .cloud_db(move |db| db.next_channel_repair(&format!("user:{owner}"), &scope, after))
                .await?;
            drop(selection);
            if let Some(job) = job {
                after = job.serial();
                failed |= self.refresh_channel(owner, job).await.is_err();
                sleep(Duration::from_millis(25)).await;
            } else {
                after = 0;
                if failed {
                    sleep(RETRY).await;
                } else {
                    let _ = timeout(RETRY, wakes.changed()).await;
                }
                failed = false;
            }
        }
    }

    pub(super) async fn refresh_channel(
        &self,
        owner: i64,
        job: ChannelRepair,
    ) -> Result<(), TinkleError> {
        let caller = self.background_clone();
        let principal = format!("user:{owner}");
        let ids = job.ids();
        if !(1..=tinkle_sdk_schema::MAX_MESSAGE_IDS_PER_REQUEST).contains(&ids.len())
            || ids.iter().any(|&id| id <= 0)
        {
            return Err(invalid());
        }
        // A marker can precede discovery. The recent history window need not
        // include it. Recheck both admission and the selected room at commit.
        if !crate::chats::is_channel(job.room()).ok_or_else(invalid)? {
            let key = format!("target:room:{}", job.room().chat_id);
            let (ops, _, _) = self
                .exact_messages(owner, &key, &ids, 2 * 1024 * 1024)
                .await?;
            return self
                .cloud_db(move |db| {
                    job.finish(db, Some(ops), || {
                        caller.check_owner_read(Some(owner)).is_ok()
                            && caller
                                .cache_read_admission(GET_MESSAGES, &principal)
                                .is_ok()
                    })
                })
                .await;
        }
        let request = p::GetChannelMessagesRequest {
            channel_id: job.room().chat_id,
            message_ids: ids,
        };
        let ids = &request.message_ids;
        self.check_owner_read(Some(owner))?;
        self.cache_read_admission(GET_CHANNEL_MESSAGES, &principal)?;
        let wire = match self.update_rpc(GET_CHANNEL_MESSAGES, &request).await {
            Err(TinkleError::Syntra(syntra_core::SyntraError::Rpc {
                code:
                    crate::ErrorCode::PermissionDenied
                    | crate::ErrorCode::NotFound
                    | crate::ErrorCode::Unauthenticated,
                ..
            })) => {
                // Permission denial can close ACTIVE and cancel the sibling workers.
                // Retain only the negative, fenced to this installation and socket.
                let db = self.sqlite_storage().ok_or_else(invalid)?;
                let authority = self.authorization.generation()?;
                let socket = self
                    .bound_transfer_generation()
                    .cloned()
                    .ok_or_else(invalid)?;
                return tokio::spawn(async move {
                    let guard = caller.checkpoint_save.clone().lock_owned().await;
                    crate::cache_read::read_db(move || {
                        let _guard = guard;
                        job.finish(&db, Some(Default::default()), || {
                            authority.check(&caller).is_ok()
                                && caller.transfer_application_fence().is_ok()
                                && caller.principal.try_read().is_ok_and(|p| *p == principal)
                                && caller
                                    .session_state
                                    .generation()
                                    .is_some_and(|g| Arc::ptr_eq(&g, &socket))
                                && (caller.session_state.denied()
                                    || caller.check_owner_read(Some(owner)).is_ok())
                        })
                    })
                    .await
                })
                .await
                .map_err(|_| invalid())?;
            }
            other => other?,
        };
        let page = crate::chats::channel_page(ids.len() as u32, &wire)?;
        if page.messages.iter().any(|m| {
            !ids.contains(&m.message_id)
                || !matches!(m.body_revision, Some(1..))
                || !crate::chats::engagement::valid_engagement(m)
        }) {
            return Err(invalid());
        }
        let key = format!("target:room:{}", request.channel_id);
        let ops = crate::chats::history_ops(
            owner,
            parse_target_key(&key)?,
            &key,
            &page.messages,
            &[],
            &[],
        )?;
        self.cloud_db(move |db| {
            job.finish(db, Some(ops), || {
                caller.check_owner_read(Some(owner)).is_ok()
            })
        })
        .await
    }
}
