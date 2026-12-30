use super::*;
use crate::chats::{
    BotCommandEntry, BotDirectoryEntry, BotLaunchChoice, BotLaunchKind, BotProfileText,
    BotSettingKey, BotSettingSection, LocalBotSettings, LocalOwnedBots,
};
use local::Observation;
use std::collections::VecDeque;
use tinkle_sdk_storage::bot_settings::Scope;

const DIRECTORY: Selector = Selector {
    bot: 0,
    recipient: false,
    fingerprint: [0; 32],
};

impl TryFrom<BotSettingKey> for Read {
    type Error = TinkleError;
    fn try_from(key: BotSettingKey) -> Result<Self, TinkleError> {
        let bot_id = key.bot_id;
        if bot_id <= 0 {
            return Err(invalid());
        }
        if key.section == BotSettingSection::Commands {
            return Ok(Self::Commands(key.commands()?));
        }
        if key.chat_id.is_some() || key.scope.is_some() {
            return Err(invalid());
        }
        match (key.section, key.language_tag, key.user_id) {
            (BotSettingSection::LaunchTarget, None, Some(user_id)) if user_id >= 0 => {
                Ok(Self::Launch(p::GetLaunchTargetRequest { bot_id, user_id }))
            }
            (BotSettingSection::Profile, Some(language_tag), None) if language(&language_tag) => {
                Ok(Self::Profile(p::GetBotProfileRequest {
                    bot_id,
                    language_tag,
                }))
            }
            (BotSettingSection::Permission, None, None) => Ok(Self::Consent(bot_id)),
            (BotSettingSection::Rights, None, None) => Ok(Self::Requested(bot_id)),
            _ => Err(invalid()),
        }
    }
}

fn scope_for(client: &Client, user: i64) -> Result<Scope, TinkleError> {
    client.check_owner_read(Some(user))?;
    let g = client.call_generation.as_ref().ok_or_else(invalid)?;
    let profile = g.profile.get().ok_or_else(invalid)?;
    let (session, demand) = client
        .session_state
        .preference_epoch(g)
        .ok_or_else(invalid)?;
    if profile.owner != user
        || profile.revoked.is_cancelled()
        || !client.session_state.review_current(g, demand)
    {
        return Err(invalid());
    }
    let account = profile.account_digest();
    if client.local_collection_account(user)?.as_ref() != Some(&account) {
        return Err(invalid());
    }
    Ok(Scope {
        principal: format!("user:{user}"),
        account,
        incarnation: *g.account_incarnation.get().ok_or_else(invalid)?,
        session,
    })
}

/// A successor lease can use the same cache incarnation but cannot finish this read.
fn same_scope(current: &Scope, expected: &Scope) -> bool {
    current.principal == expected.principal
        && current.account == expected.account
        && current.incarnation == expected.incarnation
        && current.session == expected.session
}

fn pass_for(scope: &Scope) -> Pass {
    Pass {
        principal: scope.principal.clone(),
        incarnation: scope.incarnation,
        id: 0,
    }
}

impl Client {
    pub(crate) async fn track_bot(
        &self,
        user: i64,
        selection: BotSettingKey,
    ) -> Result<(), TinkleError> {
        let read = Read::try_from(selection)?;
        if read.parts().0 == user {
            return Err(invalid());
        }
        let scope = scope_for(self, user)?;
        let keys = Keys::new(self, &pass_for(&scope), &scope.account).await?;
        let key = keys.selector(&read)?;
        let recovery = keys.recovery(key, &read)?;
        let caller = self.background_clone();
        let (live, _waiter) = tokio::sync::oneshot::channel::<()>();
        self.cloud_db(move |db| {
            scope.remember(db, vec![(key, recovery)], || {
                if live.is_closed()
                    || !scope_for(&caller, user).is_ok_and(|active| same_scope(&active, &scope))
                {
                    return false;
                }
                if let Some(g) = caller.call_generation.as_ref() {
                    g.bot_demand.invalidate_all();
                }
                true
            })
        })
        .await?;
        Ok(())
    }

    async fn display_bot<T>(
        &self,
        user: i64,
        read: Option<&Read>,
        decode: impl FnOnce(&[u8]) -> Result<T, TinkleError>,
    ) -> Result<(i64, Option<T>), TinkleError> {
        if read.is_some_and(|r| r.parts().0 == user) {
            return Err(invalid());
        }
        let Ok(g) = self.session_generation() else {
            return Ok((self.unknown_bot_revision(user).await?, None));
        };
        let caller = self.for_session_generation(g.clone());
        let Ok(scope) = scope_for(&caller, user) else {
            return Ok((self.unknown_bot_revision(user).await?, None));
        };
        let pass = pass_for(&scope);
        let serial = g.bot_demand.serial.load(Ordering::SeqCst);
        let withdrawals = g.bot_demand.withdrawals.load(Ordering::SeqCst);
        let rev = g.bot_settings.load(Ordering::SeqCst);
        let stamp = Stamp::capture(&caller, &pass, rev)?;
        let keys = Keys::new(&caller, &pass, &scope.account).await?;
        let key = read
            .map(|r| keys.selector(r))
            .transpose()?
            .unwrap_or(DIRECTORY);
        let query_scope = scope.clone();
        let (revision, row) = caller
            .cloud_db(move |db| query_scope.local(db, key))
            .await?;
        let data = if serial == g.bot_demand.published.load(Ordering::SeqCst) {
            row.map(|sealed| stamp.open(&keys, key, sealed, decode))
                .transpose()?
                .flatten()
        } else {
            None
        };
        if Stamp::capture(&caller, &pass, rev)? != stamp
            || !same_scope(&scope_for(&caller, user)?, &scope)
            || g.bot_demand.serial.load(Ordering::SeqCst) != serial
            || (data.is_some() && g.bot_demand.withdrawals.load(Ordering::SeqCst) != withdrawals)
        {
            return Err(invalid());
        }
        Ok((revision, data))
    }

    pub(crate) async fn bot_directory(&self, user: i64) -> Result<LocalOwnedBots, TinkleError> {
        let (revision, bots) = self
            .display_bot(user, None, |bytes| {
                let list = p::ListOwnedBotsResponse::decode(bytes).map_err(|_| invalid())?;
                if !settings::owned(&list.bots, user) {
                    return Err(invalid());
                }
                Ok(list
                    .bots
                    .into_iter()
                    .map(|b| BotDirectoryEntry {
                        bot_id: b.bot_id,
                        name: b.name,
                        username: b.username,
                        active_usernames: b.active_usernames,
                    })
                    .collect())
            })
            .await?;
        Ok(LocalOwnedBots { revision, bots })
    }

    pub(crate) async fn bot_snapshot(
        &self,
        user: i64,
        selection: BotSettingKey,
    ) -> Result<LocalBotSettings, TinkleError> {
        let read = Read::try_from(selection)?;
        let (revision, value) = self
            .display_bot(user, Some(&read), |bytes| {
                Observation::decode(&read, bytes, user)
            })
            .await?;
        let mut out = LocalBotSettings {
            revision,
            ..Default::default()
        };
        match value {
            Some(Observation::Commands(v)) => {
                out.commands = Some(
                    v.commands
                        .into_iter()
                        .map(|c| BotCommandEntry {
                            name: c.name,
                            description: c.description,
                        })
                        .collect(),
                )
            }
            Some(Observation::Profile(v)) => {
                out.profile = Some(BotProfileText {
                    display_name: v.display_name,
                    profile_summary: v.profile_summary,
                    start_screen_description: v.start_screen_description,
                })
            }
            Some(Observation::Requested(v)) => {
                out.group = v
                    .requested_group_scopes
                    .filter(|r| !r.post_messages && !r.edit_messages)
                    .map(Into::into);
                out.broadcast = v
                    .requested_broadcast_scopes
                    .filter(|r| !r.manage_topics)
                    .map(Into::into);
            }
            Some(Observation::Consent(v)) => out.can_send = Some(v),
            Some(Observation::Launch(v)) => {
                use p::bot_launch_target::Target;
                let (kind, label, url) = match v.target.ok_or_else(invalid)? {
                    Target::PlatformDefault(_) => (BotLaunchKind::PlatformDefault, None, None),
                    Target::CommandList(_) => (BotLaunchKind::CommandList, None, None),
                    Target::MiniApp(app) => {
                        (BotLaunchKind::MiniApp, Some(app.label), Some(app.url))
                    }
                };
                out.launch = Some(BotLaunchChoice { kind, label, url });
            }
            Some(Observation::Aliases(_)) => return Err(invalid()),
            None => {}
        }
        Ok(out)
    }
}

#[derive(Default)]
pub(in crate::client::cloud) struct BotSweep {
    loaded: Option<(u64, Scope, Stamp)>,
    pending: VecDeque<Read>,
    delayed: VecDeque<(Instant, Read)>,
    retry: Option<Instant>,
    directory_due: Option<Instant>,
}

impl BotSweep {
    pub(in crate::client::cloud) async fn turn(
        &mut self,
        client: &Client,
        pass: &Pass,
    ) -> Result<Status, TinkleError> {
        let g = client.call_generation.as_ref().ok_or_else(invalid)?;
        let observed = || {
            (
                g.bot_demand.serial.load(Ordering::SeqCst),
                g.bot_settings.load(Ordering::SeqCst),
            )
        };
        let before = observed();
        let result = self.maintain(client, pass).await;
        client.check_cloud_generation()?;
        // A superseded private read must not restart dialog discovery, interfere
        // with the recipient checkpoint or rewind another collection's sweep.
        if before != observed() {
            self.retry = None;
            return Ok(Status::CatchingUp);
        }
        match result {
            Ok(Status::CaughtUp) if g.bot_demand.incomplete.load(Ordering::SeqCst) => {
                Ok(Status::Failed)
            }
            Ok(status) => Ok(status),
            Err(_) => {
                self.retry = Some(Instant::now() + RETRY);
                Ok(Status::Failed)
            }
        }
    }

    fn ready(&mut self, now: Instant) {
        while self.delayed.front().is_some_and(|(due, _)| *due <= now) {
            if let Some((_, read)) = self.delayed.pop_front() {
                self.pending.push_back(read);
            }
        }
    }

    async fn maintain(&mut self, client: &Client, pass: &Pass) -> Result<Status, TinkleError> {
        let g = client.call_generation.as_ref().ok_or_else(invalid)?;
        let Some(profile) = g.profile.get() else {
            return Ok(Status::CaughtUp);
        };
        let user = profile.owner;
        g.bind_display();
        let Ok(scope) = scope_for(client, user) else {
            return Ok(Status::Failed);
        };
        if scope.incarnation != pass.incarnation || scope.principal != pass.principal {
            return Err(invalid());
        }
        let serial = g.bot_demand.serial.load(Ordering::SeqCst);
        let revision = g.bot_settings.load(Ordering::SeqCst);
        let Ok(stamp) = Stamp::capture(client, pass, revision) else {
            return Ok(Status::Failed);
        };
        self.ready(Instant::now());
        let reload =
            !self.loaded.as_ref().is_some_and(|(s, prior, v)| {
                *s == serial && same_scope(&scope, prior) && v == &stamp
            }) || self.directory_due.is_some_and(|at| at <= Instant::now());
        if !reload && self.pending.is_empty() {
            return Ok(
                if self.directory_due.is_some() || !self.delayed.is_empty() {
                    Status::Failed
                } else {
                    Status::CaughtUp
                },
            );
        }
        if self.retry.is_some_and(|t| Instant::now() < t) {
            return Ok(Status::Failed);
        }
        let keys = Keys::new(client, pass, &scope.account).await?;
        let mut reader = Reader {
            client,
            owner: user,
            revision,
            remaining: 2 * 1024 * 1024,
        };
        let caller = client.background_clone();
        let original = pass.clone();
        let expected = scope.clone();
        let (live, _waiter) = tokio::sync::oneshot::channel::<()>();
        let current = Arc::new(move || {
            Stamp::capture(&caller, &original, revision).is_ok_and(|s| s == stamp)
                && scope_for(&caller, user).is_ok_and(|active| same_scope(&active, &expected))
                && caller
                    .call_generation
                    .as_ref()
                    .is_some_and(|g| g.bot_demand.serial.load(Ordering::SeqCst) == serial)
                && !live.is_closed()
        });
        let q = pass.clone();
        let stamp = Stamp::capture(client, pass, revision)?;
        if reload {
            let hints = g
                .bot_demand
                .pending
                .lock()
                .unwrap_or_else(|p| p.into_inner())
                .clone();
            let mut requested = Requests::default();
            for change in hints.iter().filter_map(|u| u.change.as_ref()) {
                let _ = requested.add(change, &pass.principal);
            }
            let watches = requested
                .0
                .iter()
                // Every directory sweep refreshes ordered aliases and the
                // language-independent rights for each currently owned bot.
                .filter(|r| !matches!(r, Read::Aliases(_) | Read::Requested(_)))
                .map(|r| {
                    let k = keys.selector(r)?;
                    Ok((k, keys.recovery(k, r)?))
                })
                .collect::<Result<Vec<_>, TinkleError>>()?;
            let s = scope.clone();
            let p = pass.clone();
            let withdrawing = current.clone();
            let socket = g.clone();
            let retained = client
                .cloud_db(move |db| {
                    s.withdraw(db, &p, watches, || {
                        if !withdrawing() {
                            return false;
                        }
                        socket.bot_demand.withdrawals.fetch_add(1, Ordering::SeqCst);
                        true
                    })
                })
                .await?;
            if !current() {
                return Err(invalid());
            }
            // Drain only after the transaction retained the exact selectors.
            // A concurrent hint owns a newer serial and must survive this turn.
            {
                let mut queue = g
                    .bot_demand
                    .pending
                    .lock()
                    .unwrap_or_else(|p| p.into_inner());
                if g.bot_demand.serial.load(Ordering::SeqCst) == serial {
                    queue.clear();
                }
            }
            if !current() {
                return Err(invalid());
            }
            self.delayed.clear();
            let owned = reader.owned().await;
            if !current() {
                return Err(invalid());
            }
            let Ok(owned) = owned else {
                // A directory failure withholds management state, but cannot
                // suppress independent readback of a recipient's own consent.
                // Retry reloads nonrecipient watches from storage after reauthorizing.
                let pending = retained
                    .into_iter()
                    .filter(|(k, _)| k.recipient)
                    .map(|(k, v)| keys.recover(k, v, user))
                    .collect::<Result<_, _>>()?;
                if !current() {
                    return Err(invalid());
                }
                // Scope::withdraw cleared DIRECTORY in SQLite and fenced any
                // in-flight readers before opening the serial for recipient readback.
                g.bot_demand.published.store(serial, Ordering::SeqCst);
                self.pending = pending;
                self.loaded = Some((serial, scope, stamp));
                self.directory_due = Some(Instant::now() + RETRY);
                self.retry = None;
                return Ok(Status::Failed);
            };
            let mut work = Requests::default();
            for (key, sealed) in retained {
                let r = keys.recover(key, sealed, user)?;
                if key.recipient || owned.contains_key(&key.bot) {
                    match r {
                        Read::Aliases(_) => {}
                        Read::Requested(bot_id) => {
                            work.push(Read::Profile(p::GetBotProfileRequest {
                                bot_id,
                                language_tag: String::new(),
                            }))
                        }
                        _ => work.push(r),
                    }
                }
            }
            for &bot_id in owned.keys() {
                work.push(Read::Consent(bot_id));
                work.push(Read::Profile(p::GetBotProfileRequest {
                    bot_id,
                    language_tag: String::new(),
                }));
                work.push(Read::Launch(p::GetLaunchTargetRequest {
                    bot_id,
                    user_id: 0,
                }));
                work.push(Read::Commands(p::GetCommandsRequest {
                    bot_id,
                    language_tag: String::new(),
                    scope: Some(p::BotCommandScope {
                        scope: Some(p::bot_command_scope::Scope::Fallback(Default::default())),
                    }),
                }));
            }
            let ids = owned.keys().copied().collect();
            let list = p::ListOwnedBotsResponse {
                bots: owned.into_values().collect(),
            };
            let value = stamp.seal(&keys, DIRECTORY, list.encode_to_vec())?;
            let socket = g.clone();
            let published_scope = scope.clone();
            client
                .cloud_db(move |db| {
                    published_scope.publish(db, &q, vec![(DIRECTORY, value)], Some(ids), || {
                        // Release only after checking the writer, under the same lock
                        // that keeps observers out until commit or rollback.
                        if !current() {
                            return false;
                        }
                        socket.bot_demand.published.store(serial, Ordering::SeqCst);
                        true
                    })
                })
                .await?;
            self.pending = work.0.into();
            self.loaded = Some((serial, scope, stamp));
            self.retry = None;
            self.directory_due = None;
        } else if let Some(read) = self.pending.front().cloned() {
            if !current() {
                return Err(invalid());
            }
            let mut rows = Vec::new();
            let mut save = |r: &Read, v: Vec<u8>| -> Result<(), TinkleError> {
                let key = keys.selector(r)?;
                rows.push((key, stamp.seal(&keys, key, v)?));
                Ok(())
            };
            let result = async {
                match &read {
                    Read::Aliases(_) => {}
                    Read::Consent(bot_id) => {
                        if let Some(r) = reader
                            .read::<p::CanMessageMeResponse>(
                                rpc::CAN_MESSAGE_ME,
                                &p::CanMessageMeRequest { bot_id: *bot_id },
                            )
                            .await?
                        {
                            save(&read, vec![u8::from(r.can_send)])?;
                        }
                    }
                    Read::Commands(r) => {
                        if let Some(v) = reader.commands(r).await? {
                            save(&read, v)?
                        }
                    }
                    Read::Launch(r) => {
                        if let Some(v) = reader.launch(r).await? {
                            save(&read, v)?
                        }
                    }
                    Read::Profile(_) | Read::Requested(_) => {
                        let req = match &read {
                            Read::Profile(r) => r.clone(),
                            _ => p::GetBotProfileRequest {
                                bot_id: read.parts().0,
                                language_tag: String::new(),
                            },
                        };
                        if let Some(mut v) = reader.profile(&req).await? {
                            if let Some(profile) = v.profile.take() {
                                save(&Read::Profile(req.clone()), profile.encode_to_vec())?
                            }
                            if req.language_tag.is_empty()
                                && (v.requested_group_scopes.is_some()
                                    || v.requested_broadcast_scopes.is_some())
                            {
                                save(&Read::Requested(req.bot_id), v.encode_to_vec())?;
                            }
                        }
                    }
                }
                Ok::<_, TinkleError>(())
            }
            .await;
            if result.is_err() {
                if let Some(r) = self.pending.pop_front() {
                    self.delayed.push_back((Instant::now() + RETRY, r))
                }
                return Ok(if self.pending.is_empty() {
                    Status::Failed
                } else {
                    Status::CatchingUp
                });
            }
            client
                .cloud_db(move |db| scope.publish(db, &q, rows, None, || current()))
                .await?;
            self.pending.pop_front();
        }
        Ok(if !self.pending.is_empty() {
            Status::CatchingUp
        } else if !self.delayed.is_empty() || self.directory_due.is_some() {
            Status::Failed
        } else {
            Status::CaughtUp
        })
    }
}
