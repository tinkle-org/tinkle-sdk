//! One recipient page at a time, inline in the foreground scan. Only this path
//! consumes recovery positions; live hints and command replies cannot move them.
use super::*;
use tinkle_sdk_schema::methods::messagesservice::GET_RECENT_REACTIONS;
use tinkle_sdk_schema::methods::updatesservice::{GET_UPDATE_STATE, LIST_UPDATES};
use tinkle_sdk_storage::updates::{
    Acceptances, Applied, Pending, Position, RecentReactions, Transition,
};

#[path = "updates/channel.rs"]
mod channel;
#[path = "updates/engagement.rs"]
mod engagement;
#[cfg(test)]
#[path = "updates/message_tests.rs"]
mod message_tests;
#[path = "updates/messages.rs"]
mod messages;
#[cfg(test)]
#[path = "updates/own_dialog_tests.rs"]
mod own_dialog_tests;
#[path = "updates/participants.rs"]
mod participants;
#[path = "updates/unread.rs"]
mod unread;

#[cfg(test)]
#[path = "updates/account_tests.rs"]
mod account_tests;
#[cfg(test)]
#[path = "updates/reaction_tests.rs"]
mod reaction_tests;
#[path = "updates/settlement.rs"]
mod settlement;
#[cfg(test)]
#[path = "updates/settlement_tests.rs"]
mod settlement_tests;
#[cfg(test)]
#[path = "updates/thread_tests.rs"]
mod thread_tests;
#[cfg(test)]
#[path = "updates/threads.rs"]
mod threads;

const LIMIT: i32 = 32;

#[derive(Clone, Copy, PartialEq, Eq)]
pub(super) enum Step {
    Scan,
    Rescan,
    More,
    Done,
    Failed,
}

fn invalid() -> TinkleError {
    TinkleError::Codec("invalid or unsupported recipient update page".into())
}

fn token(state: Option<p::UpdateState>) -> Result<bytes::Bytes, TinkleError> {
    state
        .map(|s| s.checkpoint)
        .filter(|b| (1..=16384).contains(&b.len()))
        .ok_or_else(invalid)
}

struct Page {
    principal: String,
    applied: Applied,
    removed: HashSet<(String, i64)>,
    access: Vec<String>,
    #[cfg(test)]
    recent_reactions: bool,
    #[cfg(test)]
    threads: threads::Requests,
}

fn key(target: Option<p::Target>) -> Result<String, TinkleError> {
    target_key_of(&target.ok_or_else(invalid)?)
}

impl Page {
    fn new(principal: String) -> Self {
        Self {
            principal,
            applied: Applied::default(),
            removed: HashSet::new(),
            access: Vec::new(),
            #[cfg(test)]
            recent_reactions: false,
            #[cfg(test)]
            threads: threads::Requests::default(),
        }
    }

    /// Exhaustive by design. Retrying from the durable prior position is the only
    /// safe obligation for a change without a reducer or a sufficient read path.
    fn project(&mut self, change: p::update::Change, source: &str) -> Result<(), TinkleError> {
        use p::update::Change::*;
        match change {
            MessageAccepted(x) => self
                .applied
                .accepted
                .get_or_insert_with(|| Acceptances::new(source.into(), settlement::receipt))
                .insert(key(x.target)?, x.idempotency_key, x.message_id)
                .map_err(|_| invalid())?,
            ConversationAccessChanged(x) => {
                let target = key(x.target)?;
                if !self.access.contains(&target) {
                    self.access.push(target);
                }
                self.applied.refresh = true;
            }
            MessageAdded(x) => self.disclosure(x.message)?,
            MessageEdited(x) => self.disclosure(x.message)?,
            MessageReactionsChanged(x) => {
                self.disclosure(x.message.filter(crate::chats::engagement::valid_engagement))?
            }
            PollChanged(x) => self.disclosure(
                x.message
                    .filter(crate::chats::engagement::valid_poll_change),
            )?,
            MessagesRemoved(x) => {
                let target = key(x.target)?;
                let mut ops = tinkle_sdk_storage::CacheOps::default();
                let mut seen = HashSet::new();
                if !(1..=100).contains(&x.removals.len()) {
                    return Err(invalid());
                }
                for r in x.removals {
                    if r.message_id <= 0
                        || !matches!(r.scope, 1 | 2)
                        || r.message_revision.is_some_and(|v| v <= 0)
                        || !seen.insert(r.message_id)
                    {
                        return Err(invalid());
                    }
                    ops.remove_messages.push((target.clone(), r.message_id));
                }
                self.applied.messages.push((target, ops));
                self.applied.refresh = true;
            }
            HistoryChanged(x) => self.repair(key(x.target)?),
            MessageChanged(x) => {
                if x.message_id <= 0
                    || x.body_revision <= 0
                    || !messages::valid_marker(&x)
                    || x.change_kind() == p::TargetChangeKind::Unspecified
                    || x.body_invalidated
                        && matches!(
                            x.change_kind(),
                            p::TargetChangeKind::Deleted | p::TargetChangeKind::Revoked
                        )
                {
                    return Err(invalid());
                }
                // Neither a visibility floor nor an animation is authoritative here.
                let target = key(x.target)?;
                self.applied.exact.push((target.clone(), x.message_id));
                self.repair(target);
            }
            DialogChanged(x) => self.dialog(x.target)?,
            DialogRemoved(x) => {
                self.removed
                    .insert(x.target.and_then(crate::chats::peer).ok_or_else(invalid)?);
                self.applied.refresh = true;
            }
            DraftChanged(x) => {
                if x.draft_dialog_id <= 0 || x.draft_revision < 0 {
                    return Err(invalid());
                }
                self.dialog(x.target)?;
            }
            RecentReactionsChanged(_) => {
                #[cfg(test)]
                {
                    self.recent_reactions = true;
                }
                #[cfg(not(test))]
                return Err(invalid());
            }
            ThreadChanged(_hint) => {
                #[cfg(test)]
                self.threads.add(_hint.target, _hint.thread_root_id, None)?;
                #[cfg(not(test))]
                return Err(invalid());
            }
            MessagePinsChanged(_hint) => {
                #[cfg(test)]
                self.threads.pins(_hint)?;
                #[cfg(not(test))]
                return Err(invalid());
            }
            ReadStateChanged(x) => {
                if x.thread_root_id == Some(x.max_message_id) {
                    return Err(invalid());
                }
                if !matches!(x.scope, 1 | 2)
                    || x.max_message_id < 0
                    || x.unread_count.is_some_and(|v| v < 0)
                    || x.scope == 2
                        && !matches!(
                            x.target.and_then(|t| t.kind),
                            Some(p::target::Kind::UserId(_))
                        )
                {
                    return Err(invalid());
                }
                if let Some(_root) = x.thread_root_id {
                    #[cfg(test)]
                    self.threads.add(x.target, _root, Some(x.scope()))?;
                    #[cfg(not(test))]
                    return Err(invalid());
                } else {
                    self.applied.unread.push(unread::markers(key(x.target)?));
                    self.dialog(x.target)?;
                }
            }
            UnreadMentionsChanged(x) => {
                if let Some(_root) = x.thread_root_id {
                    #[cfg(test)]
                    {
                        self.threads.scope(x.target, _root)?.mentions = true;
                    }
                    #[cfg(not(test))]
                    return Err(invalid());
                } else {
                    self.applied.unread.push(unread::mentions(key(x.target)?));
                    self.dialog(x.target)?;
                }
            }
            UnreadReactionsChanged(x) => {
                if let Some(_root) = x.thread_root_id {
                    #[cfg(test)]
                    {
                        self.threads.scope(x.target, _root)?.reactions = true;
                    }
                    #[cfg(not(test))]
                    return Err(invalid());
                } else {
                    self.applied.unread.push(unread::reactions(key(x.target)?));
                    self.dialog(x.target)?;
                }
            }
            // These workers already require fresh reads on every Returning generation.
            SessionChanged(x) => {
                if !tinkle_sdk_schema::sync::session_id(&x.session_id) {
                    return Err(invalid());
                }
                self.applied.demand.sessions = true;
            }
            _account @ (UserChanged(_)
            | ContactsChanged(_)
            | PeerBlockChanged(_)
            | PrivacyChanged(_)
            | NotificationSettingsChanged(_)
            | ContentSettingsChanged(_)
            | ProfilePhotosChanged(_)) => {
                #[cfg(test)]
                if !valid_account_change(&_account, None) {
                    return Err(invalid());
                }
                #[cfg(not(test))]
                return Err(invalid());
            }
            ConfigurationChanged(_) => self.applied.demand.config = true,
            SendStatusChanged(x) => {
                key(x.target)?;
                if x.idempotency_key == 0 || x.revision == 0 {
                    return Err(invalid());
                }
                self.applied.demand.actions = true;
            }
            ReconciliationRequired(_) => {
                self.applied.refresh = true;
                self.applied.demand.sessions = true;
                self.applied.demand.config = true;
                self.applied.demand.actions = true;
            }
            // Ephemeral-only entries violate this service's replay contract.
            TypingChanged(_) | RoomOnlineCountChanged(_) => return Err(invalid()),
            // Do not translate removals or private
            // selectors into a generic dialog rescan and silently acknowledge them.
            ScheduledMessagesChanged(_)
            | ChatAdded(_)
            | ChatChanged(_)
            | ChatRemoved(_)
            | ChatMembersChanged(_)
            | ChatMemberPermissionsChanged(_)
            | ChatSettingsChanged(_)
            | JoinRequestsChanged(_)
            | InstalledPacksChanged(_)
            | StickerPackChanged(_)
            | StickerAssetChanged(_)
            | RecentStickersChanged(_)
            | FavoriteStickersChanged(_)
            | ChatPhotoUpdateChanged(_)
            | ChannelPhotoUpdateChanged(_)
            | ProfilePhotoUpdateChanged(_)
            | AssetChangeChanged(_)
            | ChatPhotoRepresentationChanged(_)
            | ProfilePhotoRepresentationChanged(_)
            | StickerAssetRepresentationChanged(_)
            | BotCommandsChanged(_)
            | BotLaunchTargetChanged(_)
            | BotChanged(_)
            | BotPermissionsChanged(_)
            | WorkforceUserInfoChanged(_)
            | CallChanged(_)
            | CallSignalsAvailable(_)
            | CallConnectionRefreshRequired(_)
            | GroupCallChanged(_)
            | GroupCallParticipantsChanged(_)
            | GroupCallInvitationChanged(_)
            | GroupCallStartReminderChanged(_)
            | CallPresentationChanged(_)
            | CallHistoryChanged(_)
            | GroupCallAccessChanged(_)
            | DailyChanged(_)
            | DailyRemoved(_)
            | DailyAvailabilityChanged(_)
            | DailySeenChanged(_)
            | PostChanged(_)
            | PostRemoved(_)
            | PostLikesChanged(_)
            | PaymentChanged(_)
            | RefundChanged(_)
            | MyEntitlementsChanged(_)
            | MyBoostsChanged(_)
            | BoostStatusChanged(_) => return Err(invalid()),
        }
        Ok(())
    }

    fn dialog(&mut self, target: Option<p::Target>) -> Result<(), TinkleError> {
        key(target)?;
        self.applied.refresh = true;
        Ok(())
    }

    fn body_ops(
        &self,
        target: &str,
        m: &p::Message,
    ) -> Result<tinkle_sdk_storage::CacheOps, TinkleError> {
        if m.from_id <= 0
            || !matches!(m.body_revision, Some(1..))
            || !crate::chats::visible_for(&self.principal, m)
        {
            return Err(invalid());
        }
        let mut ops =
            crate::cache_projector::project_message_to_ops(target, m).map_err(|_| invalid())?;
        // GetDialogs owns membership, counters and drafts, including recreated peers.
        ops.dialogs.clear();
        Ok(ops)
    }
}

impl Client {
    /// An access hint never grants visibility. Require a newly disclosed, exact
    /// history head; empty history is ambiguous and keeps the target quarantined.
    async fn restore_history_heads(&self, page: &mut Page) -> Result<(), TinkleError> {
        let mut remaining = 2 * 1024 * 1024;
        for target in &page.access {
            let request = p::GetHistoryRequest {
                target: Some(parse_target_key(target)?),
                limit: 1,
                ..Default::default()
            };
            let wire = self
                .update_rpc(tinkle_sdk_schema::sync::GET_HISTORY_METHOD, &request)
                .await?;
            if wire.len() > remaining {
                return Err(invalid());
            }
            remaining -= wire.len();
            let mut history = p::GetHistoryResponse::decode(&*wire).map_err(|_| invalid())?;
            if history.messages.len() != 1 || history.count < 0 {
                return Err(invalid());
            }
            let head = history.messages.pop().ok_or_else(invalid)?;
            if head.target != request.target {
                return Err(invalid());
            }
            let ops = page.body_ops(target, &head)?;
            page.applied.restored.push((target.clone(), ops));
        }
        // A same-page body may predate withdrawal. Only the fresh history read
        // can hydrate it. Keep terminal removals and schedule a full target scan.
        page.applied
            .messages
            .retain(|(target, ops)| ops.messages.is_empty() || !page.access.contains(target));
        Ok(())
    }

    async fn update_rpc(
        &self,
        path: &'static str,
        req: &impl Message,
    ) -> Result<Vec<u8>, TinkleError> {
        let progress = CallProgress {
            expected_owner: Some(self.check_owner_read(None)?),
            ..Default::default()
        };
        let budget = self.call_budget(5000)?;
        let wire = self
            .call_initialized_with_budget(
                path,
                Zeroizing::new(req.encode_to_vec()),
                &budget,
                &CancelToken::new(),
                Some(&progress),
                None,
            )
            .await?;
        self.check_call_admission_progress(path, Some(&progress))?;
        if wire.len() > 2 * 1024 * 1024 {
            return Err(invalid());
        }
        Ok(wire)
    }

    pub(crate) async fn recipient_deployment(&self) -> Result<String, TinkleError> {
        // Progress is installation-specific even if the host later binds the same
        // user to another ACTIVE enrollment without wiping this database.
        use sha2::{Digest, Sha256};
        let source = self.trust_source.read().await;
        let TrustSource::Returning { enrollment, .. } = &*source else {
            return Err(invalid());
        };
        let (handle, epoch) = enrollment.binding();
        let mut hash = Sha256::new();
        hash.update(self.cloud_namespace.as_bytes());
        hash.update(handle);
        hash.update(epoch.to_be_bytes());
        Ok(format!("{:x}", hash.finalize()))
    }

    async fn position(&self, pass: &Pass) -> Result<Position, TinkleError> {
        let q = pass.clone();
        let namespace = self.recipient_deployment().await?;
        self.cloud_db(move |db| q.position(db, &namespace)).await
    }

    /// The private read never consumes a recipient position. Only the page caller
    /// can stage its result, using the proof taken before ListUpdates.
    pub(crate) async fn fetch_recent_reactions(
        &self,
        owner: i64,
    ) -> Result<RecentReactions, TinkleError> {
        let generation = self.call_generation.as_ref().ok_or_else(invalid)?;
        self.check_owner_read(Some(owner))?;
        let budget = self.call_budget(5000)?;
        let progress = CallProgress {
            expected_owner: Some(owner),
            ..Default::default()
        };
        let scope = async || {
            if self.sqlite_storage().is_none() {
                return Ok(None);
            }
            let deployment = self.recipient_deployment().await?;
            self.cloud_db(move |db| db.reaction_scope(&format!("user:{owner}"), &deployment))
                .await
                .map(Some)
        };
        let read = async {
            let before = scope().await?;
            let wire = self
                .call_initialized_with_budget(
                    GET_RECENT_REACTIONS,
                    Zeroizing::new(p::GetRecentReactionsRequest {}.encode_to_vec()),
                    &budget,
                    &CancelToken::new(),
                    Some(&progress),
                    None,
                )
                .await
                .map_err(|mut error| {
                    if let TinkleError::Syntra(syntra_core::SyntraError::Rpc { message, .. }) =
                        &mut error
                    {
                        *message = "recent reactions request failed".into();
                    }
                    error
                })?;
            let items = crate::recent_reactions::decode(&wire)?;
            if scope().await? != before {
                return Err(TinkleError::Sync("recent reactions scope changed".into()));
            }
            self.check_call_admission_progress(GET_RECENT_REACTIONS, Some(&progress))?;
            Ok(items)
        };
        let lifetime = self.owner_gone();
        tokio::select! { biased;
            _ = generation.closed.cancelled() => Err(TinkleError::NotConnected("recent reactions connection closed".into())),
            _ = lifetime.cancelled() => Err(TinkleError::SignedOut),
            _ = budget.expired() => Err(Self::call_budget_elapsed()),
            result = read => result,
        }
    }

    async fn initial_cut(&self, pos: Position) -> Result<(), TinkleError> {
        let wire = self
            .update_rpc(GET_UPDATE_STATE, &p::GetUpdateStateRequest {})
            .await?;
        let resp = p::GetUpdateStateResponse::decode(&*wire).map_err(|_| invalid())?;
        let next = token(resp.state)?;
        #[cfg(test)]
        let account = self.recipient_account_rebuild().await?;
        #[cfg(test)]
        let repair = account.clone();
        let owner = self.background_clone();
        self.cloud_db(move |db| {
            let transition = Transition::Cut(&next);
            #[cfg(test)]
            let transition =
                account
                    .as_ref()
                    .map_or(transition, |account| Transition::AccountCut {
                        next: &next,
                        account,
                    });
            pos.commit(db, transition, || owner.check_owner_read(None).is_ok())
        })
        .await?;
        #[cfg(test)]
        if let Some(work) = repair {
            wake_account_repair(
                self,
                self.call_generation.as_ref().ok_or_else(invalid)?,
                &work,
            );
        }
        Ok(())
    }

    /// Always recover the original work before a new list request. Dispatching
    /// demand is not evidence that its independent owner has finished reading.
    pub(super) async fn begin_updates(
        &self,
        pass: &Pass,
        mgr: &SyncManager,
    ) -> Result<(), TinkleError> {
        let pos = self.position(pass).await?;
        if pos.pending() != Pending::None {
            let generation = self.call_generation.as_ref().ok_or_else(invalid)?;
            self.check_owner_read(None)?;
            let demand = pos.demand();
            if demand.sessions {
                self.session_state.dirty(Some(generation.clone()));
            }
            if demand.config {
                generation.cloud.hint();
            }
            if demand.actions {
                mgr.mark_action_hint();
            }
            let q = pass.clone();
            let _repair = self
                .cloud_db(move |db| {
                    let targets = pos.targets(db)?;
                    if targets.len() > 132 {
                        return Err(StorageError::CacheScopeChanged);
                    }
                    for batch in targets.chunks(100) {
                        q.discover(db, batch, 0)?;
                    }
                    pos.account_repair(db)
                })
                .await?;
            #[cfg(test)]
            {
                generation.account_updates.repair(_repair.0, _repair.1);
                // The profile worker retries its missing row and starts fresh on
                // every generation. Re-invalidating here would fence its own reads.
                if _repair.3 && !demand.sessions {
                    self.session_state.dirty(Some(generation.clone()));
                }
            }
        } else if pos.checkpoint().is_none() {
            self.initial_cut(pos).await?;
        }
        Ok(())
    }

    /// A build is a barrier. A refresh is not: poll from the applied position
    /// even while a target is failing, without acknowledging unfinished reads.
    pub(super) async fn update_step(
        &self,
        pass: &Pass,
        scanned: bool,
    ) -> Result<Step, TinkleError> {
        let mut pos = self.position(pass).await?;
        if pos.pending() == Pending::Build && !scanned {
            return Ok(Step::Scan);
        }
        if scanned && pos.pending() != Pending::None {
            let terminal = pos.pending() == Pending::Refresh && !pos.partial();
            let owner = self.background_clone();
            self.cloud_db(move |db| {
                pos.commit(db, Transition::Scanned, || {
                    owner.check_owner_read(None).is_ok()
                })
            })
            .await?;
            if terminal {
                return Ok(Step::Done);
            }
            pos = self.position(pass).await?;
        }
        let after = pos.checkpoint().ok_or_else(invalid)?;
        let generation = self.call_generation.as_ref().ok_or_else(invalid)?;
        let revision = generation.dialogs.revision();
        let wire = self
            .update_rpc(
                LIST_UPDATES,
                &p::ListUpdatesRequest {
                    after_checkpoint: bytes::Bytes::copy_from_slice(after),
                    limit: LIMIT,
                },
            )
            .await?;
        let result = decode(&wire)?;
        use p::list_updates_response::Result::*;
        let partial = matches!(result, Partial(_));
        let mut page = Page::new(pass.principal.clone());
        let next = match result {
            ResetRequired(reset) => {
                let next = token(reset.baseline)?;
                #[cfg(test)]
                let account = self.recipient_account_rebuild().await?;
                #[cfg(test)]
                let repair = account.clone();
                let owner = self.background_clone();
                self.cloud_db(move |db| {
                    let transition = Transition::Reset(&next);
                    #[cfg(test)]
                    let transition =
                        account
                            .as_ref()
                            .map_or(transition, |account| Transition::AccountReset {
                                next: &next,
                                account,
                            });
                    pos.commit(db, transition, || owner.check_owner_read(None).is_ok())
                })
                .await?;
                #[cfg(test)]
                if let Some(work) = repair {
                    wake_account_repair(self, generation, &work);
                }
                return Ok(Step::Rescan);
            }
            CaughtUp(s) => token(Some(s))?,
            Complete(batch) | Partial(batch) => {
                generation.activity.withdraw(&batch.updates);
                #[cfg(test)]
                let (mut account, blocked) = {
                    let owner = self.check_owner_read(None)?;
                    if pass.principal != format!("user:{owner}") {
                        return Err(invalid());
                    }
                    let (mut work, valid) = account_withdrawal(owner, &batch.updates);
                    if !work.is_empty() {
                        self.bind_recipient_account(owner, &mut work).await?;
                    }
                    let blocked = !valid
                        || !token(batch.next_state.clone())
                            .is_ok_and(|next| !partial || Some(next.as_ref()) != pos.checkpoint());
                    ((!work.is_empty()).then_some(work), blocked)
                };
                // Scan every sibling before rejecting an unsupported change. A
                // revocation is immediately actionable even on a blocked page.
                let denied: Vec<_> = batch
                    .updates
                    .iter()
                    .filter_map(|entry| match &entry.change {
                        Some(p::update::Change::ConversationAccessChanged(x)) => key(x.target).ok(),
                        _ => None,
                    })
                    .collect();
                if !denied.is_empty() {
                    #[cfg(test)]
                    if let Some(work) = account.take() {
                        // Quarantine can commit its negatives but return None after
                        // racing hydration. Persist account negatives before that exit too.
                        pos = self.withdraw_recipient_account(pos, &work).await?;
                    }
                    let owner = self.background_clone();
                    #[cfg(test)]
                    let thread_page = Some(threads::page_digest(&wire));
                    #[cfg(not(test))]
                    let thread_page = None;
                    pos = self
                        .cloud_db(move |db| {
                            pos.quarantine_page(db, &denied, thread_page.as_ref(), || {
                                owner.check_owner_read(None).is_ok()
                            })
                        })
                        .await?
                        .ok_or_else(invalid)?;
                }
                #[cfg(test)]
                {
                    if blocked {
                        if let Some(work) = account {
                            self.withdraw_recipient_account(pos, &work).await?;
                        }
                        return Err(invalid());
                    }
                    page.applied.account = account;
                }
                for entry in batch.updates {
                    // The outbox uses ServerTrust::outbox_namespace(), not the cut's binding hash.
                    page.project(entry.change.ok_or_else(invalid)?, &self.cloud_namespace)?;
                }
                token(batch.next_state)?
            }
        };
        #[cfg(test)]
        if !page.threads.is_empty() {
            let Some(ready) = timeout(PAGE_TIME, self.refresh_threads(&mut page, pass, pos, &wire))
                .await
                .map_err(|_| invalid())??
            else {
                return Ok(Step::More);
            };
            pos = ready;
        }
        if !page.access.is_empty() {
            timeout(PAGE_TIME, self.restore_history_heads(&mut page))
                .await
                .map_err(|_| invalid())??;
        }
        if !page.removed.is_empty() {
            page.applied.absent = timeout(
                PAGE_TIME,
                crate::chats::confirmed_absences(self, generation, revision, page.removed),
            )
            .await
            .map_err(|_| invalid())??;
        }
        #[cfg(test)]
        if page.recent_reactions {
            let owner = self.check_owner_read(None)?;
            if pass.principal != format!("user:{owner}") {
                return Err(invalid());
            }
            page.applied.recent_reactions = Some(self.fetch_recent_reactions(owner).await?);
        }
        let refresh = page.applied.refresh || !page.applied.targets.is_empty();
        let rescan = page.applied.needs_refresh();
        let owner = self.background_clone();
        let principal = page.principal;
        let g = generation.clone();
        #[cfg(test)]
        let account = page.applied.account.clone();
        self.cloud_db(move |db| {
            let change = Transition::Page {
                next: &next,
                partial,
                applied: &page.applied,
            };
            g.dialogs
                .with_revision(revision, || {
                    Ok(pos.commit(db, change, || {
                        owner
                            .check_owner_read(None)
                            .is_ok_and(|id| principal == format!("user:{id}"))
                    }))
                })
                .map_err(|_| StorageError::CacheScopeChanged)?
        })
        .await?;
        self.check_cloud_generation()?;
        #[cfg(test)]
        if let Some(work) = &account {
            wake_account_repair(self, generation, work);
        }
        if refresh {
            generation.dialogs.hint(&[]);
        }
        if rescan {
            Ok(Step::Rescan)
        } else if partial {
            Ok(Step::More)
        } else if !scanned {
            // The recipient round finished, but the scan must still retire its
            // own durable obligations before publishing completion.
            Ok(Step::Scan)
        } else {
            Ok(Step::Done)
        }
    }
}

#[cfg(test)]
fn valid_account_change(change: &p::update::Change, owner: Option<i64>) -> bool {
    use p::update::Change::*;
    match change {
        UserChanged(x) => x.user_id > 0,
        PeerBlockChanged(x) => x.user_id > 0 && owner != Some(x.user_id),
        PrivacyChanged(x) => (1..=6).contains(&x.kind),
        NotificationSettingsChanged(x) => {
            x.scopes.len() <= 32 && x.scopes.iter().all(|s| (1..=3).contains(s))
        }
        ProfilePhotosChanged(x) => x.user_id > 0 && owner.is_none_or(|id| x.user_id == id),
        SessionChanged(x) => tinkle_sdk_schema::sync::session_id(&x.session_id),
        _ => true,
    }
}

#[cfg(test)]
fn account_withdrawal(
    owner: i64,
    entries: &[p::Update],
) -> (tinkle_sdk_storage::updates::AccountWithdrawal, bool) {
    use p::update::Change::*;
    let mut work = tinkle_sdk_storage::updates::AccountWithdrawal::default();
    let mut valid = true;
    let mut probe = Page::new(format!("user:{owner}"));
    for entry in entries {
        let Some(change) = &entry.change else {
            valid = false;
            continue;
        };
        if !valid_account_change(change, Some(owner)) {
            valid = false;
            continue;
        }
        if probe
            .project(change.clone(), "recipient-policy-probe")
            .is_err()
        {
            valid = false;
        }
        match change {
            UserChanged(x) if x.user_id == owner => work.profile = true,
            UserChanged(x) => {
                work.users.insert(x.user_id);
            }
            ContactsChanged(_) => {
                work.contacts = true;
                work.all_users = true;
            }
            PeerBlockChanged(x) => {
                work.blocked = true;
                work.users.insert(x.user_id);
            }
            PrivacyChanged(x) => {
                work.slots.insert(x.kind as u8);
            }
            NotificationSettingsChanged(x) if x.scopes.is_empty() => work.slots.extend(7..=9),
            NotificationSettingsChanged(x) => {
                work.slots.extend(x.scopes.iter().map(|s| 6 + *s as u8))
            }
            ContentSettingsChanged(_) => {
                work.slots.insert(10);
            }
            ProfilePhotosChanged(_) => {
                work.slots.insert(11);
            }
            SessionChanged(_) => {
                work.slots.insert(12);
            }
            _ => {}
        }
    }
    (work, valid)
}

#[cfg(test)]
fn wake_account_repair(
    client: &Client,
    generation: &Arc<crate::liveness::LiveGeneration>,
    work: &tinkle_sdk_storage::updates::AccountWithdrawal,
) {
    generation.account_updates.repair(
        work.contacts || work.blocked || work.all_users || !work.users.is_empty(),
        !work.slots.is_empty(),
    );
    if work.profile {
        generation.invalidate_profile();
    }
    // The session coordinator, not the preference worker, owns slot 12.
    if work.slots.contains(&12) {
        client.session_state.dirty(Some(generation.clone()));
    }
}

#[cfg(test)]
impl Client {
    async fn withdraw_recipient_account(
        &self,
        pos: Position,
        work: &tinkle_sdk_storage::updates::AccountWithdrawal,
    ) -> Result<Position, TinkleError> {
        let owner = self.check_owner_read(None)?;
        let caller = self.background_clone();
        let withdrawal = work.clone();
        let pos = self
            .cloud_db(move |db| {
                pos.withdraw_account(db, &withdrawal, || {
                    caller.check_owner_read(Some(owner)).is_ok()
                })
            })
            .await?;
        wake_account_repair(
            self,
            self.call_generation.as_ref().ok_or_else(invalid)?,
            work,
        );
        Ok(pos)
    }

    async fn recipient_account_rebuild(
        &self,
    ) -> Result<Option<tinkle_sdk_storage::updates::AccountWithdrawal>, TinkleError> {
        let generation = self.call_generation.as_ref().ok_or_else(invalid)?;
        if generation.profile.get().is_none() {
            return Ok(None);
        }
        let owner = self.check_owner_read(None)?;
        let mut work = tinkle_sdk_storage::updates::AccountWithdrawal {
            contacts: true,
            blocked: true,
            all_users: true,
            profile: true,
            slots: (1..=12).collect(),
            ..Default::default()
        };
        self.bind_recipient_account(owner, &mut work).await?;
        Ok(Some(work))
    }

    async fn bind_recipient_account(
        &self,
        owner: i64,
        work: &mut tinkle_sdk_storage::updates::AccountWithdrawal,
    ) -> Result<(), TinkleError> {
        use sha2::{Digest, Sha256};
        work.scope = crate::client::self_profile::account_scope(self, owner).await?;
        let binding = self
            .retirement
            .current()
            .filter(|b| b.user_id == owner && self.retirement.permits_push(b))
            .ok_or_else(invalid)?;
        let incarnation = self
            .authorization
            .store_incarnation(binding.store.as_ref())
            .ok_or_else(invalid)?;
        // Same protected self-profile key as its read owner; no page-supplied enrollment selector.
        let mut hash = Sha256::new();
        hash.update(binding.reference.encode_to_vec());
        hash.update(incarnation.as_bytes());
        work.enrollment = format!("{:x}", hash.finalize());
        work.profile_deployment = binding.trust.outbox_namespace();
        self.check_owner_read(Some(owner))?;
        Ok(())
    }
}

// Check envelope cardinality before prost's last-oneof-wins decoding. Bound
// repeated allocations even when every Update is an empty submessage.
fn field<'a>(wire: &mut &'a [u8]) -> Result<(u32, &'a [u8]), TinkleError> {
    use prost::encoding::{decode_key, decode_varint, WireType};
    let (tag, kind) = decode_key(wire).map_err(|_| invalid())?;
    if kind != WireType::LengthDelimited {
        return Err(invalid());
    }
    let n = usize::try_from(decode_varint(wire).map_err(|_| invalid())?).map_err(|_| invalid())?;
    let (value, rest) = wire.split_at_checked(n).ok_or_else(invalid)?;
    *wire = rest;
    Ok((tag, value))
}

fn decode(wire: &[u8]) -> Result<p::list_updates_response::Result, TinkleError> {
    #[cfg(test)]
    let sanitized = sanitize_account_wire(wire)?;
    #[cfg(test)]
    let wire = sanitized.as_deref().unwrap_or(wire);
    let mut rest = wire;
    let (tag, mut batch) = field(&mut rest)?;
    if !rest.is_empty() {
        return Err(invalid());
    }
    let mut invalid_recents = None;
    if matches!(tag, 2 | 3) {
        let mut count = 0;
        let mut state = false;
        while !batch.is_empty() {
            match field(&mut batch)? {
                (1, mut update) if count < LIMIT => {
                    if !update.is_empty() {
                        // The owner-only hint has no selectors. Preserve access
                        // withdrawals for the quarantine pass on a blocked page.
                        let (change, body) = field(&mut update)?;
                        if change == 11 && !body.is_empty() {
                            invalid_recents = Some(count as usize);
                        }
                    }
                    if !update.is_empty() {
                        return Err(invalid());
                    }
                    count += 1;
                }
                (2, _) if !state => state = true,
                _ => return Err(invalid()),
            }
        }
    }
    let mut result = p::ListUpdatesResponse::decode(wire)
        .map_err(|_| invalid())?
        .result
        .ok_or_else(invalid)?;
    if let Some(index) = invalid_recents {
        use p::list_updates_response::Result::{Complete, Partial};
        let (Complete(batch) | Partial(batch)) = &mut result else {
            return Err(invalid());
        };
        batch.updates.get_mut(index).ok_or_else(invalid)?.change = None;
    }
    if matches!(&result,p::list_updates_response::Result::Complete(batch) if batch.updates.is_empty())
    {
        return Err(invalid());
    }
    Ok(result)
}

// Test-supervisor policy only. An invalid leaf blocks progress, but must not erase
// an independently valid withdrawal elsewhere in a structurally bounded page.
#[cfg(test)]
fn sanitize_account_wire(wire: &[u8]) -> Result<Option<Vec<u8>>, TinkleError> {
    let mut rest = wire;
    let (tag, mut batch) = field(&mut rest)?;
    if !rest.is_empty() || !matches!(tag, 2 | 3) {
        return Ok(None);
    }
    let mut updates = Vec::new();
    let mut state = None;
    let mut changed = false;
    while !batch.is_empty() {
        match field(&mut batch)? {
            (1, raw) if updates.len() < LIMIT as usize => {
                let mut update = raw;
                let invalid_leaf = if update.is_empty() {
                    false
                } else {
                    let (kind, body) = field(&mut update)?;
                    // Bound packed IDs before allocating and reject merged target/root selectors.
                    let bad = match kind {
                        6 | 9 | 16 | 18 | 19 => {
                            body.len() > 1100
                                || !p::Update::decode(raw).is_ok_and(|u| u.encode_to_vec() == raw)
                        }
                        28..=35 => account_wire(kind, body).is_err(),
                        _ => false,
                    };
                    if !update.is_empty() {
                        return Err(invalid());
                    }
                    bad
                };
                if invalid_leaf {
                    changed = true;
                    updates.push(p::Update::default());
                } else {
                    updates.push(p::Update::decode(raw).map_err(|_| invalid())?);
                }
            }
            (2, raw) if state.is_none() => {
                state = Some(p::UpdateState::decode(raw).map_err(|_| invalid())?)
            }
            _ => return Err(invalid()),
        }
    }
    Ok(changed.then(|| {
        let batch = p::UpdateBatch {
            updates,
            next_state: state,
        };
        p::ListUpdatesResponse {
            result: Some(if tag == 2 {
                p::list_updates_response::Result::Complete(batch)
            } else {
                p::list_updates_response::Result::Partial(batch)
            }),
        }
        .encode_to_vec()
    }))
}

#[cfg(test)]
fn account_wire(tag: u32, mut body: &[u8]) -> Result<(), TinkleError> {
    use prost::encoding::{decode_key, decode_varint, WireType};
    if matches!(tag, 29 | 33) {
        return if body.is_empty() {
            Ok(())
        } else {
            Err(invalid())
        };
    }
    let mut seen = HashSet::new();
    let mut scopes = 0;
    while !body.is_empty() {
        let (field, kind) = decode_key(&mut body).map_err(|_| invalid())?;
        if field != 1 && !(tag == 30 && field == 2) || tag != 32 && !seen.insert(field) {
            return Err(invalid());
        }
        match (tag, kind) {
            (35, WireType::LengthDelimited) | (32, WireType::LengthDelimited) => {
                let n = usize::try_from(decode_varint(&mut body).map_err(|_| invalid())?)
                    .map_err(|_| invalid())?;
                let (value, rest) = body.split_at_checked(n).ok_or_else(invalid)?;
                body = rest;
                if tag == 35
                    && !std::str::from_utf8(value).is_ok_and(tinkle_sdk_schema::sync::session_id)
                {
                    return Err(invalid());
                }
                if tag == 32 {
                    let mut packed = value;
                    while !packed.is_empty() {
                        let value = decode_varint(&mut packed).map_err(|_| invalid())?;
                        scopes += 1;
                        if scopes > 32 || !(1..=3).contains(&value) {
                            return Err(invalid());
                        }
                    }
                }
            }
            (28 | 30 | 31 | 32 | 34, WireType::Varint) => {
                let value = decode_varint(&mut body).map_err(|_| invalid())?;
                if tag == 30 && field == 2 && value > 1 {
                    return Err(invalid());
                }
                if (matches!(tag, 28 | 34) || tag == 30 && field == 1)
                    && (value == 0 || value > i64::MAX as u64)
                {
                    return Err(invalid());
                }
                if tag == 31 && !(1..=6).contains(&value) {
                    return Err(invalid());
                }
                if tag == 32 {
                    scopes += 1;
                    if scopes > 32 || !(1..=3).contains(&value) {
                        return Err(invalid());
                    }
                }
            }
            _ => return Err(invalid()),
        }
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;
    use p::list_updates_response::Result::{Complete, Partial};

    #[test]
    fn reject_unknown_ambiguous_and_oversized_pages_before_application() {
        let state = p::UpdateState {
            checkpoint: vec![0xff, 0].into(),
        };
        let batch = |updates| p::UpdateBatch {
            updates,
            next_state: Some(state.clone()),
        };
        let wire = |result| {
            p::ListUpdatesResponse {
                result: Some(result),
            }
            .encode_to_vec()
        };
        let valid = p::Update {
            change: Some(p::update::Change::ConfigurationChanged(Default::default())),
        };
        let partial = wire(Partial(batch(vec![])));
        assert!(decode(&partial).is_ok());
        assert!(decode(&[partial.clone(), partial].concat()).is_err());
        assert!(decode(&wire(Complete(batch(vec![])))).is_err());
        assert!(decode(&wire(Partial(batch(vec![
            valid.clone();
            LIMIT as usize + 1
        ]))))
        .is_err());
        // Unknown siblings survive until the quarantine pass, then block projection.
        let Partial(mixed) =
            decode(&wire(Partial(batch(vec![valid, p::Update::default()])))).unwrap()
        else {
            panic!()
        };
        assert!(mixed.updates[1].change.is_none());
        assert!(token(None).is_err());
        assert!(token(Some(Default::default())).is_err());
        assert!(token(Some(p::UpdateState {
            checkpoint: vec![1; 16385].into()
        }))
        .is_err());
    }

    #[test]
    fn every_pinned_arm_requires_valid_input_or_explicit_recovery() {
        for tag in 1..=78 {
            let mut wire = Vec::new();
            prost::encoding::encode_key(tag, prost::encoding::WireType::LengthDelimited, &mut wire);
            wire.push(0);
            let change = p::Update::decode(&*wire).unwrap().change.unwrap();
            let mut page = Page::new("user:42".into());
            let projected = page.project(change, &"a".repeat(64));
            assert_eq!(
                projected.is_ok(),
                matches!(tag, 11 | 29 | 32 | 33 | 54 | 56),
                "{tag}"
            );
            if tag == 11 {
                assert!(page.recent_reactions && !page.applied.needs_refresh());
            } else if projected.is_ok() && !matches!(tag, 29 | 32 | 33) {
                assert!(page.applied.needs_refresh());
            }
        }
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn access_change_requires_fresh_history_before_restoring_disclosures() {
        use crate::session_review_tests::support;
        use std::sync::atomic::AtomicUsize;
        use syntra_core::{
            proto::{frame, rpc_result, Frame, RpcResult},
            secure_channel::{self, Mode, Secret32},
        };
        struct Keys;
        impl secure_channel::KeyStore for Keys {
            fn lookup(
                &self,
                _: &secure_channel::Context,
            ) -> Result<Secret32, secure_channel::Error> {
                Ok(Secret32::new([9; 32]))
            }
        }
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let cfg = support::config(listener.local_addr().unwrap());
        let reads = Arc::new(AtomicUsize::new(0));
        let seen = reads.clone();
        let key = "target:user:8";
        let target = Some(parse_target_key(key).unwrap());
        let owner = "user:42";
        let db = Arc::new(Storage::open_in_memory().unwrap());
        let cache = db.clone();
        let server = tokio::spawn(async move {
            let mut security = support::server_security();
            security.mode = Mode::Returning;
            security.store = Some(Arc::new(Keys));
            support::accept_with_security(
                listener.accept().await.unwrap().0,
                security,
                move |r, _| {
                    let seen = seen.clone();
                    let cache = cache.clone();
                    async move {
                        let body = |id| p::Message {
                            target,
                            from_id: 42,
                            message_id: id,
                            body_revision: Some(2),
                            accept_seq: Some(13),
                            ..Default::default()
                        };
                        let payload = match r.method.as_str() {
                            LIST_UPDATES => {
                                let req = p::ListUpdatesRequest::decode(&*r.payload).unwrap();
                                assert_eq!(&*req.after_checkpoint, b"cut");
                                use p::update::Change;
                                let hint = p::Update {
                                    change: Some(Change::ConversationAccessChanged(
                                        p::ConversationAccessChanged { target },
                                    )),
                                };
                                let overlap = p::Update {
                                    change: Some(Change::MessageAdded(p::MessageAdded {
                                        message: Some(body(10)),
                                    })),
                                };
                                p::ListUpdatesResponse {
                                    result: Some(Complete(p::UpdateBatch {
                                        updates: vec![hint.clone(), overlap, hint],
                                        next_state: Some(p::UpdateState {
                                            checkpoint: b"next".as_slice().into(),
                                        }),
                                    })),
                                }
                                .encode_to_vec()
                            }
                            tinkle_sdk_schema::sync::GET_HISTORY_METHOD => {
                                let request = p::GetHistoryRequest::decode(&*r.payload).unwrap();
                                assert_eq!(request.target, target);
                                assert_eq!(request.limit, 1);
                                assert!(!cache.stream_state(owner, key).unwrap().valid);
                                let mut head = body(11);
                                let messages = match seen.fetch_add(1, Ordering::SeqCst) {
                                    0 => vec![],
                                    1 => {
                                        head.target =
                                            Some(parse_target_key("target:room:8").unwrap());
                                        vec![head]
                                    }
                                    2 => {
                                        head.from_id = 7;
                                        vec![head]
                                    }
                                    3 => vec![head],
                                    _ => panic!("duplicate recovery"),
                                };
                                p::GetHistoryResponse {
                                    messages,
                                    ..Default::default()
                                }
                                .encode_to_vec()
                            }
                            tinkle_sdk_schema::methods::accountservice::GET_SESSIONS => vec![],
                            _ => panic!("unexpected request"),
                        };
                        Frame {
                            version: 1,
                            request_id: 1,
                            body: Some(frame::Body::Result(RpcResult {
                                outcome: Some(rpc_result::Outcome::Payload(payload)),
                            })),
                        }
                    }
                },
            )
            .await
            .unwrap()
        });
        let mut enrollment = crate::Enrollment::new([9; 32], [8; 8], 1).unwrap();
        enrollment.active_user_id = Some(42);
        let client = Client::new_sqlite(
            cfg,
            TrustSource::Returning {
                trust: support::trust(),
                enrollment,
            },
            db.clone(),
        );
        client.set_principal_user_id(42).await;
        client.connect().await.unwrap();
        let host = server.await.unwrap();
        let g = client.session_generation().unwrap();
        let reader = client
            .for_application_scope(client.reconcile_epoch(), g.source_revision)
            .for_session_generation(g);
        let pass = Pass {
            principal: owner.into(),
            incarnation: db.principal_cache_incarnation(owner).unwrap(),
            id: 42,
        };
        pass.begin(&db).unwrap();
        for change in [Transition::Cut(b"cut"), Transition::Scanned] {
            reader
                .position(&pass)
                .await
                .unwrap()
                .commit(&db, change, || true)
                .unwrap();
        }
        for _ in 0..3 {
            assert!(reader.update_step(&pass, true).await.is_err());
            assert!(!db.stream_state(owner, key).unwrap().valid);
            assert!(db.cached_message_ids(owner, key).unwrap().is_empty());
        }
        assert!(matches!(
            reader.update_step(&pass, true).await,
            Ok(Step::Rescan)
        ));
        assert_eq!(reads.load(Ordering::SeqCst), 4);
        assert_eq!(db.cached_message_ids(owner, key).unwrap(), [11]);
        assert_eq!(
            reader.position(&pass).await.unwrap().checkpoint(),
            Some(&b"next"[..])
        );
        client.close().await;
        host.close().await;
    }
}
