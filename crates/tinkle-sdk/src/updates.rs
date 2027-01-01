//! One recipient page at a time, inline in the foreground scan. Only this path
//! consumes recovery positions; live hints and command replies cannot move them.
use super::*;
use crate::response_updates::valid_account_change;
use crate::response_updates::{valid_marker, valid_read, valid_removals};
use tinkle_sdk_schema::methods::messagesservice::GET_RECENT_REACTIONS;
use tinkle_sdk_schema::methods::updatesservice::{GET_UPDATE_STATE, LIST_UPDATES};
use tinkle_sdk_storage::updates::{
    Acceptances, Applied, Pending, Position, RecentReactions, Transition,
};

#[path = "updates/benefits.rs"]
mod benefits;
#[cfg(test)]
#[path = "updates/benefits_tests.rs"]
mod benefits_tests;
#[cfg(test)]
pub(crate) use benefits_tests::empty_inventory_reply;
#[path = "updates/bots.rs"]
mod bots;
pub(super) use bots::BotSweep;
#[path = "updates/calls.rs"]
mod calls;
pub(super) use calls::CallListSweep;
pub(super) use calls::GroupSweep;
#[cfg(test)]
#[path = "updates/calls_tests.rs"]
mod calls_tests;
#[path = "updates/channel.rs"]
mod channel;
#[path = "updates/configuration.rs"]
mod configuration;
#[path = "updates/daily_tray.rs"]
mod daily_tray;
pub(super) use daily_tray::DailySweep;
#[path = "updates/ledger.rs"]
mod ledger;
pub(super) use ledger::LedgerSweep;
#[cfg(test)]
#[path = "updates/configuration_tests.rs"]
mod configuration_tests;
#[cfg(test)]
pub(crate) use configuration_tests::empty_foreground_reply;
#[path = "updates/engagement.rs"]
mod engagement;
#[cfg(test)]
#[path = "updates/incremental_tests.rs"]
mod incremental_tests;
#[cfg(test)]
#[path = "updates/message_tests.rs"]
mod message_tests;
#[path = "updates/messages.rs"]
mod messages;
#[cfg(test)]
#[path = "updates/mixed_tests.rs"]
mod mixed_tests;
#[cfg(test)]
#[path = "updates/own_dialog_tests.rs"]
mod own_dialog_tests;
#[path = "updates/participants.rs"]
mod participants;
#[path = "updates/publications.rs"]
mod publications;
#[path = "updates/unread.rs"]
mod unread;

#[cfg(test)]
#[path = "updates/account_tests.rs"]
mod account_tests;
#[cfg(test)]
#[path = "updates/reaction_tests.rs"]
mod reaction_tests;
#[cfg(test)]
#[path = "updates/recipient_restart_tests.rs"]
mod recipient_restart_tests;
#[path = "updates/representations.rs"]
mod representations;
#[cfg(test)]
#[path = "updates/representations_tests.rs"]
mod representations_tests;
#[path = "updates/room_state.rs"]
mod room_state;
#[path = "updates/rooms.rs"]
mod rooms;
pub(super) use room_state::RoomSweep;
#[cfg(test)]
#[path = "updates/rooms_tests.rs"]
mod rooms_tests;
#[path = "updates/settlement.rs"]
mod settlement;
#[cfg(test)]
#[path = "updates/settlement_tests.rs"]
mod settlement_tests;
#[path = "updates/stickers.rs"]
mod stickers;
pub(super) use stickers::StickerSweep;
#[cfg(test)]
#[path = "updates/stickers_tests.rs"]
mod stickers_tests;
#[cfg(test)]
#[path = "updates/thread_tests.rs"]
mod thread_tests;
#[path = "updates/threads.rs"]
mod threads;
#[path = "updates/visual_jobs.rs"]
mod visual_jobs;
#[cfg(test)]
#[path = "updates/visual_jobs_tests.rs"]
mod visual_jobs_tests;

const LIMIT: i32 = 32;

#[derive(Clone, Copy, PartialEq, Eq)]
pub(super) enum Step {
    Scan,
    Rescan,
    Dialogs(u64),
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
    benefits: benefits::Requests,
    bots: bots::Requests,
    calls: calls::Requests,
    principal: String,
    applied: Applied,
    removed: HashSet<(String, i64)>,
    access: Vec<String>,
    recent_reactions: bool,
    threads: threads::Requests,
    sender: settlement::Requests,
    visual: visual_jobs::Requests,
    publications: publications::Requests,
    representations: representations::Requests,
    stickers: stickers::Requests,
    rooms: rooms::Requests,
}

fn key(target: Option<p::Target>) -> Result<String, TinkleError> {
    target_key_of(&target.ok_or_else(invalid)?)
}

impl Page {
    fn new(principal: String) -> Self {
        Self {
            benefits: benefits::Requests::default(),
            bots: bots::Requests::default(),
            calls: calls::Requests::default(),
            principal,
            applied: Applied::default(),
            removed: HashSet::new(),
            access: Vec::new(),
            recent_reactions: false,
            threads: threads::Requests::default(),
            sender: settlement::Requests::default(),
            visual: visual_jobs::Requests::default(),
            publications: publications::Requests::default(),
            representations: representations::Requests::default(),
            stickers: stickers::Requests::default(),
            rooms: rooms::Requests::default(),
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
            MessageAdded(x) => {
                let body = x
                    .message
                    .filter(|m| matches!(m.body_revision, Some(1..)))
                    .ok_or_else(invalid)?;
                let target = key(body.target)?;
                let owner = self
                    .principal
                    .strip_prefix("user:")
                    .and_then(|p| p.parse().ok())
                    .ok_or_else(invalid)?;
                let ops = crate::cache_projector::project_addition(owner, source, &body)?;
                self.applied.messages.push((target, ops));
                self.applied.refresh = true;
            }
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
                if !valid_removals(&x) {
                    return Err(invalid());
                }
                for r in x.removals {
                    ops.remove_messages.push((target.clone(), r.message_id));
                }
                self.applied.messages.push((target, ops));
                self.applied.refresh = true;
            }
            HistoryChanged(x) => self.repair(key(x.target)?),
            MessageChanged(x) => {
                if !valid_marker(&x) {
                    return Err(invalid());
                }
                // Neither a visibility floor nor an animation is authoritative here.
                let target = key(x.target)?;
                let selector = (target.clone(), x.message_id);
                if !self.applied.exact.contains(&selector) {
                    self.applied.exact.push(selector);
                }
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
                self.recent_reactions = true;
            }
            ThreadChanged(_hint) => {
                self.threads.add(_hint.target, _hint.thread_root_id, None)?;
            }
            MessagePinsChanged(_hint) => {
                self.threads.pins(_hint)?;
            }
            ReadStateChanged(x) => {
                if !valid_read(&x) {
                    return Err(invalid());
                }
                if let Some(_root) = x.thread_root_id {
                    self.threads.add(x.target, _root, Some(x.scope()))?;
                } else {
                    self.applied.unread.push(unread::markers(key(x.target)?));
                    self.dialog(x.target)?;
                }
            }
            UnreadMentionsChanged(x) => {
                if let Some(_root) = x.thread_root_id {
                    self.threads.scope(x.target, _root)?.mentions = true;
                } else {
                    self.applied.unread.push(unread::mentions(key(x.target)?));
                    self.dialog(x.target)?;
                }
            }
            UnreadReactionsChanged(x) => {
                if let Some(_root) = x.thread_root_id {
                    self.threads.scope(x.target, _root)?.reactions = true;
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
                if !valid_account_change(&_account, None) {
                    return Err(invalid());
                }
            }
            ConfigurationChanged(_) => self.applied.demand.config = true,
            // Administrative records have no consumer read, projection or delivery.
            WorkforceUserInfoChanged(_) => return Err(invalid()),
            SendStatusChanged(_hint) => {
                self.sender.status(_hint)?;
            }
            ScheduledMessagesChanged(_hint) => {
                self.sender.schedule(_hint)?;
            }
            ChatPhotoUpdateChanged(_hint) => {
                self.visual.chat(_hint)?;
            }
            ChannelPhotoUpdateChanged(_hint) => {
                self.visual.channel(_hint)?;
            }
            ProfilePhotoUpdateChanged(_hint) => {
                self.visual.profile(_hint)?;
            }
            AssetChangeChanged(_hint) => {
                self.visual.asset(_hint)?;
            }
            _hint @ (InstalledPacksChanged(_)
            | StickerPackChanged(_)
            | StickerAssetChanged(_)
            | RecentStickersChanged(_)
            | FavoriteStickersChanged(_)) => {
                self.stickers.add(_hint)?;
            }
            _hint @ (ChatPhotoRepresentationChanged(_)
            | ProfilePhotoRepresentationChanged(_)
            | StickerAssetRepresentationChanged(_)) => {
                self.representations.add(_hint)?;
            }
            _change @ (DailyChanged(_)
            | DailyRemoved(_)
            | DailyAvailabilityChanged(_)
            | DailySeenChanged(_)
            | PostChanged(_)
            | PostRemoved(_)
            | PostLikesChanged(_)) => {
                self.publications.add(_change, &self.principal)?;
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
            _hint @ (ChatAdded(_)
            | ChatChanged(_)
            | ChatRemoved(_)
            | ChatMembersChanged(_)
            | ChatMemberPermissionsChanged(_)
            | ChatSettingsChanged(_)
            | JoinRequestsChanged(_)) => {
                self.rooms.add(&_hint)?;
            }
            _hint @ (BotCommandsChanged(_)
            | BotLaunchTargetChanged(_)
            | BotChanged(_)
            | BotPermissionsChanged(_)) => {
                self.bots.add(&_hint, &self.principal)?;
            }
            // Live wake only. The recipient position is never a signaling receipt.
            CallSignalsAvailable(_) => return Err(invalid()),
            // No selected endpoint proof in this worker.
            CallConnectionRefreshRequired(_) => return Err(invalid()),
            _hint @ (CallChanged(_)
            | GroupCallChanged(_)
            | GroupCallParticipantsChanged(_)
            | GroupCallInvitationChanged(_)
            | GroupCallStartReminderChanged(_)
            | CallPresentationChanged(_)
            | CallHistoryChanged(_)
            | GroupCallAccessChanged(_)) => {
                self.calls.add(_hint, &self.principal)?;
            }
            _hint @ (PaymentChanged(_)
            | RefundChanged(_)
            | MyEntitlementsChanged(_)
            | MyBoostsChanged(_)
            | BoostStatusChanged(_)) => {
                self.benefits.add(&_hint)?;
            }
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
    /// Only a fresh disclosure can lift quarantine. An explicit end or a definite
    /// target miss can finish the read while leaving the conversation hidden.
    async fn restore_history_heads(&self, page: &mut Page) -> Result<(), TinkleError> {
        let mut remaining = 2 * 1024 * 1024;
        for target in &page.access {
            let request = p::GetHistoryRequest {
                target: Some(parse_target_key(target)?),
                limit: 1,
                ..Default::default()
            };
            let wire = match self
                .update_rpc(tinkle_sdk_schema::sync::GET_HISTORY_METHOD, &request)
                .await
            {
                // PermissionDenied and Unauthenticated invalidate session authority.
                Err(
                    e @ TinkleError::Syntra(syntra_core::SyntraError::Rpc {
                        code: crate::ErrorCode::NotFound,
                        ..
                    }),
                ) if !e.is_unknown_outcome() => {
                    self.check_owner_read(None)?;
                    page.applied.hidden.push(target.clone());
                    continue;
                }
                result => result?,
            };
            if wire.len() > remaining {
                return Err(invalid());
            }
            remaining -= wire.len();
            // Do not let protobuf merging turn conflicting boundaries into an end.
            crate::service_catalog::mutation_response::exact_fields(
                ".tinkle.v1.GetHistoryResponse",
                &wire,
            )
            .map_err(|_| invalid())?;
            let mut history = p::GetHistoryResponse::decode(&*wire).map_err(|_| invalid())?;
            if history.messages.is_empty()
                && history.more_available == Some(false)
                && history.count == 0
                && history.offset_id_offset.is_none()
            {
                page.applied.hidden.push(target.clone());
                continue;
            }
            if history.messages.len() != 1
                || history.count < 0
                || history.offset_id_offset.is_some_and(|id| id <= 0)
            {
                return Err(invalid());
            }
            let head = history.messages.pop().ok_or_else(invalid)?;
            if head.target != request.target
                || page.applied.messages.iter().any(|(key, ops)| {
                    key == target
                        && ops
                            .remove_messages
                            .iter()
                            .any(|(_, id)| *id == head.message_id)
                })
            {
                return Err(invalid());
            }
            let ops = page.body_ops(target, &head)?;
            page.applied.restored.push((target.clone(), ops));
        }
        // A same-page body may predate withdrawal. Only the fresh history read
        // can hydrate it. Keep terminal removals, but never scan hidden targets.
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
        let admission = self.recipient_admission();
        if admission_changed(&admission)
            || matches!(path, GET_UPDATE_STATE | LIST_UPDATES) && !self.recipient_call_admitted()
        {
            return Err(invalid());
        }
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
        if admission_changed(&admission) {
            return Err(invalid());
        }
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
        let pos = if let Some(database) = self.pass_database.clone() {
            let account = self
                .call_generation
                .as_ref()
                .and_then(|g| g.profile.get())
                .ok_or_else(invalid)?
                .account_digest();
            self.cloud_db(move |db| q.protected_position(db, &namespace, &account, &database))
                .await
                .inspect_err(|_| self.refuse_recipient_progress())?
        } else {
            self.cloud_db(move |db| q.position(db, &namespace)).await?
        };
        let pos = if self.incremental_sync_enabled() {
            pos.retain_discovery_for_incremental()
        } else {
            pos
        };
        // A deployment grant must independently cover the billing partition.
        let pos = if self.committed_sync_enabled() && self.recipient_billing_admitted() {
            pos.require_inventory_build(self.cloud_namespace.clone())
        } else {
            pos
        };
        // Bind every supervisor capture, including a resumed build written by an
        // older client. Direct storage projections do not run discovery.
        Ok(if self.committed_sync_enabled() {
            pos.require_discovery(self.cloud_namespace.clone())
        } else {
            pos
        })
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

    /// A replacement scan can establish new eligibility without starting
    /// another recipient cut. Initial and reset builds are already armed.
    pub(super) async fn arm_rediscovery(&self, pass: &Pass) -> Result<(), TinkleError> {
        let pos = self.position(pass).await?;
        if pos.pending() != Pending::Build {
            let caller = self.background_clone();
            self.cloud_db(move |db| {
                pos.begin_rediscovery(db, || {
                    caller.incremental_sync_enabled() && caller.check_cloud_generation().is_ok()
                })
            })
            .await?;
        }
        Ok(())
    }

    async fn initial_cut(&self, pos: Position) -> Result<(), TinkleError> {
        let admission = self.recipient_admission();
        let wire = self
            .update_rpc(GET_UPDATE_STATE, &p::GetUpdateStateRequest {})
            .await?;
        let next = starting_cut(&wire)?;
        let account = self.recipient_account_rebuild().await?;
        let repair = account.clone();
        let owner = self.background_clone();
        self.cloud_db(move |db| {
            let transition = Transition::Cut(&next);
            let pos = pos.rebuild_config(account.is_some());
            let transition =
                account
                    .as_ref()
                    .map_or(transition, |account| Transition::AccountCut {
                        next: &next,
                        account,
                    });
            pos.commit(db, transition, || {
                !admission_changed(&admission) && owner.check_owner_read(None).is_ok()
            })
        })
        .await?;
        if let Some(scope) = self
            .call_generation
            .as_ref()
            .and_then(|g| g.inventory.get())
        {
            scope.refresh();
        }
        if let Some(work) = repair {
            let generation = self.call_generation.as_ref().ok_or_else(invalid)?;
            generation.cloud.hint();
            wake_account_repair(self, generation, &work);
        }
        Ok(())
    }

    /// Always recover the original work before a new list request. Dispatching
    /// demand is not evidence that its independent owner has finished reading.
    pub(super) async fn begin_updates(
        &self,
        pass: &Pass,
        mgr: &SyncManager,
    ) -> Result<Option<(Position, String)>, TinkleError> {
        let pos = self.position(pass).await?;
        // A pending build owns a durable cut even though it cannot poll yet.
        let existing = pos.pending() == Pending::Build || pos.checkpoint().is_some();
        if !self.recipient_progress_allowed(existing) {
            self.refuse_recipient_progress();
            return Err(invalid());
        }
        if pos.pending() != Pending::None {
            let generation = self.call_generation.as_ref().ok_or_else(invalid)?;
            self.check_owner_read(None)?;
            let demand = pos.demand();
            if demand.sessions {
                self.session_state.withdraw_recipient(generation.clone());
            }
            if demand.config {
                generation.cloud.repair(pos.config_revision());
            }
            if demand.actions {
                mgr.mark_action_hint();
            }
            let (pos, _repair) = self
                .cloud_db(move |db| {
                    if pos.pending() == Pending::Build {
                        pos.resume_discovery(db)?;
                    }
                    let repair = pos.account_repair(db)?;
                    Ok((pos, repair))
                })
                .await?;
            {
                generation.account_updates.repair(_repair.0, _repair.1);
                // The profile worker retries its missing row and starts fresh on
                // every generation. Re-invalidating here would fence its own reads.
                if _repair.3 && !demand.sessions {
                    self.session_state.withdraw_recipient(generation.clone());
                }
            }
            return Ok(Some((pos, String::new())));
        } else if pos.checkpoint().is_none() {
            self.initial_cut(pos).await?;
        }
        Ok(None)
    }

    /// A build is a barrier. A refresh is not: poll from the applied position
    /// even while a target is failing, without acknowledging unfinished reads.
    pub(super) async fn update_step(
        &self,
        pass: &Pass,
        scanned: bool,
    ) -> Result<Step, TinkleError> {
        // This proof survives every await, even when a partial or a repair
        // page cannot use the separate terminal read-owner barrier.
        let admission = self.recipient_admission();
        if admission_changed(&admission) {
            return Err(invalid());
        }
        let generation = self.call_generation.as_ref().ok_or_else(invalid)?;
        let dialogs = generation.dialogs.revision();
        // A failed live withdrawal may be the only work on a quiet poll.
        self.flush_call_access().await?;
        let mut pos = self.position(pass).await?;
        if pos.pending() == Pending::Build && !scanned {
            return Ok(Step::Scan);
        }
        // Cold discovery normally runs after publication. A committed pass must
        // admit its positive counts first, one bounded batch per turn.
        if scanned && self.committed_sync_enabled() {
            if let Some(after) = generation.cloud.unread_after(pass.id, dialogs) {
                let scope = self.recipient_deployment().await?;
                let next = self.discover_unread(pass, &scope, after, dialogs).await?;
                generation.cloud.record_unread(pass.id, dialogs, next);
                if next.is_some() {
                    return Ok(Step::More);
                }
            }
        }
        if scanned && pos.pending() != Pending::None {
            let terminal = pos.pending() == Pending::Refresh && !pos.partial();
            if pos.pending() == Pending::Refresh {
                let (prior, broad) = self
                    .cloud_db(move |db| {
                        let broad = pos.requires_dialog_repair(db)?;
                        Ok((pos, broad))
                    })
                    .await?;
                if broad {
                    // The recovered history no longer agrees with the prior
                    // list. Keep the obligation and run unfiltered discovery.
                    return Ok(Step::Rescan);
                }
                pos = prior;
            }
            if terminal {
                pos = timeout(PAGE_TIME, publications::rebuild(self, pass, pos))
                    .await
                    .map_err(|_| invalid())??;
                if publications::more_due(self, pass).await? {
                    return Ok(Step::More);
                }
            }
            if pos.pending() == Pending::Build {
                let (next, more) =
                    timeout(PAGE_TIME, calls::continue_build(self, pass, pos, dialogs))
                        .await
                        .map_err(|_| invalid())??;
                if more {
                    return Ok(Step::More);
                }
                let (next, more) =
                    timeout(PAGE_TIME, rooms::continue_build(self, pass, next, dialogs))
                        .await
                        .map_err(|_| invalid())??;
                if more {
                    return Ok(Step::More);
                }
                pos = next;
            }
            self.finish_recipient_scan_at(pos, dialogs).await?;
            if terminal {
                if self.incremental_sync_enabled() {
                    let finished = self.position(pass).await?;
                    if self
                        .cloud_db(move |db| finished.awaiting_discovery_poll(db))
                        .await?
                    {
                        return Ok(Step::More);
                    }
                }
                return Ok(Step::Done);
            }
            pos = self.position(pass).await?;
        }
        let pos = self.publication_fence(pos, pass).await?;
        let pos = self.cloud_db(move |db| pos.fence_bots(db)).await?;
        let mut pos = self.cloud_db(move |db| pos.fence_calls(db)).await?;
        let after = pos.checkpoint().ok_or_else(invalid)?;
        let revision = generation.dialogs.revision();
        let barrier = configuration::Barrier::capture(self).await?;
        let catalog_epoch = generation.sticker_catalog.load(Ordering::SeqCst);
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
        let names = match &result {
            Complete(batch)
                if scanned && self.incremental_sync_enabled() && !batch.updates.is_empty() =>
            {
                batch
                    .updates
                    .iter()
                    .map(|entry| match &entry.change {
                        Some(p::update::Change::DialogChanged(row)) => key(row.target).ok(),
                        _ => None,
                    })
                    .collect::<Option<HashSet<_>>>()
            }
            _ => None,
        };
        let history_only = matches!(&result, Complete(batch)
            if !batch.updates.is_empty() && batch.updates.iter().all(|entry|
                matches!(entry.change, Some(p::update::Change::HistoryChanged(_)))));
        let partial = matches!(result, Partial(_));
        let unchanged = matches!(&result, CaughtUp(state) if state.checkpoint.as_ref() == after);
        let mut page = Page::new(pass.principal.clone());
        let next = match result {
            ResetRequired(reset) => {
                generation.activity.fence_management();
                generation.room_demand.invalidate_all();
                generation.bot_demand.invalidate_all();
                if let Some(rooms) = generation.activity.boost_status.get() {
                    rooms.invalidate_all();
                }
                let next = token(reset.baseline)?;
                let account = self.recipient_account_rebuild().await?;
                let repair = account.clone();
                let owner = self.background_clone();
                self.cloud_db(move |db| {
                    let transition = Transition::Reset(&next);
                    let pos = pos.rebuild_config(account.is_some());
                    let transition =
                        account
                            .as_ref()
                            .map_or(transition, |account| Transition::AccountReset {
                                next: &next,
                                account,
                            });
                    pos.commit(db, transition, || {
                        !admission_changed(&admission) && owner.check_owner_read(None).is_ok()
                    })
                })
                .await?;
                if let Some(scope) = generation.inventory.get() {
                    scope.refresh();
                }
                if let Some(work) = repair {
                    wake_account_repair(self, generation, &work);
                }
                return Ok(Step::Rescan);
            }
            CaughtUp(s) => token(Some(s))?,
            Complete(batch) | Partial(batch) => {
                let bot_withdrawal = bots::Withdrawal::begin(generation, pass, &batch.updates);
                generation.activity.withdraw(&batch.updates);
                generation.room_demand.hints(&batch.updates);
                let prior = after.to_vec();
                let next = token(batch.next_state);
                // No batch can repeat its input. Still apply independently
                // valid withdrawals before refusing the rest of the page.
                let blocked = !next.as_ref().is_ok_and(|n| n.as_ref() != after);
                let mut failure = None;
                let (mut account, blocked) = {
                    let owner = self.check_owner_read(None)?;
                    if pass.principal != format!("user:{owner}") {
                        return Err(invalid());
                    }
                    let (mut work, valid) = account_withdrawal(owner, &batch.updates);
                    if !work.is_empty() {
                        if let Err(error) = self.bind_recipient_account(owner, &mut work).await {
                            failure = Some(error);
                            work = Default::default();
                        }
                    }
                    ((!work.is_empty()).then_some(work), blocked || !valid)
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
                if blocked || batch.updates.iter().any(requires_independent_withdrawal) {
                    if let Some(work) = account.take() {
                        pos = match self.withdraw_recipient_account(pos, &work).await {
                            Ok(pos) => pos,
                            Err(error) => {
                                failure = Some(error);
                                self.withdrawal_position(pass).await?
                            }
                        };
                    }
                }
                if !denied.is_empty() {
                    let owner = self.background_clone();
                    let thread_page = Some(threads::page_digest(&wire));
                    let quarantine = self
                        .cloud_db(move |db| {
                            pos.quarantine_page(db, &denied, thread_page.as_ref(), || {
                                owner.check_owner_read(None).is_ok()
                            })
                        })
                        .await
                        .and_then(|pos| pos.ok_or_else(invalid));
                    pos = match quarantine {
                        Ok(pos) => pos,
                        Err(error) => {
                            failure.get_or_insert(error);
                            self.withdrawal_position(pass).await?
                        }
                    };
                }
                {
                    // A failed withdrawal must not skip independent domains. A
                    // recaptured proof may only be used for further withdrawals.
                    macro_rules! withdraw {
                        ($operation:expr) => {
                            pos = match $operation.await {
                                Ok(pos) => pos,
                                Err(error) => {
                                    failure.get_or_insert(error);
                                    self.withdrawal_position(pass).await?
                                }
                            };
                        };
                    }
                    if let Some(withdrawal) = bot_withdrawal {
                        withdraw!(withdrawal.apply(self, pass, pos));
                    }
                    withdraw!(rooms::withdraw(self, pass, pos, &batch.updates, &wire));
                    withdraw!(calls::withdraw(self, pass, pos, &batch.updates));
                    withdraw!(self.withdraw_publications(pos, pass, &batch.updates));
                    withdraw!(benefits::withdraw(self, pass, pos, &batch.updates));
                    page.applied.account = account;
                }
                if blocked {
                    failure.get_or_insert_with(invalid);
                }
                // Keep scanning past rejected siblings. Page::project validates the
                // entire removal list before staging any of its identities.
                for entry in batch.updates {
                    if failure.is_some()
                        && !matches!(entry.change, Some(p::update::Change::MessagesRemoved(_)))
                    {
                        continue;
                    }
                    // The outbox uses ServerTrust::outbox_namespace(), not the cut's binding hash.
                    if let Err(error) = entry
                        .change
                        .ok_or_else(invalid)
                        .and_then(|change| page.project(change, &self.cloud_namespace))
                    {
                        failure.get_or_insert(error);
                    }
                }
                // Never split a valid page, even if a later read or checkpoint write fails.
                if let Some(error) = failure {
                    let mut removals = page.applied.messages;
                    removals.retain(|(_, ops)| !ops.remove_messages.is_empty());
                    if !removals.is_empty() && pos.checkpoint() == Some(&prior) {
                        let owner = self.background_clone();
                        let principal = page.principal;
                        self.cloud_db(move |db| {
                            pos.withdraw_messages(db, &removals, || {
                                owner
                                    .check_owner_read(None)
                                    .is_ok_and(|id| principal == format!("user:{id}"))
                            })
                        })
                        .await?;
                    }
                    return Err(error);
                }
                if page.applied.demand.actions && page.applied.demand.config {
                    page.applied.account = Some(
                        self.recipient_account_rebuild()
                            .await?
                            .ok_or_else(invalid)?,
                    );
                }
                next?
            }
        };
        if !page.threads.is_empty() || !page.applied.exact.is_empty() {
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
        if page.recent_reactions {
            let owner = self.check_owner_read(None)?;
            if pass.principal != format!("user:{owner}") {
                return Err(invalid());
            }
            page.applied.recent_reactions = Some(self.fetch_recent_reactions(owner).await?);
        }
        let pos = timeout(
            PAGE_TIME,
            page.stickers.reconcile(self, pass, pos, &mut page.applied),
        )
        .await
        .map_err(|_| invalid())??;
        let (pos, sender) = timeout(
            PAGE_TIME,
            page.sender.reconcile(self, pass, pos, &mut page.applied),
        )
        .await
        .map_err(|_| invalid())??;
        let (pos, visual) = timeout(
            PAGE_TIME,
            page.visual.reconcile(self, pass, pos, &mut page.applied),
        )
        .await
        .map_err(|_| invalid())??;
        let (pos, photos) = timeout(
            PAGE_TIME,
            page.representations
                .reconcile(self, pass, pos, &mut page.applied),
        )
        .await
        .map_err(|_| invalid())??;
        let pos = timeout(PAGE_TIME, page.publications.reconcile(self, pass, pos))
            .await
            .map_err(|_| invalid())??;
        let (pos, benefits) = timeout(PAGE_TIME, page.benefits.reconcile(self, pass, pos))
            .await
            .map_err(|_| invalid())??;
        let bot_revision = page.bots.read_fence(generation);
        let pos = timeout(PAGE_TIME, page.bots.reconcile(self, pass, pos))
            .await
            .map_err(|_| invalid())??;
        let pos = timeout(PAGE_TIME, page.calls.reconcile(self, pass, pos))
            .await
            .map_err(|_| invalid())??;
        let pos = timeout(PAGE_TIME, page.rooms.reconcile(self, pass, pos))
            .await
            .map_err(|_| invalid())??;
        let (pos, scoped) = if history_only && scanned && self.incremental_sync_enabled() {
            let applied = std::mem::take(&mut page.applied);
            let (pos, applied, scoped) = self
                .cloud_db(move |db| {
                    let mut pos = pos;
                    let scoped = pos.plan_history_repair(db, &applied)?;
                    Ok((pos, applied, scoped))
                })
                .await?;
            page.applied = applied;
            (pos, scoped)
        } else {
            (pos, false)
        };
        let (pos, renewal) = if let Some(names) = names {
            self.cloud_db(move |db| {
                let proof =
                    pos.capture_dialog_refresh(db, &names.into_iter().collect::<Vec<_>>())?;
                Ok((pos, proof))
            })
            .await?
        } else {
            (pos, None)
        };
        let refresh = page.applied.refresh || !scoped && !page.applied.targets.is_empty();
        let config = page.applied.demand.config || pos.demand().config;
        let (cache, prior) = pos.config_revision();
        // A mixed page can already have persisted an independent withdrawal
        // at the old token, even if no remaining sibling requests a scan.
        let rescan = page.applied.needs_refresh()
            || self.committed_sync_enabled() && scanned && pos.pending() != Pending::None;
        // A terminal page without new work bypasses Transition::Scanned. It
        // must meet the same read-owner barrier before advancing the token.
        let barrier = barrier.filter(|_| !partial && !rescan && pos.pending() == Pending::None);
        let owner = self.background_clone();
        let principal = page.principal;
        let g = generation.clone();
        let account = page.applied.account.clone();
        let catalog_changed = page.applied.stickers.is_some();
        let (live, _waiter) = tokio::sync::oneshot::channel::<()>();
        self.cloud_db(move |db| {
            let pos = match &barrier {
                Some(b) => b.bind(pos, &g)?,
                None => pos,
            };
            let change = if unchanged {
                Transition::Unchanged
            } else {
                Transition::Page {
                    next: &next,
                    partial,
                    applied: &page.applied,
                }
            };
            g.dialogs
                .with_revision(revision, || {
                    Ok(pos.commit(db, change, || {
                        if barrier.as_ref().is_some_and(|b| !b.current(&owner, &g)) {
                            return false;
                        }
                        if bot_revision
                            .is_some_and(|v| !crate::sending::direct::bots::current(&g, v))
                        {
                            return false;
                        }
                        if admission_changed(&admission) {
                            return false;
                        }
                        if catalog_changed
                            && g.sticker_catalog.load(Ordering::SeqCst) != catalog_epoch
                        {
                            return false;
                        }
                        if !sender.current() {
                            return false;
                        }
                        if visual.as_ref().is_some_and(|guard| !guard.current()) {
                            return false;
                        }
                        if photos.as_ref().is_some_and(|guard| !guard.current()) {
                            return false;
                        }
                        if live.is_closed() || !benefits.current() {
                            return false;
                        }
                        owner
                            .check_owner_read(None)
                            .is_ok_and(|id| principal == format!("user:{id}"))
                    }))
                })
                .map_err(|_| StorageError::CacheScopeChanged)?
        })
        .await?;
        self.check_cloud_generation()?;
        if catalog_changed {
            // The just-committed order may have introduced packs without
            // details. The sweep that ran before this poll cannot attest it.
            generation.sticker_pending.store(true, Ordering::SeqCst);
            generation.sticker_viewers.send_replace(());
        }
        if config {
            // A successful page advances the checked local revision exactly once.
            generation.cloud.repair((cache, prior + 1));
        }
        if let Some(work) = &account {
            wake_account_repair(self, generation, work);
        }
        if refresh {
            generation.dialogs.hint(&[]);
        }
        if let Some(renewal) = renewal {
            let expected = revision.wrapping_add(1);
            // The page and broad refresh obligation are already durable.
            // Losing this optional in-pass proof only costs a full rescan.
            return Ok(
                match timeout(PAGE_TIME, self.recheck_dialogs(pass, renewal, expected)).await {
                    Ok(Ok(())) => Step::Dialogs(expected),
                    Ok(Err(error)) if error.recovery_decision() == RecoveryDecision::Auth => {
                        return Err(error)
                    }
                    _ => Step::Rescan,
                },
            );
        }
        if scoped {
            // Both lanes were rearmed atomically with this page. No unrelated
            // dialog or history needs another admission turn.
            Ok(Step::Scan)
        } else if rescan {
            Ok(Step::Rescan)
        } else if partial {
            Ok(Step::More)
        } else if !scanned {
            // The recipient round finished, but the scan must still retire its
            // own durable obligations before publishing completion.
            Ok(Step::Scan)
        } else if self.committed_sync_enabled() && publications::more_due(self, pass).await? {
            Ok(Step::More)
        } else {
            Ok(Step::Done)
        }
    }

    async fn recheck_dialogs(
        &self,
        pass: &Pass,
        proof: tinkle_sdk_storage::updates::DialogRefresh,
        revision: u64,
    ) -> Result<(), TinkleError> {
        let mut scan = DialogScan::default();
        let page = self
            .load_dialogs_at_revision(&mut scan, 100, Some(pass.incarnation), revision)
            .await?;
        if scan.more() || page.dialogs.len() > 100 || !self.incremental_sync_enabled() {
            return Err(invalid());
        }
        let members = page
            .dialogs
            .into_iter()
            .map(|row| Ok((key(row.target)?, row.top_message, row.space_id)))
            .collect::<Result<Vec<_>, TinkleError>>()?;
        let pos = self
            .position(pass)
            .await?
            .rechecked_dialogs(proof, members)
            .map_err(|_| invalid())?;
        self.finish_recipient_scan_at(pos, revision).await
    }
}

fn requires_independent_withdrawal(entry: &p::Update) -> bool {
    use p::update::Change::*;
    // A mixed page may fail in another reader before the account transaction.
    !matches!(
        entry.change.as_ref(),
        Some(
            UserChanged(_)
                | ContactsChanged(_)
                | PeerBlockChanged(_)
                | PrivacyChanged(_)
                | NotificationSettingsChanged(_)
                | ContentSettingsChanged(_)
                | ProfilePhotosChanged(_)
                | SessionChanged(_)
        )
    )
}

fn account_withdrawal(
    owner: i64,
    entries: &[p::Update],
) -> (tinkle_sdk_storage::updates::AccountWithdrawal, bool) {
    use p::update::Change::*;
    use tinkle_sdk_schema::sync::{recipient_policy, RecipientPolicy};
    let mut work = tinkle_sdk_storage::updates::AccountWithdrawal::default();
    let mut valid = true;
    let mut probe = Page::new(format!("user:{owner}"));
    for entry in entries {
        let Some(change) = &entry.change else {
            valid = false;
            continue;
        };
        if matches!(
            recipient_policy(change),
            RecipientPolicy::LiveOnly | RecipientPolicy::Restricted
        ) || !valid_account_change(change, Some(owner))
        {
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
            ProfilePhotoRepresentationChanged(x)
                if x.user_id == owner
                    && x.photo_id > 0
                    && x.main_file_id > 0
                    && x.representation_revision > 0 =>
            {
                // A current avatar says nothing about nonselected gallery
                // entries. Keep their repair pending at the old checkpoint.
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
        client.session_state.withdraw_recipient(generation.clone());
    }
}

impl Client {
    async fn withdrawal_position(&self, pass: &Pass) -> Result<Position, TinkleError> {
        let next = self.position(pass).await?;
        let next = self.publication_fence(next, pass).await?;
        self.cloud_db(move |db| next.fence_bots(db)?.fence_calls(db))
            .await
    }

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

fn single_field(mut wire: &[u8], expected: u32) -> Result<&[u8], TinkleError> {
    let (tag, value) = field(&mut wire)?;
    if tag != expected || !wire.is_empty() {
        return Err(invalid());
    }
    Ok(value)
}

fn checkpoint_bytes(state: &[u8]) -> Result<bytes::Bytes, TinkleError> {
    let value = single_field(state, 1)?;
    if !(1..=16384).contains(&value.len()) {
        return Err(invalid());
    }
    Ok(bytes::Bytes::copy_from_slice(value))
}

fn starting_cut(wire: &[u8]) -> Result<bytes::Bytes, TinkleError> {
    checkpoint_bytes(single_field(wire, 1)?)
}

fn decode(wire: &[u8]) -> Result<p::list_updates_response::Result, TinkleError> {
    use p::list_updates_response::Result::{CaughtUp, Complete, Partial, ResetRequired};
    let mut rest = wire;
    let (tag, mut batch) = field(&mut rest)?;
    if !rest.is_empty() {
        return Err(invalid());
    }
    match tag {
        1 => {
            return Ok(CaughtUp(p::UpdateState {
                checkpoint: checkpoint_bytes(batch)?,
            }))
        }
        4 => {
            return Ok(ResetRequired(p::UpdateResetRequired {
                baseline: Some(p::UpdateState {
                    checkpoint: starting_cut(batch)?,
                }),
            }));
        }
        2 | 3 => {}
        _ => return Err(invalid()),
    }
    let mut updates = Vec::new();
    let mut state = None;
    let mut invalid_state = false;
    while !batch.is_empty() {
        match field(&mut batch)? {
            (1, raw) if updates.len() < LIMIT as usize => {
                // A bounded, independently framed sibling can still withdraw access.
                updates.push(decode_entry(raw).unwrap_or_default());
            }
            (2, raw) if state.is_none() && !invalid_state => match checkpoint_bytes(raw) {
                Ok(checkpoint) => state = Some(p::UpdateState { checkpoint }),
                Err(_) => invalid_state = true,
            },
            (2, _) => invalid_state = true,
            _ => return Err(invalid()),
        }
    }
    if tag == 2 && updates.is_empty() {
        return Err(invalid());
    }
    let batch = p::UpdateBatch {
        updates,
        next_state: if invalid_state { None } else { state },
    };
    Ok(if tag == 2 {
        Complete(batch)
    } else {
        Partial(batch)
    })
}

fn decode_entry(raw: &[u8]) -> Result<p::Update, TinkleError> {
    tinkle_sdk_schema::sync::validate_update_selectors(raw).map_err(|_| invalid())?;
    let mut rest = raw;
    let (tag, body) = field(&mut rest)?;
    if !rest.is_empty() || matches!(tag, 11 | 54 | 56) && !body.is_empty() {
        return Err(invalid());
    }
    if matches!(tag, 6 | 9 | 10 | 16 | 18 | 19) && body.len() > 1100 {
        return Err(invalid());
    }
    match tag {
        28..=35 => account_wire(tag, body)?,
        41..=44 if !visual_jobs::valid_wire(raw) => return Err(invalid()),
        67 | 71 if body.len() > 256 * 1024 => return Err(invalid()),
        68..=70 | 72..=73 if body.len() > 64 => return Err(invalid()),
        _ => {}
    }
    crate::service_catalog::mutation_response::exact_fields(".tinkle.v1.Update", raw)
        .map_err(|_| invalid())?;
    p::Update::decode(raw).map_err(|_| invalid())
}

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
    fn recipient_wire_round_preserves_filtered_progress_and_explicit_reset() {
        use p::list_updates_response::Result::{CaughtUp, ResetRequired};
        let cut = starting_cut(b"\x0a\x04\x0a\x02\x00\xff").unwrap();
        assert_eq!(
            p::ListUpdatesRequest {
                after_checkpoint: cut,
                limit: LIMIT
            }
            .encode_to_vec(),
            b"\x0a\x02\x00\xff\x10\x20"
        );
        let Partial(first) = decode(b"\x1a\x09\x12\x07\x0a\x05round").unwrap() else {
            panic!("filtered prefix must continue");
        };
        assert!(first.updates.is_empty());
        assert_eq!(token(first.next_state).unwrap().as_ref(), b"round");
        let Complete(last) =
            decode(b"\x12\x0e\x0a\x05\xb2\x01\x02\x08\x07\x12\x05\x0a\x03end").unwrap()
        else {
            panic!("missing final room withdrawal");
        };
        assert!(matches!(
            &last.updates[..],
            [p::Update {
                change: Some(p::update::Change::ChatRemoved(p::ChatRemoved {
                    chat_id: 7
                }))
            }]
        ));
        let CaughtUp(current) = decode(b"\x0a\x05\x0a\x03end").unwrap() else {
            panic!("expected terminal state");
        };
        assert_eq!(token(last.next_state).unwrap(), current.checkpoint);
        let ResetRequired(reset) = decode(b"\x22\x0b\x0a\x09\x0a\x07rebuild").unwrap() else {
            panic!("reset must remain distinct from progress");
        };
        assert_eq!(token(reset.baseline).unwrap().as_ref(), b"rebuild");
    }

    #[test]
    fn checkpoint_fields_are_single_and_opaque_before_merge() {
        let state = [10, 2, 0xff, 0];
        let cut = [10, 4, 10, 2, 0xff, 0];
        assert_eq!(starting_cut(&cut).unwrap().as_ref(), [0xff, 0]);
        assert!(starting_cut(&[cut, cut].concat()).is_err());
        for raw in [&[][..], &[10, 0], &[18, 1, 7], &[state, state].concat()] {
            let nested = [&[10, raw.len() as u8][..], raw].concat();
            assert!(starting_cut(&nested).is_err());
            assert!(decode(&[&[10, raw.len() as u8][..], raw].concat()).is_err());
            assert!(decode(&[&[34, nested.len() as u8][..], &nested].concat()).is_err());
        }
        // A malformed state invalidates progress but not independent withdrawals.
        let change = p::Update {
            change: Some(p::update::Change::ConversationAccessChanged(
                p::ConversationAccessChanged {
                    target: Some(parse_target_key("target:room:7").unwrap()),
                },
            )),
        };
        let mut batch = p::UpdateBatch {
            updates: vec![change.clone()],
            next_state: Some(p::UpdateState {
                checkpoint: vec![7].into(),
            }),
        }
        .encode_to_vec();
        batch.extend([18, 4, 10, 2, 0xff, 0]);
        let Partial(decoded) = decode(&[&[26, batch.len() as u8][..], &batch].concat()).unwrap()
        else {
            panic!()
        };
        assert!(decoded.next_state.is_none());
        assert_eq!(decoded.updates, [change]);
        for tag in [5, 10, 13, 27] {
            let mut raw = Vec::new();
            prost::encoding::encode_key(tag, prost::encoding::WireType::LengthDelimited, &mut raw);
            raw.extend([8, 10, 2, 8, 7, 10, 2, 16, 8]);
            assert!(decode_entry(&raw).is_err());
        }
    }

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
                matches!(tag, 11 | 29 | 32 | 33 | 36 | 39 | 40 | 54 | 56 | 65),
                "{tag}"
            );
            if tag == 11 {
                assert!(page.recent_reactions && !page.applied.needs_refresh());
            } else if matches!(tag, 36 | 39 | 40) {
                assert!(!page.stickers.is_empty() && !page.applied.needs_refresh());
            } else if tag == 65 {
                assert!(page.calls.history && !page.applied.needs_refresh());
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
