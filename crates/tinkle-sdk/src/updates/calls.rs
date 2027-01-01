//! Read-only recovery. No endpoint selection, connection material or event delivery.
use super::*;
use crate::service_catalog::mutation_response::exact_fields;
use p::{call_reference::Kind, update::Change};
use sha2::{Digest, Sha256};
use std::collections::{BTreeMap, BTreeSet};
use tinkle_sdk_schema::methods::callsservice as rpc;
use tinkle_sdk_storage::updates::calls::{Fact, Resource, Scope};

#[path = "calls_validation.rs"]
mod validation;
use validation::*;
#[path = "calls/groups.rs"]
mod groups;
#[path = "calls/lists.rs"]
mod lists;
#[path = "calls/pages.rs"]
mod pages;
pub(in crate::client::cloud) use groups::GroupSweep;
pub(in crate::client::cloud) use lists::CallListSweep;

fn scope(change: &Change) -> Option<Scope> {
    Some(match change {
        Change::CallChanged(x) => Scope::Direct(x.call?.call_id),
        Change::GroupCallChanged(x) => Scope::Group(x.group_call.as_ref()?.group_call_id),
        Change::GroupCallParticipantsChanged(x) => Scope::Group(x.group_call_id),
        Change::GroupCallInvitationChanged(x) => Scope::Group(x.invitation?.group_call_id),
        Change::GroupCallStartReminderChanged(x) => Scope::Group(x.group_call_id),
        Change::GroupCallAccessChanged(x) => Scope::Group(x.group_call_id),
        Change::CallPresentationChanged(x) => match x.call?.kind? {
            Kind::CallId(n) => Scope::Direct(n),
            Kind::GroupCallId(n) => Scope::Group(n),
        },
        Change::CallHistoryChanged(_) => Scope::History,
        _ => return None,
    })
}

fn admitted_owner(client: &Client) -> Result<i64, TinkleError> {
    let id = client.check_owner_read(None)?;
    let source = client.trust_source.try_read().map_err(|_| invalid())?;
    let TrustSource::Returning { trust, .. } = &*source else {
        return Err(invalid());
    };
    if trust.outbox_namespace() != client.cloud_namespace {
        return Err(invalid());
    }
    #[cfg(test)]
    if *trust != crate::session_review_tests::support::trust() {
        return Err(invalid());
    }
    #[cfg(not(test))]
    if !client.committed_sync_enabled() {
        return Err(invalid());
    }
    Ok(id)
}

fn owner(client: &Client, pass: &Pass) -> Result<i64, TinkleError> {
    let id = admitted_owner(client)?;
    if pass.principal != format!("user:{id}")
        || client
            .call_generation
            .as_ref()
            .and_then(|g| g.account_incarnation.get())
            .is_some_and(|&n| n != pass.incarnation)
    {
        return Err(invalid());
    }
    Ok(id)
}

impl Client {
    pub(crate) async fn flush_call_access(&self) -> Result<(), TinkleError> {
        let socket = self.call_generation.as_ref().ok_or_else(invalid)?;
        let access = &socket.call_visibility.access;
        if !access.pending() || self.sqlite_storage().is_none() {
            return Ok(());
        }
        let owner = self.check_owner_read(None)?;
        let cache = match socket.account_incarnation.get() {
            Some(&n) => n,
            None => self.dialog_incarnation(owner).await?.ok_or_else(invalid)?,
        };
        let deployment = self.recipient_deployment().await?;
        let caller = self.background_clone();
        let access = access.clone();
        self.cloud_db(move |db| {
            access.flush(db, &format!("user:{owner}"), &deployment, cache, || {
                caller.check_owner_read(Some(owner)).is_ok()
            })
        })
        .await
    }
}

/// Read only a committed observation; a missing value is not a terminal event.
#[cfg(test)]
pub(super) async fn local(
    client: &Client,
    scope: Scope,
    resource: Resource,
) -> Result<Option<(u64, u32)>, TinkleError> {
    let id = admitted_owner(client)?;
    let principal = format!("user:{id}");
    let deployment = client.recipient_deployment().await?;
    let generation = client.call_generation.as_ref().ok_or_else(invalid)?;
    let private = matches!(scope, Scope::Group(_) | Scope::Inbox);
    if private && generation.call_visibility.access.pending() {
        return Ok(None);
    }
    let incarnation = match generation.account_incarnation.get() {
        Some(&n) => n,
        None => client.dialog_incarnation(id).await?.ok_or_else(invalid)?,
    };
    let result = client
        .cloud_db(move |db| {
            db.recipient_call_observation(&principal, incarnation, &deployment, scope, resource)
        })
        .await?;
    client.check_owner_read(Some(id))?;
    if private && generation.call_visibility.access.pending() {
        return Ok(None);
    }
    Ok(result)
}

// Retire old read evidence before checking siblings or issuing any private reads.
pub(super) async fn withdraw(
    client: &Client,
    pass: &Pass,
    pos: Position,
    updates: &[p::Update],
) -> Result<Position, TinkleError> {
    let mut scopes = BTreeSet::new();
    for change in updates.iter().filter_map(|u| u.change.as_ref()) {
        if let Some(s @ (Scope::Direct(1..) | Scope::Group(1..) | Scope::History)) = scope(change) {
            scopes.insert(s);
            if matches!(change, Change::GroupCallInvitationChanged(_)) {
                scopes.insert(Scope::Inbox);
            }
        }
    }
    if scopes.is_empty() {
        return Ok(pos);
    }
    let id = owner(client, pass)?;
    let visibility = &client
        .call_generation
        .as_ref()
        .ok_or_else(invalid)?
        .call_visibility;
    visibility.observe(updates);
    visibility.share_changes(updates);
    let caller = client.background_clone();
    client
        .cloud_db(move |db| {
            pos.withdraw_calls(db, scopes.into_iter().collect(), || {
                caller.check_owner_read(Some(id)).is_ok()
            })
        })
        .await
}

#[derive(Default)]
pub(super) struct Requests {
    calls: BTreeMap<Scope, Demand>,
    invitations: BTreeMap<i64, Fact>,
    inbox: bool,
    pub(super) history: bool,
}

/// A cut is not a call inventory. Only replay exact, previously disclosed
/// selectors, under the original build proof and the normal page read budget.
pub(super) async fn rebuild(
    client: &Client,
    pass: &Pass,
    pos: Position,
) -> Result<Position, TinkleError> {
    build_turn(client, pass, pos, false).await
}

async fn build_turn(
    client: &Client,
    pass: &Pass,
    mut pos: Position,
    nonfinal: bool,
) -> Result<Position, TinkleError> {
    client.flush_call_access().await?;
    let original = pass.clone();
    let deployment = client.recipient_deployment().await?;
    let (pos, scopes) = client
        .cloud_db(move |db| {
            let scopes = if nonfinal {
                pos.call_chunk_scopes(db, &original, &deployment)?
            } else {
                pos.call_rebuild_scopes(db, &original, &deployment)?
            };
            Ok((pos, scopes))
        })
        .await?;
    if !nonfinal && pos.call_rebuild_more() {
        // A floor changed after preflight. Never spend a second read budget
        // or release a build that now needs another private turn.
        return Err(invalid());
    }
    let mut requests = Requests::default();
    for scope in scopes {
        match scope {
            Scope::Direct(_) | Scope::Group(_) => {
                requests.calls.entry(scope).or_default();
            }
            Scope::Inbox => requests.inbox = true,
            Scope::History => requests.history = true,
        }
    }
    requests.reconcile(client, pass, pos).await
}

/// Spend at most one read budget before yielding to the foreground supervisor.
/// The last traversal remains part of the normal scan release.
pub(super) async fn continue_build(
    client: &Client,
    pass: &Pass,
    pos: Position,
    dialogs: u64,
) -> Result<(Position, bool), TinkleError> {
    let admission = client.recipient_admission();
    let pos = build_turn(client, pass, pos, true).await?;
    if !pos.call_rebuild_more() {
        return Ok((pos, false));
    }
    let id = owner(client, pass)?;
    let caller = client.background_clone();
    let (live, _waiter) = tokio::sync::oneshot::channel::<()>();
    client
        .cloud_db(move |db| {
            let pos = pos.save_call_chunk(db, || {
                !live.is_closed()
                    && !admission_changed(&admission)
                    && caller.check_owner_read(Some(id)).is_ok()
                    && caller
                        .call_generation
                        .as_ref()
                        .is_some_and(|g| g.dialogs.revision() == dialogs)
            })?;
            Ok((pos, true))
        })
        .await
}

#[derive(Default)]
struct Demand {
    snapshot: Option<Fact>,
    roster: u64,
    reminder: u64,
    shares: u64,
    withdrawn: bool,
}

impl Requests {
    pub(super) fn add(&mut self, change: Change, principal: &str) -> Result<(), TinkleError> {
        let key = match scope(&change) {
            Some(Scope::History) => {
                self.history = true;
                return Ok(());
            }
            Some(s @ (Scope::Direct(1..) | Scope::Group(1..))) => s,
            _ => return Err(invalid()),
        };
        let demand = self.calls.entry(key).or_default();
        if matches!(change, Change::GroupCallAccessChanged(_)) {
            if demand.snapshot.is_some()
                || demand.roster != 0
                || demand.reminder != 0
                || demand.shares != 0
                || self.invitations.values().any(|f| f.scope == key)
            {
                return Err(invalid());
            }
            demand.withdrawn = true;
            return Ok(());
        }
        if demand.withdrawn {
            return Err(invalid());
        }
        match change {
            Change::CallChanged(x) => {
                merge(
                    &mut demand.snapshot,
                    direct(x.call.ok_or_else(invalid)?, principal)?,
                )?;
            }
            Change::GroupCallChanged(x) => {
                let call = x.group_call.ok_or_else(invalid)?;
                merge(&mut demand.snapshot, group(&call)?)?;
            }
            Change::GroupCallInvitationChanged(x) => {
                let i = x.invitation.ok_or_else(invalid)?;
                let mut old = self.invitations.remove(&i.invitation_id);
                merge(&mut old, invitation(i, principal)?)?;
                self.invitations
                    .insert(i.invitation_id, old.ok_or_else(invalid)?);
            }
            Change::GroupCallParticipantsChanged(x) if x.participants_revision > 0 => {
                demand.roster = demand.roster.max(x.participants_revision);
            }
            Change::GroupCallStartReminderChanged(x) if x.revision > 0 => {
                demand.reminder = demand.reminder.max(x.revision);
            }
            Change::CallPresentationChanged(x) if x.revision > 0 => {
                demand.shares = demand.shares.max(x.revision);
            }
            _ => return Err(invalid()),
        }
        Ok(())
    }

    pub(super) async fn reconcile(
        self,
        client: &Client,
        pass: &Pass,
        pos: Position,
    ) -> Result<Position, TinkleError> {
        if self.calls.is_empty() && !self.history && !self.inbox {
            return Ok(pos);
        }
        let id = owner(client, pass)?;
        // A build has no pollable checkpoint. call_rebuild_scopes already
        // checked its pass, deployment, discovery and projection instead.
        let mut pos = if pos.pending() == Pending::Build {
            pos
        } else {
            let original = pass.clone();
            let deployment = client.recipient_deployment().await?;
            client
                .cloud_db(move |db| {
                    pos.check_sender_scope(db, &original, &deployment)?;
                    Ok(pos)
                })
                .await?
        };
        // A history/inbox-only final turn can also release an earlier group.
        let building = pos.pending() == Pending::Build;
        if building || self.calls.keys().any(|k| matches!(k, Scope::Group(_))) {
            if !building {
                client.flush_call_access().await?;
            }
            let socket = client.call_generation.as_ref().ok_or_else(invalid)?;
            pos.bind_call_access(socket.call_visibility.access.clone())
                .map_err(|_| invalid())?;
        }
        let mut reader = Reader {
            client,
            owner: id,
            remaining: LIMIT,
        };
        let mut facts = Vec::new();
        let mut guards = Vec::new();
        let mut refresh_inbox = self.inbox || !self.invitations.is_empty();
        for (key, demand) in self.calls {
            // Access loss is a durable negative only. Never reconstruct participation.
            if demand.withdrawn {
                continue;
            }
            let prior = pos.call_dependencies(key);
            // Reset traverses the inbox once, after every selected group.
            refresh_inbox |= prior.invitations && pos.pending() != Pending::Build;
            match key {
                Scope::Direct(call_id) => {
                    let request = p::GetCallRequest {
                        selector: Some(p::get_call_request::Selector::CallId(call_id)),
                    };
                    let r: p::GetCallResponse = reader.read(rpc::GET_CALL, &request).await?;
                    let call = r
                        .call
                        .filter(|c| c.call_id == call_id)
                        .ok_or_else(invalid)?;
                    let fact = direct(call, &pass.principal)?;
                    covers(demand.snapshot.as_ref(), &fact)?;
                    facts.push(fact);
                    if demand.shares > 0
                        || prior.shares && matches!(call.state, Some(p::call::State::Active(_)))
                    {
                        let shares = reader.shares(Kind::CallId(call_id)).await?;
                        facts.push(direct_shares(call, shares, demand.shares)?);
                    }
                }
                Scope::Group(group_call_id) => {
                    let visibility = &client
                        .call_generation
                        .as_ref()
                        .ok_or_else(invalid)?
                        .call_visibility;
                    let guard = visibility.watch_group(group_call_id);
                    let request = p::GetGroupCallRequest { group_call_id };
                    let r: p::GetGroupCallResponse =
                        reader.read(rpc::GET_GROUP_CALL, &request).await?;
                    let call = r
                        .group_call
                        .as_ref()
                        .filter(|c| c.group_call_id == group_call_id)
                        .ok_or_else(invalid)?;
                    if call.participants_revision < demand.roster {
                        return Err(invalid());
                    }
                    let fact = group(call)?;
                    if refresh_inbox
                        || demand.roster > 0
                        || demand.shares > 0
                        || prior.roster
                        || prior.shares
                    {
                        guards.push(guard);
                        guards.push(visibility.watch_snapshot(call));
                    }
                    covers(demand.snapshot.as_ref(), &fact)?;
                    facts.push(fact);
                    facts.push(reminder(&r, call, demand.reminder)?);
                    // Any group withdrawal retires all its disclosures. Reauthorize
                    // prior collections even on a reminder-only page or after reset.
                    let live = matches!(call.state, Some(p::group_call::State::StartedAt(_)));
                    let need_shares = demand.shares > 0 || live && prior.shares;
                    if demand.roster > 0 || need_shares || live && prior.roster {
                        let rows = reader.roster_pages(call, &guards).await?;
                        facts.push(roster(call, &rows, demand.roster)?);
                        if need_shares {
                            let shares = reader.shares(Kind::GroupCallId(group_call_id)).await?;
                            facts.push(group_shares(call, &rows, shares, demand.shares)?);
                        }
                    }
                }
                _ => return Err(invalid()),
            }
        }
        if refresh_inbox {
            let rows = reader.inbox_pages(&guards).await?;
            inbox(
                rows,
                &pass.principal,
                self.invitations,
                &mut facts,
                pos.pending() == Pending::Build,
            )?;
        }
        let mut terminal_ids = None;
        if self.history {
            // Rebuild planning reserves ten reads for history. Only this
            // final collection may use the additional 21 continuation reads.
            reader.remaining += 21;
            let request = p::ListCallHistoryRequest {
                page_size: Some(100),
                page_token: None,
            };
            let first = reader.read(rpc::LIST_CALL_HISTORY, &request).await?;
            let rows = reader.history_pages(first).await?;
            terminal_ids = Some(
                rows.entries
                    .iter()
                    .filter_map(|entry| match entry.call?.kind? {
                        Kind::CallId(id) => Some(id),
                        Kind::GroupCallId(_) => None,
                    })
                    .collect(),
            );
            facts.push(history(rows, id)?);
        }
        for guard in guards {
            guard.check()?;
        }
        client.check_owner_read(Some(id))?;
        pos.stage_calls(facts).map_err(|_| invalid())?;
        if let Some(ids) = terminal_ids {
            pos.stage_call_history_ends(ids).map_err(|_| invalid())?;
        }
        Ok(pos)
    }
}

struct Reader<'a> {
    client: &'a Client,
    owner: i64,
    remaining: i32,
}

impl Reader<'_> {
    // Each reply is capped independently. An unfinished collection fails the page.
    async fn read<M: Message + Default>(
        &mut self,
        method: &'static str,
        request: &impl Message,
    ) -> Result<M, TinkleError> {
        if self.remaining == 0 {
            return Err(invalid());
        }
        self.remaining -= 1;
        self.client.check_owner_read(Some(self.owner))?;
        let wire = Zeroizing::new(self.client.update_rpc(method, request).await.map_err(
            |mut error| {
                if let TinkleError::Syntra(syntra_core::SyntraError::Rpc { message, .. }) =
                    &mut error
                {
                    *message = "call list unavailable".into();
                }
                error
            },
        )?);
        if wire.len() > 16 * 1024 {
            return Err(invalid());
        }
        let output = tinkle_sdk_schema::methods::RPC_INVENTORY
            .iter()
            .find(|r| r.path == method)
            .ok_or_else(invalid)?
            .output_type;
        exact_fields(output, &wire)?;
        M::decode(wire.as_slice()).map_err(|_| invalid())
    }

    async fn shares(
        &mut self,
        kind: Kind,
    ) -> Result<p::ListCallPresentationsResponse, TinkleError> {
        let request = p::ListCallPresentationsRequest {
            call: Some(p::CallReference { kind: Some(kind) }),
        };
        self.read(rpc::LIST_CALL_PRESENTATIONS, &request).await
    }
}
