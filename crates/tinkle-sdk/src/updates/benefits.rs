//! Read-only recipient evidence. Owner inventory is published only with the page.
use super::*;
use crate::billing::validation;
use crate::service_catalog::mutation_response::exact_fields;
use p::{room_query_target::Room, update::Change};
use sha2::{Digest, Sha256};
use std::collections::BTreeMap;
use tinkle_sdk_schema::methods::{boostsservice as boosts, paymentsservice as ledger};

#[derive(PartialEq, Eq, PartialOrd, Ord)]
enum Selector {
    Refund(String),
    Payment(String),
    Entitlements,
    Inventory,
    Chat(i64),
    Channel(i64),
}

fn id(value: &str) -> bool {
    (1..=256).contains(&value.len())
        && !value.trim().is_empty()
        && !value.contains(char::is_control)
}

fn digest(row: &impl Message) -> [u8; 32] {
    Sha256::digest(Zeroizing::new(row.encode_to_vec()).as_slice()).into()
}

pub(super) fn display_identity(
    pass: &Pass,
    deployment: &str,
    row: tinkle_sdk_storage::billing_summary::BillingRecord<'_>,
) -> ([u8; 32], [u8; 32]) {
    use tinkle_sdk_storage::billing_summary::BillingRecord;
    let (selector, identity) = match row {
        BillingRecord::Coverage(e) => (Selector::Entitlements, digest(e)),
        BillingRecord::Payment(p) => (Selector::Payment(p.payment_id.clone()), digest(p)),
        BillingRecord::Refund(r) => (Selector::Refund(r.refund_id.clone()), digest(r)),
    };
    (selector.fingerprint(pass, deployment), identity)
}

pub(super) fn refund_selector(pass: &Pass, deployment: &str, id: &str) -> [u8; 32] {
    Selector::Refund(id.into()).fingerprint(pass, deployment)
}

impl Selector {
    // Persist only neutral selectors needed to repeat an exact read. The floor
    // lives separately and a singleton never needs a stored request.
    fn recovery_key(&self) -> Option<Vec<u8>> {
        let change = match self {
            Self::Payment(id) => Change::PaymentChanged(p::PaymentChanged {
                payment_id: id.clone(),
                revision: 1,
            }),
            Self::Refund(id) => Change::RefundChanged(p::RefundChanged {
                refund_id: id.clone(),
                revision: 1,
            }),
            Self::Chat(_) | Self::Channel(_) => Change::BoostStatusChanged(p::BoostStatusChanged {
                target: self.target(),
                revision: 1,
            }),
            Self::Inventory | Self::Entitlements => return None,
        };
        Some(
            p::Update {
                change: Some(change),
            }
            .encode_to_vec(),
        )
    }

    fn room(target: Option<p::RoomQueryTarget>) -> Result<Self, TinkleError> {
        match target.and_then(|t| t.room) {
            Some(Room::ChatId(n @ 1..)) => Ok(Self::Chat(n)),
            Some(Room::ChannelId(n @ 1..)) => Ok(Self::Channel(n)),
            _ => Err(invalid()),
        }
    }

    // The request, not an echoed selector, binds an aggregate status response.
    fn target(&self) -> Option<p::RoomQueryTarget> {
        let room = match self {
            Self::Chat(n) => Room::ChatId(*n),
            Self::Channel(n) => Room::ChannelId(*n),
            _ => return None,
        };
        Some(p::RoomQueryTarget { room: Some(room) })
    }

    fn fingerprint(&self, pass: &Pass, deployment: &str) -> [u8; 32] {
        let mut h = Sha256::new();
        h.update(deployment);
        h.update(pass.principal.as_bytes());
        h.update((p::PaymentEnvironment::Lab as i32).to_be_bytes());
        match self {
            Self::Refund(s) => {
                h.update(ledger::GET_REFUND);
                h.update(s);
            }
            Self::Payment(s) => {
                h.update(ledger::GET_PAYMENT);
                h.update(s);
            }
            Self::Entitlements => h.update(ledger::GET_MY_ENTITLEMENTS),
            Self::Inventory => h.update(boosts::GET_MY_BOOSTS),
            Self::Chat(_) | Self::Channel(_) => {
                h.update(boosts::GET_BOOST_STATUS);
                h.update(
                    p::GetBoostStatusRequest {
                        target: self.target(),
                    }
                    .encode_to_vec(),
                );
            }
        }
        h.finalize().into()
    }
}

#[derive(Default)]
pub(super) struct Requests(BTreeMap<Selector, u64>);

impl Requests {
    pub(super) fn add(&mut self, change: &Change) -> Result<(), TinkleError> {
        let (selector, revision) = match change {
            Change::PaymentChanged(x) if id(&x.payment_id) => {
                (Selector::Payment(x.payment_id.clone()), x.revision)
            }
            Change::RefundChanged(x) if id(&x.refund_id) => {
                (Selector::Refund(x.refund_id.clone()), x.revision)
            }
            Change::MyEntitlementsChanged(x) => (Selector::Entitlements, x.revision),
            Change::MyBoostsChanged(x) => (Selector::Inventory, x.revision),
            Change::BoostStatusChanged(x) => (Selector::room(x.target)?, x.revision),
            _ => return Err(invalid()),
        };
        if revision == 0 {
            return Err(invalid());
        }
        let floor = self.0.entry(selector).or_default();
        *floor = (*floor).max(revision);
        Ok(())
    }
}

#[cfg(test)]
type Observation = (u64, String, Option<i64>);

/// Read only the last committed result for this owner and exact selector.
/// A room observation says nothing about the current socket's display lease.
#[cfg(test)]
pub(super) async fn observation(
    client: &Client,
    pass: &Pass,
    update: &p::Update,
) -> Result<Option<Observation>, TinkleError> {
    let user = owner(client, pass)?;
    let mut request = Requests::default();
    request.add(update.change.as_ref().ok_or_else(invalid)?)?;
    let (selector, minimum) = request.0.pop_first().ok_or_else(invalid)?;
    let deployment = client.recipient_deployment().await?;
    let key = selector.fingerprint(pass, &deployment);
    let pass = pass.clone();
    let result = client
        .cloud_db(move |db| pass.position(db, &deployment)?.benefit_observation(db, key))
        .await?;
    client.check_owner_read(Some(user))?;
    Ok(result.filter(|(revision, _, _)| *revision >= minimum))
}

fn owner(client: &Client, pass: &Pass) -> Result<i64, TinkleError> {
    let user = client.check_owner_read(None)?;
    let generation = client.call_generation.as_ref().ok_or_else(invalid)?;
    let source = client.trust_source.try_read().map_err(|_| invalid())?;
    let TrustSource::Returning { trust, .. } = &*source else {
        return Err(invalid());
    };
    if !client.recipient_billing_admitted()
        || trust.outbox_namespace() != client.cloud_namespace
        || pass.principal != format!("user:{user}")
        || !generation.inventory.get().is_some_and(|scope| {
            scope.matches_owner(&pass.principal, &client.cloud_namespace, pass.incarnation)
        })
        || generation
            .account_incarnation
            .get()
            .is_some_and(|&n| n != pass.incarnation)
    {
        return Err(invalid());
    }
    Ok(user)
}

pub(super) async fn withdraw(
    client: &Client,
    pass: &Pass,
    pos: Position,
    updates: &[p::Update],
) -> Result<Position, TinkleError> {
    let mut requests = Requests::default();
    for change in updates.iter().filter_map(|u| u.change.as_ref()) {
        // Retain valid negatives even on a blocked page. Page::project rejects
        // malformed selectors before any positive work can run.
        let _ = requests.add(change);
    }
    if requests.0.is_empty() {
        return Ok(pos);
    }
    let user = owner(client, pass)?;
    if let Some(g) = client
        .call_generation
        .as_ref()
        .filter(|g| g.profile.get().is_some())
    {
        g.billing_hint(updates);
    }
    let deployment = client.recipient_deployment().await?;
    let inventory = requests
        .0
        .get(&Selector::Inventory)
        .copied()
        .unwrap_or_default();
    let coverage = requests
        .0
        .get(&Selector::Entitlements)
        .copied()
        .unwrap_or_default();
    let payments = requests
        .0
        .keys()
        .any(|s| matches!(s, Selector::Payment(_) | Selector::Refund(_)));
    let minimums = requests
        .0
        .into_iter()
        .map(|(key, revision)| {
            (
                key.fingerprint(pass, &deployment),
                (revision, key.recovery_key()),
            )
        })
        .collect();
    let caller = client.background_clone();
    client
        .cloud_db(move |db| {
            let slot = Some((caller.cloud_namespace.as_str(), inventory, coverage));
            pos.withdraw_benefit_page(db, minimums, slot, payments, || {
                caller.check_owner_read(Some(user)).is_ok()
            })
            .inspect_err(|error| {
                if inventory != 0 || coverage != 0 {
                    if let Some(scope) = caller
                        .call_generation
                        .as_ref()
                        .and_then(|g| g.inventory.get())
                    {
                        scope.retain_negative(error, inventory, coverage);
                    }
                }
            })
        })
        .await
}

/// A cut or reset always selects the authenticated owner's singleton, even
/// when there is no prior slot, dialog, room hint or subsequent update.
pub(super) async fn rebuild_inventory(
    client: &Client,
    mut next: Position,
) -> Result<(Position, Expiry), TinkleError> {
    let admission = client.recipient_admission();
    let g = client.call_generation.as_ref().ok_or_else(invalid)?;
    let dialogs = g.dialogs.revision();
    // The caller bounds this whole turn by PAGE_TIME. A timeout leaves
    // completed batches behind the same build barrier, not a fresh cut.
    loop {
        if admission_changed(&admission) || dialogs != g.dialogs.revision() {
            return Err(invalid());
        }
        let deployment = client.recipient_deployment().await?;
        let source = client.cloud_namespace.clone();
        let (pos, pass, deployment) = client
            .cloud_db(move |db| {
                let pos = next;
                let pass = pos.inventory_build_pass(db, &deployment, &source)?;
                Ok((pos, pass, deployment))
            })
            .await?;
        let Some(pass) = pass else {
            return Ok((pos, Expiry::default()));
        };
        let user = owner(client, &pass)?;
        let caller = client.background_clone();
        let mut requests = Requests(BTreeMap::from([(Selector::Inventory, 1)]));
        let (pos, mut keys) = client
            .cloud_db(move |db| {
                let keys = pos.benefit_rebuild_keys(db)?;
                Ok((pos, keys))
            })
            .await?;
        // Reserve one payment lookup per refund and two owner reads. Only
        // the final batch publishes the current inventory and coverage.
        let more = keys.len() > (LIMIT as usize - 2) / 2;
        if more {
            keys.pop_last();
            requests.0.remove(&Selector::Inventory);
        }
        for (fingerprint, wire) in keys {
            let update = p::Update::decode(wire.as_slice()).map_err(|_| invalid())?;
            let mut exact = Requests::default();
            exact.add(update.change.as_ref().ok_or_else(invalid)?)?;
            let (selector, _) = exact.0.pop_first().ok_or_else(invalid)?;
            if selector.fingerprint(&pass, &deployment) != fingerprint
                || selector.recovery_key().as_deref() != Some(wire.as_slice())
            {
                return Err(invalid());
            }
            requests.0.insert(selector, 1);
        }
        let minimums = requests
            .0
            .keys()
            .map(|s| (s.fingerprint(&pass, &deployment), (1, None)))
            .collect();
        // One is the minimum legal revision, not a claim about current state.
        // Storage still enforces both retained unsigned floors and identities.
        let pos = client
            .cloud_db(move |db| {
                pos.withdraw_benefits(
                    db,
                    minimums,
                    &[],
                    Some((&caller.cloud_namespace, 1, 0)),
                    || caller.check_owner_read(Some(user)).is_ok(),
                )
                .inspect_err(|error| {
                    if let Some(scope) = caller
                        .call_generation
                        .as_ref()
                        .and_then(|g| g.inventory.get())
                    {
                        scope.retain_negative(error, 0, 0);
                    }
                })
            })
            .await?;
        let (batch, expiry) = requests.reconcile(client, &pass, pos).await?;
        if !more {
            return Ok((batch, expiry));
        }
        let owner = client.background_clone();
        let original = admission.clone();
        let (live, _waiter) = tokio::sync::oneshot::channel::<()>();
        next = client
            .cloud_db(move |db| {
                batch.withdraw_benefits(db, BTreeMap::new(), &[], None, || {
                    !live.is_closed()
                        && !admission_changed(&original)
                        && expiry.current()
                        && owner.check_owner_read(Some(user)).is_ok()
                        && owner
                            .call_generation
                            .as_ref()
                            .is_some_and(|g| g.dialogs.revision() == dialogs)
                })
            })
            .await?;
    }
}

#[derive(Default)]
pub(super) struct Expiry(
    Option<i64>,
    Option<(Arc<crate::liveness::LiveGeneration>, u64, u64, u64)>,
);

impl Expiry {
    pub(super) fn current(&self) -> bool {
        self.1.as_ref().is_none_or(|(g, boost, billing, epoch)| {
            !g.closed.is_cancelled()
                && g.inventory.get().and_then(|s| s.recipient_epoch()) == Some(*epoch)
                && g.boost_writers.load(Ordering::SeqCst) == 0
                && g.boost_changes.load(Ordering::SeqCst) == *boost
                && g.billing_changes.load(Ordering::SeqCst) == *billing
                && billing & 1 == 0
        }) && self.0.is_none_or(|end| {
            end > 0
                && std::time::SystemTime::now()
                    .duration_since(std::time::UNIX_EPOCH)
                    .is_ok_and(|now| now.as_secs() < end as u64)
        })
    }

    fn check(&mut self, end: i64) -> Result<(), TinkleError> {
        self.0 = Some(self.0.map_or(end, |old| old.min(end)));
        self.current().then_some(()).ok_or_else(invalid)
    }

    fn coverage(
        &mut self,
        r: p::GetMyEntitlementsResponse,
    ) -> Result<p::MyEntitlements, TinkleError> {
        let e = r.entitlements.ok_or_else(invalid)?;
        if e.billing_sources
            .iter()
            .any(|s| !id(&s.billing_source_id) || !id(&s.product_id))
            || e.reserved_checkout
                .as_ref()
                .is_some_and(|q| !id(&q.invoice_id) || !id(&q.product_id))
        {
            return Err(invalid());
        }
        if let Some(end) = validation::coverage(&e, &r.checkout_fence).map_err(|_| invalid())? {
            self.check(end)?;
        }
        Ok(e)
    }
}

struct Reader<'a> {
    client: &'a Client,
    pass: &'a Pass,
    deployment: &'a str,
    user: i64,
    remaining_reads: usize,
    remaining: usize,
    slot: Option<tinkle_sdk_storage::boosts::InventoryRead>,
}

type SupportKeys = BTreeMap<[u8; 32], (u64, Option<Vec<u8>>)>;

impl Reader<'_> {
    async fn fence_support(
        &self,
        pos: Position,
        keys: SupportKeys,
    ) -> Result<Position, TinkleError> {
        let caller = self.client.background_clone();
        let user = self.user;
        self.client
            .cloud_db(move |db| {
                let supporting = keys.keys().copied().collect::<Vec<_>>();
                pos.withdraw_benefits(db, keys, &supporting, None, || {
                    caller.check_owner_read(Some(user)).is_ok()
                })
            })
            .await
    }

    async fn read<M: Message + Default>(
        &mut self,
        method: &'static str,
        request: &impl Message,
    ) -> Result<M, TinkleError> {
        self.remaining_reads = self.remaining_reads.checked_sub(1).ok_or_else(invalid)?;
        self.client.check_owner_read(Some(self.user))?;
        let wire = Zeroizing::new(
            self.client
                .update_rpc(method, request)
                .await
                .inspect_err(|error| {
                    if matches!(method, boosts::GET_MY_BOOSTS | ledger::GET_MY_ENTITLEMENTS)
                        && matches!(
                            error.code(),
                            crate::ErrorCode::NotFound
                                | crate::ErrorCode::PermissionDenied
                                | crate::ErrorCode::Unauthenticated
                        )
                    {
                        if let (Some(scope), Some(proof)) = (
                            self.client
                                .call_generation
                                .as_ref()
                                .and_then(|g| g.inventory.get()),
                            self.slot.take(),
                        ) {
                            scope.deny_read(proof);
                        }
                    }
                })
                .map_err(|error| {
                    if matches!(
                        method,
                        boosts::GET_BOOST_STATUS | ledger::GET_PAYMENT | ledger::GET_REFUND
                    ) && error.code() == crate::ErrorCode::NotFound
                        && !error.is_unknown_outcome()
                    {
                        error
                    } else {
                        invalid()
                    }
                })?,
        );
        self.remaining = self.remaining.checked_sub(wire.len()).ok_or_else(invalid)?;
        if wire.len() > 64 * 1024 {
            return Err(invalid());
        }
        let output = tinkle_sdk_schema::methods::RPC_INVENTORY
            .iter()
            .find(|rpc| rpc.path == method)
            .ok_or_else(invalid)?
            .output_type;
        exact_fields(output, &wire)?;
        M::decode(wire.as_slice()).map_err(|_| invalid())
    }

    // The storage hook's original name predates ledger misses. A missing
    // payment also withholds its dependent refund, not the reverse.
    fn unavailable(&self, pos: &mut Position, selector: &Selector) -> Result<(), TinkleError> {
        self.client.check_owner_read(Some(self.user))?;
        pos.stage_room_miss(selector.fingerprint(self.pass, self.deployment))
            .map_err(|_| invalid())
    }

    async fn payment(
        &mut self,
        pos: &mut Position,
        key: &str,
        refund: Option<String>,
    ) -> Result<Option<p::Payment>, TinkleError> {
        let request = p::GetPaymentRequest {
            lookup: Some(p::get_payment_request::Lookup::PaymentId(key.into())),
        };
        let r: p::GetPaymentResponse = match self.read(ledger::GET_PAYMENT, &request).await {
            Err(error) if error.code() == crate::ErrorCode::NotFound => {
                self.unavailable(pos, &Selector::Payment(key.into()))?;
                if let Some(id) = refund {
                    self.unavailable(pos, &Selector::Refund(id))?;
                }
                return Ok(None);
            }
            result => result?,
        };
        let Some(p::get_payment_response::Outcome::Payment(row)) = r.outcome else {
            return Err(invalid());
        };
        if r.entitlements.is_some()
            || row.payment_id != key
            || refund.is_some_and(|id| row.refund_id != Some(id))
            || !validation::payment(&row)
            || !id(&row.product_id)
            || row.invoice_id.as_deref().is_some_and(|s| !id(s))
            || row.billing_source_id.as_deref().is_some_and(|s| !id(s))
            || row.refund_id.as_deref().is_some_and(|s| !id(s))
        {
            return Err(invalid());
        }
        pos.stage_payment_link(
            Selector::Payment(key.into()).fingerprint(self.pass, self.deployment),
            row.refund_id
                .as_deref()
                .map(|id| refund_selector(self.pass, self.deployment, id)),
        )
        .map_err(|_| invalid())?;
        Ok(Some(row))
    }
}

impl Requests {
    pub(super) async fn reconcile(
        mut self,
        client: &Client,
        pass: &Pass,
        mut pos: Position,
    ) -> Result<(Position, Expiry), TinkleError> {
        let mut expiry = Expiry::default();
        if self.0.is_empty() {
            if !client.recipient_billing_admitted() {
                return Ok((pos, expiry));
            }
            // A quiet poll must still refresh an expired quote or source. No
            // timer task, launch credential or synthetic journal progress.
            let deployment = client.recipient_deployment().await?;
            let key = Selector::Entitlements.fingerprint(pass, &deployment);
            let (current, due) = client
                .cloud_db(move |db| {
                    let due = pos.benefit_refresh_due(db, key)?;
                    Ok((pos, due))
                })
                .await?;
            let Some(floor) = due else {
                return Ok((current, expiry));
            };
            let user = owner(client, pass)?;
            let caller = client.background_clone();
            pos = client
                .cloud_db(move |db| {
                    current.withdraw_benefits(
                        db,
                        BTreeMap::from([(key, (floor, None))]),
                        &[],
                        Some((&caller.cloud_namespace, 0, floor)),
                        || caller.check_owner_read(Some(user)).is_ok(),
                    )
                })
                .await?;
            self.0.insert(Selector::Entitlements, floor);
        }
        let user = owner(client, pass)?;
        let deployment = client.recipient_deployment().await?;
        let original = pass.clone();
        let source = client.cloud_namespace.clone();
        let (mut pos, deployment) = client
            .cloud_db(move |db| {
                if pos.pending() == Pending::Build {
                    if pos.inventory_build_pass(db, &deployment, &source)? != Some(original) {
                        return Err(StorageError::CacheScopeChanged);
                    }
                } else {
                    pos.check_sender_scope(db, &original, &deployment)?;
                }
                Ok((pos, deployment))
            })
            .await?;
        if self.0.len() > LIMIT as usize {
            return Err(invalid());
        }
        // An exact refund can select one reciprocal payment. Boost selectors
        // share one partition check, already paid for by an entitlement hint.
        // These are read dependencies, not additional entries on the page.
        let needs_coverage = self
            .0
            .keys()
            .any(|s| !matches!(s, Selector::Refund(_) | Selector::Payment(_)));
        let support_coverage = needs_coverage && !self.0.contains_key(&Selector::Entitlements);
        let refunds = self
            .0
            .keys()
            .filter(|s| matches!(s, Selector::Refund(_)))
            .count();
        let mut reader = Reader {
            client,
            pass,
            deployment: &deployment,
            user,
            remaining_reads: self.0.len() + refunds + usize::from(support_coverage),
            remaining: 2 * 1024 * 1024,
            slot: None,
        };
        let mut linked = BTreeMap::new();
        let g = client.call_generation.as_ref().ok_or_else(invalid)?;
        expiry.1 = Some((
            g.clone(),
            g.boost_changes.load(Ordering::SeqCst),
            g.billing_changes.load(Ordering::SeqCst),
            g.inventory
                .get()
                .and_then(|s| s.recipient_epoch())
                .ok_or_else(invalid)?,
        ));
        if !expiry.current() {
            return Err(invalid());
        }
        // An entitlement-only read can supersede the slot's coverage, but
        // cannot publish a replacement inventory or infer a room selector.
        if self.0.contains_key(&Selector::Inventory) || self.0.contains_key(&Selector::Entitlements)
        {
            let principal = pass.principal.clone();
            let source = client.cloud_namespace.clone();
            let proof = client
                .cloud_db(move |db| db.boost_inventory_read(&principal, &source))
                .await?;
            // A wipe can complete after checking the recipient position but
            // before this capture. Even a denial must not touch its successor.
            if proof.incarnation() != pass.incarnation {
                return Err(invalid());
            }
            reader.slot = Some(proof);
        }
        // Boost responses omit environment. Bind them to a fresh owner read on
        // this same Returning connection; never derive a room from the slot.
        let coverage = if needs_coverage {
            let key = Selector::Entitlements.fingerprint(pass, &deployment);
            if support_coverage {
                pos = reader
                    .fence_support(pos, BTreeMap::from([(key, (1, None))]))
                    .await?;
            }
            let r = reader
                .read(ledger::GET_MY_ENTITLEMENTS, &p::GetMyEntitlementsRequest {})
                .await?;
            let mut e = expiry.coverage(r)?;
            if let Some(proof) = reader.slot.take() {
                if !expiry.current() {
                    return Err(invalid());
                }
                let revision = e.revision;
                let until = e.premium_until;
                let scope = client
                    .call_generation
                    .as_ref()
                    .and_then(|g| g.inventory.get())
                    .cloned()
                    .ok_or_else(invalid)?;
                reader.slot = Some(
                    client
                        .cloud_db(move |db| {
                            proof
                                .observe_coverage(db, revision, until)
                                .inspect_err(|error| scope.retain_negative(error, 0, revision))
                        })
                        .await?,
                );
            }
            // Source order and a rotating checkout fence are not ledger identity.
            e.billing_sources
                .sort_by(|a, b| a.billing_source_id.cmp(&b.billing_source_id));
            let fingerprint = digest(&e);
            let state = match (
                e.premium_until,
                e.checkout_unresolved,
                e.reserved_checkout.is_some(),
            ) {
                (_, _, true) => "reserved",
                (Some(_), true, _) => "covered-unresolved",
                (Some(_), false, _) => "covered",
                (None, true, _) => "unresolved",
                (None, false, _) => "uncovered",
            };
            let summary = Some((state, expiry.0));
            if support_coverage {
                pos.stage_benefit(key, e.revision, fingerprint, true, summary)
                    .map_err(|_| invalid())?;
            }
            Some((e.revision, e.premium_until, fingerprint, summary))
        } else {
            None
        };
        // Refund reads precede payments. A refund has no environment field, so
        // require the reciprocal link from an authorized payment in this partition.
        for (selector, floor) in self.0 {
            let mut projection = None;
            let (revision, identity, summary) = match &selector {
                Selector::Refund(key) => {
                    let request = p::GetRefundRequest {
                        lookup: Some(p::get_refund_request::Lookup::RefundId(key.clone())),
                    };
                    let r: p::GetRefundResponse =
                        match reader.read(ledger::GET_REFUND, &request).await {
                            Err(error) if error.code() == crate::ErrorCode::NotFound => {
                                reader.unavailable(&mut pos, &selector)?;
                                continue;
                            }
                            result => result?,
                        };
                    let row = r.refund.ok_or_else(invalid)?;
                    // A superseded reply must not select another private read,
                    // even though the final page commit would also reject it.
                    if !expiry.current()
                        || row.refund_id != *key
                        || !id(&row.payment_id)
                        || !validation::refund(&row)
                        || linked.insert(row.payment_id.clone(), key.clone()).is_some()
                    {
                        return Err(invalid());
                    }
                    pos.stage_refund_link(
                        selector.fingerprint(pass, &deployment),
                        Selector::Payment(row.payment_id.clone()).fingerprint(pass, &deployment),
                    )
                    .map_err(|_| invalid())?;
                    (
                        row.revision,
                        digest(&row),
                        Some((row.state().as_str_name(), None)),
                    )
                }
                Selector::Payment(key) => {
                    let Some(row) = reader.payment(&mut pos, key, linked.remove(key)).await? else {
                        continue;
                    };
                    (
                        row.revision,
                        digest(&row),
                        Some((row.state().as_str_name(), None)),
                    )
                }
                Selector::Entitlements => {
                    let (revision, _, identity, summary) = coverage.ok_or_else(invalid)?;
                    (revision, identity, summary)
                }
                Selector::Inventory => {
                    let r: p::GetMyBoostsResponse = reader
                        .read(boosts::GET_MY_BOOSTS, &p::GetMyBoostsRequest {})
                        .await?;
                    let inventory = r.my_boosts.ok_or_else(invalid)?;
                    if let Some(slot) = inventory.slot {
                        expiry.check(slot.expires_at)?;
                    }
                    let (revision, until, ..) = coverage.ok_or_else(invalid)?;
                    projection = Some(crate::boost_inventory::snapshot(
                        inventory, revision, until,
                    )?);
                    (inventory.revision, digest(&inventory), None)
                }
                Selector::Chat(_) | Selector::Channel(_) => {
                    let request = p::GetBoostStatusRequest {
                        target: selector.target(),
                    };
                    let management = g.activity.management_changes.load(Ordering::SeqCst);
                    let current = || {
                        expiry.current()
                            && g.activity.management_changes.load(Ordering::SeqCst) == management
                    };
                    let status: p::GetBoostStatusResponse =
                        match reader.read(boosts::GET_BOOST_STATUS, &request).await {
                            Err(error) if error.code() == crate::ErrorCode::NotFound => {
                                reader.unavailable(&mut pos, &selector)?;
                                if !current() {
                                    return Err(invalid());
                                }
                                if let Some(scope) = g.activity.boost_status.get() {
                                    scope.deny(request.target);
                                }
                                continue;
                            }
                            result => result?,
                        };
                    if status.shared_pin_limit == 0 || status.revision < floor || !current() {
                        return Err(invalid());
                    }
                    client.check_owner_read(Some(user))?;
                    let room = crate::chats::boost_selector(request.target).ok_or_else(invalid)?;
                    g.activity
                        .check_boost_revision(room, status.revision, true)?;
                    if let Some(scope) = g.activity.boost_status.get() {
                        scope.changed(room, status.revision);
                        scope.observe_direct(room, status.revision).await?;
                    }
                    // Record the read, not a displayable count or a room grant.
                    (status.revision, digest(&status), Some(("observed", None)))
                }
            };
            if revision < floor {
                return Err(invalid());
            }
            pos.stage_benefit(
                selector.fingerprint(pass, &deployment),
                revision,
                identity,
                false,
                summary,
            )
            .map_err(|_| invalid())?;
            if let Some(row) = projection {
                pos.stage_inventory(
                    &client.cloud_namespace,
                    selector.fingerprint(pass, &deployment),
                    Selector::Entitlements.fingerprint(pass, &deployment),
                    reader.slot.take().ok_or_else(invalid)?,
                    row,
                )
                .map_err(|_| invalid())?;
            }
        }
        if !linked.is_empty() {
            let keys = linked
                .keys()
                .map(|id| {
                    let selector = Selector::Payment(id.clone());
                    (
                        selector.fingerprint(pass, &deployment),
                        (1, selector.recovery_key()),
                    )
                })
                .collect();
            pos = reader.fence_support(pos, keys).await?;
        }
        for (payment, refund) in linked {
            let key = Selector::Payment(payment.clone()).fingerprint(pass, &deployment);
            let source = refund_selector(pass, &deployment, &refund);
            pos = client
                .cloud_db(move |db| {
                    pos.check_payment_dependency(db, source, key)?;
                    Ok(pos)
                })
                .await?;
            if !expiry.current() {
                return Err(invalid());
            }
            let Some(row) = reader.payment(&mut pos, &payment, Some(refund)).await? else {
                continue;
            };
            pos.stage_benefit(
                key,
                row.revision,
                digest(&row),
                true,
                Some((row.state().as_str_name(), None)),
            )
            .map_err(|_| invalid())?;
        }
        client.check_owner_read(Some(user))?;
        Ok((pos, expiry))
    }
}
