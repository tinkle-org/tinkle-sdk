//! Selector evidence and an independently validated private inventory snapshot.
use super::*;
use crate::boosts::{Inventory, InventoryRead};
use std::collections::BTreeMap;
use StorageError::CacheScopeChanged;

type Minimums = BTreeMap<[u8; 32], (u64, Option<Vec<u8>>)>;
type Observation = (u64, String, Option<i64>);

// Installed only by the recipient experiment. Withdrawing a read preserves its
// unsigned high water mark, even if the page later fails or the scan resets.
const SCHEMA: &str = "
CREATE TABLE IF NOT EXISTS recipient_boost_owner_v1(
    principal TEXT NOT NULL, deployment TEXT NOT NULL, source TEXT NOT NULL,
    PRIMARY KEY(principal,deployment),
    FOREIGN KEY(principal,deployment) REFERENCES recipient_updates_v1 ON DELETE CASCADE);
CREATE TABLE IF NOT EXISTS recipient_benefits_v1(
    principal TEXT NOT NULL, deployment TEXT NOT NULL,
    selector BLOB NOT NULL CHECK(typeof(selector)='blob' AND length(selector)=32),
    floor BLOB NOT NULL CHECK(typeof(floor)='blob' AND length(floor)=8),
    epoch INTEGER NOT NULL CHECK(typeof(epoch)='integer' AND epoch>0),
    confirmed INTEGER NOT NULL CHECK(confirmed IN (0,1)),
    PRIMARY KEY(principal,deployment,selector),
    FOREIGN KEY(principal,deployment) REFERENCES recipient_updates_v1 ON DELETE CASCADE);
CREATE TABLE IF NOT EXISTS recipient_benefit_identity_v1(
    principal TEXT NOT NULL, deployment TEXT NOT NULL, selector BLOB NOT NULL,
    revision BLOB NOT NULL CHECK(length(revision)=8),
    digest BLOB NOT NULL CHECK(length(digest)=32),
    PRIMARY KEY(principal,deployment,selector),
    FOREIGN KEY(principal,deployment,selector)
        REFERENCES recipient_benefits_v1 ON DELETE CASCADE);
CREATE TABLE IF NOT EXISTS recipient_refund_links_v1(
    principal TEXT NOT NULL, deployment TEXT NOT NULL, payment BLOB NOT NULL,
    refund BLOB NOT NULL CHECK(length(refund)=32), PRIMARY KEY(principal,deployment,payment),
    UNIQUE(principal,deployment,refund),
    FOREIGN KEY(principal,deployment,payment) REFERENCES recipient_benefit_identity_v1 ON DELETE CASCADE);
CREATE TABLE IF NOT EXISTS recipient_benefit_reads_v1(
    principal TEXT NOT NULL, deployment TEXT NOT NULL, selector BLOB NOT NULL,
    request BLOB CHECK(length(request) BETWEEN 1 AND 512),
    state TEXT, expires INTEGER,
    PRIMARY KEY(principal,deployment,selector),
    FOREIGN KEY(principal,deployment,selector)
        REFERENCES recipient_benefits_v1 ON DELETE CASCADE);
CREATE TRIGGER IF NOT EXISTS withdraw_benefit_read_v1 AFTER UPDATE OF confirmed ON recipient_benefits_v1
WHEN NEW.confirmed=0 BEGIN
    UPDATE recipient_benefit_reads_v1 SET state=NULL
    WHERE principal=NEW.principal AND deployment=NEW.deployment AND selector=NEW.selector;
END;
CREATE TRIGGER IF NOT EXISTS reset_benefits_v1 AFTER UPDATE OF pending ON recipient_updates_v1
WHEN NEW.pending=1 BEGIN
    UPDATE recipient_benefits_v1 SET confirmed=0
    WHERE principal=NEW.principal AND deployment=NEW.deployment;
END;";

struct Fence {
    request: Option<Vec<u8>>,
    epoch: Option<i64>,
    supporting: bool,
    minimum: u64,
    observed: Option<(u64, [u8; 32])>,
    linked_payment: Option<[u8; 32]>,
    summary: Option<(&'static str, Option<i64>)>,
    unavailable: bool,
}

impl Fence {
    fn check_observed(
        &self,
        tx: &Transaction<'_>,
        principal: &str,
        deployment: &str,
        selector: &[u8; 32],
    ) -> Result<(), StorageError> {
        let Some((revision, digest)) = self.observed else {
            return Ok(());
        };
        let current: bool = tx.query_row(
            "SELECT EXISTS(SELECT 1 FROM recipient_benefits_v1
             LEFT JOIN recipient_benefit_identity_v1 USING(principal,deployment,selector)
             WHERE principal=?1 AND deployment=?2 AND selector=?3 AND epoch=?4
               AND floor<=?5 AND (revision IS NULL OR revision<?5
                 OR (revision=?5 AND digest=?6)))",
            params![
                principal,
                deployment,
                selector,
                self.epoch,
                revision.to_be_bytes(),
                digest
            ],
            |row| row.get(0),
        )?;
        if !current {
            return Err(CacheScopeChanged);
        }
        if let Some(payment) = &self.linked_payment {
            crate::billing_summary::check_link(
                tx,
                principal,
                deployment,
                (*selector, digest),
                revision,
                payment,
                selector,
            )?;
        }
        Ok(())
    }
}

pub(super) struct Reads {
    fences: BTreeMap<[u8; 32], Fence>,
    payments: BTreeMap<[u8; 32], Option<[u8; 32]>>,
    inventory: Option<(InventoryRead, Inventory)>,
}

fn has_observations(tx: &Transaction<'_>) -> Result<bool, StorageError> {
    Ok(tx.query_row(
        "SELECT EXISTS(SELECT 1 FROM sqlite_master WHERE type='table' AND name='recipient_benefit_reads_v1')",
        [], |row| row.get(0),
    )?)
}

impl Position {
    /// A failed refresh keeps its due deadline. Only a new verified coverage
    /// snapshot can replace it, even after local observation has been withdrawn.
    #[doc(hidden)]
    pub fn benefit_refresh_due(
        &self,
        db: &Storage,
        selector: [u8; 32],
    ) -> Result<Option<u64>, StorageError> {
        let mut conn = db.lock()?;
        let tx = conn.transaction()?;
        self.check_owner(&tx)?;
        if !has_observations(&tx)? {
            return Ok(None);
        }
        Ok(tx
            .query_row(
                "SELECT floor FROM recipient_benefits_v1
             JOIN recipient_benefit_reads_v1 USING(principal,deployment,selector)
             WHERE principal=? AND deployment=? AND selector=? AND expires<=unixepoch()",
                params![self.pass.principal, self.deployment, selector],
                |r| Ok(u64::from_be_bytes(r.get(0)?)),
            )
            .optional()?)
    }

    /// Private reconciliation evidence, never a receipt, entitlement or room grant.
    /// Expiry withdraws the observation even if the clock subsequently moves back.
    #[doc(hidden)]
    pub fn benefit_observation(
        &self,
        db: &Storage,
        selector: [u8; 32],
    ) -> Result<Option<Observation>, StorageError> {
        let mut conn = db.lock()?;
        let tx = conn.transaction()?;
        self.check_owner(&tx)?;
        if self.checkpoint().is_none() || !has_observations(&tx)? {
            return Ok(None);
        }
        let key = params![self.pass.principal, self.deployment, selector];
        let row = tx
            .query_row(
                "SELECT floor,state,expires,expires IS NOT NULL AND expires<=unixepoch()
                 FROM recipient_benefits_v1
                 JOIN recipient_benefit_reads_v1 USING(principal,deployment,selector)
                 WHERE principal=? AND deployment=? AND selector=? AND confirmed=1 AND state IS NOT NULL",
                key,
                |r| Ok(((u64::from_be_bytes(r.get(0)?), r.get(1)?, r.get(2)?), r.get::<_,bool>(3)?)),
            )
            .optional()?;
        if matches!(row, Some((_, true))) {
            tx.execute(
                "UPDATE recipient_benefits_v1 SET confirmed=0,epoch=epoch+1
                WHERE principal=? AND deployment=? AND selector=?",
                key,
            )?;
            tx.commit()?;
            return Ok(None);
        }
        Ok(row.map(|(value, _)| value))
    }

    /// Pending exact watches, including one lookahead beyond a worst-case
    /// batch of 15 refunds (each can require its own supporting payment).
    #[doc(hidden)]
    pub fn benefit_rebuild_keys(
        &self,
        db: &Storage,
    ) -> Result<BTreeMap<[u8; 32], Vec<u8>>, StorageError> {
        let mut conn = db.lock()?;
        let tx = conn.transaction()?;
        self.check_owner(&tx)?;
        if self.pending != Pending::Build {
            return Err(CacheScopeChanged);
        }
        if !has_observations(&tx)? {
            return Ok(BTreeMap::new());
        }
        self.rebuild_keys(&tx)
    }

    fn rebuild_keys(
        &self,
        tx: &Transaction<'_>,
    ) -> Result<BTreeMap<[u8; 32], Vec<u8>>, StorageError> {
        let mut stmt = tx.prepare(
            "SELECT selector,request FROM recipient_benefit_reads_v1
             JOIN recipient_benefits_v1 USING(principal,deployment,selector)
             JOIN recipient_benefit_identity_v1 USING(principal,deployment,selector)
             WHERE principal=? AND deployment=? AND request IS NOT NULL AND confirmed=0
             ORDER BY selector LIMIT 16",
        )?;
        let keys = stmt
            .query_map(params![self.pass.principal, self.deployment], |r| {
                Ok((r.get(0)?, r.get(1)?))
            })?
            .collect::<Result<BTreeMap<_, _>, _>>()?;
        Ok(keys)
    }

    /// Bind the original installation to its private slot reader. Reapply on
    /// resume for builds created before the owner binding was installed.
    #[doc(hidden)]
    pub fn require_inventory_build(mut self, source: String) -> Self {
        self.inventory_source = Some(source);
        self
    }

    pub(super) fn bind_inventory_build(
        &self,
        tx: &Transaction<'_>,
        source: &str,
    ) -> Result<(), StorageError> {
        tx.execute_batch(SCHEMA)?;
        crate::billing_summary::install_recipient(tx)?;
        if !valid_account_scope_key(source)
            || tx.execute(
                "INSERT INTO recipient_boost_owner_v1 VALUES(?,?,?)
             ON CONFLICT(principal,deployment) DO UPDATE SET source=excluded.source
             WHERE source=excluded.source",
                params![self.pass.principal, self.deployment, source],
            )? != 1
        {
            return Err(CacheScopeChanged);
        }
        Ok(())
    }

    fn bound_inventory_source(&self, tx: &Transaction<'_>) -> Result<Option<String>, StorageError> {
        let installed: bool = tx.query_row(
            "SELECT EXISTS(SELECT 1 FROM sqlite_master WHERE type='table' AND name='recipient_boost_owner_v1')",
            [], |row| row.get(0),
        )?;
        if !installed {
            return Ok(self.inventory_source.clone());
        }
        let stored: Option<String> = tx
            .query_row(
                "SELECT source FROM recipient_boost_owner_v1 WHERE principal=? AND deployment=?",
                params![self.pass.principal, self.deployment],
                |row| row.get(0),
            )
            .optional()?;
        if matches!((&stored, &self.inventory_source), (Some(a), Some(b)) if a != b) {
            return Err(CacheScopeChanged);
        }
        Ok(stored.or_else(|| self.inventory_source.clone()))
    }

    /// Check the original cut and exhausted discovery before reading either
    /// owner endpoint. A pending build does not expose its checkpoint.
    #[doc(hidden)]
    pub fn inventory_build_pass(
        &self,
        db: &Storage,
        deployment: &str,
        source: &str,
    ) -> Result<Option<Pass>, StorageError> {
        let mut conn = db.lock()?;
        let tx = conn.transaction()?;
        self.check_owner(&tx)?;
        if self.pending != Pending::Build
            || self.deployment != deployment
            || Storage::dialog_scope_tx(&tx, &self.pass.principal)? != self.proof
        {
            return Err(CacheScopeChanged);
        }
        self.check_discovery(&tx)?;
        match self.bound_inventory_source(&tx)? {
            None => Ok(None),
            Some(s) if s == source => Ok(Some(self.pass.clone())),
            Some(_) => Err(CacheScopeChanged),
        }
    }

    pub(super) fn finish_inventory_build(&self, tx: &Transaction<'_>) -> Result<(), StorageError> {
        let Some(source) = self.bound_inventory_source(tx)? else {
            return Ok(());
        };
        let reads = self.benefits.as_ref().ok_or(CacheScopeChanged)?;
        let (proof, _) = reads.inventory.as_ref().ok_or(CacheScopeChanged)?;
        if !proof.matches_scope(&self.pass.principal, &source, self.pass.incarnation) {
            return Err(CacheScopeChanged);
        }
        reads.commit(tx, self)?;
        // Check after the writes: even a caller that presented a complete
        // first batch cannot release a cut with any outstanding watches.
        if !self.rebuild_keys(tx)?.is_empty() {
            return Err(CacheScopeChanged);
        }
        Ok(())
    }

    fn retire_benefit_batch(&mut self, tx: &Transaction<'_>) -> Result<(), StorageError> {
        if self.pending != Pending::Build
            || self.bound_inventory_source(tx)?.is_none()
            || Storage::dialog_scope_tx(tx, &self.pass.principal)? != self.proof
        {
            return Err(CacheScopeChanged);
        }
        self.check_discovery(tx)?;
        let reads = self.benefits.take().ok_or(CacheScopeChanged)?;
        if reads.inventory.is_some() || reads.fences.values().all(|f| f.supporting) {
            return Err(CacheScopeChanged);
        }
        // confirmed is the durable per-watch cursor. The entire projection
        // remains hidden behind Pending::Build until the final transaction.
        reads.commit(tx, self)
    }

    /// Withdraw hinted selectors first. Supporting reads also retire any old
    /// observation before dispatch: a denied dependency must not stay visible.
    /// Closing a staged build batch with no next selections retires only that
    /// batch; it never updates the scan position or publishes an inventory.
    #[doc(hidden)]
    pub fn withdraw_benefits(
        self,
        db: &Storage,
        minimums: Minimums,
        supporting: &[[u8; 32]],
        inventory: Option<(&str, u64, u64)>,
        current: impl FnOnce() -> bool,
    ) -> Result<Self, StorageError> {
        self.withdraw_reads(db, minimums, supporting, inventory, false, current)
    }

    /// A new payment or refund may not have an existing selector to invalidate.
    /// Withhold the displayed ordering in the same transaction as its floor.
    #[doc(hidden)]
    pub fn withdraw_benefit_page(
        self,
        db: &Storage,
        minimums: Minimums,
        inventory: Option<(&str, u64, u64)>,
        payments: bool,
        current: impl FnOnce() -> bool,
    ) -> Result<Self, StorageError> {
        self.withdraw_reads(db, minimums, &[], inventory, payments, current)
    }

    fn withdraw_reads(
        mut self,
        db: &Storage,
        mut minimums: Minimums,
        supporting: &[[u8; 32]],
        inventory: Option<(&str, u64, u64)>,
        payments: bool,
        current: impl FnOnce() -> bool,
    ) -> Result<Self, StorageError> {
        if self.checkpoint().is_none() && self.pending != Pending::Build {
            return Err(CacheScopeChanged);
        }
        let p = &self.pass.principal;
        check_account_principal(p)?;
        let mut conn = db.lock()?;
        if minimums.is_empty() && supporting.is_empty() && inventory.is_none() {
            let tx = conn.transaction_with_behavior(rusqlite::TransactionBehavior::Immediate)?;
            self.check_owner(&tx)?;
            self.retire_benefit_batch(&tx)?;
            if !current() {
                return Err(CacheScopeChanged);
            }
            tx.commit()?;
            return Ok(self);
        }
        if !supporting.is_empty() {
            let tx = conn.transaction_with_behavior(rusqlite::TransactionBehavior::Immediate)?;
            self.check_owner(&tx)?;
            let reads = self.benefits.as_mut().ok_or(CacheScopeChanged)?;
            // The initial 32-selector bound is independent of the support
            // budget. Each primary can add at most one dependency: a linked
            // payment, or the coverage read shared by all boost selectors.
            let primary = reads.fences.values().filter(|f| !f.supporting).count();
            if inventory.is_some()
                || (!minimums.is_empty() && minimums.len() != supporting.len())
                || reads.fences.len() + supporting.len() > 2 * primary
            {
                return Err(CacheScopeChanged);
            }
            // A refund can select a supporting payment. Check the staged
            // evidence before withdrawing or requesting that dependency:
            // neither a superseded read nor an equal-revision substitution
            // may redirect it. Commit still rechecks after the network wait.
            for (selector, fence) in &reads.fences {
                if fence.supporting {
                    continue;
                }
                fence.check_observed(&tx, p, &self.deployment, selector)?;
            }
            for selector in supporting {
                if reads.fences.contains_key(selector) {
                    return Err(CacheScopeChanged);
                }
                let epoch = tx
                    .query_row(
                        "UPDATE recipient_benefits_v1 SET confirmed=0,epoch=epoch+1
                         WHERE principal=? AND deployment=? AND selector=? RETURNING epoch",
                        params![p, self.deployment, selector],
                        |r| r.get(0),
                    )
                    .optional()?;
                reads.fences.insert(
                    *selector,
                    Fence {
                        request: match minimums.remove(selector) {
                            Some((1, request)) => request,
                            Some(_) => return Err(CacheScopeChanged),
                            None => None,
                        },
                        epoch,
                        supporting: true,
                        minimum: 1,
                        observed: None,
                        linked_payment: None,
                        summary: None,
                        unavailable: false,
                    },
                );
            }
            if !minimums.is_empty() || !current() {
                return Err(CacheScopeChanged);
            }
            tx.commit()?;
            return Ok(self);
        }
        if self.benefits.is_some()
            || !(1..=32).contains(&minimums.len())
            || minimums.values().any(|(n, _)| *n == 0)
        {
            return Err(CacheScopeChanged);
        }
        let tx = conn.transaction_with_behavior(rusqlite::TransactionBehavior::Immediate)?;
        self.check_owner(&tx)?;
        if self.pending == Pending::Build && !matches!(inventory, Some((_, 1, 0))) {
            return Err(CacheScopeChanged);
        }
        if let Some((source, owner, coverage)) = inventory {
            self.bind_inventory_build(&tx, source)?;
            if owner != 0 || coverage != 0 {
                Storage::withdraw_inventory(&tx, p, source, owner, coverage)?;
            }
        }
        tx.execute_batch(SCHEMA)?;
        crate::billing_summary::install_recipient(&tx)?;
        if payments {
            crate::billing_summary::withdraw_tx(&tx, p, &self.deployment, false, true)?;
        }
        let mut reads = BTreeMap::new();
        for (selector, (minimum, request)) in minimums {
            let (epoch, floor): (i64, [u8; 8]) = tx.query_row(
                "INSERT INTO recipient_benefits_v1 VALUES(?,?,?,?,1,0)
                 ON CONFLICT(principal,deployment,selector) DO UPDATE SET
                 floor=max(floor,excluded.floor),epoch=epoch+1,confirmed=0
                 RETURNING epoch,floor",
                params![p, self.deployment, selector, minimum.to_be_bytes()],
                |r| Ok((r.get(0)?, r.get(1)?)),
            )?;
            // A hint can raise the negative floor immediately, but cannot
            // enroll a new selector until the verified page commits.
            reads.insert(
                selector,
                Fence {
                    request,
                    epoch: Some(epoch),
                    supporting: false,
                    minimum: u64::from_be_bytes(floor),
                    observed: None,
                    linked_payment: None,
                    summary: None,
                    unavailable: false,
                },
            );
        }
        if !current() {
            return Err(CacheScopeChanged);
        }
        tx.commit()?;
        self.benefits = Some(Box::new(Reads {
            fences: reads,
            payments: BTreeMap::new(),
            inventory: None,
        }));
        Ok(self)
    }

    /// Validate all refund-selected lookups together in the support transaction,
    /// after collecting the last refund and before requesting the first payment.
    #[doc(hidden)]
    pub fn stage_refund_link(
        &mut self,
        refund: [u8; 32],
        payment: [u8; 32],
    ) -> Result<(), StorageError> {
        let fence = self
            .benefits
            .as_mut()
            .and_then(|r| r.fences.get_mut(&refund))
            .ok_or(CacheScopeChanged)?;
        if fence.supporting || fence.linked_payment.is_some() || payment == refund {
            return Err(CacheScopeChanged);
        }
        fence.linked_payment = Some(payment);
        Ok(())
    }

    /// Recheck the exact pair after earlier support RPCs. A newer observation
    /// can supersede either side while the rest of the batch is in flight.
    #[doc(hidden)]
    pub fn check_payment_dependency(
        &self,
        db: &Storage,
        refund: [u8; 32],
        payment: [u8; 32],
    ) -> Result<(), StorageError> {
        let mut conn = db.lock()?;
        let tx = conn.transaction()?;
        self.check_owner(&tx)?;
        let p = &self.pass.principal;
        let reads = self.benefits.as_ref().ok_or(CacheScopeChanged)?;
        let source = reads.fences.get(&refund).ok_or(CacheScopeChanged)?;
        let target = reads.fences.get(&payment).ok_or(CacheScopeChanged)?;
        if source.linked_payment != Some(payment)
            || source.unavailable
            || source.observed.is_none()
            || !target.supporting
            || target.unavailable
            || target.observed.is_some()
        {
            return Err(CacheScopeChanged);
        }
        source.check_observed(&tx, p, &self.deployment, &refund)?;
        let epoch: Option<i64> = tx.query_row(
            "SELECT epoch FROM recipient_benefits_v1 WHERE principal=? AND deployment=? AND selector=?",
            params![p, self.deployment, payment],
            |r|r.get(0),
        ).optional()?;
        if epoch != target.epoch {
            return Err(CacheScopeChanged);
        }
        Ok(())
    }

    /// An exact payment establishes a comparison edge even when its refund
    /// was not itself requested. This does not enroll a refund watch.
    #[doc(hidden)]
    pub fn stage_payment_link(
        &mut self,
        payment: [u8; 32],
        refund: Option<[u8; 32]>,
    ) -> Result<(), StorageError> {
        let reads = self.benefits.as_mut().ok_or(CacheScopeChanged)?;
        if !reads.fences.contains_key(&payment) || reads.payments.contains_key(&payment) {
            return Err(CacheScopeChanged);
        }
        reads.payments.insert(payment, refund);
        Ok(())
    }

    /// Internal recipient hook. Only an exact requested read can cover a floor.
    #[doc(hidden)]
    pub fn stage_benefit(
        &mut self,
        selector: [u8; 32],
        revision: u64,
        digest: [u8; 32],
        supporting: bool,
        summary: Option<(&'static str, Option<i64>)>,
    ) -> Result<(), StorageError> {
        let fence = self
            .benefits
            .as_mut()
            .and_then(|reads| reads.fences.get_mut(&selector))
            .ok_or(CacheScopeChanged)?;
        if supporting != fence.supporting
            || revision < fence.minimum
            || fence.observed.is_some()
            || fence.unavailable
        {
            return Err(CacheScopeChanged);
        }
        fence.observed = Some((revision, digest));
        fence.summary = summary;
        Ok(())
    }

    /// An exact scoped miss retires the watch, never its floor or identity.
    #[doc(hidden)]
    pub fn stage_room_miss(&mut self, selector: [u8; 32]) -> Result<(), StorageError> {
        let fence = self
            .benefits
            .as_mut()
            .and_then(|r| r.fences.get_mut(&selector))
            .ok_or(CacheScopeChanged)?;
        if fence.unavailable {
            return Err(CacheScopeChanged);
        }
        fence.unavailable = true;
        Ok(())
    }

    /// Keep the typed row private to the page until every sibling and the
    /// checkpoint can commit. The supporting coverage is not itself disclosed.
    #[doc(hidden)]
    pub fn stage_inventory(
        &mut self,
        source: &str,
        selector: [u8; 32],
        coverage: [u8; 32],
        proof: InventoryRead,
        row: Inventory,
    ) -> Result<(), StorageError> {
        let reads = self.benefits.as_mut().ok_or(CacheScopeChanged)?;
        let revision = |key| reads.fences.get(&key)?.observed.map(|item| item.0);
        if !proof.matches_scope(&self.pass.principal, source, self.pass.incarnation)
            || reads.inventory.is_some()
            || selector == coverage
            || revision(selector) != Some(row.revision)
            || revision(coverage) != Some(row.coverage_revision)
            || reads.fences[&selector].supporting
        {
            return Err(CacheScopeChanged);
        }
        reads.inventory = Some((proof, row));
        Ok(())
    }
}

impl Reads {
    pub(super) fn commit(&self, tx: &Transaction<'_>, pos: &Position) -> Result<(), StorageError> {
        let mut write = tx.prepare(
            "UPDATE recipient_benefits_v1 SET confirmed=1,floor=?1
             WHERE principal=?2 AND deployment=?3 AND selector=?4 AND epoch=?5
             AND (confirmed=0 OR ?6) AND floor<=?1",
        )?;
        for (selector, fence) in &self.fences {
            if fence.unavailable {
                // A supporting payment may not have a row yet. A competing
                // first withdrawal must still defeat this late negative.
                if fence.epoch.is_none() {
                    let exists: bool = tx.query_row(
                        "SELECT EXISTS(SELECT 1 FROM recipient_benefits_v1
                         WHERE principal=? AND deployment=? AND selector=?)",
                        params![pos.pass.principal, pos.deployment, selector],
                        |row| row.get(0),
                    )?;
                    if exists {
                        return Err(CacheScopeChanged);
                    }
                    continue;
                }
                // A refund whose payment was withheld is not itself missing.
                // Keep any previously authorized watch but no readable state.
                // During a build, mark that exact check complete for this cut.
                let dependent = fence.observed.is_some();
                fence.check_observed(tx, &pos.pass.principal, &pos.deployment, selector)?;
                if tx.execute(
                    "UPDATE recipient_benefits_v1 SET confirmed=?
                    WHERE principal=? AND deployment=? AND selector=? AND epoch=? AND confirmed=0",
                    params![
                        dependent && pos.pending == Pending::Build,
                        pos.pass.principal,
                        pos.deployment,
                        selector,
                        fence.epoch
                    ],
                )? != 1
                {
                    return Err(CacheScopeChanged);
                }
                if !dependent {
                    tx.execute(
                        "UPDATE recipient_benefit_reads_v1 SET request=NULL
                         WHERE principal=? AND deployment=? AND selector=?",
                        params![pos.pass.principal, pos.deployment, selector],
                    )?;
                }
                continue;
            }
            let (revision, digest) = fence.observed.ok_or(CacheScopeChanged)?;
            if let Some(payment) = &fence.linked_payment {
                if self.payments.get(payment) != Some(&Some(*selector)) {
                    return Err(CacheScopeChanged);
                }
            }
            // Absence is also a fence: a first hint during the read must win.
            if let Some(epoch) = fence.epoch {
                if write.execute(params![
                    revision.to_be_bytes(),
                    pos.pass.principal,
                    pos.deployment,
                    selector,
                    epoch,
                    fence.supporting,
                ])? != 1
                {
                    return Err(CacheScopeChanged);
                }
            } else {
                if tx.execute(
                    "INSERT INTO recipient_benefits_v1 VALUES(?,?,?,?,1,1)
                     ON CONFLICT(principal,deployment,selector) DO NOTHING",
                    params![
                        pos.pass.principal,
                        pos.deployment,
                        selector,
                        revision.to_be_bytes()
                    ],
                )? != 1
                {
                    return Err(CacheScopeChanged);
                }
            }
            // The minimum requested revision can advance even on a rejected
            // page. Compare against the last verified result, not that floor.
            if tx.execute(
                "INSERT INTO recipient_benefit_identity_v1 VALUES(?,?,?,?,?)
                 ON CONFLICT DO UPDATE SET revision=excluded.revision,digest=excluded.digest
                 WHERE revision<excluded.revision OR
                       (revision=excluded.revision AND digest=excluded.digest)",
                params![
                    pos.pass.principal,
                    pos.deployment,
                    selector,
                    revision.to_be_bytes(),
                    digest
                ],
            )? != 1
            {
                return Err(CacheScopeChanged);
            }
            if let Some((state, expires)) = fence.summary {
                if tx.execute(
                    "INSERT INTO recipient_benefit_reads_v1(principal,deployment,selector,state,expires,request)
                     VALUES(?,?,?,?,?,?) ON CONFLICT DO UPDATE SET state=excluded.state,expires=excluded.expires,
                     request=coalesce(excluded.request,request)
                     WHERE request IS NULL OR excluded.request IS NULL OR request=excluded.request",
                    params![pos.pass.principal,pos.deployment,selector,state,expires,fence.request],
                )? != 1 {
                    return Err(CacheScopeChanged);
                }
            }
        }
        for (payment, refund) in &self.payments {
            crate::billing_summary::check_pair(
                tx,
                &pos.pass.principal,
                &pos.deployment,
                payment,
                refund.as_ref(),
            )?;
            let Some(refund) = refund else {
                continue;
            };
            if tx.execute(
                "INSERT INTO recipient_refund_links_v1 VALUES(?,?,?,?)
                 ON CONFLICT(principal,deployment,payment) DO UPDATE SET refund=excluded.refund
                 WHERE refund=excluded.refund",
                params![pos.pass.principal, pos.deployment, payment, refund],
            )? != 1
            {
                return Err(CacheScopeChanged);
            }
        }
        if let Some((proof, row)) = &self.inventory {
            proof.publish(tx, *row)?;
        }
        Ok(())
    }
}
