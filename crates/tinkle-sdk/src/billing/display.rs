//! Share the validated read with the private ledger worker, not a purchase
//! intent or the checkout fence. A replacement observation retires held pages.
use super::p;
use crate::liveness::LiveGeneration;
use std::sync::{atomic::Ordering::SeqCst, Arc, Mutex};

#[derive(Default)]
pub(crate) struct Supply {
    pub(super) operation: Arc<tokio::sync::Mutex<()>>,
    latest: Mutex<Option<Arc<Coverage>>>,
    published: std::sync::atomic::AtomicU64,
    pub(crate) unavailable: std::sync::atomic::AtomicBool,
}

pub(crate) struct Coverage {
    pub(crate) session: u128,
    pub(crate) serial: u64,
    changes: u64,
    pub(crate) value: p::MyEntitlements,
    pub(crate) offer: bool,
}

impl LiveGeneration {
    pub(crate) fn offer_billing(
        &self,
        session: u128,
        changes: u64,
        mut value: p::MyEntitlements,
        offer: bool,
    ) {
        if self.profile.get().is_none() || value.environment() != p::PaymentEnvironment::Lab {
            return;
        }
        value
            .billing_sources
            .sort_by(|a, b| a.billing_source_id.cmp(&b.billing_source_id));
        let Ok(mut latest) = self.billing_supply.latest.lock() else {
            return;
        };
        if changes & 1 != 0
            || self.billing_changes.load(SeqCst) != changes
            || latest.as_ref().is_some_and(|v| {
                v.session == session && v.changes == changes && v.value == value && v.offer == offer
            })
        {
            return;
        }
        let serial = latest.as_ref().map_or(2, |v| v.serial.wrapping_add(2));
        *latest = Some(Arc::new(Coverage {
            session,
            serial,
            changes,
            value,
            offer,
        }));
    }

    pub(crate) fn billing_basis(&self, session: u128) -> Option<Arc<Coverage>> {
        let latest = self.billing_supply.latest.lock().ok()?;
        let v = latest.as_ref()?;
        (v.session == session && self.billing_changes.load(SeqCst) == v.changes).then(|| v.clone())
    }

    pub(crate) fn billing_pending(&self) -> bool {
        self.profile.get().is_some()
            && self.billing_supply.latest.lock().map_or(true, |row| {
                row.as_ref().is_none_or(|v| {
                    self.billing_changes.load(SeqCst) != v.changes
                        || self.billing_supply.published.load(SeqCst) != v.serial
                        || !v.fresh()
                })
            })
    }
}

impl Coverage {
    pub(crate) fn fresh(&self) -> bool {
        super::validation::coverage(&self.value, &[]).is_ok_and(|first| {
            first.is_none_or(|end| {
                std::time::SystemTime::now()
                    .duration_since(std::time::UNIX_EPOCH)
                    .is_ok_and(|now| now.as_secs() < end as u64)
            })
        })
    }

    pub(crate) fn current(&self, g: &LiveGeneration) -> bool {
        g.billing_basis(self.session)
            .is_some_and(|row| self.serial == row.serial)
    }

    pub(crate) fn published(&self, g: &LiveGeneration) {
        g.billing_supply.published.store(self.serial, SeqCst);
    }
}
