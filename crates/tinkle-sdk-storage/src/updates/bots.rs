//! Installation-private, sealed observations. No chat roles or messaging authority.
use super::*;
use std::collections::{BTreeMap, BTreeSet};
use StorageError::CacheScopeChanged;

// Created only on a bot withdrawal. Never put override subjects, command scopes,
// localized text, launch URLs or consent in cleartext in the cache.
const SCHEMA: &str = "
CREATE TABLE IF NOT EXISTS recipient_bot_epochs_v1(
    principal TEXT NOT NULL, deployment TEXT NOT NULL,
    epoch INTEGER NOT NULL CHECK(typeof(epoch)='integer' AND epoch>0),
    PRIMARY KEY(principal,deployment),
    FOREIGN KEY(principal,deployment) REFERENCES recipient_updates_v1 ON DELETE CASCADE);
CREATE TABLE IF NOT EXISTS recipient_bots_v1(
    principal TEXT NOT NULL, deployment TEXT NOT NULL, bot INTEGER NOT NULL CHECK(bot>0),
    recipient INTEGER NOT NULL CHECK(recipient IN (0,1)),
    selector BLOB NOT NULL CHECK(length(selector)=32), sealed BLOB NOT NULL,
    PRIMARY KEY(principal,deployment,bot,recipient,selector),
    FOREIGN KEY(principal,deployment) REFERENCES recipient_updates_v1 ON DELETE CASCADE);
CREATE TABLE IF NOT EXISTS recipient_bot_keys_v1(
    principal TEXT NOT NULL, deployment TEXT NOT NULL, bot INTEGER NOT NULL CHECK(bot>0),
    recipient INTEGER NOT NULL CHECK(recipient IN (0,1)),
    selector BLOB NOT NULL CHECK(length(selector)=32), sealed BLOB NOT NULL CHECK(length(sealed)=156),
    PRIMARY KEY(principal,deployment,bot,recipient,selector),
    FOREIGN KEY(principal,deployment) REFERENCES recipient_updates_v1 ON DELETE CASCADE);
CREATE TRIGGER IF NOT EXISTS evict_bot_value_v1 AFTER DELETE ON recipient_bot_keys_v1 BEGIN
    DELETE FROM recipient_bots_v1 WHERE principal=OLD.principal AND deployment=OLD.deployment
        AND bot=OLD.bot AND recipient=OLD.recipient AND selector=OLD.selector;
END;
CREATE TRIGGER IF NOT EXISTS reset_bots_v1 AFTER UPDATE OF pending ON recipient_updates_v1
WHEN NEW.pending=1 BEGIN
    DELETE FROM recipient_bots_v1 WHERE principal=NEW.principal AND deployment=NEW.deployment;
END;";

/// The human's own consent and management observations have independent lifetimes.
#[derive(Clone, Copy, PartialEq, Eq, PartialOrd, Ord)]
pub struct Selector {
    pub bot: i64,
    pub recipient: bool,
    pub fingerprint: [u8; 32],
}

type SealedRow = (Vec<u8>, Vec<u8>);

pub(super) struct Batch {
    epoch: i64,
    required: BTreeSet<Selector>,
    owned: Option<BTreeSet<i64>>,
    rows: BTreeMap<Selector, Option<SealedRow>>,
}

impl Position {
    /// Read only an exact committed value on the pass's current installation.
    #[doc(hidden)]
    pub fn bot_observation(
        &self,
        db: &Storage,
        key: Selector,
    ) -> Result<Option<Vec<u8>>, StorageError> {
        let mut conn = db.lock()?;
        let tx = conn.transaction()?;
        self.check_owner(&tx)?;
        if self.checkpoint().is_none() || !tx.table_exists(None, "recipient_bots_v1")? {
            return Ok(None);
        }
        Ok(tx
            .query_row(
                "SELECT sealed FROM recipient_bots_v1 WHERE principal=? AND deployment=?
                 AND bot=? AND recipient=? AND selector=? AND length(sealed) BETWEEN 28 AND 131140",
                params![
                    self.pass.principal,
                    self.deployment,
                    key.bot,
                    key.recipient,
                    key.fingerprint
                ],
                |r| r.get(0),
            )
            .optional()?)
    }

    /// Recover only exact selectors previously committed for this installation.
    #[doc(hidden)]
    pub fn bot_rebuild_keys(
        &mut self,
        db: &Storage,
        pass: &Pass,
        deployment: &str,
    ) -> Result<Vec<(Selector, Vec<u8>)>, StorageError> {
        let mut conn = db.lock()?;
        let tx = conn.transaction()?;
        self.check_owner(&tx)?;
        if self.pending != Pending::Build
            || self.bots.is_some()
            || &self.pass != pass
            || self.deployment != deployment
            || Storage::dialog_scope_tx(&tx, &pass.principal)? != self.proof
        {
            return Err(CacheScopeChanged);
        }
        self.check_discovery(&tx)?;
        if !tx.table_exists(None, "recipient_bot_keys_v1")? {
            return Ok(Vec::new());
        }
        let keys: Vec<(Selector, Vec<u8>)> = tx
            .prepare(
                "SELECT bot,recipient,selector,CASE WHEN length(sealed)=156 THEN sealed END
                 FROM recipient_bot_keys_v1
                 WHERE principal=? AND deployment=? ORDER BY rowid LIMIT 1025",
            )?
            .query_map(params![pass.principal, deployment], |r| {
                Ok((
                    Selector {
                        bot: r.get(0)?,
                        recipient: r.get(1)?,
                        fingerprint: r.get(2)?,
                    },
                    r.get(3)?,
                ))
            })?
            .collect::<Result<Vec<_>, _>>()?;
        if keys.len() > 1024 {
            return Err(CacheScopeChanged);
        }
        self.bots = Some(Box::new(Batch {
            epoch: self.bot_epoch(&tx)?,
            required: keys.iter().map(|(s, _)| *s).collect(),
            owned: None,
            rows: BTreeMap::new(),
        }));
        Ok(keys)
    }

    /// A held reply must not authorize dispatch of the next private selector.
    #[doc(hidden)]
    pub fn check_bot_read(&self, db: &Storage) -> Result<(), StorageError> {
        let mut conn = db.lock()?;
        let tx = conn.transaction()?;
        self.check_owner(&tx)?;
        let batch = self.bots.as_ref().ok_or(CacheScopeChanged)?;
        if batch.epoch != self.bot_epoch(&tx)? || batch.owned.is_none() {
            return Err(CacheScopeChanged);
        }
        Ok(())
    }

    pub(super) fn finish_bot_build(&self, tx: &Transaction<'_>) -> Result<(), StorageError> {
        if let Some(batch) = &self.bots {
            batch.commit(tx, self)?;
        } else if tx.table_exists(None, "recipient_bot_keys_v1")?
            && tx.query_row(
                "SELECT EXISTS(SELECT 1 FROM recipient_bot_keys_v1 WHERE principal=? AND deployment=?)",
                params![self.pass.principal, self.deployment],
                |r| r.get::<_, bool>(0),
            )?
        {
            return Err(CacheScopeChanged);
        }
        Ok(())
    }

    fn bot_epoch(&self, tx: &Transaction<'_>) -> Result<i64, StorageError> {
        if !tx.table_exists(None, "recipient_bot_epochs_v1")? {
            return Ok(0);
        }
        Ok(tx
            .query_row(
                "SELECT epoch FROM recipient_bot_epochs_v1 WHERE principal=? AND deployment=?",
                params![self.pass.principal, self.deployment],
                |r| r.get(0),
            )
            .optional()?
            .unwrap_or_default())
    }

    /// Capture before listing so even a repeated withdrawal retires held pages.
    #[doc(hidden)]
    pub fn fence_bots(mut self, db: &Storage) -> Result<Self, StorageError> {
        let mut conn = db.lock()?;
        let tx = conn.transaction()?;
        self.check_owner(&tx)?;
        check_account_principal(&self.pass.principal)?;
        if self.bots.is_some() || self.checkpoint().is_none() {
            return Err(CacheScopeChanged);
        }
        self.bots = Some(Box::new(Batch {
            epoch: self.bot_epoch(&tx)?,
            required: BTreeSet::new(),
            owned: None,
            rows: BTreeMap::new(),
        }));
        Ok(self)
    }

    /// Retire exact observations before rejecting siblings or attempting private reads.
    #[doc(hidden)]
    pub fn withdraw_bots(
        mut self,
        db: &Storage,
        required: BTreeSet<Selector>,
        current: impl FnOnce() -> bool,
    ) -> Result<Self, StorageError> {
        let mut conn = db.lock()?;
        let tx = conn.transaction_with_behavior(rusqlite::TransactionBehavior::Immediate)?;
        self.check_owner(&tx)?;
        let batch = self.bots.as_mut().ok_or(CacheScopeChanged)?;
        if !batch.required.is_empty() || !(1..=64).contains(&required.len()) {
            return Err(CacheScopeChanged);
        }
        tx.execute_batch(SCHEMA)?;
        let p = &self.pass.principal;
        let d = &self.deployment;
        tx.execute(
            "INSERT INTO recipient_bot_epochs_v1 VALUES(?,?,1) ON CONFLICT DO UPDATE SET epoch=epoch+1",
            params![p, d],
        )?;
        for s in &required {
            if s.bot <= 0 {
                return Err(CacheScopeChanged);
            }
            tx.execute(
                "DELETE FROM recipient_bots_v1 WHERE principal=? AND deployment=? AND bot=?
                 AND recipient=? AND selector=?",
                params![p, d, s.bot, s.recipient, s.fingerprint],
            )?;
        }
        if !current() {
            return Err(CacheScopeChanged);
        }
        tx.commit()?;
        batch.epoch = batch.epoch.checked_add(1).ok_or(CacheScopeChanged)?;
        batch.required = required;
        Ok(self)
    }

    /// A successful owner list may withdraw management state, never recipient consent.
    #[doc(hidden)]
    pub fn bind_owned_bots(
        mut self,
        db: &Storage,
        owned: BTreeSet<i64>,
        current: impl FnOnce() -> bool,
    ) -> Result<Self, StorageError> {
        let mut conn = db.lock()?;
        let tx = conn.transaction_with_behavior(rusqlite::TransactionBehavior::Immediate)?;
        self.check_owner(&tx)?;
        let epoch = self.bot_epoch(&tx)?;
        let batch = self.bots.as_mut().ok_or(CacheScopeChanged)?;
        if batch.epoch != epoch
            || batch.required.is_empty()
            || batch.owned.is_some()
            || owned.len() > 256
            || owned.iter().any(|&id| id <= 0)
        {
            return Err(CacheScopeChanged);
        }
        let p = &self.pass.principal;
        let d = &self.deployment;
        let cached = tx
            .prepare("SELECT bot FROM recipient_bots_v1 WHERE principal=?1 AND deployment=?2 AND recipient=0
                      UNION SELECT bot FROM recipient_bot_keys_v1 WHERE principal=?1 AND deployment=?2 AND recipient=0")?
            .query_map(params![p, d], |r| r.get::<_, i64>(0))?
            .collect::<Result<Vec<_>, _>>()?;
        let mut retired = false;
        for id in cached {
            if !owned.contains(&id) {
                retired = true;
                tx.execute(
                    "DELETE FROM recipient_bot_keys_v1 WHERE principal=? AND deployment=? AND bot=? AND recipient=0",
                    params![p, d, id],
                )?;
                tx.execute(
                    "DELETE FROM recipient_bots_v1 WHERE principal=? AND deployment=? AND bot=? AND recipient=0",
                    params![p, d, id],
                )?;
            }
        }
        if retired {
            tx.execute(
                "UPDATE recipient_bot_epochs_v1 SET epoch=epoch+1 WHERE principal=? AND deployment=?",
                params![p, d],
            )?;
            batch.epoch = epoch.checked_add(1).ok_or(CacheScopeChanged)?;
        }
        if !current() {
            return Err(CacheScopeChanged);
        }
        tx.commit()?;
        batch.owned = Some(owned);
        Ok(self)
    }

    /// Only one authenticated result per original, still-authorized selector.
    #[doc(hidden)]
    pub fn stage_bot(
        &mut self,
        key: Selector,
        row: Option<(Vec<u8>, Vec<u8>)>,
    ) -> Result<(), StorageError> {
        let batch = self.bots.as_mut().ok_or(CacheScopeChanged)?;
        let owned = batch.owned.as_ref().ok_or(CacheScopeChanged)?;
        if !batch.required.contains(&key)
            || !key.recipient && !owned.contains(&key.bot)
            || row.as_ref().is_some_and(|(sealed, recovery)| {
                !(68..=131140).contains(&sealed.len()) || recovery.len() != 156
            })
            || batch.rows.contains_key(&key)
        {
            return Err(CacheScopeChanged);
        }
        batch.rows.insert(key, row);
        Ok(())
    }
}

impl Batch {
    pub(super) fn commit(&self, tx: &Transaction<'_>, pos: &Position) -> Result<(), StorageError> {
        if self.epoch != pos.bot_epoch(tx)? {
            return Err(CacheScopeChanged);
        }
        if self.required.is_empty() {
            return Ok(());
        }
        let owned = self.owned.as_ref().ok_or(CacheScopeChanged)?;
        let p = &pos.pass.principal;
        let d = &pos.deployment;
        for s in &self.required {
            if !s.recipient && !owned.contains(&s.bot) {
                continue;
            }
            // An exact miss settles this read, not a new selector grant. Keep
            // any prior recovery key; withdrawal/reset already hid its value.
            let Some((sealed, recovery)) = self.rows.get(s).ok_or(CacheScopeChanged)? else {
                continue;
            };
            tx.execute(
                "INSERT OR REPLACE INTO recipient_bot_keys_v1 VALUES(?,?,?,?,?,?)",
                params![p, d, s.bot, s.recipient, s.fingerprint, recovery],
            )?;
            tx.execute(
                "INSERT INTO recipient_bots_v1 VALUES(?,?,?,?,?,?)",
                params![p, d, s.bot, s.recipient, s.fingerprint, sealed],
            )?;
        }
        // Withdrawing an observation must not lose its prior selector. Only
        // cache eviction or authoritative ownership loss retires both.
        tx.execute(
            "DELETE FROM recipient_bots_v1 WHERE rowid IN (SELECT rowid FROM recipient_bots_v1
             WHERE principal=? AND deployment=? ORDER BY rowid DESC LIMIT -1 OFFSET 1024)",
            params![p, d],
        )?;
        tx.execute(
            "DELETE FROM recipient_bot_keys_v1 WHERE rowid IN (SELECT rowid FROM recipient_bot_keys_v1
             WHERE principal=? AND deployment=? ORDER BY rowid DESC LIMIT -1 OFFSET 1024)",
            params![p, d],
        )?;
        Ok(())
    }
}
