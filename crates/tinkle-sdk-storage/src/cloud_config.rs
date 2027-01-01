//! One complete Help snapshot per verified principal and provisioned trust domain.
use crate::{check_principal, Storage, StorageError};
use rusqlite::{params, OptionalExtension, Transaction, TransactionBehavior};

pub(super) const SCHEMA: &str = "CREATE TABLE IF NOT EXISTS cloud_config_v1(
    principal TEXT NOT NULL, deployment TEXT NOT NULL, revision INTEGER NOT NULL,
    service BLOB NOT NULL, app_response BLOB NOT NULL, PRIMARY KEY(principal,deployment));
CREATE TABLE IF NOT EXISTS help_clock_v1(
    principal TEXT NOT NULL, deployment TEXT NOT NULL, revision INTEGER NOT NULL
    CHECK(typeof(revision)='integer' AND revision>0), PRIMARY KEY(principal,deployment));
CREATE TABLE IF NOT EXISTS help_reference_v1(
    principal TEXT NOT NULL, deployment TEXT NOT NULL, platform TEXT NOT NULL, language TEXT NOT NULL,
    release BLOB, support BLOB, invitation BLOB, countries BLOB, zones BLOB, terms BLOB,
    PRIMARY KEY(principal,deployment,platform,language));
CREATE TRIGGER IF NOT EXISTS help_pair_publish AFTER INSERT ON cloud_config_v1 BEGIN
    INSERT INTO help_clock_v1 VALUES(NEW.principal,NEW.deployment,1)
    ON CONFLICT(principal,deployment) DO UPDATE SET revision=revision+1;
END;
CREATE TRIGGER IF NOT EXISTS help_reference_publish AFTER INSERT ON help_reference_v1 BEGIN
    INSERT INTO help_clock_v1 VALUES(NEW.principal,NEW.deployment,1)
    ON CONFLICT(principal,deployment) DO UPDATE SET revision=revision+1;
END;
CREATE TABLE IF NOT EXISTS boost_policy_v1(
    principal TEXT NOT NULL, deployment TEXT NOT NULL,
    extra INTEGER NOT NULL CHECK(typeof(extra)='integer' AND extra BETWEEN 1 AND 5),
    PRIMARY KEY(principal,deployment),
    FOREIGN KEY(principal,deployment) REFERENCES cloud_config_v1 ON DELETE CASCADE);
CREATE TABLE IF NOT EXISTS boost_policy_clock_v1(
    principal TEXT PRIMARY KEY, revision INTEGER NOT NULL CHECK(typeof(revision)='integer' AND revision>0));
CREATE TRIGGER IF NOT EXISTS policy_publish AFTER INSERT ON boost_policy_v1 BEGIN
    INSERT INTO boost_policy_clock_v1 VALUES(NEW.principal,1)
    ON CONFLICT(principal) DO UPDATE SET revision=revision+1;
END;
CREATE TRIGGER IF NOT EXISTS policy_withdraw AFTER DELETE ON boost_policy_v1 BEGIN
    INSERT INTO boost_policy_clock_v1 VALUES(OLD.principal,1)
    ON CONFLICT(principal) DO UPDATE SET revision=revision+1;
END;";

// Deliberately no Debug: the bodies can contain opaque setting values.
pub struct ConfigRow {
    pub revision: i64,
    pub service: Vec<u8>,
    /// Always the full response, including its hash. Never persist a not-modified reply.
    pub app_response: Vec<u8>,
}

pub struct ConfigSlot {
    principal: String,
    deployment: String,
    database: String,
    recipient: Option<(String, Option<i64>)>,
    incarnation: u64,
    pub row: Option<ConfigRow>,
    pub help_revision: i64,
    pub reference: Option<HelpReference>,
}

/// NULL means unknown, including for terms where the empty protobuf is a valid negative.
#[derive(Default)]
pub struct HelpReference {
    pub release: Option<Vec<u8>>,
    pub support: Option<Vec<u8>>,
    pub invitation: Option<Vec<u8>>,
    pub countries: Option<Vec<u8>>,
    pub zones: Option<Vec<u8>>,
    pub terms: Option<Vec<u8>>,
}

impl ConfigSlot {
    pub fn incarnation(&self) -> u64 {
        self.incarnation
    }
}

/// Issued only after both bodies commit. The installation position was sampled
/// before either request, so a read already in flight cannot settle new work.
pub struct ConfigProof {
    slot: ConfigSlot,
    revision: i64,
}

fn pending(
    tx: &Transaction<'_>,
    principal: &str,
    recipient: &str,
) -> Result<Option<i64>, StorageError> {
    Ok(tx
        .query_row(
            "SELECT revision FROM recipient_updates_v1
             WHERE principal=? AND deployment=? AND pending<>0 AND config=1",
            (principal, recipient),
            |r| r.get(0),
        )
        .optional()?)
}

impl ConfigProof {
    pub fn commit_help(
        &self,
        db: &Storage,
        platform: &str,
        language: &str,
        row: HelpReference,
        current: impl FnOnce() -> bool,
    ) -> Result<(), StorageError> {
        let mut conn = db.lock()?;
        let tx = conn.transaction_with_behavior(TransactionBehavior::Immediate)?;
        let s = &self.slot;
        self.check_row(&tx, &s.principal, &s.deployment)?;
        // A change of preferred language must not resurrect an older pending
        // document, invitation or contact on switching back.
        if !language.starts_with("lists:") {
            tx.execute(
                "UPDATE help_reference_v1 SET terms=NULL,support=NULL,invitation=NULL
                WHERE principal=? AND deployment=? AND (platform<>? OR language<>?)",
                (&s.principal, &s.deployment, platform, language),
            )?;
        }
        tx.execute(
            "INSERT OR REPLACE INTO help_reference_v1 VALUES(?,?,?,?,?,?,?,?,?,?)",
            params![
                s.principal,
                s.deployment,
                platform,
                language,
                row.release,
                row.support,
                row.invitation,
                row.countries,
                row.zones,
                row.terms
            ],
        )?;
        if !current() {
            return Err(StorageError::CacheScopeChanged);
        }
        tx.commit()?;
        db.signals.help.send_replace(());
        Ok(())
    }

    /// One policy read per committed configuration. A new pair replaces the
    /// parent and withdraws its allowance before admitting another response.
    pub fn commit_boost_policy(
        &self,
        db: &Storage,
        extra: u32,
        current: impl FnOnce() -> bool,
    ) -> Result<(), StorageError> {
        let mut conn = db.lock()?;
        let tx = conn.transaction_with_behavior(TransactionBehavior::Immediate)?;
        let slot = &self.slot;
        self.check_row(&tx, &slot.principal, &slot.deployment)?;
        tx.execute(
            "INSERT INTO boost_policy_v1(principal,deployment,extra) VALUES(?,?,?)",
            (&slot.principal, &slot.deployment, extra),
        )?;
        if !current() {
            return Err(StorageError::CacheScopeChanged);
        }
        tx.commit()?;
        Ok(())
    }

    /// Match a local reread against the committed pair. While a rebuild is
    /// pending, even an unexpired pair from the previous cut is stale.
    pub fn covers(&self, slot: &ConfigSlot) -> bool {
        self.slot.principal == slot.principal
            && self.slot.deployment == slot.deployment
            && self.slot.database == slot.database
            && self.slot.incarnation == slot.incarnation
            && slot
                .row
                .as_ref()
                .is_some_and(|r| r.revision == self.revision)
            && match &slot.recipient {
                Some((key, pending)) => {
                    self.slot.recipient.as_ref().is_some_and(|(owner, read)| {
                        owner == key && (pending.is_none() || pending == read)
                    })
                }
                None => true,
            }
    }

    /// Local identity only, never a remote version or an app hash.
    pub fn revision(&self) -> i64 {
        self.revision
    }

    // Even when the page doesn't name Help, an enrolled supervisor must
    // still own the current row; a competing writer invalidates freshness.
    pub(super) fn check_row(
        &self,
        tx: &Transaction<'_>,
        principal: &str,
        source: &str,
    ) -> Result<(), StorageError> {
        if self.slot.principal != principal
            || self.slot.deployment != source
            || Storage::cache_incarnation(tx, principal)? != self.slot.incarnation
            || Storage::search_snapshot(tx, principal)?.database_id != self.slot.database
            || !tx.query_row::<bool, _, _>(
                "SELECT EXISTS(SELECT 1 FROM cloud_config_v1 WHERE principal=? AND deployment=? AND revision=?)",
                params![principal, source, self.revision],
                |r| r.get(0),
            )?
        {
            return Err(StorageError::CacheScopeChanged);
        }
        Ok(())
    }

    pub(super) fn verify(
        &self,
        tx: &Transaction<'_>,
        principal: &str,
        recipient: &str,
        revision: i64,
        demand: crate::updates::Demand,
        session: Option<&str>,
    ) -> Result<(), StorageError> {
        let s = &self.slot;
        self.check_row(tx, principal, &s.deployment)?;
        if !matches!(&s.recipient, Some((key, Some(r))) if key == recipient && *r == revision)
            || !tx.query_row::<bool, _, _>(
                "SELECT EXISTS(SELECT 1 FROM dialog_coverage WHERE principal=? AND source=?
                 AND active=0 AND (NOT ? OR complete=1))",
                params![principal, s.deployment, demand.actions],
                |r| r.get(0),
            )?
        {
            return Err(StorageError::CacheScopeChanged);
        }
        if demand.sessions && !tx.query_row::<bool, _, _>(
            "SELECT EXISTS(SELECT 1 FROM recipient_account_scope_v1 a JOIN account_preferences_v1 p
             USING(principal,scope) WHERE a.principal=? AND a.deployment=? AND a.profile_deployment=?
             AND p.slot=12 AND p.generation=? AND p.payload IS NOT NULL)",
            params![principal, recipient, s.deployment, session], |r| r.get(0),
        )? {
            return Err(StorageError::CacheScopeChanged);
        }
        if demand.actions {
            check_repairs(tx, principal, recipient, &s.deployment)?;
        }
        Ok(())
    }
}

/// The ordinary recipient scan and broad reconciliation share the same durable
/// queues. Outgoing work uses provisioned trust, not the installation digest.
pub(super) fn check_repairs(
    tx: &Transaction<'_>,
    principal: &str,
    recipient: &str,
    source: &str,
) -> Result<(), StorageError> {
    // AcceptedPending confirms the scheduling command, not dispatch or delivery.
    if tx.query_row::<bool, _, _>(
        "SELECT EXISTS(SELECT 1 FROM outgoing_jobs WHERE principal=?1 AND source=?3
                 AND state NOT IN (0,3,4,5,6,16,17,18,19))
             OR EXISTS(SELECT 1 FROM message_negative_v1 WHERE principal=?1 AND deployment=?2)
             OR EXISTS(SELECT 1 FROM message_repairs_v1 WHERE principal=?1 AND deployment=?2)
             OR EXISTS(SELECT 1 FROM message_retry_v1 WHERE principal=?1 AND deployment=?2)
             OR EXISTS(SELECT 1 FROM engagement_refresh_v1 WHERE principal=?1 AND deployment=?2)
             OR EXISTS(SELECT 1 FROM engagement_dispatch_v1 WHERE principal=?1 AND deployment=?2)
             OR EXISTS(SELECT 1 FROM unread_work WHERE principal=?1 AND deployment=?2)
             OR EXISTS(SELECT 1 FROM channel_reads_v1 WHERE principal=?1 AND deployment=?2)
             OR EXISTS(SELECT 1 FROM channel_scans_v1 WHERE principal=?1 AND deployment=?2)",
        params![principal, recipient, source],
        |r| r.get(0),
    )? {
        return Err(StorageError::CacheScopeChanged);
    }
    Ok(())
}

impl Storage {
    pub fn help_wakes(&self) -> tokio::sync::watch::Receiver<()> {
        self.signals.help.subscribe()
    }

    /// Last committed display policy, never permission or an effective room limit.
    pub fn local_boost_allowance(
        &self,
        principal: &str,
        deployment: &str,
    ) -> Result<Option<u32>, StorageError> {
        check_principal(principal)?;
        let value = self
            .lock()?
            .query_row(
                "SELECT extra FROM boost_policy_v1 WHERE principal=? AND deployment=?",
                (principal, deployment),
                |r| r.get::<_, u32>(0),
            )
            .optional()?;
        if value.is_some_and(|n| !(1..=5).contains(&n)) {
            return Err(StorageError::Corrupt("invalid boost allowance".into()));
        }
        Ok(value)
    }

    pub fn config_slot(
        &self,
        principal: &str,
        deployment: &str,
    ) -> Result<ConfigSlot, StorageError> {
        self.config_read(principal, deployment, None)
    }

    /// Capture the trust-scoped validator and optional installation repair together.
    pub fn config_read(
        &self,
        principal: &str,
        deployment: &str,
        installation: Option<&str>,
    ) -> Result<ConfigSlot, StorageError> {
        self.read_config_slot(principal, deployment, installation, None, true)
    }

    pub fn help_read(
        &self,
        principal: &str,
        deployment: &str,
        installation: Option<&str>,
        locale: Option<(&str, &str, &str)>,
    ) -> Result<ConfigSlot, StorageError> {
        self.read_config_slot(
            principal,
            deployment,
            installation,
            locale,
            locale.is_some(),
        )
    }

    fn read_config_slot(
        &self,
        principal: &str,
        deployment: &str,
        installation: Option<&str>,
        locale: Option<(&str, &str, &str)>,
        bodies: bool,
    ) -> Result<ConfigSlot, StorageError> {
        check_principal(principal)?;
        let mut conn = self.lock()?;
        let tx = conn.transaction()?;
        let incarnation = Self::cache_incarnation(&tx, principal)?;
        let database = Self::search_snapshot(&tx, principal)?.database_id;
        let recipient = match installation {
            Some(key) => Some((key.to_owned(), pending(&tx, principal, key)?)),
            None => None,
        };
        let row = tx.query_row(
            "SELECT revision,CASE WHEN ?3 THEN service ELSE x'' END,CASE WHEN ?3 THEN app_response ELSE x'' END
             FROM cloud_config_v1 WHERE principal=?1 AND deployment=?2",
            (principal, deployment, bodies),
            |r| Ok(ConfigRow { revision: r.get(0)?, service: r.get(1)?, app_response: r.get(2)? }),
        ).optional()?;
        let help_revision = tx
            .query_row(
                "SELECT revision FROM help_clock_v1 WHERE principal=? AND deployment=?",
                (principal, deployment),
                |r| r.get(0),
            )
            .optional()?
            .unwrap_or(0);
        let reference = if let Some((platform, language, lists)) = locale {
            tx.query_row(
                "SELECT h.release,h.support,h.invitation,l.countries,l.zones,h.terms FROM help_reference_v1 h
                LEFT JOIN help_reference_v1 l ON l.principal=h.principal AND l.deployment=h.deployment
                  AND l.platform=h.platform AND l.language=?5
                WHERE h.principal=?1 AND h.deployment=?2 AND h.platform=?3 AND h.language=?4",
                (principal, deployment, platform, language, lists),
                |r| {
                    Ok(HelpReference {
                        release: r.get(0)?,
                        support: r.get(1)?,
                        invitation: r.get(2)?,
                        countries: r.get(3)?,
                        zones: r.get(4)?,
                        terms: r.get(5)?,
                    })
                },
            )
            .optional()?
        } else {
            None
        };
        tx.commit()?;
        Ok(ConfigSlot {
            help_revision,
            reference,
            principal: principal.into(),
            deployment: deployment.into(),
            database,
            recipient,
            incarnation,
            row,
        })
    }

    pub fn commit_config(&self, slot: ConfigSlot, row: ConfigRow) -> Result<(), StorageError> {
        self.commit_config_fenced(slot, row, || true).map(drop)
    }

    /// Check volatile ownership after the writer wait, before making either body visible.
    pub fn commit_config_fenced(
        &self,
        mut slot: ConfigSlot,
        row: ConfigRow,
        authorized: impl FnOnce() -> bool,
    ) -> Result<ConfigProof, StorageError> {
        let mut conn = self.lock()?;
        let tx = conn.transaction_with_behavior(TransactionBehavior::Immediate)?;
        let current = tx
            .query_row(
                "SELECT revision FROM cloud_config_v1 WHERE principal=?1 AND deployment=?2",
                (&slot.principal, &slot.deployment),
                |r| r.get::<_, i64>(0),
            )
            .optional()?;
        if Self::cache_incarnation(&tx, &slot.principal)? != slot.incarnation
            || Self::search_snapshot(&tx, &slot.principal)?.database_id != slot.database
            || current != slot.row.take().map(|r| r.revision)
            || current == Some(row.revision)
            || row.service.is_empty()
            || row.app_response.is_empty()
        {
            return Err(StorageError::CacheScopeChanged);
        }
        if let Some((key, before)) = &slot.recipient {
            if pending(&tx, &slot.principal, key)? != *before {
                return Err(StorageError::CacheScopeChanged);
            }
        }
        tx.execute(
            "INSERT OR REPLACE INTO cloud_config_v1(principal,deployment,revision,service,app_response) VALUES(?1,?2,?3,?4,?5)",
            params![slot.principal, slot.deployment, row.revision, row.service, row.app_response],
        )?;
        if !authorized() {
            return Err(StorageError::CacheScopeChanged);
        }
        tx.commit()?;
        self.signals.help.send_replace(());
        Ok(ConfigProof {
            slot,
            revision: row.revision,
        })
    }

    pub fn forget_config(&self, principal: &str, deployment: &str) -> Result<(), StorageError> {
        let mut conn = self.lock()?;
        let tx = conn.transaction_with_behavior(TransactionBehavior::Immediate)?;
        tx.execute(
            "DELETE FROM cloud_config_v1 WHERE principal=?1 AND deployment=?2",
            (principal, deployment),
        )?;
        tx.execute(
            "DELETE FROM help_reference_v1 WHERE principal=? AND deployment=?",
            (principal, deployment),
        )?;
        tx.execute(
            "UPDATE help_clock_v1 SET revision=revision+1 WHERE principal=? AND deployment=?",
            (principal, deployment),
        )?;
        // Boost reads can predate the first configuration or still be in flight.
        if crate::valid_account_scope_key(deployment)
            && crate::check_account_principal(principal).is_ok()
        {
            Self::withdraw_inventory(&tx, principal, deployment, 0, 0)?;
            Self::withdraw_all_status(&tx, principal, deployment)?;
        }
        tx.commit()?;
        self.signals.help.send_replace(());
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::{
        cloud::Pass,
        updates::{Applied, Demand, Transition},
    };

    #[test]
    fn help_clock_and_locales_rollback_together_and_retire_with_the_principal() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("help");
        let open = || Storage::open(path.to_str().unwrap()).unwrap();
        let db = open();
        let p = "user:42";
        let pair = |revision, ok| {
            db.commit_config_fenced(
                db.config_slot(p, "trust").unwrap(),
                ConfigRow {
                    revision,
                    service: vec![16, 60],
                    app_response: vec![18, 0],
                },
                || ok,
            )
        };
        let proof = pair(1, true).unwrap();
        let row = || HelpReference {
            terms: Some(vec![]),
            countries: Some(vec![1]),
            ..Default::default()
        };
        proof.commit_help(&db, "ios", "en", row(), || true).unwrap();
        let read = |lang| {
            open()
                .help_read(p, "trust", None, Some(("ios", "en", lang)))
                .unwrap()
        };
        let first = read("en");
        assert_eq!(first.reference.unwrap().terms, Some(vec![]));
        assert!(proof
            .commit_help(&db, "ios", "zh", row(), || false)
            .is_err());
        assert!(pair(2, false).is_err());
        let second = read("zh");
        assert_eq!(first.help_revision, second.help_revision);
        assert_eq!(second.row.unwrap().revision, 1);
        assert!(second.reference.unwrap().countries.is_none());
        assert_eq!(read("en").reference.unwrap().countries, Some(vec![1]));
        assert!(db
            .help_read(p, "other", None, Some(("ios", "en", "en")))
            .unwrap()
            .reference
            .is_none());
        assert!(db
            .help_read(p, "trust", None, Some(("macos", "en", "en")))
            .unwrap()
            .reference
            .is_none());
        db.clear_principal(p).unwrap();
        assert!(proof.commit_help(&db, "ios", "en", row(), || true).is_err());
        assert!(read("en").reference.is_none());
    }

    #[test]
    fn boost_policy_follows_the_committed_pair_without_advancing_on_rollback() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("policy");
        let open = || Storage::open(path.to_str().unwrap()).unwrap();
        let db = open();
        let other = open();
        let p = "user:42";
        let pair = |revision| {
            db.commit_config_fenced(
                db.config_slot(p, "trust").unwrap(),
                ConfigRow {
                    revision,
                    service: vec![16, 60],
                    app_response: vec![18, 0],
                },
                || true,
            )
            .unwrap()
        };
        let read = || other.local_boost_allowance(p, "trust").unwrap();
        let revision = || other.chat_revision(p, 0, None).unwrap().unwrap();
        let first = pair(1);
        let dialog = other.capture_dialog_scope(p).unwrap();
        let before = revision();
        assert!(first.commit_boost_policy(&db, 0, || true).is_err());
        assert!(first.commit_boost_policy(&db, 6, || true).is_err());
        assert!(first.commit_boost_policy(&db, 2, || false).is_err());
        assert_eq!((read(), revision()), (None, before));
        first.commit_boost_policy(&db, 2, || true).unwrap();
        assert_eq!((read(), revision()), (Some(2), before + 1));
        assert_eq!(other.capture_dialog_scope(p).unwrap(), dialog);
        assert_eq!(open().local_boost_allowance(p, "trust").unwrap(), Some(2));
        assert_eq!(
            other.local_boost_allowance("user:43", "trust").unwrap(),
            None
        );
        assert_eq!(other.local_boost_allowance(p, "other").unwrap(), None);
        let next = pair(2);
        assert_eq!((read(), revision()), (None, before + 2));
        assert_eq!(other.capture_dialog_scope(p).unwrap(), dialog);
        assert!(first.commit_boost_policy(&db, 1, || true).is_err());
        next.commit_boost_policy(&db, 5, || true).unwrap();
        db.forget_config(p, "trust").unwrap();
        assert_eq!(read(), None);
        let last = pair(3);
        last.commit_boost_policy(&db, 3, || true).unwrap();
        db.clear_principal(p).unwrap();
        assert_eq!(read(), None);
        assert!(last.commit_boost_policy(&db, 2, || true).is_err());
    }

    #[test]
    fn only_a_committed_pair_for_the_same_pending_installation_can_release_a_scan() {
        let db = Storage::open_in_memory().unwrap();
        let user = "user:42";
        let pass = Pass {
            principal: user.into(),
            incarnation: 0,
            id: 1,
        };
        pass.begin(&db).unwrap();
        let position = |key| pass.position(&db, key).unwrap();
        let slot = |key| db.config_read(user, "trust", Some(key)).unwrap();
        let row = |revision| ConfigRow {
            revision,
            service: vec![16, 60],
            app_response: vec![18, 0],
        };
        let before = slot("a");
        for key in ["a", "b"] {
            position(key)
                .rebuild_config(true)
                .commit(&db, Transition::Cut(b"cut"), || true)
                .unwrap();
        }
        pass.discover_dialogs(&db, "trust", &[], true, false, 0)
            .unwrap();
        assert!(db.commit_config(before, row(1)).is_err());
        assert!(db
            .commit_config_fenced(slot("a"), row(2), || false)
            .is_err());
        assert!(slot("a").row.is_none());
        let proof = db.commit_config_fenced(slot("a"), row(3), || true).unwrap();
        assert!(proof.covers(&slot("a")));
        assert!(!proof.covers(&slot("b")));
        let scan = || Transition::ConfigScanned {
            proof: &proof,
            session: None,
        };
        assert!(position("a")
            .commit(&db, Transition::Scanned, || true)
            .is_err());
        assert!(position("b").commit(&db, scan(), || true).is_err());
        assert!(position("a").commit(&db, scan(), || false).is_err());
        assert!(position("a").demand().config);
        position("a").commit(&db, scan(), || true).unwrap();
        assert!(proof.covers(&slot("a")));
        let applied = Applied {
            demand: Demand {
                config: true,
                actions: true,
                ..Default::default()
            },
            ..Default::default()
        };
        let page = |next| Transition::Page {
            next,
            partial: false,
            applied: &applied,
        };
        position("a").commit(&db, page(b"next"), || true).unwrap();
        assert!(!proof.covers(&slot("a")));
        let held = slot("a");
        position("a").commit(&db, page(b"later"), || true).unwrap();
        assert!(db.commit_config(held, row(4)).is_err());
        assert!(position("a").commit(&db, scan(), || true).is_err());
        let proof = db.commit_config_fenced(slot("a"), row(5), || true).unwrap();
        let scan = || Transition::ConfigScanned {
            proof: &proof,
            session: None,
        };
        db.commit_config(slot("a"), row(6)).unwrap();
        assert!(position("a").commit(&db, scan(), || true).is_err());
        let proof = db.commit_config_fenced(slot("a"), row(7), || true).unwrap();
        let scan = || Transition::ConfigScanned {
            proof: &proof,
            session: None,
        };
        db.lock()
            .unwrap()
            .execute(
                "INSERT INTO outgoing_jobs(principal,source,job_id,target_key,method,payload,state)
                 VALUES(?,'trust','job','target:user:1','pending',X'01',14)",
                [user],
            )
            .unwrap();
        assert!(position("a").commit(&db, scan(), || true).is_err());
        assert!(position("a").demand().actions && position("a").demand().config);
    }

    #[test]
    fn different_deployments_do_not_share_validators_and_logout_retires_inflight_writes() {
        let db = Storage::open_in_memory().unwrap();
        let slot = |deployment| db.config_slot("user:1", deployment).unwrap();
        let row = || ConfigRow {
            revision: 1,
            app_response: vec![1],
            service: vec![2],
        };
        let before = slot("a");
        db.commit_config(slot("a"), row()).unwrap();
        assert!(matches!(
            db.commit_config(before, row()),
            Err(StorageError::CacheScopeChanged)
        ));
        assert!(slot("b").row.is_none());
        let before_logout = slot("b");
        db.clear_principal("user:1").unwrap();
        assert!(slot("a").row.is_none());
        assert!(matches!(
            db.commit_config(before_logout, row()),
            Err(StorageError::CacheScopeChanged)
        ));
    }
}
