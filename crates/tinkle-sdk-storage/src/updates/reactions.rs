//! Private, ordered identities. Neither table participates in file or entity membership.
use super::*;
use std::collections::HashSet;

// The collection row distinguishes an authoritative empty result from no read.
// A foreground read need not have a recipient checkpoint.
pub(super) const SCHEMA: &str = "
CREATE TABLE IF NOT EXISTS recipient_recent_reactions_v1(
    principal TEXT NOT NULL, deployment TEXT NOT NULL, revision INTEGER NOT NULL CHECK(revision>0),
    PRIMARY KEY(principal,deployment));
CREATE TABLE IF NOT EXISTS recipient_reaction_items_v1(
    principal TEXT NOT NULL, deployment TEXT NOT NULL, ordinal INTEGER NOT NULL CHECK(ordinal BETWEEN 0 AND 31),
    emoticon TEXT NOT NULL CHECK(length(CAST(emoticon AS BLOB)) BETWEEN 1 AND 64),
    custom_emoji_id INTEGER, asset_version BLOB,
    CHECK((custom_emoji_id IS NULL AND asset_version IS NULL) OR
          (custom_emoji_id IS NOT NULL AND custom_emoji_id>0 AND typeof(asset_version)='blob' AND length(asset_version)=8)),
    PRIMARY KEY(principal,deployment,ordinal),
    FOREIGN KEY(principal,deployment) REFERENCES recipient_recent_reactions_v1 ON DELETE CASCADE);";

/// One reaction identity, never an asset read capability.
#[derive(PartialEq, Eq)]
pub enum RecentReaction {
    /// Exact plain text, without normalization.
    Plain { emoticon: String },
    /// The fallback belongs to this exact version, not the current catalog head.
    Custom {
        custom_emoji_id: i64,
        asset_version: u64,
        emoticon: String,
    },
}

/// A complete, validated replacement in most-recent-first order.
pub struct RecentReactions(Vec<RecentReaction>);

impl RecentReactions {
    /// A different fallback does not make a repeated custom version a new identity.
    pub fn new(items: Vec<RecentReaction>) -> Result<Self, StorageError> {
        let mut plain = HashSet::new();
        let mut custom = HashSet::new();
        if items.len() > 32
            || !items.iter().all(|item| {
                let text = match item {
                    RecentReaction::Plain { emoticon } if plain.insert(emoticon) => emoticon,
                    RecentReaction::Custom {
                        custom_emoji_id,
                        asset_version,
                        emoticon,
                    } if *custom_emoji_id > 0
                        && *asset_version > 0
                        && custom.insert((custom_emoji_id, asset_version)) =>
                    {
                        emoticon
                    }
                    _ => return false,
                };
                (1..=64).contains(&text.len())
            })
        {
            return Err(StorageError::InvalidInput(
                "invalid recent reactions".into(),
            ));
        }
        Ok(Self(items))
    }

    /// Take the validated reactions in source order.
    pub fn into_items(self) -> Vec<RecentReaction> {
        self.0
    }

    pub(super) fn replace(&self, tx: &Transaction<'_>, pos: &Position) -> Result<(), StorageError> {
        self.write(tx, &pos.pass.principal, &pos.deployment)
    }

    pub(super) fn write(
        &self,
        tx: &Transaction<'_>,
        p: &str,
        deployment: &str,
    ) -> Result<(), StorageError> {
        check_owner(p, deployment)?;
        let revision = tx.query_row(
            "SELECT revision FROM recipient_recent_reactions_v1 WHERE principal=? AND deployment=?",
            (p, deployment), |r| r.get::<_, i64>(0),
        ).optional()?.unwrap_or_default()
            .checked_add(1)
            .ok_or(StorageError::CacheScopeChanged)?;
        tx.execute(
            "DELETE FROM recipient_recent_reactions_v1 WHERE principal=? AND deployment=?",
            (p, deployment),
        )?;
        if tx.execute(
            "INSERT INTO recipient_recent_reactions_v1 VALUES(?,?,?)",
            params![p, deployment, revision],
        )? != 1
        {
            return Err(StorageError::CacheScopeChanged);
        }
        let mut insert =
            tx.prepare("INSERT INTO recipient_reaction_items_v1 VALUES(?,?,?,?,?,?)")?;
        for (ordinal, item) in (0i64..).zip(&self.0) {
            // SQLite INTEGER is signed. Store the full unsigned version as eight bytes.
            let (text, id, version) = match item {
                RecentReaction::Plain { emoticon } => (emoticon, None, None),
                RecentReaction::Custom {
                    emoticon,
                    custom_emoji_id,
                    asset_version,
                } => (
                    emoticon,
                    Some(custom_emoji_id),
                    Some(asset_version.to_be_bytes()),
                ),
            };
            if insert.execute(params![p, deployment, ordinal, text, id, version])? != 1 {
                return Err(StorageError::CacheScopeChanged);
            }
        }
        Ok(())
    }
}

fn check_owner(principal: &str, deployment: &str) -> Result<(), StorageError> {
    check_principal(principal)?;
    if !principal.starts_with("user:") || deployment.is_empty() {
        return Err(StorageError::CacheScopeChanged);
    }
    Ok(())
}

pub(super) fn clear(tx: &Transaction<'_>, pos: &Position) -> Result<(), StorageError> {
    tx.execute(
        "DELETE FROM recipient_recent_reactions_v1 WHERE principal=? AND deployment=?",
        params![pos.pass.principal, pos.deployment],
    )?;
    Ok(())
}

#[test]
fn first_cut_withdraws_only_its_collection_and_fences_pre_cut_writers() {
    let db = Storage::open_in_memory().unwrap();
    let owner = "user:42";
    let pass = Pass {
        principal: owner.into(),
        incarnation: db.principal_cache_incarnation(owner).unwrap(),
        id: 1,
    };
    pass.begin(&db).unwrap();
    let choices = RecentReactions::new(vec![RecentReaction::Plain {
        emoticon: "⭐".into(),
    }])
    .unwrap();
    let queue = |deployment: &str| {
        db.capture_dialog_scope(owner)
            .unwrap()
            .queue_engagement(&db, deployment, true, &[])
            .unwrap();
        db.next_engagement_refresh(owner, deployment, 0)
            .unwrap()
            .unwrap()
            .serial
    };
    for deployment in ["original", "other"] {
        let proof = db.reaction_scope(owner, deployment).unwrap();
        db.commit_recent_reactions(
            owner,
            deployment,
            queue(deployment),
            &proof,
            &choices,
            || true,
        )
        .unwrap();
    }
    let held = db.reaction_scope(owner, "original").unwrap();
    let serial = queue("original");
    let pos = pass.position(&db, "original").unwrap();
    assert!(pos.commit(&db, Transition::Cut(b"cut"), || false).is_err());
    assert!(db.reaction_scope(owner, "original").unwrap() == held);
    assert!(db
        .local_recent_reactions(owner, "original")
        .unwrap()
        .is_some());
    pos.commit(&db, Transition::Cut(b"cut"), || true).unwrap();
    assert!(db.reaction_scope(owner, "original").unwrap() != held);
    assert!(db
        .commit_recent_reactions(owner, "original", serial, &held, &choices, || true)
        .is_err());
    assert!(db
        .local_recent_reactions(owner, "original")
        .unwrap()
        .is_none());
    assert!(db.local_recent_reactions(owner, "other").unwrap().is_some());
}

/// Fence a live read against reset, wipe and a concurrent collection replacement.
#[derive(PartialEq, Eq)]
pub struct ReactionScope {
    principal: String,
    deployment: String,
    database: String,
    incarnation: u64,
    generation: u64,
    revision: Option<i64>,
}

impl Storage {
    /// Capture without installing a checkpoint or starting a recipient pass.
    pub fn reaction_scope(
        &self,
        principal: &str,
        deployment: &str,
    ) -> Result<ReactionScope, StorageError> {
        check_owner(principal, deployment)?;
        let mut conn = self.lock()?;
        let tx = conn.transaction()?;
        Self::reaction_scope_tx(&tx, principal, deployment)
    }

    pub(super) fn reaction_scope_tx(
        tx: &Transaction<'_>,
        principal: &str,
        deployment: &str,
    ) -> Result<ReactionScope, StorageError> {
        Ok(ReactionScope {
            principal: principal.into(),
            deployment: deployment.into(),
            database: Self::search_snapshot(tx, principal)?.database_id,
            incarnation: Self::cache_incarnation(tx, principal)?,
            generation: Self::generation_floor(tx, principal)?,
            revision: tx.query_row(
                "SELECT revision FROM recipient_recent_reactions_v1 WHERE principal=? AND deployment=?",
                params![principal, deployment], |r| r.get(0),
            ).optional()?,
        })
    }
}
