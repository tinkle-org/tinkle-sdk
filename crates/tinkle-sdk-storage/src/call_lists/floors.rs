//! One direct-call clock shared by recipient GetCall and ListActiveCalls.
//! History can prove an end but cannot manufacture a revision or binding.
use super::*;
use crate::updates::calls::{Resource, Scope};

type Owner<'a> = (&'a str, &'a str);

/// Existing list rows have no authenticated revision. Keep their history and
/// confirmed removals, but require a fresh active read after this upgrade.
pub(super) fn upgrade(tx: &Transaction<'_>) -> Result<(), StorageError> {
    if tx.table_exists(None, "recipient_calls_v1")? {
        tx.execute_batch(
            "INSERT INTO call_direct_floors_v1
             SELECT principal,deployment,parent,revision,binding,digest,phase,terminal
             FROM recipient_calls_v1 WHERE family=1 AND kind=1;",
        )?;
    }
    tx.execute_batch(
        "INSERT INTO call_direct_floors_v1(principal,deployment,id,ended)
         SELECT principal,deployment,id,1 FROM call_history_v1 WHERE grouped=0
         UNION SELECT principal,deployment,id,1 FROM call_removed_v1 WHERE grouped=0
         ON CONFLICT DO UPDATE SET ended=1;
         UPDATE call_lists_v1 SET active_count=NULL,session=NULL,
             active_epoch=active_epoch+1,version=version+1 WHERE active_count IS NOT NULL;",
    )?;
    if tx.table_exists(None, "recipient_calls_v1")? {
        tx.execute_batch(
            "UPDATE recipient_calls_v1 AS r SET value=NULL WHERE family=1 AND terminal=0
             AND EXISTS(SELECT 1 FROM call_direct_floors_v1 f WHERE f.principal=r.principal
             AND f.deployment=r.deployment AND f.id=r.parent AND f.ended=1);",
        )?;
    }
    Ok(())
}

/// Return whether this is a new observation, not an identical duplicate.
fn advance(tx: &Transaction<'_>, (p, d): Owner<'_>, f: &Fact) -> Result<bool, StorageError> {
    let Scope::Direct(id @ 1..) = f.scope else {
        return Err(CacheScopeChanged);
    };
    if !matches!(f.resource, Resource::Snapshot)
        || f.revision == 0
        || f.roster_floor != 0
        || f.terminal != (f.value == 4)
        || !matches!((f.value, f.expires_ms), (1 | 2, Some(1..)) | (3 | 4, None))
    {
        return Err(CacheScopeChanged);
    }
    let prior = tx
        .query_row(
            "SELECT ended,revision,binding,digest,phase FROM call_direct_floors_v1
             WHERE principal=? AND deployment=? AND id=?",
            (p, d, id),
            |r| {
                Ok((
                    r.get::<_, bool>(0)?,
                    r.get::<_, Option<[u8; 8]>>(1)?,
                    r.get::<_, Option<[u8; 32]>>(2)?,
                    r.get::<_, Option<[u8; 32]>>(3)?,
                    r.get::<_, Option<u32>>(4)?,
                ))
            },
        )
        .optional()?;
    if let Some((ended, revision, binding, digest, phase)) = prior {
        if ended && !f.terminal {
            return Err(CacheScopeChanged);
        }
        if let Some(bytes) = revision {
            let revision = u64::from_be_bytes(bytes);
            let phase = phase.ok_or(CacheScopeChanged)?;
            if binding != Some(f.binding) || revision > f.revision || phase > f.value {
                return Err(CacheScopeChanged);
            }
            if revision == f.revision {
                if phase != f.value || digest != Some(f.digest) {
                    return Err(CacheScopeChanged);
                }
                return Ok(false);
            }
            if phase == 4 {
                return Err(CacheScopeChanged);
            }
        }
    }
    tx.execute(
        "INSERT INTO call_direct_floors_v1 VALUES(?,?,?,?,?,?,?,?)
         ON CONFLICT DO UPDATE SET revision=excluded.revision,binding=excluded.binding,
         digest=excluded.digest,phase=excluded.phase,ended=excluded.ended",
        params![
            p,
            d,
            id,
            f.revision.to_be_bytes(),
            f.binding,
            f.digest,
            f.value,
            f.terminal
        ],
    )?;
    Ok(true)
}

/// An active sweep can land between recipient withdrawal and readback. Never
/// leave its older row visible when the recipient transaction wins.
pub(crate) fn observe_recipient(
    tx: &Transaction<'_>,
    owner: Owner<'_>,
    fact: &Fact,
) -> Result<(), StorageError> {
    let Scope::Direct(id) = fact.scope else {
        return Err(CacheScopeChanged);
    };
    if advance(tx, owner, fact)? {
        retire_row(tx, owner, id)?;
    }
    Ok(())
}

fn retire_row(tx: &Transaction<'_>, (p, d): Owner<'_>, id: i64) -> Result<(), StorageError> {
    if tx.execute(
        "DELETE FROM call_active_v1 WHERE principal=? AND deployment=? AND id=?",
        (p, d, id),
    )? != 0
    {
        tx.execute(
            "UPDATE call_lists_v1 SET active_count=nullif(active_count-1,0),
             session=CASE WHEN active_count>1 THEN session END,
             active_epoch=active_epoch+1,version=version+1 WHERE principal=? AND deployment=?",
            (p, d),
        )?;
    }
    Ok(())
}

fn retire_recipient(tx: &Transaction<'_>, (p, d): Owner<'_>, id: i64) -> Result<(), StorageError> {
    tx.execute(
        "UPDATE recipient_calls_v1 SET value=NULL WHERE principal=? AND deployment=?
         AND family=1 AND parent=? AND terminal=0 AND value IS NOT NULL",
        (p, d, id),
    )?;
    Ok(())
}

pub(super) fn observe_list(
    tx: &Transaction<'_>,
    owner: Owner<'_>,
    rows: &[LocalActiveCall],
    facts: &[Fact],
) -> Result<(), StorageError> {
    if rows.len() > 100 || rows.len() != facts.len() {
        return Err(CacheScopeChanged);
    }
    let recipient = tx.table_exists(None, "recipient_calls_v1")?;
    for (row, f) in rows.iter().zip(facts) {
        if f.scope != Scope::Direct(row.id)
            || f.expires_ms != row.expires_at_millis
            || !matches!(
                (row.state.as_str(), f.value),
                ("ringing", 1) | ("connecting", 2) | ("active", 3)
            )
        {
            return Err(CacheScopeChanged);
        }
        if advance(tx, owner, f)? && recipient {
            retire_recipient(tx, owner, row.id)?;
        }
    }
    Ok(())
}

pub(crate) fn ended(
    tx: &Transaction<'_>,
    owner @ (p, d): Owner<'_>,
    ids: impl Iterator<Item = i64>,
) -> Result<(), StorageError> {
    let recipient = tx.table_exists(None, "recipient_calls_v1")?;
    let mut end = tx.prepare(
        "INSERT INTO call_direct_floors_v1(principal,deployment,id,ended) VALUES(?,?,?,1)
         ON CONFLICT DO UPDATE SET ended=1 WHERE ended=0",
    )?;
    for id in ids {
        if end.execute((p, d, id))? != 0 {
            retire_row(tx, owner, id)?;
            if recipient {
                retire_recipient(tx, owner, id)?;
            }
        }
    }
    Ok(())
}
