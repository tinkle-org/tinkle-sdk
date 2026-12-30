//! Durable bot arrivals and explicit reply intents. Incoming bodies are never cached here.

use super::Inbox;
use crate::{Storage, StorageError};
use rusqlite::TransactionBehavior::Immediate;
use rusqlite::{params, OptionalExtension, Transaction};
use tinkle_sdk_schema::proto::Message;

// Backpressure stops checkpoint application; even at capacity duplicates can merge.
const MAX_PENDING: i64 = 1024;
const MAX_REPLY_BYTES: usize = 65_536;

pub(super) const SCHEMA: &str = "
CREATE TABLE IF NOT EXISTS bot_inbox_v1(
    arrival INTEGER PRIMARY KEY,
    principal TEXT NOT NULL, deployment TEXT NOT NULL,
    peer INTEGER NOT NULL CHECK(peer > 0),
    message_id INTEGER NOT NULL CHECK(message_id > 0),
    accept_seq INTEGER NOT NULL CHECK(accept_seq > 0),
    body_revision INTEGER CHECK(body_revision > 0),
    finished INTEGER NOT NULL DEFAULT 0 CHECK(finished IN (0,1,2)),
    reply_key INTEGER CHECK(reply_key != 0),
    reply_text TEXT,
    CHECK((reply_text IS NOT NULL) = (finished = 0 AND reply_key IS NOT NULL)),
    CHECK(finished != 2 OR reply_key IS NOT NULL),
    UNIQUE(principal,deployment,peer,message_id),
    UNIQUE(principal,deployment,reply_key)
);
CREATE INDEX IF NOT EXISTS bot_inbox_pending_v1
    ON bot_inbox_v1(principal,deployment,arrival) WHERE finished = 0;";

/// Oldest unfinished arrival. Recheck current disclosure before processing.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Work {
    pub peer: i64,
    pub message_id: i64,
    pub accept_seq: i64,
    pub body_revision: Option<i64>,
    /// Snapshot only; the journal decides whether a transition is allowed.
    pub reply_pending: bool,
}

/// Original send input for this work's peer. Reading it does not dispatch a send.
pub struct Reply {
    pub text: String,
    pub key: i64,
}

/// Apply a validated recovery entry inside its predecessor-checked transaction.
pub(super) fn enqueue(
    tx: &Transaction<'_>,
    inbox: &Inbox,
    m: &Message,
) -> Result<(), StorageError> {
    inbox.check_bot(tx)?;
    let identity = params![inbox.principal, inbox.deployment, m.from_id, m.message_id];
    let existing: Option<i64> = tx
        .query_row(
            "SELECT accept_seq FROM bot_inbox_v1
             WHERE principal=?1 AND deployment=?2 AND peer=?3 AND message_id=?4",
            identity,
            |r| r.get(0),
        )
        .optional()?;
    let values = params![
        inbox.principal,
        inbox.deployment,
        m.from_id,
        m.message_id,
        m.accept_seq,
        m.body_revision
    ];
    if let Some(seq) = existing {
        if Some(seq) != m.accept_seq {
            return Err(StorageError::IntentConflict);
        }
        tx.execute(
            "UPDATE bot_inbox_v1 SET body_revision=?6
             WHERE principal=?1 AND deployment=?2 AND peer=?3 AND message_id=?4
             AND accept_seq=?5 AND ?6 > coalesce(body_revision,0)",
            values,
        )?;
        return Ok(());
    }
    let pending: i64 = tx.query_row(
        "SELECT count(*) FROM bot_inbox_v1 WHERE principal=?1 AND deployment=?2 AND finished=0",
        (&inbox.principal, &inbox.deployment),
        |r| r.get(0),
    )?;
    if pending >= MAX_PENDING {
        return Err(StorageError::Unavailable("bot inbox full".into()));
    }
    tx.execute(
        "INSERT INTO bot_inbox_v1(principal,deployment,peer,message_id,accept_seq,body_revision)
         VALUES(?1,?2,?3,?4,?5,?6)",
        values,
    )?;
    Ok(())
}

impl Inbox {
    /// Exclude replacement claims through commit, even for a read-only operation.
    fn with_bot_head<T>(
        &self,
        db: &Storage,
        operation: impl FnOnce(&Transaction<'_>, Option<(i64, Work)>) -> Result<T, StorageError>,
    ) -> Result<T, StorageError> {
        let mut conn = db.lock()?;
        let tx = conn.transaction_with_behavior(Immediate)?;
        self.check_bot(&tx)?;
        let head = tx
            .query_row(
                "SELECT arrival,peer,message_id,accept_seq,body_revision,reply_key IS NOT NULL
                 FROM bot_inbox_v1 WHERE principal=?1 AND deployment=?2 AND finished=0
                 ORDER BY arrival LIMIT 1",
                (&self.principal, &self.deployment),
                |r| {
                    Ok((
                        r.get(0)?,
                        Work {
                            peer: r.get(1)?,
                            message_id: r.get(2)?,
                            accept_seq: r.get(3)?,
                            body_revision: r.get(4)?,
                            reply_pending: r.get(5)?,
                        },
                    ))
                },
            )
            .optional()?;
        let result = operation(&tx, head)?;
        if !self.active() {
            return Err(StorageError::CacheScopeChanged);
        }
        tx.commit()?;
        Ok(result)
    }

    /// Peek without claiming, dispatching or settling anything.
    pub fn next_work(&self, db: &Storage) -> Result<Option<Work>, StorageError> {
        self.with_bot_head(db, |_, head| Ok(head.map(|(_, work)| work)))
    }

    /// Persist one immutable intent before sending. Even an identical second prepare fails.
    pub fn prepare_reply(
        &self,
        db: &Storage,
        work: &Work,
        text: &str,
        key: i64,
    ) -> Result<(), StorageError> {
        if key == 0 || text.len() > MAX_REPLY_BYTES || text.trim().is_empty() {
            return Err(StorageError::InvalidInput("invalid bot reply".into()));
        }
        self.with_bot_head(db, |tx, head| {
            let id = work.arrival(head, false)?;
            let changed = tx.execute(
                "UPDATE bot_inbox_v1 SET reply_key=?2,reply_text=?3 WHERE arrival=?1
                 AND NOT EXISTS (SELECT 1 FROM bot_inbox_v1
                                 WHERE principal=?4 AND deployment=?5 AND reply_key=?2)",
                (id, key, text, &self.principal, &self.deployment),
            )?;
            if changed != 1 {
                return Err(StorageError::IntentConflict);
            }
            Ok(())
        })
    }

    /// Recover the exact input for an explicit decision about an uncertain send.
    /// The worker fence covers this read, not a subsequent network dispatch.
    pub fn pending_reply(&self, db: &Storage, work: &Work) -> Result<Reply, StorageError> {
        self.with_bot_head(db, |tx, head| {
            let id = work.arrival(head, true)?;
            Ok(tx.query_row(
                "SELECT reply_text,reply_key FROM bot_inbox_v1 WHERE arrival=?1",
                [id],
                |r| {
                    Ok(Reply {
                        text: r.get(0)?,
                        key: r.get(1)?,
                    })
                },
            )?)
        })
    }

    /// Complete work without a reply. Never abandons an uncertain send.
    pub fn finish_work(&self, db: &Storage, work: &Work) -> Result<(), StorageError> {
        self.settle_work(db, work, None)
    }

    /// After a correlated outcome, forget the text but retain the key and arrival identity.
    pub fn confirm_reply(&self, db: &Storage, work: &Work, key: i64) -> Result<(), StorageError> {
        self.settle_work(db, work, Some(key))
    }

    /// End retries without claiming success or releasing the original send key.
    pub fn dismiss_unconfirmed_reply(&self, db: &Storage, work: &Work) -> Result<(), StorageError> {
        self.with_bot_head(db, |tx, head| {
            let id = work.arrival(head, true)?;
            if !work.reply_pending
                || tx.execute(
                    "UPDATE bot_inbox_v1 SET finished=2,reply_text=NULL
                 WHERE arrival=? AND finished=0 AND reply_key IS NOT NULL",
                    [id],
                )? != 1
            {
                return Err(StorageError::IntentConflict);
            }
            Ok(())
        })
    }

    fn settle_work(&self, db: &Storage, work: &Work, key: Option<i64>) -> Result<(), StorageError> {
        self.with_bot_head(db, |tx, head| {
            let id = work.arrival(head, key.is_some())?;
            if tx.execute(
                "UPDATE bot_inbox_v1 SET finished=1,reply_text=NULL
                 WHERE arrival=?1 AND reply_key IS ?2",
                (id, key),
            )? != 1
            {
                return Err(StorageError::IntentConflict);
            }
            Ok(())
        })
    }
}

impl Work {
    // The caller may still hold the original pre-prepare snapshot.
    fn arrival(&self, head: Option<(i64, Work)>, pending: bool) -> Result<i64, StorageError> {
        let (id, current) = head.ok_or(StorageError::IntentConflict)?;
        if current.reply_pending != pending
            || current.peer != self.peer
            || current.message_id != self.message_id
            || current.accept_seq != self.accept_seq
            || current.body_revision != self.body_revision
        {
            return Err(StorageError::IntentConflict);
        }
        Ok(id)
    }
}

#[cfg(test)]
mod tests;
