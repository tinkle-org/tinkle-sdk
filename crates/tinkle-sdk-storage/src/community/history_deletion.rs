//! One immutable request and its latest confirmed progress per conversation.
use super::*;

#[cfg(test)]
mod tests;

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum HistoryDeletionState {
    Pending,
    Completed,
    Rejected,
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub struct RetainedDeletion {
    pub uuid: String,
    pub body: Vec<u8>,
    pub processed: Option<u64>,
    pub state: HistoryDeletionState,
}

fn current(
    tx: &Transaction<'_>,
    principal: &str,
    source: &str,
    incarnation: u64,
    target: &str,
) -> Result<Option<RetainedDeletion>, StorageError> {
    check_account_principal(principal)?;
    check_target_key(target)?;
    if Storage::cache_incarnation(tx, principal)? != incarnation {
        return Err(StorageError::CacheScopeChanged);
    }
    tx.query_row(
        "SELECT uuid,body,processed,state FROM community_intent_v1
         LEFT JOIN history_deletion_v1 USING(principal,source,slot)
         WHERE principal=? AND source=? AND slot='history/'||?",
        (principal, source, target),
        |r| {
            let state = match r.get::<_, String>(3)?.as_str() {
                "pending" => HistoryDeletionState::Pending,
                "completed" => HistoryDeletionState::Completed,
                "rejected" => HistoryDeletionState::Rejected,
                _ => return Err(rusqlite::Error::InvalidQuery),
            };
            Ok(RetainedDeletion {
                uuid: r.get(0)?,
                body: r.get(1)?,
                processed: r.get::<_, Option<[u8; 8]>>(2)?.map(u64::from_be_bytes),
                state,
            })
        },
    )
    .optional()
    .map_err(Into::into)
}

impl Storage {
    pub fn history_deletion(
        &self,
        principal: &str,
        source: &str,
        incarnation: u64,
        target: &str,
    ) -> Result<Option<RetainedDeletion>, StorageError> {
        let mut conn = self.lock()?;
        let tx = conn.transaction()?;
        current(&tx, principal, source, incarnation, target)
    }

    /// Only a new explicit intent may replace a terminal receipt.
    pub fn begin_history_deletion(
        &self,
        principal: &str,
        source: &str,
        incarnation: u64,
        target: &str,
        uuid: &str,
        body: &[u8],
    ) -> Result<(), StorageError> {
        let mut conn = self.lock()?;
        if conn.path().unwrap_or_default().is_empty() {
            return Err(StorageError::Unavailable("durable storage required".into()));
        }
        let tx = conn.transaction_with_behavior(rusqlite::TransactionBehavior::Immediate)?;
        if let Some(old) = current(&tx, principal, source, incarnation, target)? {
            if old.state == HistoryDeletionState::Pending || old.uuid == uuid {
                return Err(StorageError::IntentConflict);
            }
            tx.execute(
                "DELETE FROM community_intent_v1 WHERE principal=? AND source=? AND slot='history/'||?",
                (principal, source, target),
            )?;
        }
        tx.execute(
            "INSERT INTO community_intent_v1 VALUES(?,?,'history/'||?,?,?)",
            (principal, source, target, uuid, body),
        )?;
        tx.commit()?;
        Ok(())
    }

    /// A progress-only reply identifies a conversation, never the affected IDs.
    pub fn record_history_deletion(
        &self,
        principal: &str,
        source: &str,
        incarnation: u64,
        target: &str,
        deployment: &str,
        next: &RetainedDeletion,
    ) -> Result<(), StorageError> {
        if !valid_account_scope_key(deployment) {
            return Err(StorageError::InvalidInput("invalid deployment".into()));
        }
        let mut conn = self.lock()?;
        let tx = conn.transaction_with_behavior(rusqlite::TransactionBehavior::Immediate)?;
        let old = current(&tx, principal, source, incarnation, target)?
            .ok_or(StorageError::IntentConflict)?;
        if old.uuid != next.uuid
            || old.body != next.body
            || old.state != HistoryDeletionState::Pending
            || next.processed < old.processed
            // A call-level refusal cannot terminate an already accepted operation.
            || (next.state == HistoryDeletionState::Rejected && next.processed.is_some())
        {
            return Err(StorageError::IntentConflict);
        }
        let state = match next.state {
            HistoryDeletionState::Pending => "pending",
            HistoryDeletionState::Completed => "completed",
            HistoryDeletionState::Rejected => "rejected",
        };
        tx.execute(
            "UPDATE history_deletion_v1 SET processed=?,state=? WHERE principal=? AND source=? AND slot='history/'||?",
            (next.processed.map(u64::to_be_bytes), state, principal, source, target),
        )?;
        tx.execute(
            "INSERT INTO message_repairs_v1 VALUES(?,?,?,NULL)
             ON CONFLICT(principal,deployment,target) DO UPDATE SET pass=NULL",
            (principal, deployment, target),
        )?;
        tx.commit()?;
        Ok(())
    }
}
