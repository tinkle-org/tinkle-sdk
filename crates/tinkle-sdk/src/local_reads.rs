//! One-shot native cache queries. Results are local facts, not authoritative server pages.
use crate::{
    client::{parse_target_key, target_key_of},
    views::read_db,
    Client, Storage, TinkleError, TrustSource,
};
use prost::Message as _;
use tinkle_sdk_schema::{methods::messagesservice as rpc, proto as p};
use tinkle_sdk_storage::StorageError;

/// A cached dialog head. Optional counts are reported values, not inferred from messages.
pub struct LocalDialog {
    pub target_key: String,
    pub top_message: i64,
    pub read_state_pending: bool,
    pub unread_mention_count: Option<i64>,
    pub unread_reaction_count: Option<i64>,
}

/// Only plain text and the question of a typed poll are disclosed by this projection.
pub enum LocalContent {
    PlainText(String),
    PollQuestion(String),
    NotDisclosed,
}

/// One cached history item, in the conversation specified in the query.
pub struct LocalHistoryItem {
    pub message_id: i64,
    pub from_id: i64,
    pub body_revision: Option<i64>,
    pub content: LocalContent,
}

fn corrupt() -> StorageError {
    StorageError::Corrupt("invalid local query projection".into())
}

impl Client {
    /// The supplied owner is an assertion. It must not select an arbitrary principal's rows.
    async fn local_read<T: Send + 'static>(
        &self,
        owner: i64,
        method: &'static str,
        query: impl FnOnce(&Storage, &str) -> Result<Vec<T>, StorageError> + Send + 'static,
    ) -> Result<Vec<T>, TinkleError> {
        let authority = self.authorization.generation()?;
        let scope = self.transfer_application_fence()?;
        let close = self.view_close.subscribe();
        let principal = format!("user:{owner}");
        let check = || {
            let _install = self
                .enrollment_lock
                .try_lock()
                .map_err(|_| TinkleError::SecureStore)?;
            if self.is_locally_suspended() || self.retirement.has_pending_loss() {
                return Err(TinkleError::Sync("local read admission unavailable".into()));
            }
            self.cache_read_admission(method, &principal)?;
            if owner <= 0
                || !matches!(&*self.trust_source.try_read().map_err(|_| TinkleError::SignedOut)?,
                TrustSource::Returning { enrollment, .. } if enrollment.active_user_id == Some(owner))
            {
                return Err(TinkleError::SignedOut);
            }
            if self.transfer_application_fence()? != scope
                || self.owner_gone().is_cancelled()
                || close.has_changed().unwrap_or(true)
            {
                return Err(TinkleError::Sync("local read scope changed".into()));
            }
            authority.check(self)
        };
        check()?;
        let db = self
            .sqlite_storage()
            .ok_or_else(|| TinkleError::CursorStore("local read requires SQLite".into()))?;
        let store = db.clone();
        let p = principal.clone();
        let (proof, rows) = read_db(move || {
            let proof = store.capture_dialog_scope(&p)?;
            let rows = query(&store, &p)?;
            Ok((proof, rows))
        })
        .await?;
        #[cfg(test)]
        tests::after_selection(rows.len()).await;
        let p = principal.clone();
        read_db(move || {
            if db.capture_dialog_scope(&p)? != proof {
                return Err(StorageError::CacheScopeChanged);
            }
            Ok(())
        })
        .await?;
        check()?;
        Ok(rows)
    }

    /// Read up to 100 dialog heads in cache order. Never fetch missing heads or previews.
    pub async fn local_dialogs(
        &self,
        owner: i64,
        limit: u32,
    ) -> Result<Vec<LocalDialog>, TinkleError> {
        if !(1..=100).contains(&limit) {
            return Err(TinkleError::Codec(
                "local dialog limit must be 1..=100".into(),
            ));
        }
        self.local_read(owner, rpc::GET_DIALOGS, move |db, p| {
            db.local_dialog_heads(p, limit)?
                .into_iter()
                .map(|row| {
                    let d = p::Dialog::decode(row.proto.as_slice()).map_err(|_| corrupt())?;
                    let target_key =
                        target_key_of(&d.target.ok_or_else(corrupt)?).map_err(|_| corrupt())?;
                    if target_key != row.target_key {
                        return Err(corrupt());
                    }
                    Ok(LocalDialog {
                        target_key,
                        top_message: row.top_message,
                        read_state_pending: row.read_state_pending,
                        unread_mention_count: d.unread_mention_count,
                        unread_reaction_count: d.unread_reaction_count,
                    })
                })
                .collect()
        })
        .await
    }

    /// Read one bounded source-order batch (1–16 candidates), newest first. No history RPC.
    pub async fn local_history(
        &self,
        owner: i64,
        target_key: String,
        limit: u32,
    ) -> Result<Vec<LocalHistoryItem>, TinkleError> {
        if !(1..=16).contains(&limit) {
            return Err(TinkleError::Codec(
                "local history limit must be 1..=16".into(),
            ));
        }
        let target = parse_target_key(&target_key)?;
        if target_key_of(&target)? != target_key {
            return Err(TinkleError::Codec(
                "noncanonical local history target".into(),
            ));
        }
        self.local_read(owner, rpc::GET_HISTORY, move |db, p| {
            let snapshot = db.capture_search_snapshot(p)?;
            let mut result = Vec::new();
            for hit in db.local_history_candidates(&snapshot, &target_key, limit)? {
                let m = p::Message::decode(hit.proto.as_slice()).map_err(|_| corrupt())?;
                if m.target != Some(target)
                    || m.message_id != hit.message_id
                    || m.from_id != hit.sender_id
                    || m.accept_seq != Some(hit.accept_seq)
                {
                    return Err(corrupt());
                }
                // Don't disclose expiring content, pending schedules, or unrecognized delivery states.
                if m.ttl_period != 0
                    || !matches!(
                        p::MessageScheduledState::try_from(m.scheduled_state),
                        Ok(p::MessageScheduledState::Unspecified
                            | p::MessageScheduledState::NotScheduled
                            | p::MessageScheduledState::Sent)
                    )
                {
                    continue;
                }
                let content = match (m.call_summary, m.media) {
                    (None, None) if m.entities.is_empty() => LocalContent::PlainText(m.message),
                    (
                        None,
                        Some(p::Media {
                            media: Some(p::media::Media::Poll(poll)),
                        }),
                    ) => LocalContent::PollQuestion(poll.question),
                    _ => LocalContent::NotDisclosed,
                };
                result.push(LocalHistoryItem {
                    message_id: m.message_id,
                    from_id: m.from_id,
                    body_revision: m.body_revision,
                    content,
                });
            }
            Ok(result)
        })
        .await
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::session_review_tests::support;
    use std::sync::Arc;
    use tokio::sync::Notify;

    tokio::task_local! { static HOLD: (Arc<Notify>, Arc<Notify>); }

    pub(super) async fn after_selection(len: usize) {
        if let Ok((selected, resume)) = HOLD.try_with(Clone::clone) {
            assert_eq!(len, 1, "barrier must hold a nonempty projection");
            selected.notify_one();
            resume.notified().await;
        }
    }

    #[tokio::test]
    async fn held_local_history_rejects_tombstone_from_independent_handle() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("state.sqlite");
        let open = || Storage::open(path.to_str().unwrap()).unwrap();
        let writer = open();
        let mut enrollment = crate::Enrollment::new([9; 32], [8; 8], 1).unwrap();
        enrollment.active_user_id = Some(42);
        let client = Client::new_sqlite(
            support::config("127.0.0.1:1".parse().unwrap()),
            TrustSource::Returning {
                trust: support::trust(),
                enrollment,
            },
            Arc::new(open()),
        );
        client.set_principal_user_id(42).await;
        let key = "target:room:7";
        let owner = "user:42";
        let message = p::Message {
            target: Some(parse_target_key(key).unwrap()),
            message_id: 8,
            from_id: 7,
            accept_seq: Some(1),
            message: "selected".into(),
            ..Default::default()
        };
        let ops =
            crate::cache_projector::project_messages_to_ops(key, &[message], &Default::default())
                .unwrap();
        writer
            .apply_journal_page_fenced(owner, key, &ops, 1, 0)
            .unwrap();
        let gates = (Arc::new(Notify::new()), Arc::new(Notify::new()));
        let read = HOLD.scope(gates.clone(), client.local_history(42, key.into(), 1));
        let invalidate = async {
            gates.0.notified().await;
            let ops = tinkle_sdk_storage::CacheOps {
                remove_messages: vec![(key.into(), 8)],
                ..Default::default()
            };
            writer
                .apply_journal_page_fenced(owner, key, &ops, 2, 0)
                .unwrap();
            gates.1.notify_one();
        };
        let (held, ()) = tokio::time::timeout(std::time::Duration::from_secs(5), async {
            tokio::join!(read, invalidate)
        })
        .await
        .unwrap();
        assert!(matches!(held, Err(TinkleError::Sync(_))));
        assert!(client
            .local_history(42, key.into(), 1)
            .await
            .unwrap()
            .is_empty());
    }
}
