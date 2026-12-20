use super::Chat;
use crate::FfiSendError;
use tinkle_sdk::chats::{HistoryDeletion, HistoryDeletionSelection, HistoryDeletionState};

#[uniffi::remote(Record)]
struct HistoryDeletionSelection {
    max_id: i64,
    revoke: Option<bool>,
    min_date: Option<i32>,
    max_date: Option<i32>,
}

#[uniffi::remote(Enum)]
enum HistoryDeletionState {
    Pending,
    Completed,
    Rejected,
}

#[uniffi::remote(Record)]
struct HistoryDeletion {
    operation_id: String,
    selection: HistoryDeletionSelection,
    processed_count: Option<u64>,
    state: HistoryDeletionState,
}

#[uniffi::export(async_runtime = "tokio")]
impl Chat {
    /// Read the latest committed operation without dispatching it.
    pub async fn local_history_deletion(&self) -> Result<Option<HistoryDeletion>, FfiSendError> {
        Ok(self.inner.local_history_deletion().await?)
    }

    /// One bounded step. A pending operation prevents starting another selection.
    pub async fn start_history_deletion(
        &self,
        selection: HistoryDeletionSelection,
    ) -> Result<HistoryDeletion, FfiSendError> {
        Ok(self.inner.start_history_deletion(selection).await?)
    }

    /// Explicitly continue the retained operation by ID, once.
    pub async fn resume_history_deletion(
        &self,
        operation_id: String,
    ) -> Result<HistoryDeletion, FfiSendError> {
        Ok(self.inner.resume_history_deletion(operation_id).await?)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::UniFfiTag;
    use uniffi::{Lift, Lower};

    #[test]
    fn history_deletion_preserves_presence_and_full_width_progress() {
        use HistoryDeletionState::*;
        for (state, processed_count, revoke, min_date) in [
            (Pending, None, None, None),
            (Rejected, Some(0), Some(false), Some(0)),
            (Completed, Some(u64::MAX), Some(true), Some(i32::MAX)),
        ] {
            let operation = HistoryDeletion {
                operation_id: "a00b4d1f-d522-4e3e-96ed-0d55f5b718ff".into(),
                selection: HistoryDeletionSelection {
                    max_id: i64::MAX,
                    revoke,
                    min_date,
                    max_date: Some(i32::MAX),
                },
                processed_count,
                state,
            };
            let bytes = <HistoryDeletion as Lower<UniFfiTag>>::lower(operation.clone());
            let lifted = <HistoryDeletion as Lift<UniFfiTag>>::try_lift(bytes).unwrap();
            assert_eq!(lifted, operation);
        }
    }
}
