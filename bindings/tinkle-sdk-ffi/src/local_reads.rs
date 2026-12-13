//! One-shot native cache queries; no subscription or screen lifetime crosses the boundary.
use crate::{FfiError, TinkleClient};
use tinkle_sdk::local_reads as core;

/// A dialog identity and cached head, without a draft, body preview, or outbox job.
#[derive(uniffi::Record)]
pub struct LocalDialog {
    pub target_key: String,
    pub top_message: i64,
    pub read_state_pending: bool,
    pub unread_mention_count: Option<i64>,
    pub unread_reaction_count: Option<i64>,
}

impl From<core::LocalDialog> for LocalDialog {
    fn from(d: core::LocalDialog) -> Self {
        Self {
            target_key: d.target_key,
            top_message: d.top_message,
            read_state_pending: d.read_state_pending,
            unread_mention_count: d.unread_mention_count,
            unread_reaction_count: d.unread_reaction_count,
        }
    }
}

/// Unsupported bodies carry no caption, file identity, poll answers, or fallback text.
#[derive(uniffi::Enum)]
pub enum LocalContent {
    PlainText { text: String },
    PollQuestion { question: String },
    NotDisclosed,
}

/// Cached message identity and the explicitly supported content for the requested target.
#[derive(uniffi::Record)]
pub struct LocalHistoryItem {
    pub message_id: i64,
    pub from_id: i64,
    pub body_revision: Option<i64>,
    pub content: LocalContent,
}

impl From<core::LocalHistoryItem> for LocalHistoryItem {
    fn from(m: core::LocalHistoryItem) -> Self {
        Self {
            message_id: m.message_id,
            from_id: m.from_id,
            body_revision: m.body_revision,
            content: match m.content {
                core::LocalContent::PlainText(text) => LocalContent::PlainText { text },
                core::LocalContent::PollQuestion(question) => {
                    LocalContent::PollQuestion { question }
                }
                core::LocalContent::NotDisclosed => LocalContent::NotDisclosed,
            },
        }
    }
}

#[uniffi::export(async_runtime = "tokio")]
impl TinkleClient {
    /// Read 1–100 cached dialog heads for the installed owner.
    pub async fn local_dialogs(
        &self,
        owner: i64,
        limit: u32,
    ) -> Result<Vec<LocalDialog>, FfiError> {
        Ok(self
            .core_client()
            .local_dialogs(owner, limit)
            .await?
            .into_iter()
            .map(Into::into)
            .collect())
    }

    /// Read up to 16 accepted candidates for a canonical target, newest first.
    pub async fn local_history(
        &self,
        owner: i64,
        target_key: String,
        limit: u32,
    ) -> Result<Vec<LocalHistoryItem>, FfiError> {
        Ok(self
            .core_client()
            .local_history(owner, target_key, limit)
            .await?
            .into_iter()
            .map(Into::into)
            .collect())
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn local_dtos_preserve_optional_counts_and_typed_question() {
        let dialog = LocalDialog::from(core::LocalDialog {
            target_key: "target:user:7".into(),
            top_message: i64::MAX,
            read_state_pending: true,
            unread_mention_count: None,
            unread_reaction_count: Some(0),
        });
        let buf = <LocalDialog as uniffi::Lower<crate::UniFfiTag>>::lower(dialog);
        let d = <LocalDialog as uniffi::Lift<crate::UniFfiTag>>::try_lift(buf).unwrap();
        assert_eq!(
            (
                d.top_message,
                d.unread_mention_count,
                d.unread_reaction_count
            ),
            (i64::MAX, None, Some(0))
        );
        let item = LocalHistoryItem::from(core::LocalHistoryItem {
            message_id: i64::MAX,
            from_id: 9,
            body_revision: None,
            content: core::LocalContent::PollQuestion("Which?".into()),
        });
        let buf = <LocalHistoryItem as uniffi::Lower<crate::UniFfiTag>>::lower(item);
        let item = <LocalHistoryItem as uniffi::Lift<crate::UniFfiTag>>::try_lift(buf).unwrap();
        assert!(
            matches!(item.content, LocalContent::PollQuestion { question } if question == "Which?")
        );
        assert_eq!((item.message_id, item.body_revision), (i64::MAX, None));
    }
}
