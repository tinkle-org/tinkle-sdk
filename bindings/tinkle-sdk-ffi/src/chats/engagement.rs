//! Only local option handles and caller-relative disclosures cross this boundary.
use super::{Chat, FfiError, TinkleClient};
use crate::{recent_reactions::RecentReaction, FfiSendError};
pub use tinkle_sdk::chats::{ChatPoll, LocalPoll, PollOption};
use tinkle_sdk::recent_reactions::RecentReaction as Choice;

impl From<RecentReaction> for Choice {
    fn from(item: RecentReaction) -> Self {
        match item {
            RecentReaction::Plain { emoticon } => Self::Plain { emoticon },
            RecentReaction::Custom {
                custom_emoji_id,
                asset_version,
                emoticon,
            } => Self::Custom {
                custom_emoji_id,
                asset_version,
                emoticon,
            },
        }
    }
}

#[derive(uniffi::Record)]
pub struct LocalRecentReactions {
    pub revision: i64,
    pub choices: Option<Vec<RecentReaction>>,
}

#[derive(uniffi::Record)]
pub struct ReactionSummary {
    pub choice: RecentReaction,
    pub count: i32,
    pub chosen: bool,
}

#[derive(uniffi::Record)]
pub struct LocalReactions {
    pub revision: i64,
    pub results: Option<Vec<ReactionSummary>>,
}

#[uniffi::remote(Record)]
struct LocalPoll {
    revision: i64,
    poll: Option<ChatPoll>,
}

#[uniffi::remote(Record)]
struct ChatPoll {
    id: i64,
    question: String,
    closed: bool,
    public_voters: bool,
    multiple_choice: bool,
    quiz: bool,
    can_close: bool,
    total_voters: Option<i32>,
    options: Vec<PollOption>,
}

#[uniffi::remote(Record)]
struct PollOption {
    handle: String,
    text: String,
    voters: Option<i32>,
    chosen: Option<bool>,
    correct: Option<bool>,
}

#[uniffi::export(async_runtime = "tokio")]
impl TinkleClient {
    pub async fn local_recent_reactions(&self) -> Result<LocalRecentReactions, FfiError> {
        let recent = self.core_client().local_recent_reactions().await?;
        Ok(LocalRecentReactions {
            revision: recent.revision,
            choices: recent
                .choices
                .map(|v| v.into_iter().map(Into::into).collect()),
        })
    }
}

#[uniffi::export(async_runtime = "tokio")]
impl Chat {
    pub async fn local_reactions(&self, message_id: i64) -> Result<LocalReactions, FfiError> {
        let summary = self.inner.local_reactions(message_id).await?;
        Ok(LocalReactions {
            revision: summary.revision,
            results: summary.results.map(|items| {
                items
                    .into_iter()
                    .map(|r| ReactionSummary {
                        choice: r.choice.into(),
                        count: r.count,
                        chosen: r.chosen,
                    })
                    .collect()
            }),
        })
    }

    pub async fn local_poll(&self, message_id: i64) -> Result<LocalPoll, FfiError> {
        Ok(self.inner.local_poll(message_id).await?)
    }

    pub async fn replace_reactions(
        &self,
        message_id: i64,
        choices: Vec<RecentReaction>,
        animate: bool,
        save_to_recents: bool,
    ) -> Result<(), FfiSendError> {
        Ok(self
            .inner
            .replace_reactions(
                message_id,
                choices.into_iter().map(Into::into).collect(),
                animate,
                save_to_recents,
            )
            .await?)
    }

    /// Pass the current poll's opaque handles, or none to retract a non-quiz vote.
    pub async fn vote_poll(
        &self,
        message_id: i64,
        handles: Vec<String>,
    ) -> Result<(), FfiSendError> {
        Ok(self.inner.vote_poll(message_id, handles).await?)
    }

    pub async fn close_poll(&self, message_id: i64) -> Result<(), FfiSendError> {
        Ok(self.inner.close_poll(message_id).await?)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use uniffi::{Lift, Lower};
    type Tag = crate::UniFfiTag;

    #[tokio::test]
    async fn engagement_preserves_opaque_handles_disclosure_and_versions() {
        assert!(crate::client::disconnected_test_client()
            .local_recent_reactions()
            .await
            .is_err());
        let option = PollOption {
            handle: "local:token".into(),
            text: "A".into(),
            voters: Some(0),
            chosen: Some(false),
            correct: None,
        };
        let wire = <PollOption as Lower<Tag>>::lower(option);
        let option = <PollOption as Lift<Tag>>::try_lift(wire).unwrap();
        assert_eq!(option.handle, "local:token");
        assert_eq!(
            (option.voters, option.chosen, option.correct),
            (Some(0), Some(false), None)
        );
        let item = RecentReaction::Custom {
            custom_emoji_id: i64::MAX,
            asset_version: u64::MAX,
            emoticon: "⭐".into(),
        };
        let wire = <RecentReaction as Lower<Tag>>::lower(item);
        assert!(matches!(
            Choice::from(<RecentReaction as Lift<Tag>>::try_lift(wire).unwrap()),
            Choice::Custom {
                custom_emoji_id: i64::MAX,
                asset_version: u64::MAX,
                ..
            }
        ));
    }
}
