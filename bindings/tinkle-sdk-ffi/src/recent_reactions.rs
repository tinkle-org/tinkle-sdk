//! Owned, private reaction choices. No catalog or file access is implied.
use crate::{FfiError, TinkleClient};
use tinkle_sdk::recent_reactions::RecentReaction as Core;

/// A display choice in the authenticated owner's recents.
#[derive(uniffi::Enum)]
pub enum RecentReaction {
    /// Exact text reaction.
    Plain { emoticon: String },
    /// Render the retained fallback when this exact version is unavailable.
    Custom {
        custom_emoji_id: i64,
        asset_version: u64,
        emoticon: String,
    },
}

impl From<Core> for RecentReaction {
    fn from(item: Core) -> Self {
        match item {
            Core::Plain { emoticon } => Self::Plain { emoticon },
            Core::Custom {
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

#[uniffi::export(async_runtime = "tokio")]
impl TinkleClient {
    /// Read only the displayed account's choices, most recent first.
    pub async fn load_recent_reactions(&self, owner: i64) -> Result<Vec<RecentReaction>, FfiError> {
        Ok(self
            .core_client()
            .load_recent_reactions(owner)
            .await?
            .into_iter()
            .map(Into::into)
            .collect())
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::UniFfiTag;
    use uniffi::{Lift, Lower};

    #[tokio::test]
    async fn recent_reactions_export_requires_connection_and_preserves_exact_versions() {
        let client = crate::client::disconnected_test_client();
        assert!(matches!(
            client.load_recent_reactions(42).await,
            Err(FfiError::NotConnected)
        ));
        let items = vec![
            RecentReaction::from(Core::Plain {
                emoticon: "⭐".into(),
            }),
            RecentReaction::from(Core::Custom {
                custom_emoji_id: i64::MAX,
                asset_version: u64::MAX,
                emoticon: "⭐".into(),
            }),
        ];
        let bytes = <Vec<RecentReaction> as Lower<UniFfiTag>>::lower(items);
        let items = <Vec<RecentReaction> as Lift<UniFfiTag>>::try_lift(bytes).unwrap();
        assert!(
            matches!(items.as_slice(), [RecentReaction::Plain { emoticon: text }, RecentReaction::Custom { custom_emoji_id: i64::MAX, asset_version: u64::MAX, emoticon }] if text == "⭐" && emoticon == text)
        );
    }
}
