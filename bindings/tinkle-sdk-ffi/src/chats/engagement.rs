//! Only local option handles and caller-relative disclosures cross this boundary.
use super::{Chat, FfiError, TinkleClient};
use crate::{recent_reactions::RecentReaction, FfiSendError};
pub use tinkle_sdk::chats::{
    ChatPoll, LocalActiveCall, LocalBillingSummary, LocalBoostContributors, LocalBoostPolicy,
    LocalBoostStatus, LocalCallHistoryEntry, LocalCallLists, LocalDailyBadge, LocalDailyTray,
    LocalPayment, LocalPoll, LocalPremiumCoverage, LocalPremiumSource, LocalSticker,
    LocalStickerLibrary, LocalStickerPack, PollOption,
};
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
struct LocalPremiumSource {
    origin: i32,
    product_id: String,
    state: i32,
    covered_until: Option<i64>,
    auto_renews: Option<bool>,
}

#[uniffi::remote(Record)]
struct LocalPremiumCoverage {
    revision: u64,
    premium_until: Option<i64>,
    checkout_unresolved: bool,
    reserved_store: Option<i32>,
    reservation_expires_at: Option<i64>,
    can_request_checkout: bool,
    sources: Vec<LocalPremiumSource>,
}

#[uniffi::remote(Record)]
struct LocalPayment {
    payment_id: String,
    revision: u64,
    origin: i32,
    product_id: String,
    state: i32,
    currency: Option<String>,
    minor_units: Option<i64>,
    invoice_id: Option<String>,
    billing_source_id: Option<String>,
    refund_id: Option<String>,
    refund_revision: Option<u64>,
    refund_state: Option<i32>,
}

#[uniffi::remote(Record)]
struct LocalBillingSummary {
    revision: i64,
    coverage: Option<LocalPremiumCoverage>,
    payments: Option<Vec<LocalPayment>>,
}

#[uniffi::remote(Record)]
struct LocalDailyBadge {
    user_id: i64,
    unseen: bool,
    expires_at_millis: i64,
}

#[uniffi::remote(Record)]
struct LocalDailyTray {
    revision: i64,
    authors: Option<Vec<LocalDailyBadge>>,
}

#[uniffi::remote(Record)]
struct LocalCallHistoryEntry {
    id: i64,
    group: bool,
    peer_id: i64,
    event: String,
    ended_at_millis: i64,
    duration_seconds: Option<u32>,
}

#[uniffi::remote(Record)]
struct LocalActiveCall {
    id: i64,
    peer_id: i64,
    incoming: bool,
    state: String,
    expires_at_millis: Option<i64>,
    video: bool,
    relay_supported: bool,
}

#[uniffi::remote(Record)]
struct LocalCallLists {
    revision: i64,
    history: Option<Vec<LocalCallHistoryEntry>>,
    active: Option<Vec<LocalActiveCall>>,
}

#[uniffi::remote(Record)]
struct LocalSticker {
    id: i64,
    version: u64,
    file: i64,
    emoji: String,
}

#[uniffi::remote(Record)]
struct LocalStickerPack {
    id: i64,
    owner_id: i64,
    pack_revision: u64,
    kind: i32,
    name: String,
    stickers: Option<Vec<LocalSticker>>,
}

#[uniffi::remote(Record)]
struct LocalStickerLibrary {
    revision: i64,
    installed: Option<Vec<LocalStickerPack>>,
    recent: Option<Vec<LocalSticker>>,
    favorites: Option<Vec<LocalSticker>>,
}

#[uniffi::remote(Record)]
struct LocalBoostContributors {
    revision: i64,
    room_revision: Option<u64>,
    page_basis: Option<i64>,
    user_ids: Vec<i64>,
    has_more: bool,
    user_id: Option<i64>,
    boosting: Option<bool>,
}

#[uniffi::remote(Record)]
struct LocalBoostStatus {
    revision: i64,
    room_revision: Option<u64>,
    active_boost_count: Option<u64>,
    shared_pin_limit: Option<u32>,
}

#[uniffi::remote(Record)]
struct LocalBoostPolicy {
    revision: i64,
    extra_shared_pins: Option<u32>,
}

/// Missing owner revision means unknown, not a confirmed empty inventory.
#[derive(uniffi::Record)]
pub struct LocalBoostInventory {
    pub revision: i64,
    pub owner_revision: Option<u64>,
    pub expires_at: Option<i64>,
    pub group_id: Option<i64>,
    pub channel_id: Option<i64>,
}

impl From<tinkle_sdk::chats::LocalBoostInventory> for LocalBoostInventory {
    fn from(value: tinkle_sdk::chats::LocalBoostInventory) -> Self {
        use tinkle_sdk::chats::{BoostInventoryState::*, BoostRoom};
        let (owner_revision, expires_at, room) = match value.state {
            Unknown => (None, None, None),
            Ineligible { owner_revision } => (Some(owner_revision), None, None),
            Available {
                owner_revision,
                expires_at,
            } => (Some(owner_revision), Some(expires_at), None),
            Assigned {
                owner_revision,
                expires_at,
                room,
            } => (Some(owner_revision), Some(expires_at), Some(room)),
        };
        let (group_id, channel_id) = match room {
            None => (None, None),
            Some(BoostRoom::Group(id)) => (Some(id), None),
            Some(BoostRoom::Channel(id)) => (None, Some(id)),
        };
        Self {
            revision: value.revision,
            owner_revision,
            expires_at,
            group_id,
            channel_id,
        }
    }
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
    pub async fn local_billing_summary(&self) -> Result<LocalBillingSummary, FfiError> {
        Ok(self.core_client().local_billing_summary().await?)
    }

    pub async fn local_daily_tray(&self) -> Result<LocalDailyTray, FfiError> {
        Ok(self.core_client().local_daily_tray().await?)
    }

    pub async fn local_call_lists(&self) -> Result<LocalCallLists, FfiError> {
        Ok(self.core_client().local_call_lists().await?)
    }

    pub async fn local_sticker_library(&self) -> Result<LocalStickerLibrary, FfiError> {
        Ok(self.core_client().local_sticker_library().await?)
    }

    pub async fn local_boost_inventory(&self) -> Result<LocalBoostInventory, FfiError> {
        Ok(self.core_client().local_boost_inventory().await?.into())
    }

    pub async fn local_boost_policy(&self) -> Result<LocalBoostPolicy, FfiError> {
        Ok(self.core_client().local_boost_policy().await?)
    }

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
    pub async fn local_boost_contributors(
        &self,
        channel: bool,
    ) -> Result<LocalBoostContributors, FfiError> {
        Ok(self.inner.local_boost_contributors(channel).await?)
    }

    pub async fn request_boost_contributors(
        &self,
        channel: bool,
        after: Option<i64>,
    ) -> Result<(), FfiError> {
        Ok(self
            .inner
            .request_boost_contributors(channel, after)
            .await?)
    }

    pub async fn request_boost_lookup(&self, channel: bool, user_id: i64) -> Result<(), FfiError> {
        Ok(self.inner.request_boost_lookup(channel, user_id).await?)
    }

    pub async fn local_boost_status(&self, channel: bool) -> Result<LocalBoostStatus, FfiError> {
        Ok(self.inner.local_boost_status(channel).await?)
    }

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

    #[test]
    fn contributors_preserve_unknown_empty_and_explicit_negative() {
        for basis in [None, Some(i64::MAX)] {
            let snapshot = LocalBoostContributors {
                revision: 3,
                room_revision: basis.map(|_| u64::MAX),
                page_basis: basis,
                user_ids: vec![],
                has_more: false,
                user_id: basis,
                boosting: basis.map(|_| false),
            };
            let wire = <LocalBoostContributors as Lower<Tag>>::lower(snapshot.clone());
            assert_eq!(
                <LocalBoostContributors as Lift<Tag>>::try_lift(wire).unwrap(),
                snapshot
            );
        }
    }

    #[test]
    fn boost_status_preserves_unknown_zero_and_unsigned_totals() {
        for count in [None, Some(0), Some(u64::MAX)] {
            let snapshot = LocalBoostStatus {
                revision: i64::MAX,
                room_revision: count.map(|_| u64::MAX),
                active_boost_count: count,
                shared_pin_limit: count.map(|_| u32::MAX),
            };
            let wire = <LocalBoostStatus as Lower<Tag>>::lower(snapshot);
            assert_eq!(
                <LocalBoostStatus as Lift<Tag>>::try_lift(wire).unwrap(),
                snapshot
            );
        }
    }

    #[test]
    fn boost_inventory_preserves_absence_and_distinct_room_selectors() {
        use tinkle_sdk::chats::{BoostInventoryState::*, BoostRoom, LocalBoostInventory as Core};
        let project = |state| {
            let row = Core { revision: 3, state };
            let wire = <LocalBoostInventory as Lower<Tag>>::lower(row.into());
            let value = <LocalBoostInventory as Lift<Tag>>::try_lift(wire).unwrap();
            assert_eq!(value.revision, 3);
            (
                value.owner_revision,
                value.expires_at,
                value.group_id,
                value.channel_id,
            )
        };
        let owner_revision = u64::MAX;
        let expires_at = i64::MAX;
        let owner = Some(owner_revision);
        let expiry = Some(expires_at);
        assert_eq!(project(Unknown), (None, None, None, None));
        assert_eq!(
            project(Ineligible { owner_revision }),
            (owner, None, None, None)
        );
        assert_eq!(
            project(Available {
                owner_revision,
                expires_at
            }),
            (owner, expiry, None, None)
        );
        for room in [BoostRoom::Group(7), BoostRoom::Channel(7)] {
            let ids = match room {
                BoostRoom::Group(_) => (Some(7), None),
                BoostRoom::Channel(_) => (None, Some(7)),
            };
            assert_eq!(
                project(Assigned {
                    owner_revision,
                    expires_at,
                    room
                }),
                (owner, expiry, ids.0, ids.1)
            );
        }
    }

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
