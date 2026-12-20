//! Local participant pages carry no wire offsets or raw option identifiers.
use super::{Chat, FfiError, LocalCoverage};
use crate::recent_reactions::RecentReaction;
pub use tinkle_sdk::chats::LocalVoterPage;

/// One peer and exact reaction choice.
#[derive(uniffi::Record)]
pub struct Reactor {
    pub peer_id: i64,
    pub reaction: RecentReaction,
}

/// A window on the disclosed list. Missing count is not zero.
#[derive(uniffi::Record)]
pub struct LocalReactorPage {
    pub revision: i64,
    pub coverage: LocalCoverage,
    pub total_count: Option<i64>,
    pub older: Option<String>,
    pub reactors: Vec<Reactor>,
}

#[uniffi::remote(Record)]
struct LocalVoterPage {
    revision: i64,
    coverage: LocalCoverage,
    total_count: Option<i64>,
    older: Option<String>,
    voters: Vec<i64>,
}

#[uniffi::export(async_runtime = "tokio")]
impl Chat {
    /// Read 1–100 cached choices. Reuse older only with the same filter.
    pub async fn local_reactors(
        &self,
        message_id: i64,
        reaction: Option<RecentReaction>,
        cursor: Option<String>,
        limit: u32,
    ) -> Result<LocalReactorPage, FfiError> {
        let page = self
            .inner
            .local_reactors(message_id, reaction.map(Into::into), cursor, limit)
            .await?;
        Ok(LocalReactorPage {
            revision: page.revision,
            coverage: page.coverage,
            total_count: page.total_count,
            older: page.older,
            reactors: page
                .reactors
                .into_iter()
                .map(|row| Reactor {
                    peer_id: row.peer_id,
                    reaction: row.reaction.into(),
                })
                .collect(),
        })
    }

    /// Read 1–100 cached voters, optionally for a handle from local_poll.
    pub async fn local_poll_voters(
        &self,
        message_id: i64,
        option: Option<String>,
        cursor: Option<String>,
        limit: u32,
    ) -> Result<LocalVoterPage, FfiError> {
        Ok(self
            .inner
            .local_poll_voters(message_id, option, cursor, limit)
            .await?)
    }
}

#[test]
fn participants_round_trip_exact_choices_counts_and_absence() {
    use uniffi::{Lift, Lower};
    type Tag = crate::UniFfiTag;
    let bytes = <LocalReactorPage as Lower<Tag>>::lower(LocalReactorPage {
        revision: i64::MAX,
        coverage: LocalCoverage::Partial,
        total_count: Some(i64::MAX),
        older: Some("opaque".into()),
        reactors: vec![Reactor {
            peer_id: i64::MAX,
            reaction: RecentReaction::Custom {
                custom_emoji_id: i64::MAX,
                asset_version: u64::MAX,
                emoticon: "⭐".into(),
            },
        }],
    });
    let page = <LocalReactorPage as Lift<Tag>>::try_lift(bytes).unwrap();
    assert_eq!(page.revision, i64::MAX);
    assert_eq!(page.total_count, Some(i64::MAX));
    assert_eq!(page.older.as_deref(), Some("opaque"));
    assert!(matches!(
        page.reactors[0].reaction,
        RecentReaction::Custom {
            asset_version: u64::MAX,
            ..
        }
    ));
    let bytes = <LocalVoterPage as Lower<Tag>>::lower(LocalVoterPage {
        revision: i64::MAX,
        coverage: LocalCoverage::Unknown,
        total_count: None,
        older: None,
        voters: vec![],
    });
    let page = <LocalVoterPage as Lift<Tag>>::try_lift(bytes).unwrap();
    assert_eq!(page.coverage, LocalCoverage::Unknown);
    assert_eq!(page.total_count, None);
    assert_eq!(page.older, None);
}
