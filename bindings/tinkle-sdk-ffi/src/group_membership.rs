//! Device-private group commands. Handles are scoped objects, not credentials supplied by Swift.
use crate::{FfiError, TinkleClient};
use std::sync::Arc;
use tinkle_sdk::group_membership::{Coordinator, Endpoint, Facts, JoinIntent};
mod directory;
mod management;
mod media;

#[derive(uniffi::Object)]
pub struct GroupMembershipCoordinator(Coordinator);
#[derive(uniffi::Object)]
pub struct GroupMembershipEndpoint(Arc<Endpoint>);

async fn worker<T: Send + 'static>(
    action: impl std::future::Future<Output = Result<T, tinkle_sdk::TinkleError>> + Send + 'static,
) -> Result<T, FfiError> {
    crate::runtime::on_worker(async move { action.await.map_err(Into::into) }).await
}

#[derive(uniffi::Record)]
pub struct GroupPendingJoin {
    pub call_id: i64,
    pub previous_participant_id: i64,
    pub idempotency_key: String,
}

/// Private host input to a relay-only RTCPeerConnection. Do not send these records to JS.
#[derive(uniffi::Record)]
pub struct GroupRelayGrant {
    pub urls: Vec<String>,
    pub username: String,
    pub credential: String,
    pub expires_at_seconds: i64,
}
#[derive(uniffi::Record)]
pub struct GroupRosterMember {
    pub participant_id: i64,
    pub revision: u64,
    pub role: i32,
    pub hand_raised: bool,
    pub microphone_restricted: Option<bool>,
    pub camera_restricted: Option<bool>,
    pub presentation_restricted: Option<bool>,
    pub publishes_microphone: Option<bool>,
    pub publishes_camera: Option<bool>,
    pub publishes_presentation: Option<bool>,
}
#[derive(uniffi::Record)]
pub struct GroupMembershipFacts {
    pub call_id: i64,
    pub participant_id: i64,
    pub session_id: String,
    pub generation: u64,
    pub video: bool,
    pub presentation_allowed: bool,
    pub relays: Vec<GroupRelayGrant>,
    pub participants: Vec<GroupRosterMember>,
}
#[derive(uniffi::Record)]
pub struct GroupMembershipAdmission {
    pub endpoint: Arc<GroupMembershipEndpoint>,
    pub facts: GroupMembershipFacts,
}

impl From<Facts> for GroupMembershipFacts {
    fn from(f: Facts) -> Self {
        Self {
            call_id: f.session.group_call_id,
            participant_id: f.session.participant_id,
            session_id: f.session.session_id,
            generation: f.session.generation,
            video: f.video,
            presentation_allowed: f.presentation_allowed,
            relays: f
                .servers
                .into_iter()
                .map(|r| GroupRelayGrant {
                    urls: r.urls,
                    username: r.username,
                    credential: r.credential,
                    expires_at_seconds: r.expires_at.map_or(0, |t| t.seconds),
                })
                .collect(),
            participants: f
                .participants
                .into_iter()
                .map(|p| {
                    let bans = p.restrictions.as_ref();
                    let media = p.media.as_ref();
                    GroupRosterMember {
                        participant_id: p.participant_id,
                        revision: p.revision,
                        role: p.role,
                        hand_raised: p.hand_raised,
                        microphone_restricted: bans.map(|b| b.microphone_restricted),
                        camera_restricted: bans.map(|b| b.camera_restricted),
                        presentation_restricted: bans.map(|b| b.presentation_restricted),
                        publishes_microphone: media.map(|m| m.microphone_enabled),
                        publishes_camera: media.map(|m| m.camera_enabled),
                        publishes_presentation: media.map(|m| m.presentation_enabled),
                    }
                })
                .collect(),
        }
    }
}
impl From<(Endpoint, Facts)> for GroupMembershipAdmission {
    fn from((e, f): (Endpoint, Facts)) -> Self {
        Self {
            endpoint: Arc::new(GroupMembershipEndpoint(Arc::new(e))),
            facts: f.into(),
        }
    }
}

#[test]
fn roster_distinguishes_missing_state_from_explicit_false() {
    use tinkle_sdk_schema::proto::GroupCallParticipant;
    let facts = GroupMembershipFacts::from(Facts {
        session: Default::default(),
        video: false,
        presentation_allowed: false,
        servers: vec![],
        participants: vec![
            GroupCallParticipant {
                restrictions: Some(Default::default()),
                ..Default::default()
            },
            GroupCallParticipant {
                media: Some(Default::default()),
                ..Default::default()
            },
        ],
    });
    let members = facts.participants;
    assert_eq!(members[0].microphone_restricted, Some(false));
    assert_eq!(members[0].publishes_microphone, None);
    assert_eq!(members[1].camera_restricted, None);
    assert_eq!(members[1].publishes_camera, Some(false));
}

#[uniffi::export(async_runtime = "tokio")]
impl TinkleClient {
    /// Capture exactly one verified Returning connection and enrollment/cache scope.
    pub async fn group_membership(
        &self,
        expected_user_id: i64,
    ) -> Result<Arc<GroupMembershipCoordinator>, FfiError> {
        Ok(Arc::new(GroupMembershipCoordinator(
            self.core_client()
                .group_membership(expected_user_id)
                .await?,
        )))
    }
}
#[uniffi::export(async_runtime = "tokio")]
impl GroupMembershipCoordinator {
    pub fn is_current(&self) -> bool {
        self.0.current()
    }

    /// Storage-only transactional handoff after the previous writer has drained.
    pub async fn import_legacy(
        &self,
        transfer_id: String,
        selected_call_id: Option<i64>,
        joins: Vec<GroupPendingJoin>,
    ) -> Result<String, FfiError> {
        if joins.len() > 1024 {
            return Err(FfiError::Codec("oversized group membership import".into()));
        }
        Ok(self
            .0
            .import(
                transfer_id,
                selected_call_id,
                joins
                    .into_iter()
                    .map(|j| JoinIntent {
                        call: j.call_id,
                        previous: j.previous_participant_id,
                        key: j.idempotency_key,
                    })
                    .collect(),
            )
            .await?)
    }
    pub async fn selected_call_id(&self) -> Result<Option<i64>, FfiError> {
        Ok(self.0.selected().await?)
    }
    pub async fn join(&self, call_id: i64) -> Result<GroupMembershipAdmission, FfiError> {
        let group = self.0.clone();
        Ok(worker(async move { group.join(call_id).await })
            .await?
            .into())
    }
    pub async fn recover(&self, call_id: i64) -> Result<GroupMembershipAdmission, FfiError> {
        let group = self.0.clone();
        Ok(worker(async move { group.recover(call_id).await })
            .await?
            .into())
    }
}
#[uniffi::export(async_runtime = "tokio")]
impl GroupMembershipEndpoint {
    pub fn media_ticket(&self) -> Arc<crate::call_media::CallMediaTicket> {
        Arc::new(crate::call_media::CallMediaTicket(self.0.media_ticket()))
    }

    pub fn record_quality(
        &self,
        value: crate::chats::call_history::CallQuality,
    ) -> Result<(), FfiError> {
        Ok(self.0.record_quality(value)?)
    }
    pub async fn restart(&self) -> Result<GroupMembershipAdmission, FfiError> {
        let endpoint = self.0.clone();
        Ok(worker(async move { endpoint.restart().await })
            .await?
            .into())
    }
    pub fn is_current(&self) -> bool {
        self.0.current()
    }
    pub fn retire(&self) {
        self.0.retire()
    }
    pub async fn refresh(&self) -> Result<GroupMembershipFacts, FfiError> {
        let endpoint = self.0.clone();
        Ok(worker(async move { endpoint.refresh().await })
            .await?
            .into())
    }
    pub async fn leave(&self) -> Result<(), FfiError> {
        let endpoint = self.0.clone();
        worker(async move { endpoint.leave().await }).await
    }
    /// Legacy selector: rejects locally without changing membership. Use explicit Leave instead.
    pub async fn end_for_everyone(&self) -> Result<(), FfiError> {
        Ok(self.0.end().await?)
    }
}
