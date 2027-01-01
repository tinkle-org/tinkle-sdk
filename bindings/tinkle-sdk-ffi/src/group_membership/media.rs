//! Native provider boundary only; no descriptions, mappings or admission
//! identities are part of the application display projection.
use super::*;
use tinkle_sdk::{
    group_membership::{
        media::{Answer, Stream, Track},
        ParticipantChange,
    },
    presentations::Share,
};

#[uniffi::remote(Record)]
struct Share {
    id: String,
    participant_id: Option<i64>,
    presenter_id: i64,
}
#[uniffi::remote(Record)]
struct Stream {
    participant_id: i64,
    source: i32,
    presentation_id: String,
}
#[uniffi::remote(Record)]
struct Track {
    mid: String,
    stream: Stream,
}
#[uniffi::remote(Record)]
struct Answer {
    description: String,
    accepted: Vec<Track>,
}
#[uniffi::remote(Enum)]
enum ParticipantChange {
    Hand {
        raised: bool,
    },
    Role {
        role: i32,
    },
    Restrictions {
        microphone: bool,
        camera: bool,
        presentation: bool,
    },
    Remove,
}
#[uniffi::export(async_runtime = "tokio")]
impl GroupMembershipEndpoint {
    pub async fn media_plan(
        &self,
        microphone: bool,
        camera: bool,
        screen: bool,
    ) -> Result<Vec<Stream>, FfiError> {
        let endpoint = self.0.clone();
        worker(async move { endpoint.media_plan(microphone, camera, screen).await }).await
    }
    pub async fn change_participant(
        &self,
        target: i64,
        revision: u64,
        actor_revision: u64,
        change: ParticipantChange,
    ) -> Result<(), FfiError> {
        let endpoint = self.0.clone();
        worker(async move {
            endpoint
                .change_participant(target, revision, actor_revision, change)
                .await
        })
        .await
    }
    pub async fn negotiate(&self, offer: String, tracks: Vec<Track>) -> Result<Answer, FfiError> {
        let endpoint = self.0.clone();
        worker(async move { endpoint.negotiate(offer, tracks).await }).await
    }
    pub fn permits_track(&self, mid: String) -> bool {
        self.0.permits_track(&mid)
    }
    pub async fn report_media(&self, mids: Vec<String>) -> Result<(), FfiError> {
        let endpoint = self.0.clone();
        worker(async move { endpoint.report_media(mids).await }).await
    }
    pub async fn list_presentations(&self) -> Result<Vec<Share>, FfiError> {
        let endpoint = self.0.clone();
        worker(async move { endpoint.list_presentations().await }).await
    }
    pub async fn start_presentation(&self, consent: bool) -> Result<String, FfiError> {
        let endpoint = self.0.clone();
        worker(async move { endpoint.start_presentation(consent).await }).await
    }
    pub async fn stop_presentation(&self, id: String) -> Result<(), FfiError> {
        let endpoint = self.0.clone();
        worker(async move { endpoint.stop_presentation(id).await }).await
    }
}
