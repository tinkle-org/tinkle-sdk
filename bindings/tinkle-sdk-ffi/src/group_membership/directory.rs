use super::*;
use tinkle_sdk::group_membership::directory::*;
use tinkle_sdk::group_membership::{JoinedMember, JoinedRoom};
#[uniffi::remote(Record)]
struct JoinedMember {
    participant_id: i64,
    user_id: i64,
    revision: u64,
    role: i32,
    hand_raised: bool,
    microphone_restricted: bool,
    camera_restricted: bool,
    presentation_restricted: bool,
}
#[uniffi::remote(Record)]
struct JoinedRoom {
    room_id: i64,
    channel: bool,
    call_id: i64,
    participant_id: i64,
    roster_revision: u64,
    members: Vec<JoinedMember>,
}

#[uniffi::remote(Record)]
struct RoomCall {
    call_id: i64,
    revision: u64,
    title: String,
    video: bool,
    scheduled_at: Option<i64>,
    reminder: Option<bool>,
    reminder_revision: Option<u64>,
    join_as_listener: bool,
    allow_presentation: bool,
}
#[uniffi::remote(Record)]
struct LocalRoomCalls {
    revision: i64,
    calls: Option<Vec<RoomCall>>,
}
#[uniffi::remote(Record)]
struct PendingInvitation {
    invitation_id: i64,
    revision: u64,
    inviter_id: i64,
    expires_at: i64,
    call: RoomCall,
}
#[uniffi::remote(Record)]
struct LocalCallInvitations {
    revision: i64,
    invitations: Option<Vec<PendingInvitation>>,
}

#[uniffi::export(async_runtime = "tokio")]
impl TinkleClient {
    pub async fn local_joined_room(
        &self,
        owner: i64,
        call_id: i64,
        participant_id: i64,
    ) -> Result<Option<JoinedRoom>, FfiError> {
        Ok(self
            .core_client()
            .local_joined_room(owner, call_id, participant_id)
            .await?)
    }
    pub async fn local_room_calls(
        &self,
        room_id: i64,
        channel: bool,
    ) -> Result<LocalRoomCalls, FfiError> {
        Ok(self
            .core_client()
            .local_room_calls(room_id, channel)
            .await?)
    }
    pub async fn local_call_invitations(&self) -> Result<LocalCallInvitations, FfiError> {
        Ok(self.core_client().local_call_invitations().await?)
    }
    pub async fn decline_room_invitation(
        &self,
        owner: i64,
        call_id: i64,
        invitation_id: i64,
        invite_revision: u64,
    ) -> Result<(), FfiError> {
        let group = self.core_client().group_membership(owner).await?;
        worker(async move {
            group
                .decline_invitation(call_id, invitation_id, invite_revision)
                .await
        })
        .await
    }
    pub async fn set_room_call_reminder(
        &self,
        owner: i64,
        call_id: i64,
        call_revision: u64,
        reminder_revision: u64,
        enabled: bool,
    ) -> Result<bool, FfiError> {
        let group = self.core_client().group_membership(owner).await?;
        worker(async move {
            group
                .edit_call(
                    call_id,
                    call_revision,
                    Edit::Reminder {
                        revision: reminder_revision,
                        enabled,
                    },
                )
                .await
        })
        .await
    }
    pub async fn set_room_call_title(
        &self,
        owner: i64,
        call_id: i64,
        call_revision: u64,
        title: String,
    ) -> Result<bool, FfiError> {
        let group = self.core_client().group_membership(owner).await?;
        worker(async move {
            group
                .edit_call(call_id, call_revision, Edit::Title(title))
                .await
        })
        .await
    }
    pub async fn set_room_call_settings(
        &self,
        owner: i64,
        call_id: i64,
        call_revision: u64,
        join_as_listener: bool,
        allow_presentation: bool,
    ) -> Result<bool, FfiError> {
        let group = self.core_client().group_membership(owner).await?;
        worker(async move {
            group
                .edit_call(
                    call_id,
                    call_revision,
                    Edit::Settings {
                        join_as_listener,
                        allow_presentation,
                    },
                )
                .await
        })
        .await
    }
}
