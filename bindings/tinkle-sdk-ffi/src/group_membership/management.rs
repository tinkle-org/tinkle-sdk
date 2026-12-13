//! Typed confirmation boundary. Foreign callers neither generate keys nor resupply retry args.
use super::GroupMembershipCoordinator;
use crate::FfiError;
use std::sync::Arc;
use tinkle_sdk::group_membership::management::{Command, LegacyCheck, Management, Outcome};

#[derive(uniffi::Enum)]
pub enum GroupLegacyCheck {
    /// Missing provenance, a present item, a locked store or an undrained writer: no writes.
    QueryOnly,
    RoomSlotEmpty,
    RoomAndInviteSlotsEmpty {
        call_id: i64,
        user_id: i64,
    },
}

#[derive(uniffi::Enum)]
pub enum GroupManagementCommand {
    Create {
        scheduled_ms: Option<i64>,
    },
    Invite {
        call_id: i64,
        revision: u64,
        user_id: i64,
    },
    Start {
        call_id: i64,
        revision: u64,
    },
    ConfirmCancel {
        call_id: i64,
        revision: u64,
    },
    /// Legacy selector: rejects locally without staging or sending End.
    ConfirmEnd {
        call_id: i64,
        revision: u64,
    },
}
#[derive(uniffi::Enum)]
pub enum GroupManagementOutcome {
    Scheduled,
    Live,
    Cancelled,
    Ended,
    Invited { invitation_id: i64 },
}
impl From<Outcome> for GroupManagementOutcome {
    fn from(v: Outcome) -> Self {
        match v {
            Outcome::Scheduled => Self::Scheduled,
            Outcome::Live => Self::Live,
            Outcome::Cancelled => Self::Cancelled,
            Outcome::Ended => Self::Ended,
            Outcome::Invited(invitation_id) => Self::Invited { invitation_id },
        }
    }
}
/// Retain this exact view between inspection and tap; opening a successor is a fresh UI action.
#[derive(uniffi::Object)]
pub struct GroupManagementView(Management);

#[uniffi::export(async_runtime = "tokio")]
impl GroupMembershipCoordinator {
    /// Read one version from the protected account database. No media or application RPC.
    pub async fn management_view(
        &self,
        room_id: i64,
        channel: bool,
        legacy: GroupLegacyCheck,
    ) -> Result<Arc<GroupManagementView>, FfiError> {
        let check = match legacy {
            GroupLegacyCheck::QueryOnly => LegacyCheck::Unknown,
            GroupLegacyCheck::RoomSlotEmpty => LegacyCheck::RoomSlotEmpty,
            GroupLegacyCheck::RoomAndInviteSlotsEmpty { call_id, user_id } => {
                LegacyCheck::RoomAndInviteSlotsEmpty {
                    call: call_id,
                    user: user_id,
                }
            }
        };
        Ok(Arc::new(GroupManagementView(
            self.0.management(room_id, channel, check).await?,
        )))
    }
}
#[uniffi::export(async_runtime = "tokio")]
impl GroupManagementView {
    pub fn has_pending_request(&self) -> bool {
        self.0.pending()
    }
    /// Called only after the user confirms the action on this view.
    pub async fn confirm(
        &self,
        command: GroupManagementCommand,
    ) -> Result<GroupManagementOutcome, FfiError> {
        let cmd = match command {
            GroupManagementCommand::Create { scheduled_ms } => Command::Create { scheduled_ms },
            GroupManagementCommand::Invite {
                call_id,
                revision,
                user_id,
            } => Command::Invite {
                call: call_id,
                revision,
                user: user_id,
            },
            GroupManagementCommand::Start { call_id, revision } => Command::Start {
                call: call_id,
                revision,
            },
            GroupManagementCommand::ConfirmCancel { call_id, revision } => Command::Cancel {
                call: call_id,
                revision,
            },
            GroupManagementCommand::ConfirmEnd { call_id, revision } => Command::End {
                call: call_id,
                revision,
            },
        };
        Ok(self.0.confirm(cmd).await?.into())
    }
    /// Explicit user recovery. Never invoke from reconnect, hydration or render.
    /// A pending End only queries its original call. Until a matching newer Ended
    /// snapshot is read, evidence stays pending and no second End is permitted.
    pub async fn recover_request(&self) -> Result<GroupManagementOutcome, FfiError> {
        Ok(self.0.recover().await?.into())
    }
}
