//! Typed confirmation boundary. Foreign callers neither generate keys nor resupply retry args.
use super::{worker, GroupMembershipCoordinator};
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
/// Confirmation is bound to the version inspected through this handle.
#[derive(uniffi::Object)]
pub struct GroupManagement(Arc<Management>);

#[uniffi::export(async_runtime = "tokio")]
impl GroupMembershipCoordinator {
    /// Read one version from the protected account database. No media or application RPC.
    pub async fn management(
        &self,
        room_id: i64,
        channel: bool,
        legacy: GroupLegacyCheck,
    ) -> Result<Arc<GroupManagement>, FfiError> {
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
        Ok(Arc::new(GroupManagement(Arc::new(
            self.0.management(room_id, channel, check).await?,
        ))))
    }
}
#[uniffi::export(async_runtime = "tokio")]
impl GroupManagement {
    pub async fn invite_batch(
        &self,
        call_id: i64,
        revision: u64,
        slots: Vec<GroupLegacyCheck>,
    ) -> Result<Vec<i64>, FfiError> {
        let checks = slots
            .into_iter()
            .map(|v| match v {
                GroupLegacyCheck::RoomAndInviteSlotsEmpty { call_id, user_id } => {
                    LegacyCheck::RoomAndInviteSlotsEmpty {
                        call: call_id,
                        user: user_id,
                    }
                }
                _ => LegacyCheck::Unknown,
            })
            .collect();
        let sheet = self.0.clone();
        worker(async move { sheet.invite_batch(call_id, revision, checks).await }).await
    }
    pub async fn recover_invitations(&self) -> Result<Vec<i64>, FfiError> {
        let sheet = self.0.clone();
        worker(async move { sheet.recover_invitations().await }).await
    }
    pub fn has_pending_request(&self) -> bool {
        self.0.pending()
    }
    /// Requires explicit confirmation for this version.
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
        let sheet = self.0.clone();
        Ok(worker(async move { sheet.confirm(cmd).await })
            .await?
            .into())
    }
    /// Explicit recovery only, never an automatic retry.
    /// A pending End only queries its original call. Until a matching newer Ended
    /// snapshot is read, evidence stays pending and no second End is permitted.
    pub async fn recover_request(&self) -> Result<GroupManagementOutcome, FfiError> {
        let sheet = self.0.clone();
        Ok(worker(async move { sheet.recover().await }).await?.into())
    }
}
