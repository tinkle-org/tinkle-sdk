use crate::{FfiError, FfiSendError, TextSendResult, TinkleClient};
use tinkle_sdk::own_dialog::{Command, Outcome, Snapshot};

#[derive(uniffi::Record)]
pub struct OwnDialogSnapshot {
    pub draft: Option<String>,
    pub basis: Option<String>,
    pub plain: bool,
    pub unread: i32,
    pub inbox: i64,
    pub outbox: Option<i64>,
    pub mentions: Option<i64>,
    pub reactions: Option<i64>,
    pub space: i64,
    pub pinned: bool,
    pub bot: bool,
}
impl From<Snapshot> for OwnDialogSnapshot {
    fn from(s: Snapshot) -> Self {
        let d = s.dialog;
        Self {
            plain: d
                .draft
                .as_ref()
                .is_some_and(|v| v.entities.is_empty() && v.reply_to_message_id == 0),
            draft: d.draft.map(|v| v.message),
            basis: s.basis,
            unread: d.unread_count,
            inbox: d.read_inbox_max_id,
            outbox: d.read_outbox_max_id,
            mentions: d.unread_mention_count,
            reactions: d.unread_reaction_count,
            space: d.space_id,
            pinned: d.pinned,
            bot: s.bot,
        }
    }
}
/// Local reads SQLite with an optional edit basis. Cached omits it; Load is an
/// explicit legacy refresh. Pin sets the desired state; space zero is default.
#[derive(uniffi::Enum)]
pub enum OwnDialogAction {
    Cached,
    Load,
    Save { basis: String, text: String },
    Clear { basis: String },
    History { message_id: i64 },
    Thread { root: i64, message_id: i64 },
    Mentions,
    Reactions,
    Local,
    Pin { pinned: bool },
    MoveToSpace { space_id: i64 },
}
#[derive(uniffi::Enum)]
pub enum OwnDialogDisposition {
    Observed,
    Confirmed,
    Rejected,
    Unconfirmed,
    Stale,
}
#[derive(uniffi::Record)]
pub struct OwnDialogResult {
    pub disposition: OwnDialogDisposition,
    pub snapshot: Option<OwnDialogSnapshot>,
}

pub(crate) fn target(chat: &str) -> Result<tinkle_sdk_schema::proto::Target, FfiError> {
    let (kind, id) = chat
        .split_once(':')
        .ok_or_else(|| FfiError::Codec("invalid conversation".into()))?;
    let n = id
        .parse::<i64>()
        .ok()
        .filter(|n| n.to_string() == id && matches!(kind, "room" | "user"))
        .ok_or_else(|| FfiError::Codec("invalid conversation".into()))?;
    tinkle_sdk_schema::sync::target_from_parts(kind, n)
        .map_err(|_| FfiError::Codec("invalid conversation".into()))
}
#[uniffi::export(async_runtime = "tokio")]
impl TinkleClient {
    /// Read an owner projection or submit a single explicit command. A readback
    /// does not turn an unconfirmed mutation into a confirmed one.
    pub async fn own_dialog(
        &self,
        owner: i64,
        chat: String,
        action: OwnDialogAction,
    ) -> Result<OwnDialogResult, FfiError> {
        let peer = target(&chat)?;
        let c = self.core_client();
        let cmd = match action {
            OwnDialogAction::Local => {
                return Ok(OwnDialogResult {
                    disposition: OwnDialogDisposition::Observed,
                    snapshot: c.local_own_dialog(owner, peer).await?.map(Into::into),
                })
            }
            OwnDialogAction::Cached => {
                return Ok(OwnDialogResult {
                    disposition: OwnDialogDisposition::Observed,
                    snapshot: c.cached_own_dialog(owner, peer).await?.map(Into::into),
                })
            }
            OwnDialogAction::Load => {
                return Ok(OwnDialogResult {
                    disposition: OwnDialogDisposition::Observed,
                    snapshot: Some(c.load_own_dialog(owner, peer).await?.into()),
                })
            }
            OwnDialogAction::Save { basis, text } => Command::Save { basis, text },
            OwnDialogAction::Clear { basis } => Command::Clear { basis },
            OwnDialogAction::Pin { pinned } => Command::Pin { pinned },
            OwnDialogAction::MoveToSpace { space_id } => Command::MoveToSpace { space_id },
            OwnDialogAction::History { message_id } => Command::History { message_id },
            OwnDialogAction::Thread { root, message_id } => Command::Thread { root, message_id },
            OwnDialogAction::Mentions => Command::Mentions,
            OwnDialogAction::Reactions => Command::Reactions,
        };
        let r = c.own_dialog_command(owner, peer, cmd).await?;
        Ok(OwnDialogResult {
            disposition: match r.outcome {
                Outcome::Confirmed => OwnDialogDisposition::Confirmed,
                Outcome::Unconfirmed => OwnDialogDisposition::Unconfirmed,
                Outcome::Stale => OwnDialogDisposition::Stale,
                Outcome::Rejected => OwnDialogDisposition::Rejected,
            },
            snapshot: r.snapshot.map(Into::into),
        })
    }
    pub async fn send_restored(
        &self,
        owner: i64,
        chat: String,
        basis: String,
        text: String,
    ) -> Result<TextSendResult, FfiSendError> {
        let peer = target(&chat).map_err(|_| FfiSendError::InvalidRequest)?;
        Ok(self
            .core_client()
            .send_restored_draft(owner, peer, text, basis)
            .await?
            .into())
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[tokio::test]
    async fn own_dialog_actions_validate_before_transport() {
        let c = crate::client::disconnected_test_client();
        for action in [
            OwnDialogAction::Local,
            OwnDialogAction::Pin { pinned: false },
            OwnDialogAction::MoveToSpace { space_id: 0 },
        ] {
            assert!(matches!(
                c.own_dialog(42, "room:07".into(), action).await,
                Err(FfiError::Codec(_))
            ));
        }
        let invalid = OwnDialogAction::MoveToSpace { space_id: -1 };
        assert!(matches!(
            c.own_dialog(42, "room:7".into(), invalid).await,
            Err(FfiError::Codec(_))
        ));
        assert!(c
            .own_dialog(42, "user:7".into(), OwnDialogAction::Local)
            .await
            .is_err());
    }

    #[test]
    fn initialized_empty_draft_retains_opaque_basis_and_exact_placement() {
        let snapshot = OwnDialogSnapshot::from(Snapshot {
            dialog: tinkle_sdk_schema::proto::Dialog {
                draft_dialog_id: Some(1),
                draft_revision: Some(0),
                space_id: i64::MAX,
                pinned: true,
                ..Default::default()
            },
            basis: Some("opaque".into()),
            bot: false,
        });
        assert_eq!(snapshot.basis.as_deref(), Some("opaque"));
        assert!(snapshot.draft.is_none());
        assert!(snapshot.pinned);
        assert_eq!(snapshot.space, i64::MAX);
    }
}
