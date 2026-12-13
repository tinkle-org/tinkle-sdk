use crate::{ComposerTextResult, FfiError, FfiSendError, TinkleClient};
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
    pub async fn own_dialog(
        &self,
        owner: i64,
        chat: String,
        action: OwnDialogAction,
    ) -> Result<OwnDialogResult, FfiError> {
        let peer = target(&chat)?;
        let c = self.core_client();
        let cmd = match action {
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
    pub async fn composer_send_restored(
        &self,
        owner: i64,
        chat: String,
        basis: String,
        text: String,
    ) -> Result<ComposerTextResult, FfiSendError> {
        let peer = target(&chat).map_err(|_| FfiSendError::InvalidRequest)?;
        Ok(self
            .core_client()
            .send_restored_draft(owner, peer, text, basis)
            .await?
            .into())
    }
}
