//! Owner-only projection and single-attempt commands. A readback is not a mutation receipt.
use crate::{Client, TinkleError};
use sha2::{Digest, Sha256};
use tinkle_sdk_schema::proto as p;

pub struct Snapshot {
    pub dialog: p::Dialog,
    pub bot: bool,
    pub basis: Option<String>,
}

pub enum Command {
    Save { basis: String, text: String },
    Clear { basis: String },
    History { message_id: i64 },
    Thread { root: i64, message_id: i64 },
    Mentions,
    Reactions,
}

pub enum Outcome {
    Confirmed,
    Rejected,
    Unconfirmed,
    Stale,
}
pub struct Receipt {
    pub outcome: Outcome,
    pub snapshot: Option<Snapshot>,
}

fn invalid() -> TinkleError {
    TinkleError::Codec("invalid dialog command".into())
}

/// Bind the editor's displayed version without handing its source tokens to the UI.
fn basis(
    owner: i64,
    scope: (u64, u64),
    namespace: &str,
    target: &str,
    row: &p::Dialog,
) -> Option<String> {
    let (Some(id @ 1..), Some(rev @ 0..)) = (row.draft_dialog_id, row.draft_revision) else {
        return None;
    };
    Some(format!(
        "{:x}",
        Sha256::digest(format!(
            "{namespace}/{owner}/{}/{}/{target}/{id}/{rev}",
            scope.0, scope.1
        ))
    ))
}

impl Client {
    pub(crate) async fn own_dialog_scope(&self, owner: i64) -> Result<Self, TinkleError> {
        let (epoch, rev) = self.transfer_application_fence()?;
        let client = self
            .for_application_scope(epoch, rev)
            .for_session_generation(self.session_generation()?);
        if owner <= 0
            || client.principal().await != format!("user:{owner}")
            || !matches!(&*client.trust_source.read().await,crate::TrustSource::Returning {enrollment,..} if enrollment.active_user_id == Some(owner))
        {
            return Err(TinkleError::SignedOut);
        }
        client.transfer_application_fence()?;
        Ok(client)
    }

    /// The hydration path verifies the cache incarnation and publication revision. Missing a
    /// moving dialog in a live scan is not proof that the server cleared its draft or counts.
    async fn scan_own_dialog(
        &self,
        owner: i64,
        target: p::Target,
    ) -> Result<Snapshot, TinkleError> {
        crate::services::validate_target(Some(&target))?;
        let key = crate::client::target_key_of(&target)?;
        let namespace = self.enrollment_trust().await.outbox_namespace();
        let generation = self
            .bound_transfer_generation()
            .ok_or(TinkleError::SignedOut)?;
        let revision = generation.dialogs.revision();
        let incarnation = if let Some(db) = self.sqlite_storage() {
            let principal = format!("user:{owner}");
            Some(crate::views::read_db(move || db.cache_principal_incarnation(&principal)).await?)
        } else {
            None
        };
        let check = || {
            self.transfer_application_fence()?;
            if !self.session_state.active_on(generation)
                || generation.dialogs.revision() != revision
            {
                return Err(TinkleError::Sync("owner dialog scope changed".into()));
            }
            Ok(())
        };
        let mut scan = crate::views::DialogScan::default();
        loop {
            check()?;
            let page = self
                .load_dialogs_at_revision(&mut scan, 100, incarnation, revision)
                .await?;
            check()?;
            if let Some(dialog) = page.dialogs.into_iter().find(|d| d.target == Some(target)) {
                let bot = page.users.iter().any(|u| matches!(&u.user_type,Some(p::user::UserType::Data(d)) if target.kind == Some(p::target::Kind::UserId(d.id)) && d.bot == Some(true)));
                let basis = basis(
                    owner,
                    self.transfer_application_fence()?,
                    &namespace,
                    &key,
                    &dialog,
                );
                return Ok(Snapshot { dialog, bot, basis });
            }
            if !scan.more() {
                break;
            }
        }
        Err(TinkleError::Sync("owner dialog unavailable".into()))
    }

    pub async fn load_own_dialog(
        &self,
        owner: i64,
        target: p::Target,
    ) -> Result<Snapshot, TinkleError> {
        self.own_dialog_scope(owner)
            .await?
            .scan_own_dialog(owner, target)
            .await
    }

    /// Read the last authorized snapshot without a dial or command. Never grants draft write
    /// authority: a fresh scan and the server's original pair are required before writing.
    pub async fn cached_own_dialog(
        &self,
        owner: i64,
        target: p::Target,
    ) -> Result<Option<Snapshot>, TinkleError> {
        use prost::Message;
        crate::services::validate_target(Some(&target))?;
        let (epoch, rev) = self.transfer_application_fence()?;
        let caller = self.for_application_scope(epoch, rev);
        if caller.principal().await != format!("user:{owner}")
            || !matches!(&*caller.trust_source.read().await,crate::TrustSource::Returning{enrollment,..} if enrollment.active_user_id==Some(owner))
        {
            return Err(TinkleError::SignedOut);
        }
        let scope = crate::sending::Scope::capture(&caller)
            .await
            .map_err(|_| TinkleError::Sync("dialog cache unavailable".into()))?;
        caller.transfer_application_fence()?;
        let (kind, id) = match target.kind.ok_or_else(invalid)? {
            p::target::Kind::UserId(id) => ("user", id),
            p::target::Kind::ChatId(id) => ("room", id),
        };
        let (result, user) = scope
            .store(move |db, p, _| {
                Ok((
                    db.own_dialog_proto(p, kind, id)?,
                    if kind == "user" {
                        db.get_user(p, id)?
                    } else {
                        None
                    },
                ))
            })
            .await
            .map_err(|_| TinkleError::Sync("dialog cache unavailable".into()))?;
        caller.transfer_application_fence()?;
        result.map(|bytes| {
            let dialog=p::Dialog::decode(bytes.as_slice()).map_err(|_|invalid())?;
            if dialog.target!=Some(target){return Err(invalid());}
            let user=user.map(|u|p::User::decode(u.proto.as_slice())).transpose().map_err(|_|invalid())?;
            let bot=matches!(user.and_then(|u|u.user_type),Some(p::user::UserType::Data(d)) if d.id==id && d.bot==Some(true));
            Ok(Snapshot{dialog,bot,basis:None})
        }).transpose()
    }

    pub async fn own_dialog_command(
        &self,
        owner: i64,
        target: p::Target,
        command: Command,
    ) -> Result<Receipt, TinkleError> {
        crate::services::validate_target(Some(&target))?;
        let client = self.own_dialog_scope(owner).await?;
        let api = client.messages();
        let target = Some(target);
        let result = match command {
            Command::Save { .. } | Command::Clear { .. } => {
                let (basis, draft) = match command {
                    Command::Save { basis, text }
                        if !text.trim().is_empty() && text.len() <= 262144 =>
                    {
                        (
                            basis,
                            Some(p::DraftMessage {
                                message: text,
                                ..Default::default()
                            }),
                        )
                    }
                    Command::Clear { basis } => (basis, None),
                    _ => return Err(invalid()),
                };
                let current = client
                    .scan_own_dialog(owner, target.ok_or_else(invalid)?)
                    .await?;
                if current.basis.as_ref() != Some(&basis) {
                    return Ok(Receipt {
                        outcome: Outcome::Stale,
                        snapshot: Some(current),
                    });
                }
                api.set_draft(p::SetDraftRequest {
                    target,
                    draft,
                    expected_dialog_id: current.dialog.draft_dialog_id,
                    expected_draft_revision: current.dialog.draft_revision,
                })
                .await
                .map(|_| true)
            }
            Command::History {
                message_id: id @ 1..,
            } => api
                .mark_history_read(p::MarkHistoryReadRequest { target, max_id: id })
                .await
                .map(|r| r.success),
            Command::Thread {
                root: root @ 1..,
                message_id: id @ 1..,
            } => api
                .read_thread(p::ReadThreadRequest {
                    target,
                    thread_root_id: root,
                    read_max_id: id,
                })
                .await
                .map(|r| r.success),
            Command::Mentions => api
                .read_mentions(p::ReadMentionsRequest {
                    target,
                    ..Default::default()
                })
                .await
                .map(|r| r.success),
            Command::Reactions => api
                .read_reactions(p::ReadReactionsRequest {
                    target,
                    ..Default::default()
                })
                .await
                .map(|r| r.success),
            _ => return Err(invalid()),
        };
        let outcome = match result {
            Ok(true) => Outcome::Confirmed,
            Ok(false) => Outcome::Rejected,
            Err(TinkleError::Syntra(ref e))
                if !e.is_unknown_outcome()
                    && matches!(
                        e.code(),
                        syntra_core::ErrorCode::InvalidArgument
                            | syntra_core::ErrorCode::PermissionDenied
                            | syntra_core::ErrorCode::FailedPrecondition
                            | syntra_core::ErrorCode::Aborted
                    ) =>
            {
                Outcome::Rejected
            }
            Err(_) => Outcome::Unconfirmed,
        };
        // Even a confirmed command can lack a fresh snapshot. Never manufacture one locally.
        let snapshot = client
            .scan_own_dialog(owner, target.ok_or_else(invalid)?)
            .await
            .ok();
        client.transfer_application_fence()?;
        Ok(Receipt { outcome, snapshot })
    }

    pub async fn send_restored_draft(
        &self,
        owner: i64,
        target: p::Target,
        text: String,
        basis: String,
    ) -> Result<crate::sending::TextResult, crate::SendError> {
        let client = self.own_dialog_scope(owner).await?;
        let snapshot = client.scan_own_dialog(owner, target).await?;
        let d = &snapshot.dialog;
        if snapshot.basis.as_ref() != Some(&basis)
            || !d.draft.as_ref().is_some_and(|v| {
                v.message == text && v.entities.is_empty() && v.reply_to_message_id == 0
            })
        {
            return Err(crate::SendError::Conflict);
        }
        let pair = d
            .draft_dialog_id
            .zip(d.draft_revision)
            .ok_or(crate::SendError::Conflict)?;
        client
            .sending()
            .compose_text(target, text, Some(pair))
            .await
    }
}
