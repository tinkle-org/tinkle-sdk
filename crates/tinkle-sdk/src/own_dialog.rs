//! Owner-only projection and single-attempt commands. A readback is not a mutation receipt.
use crate::{cache_read::read_db, Client, TinkleError};
use prost::Message;
use sha2::{Digest, Sha256};
use tinkle_sdk_schema::{methods::messagesservice::GET_DIALOGS, proto as p};

pub struct Snapshot {
    pub dialog: p::Dialog,
    pub bot: bool,
    pub basis: Option<String>,
}

/// Owner intents. Pin sets a desired state; space zero selects the default space.
pub enum Command {
    Save { basis: String, text: String },
    Clear { basis: String },
    History { message_id: i64 },
    Thread { root: i64, message_id: i64 },
    Mentions,
    Reactions,
    Pin { pinned: bool },
    MoveToSpace { space_id: i64 },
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

/// Only this shape can round-trip through a plain text edit or restored send.
fn plain_draft(draft: &p::DraftMessage) -> bool {
    draft.entities.is_empty() && draft.reply_to_message_id == 0
}

/// Only comparable within this enrollment, application scope and cache incarnation.
fn basis(
    owner: i64,
    scope: (u64, u64),
    deployment: &str,
    incarnation: Option<u64>,
    target: &str,
    row: &p::Dialog,
) -> Option<String> {
    let (Some(id @ 1..), Some(rev @ 0..)) = (row.draft_dialog_id, row.draft_revision) else {
        return None;
    };
    Some(format!(
        "{:x}",
        Sha256::digest(format!(
            "draft/{deployment}/{owner}/{}/{}/{incarnation:?}/{target}/{id}/{rev}",
            scope.0, scope.1
        ))
    ))
}

fn validate_dialog(d: &p::Dialog) -> Result<(), TinkleError> {
    if d.space_id < 0
        || d.draft_dialog_id.is_some() != d.draft_revision.is_some()
        || d.draft_dialog_id.is_some_and(|id| id <= 0)
        || d.draft_revision.is_some_and(|rev| rev < 0)
        || d.draft.as_ref().is_some_and(|v| v.reply_to_message_id < 0)
    {
        return Err(invalid());
    }
    Ok(())
}

/// Dropping a dispatched future cannot roll back the writer. Wake only the original
/// session's read supervisor if the command did not finish its own repair.
struct RepairOnDrop<'a>(Option<&'a crate::chats::DialogDemand>);

impl Drop for RepairOnDrop<'_> {
    fn drop(&mut self) {
        if let Some(demand) = self.0 {
            demand.hint(&[]);
        }
    }
}

impl Client {
    pub(crate) async fn own_dialog_scope(&self, owner: i64) -> Result<Self, TinkleError> {
        let (epoch, rev) = self.transfer_application_fence()?;
        let generation = self.session_generation()?;
        if self
            .bound_transfer_generation()
            .is_some_and(|bound| !std::sync::Arc::ptr_eq(bound, &generation))
        {
            return Err(crate::cache_read::closed());
        }
        let client = self
            .for_application_scope(epoch, rev)
            .for_session_generation(generation);
        client.verify_dialog_owner(owner).await?;
        client.transfer_application_fence()?;
        Ok(client)
    }

    async fn verify_dialog_owner(&self, owner: i64) -> Result<(), TinkleError> {
        if owner <= 0 || self.principal().await != format!("user:{owner}") {
            return Err(TinkleError::SignedOut);
        }
        if matches!(
            &*self.trust_source.read().await,
            crate::TrustSource::Returning { enrollment, .. } if enrollment.active_user_id == Some(owner)
        ) {
            Ok(())
        } else {
            Err(TinkleError::SignedOut)
        }
    }

    pub(crate) async fn dialog_incarnation(&self, owner: i64) -> Result<Option<u64>, TinkleError> {
        let Some(db) = self.sqlite_storage() else {
            return Ok(None);
        };
        read_db(move || db.cache_principal_incarnation(&format!("user:{owner}")))
            .await
            .map(Some)
    }

    /// The hydration path verifies the cache incarnation and publication revision. Missing a
    /// moving dialog in a live scan is not proof that the server cleared its draft or counts.
    async fn scan_own_dialog(
        &self,
        owner: i64,
        target: p::Target,
        incarnation: Option<u64>,
    ) -> Result<Snapshot, TinkleError> {
        crate::services::validate_target(Some(&target))?;
        let key = crate::client::target_key_of(&target)?;
        let deployment = self.recipient_deployment().await?;
        let generation = self
            .bound_transfer_generation()
            .ok_or(TinkleError::SignedOut)?;
        let revision = generation.dialogs.revision();
        let check = || {
            self.transfer_application_fence()?;
            if !self.session_state.active_on(generation)
                || generation.dialogs.revision() != revision
            {
                return Err(TinkleError::Sync("owner dialog scope changed".into()));
            }
            Ok(())
        };
        let mut scan = crate::chats::DialogScan::default();
        loop {
            check()?;
            let page = self
                .load_dialogs_at_revision(&mut scan, 100, incarnation, revision)
                .await?;
            check()?;
            if let Some(dialog) = page.dialogs.into_iter().find(|d| d.target == Some(target)) {
                validate_dialog(&dialog)?;
                let bot = page.users.iter().any(|u| matches!(&u.user_type,Some(p::user::UserType::Data(d)) if target.kind == Some(p::target::Kind::UserId(d.id)) && d.bot == Some(true)));
                let basis = basis(
                    owner,
                    self.transfer_application_fence()?,
                    &deployment,
                    incarnation,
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

    /// Explicit compatibility refresh. Use `local_own_dialog` for application reads.
    pub async fn load_own_dialog(
        &self,
        owner: i64,
        target: p::Target,
    ) -> Result<Snapshot, TinkleError> {
        let client = self.own_dialog_scope(owner).await?;
        client
            .scan_own_dialog(owner, target, client.dialog_incarnation(owner).await?)
            .await
    }

    /// Compatibility preview, without an edit basis.
    pub async fn cached_own_dialog(
        &self,
        owner: i64,
        target: p::Target,
    ) -> Result<Option<Snapshot>, TinkleError> {
        let mut snapshot = self.local_own_dialog(owner, target).await?;
        if let Some(row) = &mut snapshot {
            row.basis = None;
        }
        Ok(snapshot)
    }

    /// Read only the owner's committed SQLite projection. Missing rows are unknown;
    /// a basis identifies the original pair, not permission to overwrite newer state.
    pub async fn local_own_dialog(
        &self,
        owner: i64,
        target: p::Target,
    ) -> Result<Option<Snapshot>, TinkleError> {
        crate::services::validate_target(Some(&target))?;
        let close = self.read_scope_closed.subscribe();
        let (epoch, rev) = self.transfer_application_fence()?;
        let caller = self.for_application_scope(epoch, rev);
        let principal = format!("user:{owner}");
        let check = || {
            if caller.session_state.denied()
                || caller.retirement.has_pending_loss()
                || caller.is_locally_suspended()
                || close.has_changed().unwrap_or(true)
            {
                return Err(TinkleError::SignedOut);
            }
            caller.cache_read_admission(GET_DIALOGS, &principal)?;
            caller.transfer_application_fence()
        };
        caller.verify_dialog_owner(owner).await?;
        check()?;
        let deployment = caller.recipient_deployment().await?;
        let scope = crate::sending::Scope::capture(&caller)
            .await
            .map_err(|_| TinkleError::Sync("dialog cache unavailable".into()))?;
        check()?;
        let incarnation = scope.cache_incarnation();
        let key = crate::client::target_key_of(&target)?;
        let (kind, id) = match target.kind.ok_or_else(invalid)? {
            p::target::Kind::UserId(id) => ("user", id),
            p::target::Kind::ChatId(id) => ("room", id),
        };
        let (proof, result, user) = scope
            .store(move |db, p, _| {
                let proof = db.capture_dialog_scope(p)?;
                if proof.incarnation() != incarnation {
                    return Err(tinkle_sdk_storage::StorageError::CacheScopeChanged);
                }
                Ok((
                    proof,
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
        let snapshot = if let Some(bytes) = result {
            let dialog = p::Dialog::decode(bytes.as_slice()).map_err(|_| invalid())?;
            if dialog.target != Some(target) {
                return Err(invalid());
            }
            validate_dialog(&dialog)?;
            let user = user
                .map(|u| p::User::decode(u.proto.as_slice()))
                .transpose()
                .map_err(|_| invalid())?;
            let bot = matches!(user.and_then(|u| u.user_type), Some(p::user::UserType::Data(d)) if d.id == id && d.bot == Some(true));
            let basis = basis(
                owner,
                (epoch, rev),
                &deployment,
                Some(incarnation),
                &key,
                &dialog,
            );
            Some(Snapshot { dialog, bot, basis })
        } else {
            None
        };
        #[cfg(test)]
        tests::after_selection().await;
        // Another SQLite handle can replace the draft or peer without wiping the cache.
        let current = scope
            .store(move |db, p, _| Ok(db.capture_dialog_scope(p)? == proof))
            .await
            .map_err(|_| TinkleError::Sync("dialog cache unavailable".into()))?;
        if !current {
            return Err(crate::cache_read::closed());
        }
        check()?;
        Ok(snapshot)
    }

    /// Attempt the mutation once. The optional readback is independent of its outcome.
    pub async fn own_dialog_command(
        &self,
        owner: i64,
        target: p::Target,
        command: Command,
    ) -> Result<Receipt, TinkleError> {
        crate::services::validate_target(Some(&target))?;
        if matches!(command, Command::MoveToSpace { space_id } if space_id < 0) {
            return Err(invalid());
        }
        let client = self.own_dialog_scope(owner).await?;
        let generation = client
            .bound_transfer_generation()
            .ok_or(TinkleError::SignedOut)?;
        let incarnation = client.dialog_incarnation(owner).await?;
        if !client.session_state.active_on(generation) {
            return Err(TinkleError::SignedOut);
        }
        let mut repair = RepairOnDrop(None);
        let writer = if let Some((principal, proof)) = client.message_update_scope().await? {
            if owner != principal || Some(proof.incarnation()) != incarnation {
                return Err(crate::cache_read::closed());
            }
            client.with_command_cache(owner, proof, None)
        } else {
            client.background_clone()
        };
        let api = writer.messages();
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
                if basis.len() != 64 || !basis.bytes().all(|b| b.is_ascii_hexdigit()) {
                    return Err(invalid());
                }
                let current = client
                    .scan_own_dialog(owner, target.ok_or_else(invalid)?, incarnation)
                    .await?;
                if current.basis.as_ref() != Some(&basis) {
                    return Ok(Receipt {
                        outcome: Outcome::Stale,
                        snapshot: Some(current),
                    });
                }
                // Save is never consent to discard structure. Clear is explicit.
                let existing = current.dialog.draft.as_ref();
                if draft.is_some() && existing.is_some_and(|v| !plain_draft(v)) {
                    return Ok(Receipt {
                        outcome: Outcome::Rejected,
                        snapshot: Some(current),
                    });
                }
                repair.0 = Some(&generation.dialogs);
                api.set_draft(p::SetDraftRequest {
                    target,
                    draft,
                    expected_dialog_id: current.dialog.draft_dialog_id,
                    expected_draft_revision: current.dialog.draft_revision,
                })
                .await
                .map(|_| true)
            }
            Command::Pin { pinned } => {
                repair.0 = Some(&generation.dialogs);
                api.set_dialog_pin(p::SetDialogPinRequest { target, pinned })
                    .await
                    .map(|_| true)
            }
            Command::MoveToSpace { space_id } => {
                repair.0 = Some(&generation.dialogs);
                api.move_dialog_to_space(p::MoveDialogToSpaceRequest { target, space_id })
                    .await
                    .map(|_| true)
            }
            Command::Thread { root, message_id } if root == message_id => return Err(invalid()),
            read @ (Command::History { message_id: 1.. }
            | Command::Thread {
                root: 1..,
                message_id: 1..,
            }
            | Command::Mentions
            | Command::Reactions) => {
                client
                    .legacy_read(owner, incarnation, target.ok_or_else(invalid)?, read)
                    .await?
            }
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
                            | syntra_core::ErrorCode::Unauthenticated
                            | syntra_core::ErrorCode::PermissionDenied
                            | syntra_core::ErrorCode::FailedPrecondition
                            | syntra_core::ErrorCode::Aborted
                    ) =>
            {
                Outcome::Rejected
            }
            Err(_) => Outcome::Unconfirmed,
        };
        client.transfer_application_fence()?;
        if client.dialog_incarnation(owner).await? != incarnation {
            return Err(crate::cache_read::closed());
        }
        if matches!(outcome, Outcome::Rejected) {
            repair.0 = None;
        }
        // Even a confirmed command can lack a fresh snapshot. Never manufacture one locally.
        let snapshot = client
            .scan_own_dialog(owner, target.ok_or_else(invalid)?, incarnation)
            .await
            .ok();
        if snapshot.is_some() {
            repair.0 = None;
        }
        if client.dialog_incarnation(owner).await? != incarnation {
            return Err(crate::cache_read::closed());
        }
        client.transfer_application_fence()?;
        if client
            .session_state
            .generation()
            .is_some_and(|current| !std::sync::Arc::ptr_eq(&current, generation))
        {
            return Err(TinkleError::Sync("owner dialog session replaced".into()));
        }
        if !client.session_state.accepts_command_reply(generation) {
            return Ok(Receipt {
                outcome,
                snapshot: None,
            });
        }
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
        let snapshot = client
            .scan_own_dialog(owner, target, client.dialog_incarnation(owner).await?)
            .await?;
        let d = &snapshot.dialog;
        if snapshot.basis.as_ref() != Some(&basis)
            || !d
                .draft
                .as_ref()
                .is_some_and(|v| v.message == text && plain_draft(v))
        {
            return Err(crate::SendError::Conflict);
        }
        let pair = d
            .draft_dialog_id
            .zip(d.draft_revision)
            .ok_or(crate::SendError::Conflict)?;
        client
            .sending()
            .send_immediate_text(target, text, Some(pair))
            .await
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::{session_review_tests::support, Enrollment, Storage, TrustSource};
    use std::sync::Arc;
    use tinkle_sdk_storage::DialogRow;
    use tokio::sync::Notify;

    tokio::task_local! { static HOLD: (Arc<Notify>, Arc<Notify>); }

    pub(super) async fn after_selection() {
        if let Ok((selected, resume)) = HOLD.try_with(Clone::clone) {
            selected.notify_one();
            resume.notified().await;
        }
    }

    #[tokio::test]
    async fn held_own_dialog_rejects_independent_replacement_and_removal() {
        const OWNER: &str = "user:42";
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("dialogs.sqlite");
        let open = || Storage::open(path.to_str().unwrap()).unwrap();
        let writer = open();
        let mut enrollment = Enrollment::new([9; 32], [8; 8], 1).unwrap();
        enrollment.active_user_id = Some(42);
        let c = Client::new_sqlite(
            support::config("127.0.0.1:1".parse().unwrap()),
            TrustSource::Returning {
                trust: support::trust(),
                enrollment,
            },
            Arc::new(open()),
        );
        c.set_principal_user_id(42).await;
        let target = crate::client::parse_target_key("target:room:7").unwrap();
        let row = |rev| DialogRow {
            peer_kind: "room".into(),
            peer_id: 7,
            top_message: 8,
            unread_count: 0,
            read_inbox_max_id: 0,
            read_outbox_max_id: 0,
            pinned: false,
            read_state_pending: false,
            origin_stream: String::new(),
            proto: p::Dialog {
                target: Some(target),
                top_message: 8,
                draft_dialog_id: Some(5),
                draft_revision: Some(rev),
                ..Default::default()
            }
            .encode_to_vec(),
        };
        writer.upsert_dialog(OWNER, &row(1)).unwrap();
        for rev in [1, 2] {
            let current = c.local_own_dialog(42, target).await.unwrap().unwrap();
            assert_eq!(current.dialog.draft_revision, Some(rev));
            assert!(current.basis.is_some());
            let proof = writer.capture_dialog_scope(OWNER).unwrap();
            let gates = (Arc::new(Notify::new()), Arc::new(Notify::new()));
            let read = HOLD.scope(gates.clone(), c.local_own_dialog(42, target));
            tokio::pin!(read);
            tokio::select! {
                _ = gates.0.notified() => {},
                _ = &mut read => panic!("dialog escaped selection"),
            }
            if rev == 1 {
                writer.upsert_dialog(OWNER, &row(2)).unwrap();
            } else {
                writer
                    .confirm_dialog_absences(OWNER, &[("room".into(), 7)], &proof)
                    .unwrap();
            }
            assert_eq!(
                writer.cache_principal_incarnation(OWNER).unwrap(),
                proof.incarnation()
            );
            gates.1.notify_one();
            assert!(matches!(read.await, Err(TinkleError::Sync(_))));
        }
        assert!(c.local_own_dialog(42, target).await.unwrap().is_none());
    }
}
