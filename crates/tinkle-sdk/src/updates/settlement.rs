//! A sender receipt identifies the original command, not a version of its body.
use super::*;
use std::collections::BTreeMap;
use tinkle_sdk_schema::methods::messagesservice::{SEND_MEDIA, SEND_MESSAGE};
use tinkle_sdk_storage::{OutgoingJob, StorageError::IntentConflict};

#[path = "settlement/recovery.rs"]
mod recovery;
pub(super) use recovery::Requests;

impl Client {
    /// Only a live notification or a validated command may supply these identities.
    /// Withdrawal-only fallback paths must never promote a rejected reply.
    pub(crate) async fn apply_sender_receipts(
        &self,
        scope: Option<&(i64, tinkle_sdk_storage::DialogCacheFence)>,
        entries: &[p::Update],
    ) {
        let Some((owner, proof)) = scope else { return };
        let mut receipts = None;
        for entry in entries {
            let Some(p::update::Change::MessageAccepted(a)) = &entry.change else {
                continue;
            };
            let Ok(target) = key(a.target) else { return };
            if receipts
                .get_or_insert_with(|| Acceptances::new(self.cloud_namespace.clone(), receipt))
                .insert(target, a.idempotency_key, a.message_id)
                .is_err()
            {
                // Never pick one of two contradictory siblings.
                return;
            }
        }
        let Some(mut receipts) = receipts else { return };
        let Ok(prefix) = Requests::sender_prefix(self, *owner).await else {
            return;
        };
        let caller = self.background_clone();
        let (owner, proof) = (*owner, proof.clone());
        let _ = self
            .cloud_db(move |db| {
                Requests::check_receipts(
                    db,
                    &format!("user:{owner}"),
                    proof.incarnation(),
                    &caller.cloud_namespace,
                    &prefix,
                    &mut receipts,
                )?;
                proof.settle_sender_receipts(db, owner, &receipts, || {
                    caller.check_owner_read(Some(owner)).is_ok()
                })
            })
            .await;
    }
}

/// Pure callback under the page transaction. Never infer the key from a job name,
/// or synthesize a scheduled result, file status, album mapping or message body.
pub(super) fn receipt(
    job: &OutgoingJob,
    ids: &BTreeMap<i64, i64>,
) -> Result<Option<(i64, Vec<u8>)>, StorageError> {
    use p::media_source::Media;
    let bytes = job.payload.as_slice();
    let (target, idempotency_key) = match job.method.as_str() {
        SEND_MESSAGE => {
            let req = p::SendMessageRequest::decode(bytes).map_err(|_| IntentConflict)?;
            if req.schedule_date.is_some() || !ids.contains_key(&req.idempotency_key) {
                return Ok(None);
            }
            crate::services::validate_send(&req).map_err(|_| IntentConflict)?;
            if req.encode_to_vec() != bytes {
                return Err(IntentConflict);
            }
            (req.target, req.idempotency_key)
        }
        SEND_MEDIA => {
            let req = p::SendMediaRequest::decode(bytes).map_err(|_| IntentConflict)?;
            if req.schedule_date.is_some() || !ids.contains_key(&req.idempotency_key) {
                return Ok(None);
            }
            crate::services::validate_send_media(&req).map_err(|_| IntentConflict)?;
            if req.encode_to_vec() != bytes
                || !matches!(
                    req.media.and_then(|m| m.media),
                    Some(Media::Poll(_) | Media::Geo(_) | Media::Contact(_))
                )
            {
                return Err(IntentConflict);
            }
            (req.target, req.idempotency_key)
        }
        _ => return Ok(None),
    };
    if key(target).map_err(|_| IntentConflict)? != job.target_key {
        return Err(IntentConflict);
    }
    let accepted = p::MessageAccepted {
        target,
        idempotency_key,
        message_id: *ids.get(&idempotency_key).ok_or(IntentConflict)?,
    };
    let updates = vec![p::Update {
        change: Some(p::update::Change::MessageAccepted(accepted)),
    }];
    let response = if job.method == SEND_MESSAGE {
        let old = p::SendMessageResponse::decode(&*job.response).map_err(|_| IntentConflict)?;
        check_identity(accepted, old.message, &old.updates)?;
        p::SendMessageResponse {
            updates,
            ..Default::default()
        }
        .encode_to_vec()
    } else {
        let old = p::SendMediaResponse::decode(&*job.response).map_err(|_| IntentConflict)?;
        check_identity(accepted, old.message, &old.updates)?;
        p::SendMediaResponse {
            updates,
            ..Default::default()
        }
        .encode_to_vec()
    };
    Ok(Some((idempotency_key, response)))
}

/// A contradictory replay cannot replace a previously disclosed ID or richer reply.
fn check_identity(
    accepted: p::MessageAccepted,
    body: Option<p::Message>,
    updates: &[p::Update],
) -> Result<(), StorageError> {
    if body.is_some_and(|m| m.target != accepted.target || m.message_id != accepted.message_id)
        || updates.iter().any(
            |u| matches!(&u.change, Some(p::update::Change::MessageAccepted(a)) if a != &accepted),
        )
    {
        return Err(IntentConflict);
    }
    Ok(())
}
