//! Native protected-store boundary only. Never expose these inputs to application callers.
use super::*;
use crate::ServerTrustFfi;
use std::sync::{Arc, Mutex};
use tinkle_sdk::sending::LegacySlot;

/// Independent, authenticated capture from the original deployment and database.
#[derive(uniffi::Record)]
pub struct ProtectedAuthoredOrigin {
    pub owner: i64,
    pub trust: ServerTrustFfi,
    pub host: String,
    pub port: u16,
    pub wire_epoch: String,
    pub database: String,
    pub incarnation: u64,
}

/// A missing item is never evidence. Only the trusted provider decodes the room envelope.
#[derive(uniffi::Enum)]
pub enum ProtectedAuthoredRecord {
    NeverWritten,
    Room {
        id: String,
        key: String,
        state: String,
        request: Vec<u8>,
        receipt_only: bool,
    },
    Daily {
        request: Vec<u8>,
        receipt_only: bool,
    },
}

/// Each outcome is local; none grants permission to dispatch.
#[derive(uniffi::Enum)]
pub enum AuthoredHandoffReceipt {
    VerifiedFresh,
    Adopted,
    Existing,
    Dismissed,
}

/// One-use captured session. Dropping the handle leaves the durable fence in place.
#[derive(uniffi::Object)]
pub struct AuthoredHandoff(Mutex<Option<LegacySlot>>);

#[uniffi::export(async_runtime = "tokio")]
impl TinkleClient {
    /// Fence the canonical account before requesting any protected evidence.
    pub async fn begin_authored_handoff(
        &self,
        owner: i64,
        peer: TargetSub,
        account: String,
        daily: bool,
    ) -> Result<Arc<AuthoredHandoff>, FfiSendError> {
        let slot = self
            .core_client()
            .sending()
            .legacy_authored_slot(owner, target(peer)?, &account)
            .await?;
        if slot.is_daily() != daily {
            return Err(FfiSendError::InvalidRequest);
        }
        Ok(Arc::new(AuthoredHandoff(Mutex::new(Some(slot)))))
    }
}

#[uniffi::export(async_runtime = "tokio")]
impl AuthoredHandoff {
    /// Commit before conditional native cleanup. Lost acknowledgement requires re-inventory.
    pub async fn commit(
        &self,
        origin: ProtectedAuthoredOrigin,
        record: ProtectedAuthoredRecord,
    ) -> Result<AuthoredHandoffReceipt, FfiSendError> {
        use AuthoredHandoffReceipt as Receipt;
        let slot = self
            .0
            .lock()
            .map_err(|_| FfiSendError::Storage)?
            .take()
            .ok_or(FfiSendError::Conflict)?;
        let trust = origin
            .trust
            .core()
            .map_err(|_| FfiSendError::InvalidRequest)?;
        let proven = slot
            .bind_origin(
                origin.owner,
                &trust,
                (&origin.host, origin.port),
                Some(&origin.wire_epoch),
                (&origin.database, origin.incarnation),
            )
            .await?;
        let (snapshot, inserted) = match record {
            ProtectedAuthoredRecord::NeverWritten => {
                proven.verify_fresh().await?;
                return Ok(Receipt::VerifiedFresh);
            }
            ProtectedAuthoredRecord::Room {
                id,
                key,
                state,
                request,
                receipt_only,
            } => {
                proven
                    .commit(Some((&id, &key, &state)), request, receipt_only)
                    .await?
            }
            ProtectedAuthoredRecord::Daily {
                request,
                receipt_only,
            } => proven.commit(None, request, receipt_only).await?,
        };
        Ok(match snapshot {
            None => Receipt::Dismissed,
            Some(_) if inserted => Receipt::Adopted,
            Some(_) => Receipt::Existing,
        })
    }
}
