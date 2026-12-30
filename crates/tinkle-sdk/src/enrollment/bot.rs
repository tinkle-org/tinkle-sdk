//! Bot-only protected namespace. The inner records share device enrollment's
//! parser; the outer tag prevents importing a human operation or ACTIVE slot.
use super::*;
use crate::{
    authorization::Authorization,
    bot_runtime::{transport::Transport, BotError},
    ClientConfig,
};
use proto::DeviceEnrollmentState::Active;
use sha2::{Digest, Sha256};
use tinkle_sdk_schema::methods::{authservice as auth, connectionservice as conn};

pub(crate) mod inbox;

/// One atomic snapshot of a dedicated, host-protected bot installation.
/// A cleared slot retains its revision. Never recycle revisions, even on restart.
pub struct BotSnapshot {
    /// Monotonic compare-and-swap version, initially zero.
    pub revision: u64,
    /// Opaque, secret-bearing SDK record, or None for an empty namespace.
    pub record: Option<SecretBlob>,
}

/// Host-owned encrypted storage for **one** bot runtime, separate from human
/// enrollment, app SQLite, logs, backups and JS. Enforce exclusive runtime
/// ownership across processes for the host's entire lifetime, including any
/// outstanding writes after cancellation. Return only after durable, atomic replacement
/// of the exact revision with revision + 1 (including on erase). Reject stale
/// writes even if the waiting future timed out or was dropped. Reads must be
/// linearizable. The SDK bounds each callback to ten seconds.
#[async_trait]
pub trait BotStore: Send + Sync {
    /// Return a shared, initially live token only while this exact revision
    /// owns the protected inbox. Cancel it before replacement, rotation or
    /// release, including during a blocked commit. Without this fence only
    /// enrollment and individual bot commands are available.
    fn inbox_retirement(&self, _revision: u64) -> Option<crate::CancelToken> {
        None
    }

    /// Read the current slot and version in the same transaction.
    async fn load(&self) -> Result<BotSnapshot, SecureStoreError>;
    /// Compare, replace and advance; errors include conflicts and ambiguous writes.
    async fn replace(
        &self,
        expected: u64,
        record: Option<&SecretBlob>,
    ) -> Result<(), SecureStoreError>;
}

/// Opaque, single-use token input. Never used by recovery, activation or Returning.
pub struct BotToken(Zeroizing<String>);

impl BotToken {
    /// Take ownership without trimming or normalizing the credential.
    pub fn new(value: String) -> Result<Self, BotError> {
        let value = Zeroizing::new(value);
        if value.is_empty() || value.len() > 256 * 1024 {
            return Err(BotError::Invalid);
        }
        Ok(Self(value))
    }

    // Only a local retry consistency check. Never transmitted as a credential.
    fn binding(&self, id: &str) -> [u8; 32] {
        let mut digest = Sha256::new();
        digest.update(id.as_bytes());
        digest.update(self.0.as_bytes());
        digest.finalize().into()
    }
}

/// Secret-free checkpoint. Staged material cannot authorize application calls.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum BotCheckpoint {
    /// Durable operation, uncertain delivery. Resume without the token.
    Pending,
    /// Candidate acknowledged by protected storage. Activation is retryable.
    Staged,
    /// Durable ACTIVE record; not evidence of a live Returning connection.
    Active,
}

const PREFIX: &[u8] = b"TINKLE-BOT-1";
const STORE_TIMEOUT: Duration = Duration::from_secs(10);

struct Slot {
    current: Record,
    // Keep the prior ACTIVE key through a rotation until activation is durable.
    previous: Option<Record>,
    // Sign-in retries only; a rotation never accepts a token.
    token_binding: Zeroizing<[u8; 32]>,
}

impl Slot {
    fn checkpoint(&self) -> BotCheckpoint {
        match &self.current.status {
            None => BotCheckpoint::Pending,
            Some(s) if s.state == Active as i32 => BotCheckpoint::Active,
            Some(_) => BotCheckpoint::Staged,
        }
    }

    fn encode(&self) -> Result<SecretBlob, BotError> {
        let current = self.current.encode().map_err(|_| BotError::Storage)?;
        let previous = self
            .previous
            .as_ref()
            .map(Record::encode)
            .transpose()
            .map_err(|_| BotError::Storage)?;
        let mut out = Zeroizing::new(Vec::with_capacity(8256));
        out.extend_from_slice(PREFIX);
        out.extend_from_slice(self.token_binding.as_slice());
        out.extend_from_slice(&(current.expose_secret().len() as u32).to_be_bytes());
        out.extend_from_slice(current.expose_secret());
        if let Some(old) = previous {
            out.extend_from_slice(old.expose_secret());
        }
        Ok(SecretBlob(out))
    }

    fn decode(
        blob: SecretBlob,
        trust: &ServerTrust,
        epoch: &EnrollmentEpoch,
    ) -> Result<Self, TinkleError> {
        let bytes = blob
            .expose_secret()
            .strip_prefix(PREFIX)
            .ok_or_else(invalid)?;
        let (binding, bytes) = bytes.split_at_checked(32).ok_or_else(invalid)?;
        let (length, bytes) = bytes.split_at_checked(4).ok_or_else(invalid)?;
        let len = u32::from_be_bytes(length.try_into().map_err(|_| invalid())?) as usize;
        let (current, previous) = bytes.split_at_checked(len).ok_or_else(invalid)?;
        // Expired records remain usable for negative evidence, never for admission.
        let parse = |input: &[u8]| -> Result<Record, TinkleError> {
            if input.len() > 4096 {
                return Err(invalid());
            }
            let parsed = ParsedRecord::decode(&SecretBlob::new(input.to_vec()))?;
            if &parsed.trust != trust {
                return Err(invalid());
            }
            Record::retained(parsed, epoch)
        };
        let slot = Self {
            current: parse(current)?,
            previous: (!previous.is_empty())
                .then(|| parse(previous))
                .transpose()?,
            token_binding: Zeroizing::new(binding.try_into().map_err(|_| invalid())?),
        };
        if let Some(old) = &slot.previous {
            if old.status.as_ref().is_none_or(|s| s.state != Active as i32)
                || slot.checkpoint() == BotCheckpoint::Active
                || old.operation_id == slot.current.operation_id
                || *slot.token_binding != [0; 32]
            {
                return Err(invalid());
            }
            if slot.current.status.is_some() {
                slot.check_rotation(&slot.current)?;
            }
        }
        Ok(slot)
    }

    fn check_rotation(&self, candidate: &Record) -> Result<(), TinkleError> {
        if let Some(previous) = &self.previous {
            let old = previous.status.as_ref().ok_or_else(invalid)?;
            let next = candidate.status.as_ref().ok_or_else(invalid)?;
            if next.session_id != old.session_id
                || next.user_id != old.user_id
                || next.account_auth_epoch != old.account_auth_epoch
                || next.enrollment_epoch <= old.enrollment_epoch
                || next.handle == old.handle
                || candidate.key.as_ref().ok_or_else(invalid)?.snapshot()?
                    == previous.key.as_ref().ok_or_else(invalid)?.snapshot()?
            {
                return Err(invalid());
            }
        }
        Ok(())
    }

    /// Recovery or an exact retry may advance state, never substitute a tuple or key.
    fn accept(
        &mut self,
        epoch: &EnrollmentEpoch,
        delivery: proto::DeviceEnrollment,
        resume: bool,
    ) -> Result<(), TinkleError> {
        let next = self.current.accept(epoch, delivery, resume)?;
        let status = next.status.as_ref().ok_or_else(invalid)?;
        self.check_rotation(&next)?;
        if let Some(old) = &self.current.status {
            let mut expected = old.clone();
            expected.state = status.state;
            if expected != *status
                || self.current.key.as_ref().ok_or_else(invalid)?.snapshot()?
                    != next.key.as_ref().ok_or_else(invalid)?.snapshot()?
            {
                return Err(invalid());
            }
        }
        self.current = next;
        if self.checkpoint() == BotCheckpoint::Active {
            self.previous = None;
            self.token_binding.zeroize();
        }
        Ok(())
    }
}

/// Exclusive, headless Rust bot installation. No Client, app cache, supervisor,
/// push, notification projection, human service facade or raw RPC escape hatch.
/// Use `sign_in_bot` → `activate` on first use. After interruption inspect
/// `checkpoint`: `resume` uncertain delivery, `activate` staged material or
/// `restore` ACTIVE material. Always `close` before releasing host ownership.
///
/// Request staging uses zeroizing owners until handoff to Syntra's owned
/// `Vec<u8>` RPC API. Syntra's request and serialized frame buffers are
/// outside this SDK's zeroization guarantee.
pub struct BotHost {
    config: ClientConfig,
    trust: ServerTrust,
    epoch: EnrollmentEpoch,
    store: Arc<dyn BotStore>,
    transport: Transport,
    admitted: Option<(u64, DeviceEnrollmentStatus)>,
    inbox_claims: inbox::Claims,
}

impl BotHost {
    /// Validate host-provisioned route and exact public pin before any I/O.
    pub fn new(
        config: ClientConfig,
        trust: ServerTrust,
        store: Arc<dyn BotStore>,
    ) -> Result<Self, BotError> {
        config.validate().map_err(|_| BotError::Invalid)?;
        trust.validate().map_err(|_| BotError::Invalid)?;
        let epoch = Authorization::with_session(
            &TrustSource::Bootstrap(trust.clone()),
            crate::session::SessionCoordinator::new(false),
        )
        .generation()
        .map_err(|_| BotError::Invalid)?;
        Ok(Self {
            config,
            trust,
            epoch,
            store,
            transport: Transport::default(),
            admitted: None,
            inbox_claims: inbox::Claims::default(),
        })
    }

    async fn snapshot(&self) -> Result<BotSnapshot, BotError> {
        tokio::time::timeout(STORE_TIMEOUT, self.store.load())
            .await
            .map_err(|_| BotError::Storage)?
            .map_err(|_| BotError::Storage)
    }

    async fn load(&self) -> Result<(u64, Option<Slot>), BotError> {
        let snapshot = self.snapshot().await?;
        let slot = snapshot
            .record
            .map(|b| Slot::decode(b, &self.trust, &self.epoch))
            .transpose()
            .map_err(|_| BotError::Storage)?;
        Ok((snapshot.revision, slot))
    }

    async fn save(&self, version: u64, slot: Option<&Slot>) -> Result<u64, BotError> {
        let next = version.checked_add(1).ok_or(BotError::Storage)?;
        let bytes = slot.map(Slot::encode).transpose()?;
        tokio::time::timeout(STORE_TIMEOUT, self.store.replace(version, bytes.as_ref()))
            .await
            .map_err(|_| BotError::Storage)?
            .map_err(|_| BotError::Storage)?;
        Ok(next)
    }

    async fn current(&self, version: u64) -> Result<(), BotError> {
        let snapshot = self.snapshot().await?;
        if snapshot.revision != version || snapshot.record.is_none() {
            return Err(BotError::Storage);
        }
        Ok(())
    }

    /// Inspect durable progress after cancellation or an ambiguous host write.
    pub async fn checkpoint(&self) -> Result<Option<BotCheckpoint>, BotError> {
        Ok(self.load().await?.1.map(|slot| slot.checkpoint()))
    }

    /// Withdraw admission synchronously on first poll. Retry if shutdown is
    /// incomplete; the retained transport must join before any subsequent dial.
    /// Report a retained inbox claim failure if the transport joined.
    pub async fn close(&mut self) -> Result<(), BotError> {
        self.admitted = None;
        let transport = self.transport.close().await;
        let claim = self.inbox_claims.finish().await;
        transport.and(claim.map(drop))
    }

    async fn bootstrap(&mut self, version: u64) -> Result<(), BotError> {
        self.admitted = None;
        self.transport
            .open(&self.config, TrustSource::Bootstrap(self.trust.clone()))
            .await?;
        let result = self.current(version).await;
        if result.is_err() {
            let _ = self.close().await;
        }
        result
    }

    async fn secret<Q: SecretRequest, R: SecretResponse>(
        &mut self,
        path: &str,
        mut request: Q,
    ) -> Result<SecretReply<R>, BotError> {
        let bytes = Zeroizing::new(request.encode_to_vec());
        request.wipe();
        let response = self.transport.invoke(&self.config, path, bytes).await;
        let joined = self.close().await;
        let bytes = response?;
        joined?;
        let mut reply = SecretReply(R::default());
        reply
            .0
            .merge(bytes.as_slice())
            .map_err(|_| BotError::InvalidReply)?;
        Ok(reply)
    }

    fn fresh(&self) -> Result<Record, BotError> {
        fresh_operation(self.trust.clone(), &self.epoch).map_err(|_| BotError::Invalid)
    }

    /// Stage a credential, or retry only the exact same pending/staged sign-in.
    /// A denial or outage does not discard the recovery capability.
    pub async fn sign_in_bot(&mut self, token: BotToken) -> Result<(), BotError> {
        self.stage(token, false).await
    }

    /// Use **only** after authoritative confirmation of token replacement.
    /// This destructive host decision supersedes even uncertain pending work.
    /// Neither a denial nor an outage is confirmation. A new credential gets
    /// a new UUID and secret; repeating this call for that pending credential
    /// reuses its exact operation.
    pub async fn sign_in_after_token_replacement(
        &mut self,
        token: BotToken,
    ) -> Result<(), BotError> {
        self.stage(token, true).await
    }

    async fn stage(&mut self, mut token: BotToken, replacement: bool) -> Result<(), BotError> {
        self.close().await?;
        let (mut version, stored) = self.load().await?;
        let mut slot = match stored {
            Some(slot)
                if slot.previous.is_none()
                    && slot.checkpoint() != BotCheckpoint::Active
                    && *slot.token_binding == token.binding(&slot.current.operation_id) =>
            {
                slot
            }
            Some(_) if !replacement => return Err(BotError::Conflict),
            _ => {
                let current = self.fresh()?;
                let slot = Slot {
                    token_binding: Zeroizing::new(token.binding(&current.operation_id)),
                    current,
                    previous: None,
                };
                version = self.save(version, Some(&slot)).await?;
                slot
            }
        };
        self.bootstrap(version).await?;
        let mut reply: SecretReply<proto::SignInBotResponse> = self
            .secret(
                auth::SIGN_IN_BOT,
                proto::SignInBotRequest {
                    operation_id: slot.current.operation_id.clone(),
                    resume_secret: capability(&slot.current)?,
                    bot_token: std::mem::take(&mut *token.0),
                },
            )
            .await?;
        let Some(proto::user::UserType::Data(bot)) =
            reply.bot.as_ref().and_then(|u| u.user_type.as_ref())
        else {
            return Err(BotError::InvalidReply);
        };
        if bot.bot != Some(true)
            || bot.deleted == Some(true)
            || reply
                .enrollment
                .as_ref()
                .is_none_or(|e| e.user_id != bot.id)
        {
            return Err(BotError::InvalidReply);
        }
        slot.accept(
            &self.epoch,
            reply.enrollment.take().ok_or(BotError::InvalidReply)?,
            false,
        )
        .map_err(|_| BotError::InvalidReply)?;
        self.save(version, Some(&slot)).await?;
        Ok(())
    }

    /// Recover initial or rotation delivery, including ambiguous activation,
    /// with only the retained UUID and secret on fresh pinned Bootstrap.
    pub async fn resume(&mut self) -> Result<BotCheckpoint, BotError> {
        let (version, slot) = self.load().await?;
        let mut slot = slot.ok_or(BotError::Conflict)?;
        if slot.checkpoint() == BotCheckpoint::Active {
            return Err(BotError::Conflict);
        }
        self.bootstrap(version).await?;
        let mut reply: SecretReply<proto::ResumeEnrollmentResponse> = self
            .secret(
                auth::RESUME_ENROLLMENT,
                proto::ResumeEnrollmentRequest {
                    operation_id: slot.current.operation_id.clone(),
                    resume_secret: capability(&slot.current)?,
                },
            )
            .await?;
        slot.accept(
            &self.epoch,
            reply.enrollment.take().ok_or(BotError::InvalidReply)?,
            true,
        )
        .map_err(|_| BotError::InvalidReply)?;
        self.save(version, Some(&slot)).await?;
        Ok(slot.checkpoint())
    }

    /// Acknowledge only the durable candidate. Persist exact ACTIVE status
    /// before a separate Returning proof and initialized channel liveness check.
    pub async fn activate(&mut self) -> Result<i64, BotError> {
        let (version, slot) = self.load().await?;
        let mut slot = slot.ok_or(BotError::Conflict)?;
        if slot.checkpoint() != BotCheckpoint::Staged {
            return Err(BotError::Conflict);
        }
        let status = slot.current.status.as_mut().ok_or(BotError::Conflict)?;
        validate_status(status).map_err(|_| BotError::Invalid)?;
        self.bootstrap(version).await?;
        let mut expected = status.clone();
        expected.state = Active as i32;
        let reply: SecretReply<proto::ActivateEnrollmentResponse> = self
            .secret(
                auth::ACTIVATE_ENROLLMENT,
                proto::ActivateEnrollmentRequest {
                    operation_id: expected.operation_id.clone(),
                    session_id: expected.session_id.clone(),
                    handle: expected.handle.clone(),
                    enrollment_epoch: expected.enrollment_epoch,
                    scope: expected.scope,
                    resume_secret: capability(&slot.current)?,
                },
            )
            .await?;
        if reply.enrollment.as_ref() != Some(&expected) {
            return Err(BotError::InvalidReply);
        }
        validate_status(&expected).map_err(|_| BotError::InvalidReply)?;
        slot.current.status = Some(expected);
        slot.previous = None;
        slot.token_binding.zeroize();
        let version = self.save(version, Some(&slot)).await?;
        self.admit(version, &slot.current).await
    }

    /// Probe exact retirement before restoring an ACTIVE installation. UNKNOWN
    /// still requires fresh Returning proof; no fallback after a failed proof.
    pub async fn restore(&mut self) -> Result<i64, BotError> {
        self.close().await?;
        let (version, slot) = self.load().await?;
        let slot = slot.ok_or(BotError::Conflict)?;
        if slot.checkpoint() != BotCheckpoint::Active {
            return Err(BotError::Conflict);
        }
        if self.retired(version, &slot.current).await? {
            self.save(version, None).await?;
            return Err(BotError::Retired);
        }
        self.admit(version, &slot.current).await
    }

    async fn prove(&mut self, version: u64, record: &Record) -> Result<(), BotError> {
        self.admitted = None;
        let source = record.returning().map_err(|_| BotError::Invalid)?;
        self.transport.open(&self.config, source).await?;
        let proof = async {
            self.current(version).await?;
            let raw = self
                .transport
                .invoke(
                    &self.config,
                    conn::KEEP_ALIVE,
                    Zeroizing::new(proto::KeepAliveRequest { sequence: 1 }.encode_to_vec()),
                )
                .await?;
            if proto::KeepAliveResponse::decode(raw.as_slice())
                .map_err(|_| BotError::InvalidReply)?
                .sequence
                != 1
            {
                return Err(BotError::InvalidReply);
            }
            self.current(version).await
        }
        .await;
        if proof.is_err() {
            let _ = self.close().await;
        }
        proof
    }

    async fn admit(&mut self, version: u64, record: &Record) -> Result<i64, BotError> {
        self.prove(version, record).await?;
        let status = record.status.as_ref().ok_or(BotError::Conflict)?;
        validate_status(status).map_err(|_| BotError::Invalid)?;
        self.admitted = Some((version, status.clone()));
        Ok(status.user_id)
    }

    /// Stage or exactly retry one rotation on proof of the prior ACTIVE key.
    /// Application calls stay fenced until the replacement is admitted.
    pub async fn rotate(&mut self) -> Result<(), BotError> {
        let (mut version, slot) = self.load().await?;
        let mut slot = slot.ok_or(BotError::Conflict)?;
        if slot.checkpoint() == BotCheckpoint::Active {
            if self.admitted.as_ref().is_none_or(|(v, _)| *v != version) {
                return Err(BotError::NotAdmitted);
            }
            self.admitted = None;
            slot.previous = Some(std::mem::replace(&mut slot.current, self.fresh()?));
            version = self.save(version, Some(&slot)).await?;
            self.current(version).await?;
        } else {
            self.prove(version, slot.previous.as_ref().ok_or(BotError::Conflict)?)
                .await?;
        }
        let old = slot
            .previous
            .as_ref()
            .and_then(|r| r.status.as_ref())
            .ok_or(BotError::Conflict)?;
        validate_status(old).map_err(|_| BotError::Invalid)?;
        let mut reply: SecretReply<proto::RotateEnrollmentResponse> = self
            .secret(
                auth::ROTATE_ENROLLMENT,
                proto::RotateEnrollmentRequest {
                    operation_id: slot.current.operation_id.clone(),
                    resume_secret: capability(&slot.current)?,
                },
            )
            .await?;
        slot.accept(
            &self.epoch,
            reply.enrollment.take().ok_or(BotError::InvalidReply)?,
            false,
        )
        .map_err(|_| BotError::InvalidReply)?;
        self.save(version, Some(&slot)).await?;
        Ok(())
    }

    /// Withdraw admission and probe the exact current candidate or ACTIVE key.
    /// Only a matching RETIRED reply erases that record. UNKNOWN returns false;
    /// failures retain all material. For a pending rotation, the result describes
    /// only the predecessor. Keep its tuple and key to validate any late delivery;
    /// retirement of that binding does not settle the pending operation.
    /// After retiring a staged rotation, probe the predecessor separately.
    pub async fn observe_retirement(&mut self) -> Result<bool, BotError> {
        self.close().await?;
        let (version, slot) = self.load().await?;
        let slot = slot.ok_or(BotError::Conflict)?;
        if slot.checkpoint() == BotCheckpoint::Pending {
            return self
                .retired(version, slot.previous.as_ref().ok_or(BotError::Conflict)?)
                .await;
        }
        if !self.retired(version, &slot.current).await? {
            return Ok(false);
        }
        let old = slot.previous.map(|current| Slot {
            current,
            previous: None,
            token_binding: Zeroizing::new([0; 32]),
        });
        self.save(version, old.as_ref()).await?;
        Ok(true)
    }

    async fn retired(&mut self, version: u64, record: &Record) -> Result<bool, BotError> {
        let reference =
            crate::retirement::reference(record.status.as_ref().ok_or(BotError::Conflict)?);
        tokio::time::timeout(Duration::from_secs(5), self.probe(version, reference))
            .await
            .map_err(|_| BotError::Transport)?
    }

    async fn probe(
        &mut self,
        version: u64,
        reference: proto::DeviceEnrollmentReference,
    ) -> Result<bool, BotError> {
        self.bootstrap(version).await?;
        let request = proto::GetEnrollmentDispositionRequest {
            reference: Some(reference),
        };
        let result = self
            .transport
            .invoke(
                &self.config,
                auth::GET_ENROLLMENT_DISPOSITION,
                Zeroizing::new(request.encode_to_vec()),
            )
            .await;
        self.close().await?;
        let response = proto::GetEnrollmentDispositionResponse::decode(result?.as_slice())
            .map_err(|_| BotError::InvalidReply)?;
        if response.reference != request.reference {
            return Err(BotError::InvalidReply);
        }
        self.current(version).await?;
        match proto::DeviceEnrollmentDisposition::try_from(response.disposition) {
            Ok(proto::DeviceEnrollmentDisposition::Unknown) => Ok(false),
            Ok(proto::DeviceEnrollmentDisposition::Retired) => Ok(true),
            _ => Err(BotError::InvalidReply),
        }
    }

    pub(crate) fn owner(&self) -> Result<i64, BotError> {
        let (_, status) = self.admitted.as_ref().ok_or(BotError::NotAdmitted)?;
        validate_status(status).map_err(|_| BotError::NotAdmitted)?;
        Ok(status.user_id)
    }

    /// Check the local protected version before dispatch and before disclosure.
    pub(crate) async fn command<Q: Message, R: Message + Default>(
        &mut self,
        path: &str,
        request: &Q,
    ) -> Result<R, BotError> {
        let version = self.admitted.as_ref().ok_or(BotError::NotAdmitted)?.0;
        self.current(version).await?;
        self.owner()?;
        let response = self
            .transport
            .invoke(&self.config, path, Zeroizing::new(request.encode_to_vec()))
            .await;
        if matches!(response, Err(BotError::Denied | BotError::Transport)) {
            self.admitted = None;
        }
        let response = response?;
        self.current(version).await?;
        self.owner()?;
        R::decode(response.as_slice()).map_err(|_| BotError::InvalidReply)
    }
}

fn capability(record: &Record) -> Result<bytes::Bytes, BotError> {
    let secret = record
        .capability
        .snapshot()
        .map_err(|_| BotError::Storage)?;
    Ok(bytes::Bytes::from_owner(secret))
}
