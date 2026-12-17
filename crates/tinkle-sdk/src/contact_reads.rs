use crate::{authorization::EnrollmentEpoch, Client, ErrorCode, TinkleError, TrustSource};
use prost::{
    encoding::{decode_key, decode_varint, skip_field, WireType},
    Message,
};
use std::{
    collections::HashSet,
    future::{poll_fn, Future},
    sync::Arc,
    task::Poll,
};
use syntra_core::SyntraError;
use tinkle_sdk_schema::{methods::contactsservice as rpc, proto as p};

mod users;
mod writes;
pub use users::*;
pub use writes::*;

// Bound repeated-field allocation before decoding, including fields we don't project.
const MAX_RESPONSE_BYTES: usize = 1024 * 1024;

#[derive(PartialEq, Eq)]
pub struct Contact {
    pub user_id: i64,
    pub first_name: String,
    pub last_name: Option<String>,
    pub phone: String,
    pub custom_id: String,
}

pub(crate) fn contact(c: p::Contact) -> Contact {
    Contact {
        user_id: c.user_id,
        first_name: c.first_name,
        last_name: c.last_name,
        phone: c.phone,
        custom_id: c.custom_id,
    }
}

#[derive(PartialEq, Eq)]
pub struct ContactList {
    pub contacts: Vec<Contact>,
    // Includes saved numbers that have no Tinkle account.
    pub saved_count: i32,
}

#[derive(PartialEq, Eq)]
pub struct SavedContact {
    pub phone: String,
    pub first_name: String,
    pub last_name: Option<String>,
    pub saved_at_unix_ms: Option<i64>,
}

#[derive(PartialEq, Eq)]
pub struct BlockedPeersPage {
    pub peer_ids: Vec<i64>,
    pub total_count: i32,
    pub offset: i32,
}

#[derive(Debug, thiserror::Error)]
pub enum ContactReadError {
    #[error("expected a positive account ID")]
    InvalidOwner,
    #[error("contact owner does not match the active account")]
    OwnerMismatch,
    #[error("expected a nonnegative offset and a limit of 1–100")]
    InvalidPage,
    #[error("contact read scope changed")]
    ScopeChanged,
    #[error("invalid contact service response")]
    InvalidResponse,
    #[error(transparent)]
    Client(#[from] TinkleError),
}

use ContactReadError as E;

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
#[must_use]
pub enum ContactBlockOutcome {
    Confirmed,
    // The attempt may have committed. Only a new user decision can issue another command.
    Unconfirmed,
}

#[derive(Debug, thiserror::Error)]
pub enum ContactBlockError {
    #[error("expected a positive account ID")]
    InvalidOwner,
    #[error("expected another user's positive ID")]
    InvalidUser,
    #[error("contact owner does not match the active account")]
    OwnerMismatch,
    #[error("contact command scope changed")]
    ScopeChanged,
    #[error(transparent)]
    Client(#[from] TinkleError),
}

struct ContactScope {
    caller: Client,
    authority: EnrollmentEpoch,
    owner: i64,
    principal: String,
    method: &'static str,
}

enum Admission {
    InvalidOwner,
    OwnerMismatch,
    ScopeChanged,
    Client(TinkleError),
}

#[derive(Clone, Copy)]
enum BlockCommand {
    Block,
    Unblock,
}

fn body<'a>(wire: &mut &'a [u8]) -> Option<&'a [u8]> {
    let len = usize::try_from(decode_varint(wire).ok()?).ok()?;
    let (value, rest) = wire.split_at_checked(len)?;
    *wire = rest;
    Some(value)
}

// Each repeated Update must frame one change. Keep future cases opaque, but
// validate known payloads and reject two cases merged into a single entry.
fn changed(wire: &mut &[u8]) -> Option<p::Update> {
    let bytes = body(wire)?;
    let mut fields = bytes;
    let (_, WireType::LengthDelimited) = decode_key(&mut fields).ok()? else {
        return None;
    };
    let value = body(&mut fields)?;
    if !fields.is_empty() {
        return None;
    }
    let update = p::Update::decode(bytes).ok()?;
    if let Some(p::update::Change::PeerBlockChanged(peer)) = &update.change {
        if peer.user_id <= 0 {
            return None;
        }
        check_peer_fields(value)?;
    }
    Some(update)
}

// Merged IDs or coerced booleans could hide a contradiction for our peer.
fn check_peer_fields(mut fields: &[u8]) -> Option<()> {
    let mut seen_id = false;
    let mut seen_state = false;
    while !fields.is_empty() {
        match decode_key(&mut fields).ok()? {
            (1, WireType::Varint) if !seen_id => {
                seen_id = true;
                decode_varint(&mut fields).ok()?;
            }
            (2, WireType::Varint) if !seen_state => {
                seen_state = true;
                if decode_varint(&mut fields).ok()? > 1 {
                    return None;
                }
            }
            (1 | 2, _) => return None,
            (tag, kind) => skip_field(kind, tag, &mut fields, Default::default()).ok()?,
        }
    }
    Some(())
}

impl BlockCommand {
    fn request(self, user_id: i64) -> (&'static str, Vec<u8>) {
        let target = Some(p::Target {
            kind: Some(p::target::Kind::UserId(user_id)),
        });
        match self {
            Self::Block => (rpc::BLOCK, p::BlockRequest { target }.encode_to_vec()),
            Self::Unblock => (rpc::UNBLOCK, p::UnblockRequest { target }.encode_to_vec()),
        }
    }

    // Only the method acknowledgment confirms. A change for this same peer can
    // contradict it, even if another entry agrees; unrelated changes cannot.
    fn confirmed(self, user_id: i64, mut wire: &[u8]) -> Option<ContactBlockOutcome> {
        let mut acknowledged = false;
        while !wire.is_empty() {
            match decode_key(&mut wire).ok()? {
                (1, WireType::Varint) if !acknowledged && decode_varint(&mut wire).ok()? == 1 => {
                    acknowledged = true;
                }
                (2, WireType::LengthDelimited) => {
                    if let Some(p::update::Change::PeerBlockChanged(peer)) =
                        changed(&mut wire)?.change
                    {
                        if peer.user_id == user_id && peer.blocked != matches!(self, Self::Block) {
                            return None;
                        }
                    }
                }
                _ => return None,
            }
        }
        acknowledged.then_some(ContactBlockOutcome::Confirmed)
    }
}

fn definite_refusal(error: &TinkleError) -> bool {
    matches!(
        error,
        TinkleError::Syntra(SyntraError::Rpc { raw_code: None, .. })
    ) && !error.is_unknown_outcome()
        && !matches!(
            error.code(),
            ErrorCode::Cancelled
                | ErrorCode::ResourceExhausted
                | ErrorCode::DataLoss
                | ErrorCode::Unspecified
        )
}

impl From<TinkleError> for Admission {
    fn from(error: TinkleError) -> Self {
        Self::Client(error)
    }
}

impl From<Admission> for ContactReadError {
    fn from(error: Admission) -> Self {
        match error {
            Admission::InvalidOwner => Self::InvalidOwner,
            Admission::OwnerMismatch => Self::OwnerMismatch,
            Admission::ScopeChanged => Self::ScopeChanged,
            Admission::Client(error) => Self::Client(error),
        }
    }
}

impl From<Admission> for ContactBlockError {
    fn from(error: Admission) -> Self {
        match error {
            Admission::InvalidOwner => Self::InvalidOwner,
            Admission::OwnerMismatch => Self::OwnerMismatch,
            Admission::ScopeChanged => Self::ScopeChanged,
            Admission::Client(error) => Self::Client(error),
        }
    }
}

pub(crate) fn saved_contact(c: p::SavedContact) -> Result<SavedContact, E> {
    if c.phone.trim().is_empty() {
        return Err(E::InvalidResponse);
    }
    let saved_at_unix_ms = match c.date {
        None => None,
        Some(t)
            if (-62_135_596_800..=253_402_300_799).contains(&t.seconds)
                && (0..1_000_000_000).contains(&t.nanos) =>
        {
            Some(t.seconds * 1000 + i64::from(t.nanos / 1_000_000))
        }
        Some(_) => return Err(E::InvalidResponse),
    };
    Ok(SavedContact {
        phone: c.phone,
        first_name: c.first_name,
        last_name: c.last_name,
        saved_at_unix_ms,
    })
}

impl ContactScope {
    // Owner is an assertion, never a selector sent to the gateway. Bind before the first
    // wait and check the same socket even after a successful reply (e.g. concurrent denial).
    async fn capture(client: &Client, owner: i64, method: &'static str) -> Result<Self, Admission> {
        if owner <= 0 {
            return Err(Admission::InvalidOwner);
        }
        let authority = client.authorization.generation()?;
        let (epoch, revision) = client.transfer_application_fence()?;
        let generation = client.session_generation()?;
        if client
            .bound_transfer_generation()
            .is_some_and(|bound| !Arc::ptr_eq(bound, &generation))
        {
            return Err(Admission::ScopeChanged);
        }
        let caller = client
            .for_application_scope(epoch, revision)
            .for_session_generation(generation);
        let principal = format!("user:{owner}");
        if caller.principal().await != principal {
            return Err(Admission::OwnerMismatch);
        }
        let scope = Self {
            caller,
            authority,
            owner,
            principal,
            method,
        };
        scope.check()?;
        Ok(scope)
    }

    fn check(&self) -> Result<(), Admission> {
        let caller = &self.caller;
        self.authority.check(caller)?;
        let _install = caller
            .enrollment_lock
            .try_lock()
            .map_err(|_| Admission::ScopeChanged)?;
        let (_, revision) = caller
            .transfer_application_fence()
            .map_err(|_| Admission::ScopeChanged)?;
        if caller.is_locally_suspended()
            || caller.owner_gone().is_cancelled()
            || caller.retirement.has_pending_loss()
            || !caller
                .bound_transfer_generation()
                .is_some_and(|generation| {
                    generation.source_revision == revision
                        && caller.session_state.active_on(generation)
                })
        {
            return Err(Admission::ScopeChanged);
        }
        let source = caller
            .trust_source
            .try_read()
            .map_err(|_| Admission::ScopeChanged)?;
        if !matches!(&*source, TrustSource::Returning { enrollment, .. }
            if enrollment.active_user_id == Some(self.owner))
        {
            return Err(Admission::OwnerMismatch);
        }
        drop(source);
        caller.cache_read_admission(self.method, &self.principal)?;
        Ok(())
    }

    async fn revalidate(&self) -> Result<(), TinkleError> {
        self.check()
            .map_err(|_| TinkleError::Sync("contact command scope changed".into()))?;
        if self
            .caller
            .bound_transfer_generation()
            .is_some_and(|g| g.profile.get().is_some())
        {
            crate::client::self_profile::account_scope(&self.caller, self.owner).await?;
            self.check()
                .map_err(|_| TinkleError::Sync("contact command scope changed".into()))?;
        }
        Ok(())
    }

    fn refusal(&self, mut error: TinkleError) -> Option<TinkleError> {
        let caller = &self.caller;
        let current = if matches!(
            error.code(),
            ErrorCode::PermissionDenied | ErrorCode::Unauthenticated
        ) {
            // This reply itself withdraws Active, but cannot settle a successor socket's work.
            self.authority.check(caller).is_ok()
                && caller.transfer_application_fence().is_ok()
                && caller
                    .bound_transfer_generation()
                    .zip(caller.session_generation().ok())
                    .is_some_and(|(bound, current)| Arc::ptr_eq(bound, &current))
        } else {
            self.check().is_ok()
        };
        if !current {
            return None;
        }
        if let TinkleError::Syntra(SyntraError::Rpc { message, .. }) = &mut error {
            *message = "contact command refused".into();
        }
        Some(error)
    }

    // Poll the same call across initialization waits. After handoff, only a definite
    // refusal or a validated reply on the original scope can settle this attempt.
    async fn attempt<T>(
        &self,
        request: Vec<u8>,
        block_peer: Option<i64>,
        project: impl FnOnce(&[u8]) -> Option<T>,
    ) -> Result<Option<T>, TinkleError> {
        let _producer = self.caller.account_producer()?;
        // Withdraw before handoff: dropping the future cannot prove non-delivery.
        let _repair =
            crate::directory::before_command(&self.caller, self.owner, block_peer).await?;
        self.revalidate().await?;
        let mut call = std::pin::pin!(self.caller.call_raw(self.method, request, 30_000));
        let result = poll_fn(|cx| {
            if self.check().is_err() {
                return Poll::Ready(None);
            }
            call.as_mut().poll(cx).map(Some)
        })
        .await;
        match result {
            Some(Ok(bytes)) => {
                if bytes.len() > MAX_RESPONSE_BYTES
                    || crate::service_catalog::mutation_response::validate(self.method, &bytes)
                        .is_err()
                {
                    let _ = Box::pin(crate::preferences::unusable_reply(&self.caller, self.owner))
                        .await;
                    return Ok(None);
                }
                let mut wire = bytes.as_slice();
                let tag = match self.method {
                    rpc::IMPORT_CONTACTS => 3,
                    rpc::DELETE_CONTACTS => 4,
                    _ => 2,
                };
                let mut updates = Vec::new();
                while !wire.is_empty() {
                    let (field, kind) = decode_key(&mut wire)
                        .map_err(|_| TinkleError::Codec("invalid contact reply".into()))?;
                    if field == tag {
                        let Some(update) = changed(&mut wire) else {
                            let _ = Box::pin(crate::preferences::unusable_reply(
                                &self.caller,
                                self.owner,
                            ))
                            .await;
                            return Ok(None);
                        };
                        updates.push(update);
                    } else {
                        skip_field(kind, field, &mut wire, Default::default())
                            .map_err(|_| TinkleError::Codec("invalid contact reply".into()))?;
                    }
                }
                // The receipt may be unusable while independent account withdrawals remain valid.
                if crate::preferences::reply_account_hints(&self.caller, self.owner, &updates)
                    .await
                    .is_err()
                {
                    return Ok(None);
                }
                if self.revalidate().await.is_err() {
                    return Ok(None);
                }
                Ok(project(&bytes).filter(|_| self.check().is_ok()))
            }
            Some(Err(error)) if definite_refusal(&error) => {
                self.refusal(error).map_or(Ok(None), Err)
            }
            _ => Ok(None),
        }
    }
}

impl Client {
    pub async fn block_user(
        &self,
        owner: i64,
        user_id: i64,
    ) -> Result<ContactBlockOutcome, ContactBlockError> {
        self.contact_block(owner, user_id, BlockCommand::Block)
            .await
    }

    pub async fn unblock_user(
        &self,
        owner: i64,
        user_id: i64,
    ) -> Result<ContactBlockOutcome, ContactBlockError> {
        self.contact_block(owner, user_id, BlockCommand::Unblock)
            .await
    }

    async fn contact_block(
        &self,
        owner: i64,
        user_id: i64,
        command: BlockCommand,
    ) -> Result<ContactBlockOutcome, ContactBlockError> {
        if owner <= 0 {
            return Err(ContactBlockError::InvalidOwner);
        }
        if user_id <= 0 || user_id == owner {
            return Err(ContactBlockError::InvalidUser);
        }
        let (method, request) = command.request(user_id);
        let scope = ContactScope::capture(self, owner, method).await?;
        Ok(scope
            .attempt(request, Some(user_id), |bytes| {
                command.confirmed(user_id, bytes)
            })
            .await?
            .unwrap_or(ContactBlockOutcome::Unconfirmed))
    }

    async fn contact_read<R: Message + Default, T>(
        &self,
        owner: i64,
        method: &'static str,
        request: impl Message,
        project: impl FnOnce(R) -> Result<T, E>,
    ) -> Result<T, E> {
        let scope = ContactScope::capture(self, owner, method).await?;
        let bytes = scope
            .caller
            .call_raw(method, request.encode_to_vec(), 30_000)
            .await
            .map_err(|mut error| {
                if let TinkleError::Syntra(syntra_core::SyntraError::Rpc { message, .. }) =
                    &mut error
                {
                    *message = "contact read failed".into();
                }
                error
            })?;
        if bytes.len() > MAX_RESPONSE_BYTES {
            return Err(E::InvalidResponse);
        }
        let result = project(R::decode(bytes.as_slice()).map_err(|_| E::InvalidResponse)?)?;
        scope.check()?;
        Ok(result)
    }

    pub async fn load_contacts(&self, owner: i64) -> Result<ContactList, ContactReadError> {
        // Zero omits the validator on the wire. Never send a retained hash: the
        // response cannot distinguish a validator hit from a complete empty list.
        self.contact_read(
            owner,
            rpc::GET_CONTACTS,
            p::GetContactsRequest { hash: 0 },
            |r: p::GetContactsResponse| {
                if r.saved_count < 0 || r.contacts.len() > r.saved_count as usize {
                    return Err(E::InvalidResponse);
                }
                let mut contacts = Vec::with_capacity(r.contacts.len());
                for c in r.contacts {
                    if c.user_id <= 0 {
                        return Err(E::InvalidResponse);
                    }
                    contacts.push(contact(c));
                }
                Ok(ContactList {
                    contacts,
                    saved_count: r.saved_count,
                })
            },
        )
        .await
    }

    pub async fn load_saved_contacts(
        &self,
        owner: i64,
    ) -> Result<Vec<SavedContact>, ContactReadError> {
        self.contact_read(
            owner,
            rpc::GET_SAVED,
            p::GetSavedRequest {},
            |r: p::GetSavedResponse| r.contacts.into_iter().map(saved_contact).collect(),
        )
        .await
    }

    pub async fn load_blocked_peers(
        &self,
        owner: i64,
        offset: i32,
        limit: i32,
    ) -> Result<BlockedPeersPage, ContactReadError> {
        if offset < 0 || !(1..=100).contains(&limit) {
            return Err(E::InvalidPage);
        }
        self.contact_read(
            owner,
            rpc::GET_BLOCKED,
            p::GetBlockedRequest { offset, limit },
            |r: p::GetBlockedResponse| {
                // A page can be short or empty after filtering. The server total is independent.
                if r.count < 0 || r.blocked.len() > limit.min((r.count - offset).max(0)) as usize {
                    return Err(E::InvalidResponse);
                }
                let mut seen = HashSet::new();
                let mut peer_ids = Vec::with_capacity(r.blocked.len());
                for peer in r.blocked {
                    if peer.peer_id <= 0 || peer.peer_id == owner || !seen.insert(peer.peer_id) {
                        return Err(E::InvalidResponse);
                    }
                    peer_ids.push(peer.peer_id);
                }
                Ok(BlockedPeersPage {
                    peer_ids,
                    total_count: r.count,
                    offset,
                })
            },
        )
        .await
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::{liveness::LiveGeneration, session_review_tests::support, Enrollment};

    #[tokio::test]
    async fn contact_refusal_does_not_cross_same_account_socket_replacement() {
        let mut enrollment = Enrollment::new([9; 32], [8; 8], 1).unwrap();
        enrollment.active_user_id = Some(42);
        let client = Client::new(
            support::config(([127, 0, 0, 1], 12345).into()),
            TrustSource::Returning {
                trust: support::trust(),
                enrollment,
            },
            crate::InMemoryCursorStore::new(),
        );
        client.set_principal_user_id(42).await;
        let fence = client.transfer_application_fence().unwrap();
        let original = LiveGeneration::new(true, fence.1);
        client.session_state.network(original.clone(), true);
        client.session_state.authentication(true);
        let scope = ContactScope::capture(&client, 42, rpc::BLOCK)
            .await
            .map_err(ContactBlockError::from)
            .unwrap();
        let refusal = |code| {
            TinkleError::Syntra(SyntraError::Rpc {
                code,
                raw_code: None,
                message: "private diagnostic".into(),
            })
        };
        assert!(scope.refusal(refusal(ErrorCode::NotFound)).is_some());
        client.session_state.denial(original);
        // Its own authorization denial is reportable on the same open socket.
        assert!(scope
            .refusal(refusal(ErrorCode::PermissionDenied))
            .is_some());

        client
            .session_state
            .network(LiveGeneration::new(true, fence.1), true);
        client.session_state.authentication(true);
        assert_eq!(scope.caller.transfer_application_fence().unwrap(), fence);
        for code in [ErrorCode::NotFound, ErrorCode::PermissionDenied] {
            assert!(scope.refusal(refusal(code)).is_none());
        }
    }
}
