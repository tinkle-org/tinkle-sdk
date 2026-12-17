use super::*;
use crate::{
    account_sync::DirectoryRefresh as Refresh,
    contact_reads::{ContactReadError, UserLookup, UserReadError},
    ErrorCode,
};
use std::collections::BTreeSet;
use tinkle_sdk_schema::proto::update::Change;
use tinkle_sdk_storage::directory::DirectoryChange as Write;

#[cfg(test)]
#[path = "tests.rs"]
mod tests;

impl Scope {
    /// Both basic refresh and domain sidecars consume the original directory CAS.
    pub(super) async fn commit_basic(&mut self, mut rows: Vec<DirectoryPeer>) -> Result<(), E> {
        if self
            .client
            .outgoing_active
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .contains(COMMAND)
        {
            return Err(changed());
        }
        for batch in rows.chunks_mut(100) {
            let ids = batch.iter().map(|row| row.id).collect::<Vec<_>>();
            let previous = self
                .local_preparation(move |db, key| db.directory_peers(key, &ids))
                .await?;
            for (old, new) in previous.iter().zip(batch) {
                merge_basic(old, new)?;
            }
        }
        self.commit(Write::Users(rows)).await
    }

    pub(super) async fn bound(client: &Client, owner: i64) -> Result<Self, E> {
        let (epoch, revision) = client.transfer_application_fence()?;
        let generation = client.session_generation()?;
        if generation.source_revision != revision
            || client
                .bound_transfer_generation()
                .is_some_and(|g| !Arc::ptr_eq(g, &generation))
            || !client.session_state.active_on(&generation)
        {
            return Err(changed());
        }
        let caller = client
            .for_application_scope(epoch, revision)
            .for_session_generation(generation);
        Self::capture(&caller, owner).await
    }
    pub(super) async fn commit(&mut self, mut write: Write) -> Result<(), E> {
        if let Write::Users(rows) = &mut write {
            self.drain_peers().await?;
            rows.retain(|r| !self.withdrawn.contains(&r.id));
            if rows.is_empty() {
                return Ok(());
            }
        }
        self.check().await?;
        let key = self.key.clone();
        let generation = self
            .client
            .bound_transfer_generation()
            .ok_or_else(changed)?
            .clone();
        let active = self.client.outgoing_active.clone();
        self.key = self
            .client
            .cloud_db(move |db| {
                Ok(match write {
                    Write::Users(mut rows) => {
                        let active = active.lock().unwrap_or_else(|e| e.into_inner());
                        if active.contains(COMMAND)
                            || generation
                                .profile
                                .get()
                                .is_some_and(|p| !p.withdrawals.settled())
                        {
                            return Ok(Err(StorageError::CacheScopeChanged));
                        }
                        generation.account_updates.publish_users(|pending| {
                            rows.retain(|row| !pending.contains(&row.id));
                            if rows.is_empty() {
                                Ok(key)
                            } else {
                                db.commit_directory(key, Write::Users(rows))
                            }
                        })
                    }
                    other => db.commit_directory(key, other),
                })
            })
            .await?
            .map_err(|e| match e {
                StorageError::CacheScopeChanged => changed(),
                _ => E::CursorStore("directory transaction failed".into()),
            })?;
        self.check().await
    }

    async fn drain_peers(&mut self) -> Result<(), E> {
        let demand = &self
            .client
            .bound_transfer_generation()
            .ok_or_else(changed)?
            .account_updates;
        let mut ids = demand.take_peers();
        ids.retain(|&id| id != self.owner);
        if ids.is_empty() {
            return Ok(());
        }
        // Only rebase over our own removals. A command, other client or wipe
        // still rejects the entire scan. Never reuse the affected replies.
        let mut retry = RetryPeers(demand, ids);
        let key = self.key.clone();
        let peers = retry.1.clone();
        self.check().await?;
        self.key = self
            .client
            .cloud_db(move |db| db.withdraw_during_scan(key, peers))
            .await?;
        self.withdrawn.extend(retry.1.drain(..));
        if self.withdrawn.len() > 128 {
            return Err(changed());
        }
        Ok(())
    }

    async fn remote<T>(&mut self, call: impl std::future::Future<Output = T>) -> Result<T, E> {
        self.check().await?;
        let mut wake = self
            .client
            .bound_transfer_generation()
            .ok_or_else(changed)?
            .account_updates
            .peer_wakes();
        tokio::pin!(call);
        let result = loop {
            wake.borrow_and_update();
            self.drain_peers().await?;
            tokio::select! {
                result=&mut call => break result,
                _=wake.changed()=>(),
            }
        };
        self.check().await?;
        Ok(result)
    }
}

struct RetryPeers<'a>(&'a crate::account_sync::Demand, Vec<i64>);
impl Drop for RetryPeers<'_> {
    fn drop(&mut self) {
        self.0.retry_peers(&self.1);
    }
}

pub(crate) fn withdrawal(changes: &[p::Update]) -> Option<Write> {
    let mut full = changes.is_empty();
    let mut contacts = false;
    let mut blocked = false;
    let mut ids = BTreeSet::new();
    for item in changes {
        match &item.change {
            Some(Change::ReconciliationRequired(_)) => full = true,
            Some(Change::ContactsChanged(_)) => contacts = true,
            Some(Change::UserChanged(v)) => {
                if v.user_id > 0 {
                    ids.insert(v.user_id);
                } else {
                    full = true;
                }
            }
            Some(Change::PeerBlockChanged(v)) => {
                blocked = true;
                if v.user_id > 0 {
                    ids.insert(v.user_id);
                } else {
                    full = true;
                }
            }
            _ => {}
        }
    }
    // Contact membership can change disclosure for previously resolved users.
    (full || contacts || blocked || !ids.is_empty()).then(|| Write::Withdraw {
        contacts: full || contacts,
        blocked: full || blocked,
        all_users: full || contacts,
        ids: ids.into_iter().collect(),
    })
}

/// Hints have no causal order. Never apply the block bit or grant user fields.
pub(crate) async fn invalidate(
    client: &Client,
    owner: i64,
    changes: &[p::Update],
) -> Result<(), E> {
    if let Some(mut write) = withdrawal(changes) {
        // Self has a separate protected projection and refresh owner.
        if let Write::Withdraw { ids, .. } = &mut write {
            ids.retain(|&id| id != owner);
        }
        Scope::bound(client, owner).await?.commit(write).await?;
    }
    Ok(())
}

pub(super) const COMMAND: &str = "directory:command";

/// Prevent a scan started during an attempt from publishing pre-command state.
/// A scan already running loses its revision proof on withdrawal.
pub(crate) struct Repair<'a>(&'a Client);
impl Drop for Repair<'_> {
    fn drop(&mut self) {
        self.0
            .outgoing_active
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .remove(COMMAND);
        if let Ok(generation) = self.0.session_generation() {
            generation.account_updates.repair(true, false);
        }
    }
}

pub(crate) async fn before_command<'a>(
    client: &'a Client,
    owner: i64,
    block_peer: Option<i64>,
) -> Result<Option<Repair<'a>>, E> {
    if client.sqlite_storage().is_none() || client.session_generation()?.profile.get().is_none() {
        return Ok(None);
    }
    if !client
        .outgoing_active
        .lock()
        .unwrap_or_else(|e| e.into_inner())
        .insert(COMMAND.into())
    {
        return Err(E::Sync("directory command in progress".into()));
    }
    let guard = Repair(client);
    let blocked = block_peer.is_some();
    Scope::bound(client, owner)
        .await?
        .commit(Write::Withdraw {
            contacts: !blocked,
            blocked,
            all_users: !blocked,
            ids: block_peer.into_iter().collect(),
        })
        .await?;
    Ok(Some(guard))
}

fn contacts(list: contact_reads::ContactList) -> Result<p::GetContactsResponse, E> {
    let rows = p::GetContactsResponse {
        saved_count: list.saved_count,
        contacts: list
            .contacts
            .into_iter()
            .map(|c| p::Contact {
                user_id: c.user_id,
                first_name: c.first_name,
                last_name: c.last_name,
                phone: c.phone,
                custom_id: c.custom_id,
            })
            .collect(),
    };
    validate_contacts(&rows)?;
    Ok(rows)
}

fn saved(rows: Vec<SavedContact>) -> Vec<u8> {
    p::GetSavedResponse {
        contacts: rows
            .into_iter()
            .map(|c| p::SavedContact {
                first_name: c.first_name,
                last_name: c.last_name,
                phone: c.phone,
                date: c.saved_at_unix_ms.map(|ms| prost_types::Timestamp {
                    seconds: ms.div_euclid(1000),
                    nanos: (ms.rem_euclid(1000) * 1_000_000) as i32,
                }),
            })
            .collect(),
    }
    .encode_to_vec()
}

// Explicit allowlist: neither preview bytes nor presence cross the storage boundary.
fn profile(v: UserProfile) -> Result<Vec<u8>, E> {
    if v.deleted == Some(true) {
        return Ok(vec![]);
    }
    let value = p::GetUserCompleteResponse {
        id: v.user_id,
        phone_number: v.phone_number,
        username: v.username,
        name: v.name,
        about: v.about,
        verified: v.verified,
        premium: v.premium,
        fake: v.fake,
        scam: v.scam,
        bot: v.bot,
        deleted: v.deleted,
        presence: None,
        photo: v.photo.map(|f| p::UserPhoto {
            file_id: f.file_id,
            photo_id: f.photo_id,
            representation_revision: f.representation_revision,
            inline_preview: None,
            thumbnail: f.thumbnail.map(|t| p::Thumbnail {
                file_id: t.file_id,
                width: t.width,
                height: t.height,
            }),
        }),
    };
    if value.encoded_len() > 65536 {
        return Err(invalid());
    }
    Ok(value.encode_to_vec())
}

fn unavailable(id: i64) -> DirectoryPeer {
    DirectoryPeer {
        id,
        basic: Some(vec![]),
        extended: Some(vec![]),
    }
}

// A later full read updates disclosed fields, but cannot add fields to basic.
// Never pair a thumbnail with a different selection or representation.
fn restrict_basic(bytes: &[u8], full: &UserProfile) -> Result<Vec<u8>, E> {
    let mut basic = contact_reads::cached_profile(bytes, full.user_id).map_err(|_| invalid())?;
    macro_rules! retain_disclosed {
        ($($field:ident),*)=>{$(if basic.$field.is_some() {basic.$field.clone_from(&full.$field);})*};
    }
    retain_disclosed!(
        phone_number,
        username,
        name,
        about,
        verified,
        premium,
        fake,
        scam,
        bot,
        deleted
    );
    if let (Some(photo), Some(current)) = (&mut basic.photo, &full.photo) {
        if photo.photo_id != current.photo_id || photo.file_id != current.file_id {
            basic.photo = None;
        } else if matches!((photo.representation_revision, current.representation_revision), (Some(a), Some(b)) if b > a)
        {
            photo.representation_revision = current.representation_revision;
            photo.thumbnail =
                current
                    .thumbnail
                    .as_ref()
                    .map(|v| contact_reads::UserPhotoThumbnail {
                        file_id: v.file_id,
                        width: v.width,
                        height: v.height,
                    });
        } else if photo.thumbnail != current.thumbnail
            && (current.thumbnail.is_none()
                || !matches!((photo.representation_revision, current.representation_revision), (Some(a), Some(b)) if b < a))
        {
            photo.thumbnail = None;
        }
    } else {
        basic.photo = None;
    }
    profile(basic)
}

/// Normalize an authorized basic snapshot, never retaining presence or preview bytes.
pub(super) fn basic_user(user: &p::User) -> Result<DirectoryPeer, E> {
    let (id, bytes) = match &user.user_type {
        Some(p::user::UserType::Empty(v)) => (v.id, vec![]),
        Some(p::user::UserType::Data(v)) => {
            if v.encoded_len() > 65536 {
                return Err(invalid());
            }
            let mut v = p::GetUserCompleteResponse::decode(v.encode_to_vec().as_slice())
                .map_err(|_| invalid())?;
            v.presence = None;
            if let Some(photo) = &mut v.photo {
                photo.inline_preview = None;
            }
            let deleted = v.deleted == Some(true);
            if deleted {
                v.deleted = None;
            }
            let decoded =
                contact_reads::cached_profile(&v.encode_to_vec(), v.id).map_err(|_| invalid())?;
            (v.id, if deleted { vec![] } else { profile(decoded)? })
        }
        None => return Err(invalid()),
    };
    if id <= 0 {
        return Err(invalid());
    }
    Ok(if bytes.is_empty() {
        unavailable(id)
    } else {
        DirectoryPeer {
            id,
            basic: Some(bytes),
            extended: None,
        }
    })
}

// Disclosure removal wins even without a clock. Otherwise compare representations
// only for the same gallery selection and immutable main; legacy captures stay frozen.
fn merge_photo(previous: &UserProfile, current: &mut UserProfile) -> Result<(), E> {
    let Some((old, new)) = previous.photo.as_ref().zip(current.photo.as_mut()) else {
        return Ok(());
    };
    if old.photo_id != new.photo_id || old.file_id != new.file_id {
        return Ok(());
    }
    if matches!((old.representation_revision, new.representation_revision), (Some(a), Some(b)) if a == b)
        && new.thumbnail.is_some()
        && old.thumbnail != new.thumbnail
    {
        return Err(invalid());
    }
    if old.representation_revision.is_none()
        || new.representation_revision.is_none()
        || matches!((old.representation_revision, new.representation_revision), (Some(a), Some(b)) if b < a)
    {
        new.representation_revision = old.representation_revision;
        new.thumbnail = new.thumbnail.as_ref().and(old.thumbnail.as_ref()).map(|v| {
            contact_reads::UserPhotoThumbnail {
                file_id: v.file_id,
                width: v.width,
                height: v.height,
            }
        });
    }
    Ok(())
}

/// An authorized basic sidecar replaces semantics, not an older representation of
/// the same selected main. It never authorizes retaining a previous full profile.
pub(super) fn merge_basic(previous: &DirectoryPeer, incoming: &mut DirectoryPeer) -> Result<(), E> {
    if previous.id != incoming.id {
        return Err(invalid());
    }
    if let (Some(old), Some(new)) = (previous.basic.as_deref(), incoming.basic.as_deref()) {
        if !old.is_empty() && !new.is_empty() {
            let old = contact_reads::cached_profile(old, previous.id).map_err(|_| invalid())?;
            let mut new = contact_reads::cached_profile(new, incoming.id).map_err(|_| invalid())?;
            merge_photo(&old, &mut new)?;
            incoming.basic = Some(profile(new)?);
        }
    }
    Ok(())
}

async fn refresh_basic(scope: &mut Scope, ids: &[i64]) -> Result<(), E> {
    let caller = scope.client.clone();
    let result = scope
        .remote(caller.load_users(scope.owner, ids.to_vec()))
        .await?;
    let mut rows = Vec::new();
    let mut failure = None;
    match result {
        Ok(users) => {
            for user in users {
                match user {
                    UserLookup::Empty { user_id } => rows.push(unavailable(user_id)),
                    UserLookup::Data { profile: v } => {
                        let id = v.user_id;
                        match profile(*v) {
                            Ok(bytes) if bytes.is_empty() => rows.push(unavailable(id)),
                            Ok(bytes) => rows.push(DirectoryPeer {
                                id,
                                basic: Some(bytes),
                                extended: None,
                            }),
                            Err(error) => {
                                failure = Some(error);
                                rows.push(DirectoryPeer {
                                    id,
                                    basic: None,
                                    extended: None,
                                });
                            }
                        }
                    }
                }
            }
        }
        Err(error) => {
            let error = user_error(error);
            if !withdraw_on_error(&error) {
                return Err(error);
            }
            scope
                .commit(Write::Users(
                    ids.iter()
                        .map(|&id| DirectoryPeer {
                            id,
                            basic: None,
                            extended: None,
                        })
                        .collect(),
                ))
                .await?;
            return Err(error);
        }
    }
    // Withdraw old full data before waiting on any individual read. A cancellation
    // here must not resurrect an earlier, more permissive disclosure.
    scope.commit_basic(rows).await?;
    failure.map_or(Ok(()), Err)
}

const EXTENDED_PER_TURN: usize = 8;

// A basic snapshot with a missing extension needs only the single-user read.
fn plan(rows: Vec<DirectoryPeer>) -> (Vec<i64>, Vec<DirectoryPeer>) {
    let mut basic = Vec::new();
    let mut extended = Vec::new();
    for row in rows {
        if row.basic.is_none() {
            basic.push(row.id);
        } else if row.extended.is_none() && extended.len() < EXTENDED_PER_TURN {
            extended.push(row);
        }
    }
    (basic, extended)
}

async fn refresh_extended(
    scope: &mut Scope,
    rows: Vec<DirectoryPeer>,
) -> Result<(bool, Option<E>), E> {
    let mut failure = None;
    let mut progressed = false;
    for peer in rows {
        let id = peer.id;
        if scope.withdrawn.contains(&id) {
            continue;
        }
        let basic = peer.basic.as_deref().ok_or_else(invalid)?;
        if basic.is_empty() {
            scope.commit(Write::Users(vec![unavailable(id)])).await?;
            progressed = true;
            continue;
        }
        // Rotate before handoff. If interrupted, this peer stays incomplete
        // but no longer blocks the next peer on every successive wake.
        scope
            .commit(Write::Users(vec![DirectoryPeer {
                id,
                basic: Some(basic.to_vec()),
                extended: None,
            }]))
            .await?;
        let caller = scope.client.clone();
        let response = scope
            .remote(caller.load_user_profile(scope.owner, id))
            .await?;
        let row = match response {
            Ok(mut v) => {
                let previous = contact_reads::cached_profile(basic, id).map_err(|_| invalid())?;
                merge_photo(&previous, &mut v)?;
                let basic = Some(restrict_basic(basic, &v)?);
                match profile(v) {
                    Ok(bytes) if bytes.is_empty() => unavailable(id),
                    Ok(bytes) => DirectoryPeer {
                        id,
                        basic,
                        extended: Some(bytes),
                    },
                    Err(error) => {
                        failure = Some(error);
                        DirectoryPeer {
                            id,
                            basic,
                            extended: None,
                        }
                    }
                }
            }
            Err(UserReadError::Client(e))
                if matches!(e.code(), ErrorCode::NotFound | ErrorCode::PermissionDenied)
                    && !e.is_unknown_outcome() =>
            {
                unavailable(id)
            }
            Err(error) => {
                failure = Some(user_error(error));
                continue;
            }
        };
        progressed |= row.extended.is_some();
        scope.commit(Write::Users(vec![row])).await?;
    }
    Ok((progressed, failure))
}

fn user_error(error: UserReadError) -> E {
    match error {
        UserReadError::Client(e) => e,
        _ => invalid(),
    }
}

// A transport interruption is not a withdrawal. Already invalidated slots stay unknown.
fn withdraw_on_error(error: &E) -> bool {
    matches!(error, E::Codec(_))
        || matches!(
            error.code(),
            ErrorCode::NotFound
                | ErrorCode::PermissionDenied
                | ErrorCode::Unauthenticated
                | ErrorCode::DataLoss
        )
}
fn contact_error(error: ContactReadError) -> E {
    match error {
        ContactReadError::Client(e) => e,
        _ => invalid(),
    }
}

async fn scan_blocks(scope: &mut Scope) -> Result<p::GetBlockedResponse, E> {
    let caller = scope.client.clone();
    let mut rows = p::GetBlockedResponse::default();
    let mut seen = HashSet::new();
    let mut offset = 0;
    // Bound even a forged total. Filtered windows advance by requested size;
    // undisclosed slots keep the result partial, including an empty first page.
    while offset < 50_000 {
        let page = scope
            .remote(caller.load_blocked_peers(scope.owner, offset, 100))
            .await?
            .map_err(contact_error)?;
        if offset > 0 && page.total_count != rows.count {
            return Err(invalid());
        }
        rows.count = page.total_count;
        for peer_id in page.peer_ids {
            if !seen.insert(peer_id) {
                return Err(invalid());
            }
            rows.blocked.push(p::PeerBlocked { peer_id });
        }
        offset += 100;
        if offset >= rows.count {
            break;
        }
    }
    Ok(rows)
}

/// Rotate before handoff, including cancellation. A failed bootstrap page is
/// retried on the next pass without erasing its last authorized snapshot.
pub(crate) async fn sync(client: &Client, owner: i64, state: &mut Refresh) -> Result<(), E> {
    if turn(client, owner, state).await? {
        client
            .bound_transfer_generation()
            .ok_or_else(changed)?
            .account_updates
            .repair(true, false);
    }
    Ok(())
}

// One retrieval lane per turn lets mandatory withdrawals interrupt without
// repeatedly restarting the first list or starving single-user extensions.
async fn turn(client: &Client, owner: i64, state: &mut Refresh) -> Result<bool, E> {
    let mut scope = Scope::bound(client, owner).await?;
    if client
        .outgoing_active
        .lock()
        .unwrap_or_else(|e| e.into_inner())
        .contains(COMMAND)
    {
        return Err(E::Sync("directory command pending".into()));
    }
    let lists = scope.local_preparation(Storage::directory_lists).await?;
    let caller = scope.client.clone();
    for _ in 0..5 {
        let lane = state.next;
        state.next = (lane + 1) % 5;
        if lane == 0 && (lists.contacts.is_none() || state.lists & 1 != 0) {
            let list = scope
                .remote(caller.load_contacts(owner))
                .await?
                .map_err(contact_error)
                .and_then(contacts);
            match list {
                Ok(list) => {
                    let ids = list
                        .contacts
                        .iter()
                        .map(|v| v.user_id)
                        .filter(|&id| id != owner)
                        .collect();
                    scope
                        .commit(Write::Contacts(Some(list.encode_to_vec()), ids))
                        .await?;
                    state.lists &= !1;
                }
                Err(e) => {
                    if withdraw_on_error(&e) {
                        scope.commit(Write::Contacts(None, vec![])).await?;
                    }
                    return Err(e);
                }
            }
            return Ok(true);
        }
        if lane == 1 && (lists.saved.is_none() || state.lists & 2 != 0) {
            match scope.remote(caller.load_saved_contacts(owner)).await? {
                Ok(list) => {
                    scope.commit(Write::Saved(Some(saved(list)))).await?;
                    state.lists &= !2;
                }
                Err(e) => {
                    let e = contact_error(e);
                    if withdraw_on_error(&e) {
                        scope.commit(Write::Saved(None)).await?;
                    }
                    return Err(e);
                }
            }
            return Ok(true);
        }
        if lane == 2 && (lists.blocked.is_none() || state.lists & 4 != 0) {
            match scan_blocks(&mut scope).await {
                Ok(list) => {
                    let ids = list.blocked.iter().map(|v| v.peer_id).collect();
                    scope
                        .commit(Write::Blocked(Some(list.encode_to_vec()), ids))
                        .await?;
                    state.lists &= !4;
                }
                Err(e) => {
                    if withdraw_on_error(&e) {
                        scope.commit(Write::Blocked(None, vec![])).await?;
                    }
                    return Err(e);
                }
            }
            return Ok(true);
        }
        if lane == 3 {
            if state.bootstrap.is_none() && state.retry_bootstrap {
                state.bootstrap = Some(0);
                state.retry_bootstrap = false;
            }
            let Some(after) = state.bootstrap else {
                continue;
            };
            let ids = scope
                .local_preparation(move |db, key| db.directory_refresh_ids(key, after, true))
                .await?;
            state.bootstrap = if ids.len() == 100 {
                ids.last().copied()
            } else {
                None
            };
            if ids.is_empty() {
                continue;
            }
            // Mark before await: an interrupted page needs revalidation too.
            let retry = state.retry_bootstrap;
            state.retry_bootstrap = true;
            refresh_basic(&mut scope, &ids).await?;
            state.retry_bootstrap = retry;
            return Ok(true);
        }
        if lane != 4 {
            continue;
        }
        let mut failure = None;
        let (basic, extended, extended_first, backlog) = scope
            .local_preparation(|db, key| {
                let ids = db.directory_refresh_ids(key, 0, false)?;
                let (basic, extended) = plan(db.directory_peers(key, &ids)?);
                let extended_first = extended
                    .first()
                    .is_some_and(|peer| Some(&peer.id) == ids.first());
                let backlog = ids.len() > basic.len() + extended.len();
                Ok((basic, extended, extended_first, backlog))
            })
            .await?;
        if basic.is_empty() && extended.is_empty() {
            continue;
        }
        // Honor queue age across lanes. A continuously invalidated basic ID
        // must not put a batch RPC in front of every pending extension.
        if !basic.is_empty() {
            // Rotate only already-missing slots. Neither a transport failure nor
            // an interrupted bootstrap is a reason to erase a valid snapshot.
            scope
                .commit(Write::Users(
                    basic
                        .iter()
                        .map(|&id| DirectoryPeer {
                            id,
                            basic: None,
                            extended: None,
                        })
                        .collect(),
                ))
                .await?;
        }
        if !extended_first && !basic.is_empty() {
            if let Err(error) = refresh_basic(&mut scope, &basic).await {
                failure = Some(error);
            }
        }
        let (progressed, failed) = refresh_extended(&mut scope, extended).await?;
        if extended_first && !basic.is_empty() {
            if let Err(error) = refresh_basic(&mut scope, &basic).await {
                failure = Some(error);
            }
        }
        // Drain unattempted peers before backing off on a failed tail. Do
        // not self-wake a turn consisting entirely of failures.
        if !backlog || (!progressed && basic.is_empty()) {
            failure = failure.or(failed);
        }
        return failure.map_or(Ok(true), Err);
    }
    Ok(false)
}
