//! Viewer-filtered directory. Local reads never retrieve; authorized sidecars share ingress.
use crate::{
    cache_read::read_db,
    client::self_profile::account_scope,
    contact_reads::{self, Contact, SavedContact, UserProfile},
    Client, Storage, TinkleError as E,
};
use prost::Message;
use std::{collections::HashSet, sync::Arc};
use tinkle_sdk_schema::proto as p;
use tinkle_sdk_storage::{
    directory::{DirectoryFence, DirectoryLists, DirectoryPeer},
    StorageError,
};

pub(crate) mod carriers;
mod refresh;
pub(crate) use refresh::{before_command, invalidate, sync, withdrawal};

/// Capture before a domain read. Its User sidecars are basic disclosure, not
/// extended-profile authority, and must not follow a later directory withdrawal.
pub(crate) struct UserIngress {
    scope: Scope,
    _producer: Option<crate::client::self_profile::AccountProducer>,
}

impl UserIngress {
    pub(crate) async fn capture(client: &Client) -> Result<Option<Self>, E> {
        if client.sqlite_storage().is_none() {
            return Ok(None);
        }
        let owner = {
            let source = client.trust_source.read().await;
            let crate::TrustSource::Returning { trust, enrollment } = &*source else {
                return Ok(None);
            };
            let Some(owner) = enrollment.active_user_id else {
                return Ok(None);
            };
            // Legacy enrollment can admit message reads without a private cache.
            // Once that projection is bound, scope errors must still propagate.
            if client
                .retirement
                .push_enrollment(trust, owner, enrollment.binding())
                .is_none_or(|binding| binding.profile.get().is_none())
            {
                return Ok(None);
            }
            owner
        };
        let producer = client.account_producer()?;
        Ok(Some(Self {
            scope: Scope::bound(client, owner).await?,
            _producer: producer,
        }))
    }

    pub(crate) fn caller(&self) -> &Client {
        &self.scope.client
    }

    /// Negative work must survive both a dropped waiter and a failed transaction.
    /// Unidentifiable/oversized batches conservatively withdraw the directory.
    fn retain_negative(&self, ids: Option<&[i64]>) {
        self.retain_negative_on(ids, &tokio::runtime::Handle::current());
    }

    fn retain_negative_on(&self, ids: Option<&[i64]>, runtime: &tokio::runtime::Handle) {
        if let Some(generation) = self.scope.client.bound_transfer_generation() {
            let entries = negative_entries(self.scope.owner, ids);
            crate::account_sync::retain_directory(generation, &entries, runtime);
        }
    }

    /// ID-only evidence can withdraw a projection, never fill one. Use the
    /// original CAS even for omissions: a delayed page cannot erase a newer read.
    pub(crate) async fn publish_related(
        mut self,
        users: &[p::User],
        ids: Vec<i64>,
        authorized: bool,
    ) -> Result<(), E> {
        self.publish_related_in_scope(users, ids, authorized).await
    }

    async fn publish_related_in_scope(
        &mut self,
        users: &[p::User],
        ids: Vec<i64>,
        authorized: bool,
    ) -> Result<(), E> {
        if users.len() > 512 || ids.len() > 512 {
            self.retain_negative(None);
            return Err(invalid());
        }
        let mut selected = HashSet::new();
        let mut rows = Vec::new();
        let mut valid = authorized;
        for user in users {
            let id = crate::files::user_entity_id(user);
            if id <= 0 || !selected.insert(id) {
                valid = false;
                continue;
            }
            match refresh::basic_user(user) {
                Ok(row) => rows.push(row),
                Err(_) => {
                    valid = false;
                    rows.push(DirectoryPeer {
                        id,
                        basic: None,
                        extended: None,
                    });
                }
            }
        }
        if !valid {
            for row in &mut rows {
                row.basic = None;
                row.extended = None;
            }
        }
        for id in ids {
            if id > 0 && selected.insert(id) {
                rows.push(DirectoryPeer {
                    id,
                    basic: None,
                    extended: None,
                });
            }
        }
        rows.retain(|row| row.id != self.scope.owner);
        if rows.is_empty() {
            return Ok(());
        }
        let affected = rows.iter().map(|row| row.id).collect::<Vec<_>>();
        let result = self.scope.commit_basic(rows).await;
        if result.as_ref().is_err_and(|e| !matches!(e, E::Sync(_))) {
            self.retain_negative(Some(&affected));
        }
        // A losing CAS never gets rebased using the old response. The worker
        // may independently read already-known repair IDs when opted in.
        if let Some(generation) = self.scope.client.bound_transfer_generation() {
            generation.account_updates.repair(true, false);
        }
        result
    }
}

fn negative_entries(owner: i64, ids: Option<&[i64]>) -> Vec<p::Update> {
    let ids = match ids {
        Some(ids) if ids.len() <= 128 => ids
            .iter()
            .copied()
            .filter(|id| *id > 0 && *id != owner)
            .collect(),
        _ => vec![0],
    };
    ids.into_iter()
        .map(|user_id| p::Update {
            change: Some(p::update::Change::UserChanged(p::UserChanged { user_id })),
        })
        .collect()
}

/// Synchronous final read check closes the last await-to-delivery window.
fn reads_ready(client: &Client) -> Result<(), E> {
    if client
        .retirement
        .current()
        .and_then(|b| b.profile.get().cloned())
        .is_some_and(|p| !p.withdrawals.settled())
    {
        return Err(E::CursorStore("directory withdrawal pending".into()));
    }
    Ok(())
}

impl crate::client::MessageReadScope {
    /// Fence body delivery here; the raw RPC owner captures and validates User
    /// sidecars before application decoding. Never re-ingest normalized entities.
    pub(crate) async fn read_users(
        &self,
        call: impl std::future::Future<Output = Result<p::GetMessagesResponse, E>>,
    ) -> Result<p::GetMessagesResponse, E> {
        self.read(call).await
    }
}

impl Client {
    /// History sidecars are owned by the raw request, before any insert-only
    /// entity cache can substitute an older user snapshot.
    pub(crate) async fn history_users(
        &self,
        request: p::GetHistoryRequest,
    ) -> Result<p::GetHistoryResponse, E> {
        self.messages().get_history(request).await
    }
}

/// One requested user. Unknown has no current evidence; unavailable is explicit.
#[derive(PartialEq, Eq)]
pub enum LocalUser {
    Unknown { user_id: i64 },
    Unavailable { user_id: i64 },
    Visible { profile: Box<UserProfile> },
}

/// Matches among known basic users only; not a global user search.
pub struct LocalUserMatches {
    pub revision: i64,
    pub profiles: Vec<UserProfile>,
    pub next_after: Option<i64>,
}

/// An offset into this revision only. Restart pagination after a revision change.
pub struct LocalContacts {
    pub revision: i64,
    pub contacts: Vec<Contact>,
    pub saved_count: i32,
    pub next_offset: Option<u32>,
}

/// Saved numbers are not merged with the viewer-filtered phone field of a user.
pub struct LocalSavedContacts {
    pub revision: i64,
    pub contacts: Vec<SavedContact>,
    pub next_offset: Option<u32>,
}

/// A short or filtered scan can prove a positive membership, not a negative one.
pub struct LocalBlockedPeers {
    pub revision: i64,
    pub peer_ids: Vec<i64>,
    pub total_count: i32,
    pub complete: bool,
    pub next_offset: Option<u32>,
}

struct Scope {
    client: Client,
    owner: i64,
    digest: String,
    db: Arc<Storage>,
    key: DirectoryFence,
    withdrawn: HashSet<i64>,
}

fn changed() -> E {
    E::Sync("directory scope changed".into())
}
fn invalid() -> E {
    E::Codec("invalid directory data".into())
}

impl Scope {
    async fn capture(client: &Client, owner: i64) -> Result<Self, E> {
        let (epoch, revision) = client.transfer_application_fence()?;
        let client = client.for_read_scope(epoch, revision);
        let digest = account_scope(&client, owner).await?;
        let db = client
            .sqlite_storage()
            .ok_or_else(|| E::CursorStore("directory requires SQLite".into()))?;
        let key = Self::fence(db.clone(), owner, digest.clone()).await?;
        client.transfer_application_fence()?;
        Ok(Self {
            client,
            owner,
            digest,
            db,
            key,
            withdrawn: HashSet::new(),
        })
    }

    async fn fence(db: Arc<Storage>, owner: i64, digest: String) -> Result<DirectoryFence, E> {
        read_db(move || db.directory_fence(&format!("user:{owner}"), &digest)).await
    }

    async fn check(&self) -> Result<(), E> {
        self.client.transfer_application_fence()?;
        if self
            .client
            .bound_transfer_generation()
            .is_some_and(|g| !self.client.session_state.active_on(g))
        {
            return Err(changed());
        }
        if account_scope(&self.client, self.owner).await? != self.digest {
            return Err(changed());
        }
        self.client.transfer_application_fence()?;
        Ok(())
    }

    async fn local<T: Send + 'static>(
        &self,
        read: impl FnOnce(&Storage, &DirectoryFence) -> Result<T, StorageError> + Send + 'static,
    ) -> Result<T, E> {
        let value = self.local_preparation(read).await?;
        // Public delivery cannot wait again after the completed worker's check.
        self.db
            .try_check_directory(&self.key)
            .map_err(|_| changed())?;
        Ok(value)
    }

    /// Internal merge/scheduling input, not a public disclosure. Contention must
    /// wait in the existing async workers rather than look like an obsolete CAS.
    /// A later write still consumes this scope's original fence transactionally.
    async fn local_preparation<T: Send + 'static>(
        &self,
        read: impl FnOnce(&Storage, &DirectoryFence) -> Result<T, StorageError> + Send + 'static,
    ) -> Result<T, E> {
        let db = self.db.clone();
        let key = self.key.clone();
        let value = read_db(move || read(&db, &key)).await?;
        self.check().await?;
        if Self::fence(self.db.clone(), self.owner, self.digest.clone()).await? != self.key {
            return Err(changed());
        }
        self.client.transfer_application_fence()?;
        reads_ready(&self.client)?;
        Ok(value)
    }
}

fn slot(peer: DirectoryPeer, extended: bool) -> Result<LocalUser, E> {
    let user_id = peer.id;
    Ok(
        match if extended { peer.extended } else { peer.basic }.as_deref() {
            None => LocalUser::Unknown { user_id },
            Some([]) => LocalUser::Unavailable { user_id },
            Some(bytes) => LocalUser::Visible {
                profile: Box::new(
                    contact_reads::cached_profile(bytes, user_id).map_err(|_| invalid())?,
                ),
            },
        },
    )
}

fn validate_contacts(rows: &p::GetContactsResponse) -> Result<(), E> {
    let mut seen = HashSet::new();
    if rows.saved_count < 0
        || rows.contacts.len() > rows.saved_count as usize
        || rows.contacts.iter().any(|c| {
            c.user_id <= 0 || !contact_reads::valid_id(&c.custom_id) || !seen.insert(&c.custom_id)
        })
    {
        return Err(invalid());
    }
    Ok(())
}

fn matches(query: &str, first: &str, last: Option<&str>, phone: &str) -> bool {
    query.is_empty()
        || phone.contains(query)
        || format!("{first} {}", last.unwrap_or_default())
            .to_lowercase()
            .contains(query)
}

fn page<T>(items: impl Iterator<Item = T>, offset: u32, limit: u32) -> (Vec<T>, Option<u32>) {
    let mut items = items.skip(offset as usize);
    let rows = items.by_ref().take(limit as usize).collect();
    let next = items.next().and_then(|_| offset.checked_add(limit));
    (rows, next)
}

fn query(text: String, limit: u32) -> Result<String, E> {
    if !(1..=100).contains(&limit) || text.len() > 512 {
        return Err(E::Configuration("invalid directory query".into()));
    }
    Ok(text.trim().to_lowercase())
}

fn corrupt(_: impl std::fmt::Display) -> StorageError {
    StorageError::Corrupt("invalid directory cache".into())
}

impl Client {
    /// Scan at most 100 known IDs. Continue after the last examined ID even
    /// when none matched. An unavailable profile never contributes search text.
    pub async fn search_local_users(
        &self,
        owner: i64,
        text: String,
        after: i64,
    ) -> Result<LocalUserMatches, E> {
        if after < 0 {
            return Err(E::Configuration("invalid user position".into()));
        }
        let q = query(text, 100)?;
        Scope::capture(self, owner)
            .await?
            .local(move |db, key| {
                let ids = db.directory_ids(key, after)?;
                let mut profiles = Vec::new();
                for peer in db.directory_peers(key, &ids)? {
                    if let LocalUser::Visible { profile } = slot(peer, false).map_err(corrupt)? {
                        if q.is_empty()
                            || [&profile.name, &profile.username, &profile.phone_number]
                                .into_iter()
                                .flatten()
                                .any(|field| field.to_lowercase().contains(&q))
                        {
                            profiles.push(*profile);
                        }
                    }
                }
                let next_after = ids.last().copied().filter(|_| ids.len() == 100);
                Ok(LocalUserMatches {
                    revision: key.revision(),
                    profiles,
                    next_after,
                })
            })
            .await
    }

    /// Read at most 100 basic slots in caller order, without filling misses.
    pub async fn local_users(&self, owner: i64, ids: Vec<i64>) -> Result<Vec<LocalUser>, E> {
        if ids.len() > 100 || ids.iter().any(|id| *id <= 0) {
            return Err(E::Configuration("invalid directory IDs".into()));
        }
        Scope::capture(self, owner)
            .await?
            .local(move |db, key| {
                db.directory_peers(key, &ids)?
                    .into_iter()
                    .map(|row| slot(row, false).map_err(corrupt))
                    .collect()
            })
            .await
    }

    /// Read the extended projection only, never substituting a basic snapshot.
    /// Self details follow the protected self-profile revision, not peer discovery.
    pub async fn local_user_profile(&self, owner: i64, user_id: i64) -> Result<LocalUser, E> {
        if user_id <= 0 {
            return Err(E::Configuration("invalid directory ID".into()));
        }
        if owner == user_id {
            return self.account().owner_details(owner).await;
        }
        Scope::capture(self, owner)
            .await?
            .local(move |db, key| {
                let peer = db
                    .directory_peers(key, &[user_id])?
                    .pop()
                    .ok_or_else(|| corrupt("slot"))?;
                slot(peer, true).map_err(corrupt)
            })
            .await
    }

    /// Literal name or phone search. Empty query lists contacts; None means unknown.
    pub async fn local_contacts(
        &self,
        owner: i64,
        text: String,
        offset: u32,
        limit: u32,
    ) -> Result<Option<LocalContacts>, E> {
        let q = query(text, limit)?;
        Scope::capture(self, owner)
            .await?
            .local(move |db, key| {
                let Some(bytes) = db.directory_lists(key)?.contacts else {
                    return Ok(None);
                };
                let rows = p::GetContactsResponse::decode(&*bytes).map_err(corrupt)?;
                validate_contacts(&rows).map_err(corrupt)?;
                let (contacts, next_offset) = page(
                    rows.contacts
                        .into_iter()
                        .filter(|c| matches(&q, &c.first_name, c.last_name.as_deref(), &c.phone))
                        .map(contact_reads::contact),
                    offset,
                    limit,
                );
                Ok(Some(LocalContacts {
                    revision: key.revision(),
                    contacts,
                    saved_count: rows.saved_count,
                    next_offset,
                }))
            })
            .await
    }

    /// Search committed saved numbers independently of registered contacts.
    pub async fn local_saved_contacts(
        &self,
        owner: i64,
        text: String,
        offset: u32,
        limit: u32,
    ) -> Result<Option<LocalSavedContacts>, E> {
        let q = query(text, limit)?;
        Scope::capture(self, owner)
            .await?
            .local(move |db, key| {
                let Some(bytes) = db.directory_lists(key)?.saved else {
                    return Ok(None);
                };
                let rows = p::GetSavedResponse::decode(&*bytes).map_err(corrupt)?;
                let (rows, next_offset) = page(
                    rows.contacts
                        .into_iter()
                        .filter(|c| matches(&q, &c.first_name, c.last_name.as_deref(), &c.phone)),
                    offset,
                    limit,
                );
                let contacts = rows
                    .into_iter()
                    .map(contact_reads::saved_contact)
                    .collect::<Result<_, _>>()
                    .map_err(corrupt)?;
                Ok(Some(LocalSavedContacts {
                    revision: key.revision(),
                    contacts,
                    next_offset,
                }))
            })
            .await
    }

    /// Page only the disclosed IDs. None means no committed scan.
    pub async fn local_blocked_peers(
        &self,
        owner: i64,
        offset: u32,
        limit: u32,
    ) -> Result<Option<LocalBlockedPeers>, E> {
        query(String::new(), limit)?;
        Scope::capture(self, owner)
            .await?
            .local(move |db, key| {
                let Some(rows) = blocks(db.directory_lists(key)?, owner)? else {
                    return Ok(None);
                };
                let complete = rows.blocked.len() == rows.count as usize;
                let (peer_ids, next_offset) =
                    page(rows.blocked.into_iter().map(|v| v.peer_id), offset, limit);
                Ok(Some(LocalBlockedPeers {
                    revision: key.revision(),
                    peer_ids,
                    total_count: rows.count,
                    complete,
                    next_offset,
                }))
            })
            .await
    }

    /// None means unknown, including absence from a partial scan.
    pub async fn local_is_blocked(&self, owner: i64, user_id: i64) -> Result<Option<bool>, E> {
        if user_id <= 0 || owner == user_id {
            return Err(E::Configuration("invalid block peer".into()));
        }
        Scope::capture(self, owner)
            .await?
            .local(move |db, key| {
                Ok(blocks(db.directory_lists(key)?, owner)?
                    .and_then(|rows| membership(&rows, user_id)))
            })
            .await
    }
}

fn blocks(
    lists: DirectoryLists,
    owner: i64,
) -> Result<Option<p::GetBlockedResponse>, StorageError> {
    let Some(bytes) = lists.blocked else {
        return Ok(None);
    };
    let rows = p::GetBlockedResponse::decode(&*bytes).map_err(corrupt)?;
    let mut seen = HashSet::new();
    if rows.count < 0
        || rows.blocked.len() > rows.count as usize
        || rows
            .blocked
            .iter()
            .any(|v| v.peer_id <= 0 || v.peer_id == owner || !seen.insert(v.peer_id))
    {
        return Err(corrupt("blocks"));
    }
    Ok(Some(rows))
}

fn membership(rows: &p::GetBlockedResponse, id: i64) -> Option<bool> {
    let found = rows.blocked.iter().any(|v| v.peer_id == id);
    (found || rows.blocked.len() == rows.count as usize).then_some(found)
}
