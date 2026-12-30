//! Owner-only preference state. Queries never enter the transport or start repair.
use crate::{
    cache_read::read_db, client::self_profile::account_scope, Account, Client,
    SensitiveContentPreference, TinkleError,
};
use prost::Message;
use std::{collections::BTreeSet, sync::Arc};
use syntra_core::SyntraError;
use tinkle_sdk_schema::{
    methods::accountservice as rpc,
    proto::{self as p, update::Change},
};
use tinkle_sdk_storage::preferences::{Snapshot, Value};

mod model;
pub use model::*;
mod commands;
#[cfg(test)]
mod tests;

const NOTIFICATIONS: [u8; 3] = [7, 8, 9];
const CONTENT: u8 = 10;
const GALLERY: u8 = 11;
const SESSIONS: u8 = 12;

fn invalid() -> TinkleError {
    TinkleError::Codec("invalid account preference".into())
}
fn retired() -> TinkleError {
    TinkleError::Sync("account preference scope changed".into())
}
fn rejected_projection(error: &TinkleError) -> bool {
    matches!(
        error,
        TinkleError::Codec(_)
            | TinkleError::Syntra(SyntraError::Rpc {
                code: crate::ErrorCode::PermissionDenied | crate::ErrorCode::NotFound,
                ..
            })
    )
}
fn sanitized(mut error: TinkleError) -> TinkleError {
    if let TinkleError::Syntra(SyntraError::Rpc { message, .. }) = &mut error {
        *message = "account preference request failed".into()
    }
    error
}
fn encoded(slot: u8, message: &impl Message) -> Value {
    Value {
        slot,
        payload: message.encode_to_vec(),
        gallery_revision: None,
    }
}
fn decode<T: Message + Default>(bytes: &[u8]) -> Result<T, TinkleError> {
    if bytes.len() > 131072 {
        return Err(invalid());
    }
    T::decode(bytes).map_err(|_| invalid())
}

// Check cardinality before decoding can merge two settings or discard an earlier
// change from a malformed oneof. A listing may contain zero configured rows.
fn decode_response<T: Message + Default>(method: &str, mut bytes: &[u8]) -> Result<T, TinkleError> {
    use prost::encoding::{decode_key, WireType::LengthDelimited};
    fn field<'a>(input: &mut &'a [u8]) -> Result<(u32, &'a [u8]), TinkleError> {
        let (tag, LengthDelimited) = decode_key(input).map_err(|_| invalid())? else {
            return Err(invalid());
        };
        let len = prost::decode_length_delimiter(&mut *input).map_err(|_| invalid())?;
        let bytes = *input;
        let (body, rest) = bytes.split_at_checked(len).ok_or_else(invalid)?;
        *input = rest;
        Ok((tag, body))
    }
    if bytes.len() > 131072 {
        return Err(invalid());
    }
    let wire = bytes;
    let max = if matches!(
        method,
        rpc::GET_NOTIFICATION_SETTINGS | rpc::RESET_NOTIFICATION_SETTINGS
    ) {
        3
    } else {
        1
    };
    let mut settings = 0;
    let mut updates = 0;
    while !bytes.is_empty() {
        match field(&mut bytes)? {
            (1, _) if settings < max => settings += 1,
            (2, mut update)
                if updates < 4096
                    && matches!(
                        method,
                        rpc::SET_PRIVACY
                            | rpc::RESET_NOTIFICATION_SETTINGS
                            | rpc::UPDATE_NOTIFICATION_SETTING
                    ) =>
            {
                if !update.is_empty() {
                    field(&mut update)?;
                }
                if !update.is_empty() {
                    return Err(invalid());
                }
                updates += 1;
            }
            _ => return Err(invalid()),
        }
    }
    decode(wire)
}

fn generation(client: &Client) -> Option<(u128, u64)> {
    let g = client.session_generation().ok()?;
    if g.source_revision != client.transfer_application_fence().ok()?.1 {
        return None;
    }
    client.session_state.preference_epoch(&g)
}

fn stamp((epoch, demand): (u128, u64), slot: u8) -> String {
    if slot == SESSIONS {
        format!("{epoch:032x}:{demand}")
    } else {
        format!("{epoch:032x}")
    }
}

struct Scope {
    client: Client,
    owner: i64,
    key: String,
    snapshot: Arc<Snapshot>,
    generation: Option<String>,
}
impl Scope {
    async fn capture(client: &Client, owner: i64, remote: bool) -> Result<Self, TinkleError> {
        let (epoch, revision) = client.transfer_application_fence()?;
        let mut client = client.for_read_scope(epoch, revision);
        if remote {
            let g = client.session_generation()?;
            if client
                .bound_transfer_generation()
                .is_some_and(|b| !Arc::ptr_eq(b, &g))
                || g.source_revision != revision
                || !client.session_state.active_on(&g)
            {
                return Err(retired());
            }
            client = client.for_session_generation(g);
        }
        let key = account_scope(&client, owner).await?;
        let db = client.sqlite_storage().ok_or_else(retired)?;
        let scope = key.clone();
        let snapshot = Arc::new(
            read_db(move || db.preference_snapshot(&format!("user:{owner}"), &scope)).await?,
        );
        let generation = generation(&client).map(|g| stamp(g, CONTENT));
        let result = Self {
            client,
            owner,
            key,
            snapshot,
            generation,
        };
        result.check().await?;
        Ok(result)
    }
    async fn check(&self) -> Result<(), TinkleError> {
        if account_scope(&self.client, self.owner).await? != self.key {
            return Err(retired());
        }
        self.client.transfer_application_fence()?;
        if self
            .client
            .bound_transfer_generation()
            .is_some_and(|g| !self.client.session_state.active_on(g) || self.generation.is_none())
        {
            return Err(retired());
        }
        Ok(())
    }
    fn fresh(&self, slot: u8) -> bool {
        self.generation
            .as_ref()
            .is_some_and(|g| self.snapshot.entry(slot).is_some_and(|r| r.fresh(g)))
    }
    async fn withdraw(&mut self, slots: Vec<u8>) -> Result<(), TinkleError> {
        self.check().await?;
        let snapshot = self.snapshot.clone();
        self.snapshot = Arc::new(
            self.client
                .cloud_db(move |db| db.invalidate_preferences(&snapshot, &slots))
                .await?,
        );
        self.check().await
    }
    async fn commit(&self, values: Vec<Value>) -> Result<(), TinkleError> {
        self.check().await?;
        let snapshot = self.snapshot.clone();
        let generation = self.generation.clone().ok_or_else(retired)?;
        self.client
            .cloud_db(move |db| db.commit_preferences(&snapshot, &generation, &values))
            .await?;
        self.check().await
    }
    async fn call<T: Message + Default>(
        &self,
        method: &str,
        request: impl Message,
    ) -> Result<T, TinkleError> {
        self.check().await?;
        let result = self
            .client
            .call_raw(method, request.encode_to_vec(), 10000)
            .await
            .map_err(sanitized);
        // A closed socket must not turn an ambiguous RPC into a definite refusal.
        let checked = self.check().await;
        let bytes = result?;
        checked?;
        let reply = decode_response(method, &bytes);
        if reply.is_err()
            && matches!(
                method,
                rpc::SET_PRIVACY
                    | rpc::UPDATE_NOTIFICATION_SETTING
                    | rpc::RESET_NOTIFICATION_SETTINGS
            )
        {
            // An undecodable envelope can hide sibling withdrawals. Recover only
            // through the original generation's coordinator, never by resending.
            if let Some(g) = self.client.bound_transfer_generation() {
                g.account_updates.all();
            }
        }
        reply
    }
}

async fn local<T>(
    client: &Client,
    owner: i64,
    slot: u8,
    parse: impl FnOnce(&[u8]) -> Result<T, TinkleError>,
) -> Result<Option<LocalPreference<T>>, TinkleError> {
    let (scope, value) = local_preparation(client, owner, slot, parse).await?;
    // Final public delivery must not wait behind a writer after the last await.
    client
        .sqlite_storage()
        .ok_or_else(retired)?
        .try_check_preference_slot(&scope.snapshot, slot)
        .map_err(|_| retired())?;
    Ok(value)
}

async fn local_preparation<T>(
    client: &Client,
    owner: i64,
    slot: u8,
    parse: impl FnOnce(&[u8]) -> Result<T, TinkleError>,
) -> Result<(Scope, Option<LocalPreference<T>>), TinkleError> {
    let scope = Scope::capture(client, owner, false).await?;
    let entry = scope.snapshot.entry(slot).ok_or_else(invalid)?;
    let value = entry
        .payload()
        .filter(|bytes| !NOTIFICATIONS.contains(&slot) || !bytes.is_empty())
        .map(parse)
        .transpose()?;
    let db = client.sqlite_storage().ok_or_else(retired)?;
    let snapshot = scope.snapshot.clone();
    read_db(move || db.check_preference_slot(&snapshot, slot)).await?;
    scope.check().await?;
    let fresh = generation(&scope.client).is_some_and(|g| entry.fresh(&stamp(g, slot)));
    let profile = scope
        .client
        .retirement
        .current()
        .and_then(|b| b.profile.get().cloned());
    if slot == GALLERY && profile.as_ref().is_some_and(|p| p.gallery_changing()) {
        return Ok((scope, None));
    }
    if profile.is_some_and(|p| !p.withdrawals.settled()) {
        return Err(TinkleError::CursorStore(
            "preference withdrawal pending".into(),
        ));
    }
    Ok((scope, value.map(|value| LocalPreference { value, fresh })))
}

fn decode_gallery(bytes: &[u8]) -> Result<PrivateGallery, TinkleError> {
    let row: GalleryRow = decode(bytes)?;
    gallery(row.revision, row.selected, row.ids)
}

pub(crate) async fn gallery_before_change(
    client: &Client,
    owner: i64,
) -> Result<Option<PrivateGallery>, TinkleError> {
    // Internal receipt evidence is not a public delivery. Withdrawal still fences the write.
    let (_, value) = local_preparation(client, owner, GALLERY, decode_gallery).await?;
    Ok(value.map(|row| row.value))
}

impl Account<'_> {
    /// None also covers an explicitly unconfigured category. Only synchronization
    /// distinguishes this from a miss; neither can supply preference defaults.
    pub async fn local_notification_preference(
        &self,
        owner: i64,
        category: NotificationCategory,
    ) -> Result<Option<LocalPreference<NotificationPreference>>, TinkleError> {
        local(self.client, owner, 6 + category as u8, |bytes| {
            notification(decode(bytes)?, category)
        })
        .await
    }
    /// Only the protected owner can inspect historical rules. Stale exceptions
    /// cannot authorize disclosure or substitute for a mutation preflight.
    pub async fn local_privacy_preference(
        &self,
        owner: i64,
        topic: PrivacyTopic,
    ) -> Result<Option<LocalPreference<PrivacyPreference>>, TinkleError> {
        local(self.client, owner, topic as u8, |bytes| {
            privacy(owner, topic, decode(bytes)?)
        })
        .await
    }
    pub async fn local_sensitive_content(
        &self,
        owner: i64,
    ) -> Result<Option<LocalPreference<SensitiveContentPreference>>, TinkleError> {
        local(self.client, owner, CONTENT, |bytes| match bytes {
            [0] => Ok(SensitiveContentPreference::Disabled),
            [1] => Ok(SensitiveContentPreference::Enabled),
            _ => Err(invalid()),
        })
        .await
    }
    pub async fn local_owner_photo_gallery(
        &self,
        owner: i64,
    ) -> Result<Option<LocalPreference<PrivateGallery>>, TinkleError> {
        local(self.client, owner, GALLERY, decode_gallery).await
    }
    /// Historical device labels, not a list of currently authorized devices.
    pub async fn local_session_summaries(
        &self,
        owner: i64,
    ) -> Result<Option<LocalPreference<Vec<SessionSummary>>>, TinkleError> {
        local(self.client, owner, SESSIONS, |bytes| {
            decode::<DeviceRows>(bytes)?.summaries()
        })
        .await
    }
}

pub(crate) fn affected(owner: i64, changes: &[p::Update]) -> BTreeSet<u8> {
    if changes.is_empty() || changes.len() > 4096 {
        return (1..=SESSIONS).collect();
    }
    let mut slots = BTreeSet::new();
    for update in changes {
        match &update.change {
            Some(Change::ReconciliationRequired(_)) | None => return (1..=SESSIONS).collect(),
            Some(Change::PrivacyChanged(h)) => match PrivacyTopic::try_from(h.kind) {
                Ok(t) => {
                    slots.insert(t as u8);
                }
                Err(_) => slots.extend(1..=6),
            },
            Some(Change::NotificationSettingsChanged(h)) => {
                if h.scopes.is_empty()
                    || h.scopes.len() > 32
                    || h.scopes
                        .iter()
                        .any(|&s| NotificationCategory::try_from(s).is_err())
                {
                    slots.extend(NOTIFICATIONS)
                } else {
                    slots.extend(h.scopes.iter().map(|&s| 6 + s as u8))
                }
            }
            Some(Change::ContentSettingsChanged(_)) => {
                slots.insert(CONTENT);
            }
            Some(Change::ProfilePhotosChanged(h)) if h.user_id == owner => {
                slots.insert(GALLERY);
            }
            Some(Change::SessionChanged(h))
                if tinkle_sdk_schema::sync::session_id(&h.session_id) =>
            {
                slots.insert(SESSIONS);
            }
            _ => {}
        }
    }
    slots
}

pub(crate) async fn invalidate(
    client: &Client,
    owner: i64,
    changes: &[p::Update],
) -> Result<(), TinkleError> {
    let slots = affected(owner, changes);
    if slots.is_empty() {
        return Ok(());
    }
    let mut scope = Scope::capture(client, owner, true).await?;
    scope.invalidate_slots(slots).await
}

// Retain all accepted negatives before a protected-store or SQLite await. The
// enrollment writer, not this caller, owns completion and failed-write retries.
fn retain_reply_hints(
    client: &Client,
    owner: i64,
    changes: &[p::Update],
    slots: &BTreeSet<u8>,
) -> Result<(), TinkleError> {
    let generation = client.bound_transfer_generation().ok_or_else(retired)?;
    let (_, revision) = client.transfer_application_fence()?;
    if revision != generation.source_revision
        || !client.session_state.active_on(generation)
        || !Arc::ptr_eq(&client.session_generation()?, generation)
    {
        return Err(retired());
    }
    let changes: Vec<_> = changes
        .iter()
        .map(|u| {
            if u.change.is_none() {
                p::Update {
                    change: Some(Change::ReconciliationRequired(Default::default())),
                }
            } else {
                u.clone()
            }
        })
        .collect();
    if let Some(profile) = generation.profile.get() {
        if profile.owner != owner {
            return Err(retired());
        }
        if changes.iter().any(|u| {
            matches!(&u.change,
                Some(Change::UserChanged(v)) if v.user_id == owner
            ) || matches!(u.change, Some(Change::ReconciliationRequired(_)))
        }) {
            generation.invalidate_profile();
        }
        let directory = if crate::directory::withdrawal(&changes).is_some() {
            changes.as_slice()
        } else {
            &[]
        };
        crate::account_sync::retain_account(
            generation,
            directory,
            &slots.iter().copied().collect::<Vec<_>>(),
            &tokio::runtime::Handle::current(),
        );
    }
    if slots.contains(&SESSIONS) {
        client.session_state.dirty(Some(generation.clone()));
    }
    Ok(())
}

async fn reply_negatives_ready(client: &Client, owner: i64) -> Result<(), TinkleError> {
    if let Some(profile) = client
        .bound_transfer_generation()
        .and_then(|g| g.profile.get())
    {
        let account = account_scope(client, owner).await;
        let own_profile = profile.negative_ready().await;
        account?;
        own_profile?;
    }
    Ok(())
}

pub(crate) async fn reply_account_hints(
    client: &Client,
    owner: i64,
    changes: &[p::Update],
) -> Result<(), TinkleError> {
    let slots = if changes.is_empty() {
        BTreeSet::new()
    } else {
        affected(owner, changes)
    };
    retain_reply_hints(client, owner, changes, &slots)?;
    // General negatives must not be suppressed by a failed account write.
    let _ = reply_general_hints(client, changes).await;
    reply_negatives_ready(client, owner).await
}

pub(crate) async fn reply_general_hints(
    client: &Client,
    changes: &[p::Update],
) -> Result<(), TinkleError> {
    let generation = client.bound_transfer_generation().ok_or_else(retired)?;
    // Keep the shared router's future off nested caller/worker stacks.
    Box::pin(crate::service_catalog::route_domain_hints(
        client, generation, changes,
    ))
    .await
}

// An unusable receipt can hide withdrawals anywhere in the bounded envelope.
// Recover only observations on its original scope; never salvage a positive value.
pub(crate) async fn unusable_reply(client: &Client, owner: i64) -> Result<(), TinkleError> {
    let changes = [p::Update {
        change: Some(Change::ReconciliationRequired(Default::default())),
    }];
    reply_account_hints(client, owner, &changes).await
}
impl Scope {
    async fn invalidate_slots(&mut self, slots: BTreeSet<u8>) -> Result<(), TinkleError> {
        let review = slots.contains(&SESSIONS);
        self.withdraw(slots.into_iter().collect()).await?;
        if review {
            self.client
                .session_state
                .dirty(self.client.bound_transfer_generation().cloned())
        }
        Ok(())
    }
    async fn refresh(&self, slot: u8) -> Result<Vec<Value>, TinkleError> {
        let account = self.client.account();
        let value = match slot {
            1..=6 => {
                let kind = i32::from(slot);
                let reply: p::GetPrivacyResponse = self
                    .call(rpc::GET_PRIVACY, p::GetPrivacyRequest { kind })
                    .await?;
                let pref = privacy(
                    self.owner,
                    kind.try_into()?,
                    reply.setting.ok_or_else(invalid)?,
                )?;
                encoded(slot, &pref.setting())
            }
            7 => {
                let reply: p::GetNotificationSettingsResponse = self
                    .call(
                        rpc::GET_NOTIFICATION_SETTINGS,
                        p::GetNotificationSettingsRequest {},
                    )
                    .await?;
                return notifications(reply.settings);
            }
            CONTENT => {
                self.check().await?;
                let state = account
                    .load_sensitive_content(self.owner)
                    .await
                    .map_err(sanitized)?;
                content(state)
            }
            GALLERY => {
                self.check().await?;
                let g = account
                    .get_owner_photo_gallery_for(self.owner)
                    .await
                    .map_err(sanitized)?;
                let mut value = encoded(
                    slot,
                    &GalleryRow {
                        revision: g.gallery_revision,
                        selected: g.selected_photo_id,
                        ids: g.photos.into_iter().map(|p| p.photo_id).collect(),
                    },
                );
                value.gallery_revision = Some(g.gallery_revision);
                value
            }
            _ => return Err(invalid()),
        };
        Ok(vec![value])
    }
}

fn content(state: SensitiveContentPreference) -> Value {
    Value {
        slot: CONTENT,
        payload: vec![u8::from(state == SensitiveContentPreference::Enabled)],
        gallery_revision: None,
    }
}

// Do not let an ordinary repair fill a withdrawn slot while its command is in flight.
struct Flight<'a>(&'a Client, bool);
const FLIGHT: &str = "/account/preferences";
impl<'a> Flight<'a> {
    fn reserve(client: &'a Client) -> Result<Self, TinkleError> {
        if !client
            .outgoing_active
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .insert(FLIGHT.into())
        {
            return Err(TinkleError::Sync("preference work in progress".into()));
        }
        Ok(Self(client, true))
    }
}
impl Drop for Flight<'_> {
    fn drop(&mut self) {
        self.0
            .outgoing_active
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .remove(FLIGHT);
        if self.1 {
            if let Ok(generation) = self.0.session_generation() {
                generation.account_updates.repair(false, true);
            }
        }
    }
}

/// One stale privacy kind, notification list, content or gallery per turn; review owns sessions.
pub(crate) async fn sync(client: &Client, owner: i64, next: &mut usize) -> Result<(), TinkleError> {
    let mut guard = Flight::reserve(client)?;
    guard.1 = false;
    let scope = Scope::capture(client, owner, true).await?;
    const SLOTS: [u8; 9] = [1, 2, 3, 4, 5, 6, 7, CONTENT, GALLERY];
    for _ in 0..SLOTS.len() {
        let slot = SLOTS[*next];
        // Cancellation must yield to unrelated settings on the next turn.
        *next = (*next + 1) % SLOTS.len();
        let slots = if slot == 7 {
            &NOTIFICATIONS[..]
        } else {
            std::slice::from_ref(&slot)
        };
        if slots.iter().all(|&s| scope.fresh(s)) {
            continue;
        }
        match scope.refresh(slot).await {
            Ok(mut values) => {
                // The service lists all categories even for one invalidation.
                // Never overwrite a different category's confirmed command result.
                values.retain(|v| !scope.fresh(v.slot));
                scope.commit(values).await?;
            }
            Err(error) => {
                if rejected_projection(&error) {
                    let slots: Vec<_> = slots
                        .iter()
                        .copied()
                        .filter(|&s| {
                            // A refusal covers the entire RPC. A malformed list cannot
                            // establish new values, but need not erase unrelated scopes.
                            (!matches!(&error, TinkleError::Codec(_)) || !scope.fresh(s))
                                && scope
                                    .snapshot
                                    .entry(s)
                                    .is_some_and(|e| e.payload().is_some())
                        })
                        .collect();
                    if !slots.is_empty() {
                        scope.check().await?;
                        let snapshot = scope.snapshot.clone();
                        scope
                            .client
                            .cloud_db(move |db| {
                                db.begin_preference_change(&snapshot, &slots).map(drop)
                            })
                            .await?;
                    }
                }
                return Err(error);
            }
        }
        scope.check().await?;
        scope
            .client
            .bound_transfer_generation()
            .ok_or_else(retired)?
            .account_updates
            .repair(false, true);
        return Ok(());
    }
    scope.check().await?;
    Ok(())
}

/// Capture before the session coordinator starts its authoritative list read.
pub(crate) struct Review(Scope);
pub(crate) async fn begin_review(client: &Client, owner: i64) -> Result<Review, TinkleError> {
    Ok(Review(Scope::capture(client, owner, true).await?))
}
impl Review {
    pub(crate) fn prepare(self, sessions: &[p::Session]) -> Result<ReviewWrite, TinkleError> {
        let binding = self
            .0
            .client
            .retirement
            .current()
            .filter(|b| b.user_id == self.0.owner && self.0.client.retirement.permits_push(b))
            .ok_or_else(retired)?;
        let rows = DeviceRows::filtered(sessions, &binding.reference.session_id);
        Ok(ReviewWrite(
            self.0,
            rows.ok().map(|r| encoded(SESSIONS, &r)),
        ))
    }

    pub(crate) async fn reject(self, demand: u64, error: &TinkleError) -> Result<(), TinkleError> {
        if !rejected_projection(error) {
            return Ok(());
        }
        ReviewWrite(self.0, None).apply(demand).await
    }
}

// None withdraws a previously eligible summary; it is not an empty device list.
pub(crate) struct ReviewWrite(Scope, Option<Value>);
impl ReviewWrite {
    pub(crate) async fn commit(self, demand: u64) -> Result<(), TinkleError> {
        let rejected = self.1.is_none();
        self.apply(demand).await?;
        if rejected {
            return Err(invalid());
        }
        Ok(())
    }
    async fn apply(self, demand: u64) -> Result<(), TinkleError> {
        let Self(scope, value) = self;
        scope.check().await?;
        let generation = scope
            .client
            .bound_transfer_generation()
            .cloned()
            .ok_or_else(retired)?;
        let coordinator = scope.client.session_state.clone();
        let snapshot = scope.snapshot.clone();
        let epoch = coordinator
            .preference_epoch(&generation)
            .ok_or_else(retired)?;
        if epoch.1 != demand {
            return Err(retired());
        }
        let key = stamp(epoch, SESSIONS);
        scope
            .client
            .cloud_db(move |db| {
                if !coordinator.review_current(&generation, demand) {
                    return Err(tinkle_sdk_storage::StorageError::CacheScopeChanged);
                }
                match value {
                    Some(value) => db.commit_preferences(&snapshot, &key, &[value]),
                    None if snapshot
                        .entry(SESSIONS)
                        .is_some_and(|e| e.payload().is_some()) =>
                    {
                        db.begin_preference_change(&snapshot, &[SESSIONS]).map(drop)
                    }
                    None => Ok(()),
                }
            })
            .await?;
        scope.check().await
    }
}
