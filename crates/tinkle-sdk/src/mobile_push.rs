//! Authenticated mobile push entry points. A platform receipt is local evidence of consent,
//! never evidence of identity, transport authority or access to a conversation.
use crate::{Client, PushEnvelope, PushManager, PushOutcome, PushTokenKind, TinkleError};
use std::{
    sync::Arc,
    time::{Duration, SystemTime, UNIX_EPOCH},
};
use tinkle_sdk_schema::proto as p;
use tokio::time::{timeout_at, Instant};

#[async_trait::async_trait]
pub trait PushPlatform: Send + Sync {
    /// Unix seconds of explicit consent for this deployment/owner; None if OS permission is absent.
    async fn consent(&self, owner: i64) -> Result<Option<f64>, TinkleError>;
    fn token(&self, owner: i64) -> Result<Option<Vec<u8>>, TinkleError>;
    fn store_token(&self, owner: i64, token: Option<Vec<u8>>) -> Result<(), TinkleError>;
}

fn now() -> f64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map_or(0., |d| d.as_secs_f64())
}
fn fresh(delivered: f64, since: f64, at: f64) -> bool {
    since > 0. && delivered >= since && (0.0..=86400.).contains(&(at - delivered))
}

/// Local predicate for a protected handoff, not a session installation. The host
/// must hold the namespace claim and compare the current slot, not a saved copy.
pub fn matches_push_scope(
    record: &crate::SecretBlob,
    deployment: &crate::ServerTrust,
    owner: i64,
    operation: &str,
) -> bool {
    crate::enrollment::retained_metadata(record).is_ok_and(|(trust, status)| {
        &trust == deployment
            && status.user_id == owner
            && status.operation_id == operation
            && crate::enrollment::validate_status(&status).is_ok()
    })
}

pub struct Hint {
    deployment: crate::ServerTrust,
    warm_scope: Option<(Client, (u64, u64))>,
    envelope: PushEnvelope,
    owner: i64,
    delivered: f64,
    since: f64,
}
impl Hint {
    /// Capture only a bounded direct-provider handoff. A cold receipt can wait for restore;
    /// it cannot select an enrollment or cause an authenticated command by itself.
    pub async fn capture(
        client: &Client,
        payload: &[u8],
        delivered: f64,
        selected: Option<i64>,
        platform: &dyn PushPlatform,
    ) -> Result<Option<Self>, TinkleError> {
        if payload.len() > 4096 {
            return Ok(None);
        }
        let Ok(serde_json::Value::Object(mut fields)) = serde_json::from_slice(payload) else {
            return Ok(None);
        };
        // Direct provider callbacks must describe one canonical route. Do not
        // combine competing wrappers or let a compatibility alias override it.
        if fields.keys().any(|key| {
            matches!(
                key.as_str(),
                "custom"
                    | "additionalData"
                    | "additional_data"
                    | "data"
                    | "accountId"
                    | "targetId"
                    | "targetKind"
                    | "messageIds"
                    | "message_id"
                    | "eventId"
                    | "version"
                    | "ver"
                    | "user_id"
                    | "chat_id"
                    | "room_id"
            )
        }) {
            return Ok(None);
        }
        let warm_scope = match selected {
            Some(_) => Some((
                client.background_clone(),
                client.transfer_application_fence()?,
            )),
            None => None,
        };
        let deployment = client.enrollment_trust().await;
        fields.retain(|k, _| {
            matches!(
                k.as_str(),
                "v" | "account_id" | "target_kind" | "target_id" | "message_ids" | "event_id"
            )
        });
        if fields
            .get("message_ids")
            .is_some_and(|v| v.as_array().is_none_or(|ids| ids.len() > 100))
            || fields.get("event_id").is_some_and(|v| {
                v.as_str()
                    .is_none_or(|id| id.trim().is_empty() || id.len() > 128)
            })
        {
            return Ok(None);
        }
        let envelope = crate::parse_push_payload(
            &serde_json::to_vec(&fields).map_err(|_| TinkleError::Codec("invalid push".into()))?,
        )?;
        let Some(owner) = envelope.account_user_id.filter(|id| *id > 0) else {
            return Ok(None);
        };
        if fields
            .get("message_ids")
            .and_then(|v| v.as_array())
            .is_some_and(|ids| ids.len() != envelope.message_ids.len())
            || envelope.message_ids.iter().any(|id| *id <= 0)
            || envelope.version != crate::PUSH_ENVELOPE_VERSION
            || envelope.target().is_none()
            || selected.is_some_and(|s| s != owner)
        {
            return Ok(None);
        }
        let Some(since) = platform.consent(owner).await? else {
            return Ok(None);
        };
        if !fresh(delivered, since, now()) {
            return Ok(None);
        }
        Ok(Some(Self {
            deployment,
            warm_scope,
            envelope,
            owner,
            delivered,
            since,
        }))
    }
    async fn eligible(
        &self,
        client: &Client,
        owner: i64,
        platform: &dyn PushPlatform,
    ) -> Result<bool, TinkleError> {
        Ok(owner == self.owner
            && client.enrollment_trust().await == self.deployment
            && self.warm_scope.as_ref().is_none_or(|(original, fence)| {
                Arc::ptr_eq(&original.session_state, &client.session_state)
                    && client.transfer_application_fence().ok().as_ref() == Some(fence)
            })
            && platform.consent(owner).await? == Some(self.since)
            && fresh(self.delivered, self.since, now()))
    }

    /// Keep the receipt's original application fence rather than recapturing after consent I/O.
    fn scoped_client(&self, client: &Client) -> Result<Client, TinkleError> {
        let (epoch, revision) = match &self.warm_scope {
            Some((_, fence)) => *fence,
            None => client.transfer_application_fence()?,
        };
        let caller = client.for_application_scope(epoch, revision);
        caller.transfer_application_fence()?;
        Ok(caller)
    }
}

pub struct Route {
    pub id: String,
    pub kind: String,
    pub title: String,
}
impl PushEnvelope {
    pub(crate) fn chat_id(&self) -> Option<crate::ChatId> {
        match self.target()?.kind? {
            p::target::Kind::UserId(id) => Some(crate::ChatId::User(id)),
            p::target::Kind::ChatId(id) => Some(crate::ChatId::Room(id)),
        }
    }
}

pub(crate) fn route(envelope: &PushEnvelope, page: &crate::chats::LocalChatPage) -> Option<Route> {
    use crate::chats::ChatKind;
    let [head] = page.chats.as_slice() else {
        return None;
    };
    if page.next.is_some() || head.target_key != envelope.target_key()? {
        return None;
    }
    let kind = match (envelope.target()?.kind?, head.kind) {
        (p::target::Kind::UserId(_), ChatKind::User) => "user",
        (p::target::Kind::ChatId(_), ChatKind::Group) => "group",
        (p::target::Kind::ChatId(_), ChatKind::Channel | ChatKind::Broadcast) => "channel",
        _ => return None,
    };
    Some(Route {
        id: head.target_key.strip_prefix("target:")?.into(),
        kind: kind.into(),
        title: head.title.clone(),
    })
}

// Keep the original application and live Returning generation through every suspension.
struct Scope {
    client: Client,
    generation: Arc<crate::liveness::LiveGeneration>,
}
impl Scope {
    async fn capture(client: &Client, owner: i64) -> Result<Self, TinkleError> {
        let generation = client.session_generation()?;
        let client = client
            .push_account_scope(owner)
            .await?
            .bind_push_connection()?
            .for_session_generation(generation.clone());
        let scope = Self { client, generation };
        scope.check()?;
        Ok(scope)
    }
    fn check(&self) -> Result<(), TinkleError> {
        self.client.check_push_connection()?;
        if !self.client.session_state.active_on(&self.generation) {
            return Err(TinkleError::SignedOut);
        }
        Ok(())
    }
}

impl Client {
    /// Local admission check for native effects. Never selects an account or dials.
    pub async fn check_push_owner(&self, owner: i64) -> Result<(), TinkleError> {
        Scope::capture(self, owner).await?.check()
    }

    pub async fn mobile_open(
        &self,
        owner: i64,
        hint: &Hint,
        platform: &dyn PushPlatform,
    ) -> Result<Option<Route>, TinkleError> {
        let end = Instant::now() + Duration::from_secs(25);
        timeout_at(end, async {
            if !hint.eligible(self, owner, platform).await? {
                return Ok(None);
            }
            let client = hint
                .scoped_client(self)?
                .push_account_scope(owner)
                .await?
                .bind_push_connection()?;
            let generation = client
                .bound_transfer_generation()
                .ok_or(TinkleError::SignedOut)?;
            let revision = generation.dialogs.revision();
            let check = || {
                client.check_push_connection()?;
                generation.dialogs.with_revision(revision, || Ok(()))
            };
            let Some(id) = hint.envelope.chat_id() else {
                return Ok(None);
            };
            let chat = client.chat(id)?;
            let first = chat.local_summary().await?;
            if route(&hint.envelope, &first).is_none()
                || !hint.eligible(self, owner, platform).await?
            {
                return Ok(None);
            }
            let current = chat.local_summary().await?;
            check()?;
            if first.revision != current.revision {
                return Ok(None);
            }
            Ok(route(&hint.envelope, &current))
        })
        .await
        .unwrap_or(Ok(None))
    }

    /// No body, title or provider text is released. Even a successful fetch
    /// cannot present a muted, hidden, self-authored or already read message.
    pub async fn take_push_notice(
        &self,
        owner: i64,
        hint: &Hint,
        platform: &dyn PushPlatform,
    ) -> Result<bool, TinkleError> {
        let client = hint
            .scoped_client(self)?
            .push_account_scope(owner)
            .await?
            .bind_push_connection()?;
        if !hint.eligible(self, owner, platform).await? {
            return Ok(false);
        }
        let Some(id) = hint.envelope.chat_id() else {
            return Ok(false);
        };
        let incarnation = client
            .dialog_incarnation(owner)
            .await?
            .ok_or(TinkleError::SignedOut)?;
        let page = client.chat(id)?.local_summary().await?;
        let [head] = page.chats.as_slice() else {
            return Ok(false);
        };
        let Some(preview) = &head.preview else {
            return Ok(false);
        };
        if route(&hint.envelope, &page).is_none()
            || head.muted
            || head.read_state_pending
            || head.unread_count <= 0
            || head.top_message <= head.read_inbox_max_id
            || preview.from_id <= 0
            || preview.from_id == owner
            || !hint.envelope.message_ids.contains(&head.top_message)
        {
            return Ok(false);
        }
        client.check_push_connection()?;
        let db = client.sqlite_storage().ok_or(TinkleError::SignedOut)?;
        let key = head.target_key.clone();
        let message = head.top_message;
        let wake = crate::push_job_id(&hint.envelope);
        let claimed = crate::cache_read::read_db(move || {
            db.claim_push_notice(
                &format!("user:{owner}"),
                incarnation,
                page.revision,
                &key,
                message,
                &wake,
            )
        })
        .await?;
        let eligible = claimed && hint.eligible(self, owner, platform).await?;
        client.check_push_connection()?;
        Ok(eligible)
    }

    pub async fn mobile_wake(
        &self,
        owner: i64,
        hint: &Hint,
        platform: &dyn PushPlatform,
        budget: Duration,
    ) -> Result<bool, TinkleError> {
        let end = Instant::now() + budget.min(Duration::from_secs(20));
        timeout_at(end, async {
            if !hint.eligible(self, owner, platform).await? || Instant::now() >= end {
                return Ok(false);
            }
            let client = hint
                .scoped_client(self)?
                .push_account_scope(owner)
                .await?
                .bind_push_connection()?;
            if !client.foreground_sync_enabled()
                || self.mobile_open(owner, hint, platform).await?.is_none()
            {
                return Ok(false);
            }
            let outcome = PushManager::new(client.clone())
                .process_push_with_deadline(hint.envelope.clone(), end)
                .await;
            match outcome {
                PushOutcome::Committed { .. } => {
                    if !hint.eligible(self, owner, platform).await? {
                        return Ok(false);
                    }
                    client.check_push_connection()?;
                    Ok(true)
                }
                PushOutcome::Deferred { .. } => Ok(false),
                PushOutcome::Failed { .. } => Err(TinkleError::Sync("push wake failed".into())),
            }
        })
        .await
        .unwrap_or(Ok(false))
    }

    /// Call on the host's account FIFO. Journal raw bytes before registration: a timeout may
    /// have committed. Never remove a failed revocation from the host's retry slot.
    pub async fn mobile_apns(
        &self,
        owner: i64,
        token: Option<Vec<u8>>,
        language: String,
        platform: &dyn PushPlatform,
    ) -> Result<(), TinkleError> {
        use std::fmt::Write;
        fn hex(bytes: &[u8]) -> String {
            bytes
                .iter()
                .fold(String::with_capacity(bytes.len() * 2), |mut s, b| {
                    let _ = write!(s, "{b:02x}");
                    s
                })
        }
        let scope = Scope::capture(self, owner).await?;
        let _registration = self
            .push_registration
            .try_lock()
            .map_err(|_| TinkleError::SecureStore)?;
        let old = platform.token(owner)?;
        if token.is_none() && old.is_none() {
            return Ok(());
        }
        let since = if token.is_some() {
            platform.consent(owner).await?
        } else {
            None
        };
        if token.as_ref().is_some_and(|t| {
            t.is_empty() || t.len() > 4096 || !since.is_some_and(|s| s > 0. && s <= now())
        }) {
            return Err(TinkleError::SignedOut);
        }
        scope.check()?;
        if platform.token(owner)? != old {
            return Err(TinkleError::SecureStore);
        }
        if let Some(old) = old.filter(|t| Some(t) != token.as_ref()) {
            if !scope.client.unregister_push(hex(&old)).await? {
                return Err(TinkleError::Sync("push removal unconfirmed".into()));
            }
            scope.check()?;
            if platform.token(owner)?.as_ref() != Some(&old) {
                return Err(TinkleError::SecureStore);
            }
            platform.store_token(owner, None)?;
        }
        if let Some(token) = token {
            if platform.consent(owner).await? != since {
                return Err(TinkleError::SignedOut);
            }
            scope.check()?;
            if platform
                .token(owner)?
                .is_some_and(|existing| existing != token)
            {
                return Err(TinkleError::SecureStore);
            }
            let encoded = hex(&token);
            platform.store_token(owner, Some(token.clone()))?;
            scope
                .client
                .register_push(encoded, PushTokenKind::Apns, language)
                .await?;
            if platform.consent(owner).await? != since
                || platform.token(owner)?.as_ref() != Some(&token)
            {
                return Err(TinkleError::SignedOut);
            }
            scope.check()?;
        }
        Ok(())
    }
}
