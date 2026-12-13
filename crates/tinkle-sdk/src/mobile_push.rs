//! Authenticated mobile push entry points. A platform receipt is local evidence of consent,
//! never evidence of identity, transport authority or access to a conversation.
use crate::{Client, PushEnvelope, PushManager, PushOutcome, PushTokenKind, TinkleError};
use std::{
    collections::HashSet,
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
        fields.retain(|k, _| {
            matches!(
                k.as_str(),
                "v" | "account_id" | "target_kind" | "target_id" | "message_ids" | "event_id"
            )
        });
        let envelope = crate::parse_push_payload(
            &serde_json::to_vec(&fields).map_err(|_| TinkleError::Codec("invalid push".into()))?,
        )?;
        let Some(owner) = envelope.account_user_id.filter(|id| *id > 0) else {
            return Ok(None);
        };
        if envelope.version != crate::PUSH_ENVELOPE_VERSION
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
            deployment: client.enrollment_trust().await,
            warm_scope: match selected {
                Some(_) => Some((
                    client.background_clone(),
                    client.transfer_application_fence()?,
                )),
                None => None,
            },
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
fn route(h: &Hint, page: &p::GetDialogsResponse) -> Option<Route> {
    let target = h.envelope.target()?;
    if !page.dialogs.iter().any(|d| d.target == Some(target)) {
        return None;
    }
    let (kind, id, title) = match target.kind? {
        p::target::Kind::UserId(id) => (
            "user",
            id,
            page.users.iter().find_map(|u| match &u.user_type {
                Some(p::user::UserType::Data(u)) if u.id == id => u
                    .name
                    .as_ref()
                    .filter(|s| !s.is_empty())
                    .or(u.username.as_ref()),
                _ => None,
            }),
        ),
        p::target::Kind::ChatId(id) => {
            let chat = page.chats.iter().find(|c| c.chat_id == id);
            let channel = chat.is_some_and(|c| {
                matches!(
                    p::ChatType::try_from(c.chat_type),
                    Ok(p::ChatType::Channel | p::ChatType::Broadcast)
                )
            });
            (
                if channel { "channel" } else { "group" },
                id,
                chat.map(|c| &c.title),
            )
        }
    };
    Some(Route {
        id: format!("{}:{id}", if kind == "user" { "user" } else { "room" }),
        kind: kind.into(),
        title: title
            .filter(|s| !s.is_empty())
            .cloned()
            .unwrap_or_else(|| id.to_string()),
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
            .own_dialog_scope(owner)
            .await?
            .for_session_generation(generation.clone());
        let scope = Self { client, generation };
        scope.check()?;
        Ok(scope)
    }
    fn check(&self) -> Result<(), TinkleError> {
        self.client.transfer_application_fence()?;
        if !self.client.session_state.active_on(&self.generation) {
            return Err(TinkleError::SignedOut);
        }
        Ok(())
    }
}

impl Client {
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
            // Opening explicitly checks dialog access; it is not a push fetch or cache fill.
            let client = hint
                .scoped_client(self)?
                .push_account_scope(owner)
                .await?
                .bind_push_connection()?;
            let mut seen = HashSet::new();
            let mut cursor = None;
            for _ in 0..50 {
                if !hint.eligible(self, owner, platform).await? {
                    return Ok(None);
                }
                client.check_push_connection()?;
                let page = client
                    .messages()
                    .get_dialogs(p::GetDialogsRequest {
                        limit: Some(100),
                        cursor,
                        ..Default::default()
                    })
                    .await?;
                client.check_push_connection()?;
                if let Some(route) = route(hint, &page) {
                    if !hint.eligible(self, owner, platform).await? {
                        return Ok(None);
                    }
                    client.check_push_connection()?;
                    return Ok(Some(route));
                }
                let Some(next) = page
                    .next_cursor
                    .filter(|s| !s.is_empty() && s.len() <= 4096)
                else {
                    break;
                };
                if !seen.insert(next.clone()) {
                    break;
                }
                cursor = Some(next);
            }
            Ok(None)
        })
        .await
        .unwrap_or(Ok(None))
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
            let client = hint.scoped_client(self)?;
            let outcome = PushManager::new(client.clone())
                .process_push_with_deadline(hint.envelope.clone(), end)
                .await;
            match outcome {
                PushOutcome::Committed { .. } => {
                    if !hint.eligible(self, owner, platform).await? {
                        return Ok(false);
                    }
                    client.transfer_application_fence()?;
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
        let old = platform.token(owner)?;
        if token.is_none() && old.is_none() {
            return Ok(());
        }
        let scope = Scope::capture(self, owner).await?;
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
        if let Some(old) = old.filter(|t| Some(t) != token.as_ref()) {
            match scope.client.unregister_push(hex(&old)).await {
                Ok(_) => {}
                Err(e)
                    if e.code() == syntra_core::ErrorCode::NotFound && !e.is_unknown_outcome() => {}
                Err(e) => return Err(e),
            }
            scope.check()?;
            platform.store_token(owner, None)?;
        }
        if let Some(token) = token {
            if platform.consent(owner).await? != since {
                return Err(TinkleError::SignedOut);
            }
            scope.check()?;
            let encoded = hex(&token);
            platform.store_token(owner, Some(token))?;
            scope
                .client
                .register_push(encoded, PushTokenKind::Apns, language)
                .await?;
            scope.check()?;
        }
        Ok(())
    }
}
