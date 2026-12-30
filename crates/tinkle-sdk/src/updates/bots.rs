//! Human Returning reads only. A bot selector is never proof of ownership.
use super::*;
use crate::sending::direct::bots::{self as settings, language, scope};
use crate::service_catalog::mutation_response::exact_fields;
use p::update::Change;
use ring::{aead, hkdf, hmac, rand::SecureRandom};
use std::collections::BTreeMap;
use tinkle_sdk_schema::methods::botsservice as rpc;
use tinkle_sdk_storage::updates::bots::Selector;

#[cfg(test)]
#[path = "bots_tests.rs"]
mod tests;

#[path = "bots/local.rs"]
#[cfg_attr(
    not(test),
    allow(
        dead_code,
        reason = "private host observation, not an activated SDK read"
    )
)]
pub(super) mod local;
use local::Stamp;
#[path = "bots/display.rs"]
mod display;
#[cfg(test)]
#[path = "bots/display_tests.rs"]
mod display_tests;
pub(in crate::client::cloud) use display::BotSweep;

#[derive(Clone, PartialEq, Eq)]
pub(super) enum Read {
    Commands(p::GetCommandsRequest),
    Launch(p::GetLaunchTargetRequest),
    Profile(p::GetBotProfileRequest),
    Aliases(i64),
    Requested(i64),
    Consent(i64),
}

impl Read {
    fn valid(&self) -> bool {
        match self {
            Self::Commands(r) => scope(r.scope) && language(&r.language_tag),
            Self::Launch(r) => r.user_id >= 0,
            Self::Profile(r) => language(&r.language_tag),
            _ => true,
        }
    }

    fn parts(&self) -> (i64, u8, Vec<u8>) {
        match self {
            Self::Commands(r) => (r.bot_id, 1, r.encode_to_vec()),
            Self::Launch(r) => (r.bot_id, 2, r.encode_to_vec()),
            Self::Profile(r) => (r.bot_id, 3, r.encode_to_vec()),
            Self::Aliases(id) => (*id, 4, vec![]),
            Self::Requested(id) => (*id, 5, vec![]),
            Self::Consent(id) => (*id, 6, vec![]),
        }
    }
}

#[derive(Default)]
pub(super) struct Requests(Vec<Read>);

impl Requests {
    pub(super) fn read_fence(&self, generation: &crate::liveness::LiveGeneration) -> Option<u64> {
        (!self.0.is_empty()).then(|| generation.bot_settings.load(Ordering::SeqCst))
    }

    fn push(&mut self, read: Read) {
        if !self.0.contains(&read) {
            self.0.push(read);
        }
    }

    pub(super) fn add(&mut self, hint: &Change, principal: &str) -> Result<(), TinkleError> {
        let valid_bot = |id: i64| id > 0 && principal != format!("user:{id}");
        match hint {
            Change::BotCommandsChanged(x)
                if valid_bot(x.bot_id) && scope(x.scope) && language(&x.language_tag) =>
            {
                self.push(Read::Commands(p::GetCommandsRequest {
                    bot_id: x.bot_id,
                    scope: x.scope,
                    language_tag: x.language_tag.clone(),
                }));
            }
            Change::BotLaunchTargetChanged(x) if valid_bot(x.bot_id) && x.user_id >= 0 => {
                self.push(Read::Launch(p::GetLaunchTargetRequest {
                    bot_id: x.bot_id,
                    user_id: x.user_id,
                }));
            }
            Change::BotChanged(x) if valid_bot(x.bot_id) => match &x.language_tag {
                None => self.push(Read::Aliases(x.bot_id)),
                Some(tag) if language(tag) => self.push(Read::Profile(p::GetBotProfileRequest {
                    bot_id: x.bot_id,
                    language_tag: tag.clone(),
                })),
                _ => return Err(invalid()),
            },
            Change::BotPermissionsChanged(x) if valid_bot(x.bot_id) => {
                // The hint does not distinguish a human's own consent from
                // requested defaults. An owner can be that recipient too.
                self.push(Read::Requested(x.bot_id));
                self.push(Read::Consent(x.bot_id));
            }
            _ => return Err(invalid()),
        }
        Ok(())
    }
}

fn owner(client: &Client, pass: &Pass) -> Result<i64, TinkleError> {
    let id = client.check_owner_read(None)?;
    let generation = client.call_generation.as_ref().ok_or_else(invalid)?;
    let source = client.trust_source.try_read().map_err(|_| invalid())?;
    let TrustSource::Returning { trust, .. } = &*source else {
        return Err(invalid());
    };
    if trust.outbox_namespace() != client.cloud_namespace
        || pass.principal != format!("user:{id}")
        || generation
            .account_incarnation
            .get()
            .is_some_and(|&v| v != pass.incarnation)
    {
        return Err(invalid());
    }
    Ok(id)
}

// Bind low-entropy private selectors to the installation without storing them
// or the enrollment secret. Values are typed, re-encoded and sealed separately.
struct Keys {
    index: hmac::Key,
    data: aead::LessSafeKey,
}

impl Keys {
    async fn new(client: &Client, pass: &Pass, deployment: &str) -> Result<Self, TinkleError> {
        let id = owner(client, pass)?;
        let secret = match &*client.trust_source.read().await {
            TrustSource::Returning { enrollment, .. } if enrollment.active_user_id == Some(id) => {
                enrollment.secret().snapshot()?
            }
            _ => return Err(invalid()),
        };
        let salt = hkdf::Salt::new(hkdf::HKDF_SHA256, b"recipient-bots-v1");
        let prk = salt.extract(secret.as_ref());
        let context = [deployment.as_bytes(), pass.principal.as_bytes()];
        let index = prk
            .expand(&[b"selector", context[0], context[1]], hmac::HMAC_SHA256)
            .map_err(|_| invalid())?
            .into();
        let data = prk
            .expand(
                &[b"snapshot", context[0], context[1]],
                &aead::CHACHA20_POLY1305,
            )
            .map_err(|_| invalid())?
            .into();
        Ok(Self {
            index,
            data: aead::LessSafeKey::new(data),
        })
    }

    fn selector(&self, read: &Read) -> Result<Selector, TinkleError> {
        let (bot, lane, bytes) = read.parts();
        let mut mac = hmac::Context::with_key(&self.index);
        mac.update(&[lane]);
        mac.update(&bot.to_be_bytes());
        mac.update(&bytes);
        Ok(Selector {
            bot,
            recipient: matches!(read, Read::Consent(_)),
            fingerprint: mac.sign().as_ref().try_into().map_err(|_| invalid())?,
        })
    }

    fn seal(&self, aad: &[u8], mut value: Vec<u8>) -> Result<Vec<u8>, TinkleError> {
        let mut nonce = [0; aead::NONCE_LEN];
        ring::rand::SystemRandom::new()
            .fill(&mut nonce)
            .map_err(|_| invalid())?;
        self.data
            .seal_in_place_append_tag(
                aead::Nonce::assume_unique_for_key(nonce),
                aead::Aad::from(aad),
                &mut value,
            )
            .map_err(|_| invalid())?;
        value.extend_from_slice(&nonce);
        Ok(value)
    }

    // Distinct AAD prevents substituting a snapshot for a request. Pad every
    // selector equally, including default and per-user launch targets.
    fn recovery(&self, key: Selector, read: &Read) -> Result<Vec<u8>, TinkleError> {
        let (_, lane, bytes) = read.parts();
        if bytes.len() > 126 {
            return Err(invalid());
        }
        let mut padded = vec![lane, bytes.len() as u8];
        padded.extend_from_slice(&bytes);
        padded.resize(128, 0);
        self.seal(&[b"request".as_slice(), &key.fingerprint].concat(), padded)
    }

    fn recover(&self, key: Selector, sealed: Vec<u8>, user: i64) -> Result<Read, TinkleError> {
        if sealed.len() != 156 || key.bot <= 0 || key.bot == user {
            return Err(invalid());
        }
        let mut sealed = Zeroizing::new(sealed);
        let (data, nonce) = sealed.split_at_mut(156 - aead::NONCE_LEN);
        let aad = [b"request".as_slice(), &key.fingerprint].concat();
        let plain = self
            .data
            .open_in_place(
                aead::Nonce::try_assume_unique_for_key(nonce).map_err(|_| invalid())?,
                aead::Aad::from(aad.as_slice()),
                data,
            )
            .map_err(|_| invalid())?;
        let bytes = plain[2..]
            .get(..usize::from(plain[1]))
            .ok_or_else(invalid)?;
        let read = match plain[0] {
            1 => Read::Commands(p::GetCommandsRequest::decode(bytes).map_err(|_| invalid())?),
            2 => Read::Launch(p::GetLaunchTargetRequest::decode(bytes).map_err(|_| invalid())?),
            3 => Read::Profile(p::GetBotProfileRequest::decode(bytes).map_err(|_| invalid())?),
            4 => Read::Aliases(key.bot),
            5 => Read::Requested(key.bot),
            6 => Read::Consent(key.bot),
            _ => return Err(invalid()),
        };
        if !read.valid() || self.selector(&read)? != key || read.parts().2 != bytes {
            return Err(invalid());
        }
        Ok(read)
    }
}

/// Reauthorize retained selectors, not the entire owner list or guessed defaults.
pub(super) async fn rebuild(
    client: &Client,
    pass: &Pass,
    mut pos: Position,
) -> Result<Position, TinkleError> {
    let deployment = client.recipient_deployment().await?;
    let original = pass.clone();
    let (pos, retained, deployment) = client
        .cloud_db(move |db| {
            let retained = pos.bot_rebuild_keys(db, &original, &deployment)?;
            Ok((pos, retained, deployment))
        })
        .await?;
    if retained.is_empty() {
        return Ok(pos);
    }
    let user = owner(client, pass)?;
    let keys = Keys::new(client, pass, &deployment).await?;
    let reads = retained
        .into_iter()
        .map(|(key, sealed)| keys.recover(key, sealed, user))
        .collect::<Result<_, _>>()?;
    Requests(reads).reconcile(client, pass, pos).await
}

// Do not expose the old row while SQLite withdrawal waits for its lock. If
// cancelled or unsuccessful, no exact retirement proof exists for this session.
pub(super) struct Withdrawal<'a> {
    generation: &'a crate::liveness::LiveGeneration,
    requests: Requests,
    invalidate: bool,
    exact: bool,
}

impl Drop for Withdrawal<'_> {
    fn drop(&mut self) {
        if !self.exact {
            self.generation
                .bot_observations
                .fetch_add(1, Ordering::SeqCst);
        }
        self.generation.bot_writers.fetch_sub(1, Ordering::SeqCst);
    }
}

impl<'a> Withdrawal<'a> {
    /// Fence a decoded poll batch before signaling display demand or awaiting other domains.
    pub(super) fn begin(
        generation: &'a crate::liveness::LiveGeneration,
        pass: &Pass,
        entries: &[p::Update],
    ) -> Option<Self> {
        let mut requests = Requests::default();
        let mut invalidate = false;
        for change in entries.iter().filter_map(|u| u.change.as_ref()) {
            // Page::project rejects malformed siblings after valid withdrawals.
            match change {
                Change::BotCommandsChanged(_)
                | Change::BotLaunchTargetChanged(_)
                | Change::BotChanged(_)
                | Change::BotPermissionsChanged(_) => {
                    invalidate |= requests.add(change, &pass.principal).is_err();
                }
                // Never infer that a blocked peer is a bot or dispatch a lookup.
                Change::PeerBlockChanged(_) | Change::ReconciliationRequired(_) => {
                    invalidate = true
                }
                _ => {}
            }
        }
        if !invalidate && requests.0.is_empty() {
            return None;
        }
        generation.bot_writers.fetch_add(1, Ordering::SeqCst);
        let withdrawal = Self {
            generation,
            requests,
            invalidate,
            exact: false,
        };
        generation.bot_settings.fetch_add(1, Ordering::SeqCst);
        generation.bot_demand.hints(entries);
        Some(withdrawal)
    }

    pub(super) async fn apply(
        mut self,
        client: &Client,
        pass: &Pass,
        pos: Position,
    ) -> Result<Position, TinkleError> {
        if self.requests.0.is_empty() {
            return Ok(pos);
        }
        let id = owner(client, pass)?;
        let deployment = client.recipient_deployment().await?;
        let keys = Keys::new(client, pass, &deployment).await?;
        let selectors = self
            .requests
            .0
            .iter()
            .map(|r| keys.selector(r))
            .collect::<Result<_, _>>()?;
        let caller = client.background_clone();
        let pos = client
            .cloud_db(move |db| {
                pos.withdraw_bots(db, selectors, || caller.check_owner_read(Some(id)).is_ok())
            })
            .await?;
        self.exact = !self.invalidate;
        Ok(pos)
    }
}

struct Reader<'a> {
    client: &'a Client,
    owner: i64,
    revision: u64,
    remaining: usize,
}

fn check_current(client: &Client, owner: i64, revision: u64) -> Result<(), TinkleError> {
    client.check_owner_read(Some(owner))?;
    let generation = client.call_generation.as_ref().ok_or_else(invalid)?;
    settings::current(generation, revision)
        .then_some(())
        .ok_or_else(invalid)
}

impl Reader<'_> {
    async fn read<R: Message + Default>(
        &mut self,
        method: &'static str,
        request: &impl Message,
    ) -> Result<Option<R>, TinkleError> {
        // A commit fence alone is too late to stop a superseded owner list
        // from dispatching the next private selector.
        check_current(self.client, self.owner, self.revision)?;
        let result = self
            .client
            .update_rpc(method, request)
            .await
            .map(Zeroizing::new);
        check_current(self.client, self.owner, self.revision)?;
        let wire = match result {
            Ok(wire) => wire,
            Err(
                e @ TinkleError::Syntra(syntra_core::SyntraError::Rpc {
                    code: crate::ErrorCode::NotFound,
                    ..
                }),
            ) if method != rpc::LIST_OWNED_BOTS && !e.is_unknown_outcome() => return Ok(None),
            Err(_) => return Err(invalid()),
        };
        self.remaining = self.remaining.checked_sub(wire.len()).ok_or_else(invalid)?;
        if wire.len() > 128 * 1024 {
            return Err(invalid());
        }
        if matches!(method, rpc::LIST_OWNED_BOTS | rpc::GET_COMMANDS) {
            let mut rest = wire.as_slice();
            let limit = if method == rpc::GET_COMMANDS {
                100
            } else {
                256
            };
            for _ in 0..limit {
                if rest.is_empty() {
                    break;
                }
                let (tag, row) = field(&mut rest)?;
                if tag != 1 || row.len() > 8192 {
                    return Err(invalid());
                }
            }
            if !rest.is_empty() {
                return Err(invalid());
            }
        }
        let output = tinkle_sdk_schema::methods::RPC_INVENTORY
            .iter()
            .find(|r| r.path == method)
            .ok_or_else(invalid)?
            .output_type;
        exact_fields(output, &wire).map_err(|_| invalid())?;
        R::decode(wire.as_slice()).map(Some).map_err(|_| invalid())
    }

    async fn owned(&mut self) -> Result<BTreeMap<i64, p::OwnedBot>, TinkleError> {
        let list: p::ListOwnedBotsResponse = self
            .read(rpc::LIST_OWNED_BOTS, &p::ListOwnedBotsRequest {})
            .await?
            .ok_or_else(invalid)?;
        if !settings::owned(&list.bots, self.owner) {
            return Err(invalid());
        }
        Ok(list.bots.into_iter().map(|b| (b.bot_id, b)).collect())
    }

    async fn commands(
        &mut self,
        req: &p::GetCommandsRequest,
    ) -> Result<Option<Vec<u8>>, TinkleError> {
        let Some(r) = self
            .read::<p::GetCommandsResponse>(rpc::GET_COMMANDS, req)
            .await?
        else {
            return Ok(None);
        };
        if !settings::commands(&r.commands) {
            return Err(invalid());
        }
        Ok(Some(r.encode_to_vec()))
    }

    async fn launch(
        &mut self,
        req: &p::GetLaunchTargetRequest,
    ) -> Result<Option<Vec<u8>>, TinkleError> {
        let Some(target) = self
            .read::<p::GetLaunchTargetResponse>(rpc::GET_LAUNCH_TARGET, req)
            .await?
            .and_then(|r| r.launch_target)
        else {
            return Ok(None);
        };
        if !settings::launch(Some(&target)) {
            return Err(invalid());
        }
        Ok(Some(target.encode_to_vec()))
    }

    async fn profile(
        &mut self,
        req: &p::GetBotProfileRequest,
    ) -> Result<Option<p::GetBotProfileResponse>, TinkleError> {
        let reply: Option<p::GetBotProfileResponse> = self.read(rpc::GET_BOT_PROFILE, req).await?;
        if !reply
            .as_ref()
            .and_then(|r| r.profile.as_ref())
            .is_none_or(settings::profile)
        {
            return Err(invalid());
        }
        Ok(reply)
    }
}

impl Requests {
    pub(super) async fn reconcile(
        mut self,
        client: &Client,
        pass: &Pass,
        pos: Position,
    ) -> Result<Position, TinkleError> {
        if self.0.is_empty() {
            return Ok(pos);
        }
        let user = owner(client, pass)?;
        let revision = self
            .read_fence(client.call_generation.as_ref().ok_or_else(invalid)?)
            .ok_or_else(invalid)?;
        let stamp = Stamp::capture(client, pass, revision)?;
        let deployment = client.recipient_deployment().await?;
        let keys = Keys::new(client, pass, &deployment).await?;
        let original = pass.clone();
        let mut reader = Reader {
            client,
            owner: user,
            revision,
            remaining: 2 * 1024 * 1024,
        };
        if pos.pending() != Pending::Build && self.0.len() > 2 * LIMIT as usize {
            return Err(invalid());
        }
        let owned = reader.owned().await?;
        let ids = owned.keys().copied().collect();
        let caller = client.background_clone();
        let mut pos = client
            .cloud_db(move |db| {
                if pos.pending() != Pending::Build {
                    pos.check_sender_scope(db, &original, &deployment)?;
                }
                pos.bind_owned_bots(db, ids, || check_current(&caller, user, revision).is_ok())
            })
            .await?;

        // Requested defaults are independent of language. Share a profile
        // read with tag 50, but never store defaults in a localized row.
        let mut defaults = BTreeMap::<i64, p::GetBotProfileResponse>::new();
        let mut dispatched = false;
        self.0.sort_by_key(|r| !matches!(r, Read::Profile(_)));
        for read in self.0 {
            let key = keys.selector(&read)?;
            if !key.recipient && !owned.contains_key(&key.bot) {
                continue;
            }
            let local = matches!(read, Read::Aliases(_))
                || matches!(read, Read::Requested(id) if defaults.contains_key(&id));
            if !local && dispatched {
                pos = client
                    .cloud_db(move |db| {
                        pos.check_bot_read(db)?;
                        Ok(pos)
                    })
                    .await?;
            }
            dispatched |= !local;
            let recovery = keys.recovery(key, &read)?;
            let value = match read {
                Read::Commands(req) => reader.commands(&req).await?,
                Read::Launch(req) => reader.launch(&req).await?,
                Read::Aliases(id) => Some(owned.get(&id).ok_or_else(invalid)?.encode_to_vec()),
                Read::Consent(bot_id) => {
                    let r: Option<p::CanMessageMeResponse> = reader
                        .read(rpc::CAN_MESSAGE_ME, &p::CanMessageMeRequest { bot_id })
                        .await?;
                    // Proto3 omits false. Fixed width keeps the grant out of the row length.
                    r.map(|r| vec![u8::from(r.can_send)])
                }
                Read::Profile(req) => {
                    match reader.profile(&req).await? {
                        Some(mut reply) => {
                            let profile = reply.profile.take();
                            let previous = defaults.entry(key.bot).or_default();
                            for (known, next) in [
                                (
                                    &mut previous.requested_group_scopes,
                                    reply.requested_group_scopes,
                                ),
                                (
                                    &mut previous.requested_broadcast_scopes,
                                    reply.requested_broadcast_scopes,
                                ),
                            ] {
                                if let Some(next) = next {
                                    if known.as_ref().is_some_and(|old| old != &next) {
                                        return Err(invalid());
                                    }
                                    *known = Some(next);
                                }
                            }
                            profile.map(|p| p.encode_to_vec())
                        }
                        None => {
                            // A missing translation says nothing about requested scopes.
                            if req.language_tag.is_empty() {
                                defaults.entry(key.bot).or_default();
                            }
                            None
                        }
                    }
                }
                Read::Requested(bot_id) => {
                    let mut reply = match defaults.remove(&bot_id) {
                        Some(reply) => reply,
                        None => {
                            let req = p::GetBotProfileRequest {
                                bot_id,
                                language_tag: String::new(),
                            };
                            reader.profile(&req).await?.unwrap_or_default()
                        }
                    };
                    reply.profile = None;
                    (reply.requested_group_scopes.is_some()
                        || reply.requested_broadcast_scopes.is_some())
                    .then(|| reply.encode_to_vec())
                }
            };
            let row = value
                .map(|value| {
                    stamp
                        .seal(&keys, key, value)
                        .map(|sealed| (sealed, recovery))
                })
                .transpose()?;
            pos.stage_bot(key, row).map_err(|_| invalid())?;
        }
        if Stamp::capture(client, pass, revision)? != stamp {
            return Err(invalid());
        }
        Ok(pos)
    }
}
