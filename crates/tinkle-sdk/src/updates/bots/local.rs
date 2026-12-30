//! Private readback only. A committed value is neither authority nor a command receipt.
use super::*;

#[derive(PartialEq, Eq)]
pub(super) struct Stamp([u8; 40]);

impl Stamp {
    pub(super) fn capture(
        client: &Client,
        pass: &Pass,
        revision: u64,
    ) -> Result<Self, TinkleError> {
        let id = owner(client, pass)?;
        let generation = client.call_generation.as_ref().ok_or_else(invalid)?;
        let observations = generation.bot_observations.load(Ordering::SeqCst);
        let (session, demand) = client
            .session_state
            .preference_epoch(generation)
            .ok_or_else(invalid)?;
        check_current(client, id, revision)?;
        let mut bytes = [0; 40];
        bytes[..16].copy_from_slice(&session.to_be_bytes());
        bytes[16..24].copy_from_slice(&demand.to_be_bytes());
        bytes[24..32].copy_from_slice(&pass.incarnation.to_be_bytes());
        // The overlap revision fences this read, not unrelated committed selectors.
        bytes[32..].copy_from_slice(&observations.to_be_bytes());
        Ok(Self(bytes))
    }

    pub(super) fn seal(
        &self,
        keys: &Keys,
        key: Selector,
        mut value: Vec<u8>,
    ) -> Result<Vec<u8>, TinkleError> {
        value.extend_from_slice(&self.0);
        keys.seal(&[b"current".as_slice(), &key.fingerprint].concat(), value)
    }
}

/// Requested scopes preserve independently withheld fields. No variant grants rights.
#[derive(PartialEq)]
pub(in super::super) enum Observation {
    Commands(p::GetCommandsResponse),
    Launch(p::BotLaunchTarget),
    Profile(p::LocalizedBotProfile),
    Aliases(p::OwnedBot),
    Requested(p::GetBotProfileResponse),
    Consent(bool),
}

impl Observation {
    pub(super) fn decode(read: &Read, bytes: &[u8], user: i64) -> Result<Self, TinkleError> {
        match read {
            Read::Commands(_) => {
                let r = p::GetCommandsResponse::decode(bytes).map_err(|_| invalid())?;
                settings::commands(&r.commands).then_some(Self::Commands(r))
            }
            Read::Launch(_) => {
                let r = p::BotLaunchTarget::decode(bytes).map_err(|_| invalid())?;
                settings::launch(Some(&r)).then_some(Self::Launch(r))
            }
            Read::Profile(_) => {
                let r = p::LocalizedBotProfile::decode(bytes).map_err(|_| invalid())?;
                settings::profile(&r).then_some(Self::Profile(r))
            }
            Read::Aliases(bot) => {
                let r = p::OwnedBot::decode(bytes).map_err(|_| invalid())?;
                (r.bot_id == *bot && settings::owned(std::slice::from_ref(&r), user))
                    .then_some(Self::Aliases(r))
            }
            Read::Requested(_) => {
                let r = p::GetBotProfileResponse::decode(bytes).map_err(|_| invalid())?;
                (r.profile.is_none()
                    && (r.requested_group_scopes.is_some()
                        || r.requested_broadcast_scopes.is_some()))
                .then_some(Self::Requested(r))
            }
            Read::Consent(_) => match bytes {
                [0] => Some(Self::Consent(false)),
                [1] => Some(Self::Consent(true)),
                _ => None,
            },
        }
        .ok_or_else(invalid)
    }
}

/// A miss, prior session or superseded value is unknown, never a fallback.
pub(in super::super) async fn observe(
    client: &Client,
    pass: &Pass,
    read: Read,
) -> Result<Option<Observation>, TinkleError> {
    let user = owner(client, pass)?;
    let generation = client.call_generation.as_ref().ok_or_else(invalid)?;
    let (_, demand) = client
        .session_state
        .preference_epoch(generation)
        .ok_or_else(invalid)?;
    let revision = generation.bot_settings.load(Ordering::SeqCst);
    let stamp = Stamp::capture(client, pass, revision)?;
    if !read.valid() {
        return Err(invalid());
    }
    let deployment = client.recipient_deployment().await?;
    let keys = Keys::new(client, pass, &deployment).await?;
    let key = keys.selector(&read)?;
    if key.bot <= 0 || key.bot == user {
        return Err(invalid());
    }
    let pos = client.position(pass).await?;
    let sealed = client
        .cloud_db(move |db| pos.bot_observation(db, key))
        .await?;
    let value = if let Some(sealed) = sealed {
        stamp.open(&keys, key, sealed, |bytes| {
            Observation::decode(&read, bytes, user)
        })?
    } else {
        None
    };
    if client.recipient_deployment().await? != deployment
        || !client.session_state.review_current(generation, demand)
        || Stamp::capture(client, pass, revision)? != stamp
    {
        return Err(invalid());
    }
    Ok(value)
}

impl Stamp {
    pub(super) fn open<T>(
        &self,
        keys: &Keys,
        key: Selector,
        sealed: Vec<u8>,
        decode: impl FnOnce(&[u8]) -> Result<T, TinkleError>,
    ) -> Result<Option<T>, TinkleError> {
        let mut sealed = Zeroizing::new(sealed);
        let n = sealed
            .len()
            .checked_sub(aead::NONCE_LEN)
            .ok_or_else(invalid)?;
        let (data, nonce) = sealed.split_at_mut(n);
        let aad = [b"current".as_slice(), &key.fingerprint].concat();
        let plain = keys
            .data
            .open_in_place(
                aead::Nonce::try_assume_unique_for_key(nonce).map_err(|_| invalid())?,
                aead::Aad::from(aad.as_slice()),
                data,
            )
            .map_err(|_| invalid())?;
        plain
            .strip_suffix(self.0.as_slice())
            .map(decode)
            .transpose()
    }
}
