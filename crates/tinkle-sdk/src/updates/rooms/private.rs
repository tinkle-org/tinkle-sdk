//! Separate authentication for the reset selector and the disposable value.
//! Only the former can outlive a reset. Neither key nor credential goes to SQLite.
use super::*;
use ring::{aead, hkdf, rand::SecureRandom};

pub(super) struct Key(aead::LessSafeKey);

impl Key {
    pub(super) async fn new(client: &Client, pass: &Pass) -> Result<Self, TinkleError> {
        let id = owner(client, pass)?;
        let deployment = client.recipient_deployment().await?;
        let secret = match &*client.trust_source.read().await {
            TrustSource::Returning { enrollment, .. } if enrollment.active_user_id == Some(id) => {
                enrollment.secret().snapshot()?
            }
            _ => return Err(invalid()),
        };
        let salt = hkdf::Salt::new(hkdf::HKDF_SHA256, b"recipient-rooms-v1");
        let prk = salt.extract(secret.as_ref());
        let incarnation = pass.incarnation.to_be_bytes();
        let info = [
            deployment.as_bytes(),
            pass.principal.as_bytes(),
            &incarnation,
        ];
        let key = prk
            .expand(&info, &aead::CHACHA20_POLY1305)
            .map_err(|_| invalid())?;
        Ok(Self(aead::LessSafeKey::new(key.into())))
    }

    fn binding(room: i64, route: i32, scope: Scope, subject: bool) -> aead::Aad<Vec<u8>> {
        let (domain, selector) = scope.key();
        let mut bytes = room.to_be_bytes().to_vec();
        bytes.extend(route.to_be_bytes());
        bytes.extend(domain.to_be_bytes());
        bytes.extend(selector);
        bytes.push(u8::from(subject));
        aead::Aad::from(bytes)
    }

    pub(super) fn seal(
        &self,
        room: i64,
        route: i32,
        scope: Scope,
        subject: bool,
        mut bytes: Vec<u8>,
    ) -> Result<Vec<u8>, TinkleError> {
        let mut nonce = [0; aead::NONCE_LEN];
        ring::rand::SystemRandom::new()
            .fill(&mut nonce)
            .map_err(|_| invalid())?;
        self.0
            .seal_in_place_append_tag(
                aead::Nonce::assume_unique_for_key(nonce),
                Self::binding(room, route, scope, subject),
                &mut bytes,
            )
            .map_err(|_| invalid())?;
        bytes.extend(nonce);
        Ok(bytes)
    }

    pub(super) fn open(
        &self,
        room: i64,
        route: i32,
        scope: Scope,
        subject: bool,
        mut bytes: Vec<u8>,
    ) -> Result<Vec<u8>, TinkleError> {
        let end = bytes
            .len()
            .checked_sub(aead::NONCE_LEN)
            .ok_or_else(invalid)?;
        let nonce = aead::Nonce::try_assume_unique_for_key(&bytes[end..]).map_err(|_| invalid())?;
        let len = self
            .0
            .open_in_place(
                nonce,
                Self::binding(room, route, scope, subject),
                &mut bytes[..end],
            )
            .map_err(|_| invalid())?
            .len();
        bytes.truncate(len);
        Ok(bytes)
    }
}
