//! Only sealed scratch may survive cancellation. The credential stays in its
//! revocable owner; neither it nor a derived key is stored in the database.
use crate::authorization::SecretCell;
use ring::{
    aead, hkdf,
    rand::{SecureRandom, SystemRandom},
};
use std::sync::Arc;
use tinkle_sdk_storage::{updates::ThreadCipher, StorageError};

pub(super) struct Scratch(pub Arc<SecretCell>, pub [u8; 32]);

impl Scratch {
    fn key(&self) -> Result<aead::LessSafeKey, StorageError> {
        let secret = self
            .0
            .snapshot()
            .map_err(|_| StorageError::CacheScopeChanged)?;
        let salt = hkdf::Salt::new(hkdf::HKDF_SHA256, b"recipient-thread-scratch-v1");
        let prk = salt.extract(secret.as_ref());
        let info = [self.1.as_slice()];
        let key = prk
            .expand(&info, &aead::CHACHA20_POLY1305)
            .map_err(|_| StorageError::CacheScopeChanged)?;
        Ok(aead::LessSafeKey::new(key.into()))
    }
}

impl ThreadCipher for Scratch {
    fn seal(&self, binding: &[u8], mut bytes: Vec<u8>) -> Result<Vec<u8>, StorageError> {
        // A rolled-back write may reuse its SQL step, never its nonce.
        let mut nonce = [0; aead::NONCE_LEN];
        SystemRandom::new()
            .fill(&mut nonce)
            .map_err(|_| StorageError::CacheScopeChanged)?;
        self.key()?
            .seal_in_place_append_tag(
                aead::Nonce::assume_unique_for_key(nonce),
                aead::Aad::from(binding),
                &mut bytes,
            )
            .map_err(|_| StorageError::CacheScopeChanged)?;
        bytes.extend_from_slice(&nonce);
        Ok(bytes)
    }

    fn open(&self, binding: &[u8], mut bytes: Vec<u8>) -> Result<Vec<u8>, StorageError> {
        let end = bytes
            .len()
            .checked_sub(aead::NONCE_LEN)
            .ok_or(StorageError::CacheScopeChanged)?;
        let nonce = aead::Nonce::try_assume_unique_for_key(&bytes[end..])
            .map_err(|_| StorageError::CacheScopeChanged)?;
        let len = self
            .key()?
            .open_in_place(nonce, aead::Aad::from(binding), &mut bytes[..end])
            .map_err(|_| StorageError::CacheScopeChanged)?
            .len();
        bytes.truncate(len);
        Ok(bytes)
    }
}
