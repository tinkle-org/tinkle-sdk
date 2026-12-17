use super::*;
use std::{
    sync::Mutex,
    time::{Duration, SystemTime, UNIX_EPOCH},
};

/// The shared flight set stores only a local nonce. Replacing the slot before
/// requesting another code fences even a late response to an earlier request.
struct Slot {
    scope: Scope,
    key: String,
}

impl Slot {
    fn replace(scope: Scope) -> Result<Self, TinkleError> {
        let prefix = format!("{}/", rpc::SEND_CHANGE_PHONE_CODE);
        let key = format!("{prefix}{:032x}", rand::random::<u128>());
        {
            let mut active = scope
                .caller
                .outgoing_active
                .lock()
                .unwrap_or_else(|e| e.into_inner());
            scope.check(rpc::SEND_CHANGE_PHONE_CODE)?;
            if active.contains(rpc::CHANGE_PHONE_NUMBER) {
                return Err(stale());
            }
            active.retain(|k| !k.starts_with(&prefix));
            active.insert(key.clone());
        }
        Ok(Self { scope, key })
    }

    fn current(&self) -> bool {
        self.scope
            .caller
            .outgoing_active
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .contains(&self.key)
    }
}

impl Drop for Slot {
    fn drop(&mut self) {
        self.scope
            .caller
            .outgoing_active
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .remove(&self.key);
    }
}

/// Opaque, single-use, and bound to the originating connection and phone.
pub struct PhoneChangeChallenge {
    slot: Slot,
    phone: Zeroizing<String>,
    verification: Mutex<Option<Zeroizing<String>>>,
    expires: Option<SystemTime>,
}

impl Account<'_> {
    pub async fn begin_phone_change(
        &self,
        owner: i64,
        phone_number: String,
        lang_code: String,
    ) -> Result<PhoneChangeChallenge, TinkleError> {
        let phone = Zeroizing::new(phone_number);
        let digits = phone.strip_prefix('+').ok_or_else(invalid)?;
        if !(7..=15).contains(&digits.len())
            || digits.starts_with('0')
            || !digits.bytes().all(|b| b.is_ascii_digit())
            || lang_code.is_empty()
            || lang_code.len() > 32
            || !lang_code
                .split(['-', '_'])
                .all(|part| !part.is_empty() && part.bytes().all(|b| b.is_ascii_alphanumeric()))
        {
            return Err(invalid());
        }
        let slot = Slot::replace(Scope::capture(
            self.client,
            owner,
            rpc::SEND_CHANGE_PHONE_CODE,
        )?)?;
        slot.scope.revalidate(rpc::SEND_CHANGE_PHONE_CODE).await?;
        let request = p::SendChangePhoneCodeRequest {
            phone_number: phone.to_string(),
            lang_code,
        };
        // A newer intent may supersede this one while waiting for initialization.
        let bytes = {
            let mut call = std::pin::pin!(slot.scope.query(rpc::SEND_CHANGE_PHONE_CODE, &request));
            poll_fn(|cx| {
                if !slot.current() {
                    return std::task::Poll::Ready(Err(stale()));
                }
                call.as_mut().poll(cx)
            })
            .await
        };
        if !slot.current() {
            return Err(stale());
        }
        let mut reply: p::SendChangePhoneCodeResponse =
            decode_query(&bytes?, rpc::SEND_CHANGE_PHONE_CODE)?;
        #[allow(deprecated)]
        let alias = Zeroizing::new(std::mem::take(&mut reply.request_id));
        let verification = Zeroizing::new(reply.verification_id);
        if verification.trim().is_empty()
            || verification.len() > 256
            || verification.chars().any(char::is_control)
            || !alias.is_empty() && *alias != *verification
        {
            return Err(invalid());
        }
        let expires = reply
            .expires_at
            .map(|ts| {
                if !valid_time(&ts) {
                    return Err(invalid());
                }
                UNIX_EPOCH
                    .checked_add(Duration::new(ts.seconds as u64, ts.nanos as u32))
                    .ok_or_else(invalid)
            })
            .transpose()?;
        slot.scope.check(rpc::SEND_CHANGE_PHONE_CODE)?;
        if !slot.current() || expires.is_some_and(|t| t <= SystemTime::now()) {
            return Err(stale());
        }
        Ok(PhoneChangeChallenge {
            slot,
            phone,
            verification: Mutex::new(Some(verification)),
            expires,
        })
    }
}

struct Submission(p::ChangePhoneNumberRequest);
impl Drop for Submission {
    fn drop(&mut self) {
        self.0.code.zeroize();
        self.0.verification_id.zeroize();
        self.0.phone_number.zeroize();
    }
}

impl PhoneChangeChallenge {
    /// A dispatched code is consumed even on denial, cancellation or a lost reply.
    pub async fn submit_code(&self, code: String) -> Result<IdentityOutcome, TinkleError> {
        let mut code = Zeroizing::new(code);
        if code.is_empty() || code.len() > 32 || !code.bytes().all(|b| b.is_ascii_digit()) {
            return Err(invalid());
        }
        let scope = &self.slot.scope;
        scope.revalidate(rpc::CHANGE_PHONE_NUMBER).await?;
        let mut verification = self
            .verification
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .take()
            .ok_or_else(stale)?;
        {
            let mut active = scope
                .caller
                .outgoing_active
                .lock()
                .unwrap_or_else(|e| e.into_inner());
            if self.expires.is_some_and(|t| t <= SystemTime::now())
                || !active.remove(&self.slot.key)
            {
                return Err(stale());
            }
            active.insert(rpc::CHANGE_PHONE_NUMBER.into());
        }
        let _writer = PhoneWriter(&scope.caller);
        let request = Submission(p::ChangePhoneNumberRequest {
            phone_number: self.phone.to_string(),
            code: std::mem::take(&mut *code),
            verification_id: std::mem::take(&mut *verification),
        });
        // Borrow the protected request so its fields are wiped on future drop too.
        let call = crate::service_catalog::invoke(
            &scope.caller,
            rpc::CHANGE_PHONE_NUMBER,
            &request.0,
            true,
            |r: &p::ChangePhoneNumberResponse| &r.updates,
        );
        scope
            .mutate(rpc::CHANGE_PHONE_NUMBER, call, |reply| {
                Some(reply.phone_number == *self.phone)
            })
            .await
            .map(IdentityOutcome::from_match)
    }
}

struct PhoneWriter<'a>(&'a Client);
impl Drop for PhoneWriter<'_> {
    fn drop(&mut self) {
        self.0
            .outgoing_active
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .remove(rpc::CHANGE_PHONE_NUMBER);
    }
}
