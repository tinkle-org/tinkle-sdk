//! Single-attempt publications never adopt, modify or settle a durable slot.
use super::*;
use p::update::Change;

pub(crate) fn owns(method: &str) -> bool {
    matches!(
        method,
        socialservice::PUBLISH_DAILY | socialservice::PUBLISH_POST
    )
}

fn invalid() -> TinkleError {
    TinkleError::Codec("invalid publication request or receipt".into())
}

/// Only the original request determines how many identities must be returned.
pub(crate) struct Direct {
    kind: Kind,
    request_id: String,
    dual: bool,
    audience: p::SocialAudience,
    post_audience: Option<p::SocialAudience>,
}

impl Direct {
    /// The dispatcher checks exact fields before decode and sends the original bytes.
    /// The canonical copy is only for its generic typed-request check.
    pub(crate) fn decode(method: &str, bytes: &[u8]) -> Result<(Self, Vec<u8>), TinkleError> {
        if bytes.len() > UNARY_REQUEST_LIMIT {
            return Err(invalid());
        }
        let (command, caption, encoded) = match method {
            socialservice::PUBLISH_DAILY => {
                let r = p::PublishDailyRequest::decode(bytes).map_err(|_| invalid())?;
                video(r.media.as_ref().ok_or_else(invalid)?).map_err(|_| invalid())?;
                if !r.also_publish_post && r.post_audience.is_some() {
                    return Err(invalid());
                }
                let encoded = r.encode_to_vec();
                (
                    Self {
                        kind: Kind::Daily,
                        request_id: r.request_id,
                        dual: r.also_publish_post,
                        audience: r.audience.ok_or_else(invalid)?,
                        post_audience: r.post_audience,
                    },
                    r.caption,
                    encoded,
                )
            }
            socialservice::PUBLISH_POST => {
                let r = p::PublishPostRequest::decode(bytes).map_err(|_| invalid())?;
                if !(1..=Kind::Post.limit()).contains(&r.media.len())
                    || r.media.iter().any(|source| video(source).is_err())
                {
                    return Err(invalid());
                }
                let encoded = r.encode_to_vec();
                (
                    Self {
                        kind: Kind::Post,
                        request_id: r.request_id,
                        dual: false,
                        audience: r.audience.ok_or_else(invalid)?,
                        post_audience: None,
                    },
                    r.caption,
                    encoded,
                )
            }
            _ => return Err(invalid()),
        };
        if !tinkle_sdk_schema::sync::session_id(&command.request_id) {
            return Err(invalid());
        }
        if let Some(c) = caption {
            if c.text.len() >= 65536
                || c.entities
                    .iter()
                    .any(|e| e.r#type == p::EntityType::CustomEmoji as i32)
            {
                return Err(invalid());
            }
            crate::services::entities(&c.text, &c.entities)?;
        }
        Ok((command, encoded))
    }

    /// Validate both policies against the authenticated principal before dispatch.
    pub(crate) fn actor(&self, owner: i64) -> Result<(), TinkleError> {
        if owner <= 0
            || !valid_policy(owner, &self.audience)
            || self
                .post_audience
                .as_ref()
                .is_some_and(|a| !valid_policy(owner, a))
        {
            return Err(invalid());
        }
        Ok(())
    }

    /// Keep withdrawals available to the dispatcher even when identity proof fails.
    pub(crate) fn validate(
        self,
        method: &str,
        raw: &[u8],
        entries: &mut Vec<p::Update>,
    ) -> Result<Vec<u8>, TinkleError> {
        if self.kind.method() != method {
            return Err(invalid());
        }
        let result = service_catalog::mutation_response::action_receipt(method, raw, entries)
            .and_then(|wire| {
                Receipt::from_wire(self.kind, self.request_id, self.dual, &wire)
                    .map_err(|_| invalid())?;
                Ok(wire)
            });
        entries.retain(|entry| match entry.change {
            Some(Change::MessageAccepted(_)) => false,
            Some(
                Change::MessageAdded(_)
                | Change::MessageEdited(_)
                | Change::PollChanged(_)
                | Change::MessageReactionsChanged(_),
            ) => result.is_ok(),
            _ => true,
        });
        result
    }
}
