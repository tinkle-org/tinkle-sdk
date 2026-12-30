//! A mutation result is not a fresh feed, viewer, seen marker or like count.
use super::*;
use crate::publications::{valid_policy, Kind};
use tinkle_sdk_schema::methods::socialservice as s;

fn invalid() -> TinkleError {
    TinkleError::Codec("invalid social command or receipt".into())
}

pub(super) struct Edit {
    stop: Option<(Kind, i64)>,
    audience: Option<p::SocialAudience>,
}

impl Edit {
    pub(super) fn decode(method: &str, bytes: &[u8]) -> Result<(Self, Vec<u8>), TinkleError> {
        macro_rules! parse {
            ($ty:ident, $id:ident, $r:ident, $stop:expr, $policy:expr, $valid:expr) => {{
                let $r = p::$ty::decode(bytes).map_err(|_| invalid())?;
                if !tinkle_sdk_schema::sync::session_id(&$r.request_id) || $r.$id <= 0 || !($valid)
                {
                    return Err(invalid());
                }
                let encoded = $r.encode_to_vec();
                Ok((
                    Self {
                        stop: $stop,
                        audience: $policy,
                    },
                    encoded,
                ))
            }};
        }
        macro_rules! edit {
            ($ty:ident, $id:ident, $kind:expr) => {
                parse!(
                    $ty,
                    $id,
                    r,
                    Some(($kind, r.$id)),
                    r.audience,
                    (r.caption.is_some() || r.audience.is_some())
                        && r.caption.as_ref().is_none_or(|c| {
                            c.text.len() < 65536
                                && c.entities
                                    .iter()
                                    .all(|e| e.r#type != p::EntityType::CustomEmoji as i32)
                                && crate::services::entities(&c.text, &c.entities).is_ok()
                        })
                )
            };
        }
        match method {
            s::EDIT_DAILY => edit!(EditDailyRequest, daily_id, Kind::Daily),
            s::EDIT_POST => edit!(EditPostRequest, post_id, Kind::Post),
            s::DELETE_DAILY => parse!(
                DeleteDailyRequest,
                daily_id,
                r,
                Some((Kind::Daily, r.daily_id)),
                None,
                true
            ),
            s::DELETE_POST => parse!(
                DeletePostRequest,
                post_id,
                r,
                Some((Kind::Post, r.post_id)),
                None,
                true
            ),
            s::MARK_DAILY_SEEN => parse!(MarkDailySeenRequest, daily_id, r, None, None, true),
            s::SET_POST_LIKE => parse!(
                SetPostLikeRequest,
                post_id,
                r,
                None,
                None,
                r.liked.is_some()
            ),
            s::SAVE_DAILY_AS_POST => parse!(
                SaveDailyAsPostRequest,
                daily_id,
                r,
                None,
                r.post_audience,
                true
            ),
            _ => Err(invalid()),
        }
    }

    pub(super) async fn admit(&self, caller: &Client) -> Result<(), TinkleError> {
        let owner = caller.check_owner_read(None)?;
        if self
            .audience
            .as_ref()
            .is_some_and(|a| !valid_policy(owner, a))
        {
            return Err(invalid());
        }
        if let Some((kind, id)) = self.stop {
            caller.stop_publication_viewer(kind, id).await;
        }
        Ok(())
    }

    pub(super) fn validate(
        &self,
        method: &str,
        raw: &[u8],
        entries: &mut Vec<p::Update>,
    ) -> Result<Checked, TinkleError> {
        let receipt = mutation_response::action_receipt(method, raw, entries).and_then(|wire| {
            if method == s::SAVE_DAILY_AS_POST {
                let result = p::SaveDailyAsPostResponse::decode(&*wire).map_err(|_| invalid())?;
                if result.post_id <= 0 {
                    return Err(invalid());
                }
            } else if !wire.is_empty() {
                return Err(invalid());
            }
            Ok(wire)
        });
        rooms::repair_body_hints(entries, receipt.is_ok());
        Ok(Checked {
            bytes: receipt?,
            positives: vec![],
            bodies: vec![],
        })
    }
}
