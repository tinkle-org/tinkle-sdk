//! Typed service facades.
//!
//! Method bindings are maintained from BSR `tinkle-org/schema` descriptors
//! (`tinkle_sdk_schema::methods::ALL_METHODS`). The generic
//! [`call_typed`] serializes the request protobuf, constructs the
//! Syntra `RpcRequest`, allocates a nonzero `request_id`, sends through
//! the active connection, awaits the matching `RpcResult`, decodes the
//! typed response, and returns typed errors.
//!
//! Journal paging (`list_message_changes`) and body fetches (`get_messages`)
//! live on `Messages`.

use prost::Message;

use crate::client::Client;
use crate::directory::{carriers, UserIngress};
use crate::errors::TinkleError;
use tinkle_sdk_schema::proto as p;

/// Reject malformed application input before allocating a transport request.
fn require(valid: bool, reason: &'static str) -> Result<(), TinkleError> {
    if valid {
        Ok(())
    } else {
        Err(TinkleError::Codec(reason.into()))
    }
}

/// Validate a present conversation; an absent/empty target never selects global scope.
pub(crate) fn validate_target(target: Option<&p::Target>) -> Result<(), TinkleError> {
    require(
        matches!(
            target.and_then(|t| t.kind.as_ref()),
            Some(p::target::Kind::UserId(1..)) | Some(p::target::Kind::ChatId(1..))
        ),
        "positive target required",
    )
}

/// Keep batch work finite and reject nonpositive identifiers without changing caller order.
fn ids(values: &[i64], max: usize, empty: bool) -> Result<(), TinkleError> {
    require(
        (empty || !values.is_empty()) && values.len() <= max && values.iter().all(|id| *id > 0),
        "invalid identifier batch",
    )
}

/// Exact-set APIs reject duplicate identifiers instead of normalizing caller order/content.
pub(crate) fn distinct_ids(values: &[i64], max: usize, empty: bool) -> Result<(), TinkleError> {
    ids(values, max, empty)?;
    require(
        values
            .iter()
            .collect::<std::collections::HashSet<_>>()
            .len()
            == values.len(),
        "duplicate identifiers",
    )
}

/// A present file context must name one concrete, positive application reference.
fn file_context(context: Option<&p::FileAccessContext>) -> Result<(), TinkleError> {
    let Some(context) = context else {
        return Ok(());
    };
    match context.reference.as_ref() {
        Some(p::file_access_context::Reference::Message(m)) => {
            validate_target(m.target.as_ref())?;
            require(m.message_id > 0, "invalid message file reference")
        }
        Some(p::file_access_context::Reference::ProfilePhoto(v)) => require(
            v.user_id > 0 && v.photo_id > 0,
            "invalid profile file reference",
        ),
        Some(p::file_access_context::Reference::StickerAsset(v)) => require(
            v.asset_id > 0 && v.asset_version > 0,
            "invalid asset file reference",
        ),
        Some(p::file_access_context::Reference::ChatPhoto(v)) => require(
            v.chat_id > 0 && v.photo_id > 0,
            "invalid chat photo reference",
        ),
        Some(p::file_access_context::Reference::DailyId(id)) => {
            require(*id > 0, "invalid daily file reference")
        }
        Some(p::file_access_context::Reference::PostId(id)) => {
            require(*id > 0, "invalid post file reference")
        }
        None => Err(TinkleError::Codec("empty file access context".into())),
    }
}

/// Shared page size and optional ID bounds. Zero is accepted only for documented defaults.
fn page(limit: i32, max: i32, default: bool) -> Result<(), TinkleError> {
    require(
        (if default { 0 } else { 1 }..=max).contains(&limit),
        "invalid page size",
    )
}

/// Validate UTF-16 entity ranges without splitting a surrogate pair.
pub(crate) fn entities(text: &str, spans: &[p::Entity]) -> Result<(), TinkleError> {
    require(
        text.len() <= 65536 && spans.len() <= 100,
        "text/entity budget exceeded",
    )?;
    let mut boundaries = std::collections::HashSet::from([0usize]);
    let mut n = 0;
    for c in text.chars() {
        n += c.len_utf16();
        boundaries.insert(n);
    }
    for e in spans {
        let start = usize::try_from(e.offset)
            .map_err(|_| TinkleError::Codec("invalid entity offset".into()))?;
        let len = usize::try_from(e.length)
            .map_err(|_| TinkleError::Codec("invalid entity length".into()))?;
        require(
            len > 0
                && start
                    .checked_add(len)
                    .is_some_and(|end| boundaries.contains(&end))
                && boundaries.contains(&start)
                && (1..=18).contains(&e.r#type),
            "invalid text entity",
        )?;
        if e.r#type == 16 {
            require(
                e.custom_emoji_id > 0
                    && e.asset_version.is_some_and(|v| v > 0)
                    && e.fallback_text
                        .as_ref()
                        .is_some_and(|v| !v.is_empty() && v.len() <= 64),
                "custom emoji requires exact asset version and fallback",
            )?;
        } else {
            require(
                e.custom_emoji_id == 0 && e.asset_version.is_none() && e.fallback_text.is_none(),
                "non-custom entity carries custom emoji metadata",
            )?;
        }
    }
    Ok(())
}

#[cfg(test)]
mod entity_tests {
    use super::*;

    /// Chat photo reads require both exact positive identifiers, never an owner fallback.
    #[test]
    fn chat_photo_context_requires_positive_identity() {
        for (chat_id, photo_id) in [(7, 3), (0, 3), (-1, 3), (7, 0), (7, -1)] {
            let context = p::FileAccessContext {
                reference: Some(p::file_access_context::Reference::ChatPhoto(
                    p::ChatPhotoReference { chat_id, photo_id },
                )),
            };
            assert_eq!(
                file_context(Some(&context)).is_ok(),
                chat_id > 0 && photo_id > 0
            );
        }
    }

    /// Shared Entity ranges use UTF-16 boundaries, and custom emoji retain exact versions.
    #[test]
    fn shared_entity_utf16_ranges_and_version_contract() {
        let valid = p::Entity {
            r#type: p::EntityType::CustomEmoji as i32,
            offset: 1,
            length: 2,
            custom_emoji_id: 9,
            asset_version: Some(u64::MAX),
            fallback_text: Some("🙂".into()),
            ..Default::default()
        };
        assert!(entities("a🙂b", std::slice::from_ref(&valid)).is_ok());
        for invalid in [
            p::Entity {
                offset: 2,
                ..valid.clone()
            },
            p::Entity {
                length: 1,
                ..valid.clone()
            },
            p::Entity {
                asset_version: Some(0),
                ..valid.clone()
            },
            p::Entity {
                asset_version: None,
                ..valid.clone()
            },
            p::Entity {
                custom_emoji_id: 0,
                ..valid.clone()
            },
            p::Entity {
                r#type: 1,
                ..valid.clone()
            },
        ] {
            assert!(entities("a🙂b", &[invalid]).is_err());
        }
        assert!(entities(
            "a🙂b",
            &[p::Entity {
                r#type: 1,
                offset: 1,
                length: 2,
                ..Default::default()
            }]
        )
        .is_ok());
    }
}

/// Reply roots are explicit, positive and conversation-local; server checks visibility.
fn reply(value: Option<&p::ReplyInput>) -> Result<(), TinkleError> {
    if let Some(r) = value {
        if let Some(daily) = r.daily_id {
            return require(
                daily > 0
                    && r.reply_to_message_id == 0
                    && r.quote_text.is_empty()
                    && r.quote_entities.is_empty()
                    && r.thread_root_id.is_none(),
                "Daily and message reply selectors are mutually exclusive",
            );
        }
        require(
            r.reply_to_message_id > 0 && r.thread_root_id.is_none_or(|id| id > 0),
            "invalid reply",
        )?;
        entities(&r.quote_text, &r.quote_entities)?;
    }
    Ok(())
}

/// The server resolves the Daily author and checks current visibility and DM permission.
fn reply_destination(
    value: Option<&p::ReplyInput>,
    target: Option<&p::Target>,
    schedule: Option<i32>,
) -> Result<(), TinkleError> {
    reply(value)?;
    if value.is_some_and(|r| r.daily_id.is_some()) {
        require(
            matches!(target.and_then(|t| t.kind), Some(p::target::Kind::UserId(id)) if id > 0)
                && schedule.is_none(),
            "Daily replies require an immediate private send",
        )?;
    }
    Ok(())
}

/// Validate completed-file references and bounded variant identities, never upload IDs/paths.
#[cfg(not(tinkle_async_actions))]
fn variants(values: &[p::MediaVariantSource]) -> Result<(), TinkleError> {
    let mut roles = std::collections::HashSet::new();
    let mut files = std::collections::HashSet::new();
    require(values.len() <= 8, "too many media variants")?;
    for v in values {
        require(
            v.file_id > 0 && v.role > 0 && roles.insert(v.role) && files.insert(v.file_id),
            "invalid media variant",
        )?;
    }
    Ok(())
}

/// Candidate sources carry one optional completed thumbnail, with mandatory positive dimensions.
#[cfg(tinkle_async_actions)]
pub(crate) fn thumbnail(
    main: i64,
    value: Option<&p::ThumbnailSource>,
    edge: u32,
) -> Result<(), TinkleError> {
    require(
        value.is_none_or(|v| {
            v.file_id > 0
                && v.file_id != main
                && (1..=edge).contains(&v.width)
                && (1..=edge).contains(&v.height)
        }),
        "invalid thumbnail",
    )
}

/// Keep the published artifact's private compatibility path out of candidate source assembly.
macro_rules! source_thumbnail {
    ($source:expr, $edge:expr) => {{
        #[cfg(tinkle_async_actions)]
        {
            thumbnail($source.file_id, $source.thumbnail.as_ref(), $edge)
        }
        #[cfg(not(tinkle_async_actions))]
        {
            variants(&$source.variants)
        }
    }};
}

/// Validate the typed attachment shape. Ownership, actual media bytes and permissions remain server checks.
pub(crate) fn validate_media(value: Option<&p::MediaSource>) -> Result<(), TinkleError> {
    use p::media_source::Media;
    match value.and_then(|m| m.media.as_ref()) {
        Some(Media::Photo(v)) => {
            require(v.file_id > 0, "invalid photo file")?;
            source_thumbnail!(v, 320)
        }
        Some(Media::Document(v)) => {
            require(v.file_id > 0 && v.attributes.len() <= 8, "invalid document")?;
            source_thumbnail!(v, 320)
        }
        Some(Media::Video(v)) => {
            require(v.file_id > 0, "invalid video file")?;
            source_thumbnail!(v, 320)
        }
        Some(Media::Audio(v)) => {
            require(v.file_id > 0, "invalid audio file")?;
            source_thumbnail!(v, 320)
        }
        Some(Media::Voice(v)) => require(
            v.file_id > 0
                && v.duration_ms > 0
                && v.waveform.as_ref().is_none_or(|w| w.len() <= 65536),
            "invalid voice",
        ),
        Some(Media::Sticker(v)) => {
            require(
                v.file_id > 0
                    && match (v.asset_id, v.asset_version) {
                        (None, None) => true,
                        (Some(id), Some(version)) => id > 0 && version > 0,
                        _ => false,
                    },
                "invalid sticker exact version",
            )?;
            source_thumbnail!(v, 128)
        }
        Some(Media::Geo(v)) => require(
            v.lat.is_finite()
                && v.long.is_finite()
                && (-90.0..=90.0).contains(&v.lat)
                && (-180.0..=180.0).contains(&v.long),
            "invalid coordinates",
        ),
        Some(Media::Contact(v)) => require(
            !v.phone_number.is_empty() && !v.first_name.is_empty() && v.user_id >= 0,
            "invalid contact",
        ),
        Some(Media::Poll(v)) => {
            let options: std::collections::HashSet<_> =
                v.answers.iter().map(|a| &a.option).collect();
            require(
                !v.question.trim().is_empty()
                    && (2..=10).contains(&v.answers.len())
                    && options.len() == v.answers.len()
                    && v.answers
                        .iter()
                        .all(|a| !a.option.is_empty() && !a.text.is_empty())
                    && !(v.close_period.is_some() && v.close_date.is_some())
                    && v.close_period.is_none_or(|n| n > 0)
                    && if v.quiz {
                        !v.multiple_choice
                            && v.correct_answers.len() == 1
                            && options.contains(&v.correct_answers[0])
                    } else {
                        v.correct_answers.is_empty()
                    },
                "invalid poll",
            )
        }
        None => Err(TinkleError::Codec("media source required".into())),
    }
}

/// Conditional draft clearing uses only the caller-captured generation/revision, including zero.
pub(crate) fn validate_draft_clear(
    clear: Option<bool>,
    generation: Option<i64>,
    revision: Option<i64>,
) -> Result<(), TinkleError> {
    require(
        if clear == Some(true) {
            generation.is_some_and(|v| v > 0) && revision.is_some_and(|v| v >= 0)
        } else {
            generation.is_none() && revision.is_none()
        },
        "conditional draft clear requires the original generation/revision pair",
    )
}

/// Validate a keyed text send independently of transport admission (also used by durable enqueue).
pub(crate) fn validate_send(req: &p::SendMessageRequest) -> Result<(), TinkleError> {
    validate_draft_clear(
        req.clear_draft,
        req.clear_draft_dialog_id,
        req.clear_draft_revision,
    )?;
    validate_target(req.target.as_ref())?;
    require(
        req.idempotency_key != 0 && !req.message.trim().is_empty(),
        "text and nonzero idempotency_key required",
    )?;
    entities(&req.message, &req.entities)?;
    reply_destination(
        req.reply_to.as_ref(),
        req.target.as_ref(),
        req.schedule_date,
    )
}

/// Validate a keyed media send before persistence or dispatch.
pub(crate) fn validate_send_media(req: &p::SendMediaRequest) -> Result<(), TinkleError> {
    validate_draft_clear(
        req.clear_draft,
        req.clear_draft_dialog_id,
        req.clear_draft_revision,
    )?;
    validate_target(req.target.as_ref())?;
    require(req.idempotency_key != 0, "nonzero idempotency_key required")?;
    validate_media(req.media.as_ref())?;
    entities(req.message.as_deref().unwrap_or_default(), &req.entities)?;
    reply_destination(
        req.reply_to.as_ref(),
        req.target.as_ref(),
        req.schedule_date,
    )
}

/// Emit concrete typed service methods; each includes its own pre-dispatch validation.
macro_rules! typed_methods {
    ($facade:ident, $service:literal, $( $method:ident($req:ident) -> $resp:ident, $wire:literal, |$r:ident| $validate:block; )*) => {
        impl $facade<'_> { $(
            #[doc = concat!("Validate and invoke `", $service, "/", $wire, "` once; no mutation replay.")]
            pub async fn $method(&self, $r: p::$req) -> Result<p::$resp, TinkleError> {
                $validate
                #[cfg(all(tinkle_async_actions,not(target_arch="wasm32")))]
                crate::sending::actions::validate_direct(concat!("/tinkle.v1.",$service,"/",$wire),&$r.encode_to_vec()).map_err(|_|TinkleError::Codec("invalid domain action request".into()))?;
                #[cfg(not(target_arch="wasm32"))]
                { crate::service_catalog::invoke(self.client, concat!("/tinkle.v1.", $service, "/", $wire), &$r,false,|_r: &p::$resp| tinkle_sdk_schema::tinkle_response_updates!($resp,_r)).await }
                #[cfg(target_arch="wasm32")]
                { call_typed(self.client, concat!("/tinkle.v1.", $service, "/", $wire), &$r, 30_000).await }
            }
        )* }
    };
}

/// Shared typed-call helper (crate-internal; apps use the facades below).
pub(crate) async fn call_typed<Req, Resp>(
    client: &Client,
    method: &str,
    req: &Req,
    timeout_ms: u32,
) -> Result<Resp, TinkleError>
where
    Req: Message,
    Resp: Message + Default,
{
    Box::pin(call_with_withdrawals(
        client,
        method,
        req,
        timeout_ms,
        &mut Vec::new(),
    ))
    .await
}

/// Bound a local wait, never the handoff of received withdrawals to their owner.
pub(crate) async fn preflight<T>(
    budget: &syntra_runtime::elapsed::ElapsedDeadline,
    token: &crate::CancelToken,
    capture: impl std::future::Future<Output = Result<T, TinkleError>>,
) -> Result<T, TinkleError> {
    use syntra_core::SyntraError;
    tokio::select! { biased;
        _ = budget.expired() => Err(SyntraError::DeadlineExceeded("call budget elapsed".into()).into()),
        _ = token.cancelled() => Err(SyntraError::Cancelled("call cancelled".into()).into()),
        result = Box::pin(capture) => result,
    }
}

/// Keep independently framed negatives available to the original fenced reply owner
/// even when protobuf receipt validation fails. Never return an unvalidated response.
pub(crate) async fn call_with_withdrawals<Req: Message, Resp: Message + Default>(
    client: &Client,
    method: &str,
    req: &Req,
    timeout_ms: u32,
    withdrawals: &mut Vec<p::Update>,
) -> Result<Resp, TinkleError> {
    let (response, ()) =
        call_checked(client, method, req, timeout_ms, withdrawals, |_| Ok(())).await?;
    Ok(response)
}

/// The scoped owner has additional evidence (e.g. the selected edit revision).
/// Check it before publishing any directory sidecars from the original wire.
pub(crate) async fn call_checked<Req: Message, Resp: Message + Default, T>(
    client: &Client,
    method: &str,
    req: &Req,
    timeout_ms: u32,
    withdrawals: &mut Vec<p::Update>,
    check: impl FnOnce(&mut Resp) -> Result<T, TinkleError>,
) -> Result<(Resp, T), TinkleError> {
    if method.starts_with("/tinkle.v1.MessagesService/") && req.encoded_len() > 262144 {
        return Err(TinkleError::Codec(
            "Messages request exceeds payload budget".into(),
        ));
    }
    if (tinkle_sdk_schema::methods::is_channel_command(method)
        || tinkle_sdk_schema::methods::is_bot_setting(method)
        || crate::publications::owns(method)
        || tinkle_sdk_schema::methods::is_social_edit(method)
        || tinkle_sdk_schema::methods::is_boost_snapshot(method)
        || tinkle_sdk_schema::methods::is_billing_operation(method)
        || tinkle_sdk_schema::methods::is_direct_call_command(method)
        || tinkle_sdk_schema::methods::is_call_control(method)
        || crate::sending::direct::stickers::owns(method))
        && req.encoded_len() > tinkle_sdk_schema::methods::UNARY_REQUEST_LIMIT
    {
        return Err(TinkleError::Codec("request exceeds service budget".into()));
    }
    let mut buf = Vec::with_capacity(req.encoded_len());
    req.encode(&mut buf)
        .map_err(|e| TinkleError::Codec(format!("encode {method}: {e}")))?;
    if let Some(command) = crate::sending::direct::command(method) {
        let (_, checked) = Box::pin(crate::sending::direct::call(
            client,
            command,
            crate::sending::direct::Payload::Typed(buf),
            timeout_ms,
            &crate::CancelToken::new(),
            |bytes| {
                let mut response = Resp::decode(bytes)
                    .map_err(|_| TinkleError::Codec("inconsistent send receipt".into()))?;
                let value = check(&mut response)?;
                Ok((response, value))
            },
        ))
        .await?;
        return Ok(checked);
    }
    let carrier = carriers::owns(method);
    let (budget, ingress) = if carrier {
        let budget = client.call_budget(timeout_ms)?;
        let ingress = preflight(
            &budget,
            &crate::CancelToken::new(),
            UserIngress::capture(client),
        )
        .await?;
        (Some(budget), ingress)
    } else {
        (None, None)
    };
    let caller = ingress.as_ref().map_or(client, |value| value.caller());
    let engagement = crate::community::engagement::Direct::capture(caller, method, &buf)?;
    let content = ContentReceipt::capture(client, method, &buf)?;
    let remaining = budget
        .as_ref()
        .map(Client::remaining_timeout_ms)
        .transpose()?
        .unwrap_or(timeout_ms);
    let result = caller.call_raw(method, buf, remaining).await;
    let out = carriers::received(method, result, ingress.as_ref())?;
    let validation = match engagement {
        Some(command) => command.validate(method, &out),
        None => crate::service_catalog::mutation_response::validate(method, &out),
    };
    let (response, value) = validation
        .and_then(|()| {
            let filtered = content.validate(method, &out)?;
            let mut response = Resp::decode(filtered.as_deref().unwrap_or(&out))
                .map_err(|e| TinkleError::Codec(format!("decode {method}: {e}")))?;
            let value = check(&mut response)?;
            Ok((response, value))
        })
        .inspect_err(|_| {
            carriers::retain_rejected(method, Some(&out), ingress.as_ref());
            *withdrawals =
                crate::service_catalog::mutation_response::channel_negatives(method, &out);
        })?;
    if carrier {
        // Clone only the scoped handle, never the response or a stored receipt.
        let caller = caller.clone();
        Box::pin(carriers::finish(
            &caller,
            method,
            &req.encode_to_vec(),
            &out,
            ingress,
        ))
        .await;
    }
    Ok((response, value))
}

enum ContentReceipt {
    History(String, Option<Option<u64>>),
    Delete(usize),
    Pin,
    Clear,
    Edit(Box<p::EditMessageRequest>, Option<i64>),
    Other,
}

impl ContentReceipt {
    fn capture(client: &Client, method: &str, bytes: &[u8]) -> Result<Self, TinkleError> {
        use tinkle_sdk_schema::methods::messagesservice as m;
        let invalid = |_| TinkleError::Codec("invalid content command".into());
        Ok(match method {
            m::DELETE_HISTORY => {
                let req = p::DeleteHistoryRequest::decode(bytes).map_err(invalid)?;
                Self::History(
                    req.operation_id,
                    client
                        .command_cache
                        .as_ref()
                        .and_then(|c| c.history_progress),
                )
            }
            m::DELETE_MESSAGES => {
                let req = p::DeleteMessagesRequest::decode(bytes).map_err(invalid)?;
                let ids: std::collections::HashSet<_> = req.message_ids.into_iter().collect();
                Self::Delete(ids.len())
            }
            m::SET_MESSAGE_PIN => Self::Pin,
            m::UNPIN_ALL_MESSAGES => Self::Clear,
            m::EDIT_MESSAGE => {
                let request = p::EditMessageRequest::decode(bytes).map_err(invalid)?;
                let source = client
                    .trust_source
                    .try_read()
                    .map_err(|_| crate::cache_read::closed())?;
                let owner = match &*source {
                    crate::TrustSource::Returning { enrollment, .. } => enrollment.active_user_id,
                    _ => None,
                };
                Self::Edit(Box::new(request), owner)
            }
            _ => Self::Other,
        })
    }

    // A negative acknowledgment is still a typed response, but only independent
    // withdrawals may reach the ordinary router. Contradictions take its error path.
    fn validate(self, method: &str, bytes: &[u8]) -> Result<Option<Vec<u8>>, TinkleError> {
        use crate::service_catalog::mutation_response::channel_negatives;
        let invalid = |_| TinkleError::Codec("invalid content receipt".into());
        match self {
            Self::History(id, retained) => {
                let mut r = p::DeleteHistoryResponse::decode(bytes).map_err(invalid)?;
                if !r.success && bytes.is_empty() {
                    return Ok(None); // Empty compatibility refusal grants nothing.
                }
                let matches = r.operation_id == id && (!r.success || r.completed.is_some());
                // The retained owner classifies contradictions as Conflict, not an RPC error.
                require(
                    matches || retained.is_some(),
                    "inconsistent history receipt",
                )?;
                if !matches
                    || !r.success
                    || retained.flatten().is_some_and(|n| r.processed_count < n)
                {
                    r.updates = channel_negatives(method, bytes);
                    return Ok(Some(r.encode_to_vec()));
                }
            }
            Self::Delete(count) => {
                let r = p::DeleteMessagesResponse::decode(bytes).map_err(invalid)?;
                require(
                    usize::try_from(r.deleted_count).is_ok_and(|n| n <= count),
                    "invalid deletion count",
                )?;
            }
            Self::Pin => {
                let mut r = p::SetMessagePinResponse::decode(bytes).map_err(invalid)?;
                if !r.success {
                    r.updates = channel_negatives(method, bytes);
                    return Ok(Some(r.encode_to_vec()));
                }
            }
            Self::Clear => {
                let r = p::UnpinAllMessagesResponse::decode(bytes).map_err(invalid)?;
                require(r.unpinned_count >= 0, "invalid unpin count")?;
            }
            Self::Edit(req, owner) => {
                let r = p::EditMessageResponse::decode(bytes).map_err(invalid)?;
                if let Some(body) = r.message {
                    use p::MessageScheduledState::{NotScheduled, Pending, Sent, Unspecified};
                    let scheduled = body.scheduled_state();
                    let consistent = match p::MessageScheduledState::try_from(body.scheduled_state)
                    {
                        Ok(Pending) => {
                            body.accept_seq.is_none() && matches!(body.schedule_date, Some(1..))
                        }
                        Ok(Sent) => {
                            matches!(body.accept_seq, Some(1..))
                                && matches!(body.schedule_date, Some(1..))
                        }
                        Ok(Unspecified | NotScheduled) => {
                            matches!(body.accept_seq, Some(1..)) && body.schedule_date.is_none()
                        }
                        Err(_) => false,
                    };
                    require(
                        consistent
                            && (req.schedule_date.is_none() || scheduled == Pending)
                            && body.from_id > 0
                            && owner == Some(body.from_id),
                        "invalid edit author or delivery state",
                    )?;
                    crate::chats::check_edit_patch(&req, &body)?;
                } else {
                    // Update-only compatibility replies are not body receipts.
                    require(
                        r.users.is_empty() && r.chats.is_empty(),
                        "unbound edit sidecars",
                    )?;
                }
            }
            Self::Other => {}
        }
        Ok(None)
    }
}

// The public facade reports this local validation failure as Codec. Only this
// rejection invalidates a saved continuation, not a malformed response body.
const INVALID_HISTORY_CONTINUATION: &str = "invalid history continuation";

pub(crate) fn rejected_history_continuation(error: &TinkleError) -> bool {
    matches!(error, TinkleError::Codec(reason) if reason == INVALID_HISTORY_CONTINUATION)
}

/// An explicit server anchor takes precedence. With incomplete acceptance data,
/// use the directional wire edge rather than comparing unrelated message IDs.
pub(crate) fn history_anchor(
    req: &p::GetHistoryRequest,
    page: &p::GetHistoryResponse,
) -> Result<Option<i64>, TinkleError> {
    if page.more_available == Some(false) {
        return Ok(None);
    }
    let next = page.offset_id_offset.or_else(|| {
        let newer = req.add_offset < 0;
        let rows = &page.messages;
        let edge = if rows.iter().all(|m| m.accept_seq.is_some()) {
            if newer {
                rows.iter().max_by_key(|m| m.accept_seq)
            } else {
                rows.iter().min_by_key(|m| m.accept_seq)
            }
        } else if newer {
            rows.first()
        } else {
            rows.last()
        };
        edge.map(|m| m.message_id)
    });
    require(
        match next {
            Some(id) => id > 0 && Some(id) != req.offset_id,
            None => page.more_available.is_none(),
        },
        INVALID_HISTORY_CONTINUATION,
    )?;
    Ok(next)
}

/// Messages service (`/tinkle.v1.MessagesService/*`).
pub struct Messages<'a> {
    pub(crate) client: &'a Client,
}

impl<'a> Messages<'a> {
    pub(crate) fn new(client: &'a Client) -> Self {
        Self { client }
    }

    /// Read only this caller's exact-version recents. An oversized response is a codec failure,
    /// never a truncated collection or implicit authority to follow current catalog versions.
    pub async fn get_recent_reactions(
        &self,
        req: p::GetRecentReactionsRequest,
    ) -> Result<p::GetRecentReactionsResponse, TinkleError> {
        let response: p::GetRecentReactionsResponse = call_typed(
            self.client,
            tinkle_sdk_schema::methods::messagesservice::GET_RECENT_REACTIONS,
            &req,
            30_000,
        )
        .await?;
        require(
            response.reactions.len() <= 32,
            "recent reactions exceed the collection cap",
        )?;
        Ok(response)
    }

    /// Search remotely first; a known local disconnection/network failure may select full cached
    /// messages marked CACHE/CACHED_SUBSET. Continuations never change backend, even
    /// on reconnect. Empty/exhausted cache results never attest complete history.
    pub async fn search(&self, req: p::SearchRequest) -> Result<p::SearchResponse, TinkleError> {
        #[cfg(not(target_arch = "wasm32"))]
        {
            crate::cache_search::search(self.client, req).await
        }
        #[cfg(target_arch = "wasm32")]
        {
            call_typed(
                self.client,
                tinkle_sdk_schema::methods::messagesservice::SEARCH,
                &req,
                30_000,
            )
            .await
        }
    }

    /// Send a validated keyed text request once. Durable retries use `Client::sending`.
    pub async fn send_message(
        &self,
        req: tinkle_sdk_schema::proto::SendMessageRequest,
    ) -> Result<tinkle_sdk_schema::proto::SendMessageResponse, TinkleError> {
        validate_send(&req)?;
        call_typed(
            self.client,
            tinkle_sdk_schema::methods::messagesservice::SEND_MESSAGE,
            &req,
            30_000,
        )
        .await
    }

    /// Fetch specific messages in one conversation (unary). Callers must
    /// chunk to `MAX_MESSAGE_IDS_PER_REQUEST`; see `Client::get_messages`
    /// for the chunking wrapper.
    pub async fn get_messages(
        &self,
        req: tinkle_sdk_schema::proto::GetMessagesRequest,
    ) -> Result<tinkle_sdk_schema::proto::GetMessagesResponse, TinkleError> {
        validate_target(req.target.as_ref())?;
        ids(
            &req.message_ids,
            tinkle_sdk_schema::sync::MAX_MESSAGE_IDS_PER_REQUEST,
            true,
        )?;
        self.client.fetch_message_batches(req).await
    }

    pub(crate) async fn get_messages_batch(
        &self,
        mut req: p::GetMessagesRequest,
    ) -> Result<p::GetMessagesResponse, TinkleError> {
        let response: p::GetMessagesResponse = call_typed(
            self.client,
            tinkle_sdk_schema::sync::GET_MESSAGES_METHOD,
            &req,
            30_000,
        )
        .await?;
        // A reply may omit or reorder IDs. Each body consumes one requested occurrence.
        for body in &response.messages {
            let slot = req
                .message_ids
                .iter()
                .position(|&id| id == body.message_id && body.target == req.target)
                .ok_or_else(|| TinkleError::Codec("unexpected message in lookup reply".into()))?;
            req.message_ids.swap_remove(slot);
        }
        Ok(response)
    }

    /// List retained conversation mutations strictly after one accept
    /// position (unary). Pages validate via `validate_changes_page`.
    pub async fn list_message_changes(
        &self,
        req: tinkle_sdk_schema::proto::ListMessageChangesRequest,
    ) -> Result<tinkle_sdk_schema::proto::ListMessageChangesResponse, TinkleError> {
        validate_target(req.target.as_ref())?;
        require(req.after_accept_seq >= 0, "negative journal position")?;
        page(req.limit, 500, true)?;
        call_typed(
            self.client,
            tinkle_sdk_schema::sync::LIST_MESSAGE_CHANGES_METHOD,
            &req,
            30_000,
        )
        .await
    }

    /// Read-only message snapshot. Never advances journal cursors: history
    /// is outside the retained mutation journal. Pair with
    /// `Client::load_history` when the snapshot should also hydrate the
    /// offline cache.
    pub async fn get_history(
        &self,
        req: tinkle_sdk_schema::proto::GetHistoryRequest,
    ) -> Result<tinkle_sdk_schema::proto::GetHistoryResponse, TinkleError> {
        validate_target(req.target.as_ref())?;
        page(req.limit, 100, false)?;
        require(
            !(req.offset_id.is_some() && req.offset_date.is_some()),
            "conflicting history offsets",
        )?;
        let scope = self
            .client
            .message_read_scope(tinkle_sdk_schema::methods::messagesservice::GET_HISTORY)
            .await?;
        let page: p::GetHistoryResponse = scope
            .read(call_typed(
                &scope.caller,
                tinkle_sdk_schema::methods::messagesservice::GET_HISTORY,
                &req,
                30_000,
            ))
            .await?;
        require(
            page.messages.len() <= req.limit as usize
                && page.messages.iter().all(|m| {
                    m.target == req.target
                        && m.message_id > 0
                        && m.accept_seq.is_none_or(|seq| seq > 0)
                }),
            "invalid history window",
        )?;
        history_anchor(&req, &page)?;
        Ok(page)
    }

    /// Read-only dialog snapshot. Never advances journal cursors.
    pub async fn get_dialogs(
        &self,
        req: tinkle_sdk_schema::proto::GetDialogsRequest,
    ) -> Result<tinkle_sdk_schema::proto::GetDialogsResponse, TinkleError> {
        if let Some(limit) = req.limit {
            page(limit, 100, false)?;
        }
        require(
            !req.cursor.as_ref().is_some_and(|c| {
                !c.is_empty() && (req.offset_date.is_some() || req.offset_peer_id.is_some())
            }),
            "conflicting dialog offsets",
        )?;
        require(
            req.cursor.as_ref().is_none_or(|c| c.len() <= 4096),
            "invalid dialog cursor",
        )?;
        let scope = self
            .client
            .message_read_scope(tinkle_sdk_schema::methods::messagesservice::GET_DIALOGS)
            .await?;
        let page: p::GetDialogsResponse = scope
            .read(call_typed(
                &scope.caller,
                tinkle_sdk_schema::methods::messagesservice::GET_DIALOGS,
                &req,
                30_000,
            ))
            .await?;
        require(
            page.dialogs.len() <= req.limit.unwrap_or(100) as usize
                && page.next_cursor.as_ref().is_none_or(|next| {
                    next.is_empty() || (next.len() <= 4096 && Some(next) != req.cursor.as_ref())
                }),
            "invalid dialog page",
        )?;
        for dialog in &page.dialogs {
            validate_target(dialog.target.as_ref())?;
        }
        Ok(page)
    }

    /// Generic escape hatch for any other MessagesService method.
    pub async fn call<Req, Resp>(
        &self,
        method: &str,
        req: &Req,
        timeout_ms: u32,
    ) -> Result<Resp, TinkleError>
    where
        Req: Message,
        Resp: Message + Default,
    {
        call_typed(self.client, method, req, timeout_ms).await
    }
}

typed_methods! { Messages, "MessagesService",
    get_scheduled_messages(GetScheduledMessagesRequest) -> GetScheduledMessagesResponse, "GetScheduledMessages", |r| {
        validate_target(r.target.as_ref())?;
        require(r.message_ids.is_empty() != r.idempotency_keys.is_empty(), "select identities or retry keys")?;
        if r.idempotency_keys.is_empty() { distinct_ids(&r.message_ids,100,false)?; }
        else { require(r.idempotency_keys.len()<=100 && r.idempotency_keys.iter().all(|v|*v!=0) && r.idempotency_keys.iter().collect::<std::collections::HashSet<_>>().len()==r.idempotency_keys.len(), "invalid scheduled retry keys")?; }
    };
    cancel_scheduled_messages(CancelScheduledMessagesRequest) -> CancelScheduledMessagesResponse, "CancelScheduledMessages", |r| { validate_target(r.target.as_ref())?; distinct_ids(&r.message_ids,100,false)?; };
    close_poll(ClosePollRequest) -> ClosePollResponse, "ClosePoll", |r| { validate_target(r.target.as_ref())?; require(r.message_id>0,"invalid poll")?; };
    mark_history_read(MarkHistoryReadRequest) -> MarkHistoryReadResponse, "MarkHistoryRead", |r| { validate_target(r.target.as_ref())?; require(r.max_id >= 0, "negative read maximum")?; };
    delete_history(DeleteHistoryRequest) -> DeleteHistoryResponse, "DeleteHistory", |r| {
        validate_target(r.target.as_ref())?;
        require(r.max_id >= 0 && tinkle_sdk_schema::sync::session_id(&r.operation_id)
            && r.min_date.is_none_or(|v|v>=0) && r.max_date.is_none_or(|v|v>=0)
            && !matches!((r.min_date,r.max_date),(Some(a),Some(b)) if a>b), "invalid history selection or operation UUID")?;
    };
    delete_messages(DeleteMessagesRequest) -> DeleteMessagesResponse, "DeleteMessages", |r| { validate_target(r.target.as_ref())?; ids(&r.message_ids, 100, false)?; };
    create_chat(CreateChatRequest) -> CreateChatResponse, "CreateChat", |r| { require(!r.title.trim().is_empty() && r.title.len() <= 1024 && r.ttl_period.is_none_or(|v| v >= 0) && r.operation_id>=0 && (!r.ttl_period.is_some_and(|v|v>0) || r.operation_id>0), "invalid chat or effect operation key")?; ids(&r.user_ids, 1000, false)?; };
    edit_chat_title(EditChatTitleRequest) -> EditChatTitleResponse, "EditChatTitle", |r| { require(r.chat_id > 0 && !r.title.trim().is_empty() && r.title.len() <= 1024, "invalid chat title")?; };
    edit_chat_photo(EditChatPhotoRequest) -> EditChatPhotoResponse, "EditChatPhoto", |r| {
        require(r.chat_id > 0, "invalid chat")?;
        match r.photo.as_ref().and_then(|p| p.input.as_ref()) {
            Some(p::chat_photo_source::Input::FileId(id)) => require(*id > 0, "invalid photo file")?,
            Some(p::chat_photo_source::Input::Empty(true)) => {},
            Some(p::chat_photo_source::Input::Photo(p)) => { require(p.file_id > 0, "invalid photo file")?; source_thumbnail!(p, 160)?; },
            _ => return Err(TinkleError::Codec("photo source required".into())),
        }
    };
    update_chat_description(UpdateChatDescriptionRequest) -> UpdateChatDescriptionResponse, "UpdateChatDescription", |r| { require(r.chat_id > 0 && r.description.len() <= 65536, "invalid chat description")?; };
    get_chats(GetChatsRequest) -> GetChatsResponse, "GetChats", |r| { ids(&r.chat_ids, 100, false)?; };
    get_chat_details(GetChatDetailsRequest) -> GetChatDetailsResponse, "GetChatDetails", |r| { require(r.chat_id > 0, "invalid chat")?; };
    add_chat_participant(AddChatParticipantRequest) -> AddChatParticipantResponse, "AddChatParticipant", |r| { require(r.chat_id > 0 && r.user_id > 0 && r.forward_limit >= 0 && r.operation_id>=0 && (r.forward_limit==0 || r.operation_id>0), "invalid participant or forwarding operation key")?; };
    remove_chat_participant(RemoveChatParticipantRequest) -> RemoveChatParticipantResponse, "RemoveChatParticipant", |r| { require(r.chat_id > 0 && r.user_id > 0, "invalid participant")?; };
    edit_chat_admin(EditChatAdminRequest) -> EditChatAdminResponse, "EditChatAdmin", |r| { require(r.chat_id > 0 && r.user_id > 0, "invalid participant")?; };
    edit_chat_restricted_scopes(EditChatRestrictedScopesRequest) -> EditChatRestrictedScopesResponse, "EditChatRestrictedScopes", |r| { require(r.chat_id > 0 && r.user_id > 0 && r.restricted_scopes.len() <= 18 && r.restricted_scopes.iter().all(|v| p::ChatRestrictedScope::try_from(*v).is_ok_and(|s|s!=p::ChatRestrictedScope::Unspecified)) && r.restricted_scopes.iter().collect::<std::collections::HashSet<_>>().len()==r.restricted_scopes.len(), "invalid or duplicate restricted scopes")?; };
    set_history_ttl(SetHistoryTtlRequest) -> SetHistoryTtlResponse, "SetHistoryTTL", |r| { validate_target(r.target.as_ref())?; require(r.period >= 0, "negative TTL")?; };
    set_message_pin(SetMessagePinRequest) -> SetMessagePinResponse, "SetMessagePin", |r| { validate_target(r.target.as_ref())?; require(r.message_id > 0 && r.pin_scope.is_none_or(|scope| matches!(p::PinScope::try_from(scope), Ok(p::PinScope::Shared | p::PinScope::Personal))), "invalid message or pin scope")?; };
    unpin_all_messages(UnpinAllMessagesRequest) -> UnpinAllMessagesResponse, "UnpinAllMessages", |r| { validate_target(r.target.as_ref())?; require(r.thread_root_id.is_none_or(|id| id > 0), "invalid thread")?; };
    send_media(SendMediaRequest) -> SendMediaResponse, "SendMedia", |r| { validate_send_media(&r)?; };
    send_album(SendAlbumRequest) -> SendAlbumResponse, "SendAlbum", |r| {
        validate_draft_clear(r.clear_draft,r.clear_draft_dialog_id,r.clear_draft_revision)?;
        validate_target(r.target.as_ref())?; reply_destination(r.reply_to.as_ref(), r.target.as_ref(), r.schedule_date)?;
        require((2..=10).contains(&r.items.len()), "album requires 2..10 items")?;
        let mut keys = std::collections::HashSet::new();
        for item in &r.items {
            require(item.idempotency_key != 0 && keys.insert(item.idempotency_key), "album keys must be nonzero and distinct")?;
            validate_media(item.media.as_ref())?;
            require(matches!(item.media.as_ref().and_then(|m| m.media.as_ref()), Some(p::media_source::Media::Photo(_) | p::media_source::Media::Video(_) | p::media_source::Media::Document(_))), "invalid album media kind")?;
            entities(&item.message, &item.entities)?;
        }
    };
    edit_message(EditMessageRequest) -> EditMessageResponse, "EditMessage", |r| {
        validate_target(r.target.as_ref())?; require(r.message_id > 0 && (r.message.is_some() || r.media.is_some() || r.schedule_date.is_some() || r.suppress_link_preview.is_some()), "empty/invalid edit")?;
        entities(r.message.as_deref().unwrap_or_default(), &r.entities)?;
        if r.media.is_some() { validate_media(r.media.as_ref())?; }
    };
    set_typing(SetTypingRequest) -> SetTypingResponse, "SetTyping", |r| { validate_target(r.target.as_ref())?; require((1..=10).contains(&r.action) && r.thread_root_id.is_none_or(|id| id > 0), "invalid typing action/thread")?; };
    start_bot(StartBotRequest) -> StartBotResponse, "StartBot", |r| { validate_target(r.target.as_ref())?; validate_target(r.bot.as_ref())?; require(r.idempotency_key != 0 && r.start_param.len() <= 4096, "invalid bot start")?; };
    batch_get_message_reactions(BatchGetMessageReactionsRequest) -> BatchGetMessageReactionsResponse, "BatchGetMessageReactions", |r| { validate_target(r.target.as_ref())?; ids(&r.message_ids, 100, false)?; };
    list_message_reactions(ListMessageReactionsRequest) -> ListMessageReactionsResponse, "ListMessageReactions", |r| { validate_target(r.target.as_ref())?; require(r.message_id > 0, "invalid message")?; page(r.limit, 100, false)?; };
    send_reaction(SendReactionRequest) -> SendReactionResponse, "SendReaction", |r| { validate_target(r.target.as_ref())?;
        require(if r.animate==Some(true) || r.save_to_recents==Some(true) {tinkle_sdk_schema::sync::session_id(&r.operation_id)} else {r.operation_id.is_empty() || tinkle_sdk_schema::sync::session_id(&r.operation_id)},"reaction effects require a retained operation UUID")?;
        require(r.message_id > 0 && r.reactions.len() <= 100 && r.reactions.iter().all(|v| v.custom_emoji_id >= 0 && !v.emoticon.is_empty() && v.emoticon.len() <= 64 && if v.custom_emoji_id > 0 {v.asset_version.is_some_and(|n|n>0)}else{v.asset_version.is_none()}), "invalid reactions")?; };
    get_unread_mentions(GetUnreadMentionsRequest) -> GetUnreadMentionsResponse, "GetUnreadMentions", |r| { validate_target(r.target.as_ref())?; page(r.limit, 100, false)?; require(r.offset_id >= 0 && r.thread_root_id.is_none_or(|v| v > 0), "invalid mention offset/thread")?; };
    read_mentions(ReadMentionsRequest) -> ReadMentionsResponse, "ReadMentions", |r| { validate_target(r.target.as_ref())?; require(r.thread_root_id.is_none_or(|v| v > 0), "invalid thread")?; };
    get_unread_reactions(GetUnreadReactionsRequest) -> GetUnreadReactionsResponse, "GetUnreadReactions", |r| { validate_target(r.target.as_ref())?; page(r.limit, 100, false)?; require(r.offset_id >= 0 && r.thread_root_id.is_none_or(|v| v > 0), "invalid reaction offset/thread")?; };
    read_reactions(ReadReactionsRequest) -> ReadReactionsResponse, "ReadReactions", |r| { validate_target(r.target.as_ref())?; require(r.thread_root_id.is_none_or(|v| v > 0), "invalid thread")?; };
    send_vote(SendVoteRequest) -> SendVoteResponse, "SendVote", |r| { validate_target(r.target.as_ref())?; require(r.message_id > 0 && r.options.len() <= 10 && r.options.iter().all(|o| !o.is_empty() && o.len() <= 1024) && r.options.iter().collect::<std::collections::HashSet<_>>().len() == r.options.len(), "invalid vote options")?; };
    get_poll_votes(GetPollVotesRequest) -> GetPollVotesResponse, "GetPollVotes", |r| { validate_target(r.target.as_ref())?; require(r.message_id > 0 && r.option.as_ref().is_none_or(|v| !v.is_empty()), "invalid poll/option")?; page(r.limit, 100, false)?; };
    get_poll_results(GetPollResultsRequest) -> GetPollResultsResponse, "GetPollResults", |r| { validate_target(r.target.as_ref())?; require(r.message_id > 0, "invalid poll")?; };
    read_thread(ReadThreadRequest) -> ReadThreadResponse, "ReadThread", |r| { validate_target(r.target.as_ref())?; require(r.thread_root_id > 0 && r.read_max_id >= 0, "invalid thread read")?; };
    list_thread_messages(ListThreadMessagesRequest) -> ListThreadMessagesResponse, "ListThreadMessages", |r| { validate_target(r.target.as_ref())?; require(r.message_id > 0 && !(r.offset_id.is_some() && r.offset_date.is_some()), "invalid thread/offset")?; page(r.limit, 100, false)?; };
}

#[cfg(all(tinkle_room_queries, not(target_arch = "wasm32")))]
impl Messages<'_> {
    /// Read one page of current members. Continue with the returned cursor on the same room.
    /// This is not a snapshot across requests, and nothing is written to the cache or journal.
    pub async fn get_room_members(
        &self,
        req: p::GetRoomMembersRequest,
    ) -> Result<p::GetRoomMembersResponse, TinkleError> {
        use tinkle_sdk_schema::{methods::messagesservice::GET_ROOM_MEMBERS, room_queries};
        room_queries::validate_members_request(&req).map_err(room_query_error)?;
        let page = self.call_room_query(GET_ROOM_MEMBERS, &req).await?;
        room_queries::validate_members_page(&req, &page).map_err(room_query_error)?;
        Ok(page)
    }

    /// Read a sampled aggregate of visible connected members, not room viewers or per-user
    /// presence. An absent sample means unavailable or withheld, not zero.
    pub async fn get_room_online_count(
        &self,
        req: p::GetRoomOnlineCountRequest,
    ) -> Result<p::GetRoomOnlineCountResponse, TinkleError> {
        use tinkle_sdk_schema::{methods::messagesservice::GET_ROOM_ONLINE_COUNT, room_queries};
        room_queries::validate_online_count_request(&req).map_err(room_query_error)?;
        let response = self.call_room_query(GET_ROOM_ONLINE_COUNT, &req).await?;
        room_queries::validate_online_count_response(&response).map_err(room_query_error)?;
        Ok(response)
    }

    /// Discard a reply from a retired connection or application scope.
    async fn call_room_query<Req: Message, Resp: Message + Default>(
        &self,
        method: &str,
        req: &Req,
    ) -> Result<Resp, TinkleError> {
        use std::sync::atomic::Ordering::SeqCst;

        let (epoch, revision) = self.client.transfer_application_fence()?;
        let mut caller = self.client.for_application_scope(epoch, revision);
        let generation = caller.session_state.generation();
        if let Some(generation) = &generation {
            caller = caller.for_session_generation(generation.clone());
        }
        let result = call_typed(&caller, method, req, 30_000).await?;
        caller.transfer_application_fence()?;
        if generation.is_none_or(|generation| {
            !generation.open.load(SeqCst) || generation.retiring.load(SeqCst)
        }) {
            return Err(TinkleError::NotConnected(
                "room query connection changed".into(),
            ));
        }
        Ok(result)
    }
}

#[cfg(all(tinkle_room_queries, not(target_arch = "wasm32")))]
/// Keep room schema failures in the same error category as other invalid payloads.
fn room_query_error(error: tinkle_sdk_schema::room_queries::RoomQueryError) -> TinkleError {
    TinkleError::Codec(error.to_string())
}

/// Privacy-filtered user/profile reads on the current authenticated channel.
pub struct Users<'a> {
    client: &'a Client,
}
impl<'a> Users<'a> {
    /// Bind reads without retaining a second transport or caching an unversioned profile.
    pub(crate) fn new(client: &'a Client) -> Self {
        Self { client }
    }
}
typed_methods! { Users, "UsersService",
    get_users(GetUsersRequest) -> GetUsersResponse, "GetUsers", |r| {
        require(!r.users.is_empty() && r.users.len()<=100 && r.users.iter().all(|u|u.user_id>0), "invalid user batch")?;
    };
    get_user_complete(GetUserCompleteRequest) -> GetUserCompleteResponse, "GetUserComplete", |r| { require(r.user_id>0,"positive user required")?; };
}

/// Account session management on the authenticated channel.
pub struct Account<'a> {
    pub(crate) client: &'a Client,
}

impl<'a> Account<'a> {
    /// Bind the facade to this client's admission and transport lifecycle.
    pub(crate) fn new(client: &'a Client) -> Self {
        Self { client }
    }

    /// List active devices with neutral session IDs and descriptive metadata.
    pub async fn get_sessions(
        &self,
    ) -> Result<Vec<tinkle_sdk_schema::proto::Session>, TinkleError> {
        let response: tinkle_sdk_schema::proto::GetSessionsResponse = call_typed(
            self.client,
            tinkle_sdk_schema::methods::accountservice::GET_SESSIONS,
            &tinkle_sdk_schema::proto::GetSessionsRequest {},
            3_000,
        )
        .await?;
        Ok(response.sessions)
    }

    /// Confirm one other login once. The returned commit-point projection never
    /// replaces a newer full snapshot; review refresh remains SDK-owned.
    pub async fn confirm_session(
        &self,
        session_id: &str,
    ) -> Result<tinkle_sdk_schema::proto::Session, TinkleError> {
        if !tinkle_sdk_schema::sync::session_id(session_id) {
            return Err(TinkleError::Codec("invalid session identifier".into()));
        }
        let response = crate::service_catalog::session_command(
            self.client,
            tinkle_sdk_schema::methods::accountservice::CONFIRM_SESSION,
            &p::ConfirmSessionRequest {
                session_id: session_id.into(),
            },
            |r: &p::ConfirmSessionResponse| {
                tinkle_sdk_schema::tinkle_response_updates!(ConfirmSessionResponse, r)
            },
        )
        .await?;
        let session = response
            .session
            .ok_or_else(|| TinkleError::Codec("missing confirmed session".into()))?;
        if session.id != session_id || session.current || session.unconfirmed {
            return Err(TinkleError::Codec("invalid confirmed session".into()));
        }
        Ok(session)
    }

    /// Revoke one device UUID once. An unknown transport outcome is never replayed.
    pub async fn revoke_session(&self, session_id: &str) -> Result<bool, TinkleError> {
        if !crate::enrollment::uuid(session_id) {
            return Err(TinkleError::Codec("invalid session identifier".into()));
        }
        let response = crate::service_catalog::session_command(
            self.client,
            tinkle_sdk_schema::methods::accountservice::REVOKE_SESSION,
            &p::RevokeSessionRequest {
                session_id: session_id.into(),
            },
            |r: &p::RevokeSessionResponse| {
                tinkle_sdk_schema::tinkle_response_updates!(RevokeSessionResponse, r)
            },
        )
        .await?;
        Ok(response.revoked)
    }

    /// Revoke every other device, preserving this device and its local enrollment.
    pub async fn revoke_other_sessions(&self) -> Result<bool, TinkleError> {
        let response = crate::service_catalog::session_command(
            self.client,
            tinkle_sdk_schema::methods::accountservice::REVOKE_SESSIONS,
            &p::RevokeSessionsRequest {},
            |r: &p::RevokeSessionsResponse| {
                tinkle_sdk_schema::tinkle_response_updates!(RevokeSessionsResponse, r)
            },
        )
        .await?;
        Ok(response.revoked)
    }
}

typed_methods! { Account, "AccountService",
    update_profile(UpdateProfileRequest) -> UpdateProfileResponse, "UpdateProfile", |r| { require(r.name.as_ref().is_none_or(|v| !v.trim().is_empty() && v.chars().count() <= 100) && r.about.as_ref().is_none_or(|v| v.chars().count() <= 500), "invalid profile")?; };
    update_username(UpdateUsernameRequest) -> UpdateUsernameResponse, "UpdateUsername", |r| { require(r.username.len() <= 64, "invalid username")?; };
    validate_username(ValidateUsernameRequest) -> ValidateUsernameResponse, "ValidateUsername", |r| { require(!r.username.is_empty() && r.username.len() <= 64, "invalid username")?; };
    get_profile_photos(GetProfilePhotosRequest) -> GetProfilePhotosResponse, "GetProfilePhotos", |r| { require(r.user_id.is_none_or(|v| v > 0), "invalid profile user")?; };
    select_profile_photo(SelectProfilePhotoRequest) -> SelectProfilePhotoResponse, "SelectProfilePhoto", |r| { require(r.photo_id > 0 && r.expected_revision > 0, "gallery photo/revision required")?; };
    delete_profile_photo(DeleteProfilePhotoRequest) -> DeleteProfilePhotoResponse, "DeleteProfilePhoto", |r| { require(r.photo_id > 0 && r.expected_revision > 0, "gallery photo/revision required")?; };
}

#[cfg(not(tinkle_async_actions))]
typed_methods! { Account, "AccountService",
    set_profile_photo(SetProfilePhotoRequest) -> SetProfilePhotoResponse, "SetProfilePhoto", |r| {
        require(r.expected_revision > 0, "gallery revision required")?;
        let source = r.source.as_ref().ok_or_else(|| TinkleError::Codec("profile photo source required".into()))?;
        require(source.file_id > 0, "invalid photo file")?;
        let m = source.metadata.as_ref().ok_or_else(|| TinkleError::Codec("photo metadata required".into()))?;
        require(m.width > 0 && m.height > 0 && m.width <= 4096 && m.height <= 4096 && !m.animated && (1..=2).contains(&m.format), "invalid photo metadata")?;
        validation(m.validation.as_ref())?; source_thumbnail!(source, 160)?;
        require(source.variants.len() <= 1 && source.variants.iter().all(|v| v.role==1 && v.file_id!=source.file_id && v.width.is_some_and(|n|(1..=160).contains(&n)) && v.height.is_some_and(|n|(1..=160).contains(&n))), "invalid profile thumbnail")?;
    };
}

#[cfg(tinkle_async_actions)]
impl Account<'_> {
    /// Submit once. The SDK consumes sibling updates and returns only the checked receipt.
    pub async fn set_profile_photo(
        &self,
        request: p::SetProfilePhotoRequest,
    ) -> Result<p::SetProfilePhotoResponse, TinkleError> {
        self.client
            .call_set_profile_photo(request.encode_to_vec(), 30_000, &crate::CancelToken::new())
            .await
    }
}

/// Sticker and custom-emoji catalog and owner authoring on the authenticated channel.
pub struct Stickers<'a> {
    pub(crate) client: &'a Client,
}
impl<'a> Stickers<'a> {
    /// Bind catalog operations to the same principal and transport as Messages.
    pub(crate) fn new(client: &'a Client) -> Self {
        Self { client }
    }
}

/// Require the exact authoring validation declaration, never silently downgrade profiles.
fn validation(v: Option<&p::MediaValidation>) -> Result<(), TinkleError> {
    require(
        v.is_some_and(|v| v.profile == 1 && v.version == 1),
        "STRICT_LOSSLESS version 1 required",
    )
}

/// Validate authored metadata without claiming a client assertion proves file validity/ownership.
pub(crate) fn asset(source: Option<&p::StickerAssetSource>, kind: i32) -> Result<(), TinkleError> {
    let s = source.ok_or_else(|| TinkleError::Codec("asset source required".into()))?;
    let m = s
        .metadata
        .as_ref()
        .ok_or_else(|| TinkleError::Codec("sticker metadata required".into()))?;
    let max = if kind == 2 { 128 } else { 512 };
    require(
        s.file_id > 0
            && m.width > 0
            && m.height > 0
            && m.width <= max
            && m.height <= max
            && matches!(m.format, 1 | 4)
            && (!m.animated || m.format == 1)
            && if m.animated {
                m.duration_ms.is_some_and(|v| (1..=3000).contains(&v))
                    && m.frame_count.is_some_and(|v| (2..=180).contains(&v))
            } else {
                m.duration_ms.is_none() && m.frame_count.is_none()
            },
        "invalid sticker metadata",
    )?;
    validation(m.validation.as_ref())?;
    source_thumbnail!(s, 128)?;
    #[cfg(not(tinkle_async_actions))]
    require(
        s.variants.len() <= 1
            && s.variants.iter().all(|v| {
                v.role == 1
                    && v.file_id != s.file_id
                    && v.width.is_some_and(|n| (1..=128).contains(&n))
                    && v.height.is_some_and(|n| (1..=128).contains(&n))
            }),
        "invalid asset thumbnail",
    )?;
    Ok(())
}

/// Short names are ASCII identifiers, case-insensitive on the server.
pub(crate) fn pack_name(name: &str) -> Result<(), TinkleError> {
    require(
        (5..=32).contains(&name.len())
            && name.as_bytes().first().is_some_and(u8::is_ascii_alphabetic)
            && name.bytes().all(|c| c.is_ascii_alphanumeric() || c == b'_'),
        "invalid pack short name",
    )
}

typed_methods! { Stickers, "StickersService",
    get_installed_packs(GetInstalledPacksRequest) -> GetInstalledPacksResponse, "GetInstalledPacks", |r| { require((0..=2).contains(&r.kind), "invalid pack kind")?; };
    install_pack(InstallPackRequest) -> InstallPackResponse, "InstallPack", |r| { require(r.pack_id > 0, "invalid pack")?; };
    uninstall_pack(UninstallPackRequest) -> UninstallPackResponse, "UninstallPack", |r| { require(r.pack_id > 0, "invalid pack")?; };
    reorder_packs(ReorderPacksRequest) -> ReorderPacksResponse, "ReorderPacks", |r| { distinct_ids(&r.pack_ids, 1000, true)?; };
    get_pack(GetPackRequest) -> GetPackResponse, "GetPack", |r| { require(r.pack_id > 0, "invalid pack")?; };
    get_pack_by_short_name(GetPackByShortNameRequest) -> GetPackByShortNameResponse, "GetPackByShortName", |r| { pack_name(&r.short_name)?; };
    search_packs(SearchPacksRequest) -> SearchPacksResponse, "SearchPacks", |r| { require(!r.query.trim().is_empty() && r.query.len() <= 4096 && r.offset >= 0 && (0..=2).contains(&r.kind), "invalid pack search")?; page(r.limit, 50, true)?; };
    get_archived_packs(GetArchivedPacksRequest) -> GetArchivedPacksResponse, "GetArchivedPacks", |r| { require(r.offset_id >= 0 && (0..=2).contains(&r.kind), "invalid archived packs request")?; page(r.limit, 50, true)?; };
    get_recent_stickers(GetRecentStickersRequest) -> GetRecentStickersResponse, "GetRecentStickers", |_r| {};
    save_recent_sticker(SaveRecentStickerRequest) -> SaveRecentStickerResponse, "SaveRecentSticker", |r| { require(r.sticker_id > 0, "invalid sticker")?; };
    clear_recent_stickers(ClearRecentStickersRequest) -> ClearRecentStickersResponse, "ClearRecentStickers", |_r| {};
    get_favorite_stickers(GetFavoriteStickersRequest) -> GetFavoriteStickersResponse, "GetFavoriteStickers", |_r| {};
    toggle_favorite_sticker(ToggleFavoriteStickerRequest) -> ToggleFavoriteStickerResponse, "ToggleFavoriteSticker", |r| { require(r.sticker_id > 0, "invalid sticker")?; };
    create_sticker_asset(CreateStickerAssetRequest) -> CreateStickerAssetResponse, "CreateStickerAsset", |r| { require((1..=2).contains(&r.kind) && if r.kind == 2 { !r.fallback_text.is_empty() && r.fallback_text.len() <= 64 } else { r.fallback_text.is_empty() }, "invalid asset kind/fallback")?; asset(r.source.as_ref(), r.kind)?; };
    update_sticker_asset(UpdateStickerAssetRequest) -> UpdateStickerAssetResponse, "UpdateStickerAsset", |r| { require(r.asset_id > 0 && r.expected_version > 0 && (r.source.is_some() || r.fallback_text.is_some()) && r.fallback_text.as_ref().is_none_or(|v| v.len() <= 64), "invalid asset edit")?; if r.source.is_some() { asset(r.source.as_ref(), 0)?; } };
    delete_sticker_asset(DeleteStickerAssetRequest) -> DeleteStickerAssetResponse, "DeleteStickerAsset", |r| { require(r.asset_id > 0 && r.expected_version > 0, "invalid asset version")?; };
    get_sticker_assets(GetStickerAssetsRequest) -> GetStickerAssetsResponse, "GetStickerAssets", |r| {
        require((0..=2).contains(&r.kind) && r.asset_ids.is_empty()!=r.references.is_empty(), "choose IDs or exact references")?;
        if !r.asset_ids.is_empty() {distinct_ids(&r.asset_ids,100,false)?;require(r.message_reference.is_none(),"message context requires exact references")?;}
        else {
            require(r.references.len()<=100 && r.references.iter().all(|v|v.asset_id>0&&v.asset_version>0) && r.references.iter().map(|v|(v.asset_id,v.asset_version)).collect::<std::collections::HashSet<_>>().len()==r.references.len(),"invalid exact asset references")?;
            if let Some(m)=&r.message_reference {validate_target(m.target.as_ref())?;require(m.message_id>0,"invalid message reference")?;}
        }
    };
    get_owned_packs(GetOwnedPacksRequest) -> GetOwnedPacksResponse, "GetOwnedPacks", |r| { require((0..=2).contains(&r.kind), "invalid pack kind")?; page(r.limit, 50, true)?; };
    create_pack(CreatePackRequest) -> CreatePackResponse, "CreatePack", |r| { require((1..=2).contains(&r.kind) && (1..=100).contains(&r.name.chars().count()), "invalid pack kind/name")?; pack_name(&r.short_name)?; };
    update_pack(UpdatePackRequest) -> UpdatePackResponse, "UpdatePack", |r| { require(r.pack_id > 0 && r.expected_revision > 0 && (r.name.is_some() || r.short_name.is_some()) && r.name.as_ref().is_none_or(|v| (1..=100).contains(&v.chars().count())), "invalid pack edit")?; if let Some(n) = &r.short_name { pack_name(n)?; } };
    delete_pack(DeletePackRequest) -> DeletePackResponse, "DeletePack", |r| { require(r.pack_id > 0 && r.expected_revision > 0, "invalid pack revision")?; };
    add_pack_asset(AddPackAssetRequest) -> AddPackAssetResponse, "AddPackAsset", |r| { require(r.pack_id > 0 && r.asset_id > 0 && r.asset_version > 0 && r.expected_revision > 0, "invalid pack/asset version")?; };
    remove_pack_asset(RemovePackAssetRequest) -> RemovePackAssetResponse, "RemovePackAsset", |r| { require(r.pack_id > 0 && r.asset_id > 0 && r.expected_revision > 0, "invalid pack revision/asset")?; };
    reorder_pack_assets(ReorderPackAssetsRequest) -> ReorderPackAssetsResponse, "ReorderPackAssets", |r| { require(r.pack_id > 0 && r.expected_revision > 0, "invalid pack revision")?; distinct_ids(&r.asset_ids, 100, true)?; };
    publish_pack(PublishPackRequest) -> PublishPackResponse, "PublishPack", |r| { require(r.pack_id > 0 && r.expected_revision > 0, "invalid pack revision")?; };
    unpublish_pack(UnpublishPackRequest) -> UnpublishPackResponse, "UnpublishPack", |r| { require(r.pack_id > 0 && r.expected_revision > 0, "invalid pack revision")?; };
}

/// Auth service.
pub struct Auth<'a> {
    client: &'a Client,
}

impl<'a> Auth<'a> {
    pub(crate) fn new(client: &'a Client) -> Self {
        Self { client }
    }

    /// Request a verification challenge, rejecting a missing identifier and sanitizing auth errors.
    pub async fn send_code(
        &self,
        req: tinkle_sdk_schema::proto::SendCodeRequest,
    ) -> Result<tinkle_sdk_schema::proto::SendCodeResponse, TinkleError> {
        let response: tinkle_sdk_schema::proto::SendCodeResponse = call_typed(
            self.client,
            tinkle_sdk_schema::methods::authservice::SEND_CODE,
            &req,
            30_000,
        )
        .await
        .map_err(crate::enrollment::sanitize_auth_error)?;
        if response.verification_id.trim().is_empty() || response.verification_id.len() > 256 {
            return Err(TinkleError::Codec("invalid verification identifier".into()));
        }
        Ok(response)
    }

    /// Deliver enrollment on pinned Bootstrap and await validated candidate persistence.
    /// Reject an account projection that disagrees with the delivered enrollment user.
    pub async fn sign_in(
        &self,
        details: crate::SignInDetails,
        operation: &crate::DurableOperation,
    ) -> Result<crate::SignInOutcome, TinkleError> {
        operation.epoch.check(self.client)?;
        let _flow = self.client.enrollment_lock.write().await;
        self.stage_sign_in(details, operation).await
    }

    /// The caller holds the enrollment lock across staging and any disposition.
    pub(crate) async fn stage_sign_in(
        &self,
        details: crate::SignInDetails,
        operation: &crate::DurableOperation,
    ) -> Result<crate::SignInOutcome, TinkleError> {
        operation.epoch.check(self.client)?;
        let provisioning = self
            .client
            .provisioning_client(
                crate::enrollment::operation_trust(operation),
                &operation.epoch,
            )
            .await?;
        let result: Result<
            crate::enrollment::SecretReply<tinkle_sdk_schema::proto::SignInResponse>,
            TinkleError,
        > = crate::enrollment::secret_call(
            &provisioning,
            tinkle_sdk_schema::methods::authservice::SIGN_IN,
            details.request(operation)?,
            &operation.epoch,
        )
        .await;
        provisioning.close().await;
        let mut response = result?;
        let delivery = response
            .enrollment
            .as_ref()
            .ok_or_else(|| TinkleError::Codec("missing enrollment".into()))?;
        if let Some(user) = &response.user {
            let id = match &user.user_type {
                Some(tinkle_sdk_schema::proto::user::UserType::Data(data)) => data.id,
                Some(tinkle_sdk_schema::proto::user::UserType::Empty(empty)) => empty.id,
                None => 0,
            };
            if id <= 0 || id != delivery.user_id {
                return Err(TinkleError::Codec("enrollment user mismatch".into()));
            }
        }
        let delivery = response
            .enrollment
            .take()
            .ok_or_else(|| TinkleError::Codec("missing enrollment".into()))?;
        let is_new_user = response.is_new_user;
        drop(response);
        let enrollment = self
            .client
            .persist_delivery(operation, delivery, false)
            .await?;
        Ok(crate::SignInOutcome {
            is_new_user,
            enrollment,
        })
    }

    /// Recover delivery using only the pre-retained operation/capability.
    pub async fn resume_enrollment(
        &self,
        operation: &crate::DurableOperation,
    ) -> Result<crate::PersistedEnrollment, TinkleError> {
        operation.epoch.check(self.client)?;
        let _flow = self.client.enrollment_lock.write().await;
        operation.epoch.check(self.client)?;
        let provisioning = self
            .client
            .provisioning_client(
                crate::enrollment::operation_trust(operation),
                &operation.epoch,
            )
            .await?;
        let result: Result<
            crate::enrollment::SecretReply<tinkle_sdk_schema::proto::ResumeEnrollmentResponse>,
            TinkleError,
        > = crate::enrollment::secret_call(
            &provisioning,
            "/tinkle.v1.AuthService/ResumeEnrollment",
            crate::enrollment::resume_request(operation)?,
            &operation.epoch,
        )
        .await;
        provisioning.close().await;
        self.client
            .persist_delivery(
                operation,
                result?
                    .enrollment
                    .take()
                    .ok_or_else(|| TinkleError::Codec("missing enrollment".into()))?,
                true,
            )
            .await
    }

    /// Stage rotation on the current ACTIVE Returning connection. The old
    /// active secure-store slot is preserved until the new candidate activates.
    pub async fn rotate_enrollment(
        &self,
        operation: &crate::DurableOperation,
    ) -> Result<crate::PersistedEnrollment, TinkleError> {
        operation.epoch.check(self.client)?;
        let _flow = self.client.enrollment_lock.write().await;
        operation.epoch.check(self.client)?;
        if !self.client.has_returning_source().await {
            return Err(TinkleError::Configuration(
                "rotation requires Returning".into(),
            ));
        }
        let mut result: crate::enrollment::SecretReply<
            tinkle_sdk_schema::proto::RotateEnrollmentResponse,
        > = crate::enrollment::secret_call(
            self.client,
            "/tinkle.v1.AuthService/RotateEnrollment",
            crate::enrollment::rotate_request(operation)?,
            &operation.epoch,
        )
        .await?;
        self.client
            .persist_rotation(
                operation,
                result
                    .enrollment
                    .take()
                    .ok_or_else(|| TinkleError::Codec("missing enrollment".into()))?,
            )
            .await
    }

    /// Acknowledge only an already-persisted candidate via pinned Bootstrap.
    /// Verify ACTIVE, persist that status atomically, then establish fresh Returning.
    pub async fn activate_enrollment(
        &self,
        persisted: &crate::PersistedEnrollment,
    ) -> Result<tinkle_sdk_schema::proto::DeviceEnrollmentStatus, TinkleError> {
        persisted.epoch.check(self.client)?;
        let _flow = self.client.enrollment_lock.write().await;
        persisted.epoch.check(self.client)?;
        self.client.activate_persisted(persisted).await
    }
}

/// Files service (`/tinkle.v1.FilesService/*`).
///
/// All 7 unary RPCs validate locally per contract before touching the
/// transport and use a 30s timeout. Chunking (multi-part upload/download
/// loops) lives with the caller; see `Client` helpers.
pub struct Files<'a> {
    client: &'a Client,
}

impl<'a> Files<'a> {
    pub(crate) fn new(client: &'a Client) -> Self {
        Self { client }
    }

    pub async fn begin_upload(
        &self,
        req: tinkle_sdk_schema::proto::BeginUploadRequest,
    ) -> Result<tinkle_sdk_schema::proto::BeginUploadResponse, TinkleError> {
        #[cfg(tinkle_async_actions)]
        require(
            req.processing_intent.is_none_or(|v| matches!(v, 1 | 2)),
            "invalid processing intent",
        )?;
        if req.idempotency_key.is_empty() {
            return Err(TinkleError::Codec(
                "BeginUploadRequest.idempotency_key must be non-empty".to_string(),
            ));
        }
        if req.size_bytes < 0 {
            return Err(TinkleError::Codec(
                "BeginUploadRequest.size_bytes must be non-negative".to_string(),
            ));
        }
        if let Some(d) = req.sha256.as_ref() {
            if d.len() != 32 {
                return Err(TinkleError::Codec(
                    "BeginUploadRequest.sha256 must be 32 bytes".to_string(),
                ));
            }
        }
        call_typed(
            self.client,
            tinkle_sdk_schema::methods::filesservice::BEGIN_UPLOAD,
            &req,
            30_000,
        )
        .await
    }

    pub async fn upload_part(
        &self,
        req: tinkle_sdk_schema::proto::UploadPartRequest,
    ) -> Result<tinkle_sdk_schema::proto::UploadPartResponse, TinkleError> {
        if req.upload_id.is_empty() {
            return Err(TinkleError::Codec(
                "UploadPartRequest.upload_id must be non-empty".to_string(),
            ));
        }
        if req.part_index < 0 {
            return Err(TinkleError::Codec(
                "UploadPartRequest.part_index must be non-negative".to_string(),
            ));
        }
        if req.data.is_empty() {
            return Err(TinkleError::Codec(
                "UploadPartRequest.data must be non-empty".to_string(),
            ));
        }
        if let Some(d) = req.sha256.as_ref() {
            if d.len() != 32 {
                return Err(TinkleError::Codec(
                    "UploadPartRequest.sha256 must be 32 bytes".to_string(),
                ));
            }
        }
        call_typed(
            self.client,
            tinkle_sdk_schema::methods::filesservice::UPLOAD_PART,
            &req,
            30_000,
        )
        .await
    }

    pub async fn get_upload_status(
        &self,
        req: tinkle_sdk_schema::proto::GetUploadStatusRequest,
    ) -> Result<tinkle_sdk_schema::proto::GetUploadStatusResponse, TinkleError> {
        if req.upload_id.is_empty() {
            return Err(TinkleError::Codec(
                "GetUploadStatusRequest.upload_id must be non-empty".to_string(),
            ));
        }
        if let Some(n) = req.page_size {
            if n <= 0 {
                return Err(TinkleError::Codec(
                    "GetUploadStatusRequest.page_size must be positive".to_string(),
                ));
            }
        }
        call_typed(
            self.client,
            tinkle_sdk_schema::methods::filesservice::GET_UPLOAD_STATUS,
            &req,
            30_000,
        )
        .await
    }

    pub async fn complete_upload(
        &self,
        req: tinkle_sdk_schema::proto::CompleteUploadRequest,
    ) -> Result<tinkle_sdk_schema::proto::CompleteUploadResponse, TinkleError> {
        if req.upload_id.is_empty() {
            return Err(TinkleError::Codec(
                "CompleteUploadRequest.upload_id must be non-empty".to_string(),
            ));
        }
        if let Some(d) = req.sha256.as_ref() {
            if d.len() != 32 {
                return Err(TinkleError::Codec(
                    "CompleteUploadRequest.sha256 must be 32 bytes".to_string(),
                ));
            }
        }
        call_typed(
            self.client,
            tinkle_sdk_schema::methods::filesservice::COMPLETE_UPLOAD,
            &req,
            30_000,
        )
        .await
    }

    pub async fn abort_upload(
        &self,
        req: tinkle_sdk_schema::proto::AbortUploadRequest,
    ) -> Result<tinkle_sdk_schema::proto::AbortUploadResponse, TinkleError> {
        if req.upload_id.is_empty() {
            return Err(TinkleError::Codec(
                "AbortUploadRequest.upload_id must be non-empty".to_string(),
            ));
        }
        call_typed(
            self.client,
            tinkle_sdk_schema::methods::filesservice::ABORT_UPLOAD,
            &req,
            30_000,
        )
        .await
    }

    pub async fn get_file_info(
        &self,
        req: tinkle_sdk_schema::proto::GetFileInfoRequest,
    ) -> Result<tinkle_sdk_schema::proto::GetFileInfoResponse, TinkleError> {
        file_context(req.file_access_context.as_ref())?;
        if req.file_id <= 0 {
            return Err(TinkleError::Codec(
                "GetFileInfoRequest.file_id must be positive".to_string(),
            ));
        }
        call_typed(
            self.client,
            tinkle_sdk_schema::methods::filesservice::GET_FILE_INFO,
            &req,
            30_000,
        )
        .await
    }

    pub async fn download_part(
        &self,
        req: tinkle_sdk_schema::proto::DownloadPartRequest,
    ) -> Result<tinkle_sdk_schema::proto::DownloadPartResponse, TinkleError> {
        file_context(req.file_access_context.as_ref())?;
        if req.file_id <= 0 {
            return Err(TinkleError::Codec(
                "DownloadPartRequest.file_id must be positive".to_string(),
            ));
        }
        if req.offset < 0 {
            return Err(TinkleError::Codec(
                "DownloadPartRequest.offset must be non-negative".to_string(),
            ));
        }
        if req.limit <= 0 {
            return Err(TinkleError::Codec(
                "DownloadPartRequest.limit must be positive".to_string(),
            ));
        }
        call_typed(
            self.client,
            tinkle_sdk_schema::methods::filesservice::DOWNLOAD_PART,
            &req,
            30_000,
        )
        .await
    }

    /// Generic escape hatch for any other FilesService method.
    pub async fn call<Req, Resp>(
        &self,
        method: &str,
        req: &Req,
        timeout_ms: u32,
    ) -> Result<Resp, TinkleError>
    where
        Req: Message,
        Resp: Message + Default,
    {
        call_typed(self.client, method, req, timeout_ms).await
    }
}

#[cfg(all(test, tinkle_async_actions, not(target_arch = "wasm32")))]
mod tests {
    use super::*;

    #[tokio::test]
    async fn blocked_carrier_ingress_expires_or_cancels_without_dispatch() {
        use crate::session_review_tests::support;
        use std::{sync::Arc, time::Duration};
        use syntra_core::ErrorCode;
        use tinkle_sdk_schema::methods::messagesservice as m;
        use tokio::time::timeout;

        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let mut config = support::config(listener.local_addr().unwrap());
        config.connection.max_rpc_timeout = Duration::from_millis(150);
        config.connection.default_timeout = config.connection.max_rpc_timeout;
        let client = Client::new_sqlite(
            config,
            support::source(),
            Arc::new(crate::Storage::open_in_memory().unwrap()),
        );
        let (tx, mut calls) = tokio::sync::mpsc::channel(4);
        let server = tokio::spawn(async move {
            support::accept(listener.accept().await.unwrap().0, move |request, _| {
                tx.try_send(request.method).unwrap();
                async { syntra_core::proto::Frame::default() }
            })
            .await
            .unwrap()
        });
        client.connect().await.unwrap();
        let host = server.await.unwrap();
        // UserIngress must await this read lock. Never release it to make progress.
        let held = client.trust_source.write().await;
        let limit = Duration::from_secs(3);
        let req = p::SearchRequest::default();
        let mut typed = Box::pin(call_typed::<_, p::SearchResponse>(
            &client,
            m::SEARCH,
            &req,
            50,
        ));
        assert!(futures_util::poll!(&mut typed).is_pending());
        let error = timeout(limit, typed).await.unwrap().unwrap_err();
        assert_eq!(error.code(), ErrorCode::DeadlineExceeded);

        let messages = client.messages();
        for cancel in [true, false] {
            let token = crate::CancelToken::new();
            let mut read = Box::pin(messages.get_send_status(
                p::GetSendStatusRequest {
                    target: Some(p::Target {
                        kind: Some(p::target::Kind::ChatId(7)),
                    }),
                    idempotency_key: -1,
                },
                Some(token.clone()),
            ));
            assert!(futures_util::poll!(&mut read).is_pending());
            let expected = if cancel {
                token.cancel();
                ErrorCode::Cancelled
            } else {
                ErrorCode::DeadlineExceeded
            };
            assert_eq!(
                timeout(limit, read).await.unwrap().unwrap_err().code(),
                expected
            );
        }
        drop(held);
        client.close().await;
        host.close().await;
        assert!(calls.try_recv().is_err());
    }

    /// Synchronous viewer deletion must pass the shared action guard without becoming a send action.
    #[test]
    fn direct_action_guard_accepts_viewer_deletion_with_revoke() {
        let request = p::DeleteMessagesRequest {
            target: Some(p::Target {
                kind: Some(p::target::Kind::UserId(1)),
            }),
            message_ids: vec![10],
            revoke: Some(true),
        };
        validate_target(request.target.as_ref()).unwrap();
        ids(&request.message_ids, 100, false).unwrap();
        crate::sending::actions::validate_direct(
            "/tinkle.v1.MessagesService/DeleteMessages",
            &request.encode_to_vec(),
        )
        .unwrap();
    }
}
