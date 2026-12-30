//! Typed actor-private status queries; no cache hydration or mutation replay.
use crate::sending::actions::{
    chat_photo, profile_receipt::check_disclosed_photo, ActionReply, Status,
};
use crate::sending::Scope;
use crate::{
    client::self_profile::account_scope,
    directory::{carriers, UserIngress},
    service_catalog::mutation_response,
    services::{preflight, Account, Messages, Stickers},
    Client, TinkleError,
};
use prost::Message;
use tinkle_sdk_schema::methods::channelsservice as ch;
use tinkle_sdk_schema::methods::stickersservice as stickers;
use tinkle_sdk_schema::{methods::accountservice::GET_PROFILE_PHOTO_UPDATE, proto as p};

/// Channel-owned photo methods use the original channel selector, never a global lookup.
pub struct Channels<'a> {
    pub(crate) client: &'a Client,
}
impl Client {
    /// Typed channel action queries for the currently admitted actor.
    pub fn channels(&self) -> Channels<'_> {
        Channels { client: self }
    }
}

/// No manifest or remembered identity is available on this path. Only the
/// independently validated status is returned; siblings cannot authorize bodies.
async fn direct_command<Resp: prost::Message + Default>(
    client: &Client,
    method: &'static str,
    payload: &[u8],
    token: &crate::CancelToken,
    budget: &syntra_runtime::elapsed::ElapsedDeadline,
    validate: impl FnOnce(&Resp) -> Result<(), TinkleError>,
) -> Result<Resp, TinkleError> {
    let scope = preflight(budget, token, client.message_read_scope(method)).await?;
    let caller = &scope.caller;
    let reply = preflight(budget, token, ActionReply::capture_direct(caller, budget)).await?;
    scope
        .read(async {
            if method == tinkle_sdk_schema::methods::messagesservice::EDIT_CHAT_PHOTO {
                let request = p::EditChatPhotoRequest::decode(payload).map_err(|_| invalid())?;
                if let Some(reply) = reply.as_ref().filter(|_| request.operation_id > 0) {
                    preflight(
                        budget,
                        token,
                        reply.reserve_chat_photo(request.operation_id, payload),
                    )
                    .await?;
                }
            }
            let bytes = caller
                .call_initialized(
                    method,
                    payload.to_vec(),
                    Client::remaining_timeout_ms(budget)?,
                    token,
                )
                .await?;
            let mut entries = Vec::new();
            let receipt = mutation_response::action_receipt(method, &bytes, &mut entries);
            if let Some(reply) = reply {
                reply.withdraw_direct(method, entries, token).await?;
            }
            let response = Resp::decode(receipt?.as_slice()).map_err(|_| invalid())?;
            validate(&response)?;
            Ok(response)
        })
        .await
}

/// Validate before dispatch; generation fencing prevents a delayed result crossing account/logout ABA.
async fn query<Resp: prost::Message + Default>(
    client: &Client,
    method: &'static str,
    payload: &[u8],
    timeout_ms: u32,
    cancel: Option<crate::CancelToken>,
    cancellation: bool,
    mut validate: impl FnMut(&Resp) -> Result<(), TinkleError>,
) -> Result<Resp, TinkleError> {
    let token = cancel.unwrap_or_default();
    let budget = client.call_budget(timeout_ms)?;
    // Explicit selectors do not own a durable job. Never route them around a
    // rejected, competing or disposed binding on the same installation.
    let direct = if matches!(method, ch::GET_PHOTO_UPDATE | ch::CANCEL_PHOTO_UPDATE)
        && client.sqlite_storage().is_some()
    {
        let (channel_id, request_id) = if method == ch::CANCEL_PHOTO_UPDATE {
            let r = p::CancelPhotoUpdateRequest::decode(payload).map_err(|_| invalid())?;
            (r.channel_id, r.request_id)
        } else {
            let r = p::GetPhotoUpdateRequest::decode(payload).map_err(|_| invalid())?;
            (r.channel_id, r.request_id)
        };
        let read = preflight(&budget, &token, client.message_read_scope(method)).await?;
        let guard = preflight(&budget, &token, async {
            let scope = Scope::capture(&read.caller).await.map_err(|_| invalid())?;
            let incarnation = scope.cache_incarnation();
            scope
                .store(move |db, p, source| {
                    db.direct_channel_photo(p, source, incarnation, channel_id, &request_id, false)
                })
                .await
                .map_err(|_| invalid())
        })
        .await?;
        Some((read, guard))
    } else if matches!(
        method,
        stickers::GET_ASSET_CHANGE | stickers::CANCEL_ASSET_CHANGE
    ) {
        let (asset, id) = if cancellation {
            let r = p::CancelAssetChangeRequest::decode(payload).map_err(|_| invalid())?;
            (r.asset_id, r.request_id)
        } else {
            let r = p::GetAssetChangeRequest::decode(payload).map_err(|_| invalid())?;
            (r.asset_id, r.request_id)
        };
        let read = preflight(&budget, &token, client.message_read_scope(method)).await?;
        let owner = read.caller.check_owner_read(None)?;
        if !read
            .caller
            .bound_transfer_generation()
            .is_some_and(|g| g.returning)
        {
            return Err(invalid());
        }
        if read.caller.sqlite_storage().is_some() {
            let retained = preflight(&budget, &token, async {
                read.caller
                    .sending()
                    .direct_asset_status(&id, asset, cancellation, token.clone())
                    .await
                    .map_err(asset_error)
            })
            .await?;
            if let Some(status) = retained {
                let bytes = if cancellation {
                    p::CancelAssetChangeResponse {
                        asset_change: Some(status),
                        updates: vec![],
                    }
                    .encode_to_vec()
                } else {
                    p::GetAssetChangeResponse {
                        asset_change: Some(status),
                        asset: None,
                    }
                    .encode_to_vec()
                };
                let result = Resp::decode(bytes.as_slice()).map_err(|_| invalid())?;
                validate(&result)?;
                read.caller.check_owner_read(Some(owner))?;
                return Ok(result);
            }
        }
        if read.caller.sqlite_storage().is_none() {
            return Err(invalid());
        }
        let guard = preflight(&budget, &token, async {
            let scope = Scope::capture(&read.caller).await.map_err(|_| invalid())?;
            let incarnation = scope.cache_incarnation();
            scope
                .store(move |db, p, source| {
                    db.direct_asset_change(p, source, incarnation, asset, &id, false)
                })
                .await
                .map_err(|_| invalid())
        })
        .await?;
        Some((read, guard))
    } else {
        None
    };
    let client = direct.as_ref().map_or(client, |(scope, _)| &scope.caller);
    if cancellation {
        return Box::pin(direct_command(
            client, method, payload, &token, &budget, validate,
        ))
        .await;
    }
    let (epoch, revision) = client.transfer_application_fence()?;
    let caller = client.for_application_scope(epoch, revision);
    let (principal, manager) = preflight(&budget, &token, async {
        Ok((client.principal().await, caller.live_mgr().await?))
    })
    .await?;
    let hint_revision = manager.action_hint_revision();
    let carrier = carriers::owns(method);
    let mut first = true;
    const RESPONSE_LIMIT: usize = 4 * 1024 * 1024;
    loop {
        // Capture a new fence for a refetch; dispatch and retention use the same ingress.
        let ingress = if carrier {
            preflight(&budget, &token, UserIngress::capture(&caller)).await?
        } else {
            None
        };
        let scoped = ingress.as_ref().map_or(&caller, UserIngress::caller);
        let wire = scoped
            .call_initialized(
                method,
                payload.to_vec(),
                Client::remaining_timeout_ms(&budget)?,
                &token,
            )
            .await;
        let bytes = carriers::received(method, wire, ingress.as_ref())?;
        if bytes.len() > RESPONSE_LIMIT {
            carriers::retain_rejected(method, None, ingress.as_ref());
            return Err(invalid());
        }
        mutation_response::check_status(method, &bytes)
            .inspect_err(|_| carriers::retain_rejected(method, Some(&bytes), ingress.as_ref()))?;
        if method == ch::GET_PHOTO_UPDATE {
            mutation_response::exact_fields(".tinkle.v1.GetPhotoUpdateResponse", &bytes)?;
        } else if method == stickers::GET_ASSET_CHANGE {
            mutation_response::exact_fields(".tinkle.v1.GetAssetChangeResponse", &bytes)?;
        }
        let result = Resp::decode(bytes.as_slice())
            .map_err(|_| invalid())
            .inspect_err(|_| carriers::retain_rejected(method, None, ingress.as_ref()))?;
        let validated = validate(&result)
            .inspect_err(|_| carriers::retain_rejected(method, Some(&bytes), ingress.as_ref()));
        // Reads can refetch once without renewing the original budget.
        if first {
            let current = caller.live_mgr().await?;
            if !std::sync::Arc::ptr_eq(&manager, &current)
                || hint_revision != manager.action_hint_revision()
            {
                first = false;
                continue;
            }
        }
        if client.reconcile_epoch() != epoch
            || client.retirement.revision() != revision
            || client.principal().await != principal
        {
            return Err(invalid());
        }
        validated?;
        if carrier {
            Box::pin(carriers::finish(&caller, method, payload, &bytes, ingress)).await;
        }
        if method == stickers::GET_ASSET_CHANGE {
            caller.check_owner_read(None)?;
        }
        return Ok(result);
    }
}
fn invalid() -> TinkleError {
    TinkleError::Codec("invalid domain action status".into())
}
fn uuid(id: &str) -> bool {
    tinkle_sdk_schema::sync::session_id(id)
}

/// Optional original bodies must match disclosed receipts; absence never erases acceptance.
trait ResponseBody: Sized {
    fn validate_body(&self, client: &Client) -> Result<(), TinkleError>;
    fn for_delivery(self) -> Self {
        self
    }
}
impl ResponseBody for p::GetSendStatusResponse {
    fn validate_body(&self, client: &Client) -> Result<(), TinkleError> {
        let s = self.send_status.as_ref().ok_or_else(invalid)?;
        if self.messages.is_empty() {
            return if self.users.is_empty() && self.chats.is_empty() {
                Ok(())
            } else {
                Err(invalid())
            };
        }
        // Only GetMessages may return an edited replacement. A matching receipt
        // alone says nothing about the author of an accompanying body.
        let owner = match &*client
            .trust_source
            .try_read()
            .map_err(|_| crate::cache_read::closed())?
        {
            crate::TrustSource::Returning { enrollment, .. } => enrollment.active_user_id,
            _ => None,
        }
        .filter(|&id| id > 0)
        .ok_or_else(invalid)?;
        if client.sqlite_storage().is_some() {
            client.cache_read_admission(
                tinkle_sdk_schema::methods::messagesservice::GET_SEND_STATUS,
                &format!("user:{owner}"),
            )?;
        }
        if s.state != 3
            || self.messages.len() != s.accepted.len()
            || self.messages.iter().zip(&s.accepted).any(|(m, r)| {
                r.reference_withheld != Some(false)
                    || r.message_id != Some(m.message_id)
                    || m.target != s.target
                    || m.from_id != owner
                    || m.edit_date.is_some()
                    || m.album_id != r.album_id
                    || m.accept_seq.is_none_or(|n| n <= 0)
                    || m.scheduled_state == p::MessageScheduledState::Pending as i32
            })
        {
            return Err(invalid());
        }
        Ok(())
    }
}
impl ResponseBody for p::GetPhotoUpdateResponse {
    fn validate_body(&self, _: &Client) -> Result<(), TinkleError> {
        if let Some(photo) = &self.photo {
            let status = self.photo_update.as_ref().ok_or_else(invalid)?;
            chat_photo::check_channel_photo(None, status, photo).map_err(|_| invalid())?;
        }
        Ok(())
    }

    fn for_delivery(mut self) -> Self {
        // A direct UUID selector proves neither the submitted main nor current visibility.
        self.photo = None;
        self
    }
}
impl ResponseBody for p::GetAssetChangeResponse {
    fn validate_body(&self, client: &Client) -> Result<(), TinkleError> {
        let s = self.asset_change.as_ref().ok_or_else(invalid)?;
        let owner = match &*client.trust_source.try_read().map_err(|_| invalid())? {
            crate::TrustSource::Returning { enrollment, .. } => enrollment.active_user_id,
            _ => None,
        }
        .ok_or_else(invalid)?;
        if self.asset.as_ref().is_some_and(|a| {
            s.state != 3
                || s.reference_withheld != Some(false)
                || s.accepted
                    .as_ref()
                    .is_none_or(|r| r.asset_id != a.id || r.asset_version != a.asset_version)
                || a.owner_id != owner
                || a.file_id <= 0
                || a.representation_revision == Some(0)
                || !matches!((a.kind, a.fallback_text.len()), (1, 0) | (2, 1..=64))
                || !crate::sending::direct::stickers::valid_media(a)
        }) {
            return Err(invalid());
        }
        Ok(())
    }
    fn for_delivery(mut self) -> Self {
        // The private selector alone cannot prove the submitted source.
        self.asset = None;
        self
    }
}
macro_rules! no_body {($($response:ty),+)=>{$(impl ResponseBody for $response {fn validate_body(&self,_:&Client)->Result<(),TinkleError>{Ok(())}})+};}
no_body!(
    p::CancelSendResponse,
    p::CancelChatPhotoUpdateResponse,
    p::CancelPhotoUpdateResponse,
    p::CancelAssetChangeResponse
);

macro_rules! status_query {
    ($owner:ident, $method:ident, $service:literal, $wire:literal, $req:ty, $resp:ty, $field:ident, $cancel:expr, $valid:expr, $bound:expr) => {
        impl $owner<'_> {
            /// Query this actor's exact original domain keys, independently of current bodies.
            pub async fn $method(
                &self,
                request: $req,
                cancel: Option<crate::CancelToken>,
            ) -> Result<$resp, TinkleError> {
                $method(self.client, request, None, 30_000, cancel).await
            }
        }

        async fn $method(
            client: &Client,
            request: $req,
            original: Option<Vec<u8>>,
            timeout_ms: u32,
            cancel: Option<crate::CancelToken>,
        ) -> Result<$resp, TinkleError> {
            if !($valid)(&request) {
                return Err(invalid());
            }
            let payload = original.unwrap_or_else(|| request.encode_to_vec());
            // A hint permits one more read, not a reset of the observed status.
            let mut previous = None;
            query(
                client,
                concat!("/tinkle.v1.", $service, "/", $wire),
                &payload,
                timeout_ms,
                cancel,
                $cancel,
                |response: &$resp| {
                    let status = response.$field.as_ref().ok_or_else(invalid)?;
                    status.validate().map_err(|_| invalid())?;
                    if !($bound)(&request, status) || ($cancel && status.state == 1) {
                        return Err(invalid());
                    }
                    response.validate_body(client)?;
                    if previous
                        .as_ref()
                        .is_some_and(|prior| !status.follows(prior))
                    {
                        return Err(invalid());
                    }
                    if !$cancel {
                        previous = Some(status.clone());
                    }
                    Ok(())
                },
            )
            .await
            .map(ResponseBody::for_delivery)
        }
    };
}

/// Preserve the original selector wire. Only retained callers may settle an outbox job.
pub(crate) async fn send_selector(
    client: &Client,
    method: &str,
    payload: Vec<u8>,
    timeout_ms: u32,
    token: &crate::CancelToken,
) -> Result<Vec<u8>, TinkleError> {
    use tinkle_sdk_schema::methods::messagesservice::{CANCEL_SEND, GET_SEND_STATUS};
    tinkle_sdk_schema::sync::validate_action_selector(method, &payload).map_err(|_| invalid())?;
    let cancel = Some(token.clone());
    match method {
        GET_SEND_STATUS => get_send_status(
            client,
            p::GetSendStatusRequest::decode(&*payload).map_err(|_| invalid())?,
            Some(payload),
            timeout_ms,
            cancel,
        )
        .await
        .map(|r| r.encode_to_vec()),
        CANCEL_SEND => cancel_send(
            client,
            p::CancelSendRequest::decode(&*payload).map_err(|_| invalid())?,
            Some(payload),
            timeout_ms,
            cancel,
        )
        .await
        .map(|r| r.encode_to_vec()),
        _ => Err(invalid()),
    }
}

status_query!(
    Messages,
    get_send_status,
    "MessagesService",
    "GetSendStatus",
    p::GetSendStatusRequest,
    p::GetSendStatusResponse,
    send_status,
    false,
    |r: &p::GetSendStatusRequest| crate::services::validate_target(r.target.as_ref()).is_ok()
        && r.idempotency_key != 0,
    |r: &p::GetSendStatusRequest, s: &p::SendStatus| s.target == r.target
        && (s.state != 3
            || s.accepted
                .iter()
                .any(|a| a.idempotency_key == r.idempotency_key))
);
status_query!(
    Messages,
    cancel_send,
    "MessagesService",
    "CancelSend",
    p::CancelSendRequest,
    p::CancelSendResponse,
    send_status,
    true,
    |r: &p::CancelSendRequest| crate::services::validate_target(r.target.as_ref()).is_ok()
        && r.idempotency_key != 0,
    |r: &p::CancelSendRequest, s: &p::SendStatus| s.target == r.target
        && (s.state != 3
            || s.accepted
                .iter()
                .any(|a| a.idempotency_key == r.idempotency_key))
);
impl Messages<'_> {
    /// Read the actor's original receipt. Only a matching current group can disclose a photo.
    pub async fn get_chat_photo_update(
        &self,
        request: p::GetChatPhotoUpdateRequest,
        cancel: Option<crate::CancelToken>,
    ) -> Result<p::GetChatPhotoUpdateResponse, TinkleError> {
        get_chat_photo_update(
            self.client,
            request.encode_to_vec(),
            30_000,
            &cancel.unwrap_or_default(),
        )
        .await
    }
}

fn asset_error(error: crate::SendError) -> TinkleError {
    match error {
        crate::SendError::Rpc(mut error) => {
            if let TinkleError::Syntra(syntra_core::SyntraError::Rpc { message, .. }) = &mut error {
                *message = "asset action failed".into();
            }
            error
        }
        crate::SendError::Storage => TinkleError::CursorStore("asset change unavailable".into()),
        _ => invalid(),
    }
}

/// Keep original sticker bytes through the single attempt. An update's
/// accepted version is not its expected version or a selector for a create.
pub(crate) async fn asset_call(
    client: &Client,
    method: &str,
    payload: Vec<u8>,
    timeout_ms: u32,
    token: &crate::CancelToken,
) -> Result<Vec<u8>, TinkleError> {
    use crate::sending::actions;
    tinkle_sdk_schema::sync::validate_action_selector(method, &payload).map_err(|_| invalid())?;
    let (method, id, asset_id, expected) = match method {
        stickers::GET_ASSET_CHANGE => {
            return get_asset_change(
                client,
                p::GetAssetChangeRequest::decode(&*payload).map_err(|_| invalid())?,
                Some(payload),
                timeout_ms,
                Some(token.clone()),
            )
            .await
            .map(|r| r.encode_to_vec())
        }
        stickers::CANCEL_ASSET_CHANGE => {
            return cancel_asset_change(
                client,
                p::CancelAssetChangeRequest::decode(&*payload).map_err(|_| invalid())?,
                Some(payload),
                timeout_ms,
                Some(token.clone()),
            )
            .await
            .map(|r| r.encode_to_vec())
        }
        stickers::CREATE_STICKER_ASSET => {
            let r = p::CreateStickerAssetRequest::decode(&*payload).map_err(|_| invalid())?;
            (stickers::CREATE_STICKER_ASSET, r.request_id, None, 0)
        }
        stickers::UPDATE_STICKER_ASSET => {
            let r = p::UpdateStickerAssetRequest::decode(&*payload).map_err(|_| invalid())?;
            if r.asset_id <= 0
                || r.expected_version == 0
                || (r.source.is_none() && r.fallback_text.is_none())
                || r.fallback_text.as_ref().is_some_and(|v| v.len() > 64)
            {
                return Err(invalid());
            }
            (
                stickers::UPDATE_STICKER_ASSET,
                r.request_id,
                Some(r.asset_id),
                r.expected_version,
            )
        }
        _ => return Err(invalid()),
    };
    actions::validate_direct(method, &payload).map_err(|_| invalid())?;
    let budget = client.call_budget(timeout_ms)?;
    let read = preflight(&budget, token, client.message_read_scope(method)).await?;
    let caller = &read.caller;
    let owner = caller.check_owner_read(None)?;
    // The retained writer must be able to finish negative settlement after
    // a denial retires Active. Only successful delivery requires Active again.
    if !id.is_empty() {
        let bytes = preflight(&budget, token, async {
            caller
                .sending()
                .direct_asset_attempt(method, payload, token.clone())
                .await
                .map_err(asset_error)
        })
        .await?;
        caller.check_owner_read(Some(owner))?;
        return Ok(bytes);
    }
    read.read(async {
        let r = direct_command(
            caller,
            method,
            &payload,
            token,
            &budget,
            |result: &p::UpdateStickerAssetResponse| {
                let view = result.asset.as_ref().ok_or_else(invalid)?;
                let r = p::UpdateStickerAssetRequest::decode(&*payload).map_err(|_| invalid())?;
                if result.asset_change.is_some()
                    || Some(view.id) != asset_id
                    || view.owner_id != owner
                    || view.asset_version < expected
                    || view.file_id <= 0
                    || view.representation_revision == Some(0)
                    || !matches!((view.kind, view.fallback_text.len()), (1, 0) | (2, 1..=64))
                    || r.fallback_text.as_ref() != Some(&view.fallback_text)
                    || !crate::sending::direct::stickers::valid_media(view)
                {
                    return Err(invalid());
                }
                Ok(())
            },
        )
        .await?;
        caller.check_owner_read(Some(owner))?;
        Ok(r.encode_to_vec())
    })
    .await
}

pub(crate) async fn channel_photo_call(
    client: &Client,
    method: &str,
    payload: Vec<u8>,
    timeout_ms: u32,
    token: &crate::CancelToken,
) -> Result<Vec<u8>, TinkleError> {
    tinkle_sdk_schema::sync::validate_action_selector(method, &payload).map_err(|_| invalid())?;
    match method {
        ch::GET_PHOTO_UPDATE => get_photo_update(
            client,
            p::GetPhotoUpdateRequest::decode(&*payload).map_err(|_| invalid())?,
            Some(payload),
            timeout_ms,
            Some(token.clone()),
        )
        .await
        .map(|r| r.encode_to_vec()),
        ch::CANCEL_PHOTO_UPDATE => cancel_photo_update(
            client,
            p::CancelPhotoUpdateRequest::decode(&*payload).map_err(|_| invalid())?,
            Some(payload),
            timeout_ms,
            Some(token.clone()),
        )
        .await
        .map(|r| r.encode_to_vec()),
        ch::EDIT_PHOTO => {
            let request = p::EditPhotoRequest::decode(&*payload).map_err(|_| invalid())?;
            let removal = matches!(
                request.photo.as_ref().and_then(|v| v.input.as_ref()),
                Some(p::chat_photo_source::Input::Empty(true))
            );
            if removal {
                if request.channel_id <= 0 || !request.request_id.is_empty() {
                    return Err(invalid());
                }
            } else {
                crate::sending::actions::channel_request(&payload).map_err(|_| invalid())?;
            }
            let budget = client.call_budget(timeout_ms)?;
            let read = preflight(&budget, token, client.message_read_scope(ch::EDIT_PHOTO)).await?;
            let caller = &read.caller;
            read.read(async {
                let reservation = if !removal && caller.sqlite_storage().is_some() {
                    let scope = preflight(&budget, token, async {
                        Scope::capture(caller).await.map_err(|_| invalid())
                    })
                    .await?;
                    let incarnation = scope.cache_incarnation();
                    let uuid = request.request_id.clone();
                    let guard = preflight(&budget, token, async {
                        scope
                            .store(move |db, p, source| {
                                db.direct_channel_photo(
                                    p,
                                    source,
                                    incarnation,
                                    request.channel_id,
                                    &uuid,
                                    true,
                                )
                            })
                            .await
                            .map_err(|_| invalid())
                    })
                    .await?;
                    Some((scope, guard))
                } else {
                    None
                };
                let response: p::EditPhotoResponse = direct_command(
                    caller,
                    ch::EDIT_PHOTO,
                    &payload,
                    token,
                    &budget,
                    |r: &p::EditPhotoResponse| {
                        if removal {
                            return (r.success && r.photo_update.is_none())
                                .then_some(())
                                .ok_or_else(invalid);
                        }
                        chat_photo::check_channel_edit(&request, r).map_err(|_| invalid())
                    },
                )
                .await?;
                if let Some((scope, guard)) = reservation {
                    preflight(&budget, token, async {
                        scope
                            .store(move |db, _, _| db.confirm_direct_visual(guard))
                            .await
                            .map_err(|_| invalid())
                    })
                    .await?;
                }
                Ok(response.encode_to_vec())
            })
            .await
        }
        _ => Err(invalid()),
    }
}

pub(crate) async fn chat_photo_call(
    client: &Client,
    method: &str,
    payload: Vec<u8>,
    timeout_ms: u32,
    token: &crate::CancelToken,
) -> Result<Vec<u8>, TinkleError> {
    use tinkle_sdk_schema::methods::messagesservice as rpc;
    match method {
        rpc::EDIT_CHAT_PHOTO => {
            let request = chat_photo::direct_request(&payload).map_err(|_| invalid())?;
            let budget = client.call_budget(timeout_ms)?;
            let response = direct_command(
                client,
                rpc::EDIT_CHAT_PHOTO,
                &payload,
                token,
                &budget,
                |r| chat_photo::check_edit(&request, r).map_err(|_| invalid()),
            )
            .await?;
            Ok(response.encode_to_vec())
        }
        rpc::GET_CHAT_PHOTO_UPDATE => get_chat_photo_update(client, payload, timeout_ms, token)
            .await
            .map(|r| r.encode_to_vec()),
        rpc::CANCEL_CHAT_PHOTO_UPDATE => {
            mutation_response::exact_fields(".tinkle.v1.CancelChatPhotoUpdateRequest", &payload)?;
            let request =
                p::CancelChatPhotoUpdateRequest::decode(&*payload).map_err(|_| invalid())?;
            cancel_chat_photo_update(
                client,
                request,
                Some(payload),
                timeout_ms,
                Some(token.clone()),
            )
            .await
            .map(|r| r.encode_to_vec())
        }
        _ => Err(invalid()),
    }
}

pub(crate) fn same_or_enriched(old: &p::ChatPhoto, current: &p::ChatPhoto) -> bool {
    current == old
        || (current.photo_id == old.photo_id
            && current.file_id == old.file_id
            && current.metadata == old.metadata
            && current.inline_preview == old.inline_preview
            && current.representation_revision > old.representation_revision
            && old.thumbnail.is_none()
            && current.thumbnail.is_some())
}

async fn get_chat_photo_update(
    client: &Client,
    payload: Vec<u8>,
    timeout_ms: u32,
    token: &crate::CancelToken,
) -> Result<p::GetChatPhotoUpdateResponse, TinkleError> {
    use tinkle_sdk_schema::methods::messagesservice::{GET_CHATS, GET_CHAT_PHOTO_UPDATE};
    mutation_response::exact_fields(".tinkle.v1.GetChatPhotoUpdateRequest", &payload)?;
    let request = p::GetChatPhotoUpdateRequest::decode(&*payload).map_err(|_| invalid())?;
    if request.chat_id <= 0 || request.operation_id <= 0 {
        return Err(invalid());
    }
    let budget = client.call_budget(timeout_ms)?;
    let scope = preflight(
        &budget,
        token,
        client.message_read_scope(GET_CHAT_PHOTO_UPDATE),
    )
    .await?;
    let caller = &scope.caller;
    scope
        .read(preflight(&budget, token, async {
            let principal = caller.principal().await;
            let cache = if let Some(db) = caller.sqlite_storage() {
                let owner = principal.clone();
                let target = format!("target:room:{}", request.chat_id);
                Some(
                    crate::cache_read::read_db(move || db.capture_message_scope(&owner, &target))
                        .await?,
                )
            } else {
                None
            };
            let manager = caller.live_mgr().await?;
            let mut previous = None;
            let mut previous_photo = None;
            for _ in 0..2 {
                let revision = manager.action_hint_revision();
                let bytes = caller
                    .call_initialized(
                        GET_CHAT_PHOTO_UPDATE,
                        payload.clone(),
                        Client::remaining_timeout_ms(&budget)?,
                        token,
                    )
                    .await?;
                mutation_response::check_status(GET_CHAT_PHOTO_UPDATE, &bytes)?;
                let mut response =
                    p::GetChatPhotoUpdateResponse::decode(&*bytes).map_err(|_| invalid())?;
                let status = response.photo_update.as_ref().ok_or_else(invalid)?;
                status.validate().map_err(|_| invalid())?;
                if status.chat_id != request.chat_id
                    || status.operation_id != request.operation_id
                    || previous
                        .as_ref()
                        .is_some_and(|prior| !status.follows(prior))
                {
                    return Err(invalid());
                }
                if let Some(photo) = response.photo.take() {
                    chat_photo::check_photo(None, status, &photo).map_err(|_| invalid())?;
                    if previous_photo
                        .as_ref()
                        .is_some_and(|old| !same_or_enriched(old, &photo))
                    {
                        return Err(invalid());
                    }
                    if caller
                        .bound_transfer_generation()
                        .is_some_and(|g| g.returning)
                    {
                        let read = p::GetChatsRequest {
                            chat_ids: vec![request.chat_id],
                        };
                        let bytes = caller
                            .call_initialized(
                                GET_CHATS,
                                read.encode_to_vec(),
                                Client::remaining_timeout_ms(&budget)?,
                                token,
                            )
                            .await?;
                        mutation_response::exact_fields(".tinkle.v1.GetChatsResponse", &bytes)?;
                        let rooms = p::GetChatsResponse::decode(&*bytes).map_err(|_| invalid())?;
                        let room = crate::representation_refresh::select_photo_room(
                            rooms.chats,
                            request.chat_id,
                            false,
                        )
                        .map_err(|_| invalid())?;
                        if let Some(current) = room
                            .and_then(|r| r.photo)
                            .filter(|v| same_or_enriched(&photo, v))
                        {
                            chat_photo::check_photo(None, status, &current)
                                .map_err(|_| invalid())?;
                            response.photo = Some(current);
                        }
                    }
                    previous_photo = Some(response.photo.clone().unwrap_or(photo));
                }
                if let Some(proof) = cache.clone() {
                    let db = caller
                        .sqlite_storage()
                        .ok_or_else(crate::cache_read::closed)?;
                    let visible =
                        crate::cache_read::read_db(move || db.room_photo_visible(&proof)).await?;
                    if !visible
                        || caller
                            .cache_read_admission(GET_CHAT_PHOTO_UPDATE, &principal)
                            .is_err()
                    {
                        response.photo = None;
                    }
                }
                if caller
                    .bound_transfer_generation()
                    .is_some_and(|g| g.returning)
                {
                    let owner = principal
                        .strip_prefix("user:")
                        .and_then(|v| v.parse().ok())
                        .ok_or_else(invalid)?;
                    caller.check_read_owner(owner)?;
                }
                if manager.action_hint_revision() == revision {
                    return Ok(response);
                }
                previous = response.photo_update;
            }
            Err(invalid())
        }))
        .await
}
status_query!(
    Messages,
    cancel_chat_photo_update,
    "MessagesService",
    "CancelChatPhotoUpdate",
    p::CancelChatPhotoUpdateRequest,
    p::CancelChatPhotoUpdateResponse,
    photo_update,
    true,
    |r: &p::CancelChatPhotoUpdateRequest| r.chat_id > 0 && r.operation_id > 0,
    |r: &p::CancelChatPhotoUpdateRequest, s: &p::ChatPhotoUpdate| r.chat_id == s.chat_id
        && r.operation_id == s.operation_id
);
status_query!(
    Channels,
    get_photo_update,
    "ChannelsService",
    "GetPhotoUpdate",
    p::GetPhotoUpdateRequest,
    p::GetPhotoUpdateResponse,
    photo_update,
    false,
    |r: &p::GetPhotoUpdateRequest| r.channel_id > 0 && uuid(&r.request_id),
    |r: &p::GetPhotoUpdateRequest, s: &p::ChannelPhotoUpdate| r.channel_id == s.channel_id
        && r.request_id == s.request_id
);
status_query!(
    Channels,
    cancel_photo_update,
    "ChannelsService",
    "CancelPhotoUpdate",
    p::CancelPhotoUpdateRequest,
    p::CancelPhotoUpdateResponse,
    photo_update,
    true,
    |r: &p::CancelPhotoUpdateRequest| r.channel_id > 0 && uuid(&r.request_id),
    |r: &p::CancelPhotoUpdateRequest, s: &p::ChannelPhotoUpdate| r.channel_id == s.channel_id
        && r.request_id == s.request_id
);
impl Account<'_> {
    /// Cancel once for the enrolled owner. A winning Set invalidates the gallery,
    /// but this selector cannot settle a job or authorize sibling bodies.
    pub async fn cancel_profile_photo_update(
        &self,
        request: p::CancelProfilePhotoUpdateRequest,
        cancel: Option<crate::CancelToken>,
    ) -> Result<p::CancelProfilePhotoUpdateResponse, TinkleError> {
        if !uuid(&request.request_id) {
            return Err(invalid());
        }
        self.client
            .call_cancel_profile_photo_update(
                request.encode_to_vec(),
                30_000,
                &cancel.unwrap_or_default(),
            )
            .await
    }

    /// Read the original photo operation. Success requests gallery repair, not cache hydration.
    pub async fn get_profile_photo_update(
        &self,
        request: p::GetProfilePhotoUpdateRequest,
        cancel: Option<crate::CancelToken>,
    ) -> Result<p::GetProfilePhotoUpdateResponse, TinkleError> {
        if !uuid(&request.request_id) {
            return Err(invalid());
        }
        let token = cancel.unwrap_or_default();
        let budget = self.client.call_budget(30_000)?;
        let scope = preflight(
            &budget,
            &token,
            self.client.message_read_scope(GET_PROFILE_PHOTO_UPDATE),
        )
        .await?;
        let caller = &scope.caller;
        let generation = caller
            .bound_transfer_generation()
            .ok_or_else(crate::cache_read::closed)?;
        let owner = match &*caller
            .trust_source
            .try_read()
            .map_err(|_| crate::cache_read::closed())?
        {
            crate::TrustSource::Returning { enrollment, .. } => enrollment.active_user_id,
            _ => None,
        }
        .ok_or_else(|| TinkleError::NotConnected("authenticated owner required".into()))?;
        caller.check_read_owner(owner)?;
        let _producer = caller.account_producer()?;
        let incarnation = match generation.account_incarnation.get() {
            Some(&incarnation) => Some(incarnation),
            None => preflight(&budget, &token, caller.dialog_incarnation(owner)).await?,
        };
        let check_cache = async || {
            if generation.profile.get().is_some() {
                account_scope(caller, owner).await?;
            }
            if incarnation.is_some() && caller.dialog_incarnation(owner).await? != incarnation {
                return Err(crate::cache_read::closed());
            }
            caller.check_read_owner(owner)
        };
        preflight(&budget, &token, check_cache()).await?;
        let manager = preflight(&budget, &token, caller.live_mgr()).await?;
        let mut repair_queued = false;
        let mut previous = None;
        for attempt in 0..2 {
            let revision = manager.action_hint_revision();
            let result = scope
                .read(async {
                    let bytes = caller
                        .call_raw_cancellable(
                            GET_PROFILE_PHOTO_UPDATE,
                            request.encode_to_vec(),
                            Client::remaining_timeout_ms(&budget)?,
                            &token,
                        )
                        .await?;
                    let result = profile_photo_status(&request, owner, &bytes, previous.as_ref());
                    preflight(&budget, &token, check_cache()).await?;
                    Ok(result)
                })
                .await?;
            if !repair_queued && result.as_ref().is_ok_and(|(_, succeeded)| *succeeded) {
                // Even a bodyless success can be the first evidence of a gallery change.
                let change = p::Update {
                    change: Some(p::update::Change::ProfilePhotosChanged(
                        p::ProfilePhotosChanged { user_id: owner },
                    )),
                };
                let slots: Vec<_> = crate::preferences::affected(owner, &[change])
                    .into_iter()
                    .collect();
                crate::account_sync::retain_account(
                    generation,
                    &[],
                    &slots,
                    &tokio::runtime::Handle::current(),
                );
                repair_queued = true;
            }
            if attempt == 1 || manager.action_hint_revision() == revision {
                return result.map(|(response, _)| response);
            }
            // Compare only within this call. Never merge earlier disclosure into the reread.
            previous = result.ok().map(|(response, _)| response);
        }
        Err(invalid())
    }
}

fn profile_photo_status(
    request: &p::GetProfilePhotoUpdateRequest,
    owner: i64,
    bytes: &[u8],
    previous: Option<&p::GetProfilePhotoUpdateResponse>,
) -> Result<(p::GetProfilePhotoUpdateResponse, bool), TinkleError> {
    mutation_response::exact_fields(".tinkle.v1.GetProfilePhotoUpdateResponse", bytes)?;
    let response = p::GetProfilePhotoUpdateResponse::decode(bytes).map_err(|_| invalid())?;
    let status = response.photo_update.as_ref().ok_or_else(invalid)?;
    status.validate().map_err(|_| invalid())?;
    if request.request_id != status.request_id
        || previous
            .and_then(|r| r.photo_update.as_ref())
            .is_some_and(|old| !status.follows(old))
    {
        return Err(invalid());
    }
    if let Some(photo) = &response.photo {
        check_disclosed_photo(Some(owner), status, photo).map_err(|_| invalid())?;
        if previous
            .and_then(|r| r.photo.as_ref())
            .is_some_and(|old| !same_profile_photo(old, photo))
        {
            return Err(invalid());
        }
    }
    let succeeded = status.state == p::ProfilePhotoUpdateState::Succeeded as i32;
    Ok((response, succeeded))
}

/// Compare only jointly disclosed fields. A newer output set cannot replace the main.
fn same_profile_photo(old: &p::ProfilePhoto, new: &p::ProfilePhoto) -> bool {
    old.file_id == new.file_id
        && old.metadata == new.metadata
        && old.created_at == new.created_at
        && old
            .inline_preview
            .as_ref()
            .zip(new.inline_preview.as_ref())
            .is_none_or(|(a, b)| a == b)
        && match (old.representation_revision, new.representation_revision) {
            (Some(a), Some(b)) if b > a => true,
            (a, b) => a == b && old.thumbnail.zip(new.thumbnail).is_none_or(|(x, y)| x == y),
        }
}

status_query!(
    Stickers,
    get_asset_change,
    "StickersService",
    "GetAssetChange",
    p::GetAssetChangeRequest,
    p::GetAssetChangeResponse,
    asset_change,
    false,
    |r: &p::GetAssetChangeRequest| uuid(&r.request_id) && r.asset_id.is_none_or(|id| id > 0),
    |r: &p::GetAssetChangeRequest, s: &p::AssetChange| r.request_id == s.request_id
        && r.asset_id == s.asset_id
);
status_query!(
    Stickers,
    cancel_asset_change,
    "StickersService",
    "CancelAssetChange",
    p::CancelAssetChangeRequest,
    p::CancelAssetChangeResponse,
    asset_change,
    true,
    |r: &p::CancelAssetChangeRequest| uuid(&r.request_id) && r.asset_id.is_none_or(|id| id > 0),
    |r: &p::CancelAssetChangeRequest, s: &p::AssetChange| r.request_id == s.request_id
        && r.asset_id == s.asset_id
);

#[cfg(test)]
mod tests {
    use super::*;
    use crate::{enrollment::review_tests::fixture_store, session_review_tests::support, Storage};
    use std::{sync::Arc, time::Duration};
    use syntra_core::{
        proto::{frame, rpc_result::Outcome, Frame, RpcResult},
        secure_channel::{self, Mode, Secret32},
    };
    use tinkle_sdk_schema::methods::{accountservice::GET_SESSIONS, connectionservice::KEEP_ALIVE};
    use tinkle_sdk_storage::preferences::Value;

    struct Keys;
    impl secure_channel::KeyStore for Keys {
        fn lookup(&self, _: &secure_channel::Context) -> Result<Secret32, secure_channel::Error> {
            Ok(Secret32::new([9; 32]))
        }
    }

    #[tokio::test]
    async fn direct_profile_photo_get_repairs_gallery_only_after_scoped_success() {
        tokio::time::timeout(Duration::from_secs(8), async {
            let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
            let db = Arc::new(Storage::open_in_memory().unwrap());
            let mut enrollment = crate::Enrollment::new([9; 32], [8; 8], 1).unwrap();
            enrollment.active_user_id = Some(42);
            let client = Client::new_sqlite(
                support::config(listener.local_addr().unwrap()),
                crate::TrustSource::Returning {
                    trust: support::trust(),
                    enrollment,
                },
                db.clone(),
            );
            client.set_principal_user_id(42).await;
            let (store, active) = fixture_store(&client, 4_102_444_800).await;
            client.bind_enrollment_store(store.clone()).await.unwrap();
            client
                .retirement
                .bind(support::trust(), &active, store, false, false);
            client.arm_retirement_schedule().await;
            let (tx, mut reads) = tokio::sync::mpsc::channel(2);
            let server = async {
                let mut security = support::server_security();
                security.mode = Mode::Returning;
                security.store = Some(Arc::new(Keys));
                support::accept_with_security(
                    listener.accept().await.unwrap().0,
                    security,
                    move |rpc, _| {
                        let tx = tx.clone();
                        let session = active.session_id.clone();
                        async move {
                            let bytes = match rpc.method.as_str() {
                                GET_SESSIONS => p::GetSessionsResponse {
                                    sessions: vec![p::Session {
                                        id: session,
                                        current: true,
                                        ..Default::default()
                                    }],
                                }
                                .encode_to_vec(),
                                KEEP_ALIVE => p::KeepAliveResponse {
                                    sequence: p::KeepAliveRequest::decode(rpc.payload.as_slice())
                                        .unwrap()
                                        .sequence,
                                }
                                .encode_to_vec(),
                                GET_PROFILE_PHOTO_UPDATE => {
                                    let (reply, wait) = tokio::sync::oneshot::channel();
                                    tx.send((rpc.payload, reply)).await.unwrap();
                                    wait.await.unwrap()
                                }
                                other => panic!("unexpected RPC {other}"),
                            };
                            Frame {
                                body: Some(frame::Body::Result(RpcResult {
                                    outcome: Some(Outcome::Payload(bytes)),
                                })),
                                ..Default::default()
                            }
                        }
                    },
                )
                .await
                .unwrap()
            };
            let (connected, host) = tokio::join!(client.connect(), server);
            connected.unwrap();
            let stream = client.subscribe_session_state().await.unwrap();
            crate::session_review_tests::review(&stream).await;
            stream.stop();

            let generation = client.session_generation().unwrap();
            let profile = generation.profile.get().unwrap();
            let key = profile.account_digest();
            let snapshot = db.preference_snapshot("user:42", &key).unwrap();
            let gallery = Value {
                slot: 11,
                payload: vec![8, 7], // A gallery at revision 7 with no selection.
                gallery_revision: Some(7),
            };
            db.commit_preferences(&snapshot, "fixture", std::slice::from_ref(&gallery))
                .unwrap();

            let request = p::GetProfilePhotoUpdateRequest {
                request_id: "11111111-1111-4111-8111-111111111111".into(),
            };
            let pending = p::ProfilePhotoUpdate {
                request_id: request.request_id.clone(),
                state: p::ProfilePhotoUpdateState::Pending as i32,
                revision: 1,
                ..Default::default()
            };
            let succeeded = p::GetProfilePhotoUpdateResponse {
                photo_update: Some(p::ProfilePhotoUpdate {
                    state: p::ProfilePhotoUpdateState::Succeeded as i32,
                    revision: 2,
                    gallery_revision: 8,
                    reference_withheld: Some(true),
                    retain_until: Some(prost_types::Timestamp {
                        seconds: 4_102_444_800,
                        nanos: 0,
                    }),
                    ..pending.clone()
                }),
                photo: None,
            };
            let account = client.account();
            let pending = p::GetProfilePhotoUpdateResponse {
                photo_update: Some(pending),
                photo: None,
            };
            let disclosed = p::GetProfilePhotoUpdateResponse {
                photo_update: Some(p::ProfilePhotoUpdate {
                    reference_withheld: Some(false),
                    photo_id: Some(73),
                    ..succeeded.photo_update.clone().unwrap()
                }),
                photo: Some(p::ProfilePhoto {
                    user_id: 42,
                    photo_id: 73,
                    file_id: 9,
                    metadata: Some(p::ImageMetadata {
                        width: 4,
                        height: 2,
                        format: 1,
                        validation: Some(p::MediaValidation {
                            profile: 1,
                            version: 1,
                        }),
                        ..Default::default()
                    }),
                    thumbnail: Some(p::Thumbnail {
                        file_id: 10,
                        width: 2,
                        height: 1,
                    }),
                    created_at: Some(prost_types::Timestamp {
                        seconds: 2_000_000_000,
                        nanos: 0,
                    }),
                    representation_revision: Some(1),
                    ..Default::default()
                }),
            };
            let mut wrong_owner = disclosed.clone();
            wrong_owner.photo.as_mut().unwrap().user_id = 43;
            let mut missing_metadata = disclosed.clone();
            missing_metadata.photo.as_mut().unwrap().metadata = None;
            let mut bad_thumbnail = disclosed.clone();
            // Positive dimensions and a distinct file ID are not enough: the image is 2:1.
            let body = bad_thumbnail.photo.as_mut().unwrap();
            body.thumbnail.as_mut().unwrap().height = 2;
            let mut animated = disclosed.clone();
            let metadata = animated.photo.as_mut().unwrap().metadata.as_mut().unwrap();
            metadata.format = 2;
            metadata.animated = true;
            let mut wrong_profile = disclosed.clone();
            let body = wrong_profile.photo.as_mut().unwrap();
            let metadata = body.metadata.as_mut().unwrap();
            metadata.validation.as_mut().unwrap().profile = 2;
            let mut bad_preview = disclosed.clone();
            bad_preview.photo.as_mut().unwrap().inline_preview = Some(p::InlinePreview {
                width: 1,
                height: 1,
                jpeg: vec![0xff].into(),
            });
            let mut bad_timestamp = disclosed.clone();
            let body = bad_timestamp.photo.as_mut().unwrap();
            body.created_at.as_mut().unwrap().seconds = 0;
            let mut missing_timestamp = disclosed.clone();
            missing_timestamp.photo.as_mut().unwrap().created_at = None;
            let mut same_ids = disclosed.clone();
            let body = same_ids.photo.as_mut().unwrap();
            body.file_id = body.photo_id;
            for (wire, expected, repairs) in [
                (pending.encode_to_vec(), Some(&pending), false),
                (succeeded.encode_to_vec().repeat(2), None, false),
                (wrong_owner.encode_to_vec(), None, false),
                (missing_metadata.encode_to_vec(), None, false),
                (bad_thumbnail.encode_to_vec(), None, false),
                (animated.encode_to_vec(), None, false),
                (wrong_profile.encode_to_vec(), None, false),
                (bad_preview.encode_to_vec(), None, false),
                (bad_timestamp.encode_to_vec(), None, false),
                (missing_timestamp.encode_to_vec(), None, false),
                (same_ids.encode_to_vec(), None, false),
                (succeeded.encode_to_vec(), Some(&succeeded), true),
                (disclosed.encode_to_vec(), Some(&disclosed), true),
            ] {
                let answer = async {
                    let (payload, reply) = reads.recv().await.unwrap();
                    assert_eq!(payload, request.encode_to_vec());
                    reply.send(wire).unwrap();
                };
                let (result, ()) = tokio::join!(
                    account.get_profile_photo_update(request.clone(), None),
                    answer
                );
                match expected {
                    Some(response) => assert_eq!(&result.unwrap(), response),
                    None => assert!(matches!(result, Err(TinkleError::Codec(_)))),
                }
                profile.withdrawals.ready().await.unwrap();
                let local = account.local_owner_photo_gallery(42).await.unwrap();
                if repairs {
                    assert!(local.is_none());
                    let snapshot = db.preference_snapshot("user:42", &key).unwrap();
                    db.commit_preferences(&snapshot, "fixture", std::slice::from_ref(&gallery))
                        .unwrap();
                } else {
                    assert_eq!(local.unwrap().value.revision, 7);
                }
            }

            let mut processing = pending.clone();
            let status = processing.photo_update.as_mut().unwrap();
            status.state = p::ProfilePhotoUpdateState::Processing as i32;
            status.revision = 2;
            let mut later_pending = pending.clone();
            later_pending.photo_update.as_mut().unwrap().revision = 3;
            let mut failed = pending.clone();
            let status = failed.photo_update.as_mut().unwrap();
            status.state = p::ProfilePhotoUpdateState::Failed as i32;
            status.revision = 3;
            status.failure = p::ProfilePhotoUpdateFailure::InvalidMedia as i32;
            status.retain_until = succeeded.photo_update.as_ref().unwrap().retain_until;
            let mut other_failure = failed.clone();
            other_failure.photo_update.as_mut().unwrap().failure =
                p::ProfilePhotoUpdateFailure::Precondition as i32;
            let mut other_deadline = succeeded.clone();
            let status = other_deadline.photo_update.as_mut().unwrap();
            status.retain_until.as_mut().unwrap().seconds += 1;
            let mut other_commit = succeeded.clone();
            other_commit.photo_update.as_mut().unwrap().gallery_revision += 1;
            let mut later_success = succeeded.clone();
            later_success.photo_update.as_mut().unwrap().revision += 1;
            let mut receipt = disclosed.clone();
            receipt.photo = None;
            let mut other_id = receipt.clone();
            other_id.photo_update.as_mut().unwrap().photo_id = Some(74);
            let mut other_main = disclosed.clone();
            other_main.photo.as_mut().unwrap().file_id = 11;
            let mut enriched = disclosed.clone();
            enriched.photo.as_mut().unwrap().representation_revision = Some(2);
            let mut original = disclosed.clone();
            original.photo.as_mut().unwrap().thumbnail = None;
            let mut other_thumbnail = disclosed.clone();
            let body = other_thumbnail.photo.as_mut().unwrap();
            body.thumbnail.as_mut().unwrap().file_id = 12;
            let mut frozen = original.clone();
            frozen.photo.as_mut().unwrap().representation_revision = None;
            let missing = p::GetProfilePhotoUpdateResponse::default();

            // Hold the first reply until a concurrent hint demands the same UUID again.
            let manager = client.live_mgr().await.unwrap();
            for (first, second, accepted, repairs) in [
                (&processing, &pending, false, false),
                (&processing, &later_pending, false, false),
                (&pending, &processing, true, false),
                (&processing, &processing, true, false),
                (&processing, &disclosed, false, false),
                (&processing, &failed, true, false),
                (&failed, &other_failure, false, false),
                (&failed, &later_success, false, false),
                (&pending, &disclosed, true, true),
                (&disclosed, &pending, false, true),
                (&disclosed, &missing, false, true),
                (&disclosed, &wrong_owner, false, true),
                (&disclosed, &later_success, false, true),
                (&disclosed, &other_deadline, false, true),
                (&disclosed, &other_commit, false, true),
                (&disclosed, &other_id, false, true),
                (&disclosed, &other_main, false, true),
                (&disclosed, &other_thumbnail, false, true),
                (&frozen, &enriched, false, true),
                (&enriched, &disclosed, false, true),
                (&original, &enriched, true, true),
                (&disclosed, &original, true, true),
                (&disclosed, &receipt, true, true),
                (&disclosed, &succeeded, true, true),
                (&succeeded, &disclosed, true, true),
            ] {
                let [users, settings] = generation.account_updates.revision();
                let answer = async {
                    let (payload, reply) = reads.recv().await.unwrap();
                    assert_eq!(payload, request.encode_to_vec());
                    manager.mark_action_hint();
                    reply.send(first.encode_to_vec()).unwrap();
                    let (payload, reply) = reads.recv().await.unwrap();
                    assert_eq!(payload, request.encode_to_vec());
                    reply.send(second.encode_to_vec()).unwrap();
                };
                let (result, ()) = tokio::join!(
                    account.get_profile_photo_update(request.clone(), None),
                    answer
                );
                if accepted {
                    assert_eq!(&result.unwrap(), second);
                } else {
                    assert!(
                        matches!(result, Err(TinkleError::Codec(_))),
                        "{first:?} -> {second:?}"
                    );
                }
                assert_eq!(
                    generation.account_updates.revision(),
                    [users, settings + u64::from(repairs)]
                );
            }
            profile.withdrawals.ready().await.unwrap();
            assert!(account
                .local_owner_photo_gallery(42)
                .await
                .unwrap()
                .is_none());

            // Wiping the same principal must fence a held success, not let it
            // enqueue work on the recreated cache or return its disclosed body.
            let before = generation.account_updates.revision();
            let held = async {
                let (payload, reply) = reads.recv().await.unwrap();
                assert_eq!(payload, request.encode_to_vec());
                db.clear_principal("user:42").unwrap();
                reply.send(disclosed.encode_to_vec()).unwrap();
            };
            let (result, ()) = tokio::join!(
                account.get_profile_photo_update(request.clone(), None),
                held
            );
            assert!(result.is_err());
            assert_eq!(generation.account_updates.revision(), before);
            assert!(reads.is_empty());
            assert!(client.sending().jobs().await.unwrap().is_empty());
            client.close().await;
            host.close().await;
        })
        .await
        .unwrap();
    }
}
