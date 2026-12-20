//! Single-attempt unary services. Private projections stay scoped to the originating
//! Returning connection; they never enter shared caches, journals or retry queues.
use crate::{
    liveness::LiveGeneration, services::call_typed, Account, Channels, Client, Messages,
    TinkleError,
};
use prost::Message;
use std::borrow::Cow;
use std::sync::Arc;
use tinkle_sdk_schema::{methods, proto as p};

pub(crate) mod mutation_response;

macro_rules! facades {
    ($($name:ident: $get:ident),+) => {$(
        pub struct $name<'a> { pub(crate) client: &'a Client }
        impl Client {
            pub fn $get(&self) -> $name<'_> { $name { client: self } }
        }
    )+};
}
facades!(Analytics: analytics, Boosts: boosts, Bots: bots, Calls: calls,
    Contacts: contacts, Help: help, Payments: payments, Social: social);

pub(crate) async fn invoke<Req: Message, Resp: Message + Default>(
    client: &Client,
    path: &str,
    req: &Req,
    require_returning: bool,
    updates: fn(&Resp) -> &[p::Update],
) -> Result<Resp, TinkleError> {
    invoke_with_updates(client, path, req, require_returning, |r| {
        Cow::Borrowed(updates(r))
    })
    .await
}

async fn invoke_with_updates<Req: Message, Resp: Message + Default>(
    client: &Client,
    path: &str,
    req: &Req,
    require_returning: bool,
    updates: impl FnOnce(&Resp) -> Cow<'_, [p::Update]>,
) -> Result<Resp, TinkleError> {
    if require_returning && req.encoded_len() > methods::UNARY_REQUEST_LIMIT {
        return Err(TinkleError::Codec("request exceeds service budget".into()));
    }
    let generation = match client.session_generation() {
        Ok(generation) => generation,
        Err(_) if !require_returning => return call_typed(client, path, req, 30_000).await,
        Err(e) => return Err(e),
    };
    if client
        .bound_send_generation()
        .is_some_and(|bound| !Arc::ptr_eq(&bound, &generation))
    {
        return Err(TinkleError::NotConnected(
            "service connection retired".into(),
        ));
    }
    let (epoch, revision) = client.transfer_application_fence()?;
    let caller = client
        .for_application_scope(epoch, revision)
        .for_session_generation(generation.clone());
    let _producer = caller.account_producer()?;
    let message_scope = caller.message_update_scope().await?;
    let mut negatives = Vec::new();
    let result =
        crate::services::call_with_withdrawals(&caller, path, req, 30_000, &mut negatives).await;
    let result = match result {
        Ok(reply) => reply,
        Err(error) => {
            if !negatives.is_empty() && check_domain(&caller, &generation).is_ok() {
                generation.activity.withdraw(&negatives);
                if let Ok(mgr) = caller.live_mgr().await {
                    caller
                        .apply_message_updates(message_scope, &negatives, &mgr)
                        .await;
                }
            }
            return Err(error);
        }
    };
    let entries = updates(&result);
    if !entries.is_empty() {
        if let Ok(mgr) = caller.live_mgr().await {
            caller
                .apply_message_updates(message_scope, &entries, &mgr)
                .await;
        }
    }
    route_hints(&caller, &generation, Reply::Ordinary(path), &entries).await?;
    drop(entries);
    caller.transfer_application_fence()?;
    if !Arc::ptr_eq(&client.session_generation()?, &generation) {
        return Err(TinkleError::NotConnected(
            "service connection retired".into(),
        ));
    }
    Ok(result)
}

/// Keep the three-second command budget and the commit result independent of review I/O.
pub(crate) async fn session_command<Req: Message, Resp: Message + Default>(
    client: &Client,
    path: &str,
    req: &Req,
    updates: fn(&Resp) -> &[p::Update],
) -> Result<Resp, TinkleError> {
    let (epoch, revision) = client.transfer_application_fence()?;
    let retired = || TinkleError::NotConnected("session command scope changed".into());
    let generation = client.session_state.generation().ok_or_else(retired)?;
    // Revocations retain base transport admission; only Returning can drive review.
    if client
        .bound_transfer_generation()
        .is_some_and(|g| !Arc::ptr_eq(g, &generation))
        || generation.source_revision != revision
        || (generation.returning && !client.session_state.active_on(&generation))
        || (!generation.returning && path == methods::accountservice::CONFIRM_SESSION)
    {
        return Err(retired());
    }
    let caller = client
        .for_application_scope(epoch, revision)
        .for_session_generation(generation.clone());
    let _producer = caller.account_producer()?;
    let review = caller.session_state.begin_command(&caller, &generation);
    let result = call_typed(&caller, path, req, 3_000)
        .await
        .map_err(|mut error| {
            if let TinkleError::Syntra(syntra_core::SyntraError::Rpc { message, .. }) = &mut error {
                *message = "session command failed".into();
            }
            error
        })?;
    // Fence concurrent reads before any further await, even with no session hint.
    drop(review);
    // Socket closure alone cannot undo a commit. Never deliver it into a replacement scope.
    if caller.session_state.active_on(&generation) {
        let entries = updates(&result);
        // Failure to find the original live manager is not failure of the command.
        let _ = route_hints(&caller, &generation, Reply::SessionCommand, entries).await;
    }
    caller.transfer_application_fence()?;
    if !caller.session_state.accepts_command_reply(&generation) {
        return Err(retired());
    }
    Ok(result)
}

enum Reply<'a> {
    Ordinary(&'a str),
    SessionCommand,
    Domain,
}

/// Alternate account writers settle account state themselves, not through this router.
pub(crate) async fn route_domain_hints(
    caller: &Client,
    generation: &Arc<LiveGeneration>,
    entries: &[p::Update],
) -> Result<(), TinkleError> {
    check_domain(caller, generation)?;
    generation.activity.withdraw(entries);
    route_hints(caller, generation, Reply::Domain, entries).await
}

fn check_domain(caller: &Client, generation: &Arc<LiveGeneration>) -> Result<(), TinkleError> {
    let (_, revision) = caller.transfer_application_fence()?;
    if revision != generation.source_revision
        || !caller.session_state.active_on(generation)
        || !Arc::ptr_eq(&caller.session_generation()?, generation)
        || caller
            .bound_transfer_generation()
            .is_none_or(|g| !Arc::ptr_eq(g, generation))
    {
        return Err(TinkleError::NotConnected("reply connection retired".into()));
    }
    Ok(())
}

/// Message mutations already withdrew transient activity before filtering an invalid receipt.
pub(crate) async fn route_message_hints(
    caller: &Client,
    generation: &Arc<LiveGeneration>,
    entries: &[p::Update],
) -> Result<(), TinkleError> {
    check_domain(caller, generation)?;
    route_hints(caller, generation, Reply::Domain, entries).await
}

/// Hints only target the original managers; they never settle a mutation or move a cursor.
async fn route_hints(
    caller: &Client,
    generation: &Arc<LiveGeneration>,
    reply: Reply<'_>,
    entries: &[p::Update],
) -> Result<(), TinkleError> {
    let dialog_fallback = entries.is_empty()
        && matches!(
            reply,
            Reply::Ordinary(
                methods::messagesservice::SET_DIALOG_PIN
                    | methods::messagesservice::MOVE_DIALOG_TO_SPACE
                    | methods::messagesservice::SET_DRAFT
            )
        );
    if !entries.is_empty() || dialog_fallback {
        caller.invalidate_publication_viewers(entries).await;
        let mgr = caller.live_mgr().await?;
        let (epoch, revision) = caller.transfer_application_fence()?;
        if revision == generation.source_revision
            && (matches!(reply, Reply::Ordinary(_)) || caller.session_state.active_on(generation))
        {
            // Ordinary user carriers route these before publishing their sidecars.
            if !matches!(reply, Reply::Domain)
                && !matches!(reply, Reply::Ordinary(path) if crate::directory::carriers::owns(path))
            {
                generation.profile_hint(entries);
            }
            if let Some(calls) = &mgr.calls {
                calls.apply(entries, epoch, revision);
            }
            let hints = crate::response_updates::hints(entries);
            if (hints.dialogs || dialog_fallback)
                && mgr
                    .calls
                    .as_ref()
                    .is_some_and(|c| c.current(epoch, revision))
            {
                generation.dialogs.hint(&hints.removed);
            }
            if hints.config {
                generation.cloud.hint();
            }
            // Session commands already request a review on every exit, even without hints.
            if hints.sessions && matches!(reply, Reply::Ordinary(_)) {
                caller.session_state.dirty(Some(generation.clone()));
            }
            if hints.actions {
                mgr.mark_action_hint();
            }
            if hints.journal {
                mgr.demand_tracked().await;
            } else if !hints.targets.is_empty() {
                mgr.demand_named(hints.targets).await;
            }
        }
    }
    Ok(())
}

macro_rules! validate {
    (SetDraft, $r:ident) => {{
        crate::services::validate_target($r.target.as_ref())?;
        match ($r.expected_dialog_id, $r.expected_draft_revision) {
            (None, None) | (Some(1..), Some(0..)) => (),
            _ => return Err(TinkleError::Codec("invalid draft revision pair".into())),
        }
        if let Some(draft) = &$r.draft {
            crate::services::entities(&draft.message, &draft.entities)?;
        }
    }};
    (SetDialogPin, $r:ident) => {
        crate::services::validate_target($r.target.as_ref())?
    };
    (MoveDialogToSpace, $r:ident) => {{
        crate::services::validate_target($r.target.as_ref())?;
        if $r.space_id < 0 {
            return Err(TinkleError::Codec("invalid destination space".into()));
        }
    }};
    ($other:ident, $r:ident) => {};
}

// The compatibility facade must route both lists without changing the returned protobuf.
macro_rules! response_entries {
    (DeleteChannelMessagesResponse, $r:ident) => {{
        let nested = $r.affected.iter().flat_map(|a| &a.updates);
        Cow::Owned($r.updates.iter().chain(nested).cloned().collect())
    }};
    ($resp:ident, $r:ident) => {
        Cow::Borrowed(tinkle_sdk_schema::tinkle_response_updates!($resp, $r))
    };
}

macro_rules! impl_services {
    ($( $service:ident $module:ident $family:ident $get:ident {
        $( $constant:ident $wire:ident $req:ident $resp:ident $route:ident $(($name:ident $ffi:ident))?; )*
    })*) => { $($($(
        impl $family<'_> {
            #[doc = concat!("Call `", stringify!($service), "/", stringify!($wire), "` once. A lost reply is not rollback.")]
            pub async fn $name(&self, request: p::$req) -> Result<p::$resp, TinkleError> {
                validate!($wire, request);
                invoke_with_updates(self.client, methods::$module::$constant, &request,true,|_r: &p::$resp| response_entries!($resp,_r)).await
            }
        }
    )?)*)* };
}
tinkle_sdk_schema::tinkle_rpc_catalog!(impl_services);
