//! Single-attempt unary services. Private projections stay scoped to the originating
//! Returning connection; they never enter shared caches, journals or retry queues.
use crate::{services::call_typed, Account, Channels, Client, Messages, TinkleError};
use prost::Message;
use std::sync::Arc;
use tinkle_sdk_schema::{methods, proto as p};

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
    let result = call_typed(&caller, path, req, 30_000).await?;
    let entries = updates(&result);
    let dialog_fallback = entries.is_empty()
        && matches!(
            path,
            methods::messagesservice::SET_DIALOG_PIN
                | methods::messagesservice::MOVE_DIALOG_TO_SPACE
                | methods::messagesservice::SET_DRAFT
        );
    if !entries.is_empty() || dialog_fallback {
        // Hints go only to the original generation's managers. A hint is never
        // permission to replay the mutation, hydrate its body, or move a cursor.
        caller.invalidate_publication_viewers(entries).await;
        let mgr = caller.live_mgr().await?;
        caller.transfer_application_fence()?;
        if revision == generation.source_revision {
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
            if hints.sessions {
                caller.session_state.dirty(Some(generation.clone()));
            }
            if hints.actions {
                mgr.mark_action_hint();
            }
            if hints.journal {
                mgr.demand_tracked().await;
            } else {
                mgr.demand_named(hints.targets).await;
            }
        }
    }
    caller.transfer_application_fence()?;
    if !Arc::ptr_eq(&client.session_generation()?, &generation) {
        return Err(TinkleError::NotConnected(
            "service connection retired".into(),
        ));
    }
    Ok(result)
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

macro_rules! impl_services {
    ($( $service:ident $module:ident $family:ident $get:ident {
        $( $constant:ident $wire:ident $req:ident $resp:ident $route:ident $(($name:ident $ffi:ident))?; )*
    })*) => { $($($(
        impl $family<'_> {
            #[doc = concat!("Call `", stringify!($service), "/", stringify!($wire), "` once. A lost reply is not rollback.")]
            pub async fn $name(&self, request: p::$req) -> Result<p::$resp, TinkleError> {
                validate!($wire, request);
                invoke(self.client, methods::$module::$constant, &request,true,|_r: &p::$resp| tinkle_sdk_schema::tinkle_response_updates!($resp,_r)).await
            }
        }
    )?)*)* };
}
tinkle_sdk_schema::tinkle_rpc_catalog!(impl_services);
