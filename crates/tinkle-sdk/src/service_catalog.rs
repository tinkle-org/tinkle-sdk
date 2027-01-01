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

/// Nested typed calls must use the same proof as the original command reservation.
pub(crate) struct CommandCache {
    owner: i64,
    proof: tinkle_sdk_storage::DialogCacheFence,
    pub(crate) history_progress: Option<Option<u64>>,
}

impl Client {
    pub(crate) fn with_command_cache(
        &self,
        owner: i64,
        proof: tinkle_sdk_storage::DialogCacheFence,
        history_progress: Option<Option<u64>>,
    ) -> Self {
        let mut caller = self.background_clone();
        caller.command_cache = Some(Arc::new(CommandCache {
            owner,
            proof,
            history_progress,
        }));
        caller
    }

    async fn check_command_cache(&self, cache: Option<(i64, u64)>) -> Result<(), TinkleError> {
        if let Some((owner, incarnation)) = cache {
            if self.dialog_incarnation(owner).await? != Some(incarnation) {
                return Err(crate::cache_read::closed());
            }
        }
        Ok(())
    }
}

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
    // These commands capture the original proof and handle their own siblings.
    // Do not add another unfenced wait after checking a private snapshot.
    if matches!(
        path,
        methods::messagesservice::GET_SCHEDULED_MESSAGES
            | methods::messagesservice::CANCEL_SCHEDULED_MESSAGES
    ) || crate::sending::direct::rooms::owns(path)
        || crate::sending::direct::stickers::owns(path)
    {
        return call_typed(client, path, req, 30_000).await;
    }
    invoke_with_updates(
        client,
        path,
        req,
        require_returning,
        |r| Cow::Borrowed(updates(r)),
        |_, _| true,
    )
    .await
}

async fn invoke_with_updates<Req: Message, Resp: Message + Default>(
    client: &Client,
    path: &str,
    req: &Req,
    require_returning: bool,
    updates: impl FnOnce(&Resp) -> Cow<'_, [p::Update]>,
    valid_receipt: fn(&Req, &Resp) -> bool,
) -> Result<Resp, TinkleError> {
    if require_returning && req.encoded_len() > methods::UNARY_REQUEST_LIMIT {
        return Err(TinkleError::Codec("request exceeds service budget".into()));
    }
    // The direct owner already captures the original proof and consumes both
    // receipt and siblings. Do not acquire a second scope around that call.
    if methods::is_boost_snapshot(path) {
        return call_typed(client, path, req, 30_000).await;
    }
    if matches!(
        path,
        methods::helpservice::GET_USER_INFO | methods::helpservice::EDIT_USER_INFO
    ) {
        return call_typed(client, path, req, 30_000).await;
    }
    if methods::is_billing_operation(path) || methods::is_direct_call_command(path) {
        return call_typed(client, path, req, 30_000).await;
    }
    if methods::is_call_control(path) {
        return call_typed(client, path, req, 30_000).await;
    }
    if methods::is_bot_setting(path)
        || crate::publications::owns(path)
        || methods::is_social_edit(path)
    {
        return call_typed(client, path, req, 30_000).await;
    }
    if methods::is_channel_command(path) {
        return call_typed(client, path, req, 30_000).await;
    }
    let generation = match client.session_generation() {
        Ok(generation) => generation,
        Err(_) if !require_returning && client.bound_transfer_generation().is_none() => {
            return call_typed(client, path, req, 30_000).await
        }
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
    let message_scope = if let Some(origin) = &caller.command_cache {
        caller
            .check_command_cache(Some((origin.owner, origin.proof.incarnation())))
            .await?;
        caller.check_read_owner(origin.owner)?;
        Some((origin.owner, origin.proof.clone()))
    } else {
        caller.message_update_scope().await?
    };
    // Account replies must not wait behind their own asynchronous withdrawal writer.
    let cache = message_scope.as_ref().and_then(|(owner, proof)| {
        (path.starts_with("/tinkle.v1.MessagesService/")
            || path.starts_with("/tinkle.v1.ChannelsService/"))
        .then_some((*owner, proof.incarnation()))
    });
    let mut negatives = Vec::new();
    let result = Box::pin(crate::services::call_with_withdrawals(
        &caller,
        path,
        req,
        30_000,
        &mut negatives,
    ))
    .await;
    // Structural validation already checked the original wire. A contradictory
    // count must take the same withdrawal-only path, before routing any bodies.
    let result = result.and_then(|reply: Resp| {
        if !valid_receipt(req, &reply) {
            negatives = mutation_response::channel_negatives(path, &reply.encode_to_vec());
            return Err(TinkleError::Codec(
                "invalid channel deletion receipt".into(),
            ));
        }
        Ok(reply)
    });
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
    // A held response cannot schedule work or deliver a receipt into a reopened cache.
    caller.check_command_cache(cache).await?;
    let entries = updates(&result);
    if !entries.is_empty() {
        // Settle the validated identity before reconciliation can wait on sibling work.
        caller
            .apply_sender_receipts(message_scope.as_ref(), &entries)
            .await;
        if let Ok(mgr) = caller.live_mgr().await {
            caller
                .apply_message_updates(message_scope, &entries, &mgr)
                .await;
        }
    }
    route_hints(&caller, &generation, Reply::Ordinary(path), &entries).await?;
    drop(entries);
    caller.check_command_cache(cache).await?;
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

/// Durable commands have no authority over sibling bodies on a rejected receipt.
/// Retain independent withdrawals on the original enrollment before any waits.
#[cfg(tinkle_async_actions)]
pub(crate) async fn route_action_reply(
    caller: &Client,
    (owner, proof): (i64, tinkle_sdk_storage::DialogCacheFence),
    mut entries: Vec<p::Update>,
    valid: bool,
) -> Result<(), TinkleError> {
    use p::update::Change;
    let generation = caller
        .bound_transfer_generation()
        .ok_or_else(|| TinkleError::NotConnected("missing action connection".into()))?;
    check_domain(caller, generation)?;
    // Reject malformed selectors before even transient activity or broad account
    // invalidation. Message and call projections perform their own deeper checks.
    entries.retain(|entry| crate::response_updates::valid_action_sibling(owner, entry));
    if !valid {
        entries.retain(|entry| {
            !matches!(
                entry.change,
                Some(
                    Change::MessageAdded(_)
                        | Change::MessageEdited(_)
                        | Change::PollChanged(_)
                        | Change::MessageReactionsChanged(_)
                )
            )
        });
    }
    if entries.is_empty() {
        return Ok(());
    }
    let account = crate::preferences::reply_account_hints(caller, owner, &entries);
    let messages = async {
        let manager = caller.live_mgr().await?;
        check_domain(caller, generation)?;
        caller
            .apply_message_updates(Some((owner, proof)), &entries, &manager)
            .await;
        Ok::<_, TinkleError>(())
    };
    // Failure to publish a sibling cannot change the private operation decision.
    let _ = tokio::join!(biased; Box::pin(account), Box::pin(messages));
    check_domain(caller, generation)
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

/// The retained reaction writer has already checked the receipt and handled sidecars.
pub(crate) async fn route_reaction_hints(
    caller: &Client,
    generation: &Arc<LiveGeneration>,
    entries: &[p::Update],
) -> Result<(), TinkleError> {
    check_domain(caller, generation)?;
    route_hints(
        caller,
        generation,
        Reply::Ordinary(methods::messagesservice::SEND_REACTION),
        entries,
    )
    .await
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
    (DeleteChannelMessages, $r:ident) => {{
        if $r.channel_id <= 0
            || !(1..=tinkle_sdk_schema::MAX_MESSAGE_IDS_PER_REQUEST).contains(&$r.message_ids.len())
            || $r.message_ids.iter().any(|&id| id <= 0)
        {
            return Err(TinkleError::Codec(
                "invalid channel deletion selection".into(),
            ));
        }
    }};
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

fn valid_channel_deletion(
    request: &p::DeleteChannelMessagesRequest,
    reply: &p::DeleteChannelMessagesResponse,
) -> bool {
    let selected = request
        .message_ids
        .iter()
        .collect::<std::collections::HashSet<_>>();
    reply.affected.as_ref().is_some_and(|affected| {
        usize::try_from(affected.deleted_count).is_ok_and(|n| n <= selected.len())
    })
}

macro_rules! receipt_check {
    (DeleteChannelMessages) => {
        valid_channel_deletion
    };
    ($other:ident) => {
        |_, _| true
    };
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
                invoke_with_updates(self.client, methods::$module::$constant, &request, true,
                    |_r: &p::$resp| response_entries!($resp, _r), receipt_check!($wire)).await
            }
        }
    )?)*)* };
}
tinkle_sdk_schema::tinkle_rpc_catalog!(impl_services);
