//! Canonical RPC identifiers and client ownership. Inventory membership is not admission.
//! The catalog pairs the pinned descriptor's paths and payloads with reviewed routes.

/// Byte ceiling for ordinary typed unary requests and their mobile adapters.
pub const UNARY_REQUEST_LIMIT: usize = 256 * 1024;

#[derive(Debug, Copy, Clone, Eq, PartialEq)]
pub enum Route {
    /// Single-attempt, generation-bound, named Rust and mobile adapter.
    Unary,
    /// Existing domain-specific typed facade.
    Facade,
    /// Connection, enrollment, account, bot sessions, push or file manager workflow.
    Managed,
    /// Retained action submission, status or cancellation workflow.
    Durable,
    /// A server-streaming method, not a unary method.
    Stream,
    /// No safe typed device-client workflow.
    Unavailable,
}

/// Descriptor type names retain their wire spelling (including acronyms).
#[derive(Debug, Copy, Clone, Eq, PartialEq)]
pub struct MethodInfo {
    pub path: &'static str,
    pub input_type: &'static str,
    pub output_type: &'static str,
    pub server_streaming: bool,
    pub route: Route,
}

// ALL_METHODS historically returns the short *Rust* type name, not protobuf spelling.
macro_rules! prost_name {
    (SetHistoryTTLRequest) => {
        "SetHistoryTtlRequest"
    };
    (SetHistoryTTLResponse) => {
        "SetHistoryTtlResponse"
    };
    ($ty:ident) => {
        stringify!($ty)
    };
}

macro_rules! inventory {
    ($( $service:ident $module:ident $family:ident $getter:ident {
        $( $constant:ident $wire:ident $req:ident $resp:ident $route:ident $(($name:ident $ffi:ident))?; )*
    })*) => {
        $(pub mod $module {
            $(pub const $constant: &str = concat!("/tinkle.v1.", stringify!($service), "/", stringify!($wire));)*
        })*

        /// Paths and short prost type names, preserving the original public tuple API.
        pub const ALL_METHODS: &[(&str, &str, &str)] = &[$($(($module::$constant, prost_name!($req), prost_name!($resp)),)*)*];

        pub const RPC_INVENTORY: &[MethodInfo] = &[$($(MethodInfo {
            path: $module::$constant,
            input_type: concat!(".tinkle.v1.", stringify!($req)),
            output_type: concat!(".tinkle.v1.", stringify!($resp)),
            server_streaming: matches!(Route::$route, Route::Stream),
            route: Route::$route,
        },)*)*];

        /// Which surface owns a canonical RPC, or `None` for an unknown path.
        pub fn route(path: &str) -> Option<Route> {
            match path {
                $($($module::$constant => Some(Route::$route),)*)*
                _ => None,
            }
        }
    };
}
crate::tinkle_rpc_catalog!(inventory);

/// Single-attempt channel management requests and their full readback need the original
/// wire, before any named adapter can merge selectors or normalize defaults.
pub fn is_channel_command(path: &str) -> bool {
    use channelsservice::*;
    matches!(
        path,
        CREATE_CHANNEL
            | GET_FULL_CHANNEL
            | UPDATE_USERNAME
            | TOGGLE_USERNAME
            | DELETE_CHANNEL
            | EDIT_ADMIN
            | EDIT_BANNED
            | DELETE_PARTICIPANT_HISTORY
            | JOIN_CHANNEL
            | LEAVE_CHANNEL
            | INVITE_TO_CHANNEL
            | TOGGLE_PARTICIPANTS_HIDDEN
            | TOGGLE_PRE_HISTORY_HIDDEN
            | EDIT_TITLE
            | TOGGLE_SLOW_MODE
            | TOGGLE_JOIN_REQUEST
            | HIDE_JOIN_REQUEST
            | HIDE_ALL_JOIN_REQUESTS
    )
}

/// Human settings and consent. Runtime session management has a different owner.
pub fn is_bot_setting(path: &str) -> bool {
    use botsservice::*;
    matches!(
        path,
        SET_COMMANDS
            | CLEAR_COMMANDS
            | GET_COMMANDS
            | SET_LAUNCH_TARGET
            | GET_LAUNCH_TARGET
            | SET_REQUESTED_GROUP_SCOPES
            | SET_REQUESTED_BROADCAST_SCOPES
            | UPDATE_BOT_PROFILE
            | GET_BOT_PROFILE
            | SET_USERNAME_ACTIVE
            | SET_USERNAME_ORDER
            | LIST_OWNED_BOTS
            | ALLOW_MESSAGES_FROM
            | CAN_MESSAGE_ME
    )
}

/// Edits to existing publications use a different journal from first publication.
pub fn is_social_edit(path: &str) -> bool {
    use socialservice::*;
    matches!(
        path,
        EDIT_DAILY
            | DELETE_DAILY
            | MARK_DAILY_SEEN
            | EDIT_POST
            | DELETE_POST
            | SET_POST_LIKE
            | SAVE_DAILY_AS_POST
    )
}

/// The assignment receipt and independently authorized policy, inventory and room reads.
pub fn is_boost_snapshot(path: &str) -> bool {
    use boostsservice::*;
    matches!(
        path,
        APPLY_BOOSTS
            | GET_MY_BOOSTS
            | GET_BOOST_STATUS
            | GET_BOOST_CONFIGURATION
            | LIST_BOOSTS
            | GET_USER_BOOSTS
    )
}

/// An existing invoice or opaque handle does not admit a provider operation.
/// This does not restrict keyed recovery or native store verification.
pub fn requires_invoice_provider(path: &str) -> bool {
    use paymentsservice::*;
    matches!(
        path,
        GET_PAYMENT_FORM | VALIDATE_PAYMENT_DETAILS | SUBMIT_PAYMENT
    )
}

/// Private ledger operations and their readbacks. Provider submission is separate.
pub fn is_billing_operation(path: &str) -> bool {
    use paymentsservice::*;
    matches!(
        path,
        CREATE_INVOICE
            | CLAIM_STORE_CHECKOUT
            | CREATE_REFUND
            | VERIFY_STORE_PURCHASE
            | GET_MY_ENTITLEMENTS
            | GET_INVOICE
            | GET_PAYMENT_RECEIPT
            | GET_PAYMENT
            | GET_REFUND
    )
}

pub fn is_direct_call_command(path: &str) -> bool {
    use callsservice::*;
    matches!(
        path,
        START_CALL
            | ACCEPT_CALL
            | DECLINE_CALL
            | CANCEL_CALL
            | END_CALL
            | RESTART_CALL_CONNECTION
            | REPORT_CALL_CONNECTION_STATE
            | SET_CALL_MEDIA_STATE
    )
}

/// Call controls and their presentation and history readbacks. EndGroupCall is desktop-only.
pub fn is_call_control(path: &str) -> bool {
    use callsservice::*;
    matches!(
        path,
        CREATE_GROUP_CALL
            | JOIN_GROUP_CALL
            | LEAVE_GROUP_CALL
            | START_SCHEDULED_GROUP_CALL
            | CANCEL_SCHEDULED_GROUP_CALL
            | SET_GROUP_CALL_START_REMINDER
            | INVITE_GROUP_CALL_PARTICIPANTS
            | DECLINE_GROUP_CALL_INVITATION
            | REMOVE_GROUP_CALL_PARTICIPANT
            | SET_GROUP_CALL_TITLE
            | UPDATE_GROUP_CALL_SETTINGS
            | SET_GROUP_CALL_PARTICIPANT_ROLE
            | SET_GROUP_CALL_PARTICIPANT_RESTRICTIONS
            | SET_GROUP_CALL_HAND_RAISED
            | RESTART_GROUP_CALL_CONNECTION
            | SET_GROUP_CALL_MEDIA_STATE
            | START_CALL_PRESENTATION
            | STOP_CALL_PRESENTATION
            | DELETE_CALL_HISTORY
            | LIST_CALL_HISTORY
            | LIST_CALL_PRESENTATIONS
    )
}

/// Removed application paths must not pass through the raw SDK escape hatch.
pub fn is_retired(path: &str) -> bool {
    path.starts_with("/tinkle.v1.BotApiService/")
        || matches!(
            path,
            "/tinkle.v1.ContactsService/GetPresences"
                | "/tinkle.v1.UpdatesService/ObserveConnectivity"
                | "/tinkle.v1.UpdatesService/ReadUpdates"
                | "/tinkle.v1.UpdatesService/FollowUpdates"
                | "/tinkle.v1.BotsService/SendCustomRequest"
                | "/tinkle.v1.BotsService/AnswerWebhookQuery"
                | "/tinkle.v1.BotsService/GetOwnedBots"
                | "/tinkle.v1.BotsService/ToggleUsername"
                | "/tinkle.v1.BotsService/ReorderUsernames"
                | "/tinkle.v1.BotsService/ResetCommands"
                | "/tinkle.v1.BotsService/GetMenuButton"
                | "/tinkle.v1.BotsService/SetMenuButton"
                | "/tinkle.v1.BotsService/GetInfo"
                | "/tinkle.v1.BotsService/SetInfo"
                | "/tinkle.v1.BotsService/SetGroupDefaultAdminScopes"
                | "/tinkle.v1.BotsService/SetBroadcastDefaultAdminScopes"
                | "/tinkle.v1.BotsService/CanSendMessage"
                | "/tinkle.v1.BotsService/AllowSendMessage"
        )
}
