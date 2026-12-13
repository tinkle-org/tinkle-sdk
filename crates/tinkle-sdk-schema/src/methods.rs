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
