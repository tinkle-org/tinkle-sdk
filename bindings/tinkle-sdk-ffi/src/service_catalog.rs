//! Named protobuf-byte adapters. Only explicitly reviewed unary routes have names
//! in the catalog; the caller cannot supply a method, credential, or transport.
use crate::{FfiError, TinkleClient};
use prost::Message;
use tinkle_sdk_schema::{methods, proto as p};

fn decode<M: Message + Default>(request: &[u8]) -> Result<M, FfiError> {
    if request.len() > methods::UNARY_REQUEST_LIMIT {
        return Err(FfiError::Codec("request exceeds service budget".into()));
    }
    M::decode(request).map_err(|_| FfiError::Codec("invalid service request".into()))
}

macro_rules! export_services {
    ($( $service:ident $module:ident $family:ident $get:ident {
        $( $constant:ident $wire:ident $req:ident $resp:ident $route:ident $(($name:ident $ffi:ident))?; )*
    })*) => {
        #[uniffi::export(async_runtime = "tokio")]
        impl TinkleClient { $($($(
            /// Invoke this method once with its request protobuf; returns its response protobuf.
            pub async fn $ffi(&self, request: Vec<u8>) -> Result<Vec<u8>, FfiError> {
                if group_management_only(methods::$module::$constant) {
                    return Err(FfiError::Codec("use the scoped group management coordinator".into()));
                }
                if community_only(methods::$module::$constant) {
                    return Err(crate::community::scoped_only());
                }
                let request = decode::<p::$req>(&request)?;
                Ok(self.core_client().$get().$name(request).await?.encode_to_vec())
            }
        )?)*)* }
    };
}
tinkle_sdk_schema::tinkle_rpc_catalog!(export_services);

// Keep existing ABI names, but an old mobile bundle must not be able to skip the journal.
fn group_management_only(method: &str) -> bool {
    use methods::callsservice::*;
    matches!(
        method,
        CREATE_GROUP_CALL
            | INVITE_GROUP_CALL_PARTICIPANTS
            | START_SCHEDULED_GROUP_CALL
            | CANCEL_SCHEDULED_GROUP_CALL
            | JOIN_GROUP_CALL
            | RESTART_GROUP_CALL_CONNECTION
            | LEAVE_GROUP_CALL
    )
}

fn community_only(method: &str) -> bool {
    use methods::{boostsservice::APPLY_BOOSTS, socialservice::*};
    matches!(
        method,
        APPLY_BOOSTS
            | SET_POST_LIKE
            | MARK_DAILY_SEEN
            | SAVE_DAILY_AS_POST
            | DELETE_DAILY
            | DELETE_POST
            | EDIT_DAILY
            | EDIT_POST
    )
}

#[cfg(test)]
mod tests {
    use super::*;

    #[tokio::test]
    async fn community_raw_adapters_require_scoped_commands() {
        let c = crate::client::disconnected_test_client();
        for result in [
            c.messages_delete_history(vec![]).await,
            c.messages_create_chat(vec![]).await,
            c.messages_start_bot(vec![]).await,
            c.messages_send_reaction(vec![]).await,
            c.boosts_apply_boosts(vec![]).await,
            c.social_set_post_like(vec![]).await,
            c.social_mark_daily_seen(vec![]).await,
            c.social_save_daily_as_post(vec![]).await,
            c.social_delete_daily(vec![]).await,
            c.social_delete_post(vec![]).await,
            c.social_edit_daily(vec![]).await,
            c.social_edit_post(vec![]).await,
        ] {
            assert!(
                matches!(result,Err(FfiError::Codec(ref reason)) if reason == "use the scoped community command")
            );
        }
    }

    #[tokio::test]
    async fn group_management_raw_commands_are_refused_before_transport() {
        let c = crate::client::disconnected_test_client();
        for result in [
            c.calls_create_group_call(vec![]).await,
            c.calls_invite_group_call_participants(vec![]).await,
            c.calls_start_scheduled_group_call(vec![]).await,
            c.calls_cancel_scheduled_group_call(vec![]).await,
            c.calls_join_group_call(vec![]).await,
            c.calls_restart_group_call_connection(vec![]).await,
            c.calls_leave_group_call(vec![]).await,
        ] {
            assert!(matches!(result,Err(FfiError::Codec(ref msg)) if msg.contains("coordinator")));
        }
    }

    #[tokio::test]
    async fn named_adapters_decode_before_admission() {
        let client = crate::client::disconnected_test_client();
        macro_rules! reject_malformed {
            ($( $service:ident $module:ident $family:ident $get:ident {
                $( $constant:ident $wire:ident $req:ident $resp:ident $route:ident $(($name:ident $ffi:ident))?; )*
            })*) => { $($($(
                assert!(matches!(Box::pin(client.$ffi(vec![0xff])).await, Err(FfiError::Codec(_))), stringify!($ffi));
            )?)*)* };
        }
        tinkle_sdk_schema::tinkle_rpc_catalog!(reject_malformed);
        assert!(matches!(
            client
                .calls_get_call(vec![0; methods::UNARY_REQUEST_LIMIT + 1])
                .await,
            Err(FfiError::Codec(_))
        ));
        assert!(matches!(
            client
                .payments_get_my_entitlements(
                    p::GetMyEntitlementsRequest::default().encode_to_vec()
                )
                .await,
            Err(FfiError::NotConnected)
        ));
    }
}
