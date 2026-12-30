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
                if external_only(methods::$module::$constant) {
                    return Err(FfiError::Codec("operation unavailable to this host".into()));
                }
                if group_management_only(methods::$module::$constant) {
                    return Err(FfiError::Codec("use the scoped group management coordinator".into()));
                }
                if community_only(methods::$module::$constant) {
                    return Err(crate::community::scoped_only());
                }
                if methods::is_channel_command(methods::$module::$constant)
                    || methods::is_boost_snapshot(methods::$module::$constant)
                    || methods::is_billing_operation(methods::$module::$constant)
                    || methods::is_direct_call_command(methods::$module::$constant)
                    || methods::is_call_control(methods::$module::$constant)
                    || methods::is_bot_setting(methods::$module::$constant)
                    || matches!(methods::$module::$constant, methods::socialservice::PUBLISH_DAILY | methods::socialservice::PUBLISH_POST) {
                    let reply = self.core_client().call_raw(methods::$module::$constant, request, 30_000).await?;
                    return consumer_reply(methods::$module::$constant, reply);
                }
                let request = decode::<p::$req>(&request)?;
                Ok(self.core_client().$get().$name(request).await?.encode_to_vec())
            }
        )?)*)* }
    };
}
tinkle_sdk_schema::tinkle_rpc_catalog!(export_services);

// Preserve the ordinary channel view, but never forward the management-only
// snapshot into a consumer that has no authorized alias workflow.
fn consumer_reply(method: &str, bytes: Vec<u8>) -> Result<Vec<u8>, FfiError> {
    if method == methods::channelsservice::GET_FULL_CHANNEL {
        let reply = p::GetFullChannelResponse::decode(bytes.as_slice())
            .map_err(|_| FfiError::Codec("invalid channel settings".into()))?;
        #[cfg(tinkle_channel_usernames)]
        let reply = p::GetFullChannelResponse {
            full_channel: reply.full_channel.map(|f| p::ChannelFull {
                usernames: None,
                ..f
            }),
        };
        return Ok(reply.encode_to_vec());
    }
    Ok(bytes)
}

// Keep the ABI stable without letting a direct native call bypass consumer
// restrictions. A quote can be read but cannot launch an external checkout.
fn external_only(method: &str) -> bool {
    use methods::{channelsservice as ch, helpservice as help, paymentsservice as pay};
    matches!(
        method,
        ch::UPDATE_USERNAME
            | ch::TOGGLE_USERNAME
            | help::GET_USER_INFO
            | help::EDIT_USER_INFO
            | help::SAVE_APP_LOG
            | pay::GET_PAYMENT_FORM
            | pay::VALIDATE_PAYMENT_DETAILS
            | pay::SUBMIT_PAYMENT
    )
}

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

    #[cfg(tinkle_channel_usernames)]
    #[test]
    fn channel_settings_do_not_export_management_assignments() {
        let mut full = p::ChannelFull {
            can_set_username: true,
            participants_count: 8,
            usernames: Some(p::ChannelUsernames {
                revision: 1,
                assignments: vec![p::ChannelUsername {
                    username: "private_alias".into(),
                    active: Some(false),
                }],
            }),
            ..Default::default()
        };
        let raw = p::GetFullChannelResponse {
            full_channel: Some(full.clone()),
        }
        .encode_to_vec();
        let out = consumer_reply(methods::channelsservice::GET_FULL_CHANNEL, raw).unwrap();
        full.usernames = None;
        assert_eq!(
            p::GetFullChannelResponse::decode(out.as_slice())
                .unwrap()
                .full_channel,
            Some(full)
        );
    }

    #[tokio::test]
    async fn restricted_native_methods_refuse_populated_input_before_admission() {
        let c = crate::client::disconnected_test_client();
        for result in [
            c.channels_update_username(
                p::ChannelsServiceUpdateUsernameRequest {
                    channel_id: 7,
                    username: "fixture_alias".into(),
                }
                .encode_to_vec(),
            )
            .await,
            c.channels_toggle_username(
                p::ChannelsServiceToggleUsernameRequest {
                    channel_id: 7,
                    username: "fixture_alias".into(),
                    active: true,
                }
                .encode_to_vec(),
            )
            .await,
            c.help_get_user_info(
                p::GetUserInfoRequest {
                    user: Some(p::UserInput { user_id: 7 }),
                }
                .encode_to_vec(),
            )
            .await,
            c.help_edit_user_info(
                p::EditUserInfoRequest {
                    user: Some(p::UserInput { user_id: 7 }),
                    message: "private".into(),
                    entities: vec![],
                }
                .encode_to_vec(),
            )
            .await,
            c.help_save_app_log(vec![10, 0]).await,
            c.payments_get_payment_form(
                p::GetPaymentFormRequest {
                    invoice_id: "quote".into(),
                }
                .encode_to_vec(),
            )
            .await,
            c.payments_validate_payment_details(
                p::ValidatePaymentDetailsRequest {
                    form_id: "f".into(),
                    provider_token: vec![1].into(),
                    request_id: "12345678-1234-4234-8234-123456789abc".into(),
                }
                .encode_to_vec(),
            )
            .await,
            c.payments_submit_payment(
                p::SubmitPaymentRequest {
                    invoice_id: "quote".into(),
                    validated_details_id: "private".into(),
                    request_id: "12345678-1234-4234-8234-123456789abc".into(),
                }
                .encode_to_vec(),
            )
            .await,
        ] {
            assert!(
                matches!(result, Err(FfiError::Codec(ref s)) if s == "operation unavailable to this host")
            );
        }
    }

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
    async fn boost_adapters_reject_ambiguous_selectors_before_admission() {
        let client = crate::client::disconnected_test_client();
        for result in [
            client.boosts_get_boost_configuration(vec![8, 1]).await,
            client.boosts_list_boosts(vec![10, 4, 8, 1, 16, 1]).await,
            client.boosts_list_boosts(vec![10, 2, 8, 1, 16, 101]).await,
            client
                .boosts_get_user_boosts(vec![10, 2, 8, 1, 16, 2, 16, 3])
                .await,
            client
                .boosts_get_user_boosts(vec![10, 2, 8, 1, 16, 0])
                .await,
        ] {
            assert!(matches!(result, Err(FfiError::Codec(_))));
        }
    }

    #[tokio::test]
    async fn channel_commands_reject_duplicate_original_fields_before_admission() {
        let client = crate::client::disconnected_test_client();
        for result in [
            client
                .channels_create_channel(vec![10, 1, 65, 10, 1, 66])
                .await,
            client
                .channels_edit_title(vec![8, 1, 8, 2, 18, 1, 65])
                .await,
            client.channels_edit_admin(vec![8, 1, 16, 2, 16, 3]).await,
        ] {
            assert!(matches!(result, Err(FfiError::Codec(_))));
        }
    }

    #[tokio::test]
    async fn call_control_adapters_do_not_merge_selectors_or_states() {
        let client = crate::client::disconnected_test_client();
        for result in [
            client.calls_set_group_call_title(vec![8, 1, 8, 2]).await,
            client
                .calls_set_group_call_start_reminder(vec![8, 1, 16, 1, 16, 0])
                .await,
            client
                .calls_decline_group_call_invitation(vec![8, 1, 16, 2, 16, 3])
                .await,
            client
                .calls_update_group_call_settings(vec![8, 1, 18, 0, 18, 0, 24, 1])
                .await,
            client
                .calls_delete_call_history(vec![10, 4, 8, 7, 16, 7])
                .await,
            client
                .calls_list_call_presentations(vec![10, 4, 8, 7, 16, 7])
                .await,
        ] {
            assert!(matches!(result, Err(FfiError::Codec(_))));
        }
    }

    #[tokio::test]
    async fn billing_and_call_adapters_reject_merged_originals_before_admission() {
        let client = crate::client::disconnected_test_client();
        let mut key = vec![10, 36];
        key.extend_from_slice(b"11111111-1111-4111-8111-111111111111");
        let request = |fields: &[u8]| [key.as_slice(), key.as_slice(), fields].concat();
        for result in [
            client.payments_create_invoice(request(&[26, 1, 97])).await,
            client
                .payments_claim_store_checkout(request(&[18, 1, 97, 24, 1]))
                .await,
            client.payments_create_refund(request(&[18, 1, 97])).await,
            client
                .payments_verify_store_purchase(request(&[26, 1, 97]))
                .await,
            client
                .payments_get_payment(vec![10, 1, 97, 10, 1, 98])
                .await,
            client.calls_accept_call(vec![8, 7, 8, 8, 16, 1]).await,
            client.calls_end_call(vec![8, 7, 8, 8]).await,
        ] {
            assert!(matches!(result, Err(FfiError::Codec(_))));
        }
    }

    #[tokio::test]
    async fn bot_adapters_reject_merged_selectors_before_admission() {
        let c = crate::client::disconnected_test_client();
        for result in [
            c.bots_allow_messages_from(vec![8, 7, 8, 8]).await,
            c.bots_get_launch_target(vec![8, 7, 16, 0, 16, 9]).await,
            c.bots_set_username_active(vec![8, 7, 18, 1, 97, 24, 1, 24, 0])
                .await,
        ] {
            assert!(matches!(result, Err(FfiError::Codec(_))));
        }
    }

    #[tokio::test]
    async fn publication_adapters_reject_merged_uuids_before_admission() {
        let c = crate::client::disconnected_test_client();
        let request = p::PublishDailyRequest {
            request_id: "11111111-1111-4111-8111-111111111111".into(),
            media: Some(p::SocialMediaSource {
                media: Some(p::social_media_source::Media::Photo(p::PhotoSource {
                    file_id: 7,
                    ..Default::default()
                })),
            }),
            audience: Some(p::SocialAudience {
                mode: 1,
                user_ids: vec![],
            }),
            ..Default::default()
        };
        // One media occurrence and no dual flag are legal in either request.
        let mut wire = request.encode_to_vec();
        wire.extend_from_slice(&[10, 36]);
        wire.extend_from_slice(request.request_id.as_bytes());
        for result in [
            c.social_publish_daily(wire.clone()).await,
            c.social_publish_post(wire).await,
        ] {
            assert!(matches!(result, Err(FfiError::Codec(_))));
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
