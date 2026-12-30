//! Nameful protobuf adapters: decode the exact request, validate in the typed core,
//! and return the corresponding response bytes. No arbitrary method dispatch here.
use crate::{FfiError, TinkleClient};
use prost::Message as _;
use tinkle_sdk_schema::proto as p;

/// Export concrete request adapters, preserving the application's protobuf boundary.
macro_rules! service_methods {
    ($facade:ident; $( $name:ident => $method:ident($request:ident); )*) => {
        #[uniffi::export(async_runtime = "tokio")]
        impl TinkleClient { $(
            /// Decode the named request, validate locally, and invoke once. Returns its response protobuf.
            pub async fn $name(&self, request: Vec<u8>) -> Result<Vec<u8>, FfiError> {
                if request.len() > 262144 { return Err(FfiError::Codec("request exceeds service budget".into())); }
                let request = p::$request::decode(request.as_slice()).map_err(|_| FfiError::Codec(concat!("invalid ",stringify!($request)).into()))?;
                Ok(self.core_client().$facade().$method(request).await.map_err(FfiError::from)?.encode_to_vec())
            }
        )* }
    };
}

service_methods! { messages;
    messages_close_poll => close_poll(ClosePollRequest);
    messages_get_recent_reactions => get_recent_reactions(GetRecentReactionsRequest);
    messages_get_messages => get_messages(GetMessagesRequest);
    messages_list_message_changes => list_message_changes(ListMessageChangesRequest);
    messages_mark_history_read => mark_history_read(MarkHistoryReadRequest);
    messages_delete_messages => delete_messages(DeleteMessagesRequest);
    messages_get_chats => get_chats(GetChatsRequest);
    messages_get_chat_details => get_chat_details(GetChatDetailsRequest);
    messages_set_message_pin => set_message_pin(SetMessagePinRequest);
    messages_unpin_all_messages => unpin_all_messages(UnpinAllMessagesRequest);
    messages_edit_message => edit_message(EditMessageRequest);
    messages_set_typing => set_typing(SetTypingRequest);
    messages_search => search(SearchRequest);
    messages_batch_get_message_reactions => batch_get_message_reactions(BatchGetMessageReactionsRequest);
    messages_list_message_reactions => list_message_reactions(ListMessageReactionsRequest);
    messages_get_unread_mentions => get_unread_mentions(GetUnreadMentionsRequest);
    messages_read_mentions => read_mentions(ReadMentionsRequest);
    messages_get_unread_reactions => get_unread_reactions(GetUnreadReactionsRequest);
    messages_read_reactions => read_reactions(ReadReactionsRequest);
    messages_send_vote => send_vote(SendVoteRequest);
    messages_get_poll_votes => get_poll_votes(GetPollVotesRequest);
    messages_get_poll_results => get_poll_results(GetPollResultsRequest);
    messages_read_thread => read_thread(ReadThreadRequest);
    messages_list_thread_messages => list_thread_messages(ListThreadMessagesRequest);
}

// The command owner checks the original fields before decoding. Re-encoding here
// would silently merge conflicting targets and change the bytes bound to a key.
macro_rules! direct_methods {
    ($service:ident; $($name:ident => $method:ident),*) => {
        #[uniffi::export(async_runtime = "tokio")]
        impl TinkleClient { $(
            /// Decode the named request, validate locally, and invoke once. Returns its response protobuf.
            pub async fn $name(&self, request: Vec<u8>) -> Result<Vec<u8>, FfiError> {
                if request.len() > tinkle_sdk_schema::methods::UNARY_REQUEST_LIMIT {
                    return Err(FfiError::Codec("request exceeds service budget".into()));
                }
                self.core_client().call_raw(tinkle_sdk_schema::methods::$service::$method, request, 30_000)
                    .await.map_err(FfiError::from)
            }
        )* }
    };
}

direct_methods!(messagesservice;
    messages_edit_chat_title => EDIT_CHAT_TITLE,
    messages_update_chat_description => UPDATE_CHAT_DESCRIPTION,
    messages_add_chat_participant => ADD_CHAT_PARTICIPANT,
    messages_remove_chat_participant => REMOVE_CHAT_PARTICIPANT,
    messages_edit_chat_admin => EDIT_CHAT_ADMIN,
    messages_edit_chat_restricted_scopes => EDIT_CHAT_RESTRICTED_SCOPES,
    messages_set_history_ttl => SET_HISTORY_TTL,
    messages_edit_chat_photo => EDIT_CHAT_PHOTO,
    messages_get_scheduled_messages => GET_SCHEDULED_MESSAGES,
    messages_cancel_scheduled_messages => CANCEL_SCHEDULED_MESSAGES,
    messages_send_message => SEND_MESSAGE,
    messages_send_media => SEND_MEDIA,
    messages_send_album => SEND_ALBUM
);

// Preserve the foreign symbols, not an alternate writer that accepts host-supplied keys.
macro_rules! community_only {
    ($($name:ident),*) => {
        #[uniffi::export(async_runtime = "tokio")]
        impl TinkleClient { $(
            pub async fn $name(&self, request: Vec<u8>) -> Result<Vec<u8>, FfiError> {
                drop(request);
                Err(crate::community::scoped_only())
            }
        )* }
    };
}
community_only!(
    messages_delete_history,
    messages_create_chat,
    messages_start_bot,
    messages_send_reaction
);

#[uniffi::export(async_runtime = "tokio")]
impl TinkleClient {
    /// A mobile read hydrates exactly one page; observing handles see the committed rows.
    pub async fn messages_get_history(&self, request: Vec<u8>) -> Result<Vec<u8>, FfiError> {
        Ok(self
            .core_client()
            .load_history_page(decode_page(&request)?)
            .await?
            .encode_to_vec())
    }
    /// Read the server snapshot without hydrating the local dialog cache.
    pub async fn messages_get_dialogs(&self, request: Vec<u8>) -> Result<Vec<u8>, FfiError> {
        Ok(self
            .core_client()
            .load_dialogs_network_only(decode_page(&request)?)
            .await?
            .encode_to_vec())
    }
}
fn decode_page<T: prost::Message + Default>(request: &[u8]) -> Result<T, FfiError> {
    if request.len() > 262144 {
        return Err(FfiError::Codec("request exceeds service budget".into()));
    }
    T::decode(request).map_err(|_| FfiError::Codec("invalid page request".into()))
}

service_methods! { users;
    users_get_users => get_users(GetUsersRequest);
    users_get_user_complete => get_user_complete(GetUserCompleteRequest);
}

#[cfg(tinkle_room_queries)]
service_methods! { messages;
    messages_get_room_members => get_room_members(GetRoomMembersRequest);
    messages_get_room_online_count => get_room_online_count(GetRoomOnlineCountRequest);
}

service_methods! { account;
    account_update_profile => update_profile(UpdateProfileRequest);
    account_update_username => update_username(UpdateUsernameRequest);
    account_validate_username => validate_username(ValidateUsernameRequest);
    account_get_profile_photos => get_profile_photos(GetProfilePhotosRequest);
    account_select_profile_photo => select_profile_photo(SelectProfilePhotoRequest);
    account_delete_profile_photo => delete_profile_photo(DeleteProfilePhotoRequest);
}

#[cfg(not(tinkle_async_actions))]
service_methods! { account;
    account_set_profile_photo => set_profile_photo(SetProfilePhotoRequest);
}

#[cfg(tinkle_async_actions)]
#[uniffi::export(async_runtime = "tokio")]
impl TinkleClient {
    // Keep the macro's docstring: UniFFI includes it in the method checksum.
    /// Decode the named request, validate locally, and invoke once. Returns its response protobuf.
    pub async fn account_set_profile_photo(&self, request: Vec<u8>) -> Result<Vec<u8>, FfiError> {
        use tinkle_sdk_schema::methods::{accountservice::SET_PROFILE_PHOTO, UNARY_REQUEST_LIMIT};

        if request.len() > UNARY_REQUEST_LIMIT {
            return Err(FfiError::Codec("request exceeds service budget".into()));
        }
        self.core_client()
            .call_raw(SET_PROFILE_PHOTO, request, 30_000)
            .await
            .map_err(FfiError::from)
    }
}

service_methods! { stickers;
    stickers_get_installed_packs => get_installed_packs(GetInstalledPacksRequest);
    stickers_get_pack => get_pack(GetPackRequest);
    stickers_get_pack_by_short_name => get_pack_by_short_name(GetPackByShortNameRequest);
    stickers_search_packs => search_packs(SearchPacksRequest);
    stickers_get_archived_packs => get_archived_packs(GetArchivedPacksRequest);
    stickers_get_recent_stickers => get_recent_stickers(GetRecentStickersRequest);
    stickers_get_favorite_stickers => get_favorite_stickers(GetFavoriteStickersRequest);
    stickers_get_sticker_assets => get_sticker_assets(GetStickerAssetsRequest);
    stickers_get_owned_packs => get_owned_packs(GetOwnedPacksRequest);
}

direct_methods!(stickersservice;
    stickers_create_sticker_asset => CREATE_STICKER_ASSET,
    stickers_update_sticker_asset => UPDATE_STICKER_ASSET,
    stickers_install_pack => INSTALL_PACK,
    stickers_uninstall_pack => UNINSTALL_PACK,
    stickers_reorder_packs => REORDER_PACKS,
    stickers_save_recent_sticker => SAVE_RECENT_STICKER,
    stickers_clear_recent_stickers => CLEAR_RECENT_STICKERS,
    stickers_toggle_favorite_sticker => TOGGLE_FAVORITE_STICKER,
    stickers_delete_sticker_asset => DELETE_STICKER_ASSET,
    stickers_create_pack => CREATE_PACK,
    stickers_update_pack => UPDATE_PACK,
    stickers_delete_pack => DELETE_PACK,
    stickers_add_pack_asset => ADD_PACK_ASSET,
    stickers_remove_pack_asset => REMOVE_PACK_ASSET,
    stickers_reorder_pack_assets => REORDER_PACK_ASSETS,
    stickers_publish_pack => PUBLISH_PACK,
    stickers_unpublish_pack => UNPUBLISH_PACK
);

#[cfg(all(test, tinkle_async_actions))]
#[tokio::test]
async fn named_sticker_commands_validate_original_bytes_before_admission() {
    let client = crate::client::disconnected_test_client();
    macro_rules! check {
        ($($name:ident => $bytes:expr),+) => {$(
            assert!(matches!(client.$name($bytes).await, Err(FfiError::Codec(_))));
        )+};
    }
    check!(
        stickers_create_sticker_asset => vec![8, 1, 8, 2],
        stickers_update_sticker_asset => vec![8, 7, 8, 8],
        stickers_install_pack => vec![8, 7, 8, 8],
        stickers_uninstall_pack => vec![8, 7, 8, 8],
        stickers_reorder_packs => vec![8, 7, 16, 8],
        stickers_save_recent_sticker => vec![8, 7, 16, 2],
        stickers_clear_recent_stickers => vec![8, 1],
        stickers_toggle_favorite_sticker => vec![8, 7, 16, 2],
        stickers_delete_sticker_asset => vec![8, 7, 16, 1, 16, 2],
        stickers_create_pack => vec![10, 1, 97, 18, 5, 97, 98, 99, 100, 101, 24, 1, 24, 2],
        stickers_update_pack => vec![8, 7, 18, 1, 97, 32, 1, 32, 2],
        stickers_delete_pack => vec![8, 7, 16, 1, 16, 2],
        stickers_add_pack_asset => vec![8, 7, 16, 8, 24, 1, 24, 2, 32, 3],
        stickers_remove_pack_asset => vec![8, 7, 16, 8, 24, 1, 24, 2],
        stickers_reorder_pack_assets => vec![8, 7, 16, 8, 24, 1, 24, 2],
        stickers_publish_pack => vec![8, 7, 16, 1, 16, 2],
        stickers_unpublish_pack => vec![8, 7, 16, 1, 16, 2]
    );
    assert!(matches!(
        client
            .stickers_toggle_favorite_sticker(vec![16, 0, 8, 7])
            .await,
        Err(FfiError::NotConnected)
    ));
}

#[cfg(all(test, tinkle_async_actions))]
#[tokio::test]
async fn named_room_commands_reject_merged_selectors_before_admission() {
    let client = crate::client::disconnected_test_client();
    macro_rules! check {
        ($name:ident, $bytes:expr) => {{
            let request = $bytes;
            assert!(matches!(
                client.$name(request.repeat(2)).await,
                Err(FfiError::Codec(_))
            ));
            assert!(matches!(
                client.$name(request).await,
                Err(FfiError::NotConnected)
            ));
        }};
    }
    check!(messages_edit_chat_title, vec![8, 7, 18, 1, 120]);
    check!(messages_update_chat_description, vec![8, 7]);
    check!(
        messages_add_chat_participant,
        vec![8, 7, 16, 8, 24, 1, 32, 1]
    );
    check!(messages_remove_chat_participant, vec![8, 7, 16, 8]);
    check!(messages_edit_chat_admin, vec![8, 7, 16, 8]);
    check!(messages_edit_chat_restricted_scopes, vec![8, 7, 16, 8]);
    check!(messages_set_history_ttl, vec![10, 2, 16, 7]);
}

#[cfg(all(test, tinkle_async_actions))]
#[tokio::test]
async fn named_scheduled_methods_preserve_original_selectors_for_checked_admission() {
    let client = crate::client::disconnected_test_client();
    let target = Some(p::Target {
        kind: Some(p::target::Kind::ChatId(7)),
    });
    let get = p::GetScheduledMessagesRequest {
        target,
        idempotency_keys: vec![i64::MIN],
        ..Default::default()
    }
    .encode_to_vec();
    let cancel = p::CancelScheduledMessagesRequest {
        target,
        message_ids: vec![1],
    }
    .encode_to_vec();
    let duplicate = |bytes: Vec<u8>| [vec![10, 2, 16, 8], bytes].concat();
    assert!(matches!(
        client.messages_get_scheduled_messages(get.clone()).await,
        Err(FfiError::NotConnected)
    ));
    assert!(matches!(
        client.messages_get_scheduled_messages(duplicate(get)).await,
        Err(FfiError::Codec(_))
    ));
    assert!(matches!(
        client
            .messages_cancel_scheduled_messages(cancel.clone())
            .await,
        Err(FfiError::NotConnected)
    ));
    assert!(matches!(
        client
            .messages_cancel_scheduled_messages(duplicate(cancel))
            .await,
        Err(FfiError::Codec(_))
    ));
}

#[cfg(all(test, tinkle_async_actions))]
#[tokio::test]
async fn named_chat_photo_rejects_merged_keys_before_connection_admission() {
    let client = crate::client::disconnected_test_client();
    let request = p::EditChatPhotoRequest {
        chat_id: 7,
        operation_id: 8,
        photo: Some(p::ChatPhotoSource {
            input: Some(p::chat_photo_source::Input::FileId(9)),
        }),
    }
    .encode_to_vec();
    assert!(matches!(
        client.messages_edit_chat_photo(request.repeat(2)).await,
        Err(FfiError::Codec(_))
    ));
    assert!(matches!(
        client.messages_edit_chat_photo(request).await,
        Err(FfiError::NotConnected)
    ));
}

#[cfg(all(test, tinkle_async_actions))]
#[tokio::test]
async fn named_sends_reject_duplicate_target_before_connection_admission() {
    let client = crate::client::disconnected_test_client();
    let target = Some(p::Target {
        kind: Some(p::target::Kind::ChatId(7)),
    });
    let media = |file_id| {
        Some(p::MediaSource {
            media: Some(p::media_source::Media::Photo(p::PhotoSource {
                file_id,
                ..Default::default()
            })),
        })
    };
    macro_rules! check {
        ($method:ident, $request:expr) => {{
            let bytes = $request.encode_to_vec();
            assert!(matches!(
                client.$method(bytes.clone()).await,
                Err(FfiError::NotConnected)
            ));
            let duplicate = [vec![10, 2, 16, 8], bytes].concat();
            assert!(matches!(
                client.$method(duplicate).await,
                Err(FfiError::Codec(_))
            ));
        }};
    }
    check!(
        messages_send_message,
        p::SendMessageRequest {
            target,
            message: "hello".into(),
            idempotency_key: i64::MIN,
            ..Default::default()
        }
    );
    check!(
        messages_send_media,
        p::SendMediaRequest {
            target,
            media: media(81),
            idempotency_key: -1,
            ..Default::default()
        }
    );
    check!(
        messages_send_album,
        p::SendAlbumRequest {
            target,
            items: [81, 82]
                .map(|id| p::AlbumItem {
                    media: media(id),
                    idempotency_key: -id,
                    ..Default::default()
                })
                .to_vec(),
            ..Default::default()
        }
    );
}

#[cfg(all(test, tinkle_async_actions))]
#[tokio::test]
async fn account_set_profile_photo_checks_original_wire_before_admission() {
    use tinkle_sdk_schema::methods::UNARY_REQUEST_LIMIT;

    let client = crate::client::disconnected_test_client();
    let valid = p::SetProfilePhotoRequest {
        request_id: "11111111-1111-4111-8111-111111111111".into(),
        expected_revision: 7,
        source: Some(p::ProfilePhotoSource {
            file_id: 9,
            metadata: Some(p::ImageMetadata {
                width: 2,
                height: 2,
                format: 1,
                validation: Some(p::MediaValidation {
                    profile: 1,
                    version: 1,
                }),
                ..Default::default()
            }),
            ..Default::default()
        }),
    }
    .encode_to_vec();

    // The typed decode would merge the duplicate revision or discard the unknown tag.
    for suffix in [&[0x10, 7][..], &[0x98, 0x06, 1], &[0xff]] {
        let mut request = valid.clone();
        request.extend_from_slice(suffix);
        assert!(matches!(
            client.account_set_profile_photo(request).await,
            Err(FfiError::Codec(_))
        ));
    }
    assert!(matches!(
        client.account_set_profile_photo(valid).await,
        Err(FfiError::NotConnected)
    ));
    assert!(matches!(
        client.account_set_profile_photo(vec![0; UNARY_REQUEST_LIMIT + 1]).await,
        Err(FfiError::Codec(message)) if message == "request exceeds service budget"
    ));
}
