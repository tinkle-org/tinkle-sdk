use super::*;
use crate::chats::{MessageContentEdit, MessageEntity, MessageEntityKind as Kind};
use tinkle_sdk_schema::methods::filesservice as files;

fn span(offset_utf16: i32, length_utf16: i32, kind: Kind) -> MessageEntity {
    MessageEntity {
        offset_utf16,
        length_utf16,
        kind,
    }
}

fn rich() -> MessageContentEdit {
    MessageContentEdit {
        text: Some("a😀bc".into()),
        entities: vec![
            span(0, 5, Kind::Bold),
            span(
                1,
                2,
                Kind::CustomEmoji {
                    asset_id: ID,
                    version: 23,
                    fallback: "😀".into(),
                },
            ),
            span(
                3,
                2,
                Kind::TextUrl {
                    url: "https://example.org".into(),
                },
            ),
        ],
        suppress_link_preview: Some(false),
        ..Default::default()
    }
}

#[tokio::test]
async fn edit_and_selected_delete_cancellation_never_publish_late_replies_or_resend() {
    for edit in [false, true] {
        for drop_waiter in [false, true] {
            let db = Arc::new(Storage::open_in_memory().unwrap());
            seed(&db, &[sent()]);
            let (c, host, mut calls) = connect(db.clone()).await;
            let chat = c.chat(ChatId::User(7)).unwrap();
            let deployment = c.recipient_deployment().await.unwrap();
            let command = |token| async {
                if edit {
                    chat.edit_message(
                        ID,
                        MessageEdit {
                            text: Some("after".into()),
                            ..Default::default()
                        },
                        Some(token),
                    )
                    .await
                } else {
                    chat.delete_messages(vec![ID], RemovalMode::RevokeOwn, Some(token))
                        .await
                        .map(i64::from)
                }
            };
            let early = CancelToken::new();
            early.cancel();
            assert!(matches!(
                command(early).await,
                Err(TinkleError::Syntra(syntra_core::SyntraError::Cancelled(_)))
            ));
            assert!(!db.message_repairs_pending(OWNER, &deployment).unwrap());
            let token = CancelToken::new();
            let mut work = Box::pin(command(token.clone()));
            let (reply, bytes) = if edit {
                let reply = held(
                    &mut calls,
                    &mut work,
                    rpc::EDIT_MESSAGE,
                    p::EditMessageRequest {
                        target: sent().target,
                        message_id: ID,
                        message: Some("after".into()),
                        ..Default::default()
                    },
                )
                .await;
                (
                    reply,
                    p::EditMessageResponse {
                        message: Some(p::Message {
                            message: "after".into(),
                            body_revision: Some(3),
                            ..sent()
                        }),
                        ..Default::default()
                    }
                    .encode_to_vec(),
                )
            } else {
                let reply = held(
                    &mut calls,
                    &mut work,
                    rpc::DELETE_MESSAGES,
                    p::DeleteMessagesRequest {
                        target: sent().target,
                        message_ids: vec![ID],
                        revoke: Some(true),
                    },
                )
                .await;
                (
                    reply,
                    p::DeleteMessagesResponse {
                        deleted_count: 1,
                        updates: vec![update(Change::MessagesRemoved(p::MessagesRemoved {
                            target: sent().target,
                            removals: vec![p::MessageRemoval {
                                message_id: ID,
                                scope: 2,
                                message_revision: Some(3),
                            }],
                        }))],
                    }
                    .encode_to_vec(),
                )
            };
            if drop_waiter {
                drop(work);
            } else {
                token.cancel();
                assert!(matches!(
                    timeout(WAIT, work).await.unwrap(),
                    Err(TinkleError::Syntra(syntra_core::SyntraError::Cancelled(_)))
                ));
            }
            let _ = reply.send(Outcome::Payload(bytes));
            assert_eq!(
                chat.local_message_pins(ID)
                    .await
                    .unwrap()
                    .unwrap()
                    .body_revision,
                Some(2)
            );
            assert_eq!(db.load_journal(OWNER, KEY).unwrap(), Some(71));
            assert!(db.message_repairs_pending(OWNER, &deployment).unwrap());
            assert!(calls.try_recv().is_err());
            c.close().await;
            host.close().await;
        }
    }
}

#[tokio::test]
async fn rejected_pin_and_invalid_receipts_preserve_access_and_terminal_removal() {
    for method in [
        rpc::SET_MESSAGE_PIN,
        rpc::UNPIN_ALL_MESSAGES,
        rpc::EDIT_MESSAGE,
        rpc::DELETE_MESSAGES,
    ] {
        let db = Arc::new(Storage::open_in_memory().unwrap());
        seed(&db, &[sent(), body(7, 5)]);
        // A separate target makes withdrawal distinguishable from an individual tombstone.
        let room = "target:room:7";
        let target = Some(canonical(room).unwrap());
        let row = p::Message { target, ..sent() };
        let ops = project::project_message_to_ops(room, &row).unwrap();
        let scope = db.capture_message_scope(OWNER, room).unwrap();
        db.hydrate_messages_fenced(OWNER, room, &ops, &scope)
            .unwrap();
        assert_eq!(db.cached_message_ids(OWNER, room).unwrap(), [ID]);
        let (c, host, mut calls) = connect(db.clone()).await;
        let chat = c.chat(ChatId::User(7)).unwrap();
        let updates = vec![
            update(Change::ConversationAccessChanged(
                p::ConversationAccessChanged { target },
            )),
            update(Change::MessagesRemoved(p::MessagesRemoved {
                target: sent().target,
                removals: vec![p::MessageRemoval {
                    message_id: ID,
                    scope: 0,
                    message_revision: None,
                }],
            })),
            update(Change::MessagesRemoved(p::MessagesRemoved {
                target: sent().target,
                removals: vec![p::MessageRemoval {
                    message_id: 7,
                    scope: 1,
                    message_revision: Some(3),
                }],
            })),
            update(Change::MessageEdited(p::MessageEdited {
                message: Some(p::Message {
                    message: "unexpected".into(),
                    body_revision: Some(4),
                    ..sent()
                }),
            })),
        ];
        let mut work = Box::pin(async {
            match method {
                rpc::SET_MESSAGE_PIN => {
                    chat.set_message_pin(ID, MessagePinScope::Shared, false, None, None)
                        .await
                }
                rpc::UNPIN_ALL_MESSAGES => chat.clear_shared_pins(None).await.map(drop),
                rpc::EDIT_MESSAGE => chat
                    .edit_message(
                        ID,
                        MessageEdit {
                            text: Some("after".into()),
                            ..Default::default()
                        },
                        None,
                    )
                    .await
                    .map(drop),
                rpc::DELETE_MESSAGES => chat
                    .delete_messages(vec![ID, 7], RemovalMode::ForMe, None)
                    .await
                    .map(drop),
                _ => unreachable!(),
            }
        });
        let (request, reply) = tokio::select! {
            call = timeout(WAIT, calls.recv()) => call.unwrap().unwrap(),
            _ = &mut work => panic!("unexpected early result"),
        };
        assert_eq!(request.method, method);
        let bytes = match method {
            rpc::SET_MESSAGE_PIN => p::SetMessagePinResponse {
                success: false,
                updates,
            }
            .encode_to_vec(),
            rpc::UNPIN_ALL_MESSAGES => p::UnpinAllMessagesResponse {
                unpinned_count: -1,
                updates,
            }
            .encode_to_vec(),
            rpc::EDIT_MESSAGE => p::EditMessageResponse {
                updates,
                ..Default::default()
            }
            .encode_to_vec(),
            rpc::DELETE_MESSAGES => p::DeleteMessagesResponse {
                updates,
                deleted_count: 3,
            }
            .encode_to_vec(),
            _ => unreachable!(),
        };
        reply.send(Outcome::Payload(bytes)).unwrap();
        assert!(matches!(work.await, Err(TinkleError::Codec(_))));
        assert!(
            db.cached_message_ids(OWNER, room).unwrap().is_empty(),
            "{method}"
        );
        assert!(db
            .hydrate_messages_fenced(OWNER, room, &ops, &scope)
            .is_err());
        // Even a newer body cannot revive the explicitly removed ID.
        let stale = project::project_message_to_ops(
            KEY,
            &p::Message {
                body_revision: Some(8),
                ..body(7, 5)
            },
        )
        .unwrap();
        let current = db.capture_message_scope(OWNER, KEY).unwrap();
        db.hydrate_messages_fenced(OWNER, KEY, &stale, &current)
            .unwrap();
        assert_eq!(db.cached_message_ids(OWNER, KEY).unwrap(), [ID]);
        assert_eq!(
            chat.local_message_pins(ID)
                .await
                .unwrap()
                .unwrap()
                .body_revision,
            Some(2)
        );
        assert!(db
            .message_repairs_pending(OWNER, &c.recipient_deployment().await.unwrap())
            .unwrap());
        assert!(calls.try_recv().is_err());
        c.close().await;
        host.close().await;
    }
}

#[tokio::test]
async fn entity_patch_requires_text_and_exact_utf16_ranges_and_reply() {
    let db = Arc::new(Storage::open_in_memory().unwrap());
    seed(&db, &[sent()]);
    let (c, host, mut calls) = connect(db.clone()).await;
    let chat = c.chat(ChatId::User(7)).unwrap();
    let mut absent = rich();
    absent.text = None;
    assert!(chat.edit_message_content(ID, absent, None).await.is_err());
    for entities in [
        vec![span(1, 1, Kind::Bold)],
        vec![span(i32::MAX, 1, Kind::Italic)],
        vec![span(
            1,
            2,
            Kind::CustomEmoji {
                asset_id: ID,
                version: 23,
                fallback: "🙂".into(),
            },
        )],
        vec![span(0, 1, Kind::TextUrl { url: String::new() })],
        vec![span(0, 1, Kind::MentionName { user_id: 0 })],
        vec![span(0, 3, Kind::Bold), span(1, 3, Kind::Italic)],
        vec![span(0, 5, Kind::Bold), span(1, 2, Kind::Code)],
        vec![span(0, 5, Kind::Url), span(1, 2, Kind::Bold)],
        vec![span(0, 1, Kind::Italic); 2],
        vec![span(0, 1, Kind::Italic); 101],
    ] {
        let patch = MessageContentEdit { entities, ..rich() };
        assert!(chat.edit_message_content(ID, patch, None).await.is_err());
    }
    assert!(calls.try_recv().is_err());
    for wrong in [true, false] {
        let mut work = Box::pin(chat.edit_message_content(ID, rich(), None));
        let expected = p::EditMessageRequest {
            target: sent().target,
            message_id: ID,
            message: rich().text,
            suppress_link_preview: Some(false),
            entities: vec![
                p::Entity {
                    r#type: 1,
                    offset: 0,
                    length: 5,
                    ..Default::default()
                },
                p::Entity {
                    r#type: 16,
                    offset: 1,
                    length: 2,
                    custom_emoji_id: ID,
                    asset_version: Some(23),
                    fallback_text: Some("😀".into()),
                    ..Default::default()
                },
                p::Entity {
                    r#type: 8,
                    offset: 3,
                    length: 2,
                    url: "https://example.org".into(),
                    ..Default::default()
                },
            ],
            ..Default::default()
        };
        let reply = held(&mut calls, &mut work, rpc::EDIT_MESSAGE, expected.clone()).await;
        let mut entities = expected.entities;
        entities.reverse();
        if wrong {
            entities.pop();
        }
        let body = p::Message {
            message: expected.message.unwrap(),
            entities,
            body_revision: Some(3),
            suppress_link_preview: Some(false),
            ..sent()
        };
        reply
            .send(Outcome::Payload(
                p::EditMessageResponse {
                    message: Some(body),
                    ..Default::default()
                }
                .encode_to_vec(),
            ))
            .unwrap();
        if wrong {
            assert!(work.await.is_err());
            assert_eq!(
                chat.local_message_pins(ID)
                    .await
                    .unwrap()
                    .unwrap()
                    .body_revision,
                Some(2)
            );
        } else {
            assert_eq!(work.await.unwrap(), 3);
        }
    }
    c.close().await;
    host.close().await;
}

#[tokio::test]
async fn replacement_uses_only_completed_preparation_and_fresh_uploader_proof() {
    use sha2::{Digest, Sha256};
    let dir = tempfile::tempdir().unwrap();
    let db = Arc::new(Storage::open(dir.path().join("edit.sqlite").to_str().unwrap()).unwrap());
    seed(&db, &[sent()]);
    let (c, host, mut calls) = connect(db.clone()).await;
    let chat = c.chat(ChatId::User(7)).unwrap();
    let key = "replacement";
    let patch = || MessageContentEdit {
        replacement_attachment_key: Some(key.into()),
        ..Default::default()
    };
    assert!(chat.edit_message_content(ID, patch(), None).await.is_err());
    let path = dir.path().join("document.txt");
    let bytes = b"retained data";
    std::fs::write(&path, bytes).unwrap();
    let file = p::FileInfo {
        file_id: 81,
        size_bytes: bytes.len() as i64,
        sha256: Sha256::digest(bytes).to_vec().into(),
        ..Default::default()
    };
    let sending = c.sending();
    let mut prepare = Box::pin(sending.prepare_attachment(
        key.into(),
        &path,
        crate::sending::AttachmentKind::Document,
        None,
    ));
    let (request, reply) = tokio::select! {
        call = timeout(WAIT, calls.recv()) => call.unwrap().unwrap(),
        result = &mut prepare => panic!("early preparation: {:?}", result.err()),
    };
    assert_eq!(request.method, files::BEGIN_UPLOAD);
    assert!(chat.edit_message_content(ID, patch(), None).await.is_err());
    reply
        .send(Outcome::Payload(
            p::BeginUploadResponse {
                status: p::UploadStatus::Completed as i32,
                file: Some(file.clone()),
                upload_id: "done".into(),
                ..Default::default()
            }
            .encode_to_vec(),
        ))
        .unwrap();
    let prepared = prepare.await.unwrap();
    std::fs::remove_file(path).unwrap();
    for case in ["cancel", "denied", "file", "digest", "wrong body", "valid"] {
        let token = CancelToken::new();
        let mut work = Box::pin(chat.edit_message_content(ID, patch(), Some(token.clone())));
        let reply = held(
            &mut calls,
            &mut work,
            files::GET_FILE_INFO,
            p::GetFileInfoRequest {
                file_id: 81,
                file_access_context: None,
            },
        )
        .await;
        if case == "cancel" {
            token.cancel();
            assert!(work.await.is_err());
            continue;
        }
        if case == "denied" {
            reply
                .send(Outcome::Error(RpcError {
                    code: ErrorCode::NotFound as i32,
                    message: "private".into(),
                }))
                .unwrap();
            assert!(!work.await.unwrap_err().to_string().contains("private"));
            continue;
        }
        let mut info = file.clone();
        if case == "file" {
            info.file_id += 1;
        }
        if case == "digest" {
            info.sha256 = vec![0; 32].into();
        }
        reply
            .send(Outcome::Payload(
                p::GetFileInfoResponse {
                    file: Some(info),
                    ..Default::default()
                }
                .encode_to_vec(),
            ))
            .unwrap();
        if matches!(case, "file" | "digest") {
            assert!(work.await.is_err());
            continue;
        }
        let reply = held(
            &mut calls,
            &mut work,
            rpc::EDIT_MESSAGE,
            p::EditMessageRequest {
                target: sent().target,
                message_id: ID,
                media: Some(prepared.source.clone()),
                ..Default::default()
            },
        )
        .await;
        let doc = p::Document {
            file_id: if case == "valid" { 81 } else { 82 },
            ..Default::default()
        };
        let body = p::Message {
            media: Some(p::Media {
                media: Some(p::media::Media::Document(doc)),
            }),
            body_revision: Some(3),
            ..sent()
        };
        reply
            .send(Outcome::Payload(
                p::EditMessageResponse {
                    message: Some(body),
                    ..Default::default()
                }
                .encode_to_vec(),
            ))
            .unwrap();
        assert_eq!(work.await.is_ok(), case == "valid");
    }
    assert_eq!(
        chat.local_message(ID).await.unwrap().messages[0]
            .as_ref()
            .unwrap()
            .file_id,
        Some(81)
    );
    assert!(calls.try_recv().is_err());
    c.close().await;
    host.close().await;
}
