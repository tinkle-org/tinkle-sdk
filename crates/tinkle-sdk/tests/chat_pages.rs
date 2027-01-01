//! Independent handles share the store. Cached chat pages require no connection.
#[path = "support/push_enrollment.rs"]
mod push_enrollment;
#[expect(
    dead_code,
    reason = "these fixtures use Returning, not Bootstrap accept"
)]
mod support;
use prost::Message as _;
use std::{
    sync::{Arc, Barrier},
    time::Duration,
};
use tinkle_sdk::{
    chats::{ChatMessageKind as K, ChatRevision, ChatRevisionSubscription},
    ChatId, Client, Storage,
};
use tinkle_sdk_schema::proto as p;
use tinkle_sdk_storage::{CacheOps, MessageRow};

const OWNER: &str = "user:42";
const ROOM: &str = "target:room:7";

fn body(id: i64, revision: i64) -> p::Message {
    p::Message {
        message_id: id,
        from_id: 2,
        target: Some(p::Target {
            kind: Some(p::target::Kind::ChatId(7)),
        }),
        message: format!("body {id}/{revision}"),
        body_revision: Some(revision),
        accept_seq: Some(id),
        ..Default::default()
    }
}
fn ops(m: &p::Message) -> CacheOps {
    CacheOps {
        messages: vec![MessageRow {
            conversation_key: ROOM.into(),
            message_id: m.message_id,
            peer_kind: "room".into(),
            peer_id: 7,
            from_id: m.from_id,
            body: m.message.clone(),
            proto: m.encode_to_vec(),
            origin_stream: ROOM.into(),
            accept_seq: m.accept_seq,
            edit_date_secs: None,
            edit_date_nanos: None,
        }],
        message_body_revisions: vec![(m.message_id, m.body_revision.unwrap())],
        ..Default::default()
    }
}
async fn client(db: Arc<Storage>) -> Client {
    let c = Client::new_sqlite(
        support::config("127.0.0.1:1".parse().unwrap()),
        tinkle_sdk::TrustSource::Returning {
            trust: support::trust(),
            enrollment: tinkle_sdk::Enrollment::from_active_status(
                [9; 32],
                &push_enrollment::status(42),
            )
            .unwrap(),
        },
        db,
    );
    c.set_principal_user_id(42).await;
    c
}
fn security() -> syntra_core::secure_channel::ServerConfig {
    use syntra_core::secure_channel::{self, Secret32};
    struct Keys;
    impl secure_channel::KeyStore for Keys {
        fn lookup(&self, ctx: &secure_channel::Context) -> Result<Secret32, secure_channel::Error> {
            if ctx.epoch == 1 && ctx.handle == [8; 8] {
                Ok(Secret32::new([9; 32]))
            } else {
                Err(secure_channel::Error::Authentication)
            }
        }
    }
    let mut security = support::server_security();
    security.mode = syntra_core::secure_channel::Mode::Returning;
    security.store = Some(Arc::new(Keys));
    security
}
async fn next(revisions: &ChatRevisionSubscription) -> Option<ChatRevision> {
    tokio::time::timeout(Duration::from_secs(2), revisions.next())
        .await
        .unwrap()
        .unwrap()
}

#[tokio::test]
async fn cached_body_kinds_keep_identity_and_acceptance_order() {
    use p::{media::Media, media_attribute::Kind};
    let media = |v| Some(p::Media { media: Some(v) });
    let doc = |attrs: Vec<Option<Kind>>| {
        media(Media::Document(p::Document {
            id: 11,
            file_id: 23,
            mime_type: "audio/ogg".into(),
            file_name: "voice.ogg".into(),
            attributes: attrs
                .into_iter()
                .map(|kind| p::MediaAttribute { kind })
                .collect(),
            ..Default::default()
        }))
    };
    let audio = |voice_message| {
        Some(Kind::Audio(p::AudioMetadata {
            voice_message,
            duration_ms: 1000,
            title: Some("private title".into()),
            ..Default::default()
        }))
    };
    let video = Some(Kind::Video(Default::default()));
    let sticker = Some(Kind::Sticker(p::StickerMetadata {
        emoji: "🎈".into(),
        ..Default::default()
    }));
    let photo = |file_id| {
        media(Media::Photo(p::Photo {
            id: 13,
            file_id,
            ..Default::default()
        }))
    };
    let contact = media(Media::Contact(p::MessageContact {
        phone_number: "private number".into(),
        ..Default::default()
    }));
    let poll = media(Media::Poll(p::Poll {
        question: "Question?".into(),
        ..Default::default()
    }));
    let call = Some(p::CallMessageSummary {
        call: Some(p::CallReference {
            kind: Some(p::call_reference::Kind::GroupCallId(17)),
        }),
        media_kind: 2,
        ended: Some(p::CallEnded {
            reason: p::CallEndReason::Completed as i32,
            ended_at: Some(prost_types::Timestamp {
                seconds: 123,
                nanos: 0,
            }),
            duration_seconds: Some(0),
        }),
    });
    // A future length-delimited oneof arm (tag 6) decodes as a present Media with no known arm.
    let future_media = Some(p::Media::decode(&[0x32, 0x00][..]).unwrap());
    let cases = [
        (None, None, K::Text, None),
        (photo(19), None, K::Photo, Some(19)),
        (photo(-1), None, K::Photo, None),
        (doc(vec![]), None, K::Document, Some(23)),
        (
            doc(vec![Some(Kind::Image(Default::default()))]),
            None,
            K::Document,
            Some(23),
        ),
        (doc(vec![sticker]), None, K::Sticker, Some(23)),
        (doc(vec![video.clone()]), None, K::Video, Some(23)),
        (doc(vec![audio(false)]), None, K::Audio, Some(23)),
        (doc(vec![audio(true)]), None, K::Voice, Some(23)),
        (contact, None, K::Contact, None),
        (poll, None, K::Poll, None),
        (
            media(Media::Geo(Default::default())),
            None,
            K::Location,
            None,
        ),
        (None, call, K::Call, None),
        (
            None,
            Some(p::CallMessageSummary::default()),
            K::Unknown,
            None,
        ),
        (future_media, None, K::Unknown, None),
        (Some(p::Media::default()), call, K::Unknown, None),
        (photo(19), call, K::Unknown, None),
        (doc(vec![None]), None, K::Unknown, None),
        (doc(vec![audio(false), audio(true)]), None, K::Unknown, None),
        (doc(vec![audio(true), video]), None, K::Unknown, None),
    ];
    let db = Arc::new(Storage::open_in_memory().unwrap());
    let c = client(db.clone()).await;
    let chat = c.chat(ChatId::Room(7)).unwrap();
    for (index, (media, call_summary, _, _)) in cases.iter().enumerate() {
        let seq = index as i64 + 1;
        let m = p::Message {
            media: media.clone(),
            call_summary: *call_summary,
            accept_seq: Some(seq),
            message: if call_summary.is_some() {
                ""
            } else {
                "caption"
            }
            .into(),
            ..body(i64::MAX - seq, 7)
        };
        db.apply_journal_page_fenced(OWNER, ROOM, &ops(&m), seq, 0)
            .unwrap();
    }
    let snapshot = chat.local_messages(cases.len() as u32).await.unwrap();
    assert_eq!(snapshot.messages.len(), cases.len());
    for (index, (m, (_, _, kind, file))) in snapshot.messages.iter().zip(cases).enumerate() {
        assert_eq!(
            (
                m.target_key.as_str(),
                m.message_id,
                m.from_id,
                m.body_revision
            ),
            (ROOM, i64::MAX - index as i64 - 1, 2, Some(7))
        );
        assert_eq!((m.kind, m.file_id), (kind, file));
        if kind == K::Call {
            let summary = chat
                .local_call_summary(m.message_id)
                .await
                .unwrap()
                .unwrap();
            assert!(summary.group && summary.video);
            assert_eq!(summary.duration_seconds, Some(0));
            assert_eq!(summary.ended_at_millis, 123_000);
        }
        assert_eq!(
            m.sticker_emoji.as_deref(),
            (kind == K::Sticker).then_some("🎈")
        );
        assert_eq!(
            m.text,
            match kind {
                K::Poll => "Question?",
                K::Contact | K::Location | K::Call | K::Unknown => "",
                _ => "caption",
            }
        );
    }
}

#[tokio::test]
async fn independent_writers_same_cursor_last_body_and_removal_survive_lost_hints() {
    let dir = tempfile::tempdir().unwrap();
    let file = dir.path().join("state.sqlite");
    let file = file.to_str().unwrap();
    let db = Arc::new(Storage::open(file).unwrap());
    let external = Arc::new(Storage::open(file).unwrap());
    let c = client(db.clone()).await;
    let revisions = c.subscribe_chat_revisions(42).await.unwrap();
    let initial = next(&revisions).await.unwrap();
    let chat = c.chat(ChatId::Room(7)).unwrap();
    assert!(chat.local_messages(2).await.unwrap().messages.is_empty());
    // Two independent transactions compete at exactly the same journal position.
    let start = Arc::new(Barrier::new(2));
    std::thread::scope(|threads| {
        for (writer, rev) in [(&db, 1), (&external, 2)] {
            let start = start.clone();
            threads.spawn(move || {
                start.wait();
                writer
                    .apply_journal_page_fenced(OWNER, ROOM, &ops(&body(1, rev)), 5, 0)
                    .unwrap();
            });
        }
    });
    let changed = next(&revisions).await.unwrap();
    let snapshot = chat.local_messages(2).await.unwrap();
    assert_eq!(snapshot.revision, changed.revision);
    assert!(snapshot.revision > initial.revision);
    assert_eq!(snapshot.messages[0].text, "body 1/2");
    // More local writes than the one-slot mailbox can retain. Drop/cancel a pull as well.
    for id in 2..=12 {
        db.apply_journal_page_fenced(OWNER, ROOM, &ops(&body(id, 1)), 5, 0)
            .unwrap();
    }
    let changed = next(&revisions).await.unwrap();
    let latest = chat.local_message_page(None, 2).await.unwrap();
    assert_eq!(latest.revision, changed.revision);
    assert_eq!(
        latest
            .messages
            .iter()
            .map(|m| m.message_id)
            .collect::<Vec<_>>(),
        [11, 12]
    );
    assert!(
        tokio::time::timeout(Duration::from_millis(20), revisions.next())
            .await
            .is_err()
    );
    // No further same-handle wake: an independent writer removes the final message.
    let remove = async {
        tokio::time::sleep(Duration::from_millis(25)).await;
        external
            .apply_journal_page_fenced(
                OWNER,
                ROOM,
                &CacheOps {
                    remove_messages: vec![(ROOM.into(), 12)],
                    ..Default::default()
                },
                5,
                0,
            )
            .unwrap();
    };
    let (changed, _) = tokio::join!(next(&revisions), remove);
    let new = chat.local_message_page(None, 2).await.unwrap();
    assert_eq!(new.revision, changed.unwrap().revision);
    assert_eq!(new.messages[1].message_id, 11);
    assert!(new.revision > latest.revision);
    assert!(chat.local_message_page(latest.older, 2).await.is_err());
    assert_eq!(new.messages[0].message_id, 10);
    let older = chat.local_message_page(new.older, 2).await.unwrap();
    assert_eq!(older.revision, new.revision);
    assert_eq!(older.messages[0].message_id, 8);
    assert_eq!(db.load_journal(OWNER, ROOM).unwrap(), Some(5));
    let reopened = client(Arc::new(Storage::open(file).unwrap())).await;
    let late = reopened.subscribe_chat_revisions(42).await.unwrap();
    assert_eq!(next(&late).await.unwrap().revision, new.revision);
}

#[tokio::test]
async fn paged_history_returns_more_than_one_wire_page_without_sorting_by_id() {
    use syntra_core::proto::{frame::Body, rpc_result::Outcome, Frame, RpcResult};
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let cfg = support::config(listener.local_addr().unwrap());
    let server = tokio::spawn(async move {
        let (s, _) = listener.accept().await.unwrap();
        let h = support::accept_with_security(s, security(), |r, _| async move {
            if r.method.ends_with("/GetSessions") {
                return empty_sessions();
            }
            assert!(r.method.ends_with("/GetHistory"));
            let request = p::GetHistoryRequest::decode(&*r.payload).unwrap();
            let first = request.offset_id.is_none();
            assert_eq!(request.limit, if first { 100 } else { 50 });
            if !first {
                assert_eq!(request.offset_id, Some(9876));
            }
            let messages = (if first { 38..=137 } else { 1..=37 })
                .map(|seq| p::Message {
                    accept_seq: Some(seq),
                    ..body(1000 - seq, 1)
                })
                .collect();
            let page = p::GetHistoryResponse {
                messages,
                more_available: Some(first),
                offset_id_offset: first.then_some(9876),
                ..Default::default()
            };
            Frame {
                version: 1,
                request_id: 1,
                body: Some(Body::Result(RpcResult {
                    outcome: Some(Outcome::Payload(page.encode_to_vec())),
                })),
            }
        })
        .await
        .unwrap();
        while !h.is_closed() {
            tokio::time::sleep(Duration::from_millis(5)).await;
        }
        h.close().await;
    });
    let c = Client::new_sqlite(
        cfg,
        support::source(),
        Arc::new(Storage::open_in_memory().unwrap()),
    );
    push_enrollment::restore(&c, &support::trust(), 42).await;
    let chat = c.chat(ChatId::Room(7)).unwrap();
    let revisions = c.subscribe_chat_revisions(42).await.unwrap();
    let initial = next(&revisions).await.unwrap();
    let first = c
        .load_history_page(p::GetHistoryRequest {
            target: body(1, 1).target,
            limit: 100,
            ..Default::default()
        })
        .await
        .unwrap();
    assert!(next(&revisions).await.unwrap().revision > initial.revision);
    let head = chat.local_message_page(None, 150).await.unwrap();
    assert_eq!(head.messages.len(), 100);
    assert_eq!(first.offset_id_offset, Some(9876));
    let last = c
        .load_history_page(p::GetHistoryRequest {
            target: body(1, 1).target,
            offset_id: first.offset_id_offset,
            limit: 50,
            ..Default::default()
        })
        .await
        .unwrap();
    assert_eq!(last.more_available, Some(false));
    let changed = next(&revisions).await.unwrap();
    let snapshot = chat.local_message_page(None, 150).await.unwrap();
    assert_eq!(snapshot.revision, changed.revision);
    assert_eq!(snapshot.messages.len(), 137);
    assert!(snapshot.older.is_none());
    assert!(snapshot
        .messages
        .windows(2)
        .all(|w| w[0].message_id > w[1].message_id));
    c.close().await;
    server.await.unwrap();
}

#[tokio::test]
async fn cancellation_wipe_switch_aba_close_and_drop_are_terminal() {
    let db = Arc::new(Storage::open_in_memory().unwrap());
    let c = client(db.clone()).await;
    assert!(c.subscribe_chat_revisions(2).await.is_err());
    assert!(c.local_chat_page(None, None, 101).await.is_err());
    let revisions = c.subscribe_chat_revisions(42).await.unwrap();
    assert!(next(&revisions).await.is_some());
    let stop = async {
        tokio::task::yield_now().await;
        revisions.stop();
        revisions.stop();
    };
    let (waiting, ()) = tokio::join!(next(&revisions), stop);
    assert!(waiting.is_none() && next(&revisions).await.is_none());
    let revisions = c.subscribe_chat_revisions(42).await.unwrap();
    db.clear_principal(OWNER).unwrap();
    assert!(next(&revisions).await.is_none());
    let revisions = c.subscribe_chat_revisions(42).await.unwrap();
    c.set_principal_user_id(2).await;
    c.set_principal_user_id(42).await;
    assert!(next(&revisions).await.is_none());
    let revisions = c.subscribe_chat_revisions(42).await.unwrap();
    c.close().await;
    assert!(next(&revisions).await.is_none());
    let revisions = c.subscribe_chat_revisions(42).await.unwrap();
    drop(c);
    assert!(next(&revisions).await.is_none());
}

fn empty_sessions() -> syntra_core::proto::Frame {
    use syntra_core::proto::{frame::Body, rpc_result::Outcome, Frame, RpcResult};
    Frame {
        version: 1,
        request_id: 1,
        body: Some(Body::Result(RpcResult {
            outcome: Some(Outcome::Payload(vec![])),
        })),
    }
}

#[tokio::test]
async fn history_and_dialog_return_stored_winners_in_chat_pages() {
    use syntra_core::proto::{frame::Body, rpc_result::Outcome, Frame, RpcResult};
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let config = support::config(listener.local_addr().unwrap());
    let server = tokio::spawn(async move {
        let (s, _) = listener.accept().await.unwrap();
        let h = support::accept_with_security(s, security(), |r, _| async move {
            if r.method.ends_with("/GetSessions") {
                return empty_sessions();
            }
            let stale = body(1, 1);
            let payload = if r.method.ends_with("/GetDialogs") {
                p::GetDialogsResponse {
                    dialogs: vec![p::Dialog {
                        target: stale.target,
                        top_message: 1,
                        space_id: (1 << 53) + 1,
                        unread_mention_count: None,
                        unread_reaction_count: Some(0),
                        ..Default::default()
                    }],
                    messages: vec![stale],
                    ..Default::default()
                }
                .encode_to_vec()
            } else {
                assert!(r.method.ends_with("/GetHistory"));
                let req = p::GetHistoryRequest::decode(r.payload.as_slice()).unwrap();
                let observed = if req.limit == 1 {
                    p::Message {
                        media: Some(p::Media {
                            media: Some(p::media::Media::Poll(p::Poll {
                                question: "Updated question".into(),
                                ..Default::default()
                            })),
                        }),
                        ..body(1, 8)
                    }
                } else {
                    stale
                };
                p::GetHistoryResponse {
                    messages: vec![observed],
                    more_available: Some(false),
                    ..Default::default()
                }
                .encode_to_vec()
            };
            Frame {
                version: 1,
                request_id: 1,
                body: Some(Body::Result(RpcResult {
                    outcome: Some(Outcome::Payload(payload)),
                })),
            }
        })
        .await
        .unwrap();
        while !h.is_closed() {
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
        h.close().await;
    });
    let db = Arc::new(Storage::open_in_memory().unwrap());
    let c = Client::new_sqlite(config, support::source(), db.clone());
    push_enrollment::restore(&c, &support::trust(), 42).await;
    db.apply_journal_page_fenced(OWNER, ROOM, &ops(&body(1, 7)), 5, 0)
        .unwrap();
    let loaded_history = c
        .load_history(p::GetHistoryRequest {
            target: body(1, 1).target,
            limit: 2,
            ..Default::default()
        })
        .await
        .unwrap();
    assert_eq!(loaded_history.messages, [body(1, 7)]);
    let dialogs = c.load_dialogs(Default::default()).await.unwrap();
    assert_eq!(dialogs.messages, [body(1, 7)]);
    let revisions = c.subscribe_chat_revisions(42).await.unwrap();
    let initial = next(&revisions).await.unwrap();
    let snapshot = c.local_chats(1).await.unwrap();
    assert_eq!(snapshot.revision, initial.revision);
    assert_eq!(snapshot.chats.len(), 1);
    let d = &snapshot.chats[0];
    assert_eq!(
        (d.space_id, d.unread_mention_count, d.unread_reaction_count),
        ((1 << 53) + 1, None, Some(0))
    );
    assert_eq!(d.preview.as_ref().unwrap().text, "body 1/7");
    let chat = c.chat(ChatId::Room(7)).unwrap();
    assert_eq!(
        chat.local_messages(2).await.unwrap().messages[0].body_revision,
        Some(7)
    );
    // The one-page read runs independently of the waiting subscription.
    let req = p::GetHistoryRequest {
        target: body(1, 8).target,
        limit: 1,
        ..Default::default()
    };
    let (page, changed) = tokio::join!(c.load_history_page(req), next(&revisions));
    assert_eq!(page.unwrap().messages[0].body_revision, Some(8));
    let snapshot = chat.local_messages(2).await.unwrap();
    assert_eq!(snapshot.revision, changed.unwrap().revision);
    assert_eq!(snapshot.messages[0].kind, K::Poll);
    assert_eq!(snapshot.messages[0].text, "Updated question");
    assert_eq!(db.load_journal(OWNER, ROOM).unwrap(), Some(5));
    c.close().await;
    server.await.unwrap();
}
