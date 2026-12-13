//! The store is shared by independent handles; rendering never needs a connected client.
mod support;
use prost::Message as _;
use std::{
    sync::{Arc, Barrier},
    time::Duration,
};
use tinkle_sdk::{views::AppViewSubscription, Client, Storage};
use tinkle_sdk_schema::proto as p;
use tinkle_sdk_storage::{CacheOps, MessageRow};

const OWNER: &str = "user:1";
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
        support::source(),
        db,
    );
    c.set_principal_user_id(1).await;
    c
}
async fn open(c: &Client) -> AppViewSubscription {
    c.open_conversation_view(OWNER.into(), ROOM.into(), 2)
        .await
        .unwrap()
}
async fn next(v: &AppViewSubscription) -> Option<tinkle_sdk::views::Reset> {
    tokio::time::timeout(Duration::from_secs(2), v.next())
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
    let call = Some(p::CallMessageSummary::default());
    // A future length-delimited oneof arm (tag 6) decodes as a present Media with no known arm.
    let future_media = Some(p::Media::decode(&[0x32, 0x00][..]).unwrap());
    let cases = [
        (None, None, "text", None),
        (photo(19), None, "photo", Some(19)),
        (photo(-1), None, "photo", None),
        (doc(vec![]), None, "document", Some(23)),
        (
            doc(vec![Some(Kind::Image(Default::default()))]),
            None,
            "document",
            Some(23),
        ),
        (doc(vec![sticker]), None, "sticker", Some(23)),
        (doc(vec![video.clone()]), None, "video", Some(23)),
        (doc(vec![audio(false)]), None, "audio", Some(23)),
        (doc(vec![audio(true)]), None, "voice", Some(23)),
        (contact, None, "contact", None),
        (poll, None, "poll", None),
        (
            media(Media::Geo(Default::default())),
            None,
            "location",
            None,
        ),
        (None, call, "call", None),
        (future_media, None, "unknown", None),
        (Some(p::Media::default()), call, "unknown", None),
        (photo(19), call, "unknown", None),
        (doc(vec![None]), None, "unknown", None),
        (doc(vec![audio(false), audio(true)]), None, "unknown", None),
        (doc(vec![audio(true), video]), None, "unknown", None),
    ];
    let db = Arc::new(Storage::open_in_memory().unwrap());
    let c = client(db.clone()).await;
    let view = c
        .open_conversation_view(OWNER.into(), ROOM.into(), cases.len() as u32)
        .await
        .unwrap();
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
    let reset = next(&view).await.unwrap();
    assert_eq!(reset.messages.len(), cases.len());
    for (index, (m, (_, call, kind, file))) in reset.messages.iter().zip(cases).enumerate() {
        assert_eq!(
            (
                m.target_key.as_str(),
                m.message_id,
                m.from_id,
                m.body_revision
            ),
            (ROOM, i64::MAX - index as i64 - 1, 2, Some(7))
        );
        assert_eq!((m.kind.as_str(), m.file_id), (kind, file));
        assert_eq!(
            m.sticker_emoji.as_deref(),
            (kind == "sticker").then_some("🎈")
        );
        assert_eq!(
            m.text,
            if kind == "poll" {
                "Question?"
            } else if call.is_some() {
                ""
            } else {
                "caption"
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
    let view = open(&c).await;
    let initial = next(&view).await.unwrap();
    assert!(initial.messages.is_empty());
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
    let reset = next(&view).await.unwrap();
    assert!(reset.revision > initial.revision);
    assert_eq!(reset.messages[0].text, "body 1/2");
    // More local writes than the one-slot mailbox can retain. Drop/cancel a pull as well.
    for id in 2..=12 {
        db.apply_journal_page_fenced(OWNER, ROOM, &ops(&body(id, 1)), 5, 0)
            .unwrap();
    }
    let latest = next(&view).await.unwrap();
    assert_eq!(
        latest
            .messages
            .iter()
            .map(|m| m.message_id)
            .collect::<Vec<_>>(),
        [11, 12]
    );
    assert!(tokio::time::timeout(Duration::from_millis(20), view.next())
        .await
        .is_err());
    // No further same-handle wake: an independent writer removes the final displayed row.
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
    let (new, _) = tokio::join!(next(&view), remove);
    let new = new.unwrap();
    assert_eq!(new.messages[1].message_id, 11);
    assert!(new.revision > latest.revision);
    view.load_older().await.unwrap();
    let older = next(&view).await.unwrap();
    assert_eq!(older.before_id, Some(10));
    assert_eq!(older.messages[0].message_id, 8);
    assert_eq!(db.load_journal(OWNER, ROOM).unwrap(), Some(5));
    let reopened = client(Arc::new(Storage::open(file).unwrap())).await;
    assert_eq!(
        next(&open(&reopened).await).await.unwrap().revision,
        new.revision
    );
}

#[tokio::test]
async fn paged_history_renders_more_than_one_wire_page_without_sorting_by_id() {
    use syntra_core::proto::{frame::Body, rpc_result::Outcome, Frame, RpcResult};
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let cfg = support::config(listener.local_addr().unwrap());
    let server = tokio::spawn(async move {
        let (s, _) = listener.accept().await.unwrap();
        let h = support::accept(s, |r, _| async move {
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
    c.set_principal_user_id(1).await;
    c.connect().await.unwrap();
    let view = c
        .open_conversation_view(OWNER.into(), ROOM.into(), 150)
        .await
        .unwrap();
    view.refresh().await.unwrap();
    assert_eq!(next(&view).await.unwrap().messages.len(), 100);
    view.load_older().await.unwrap();
    let reset = next(&view).await.unwrap();
    assert_eq!(reset.messages.len(), 137);
    assert!(!reset.can_load_older);
    assert!(reset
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
    assert!(c.open_dialogs_view("user:2".into(), 1).await.is_err());
    assert!(c.open_dialogs_view(OWNER.into(), 101).await.is_err());
    let view = open(&c).await;
    assert!(next(&view).await.is_some());
    let stop = async {
        tokio::task::yield_now().await;
        view.stop();
        view.stop();
    };
    let (a, b, ()) = tokio::join!(next(&view), next(&view), stop);
    assert!(a.is_none() && b.is_none());
    let view = open(&c).await;
    db.clear_principal(OWNER).unwrap();
    assert!(next(&view).await.is_none());
    assert!(view.refresh().await.is_err());
    let view = open(&c).await;
    c.set_principal_user_id(2).await;
    c.set_principal_user_id(1).await;
    assert!(next(&view).await.is_none());
    let view = open(&c).await;
    c.close().await;
    assert!(next(&view).await.is_none());
    let view = open(&c).await;
    drop(c);
    assert!(next(&view).await.is_none());
}

#[tokio::test]
async fn history_and_dialog_return_stored_winners_and_views_render_them() {
    use syntra_core::proto::{frame::Body, rpc_result::Outcome, Frame, RpcResult};
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let config = support::config(listener.local_addr().unwrap());
    let server = tokio::spawn(async move {
        let (s, _) = listener.accept().await.unwrap();
        let h = support::accept(s, |r, _| async move {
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
    c.set_principal_user_id(1).await;
    c.connect().await.unwrap();
    db.apply_journal_page_fenced(OWNER, ROOM, &ops(&body(1, 7)), 5, 0)
        .unwrap();
    let history = c
        .load_history(p::GetHistoryRequest {
            target: body(1, 1).target,
            limit: 2,
            ..Default::default()
        })
        .await
        .unwrap();
    assert_eq!(history.messages, [body(1, 7)]);
    let dialogs = c.load_dialogs(Default::default()).await.unwrap();
    assert_eq!(dialogs.messages, [body(1, 7)]);
    let v = c.open_dialogs_view(OWNER.into(), 1).await.unwrap();
    let reset = next(&v).await.unwrap();
    assert_eq!(reset.dialogs.len(), 1);
    let d = &reset.dialogs[0];
    assert_eq!(
        (d.space_id, d.unread_mention_count, d.unread_reaction_count),
        ((1 << 53) + 1, None, Some(0))
    );
    assert_eq!(reset.messages[0].text, "body 1/7");
    let v = open(&c).await;
    v.refresh().await.unwrap();
    assert_eq!(next(&v).await.unwrap().messages[0].body_revision, Some(7));
    // The named mobile read uses this one-page path, independently of the waiting view.
    let req = p::GetHistoryRequest {
        target: body(1, 8).target,
        limit: 1,
        ..Default::default()
    };
    let (page, reset) = tokio::join!(c.load_history_page(req), next(&v));
    assert_eq!(page.unwrap().messages[0].body_revision, Some(8));
    let reset = reset.unwrap();
    assert_eq!(reset.messages[0].kind, "poll");
    assert_eq!(reset.messages[0].text, "Updated question");
    assert_eq!(db.load_journal(OWNER, ROOM).unwrap(), Some(5));
    c.close().await;
    server.await.unwrap();
}
