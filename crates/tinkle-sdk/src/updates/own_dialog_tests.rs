//! Encrypted Returning session. Hold individual replies to separate dispatch,
//! cancellation, authoritative readback and the test-only recipient checkpoint.
use super::*;
use crate::{
    own_dialog::{Command, Outcome},
    session_review_tests::support,
};
use p::update::Change;
use syntra_core::{
    proto::{frame, rpc_result, Frame, RpcError, RpcRequest, RpcResult},
    secure_channel::{self, Secret32},
    ErrorCode,
};
use tinkle_sdk_schema::methods::{accountservice, messagesservice as rpc};
use tokio::sync::{mpsc, oneshot};

const OWNER: &str = "user:42";
const ROOM: &str = "target:room:7";
const SOURCE: i64 = i64::MAX;

#[path = "dialog_delivery_tests.rs"]
mod delivery;

fn peer() -> p::Target {
    parse_target_key(ROOM).unwrap()
}

fn row(id: i64, rev: i64, text: Option<&str>) -> p::Dialog {
    p::Dialog {
        target: Some(peer()),
        draft_dialog_id: Some(id),
        draft_revision: Some(rev),
        draft: text.map(|message| p::DraftMessage {
            message: message.into(),
            ..Default::default()
        }),
        ..Default::default()
    }
}

fn changed(d: &p::Dialog) -> p::Update {
    p::Update {
        change: Some(p::update::Change::DraftChanged(p::DraftChanged {
            target: d.target,
            draft_dialog_id: d.draft_dialog_id.unwrap(),
            draft_revision: d.draft_revision.unwrap(),
            draft: d.draft.clone(),
        })),
    }
}

pub(super) struct Keys;
impl secure_channel::KeyStore for Keys {
    fn lookup(&self, _: &secure_channel::Context) -> Result<Secret32, secure_channel::Error> {
        Ok(Secret32::new([9; 32]))
    }
}

pub(super) fn client(config: crate::ClientConfig, db: Arc<Storage>, handle: u8) -> Client {
    let mut enrollment = crate::Enrollment::new([9; 32], [handle; 8], 1).unwrap();
    enrollment.active_user_id = Some(42);
    Client::new_sqlite(
        config,
        TrustSource::Returning {
            trust: support::trust(),
            enrollment,
        },
        db,
    )
}

type Reply = oneshot::Sender<rpc_result::Outcome>;
pub(super) struct Gateway {
    host: syntra_net::tcp::HostHandle,
    requests: mpsc::Receiver<(RpcRequest, Reply)>,
}

pub(super) async fn connected(db: Arc<Storage>) -> (Client, Gateway) {
    connected_as(db, 8).await
}

pub(super) async fn connected_as(db: Arc<Storage>, handle: u8) -> (Client, Gateway) {
    connected_with_replies(db, handle, |r| {
        (r.method == accountservice::GET_SESSIONS).then(Vec::new)
    })
    .await
}

pub(super) async fn connected_with_replies(
    db: Arc<Storage>,
    handle: u8,
    automatic: impl Fn(&RpcRequest) -> Option<Vec<u8>> + Send + Sync + 'static,
) -> (Client, Gateway) {
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let c = client(support::config(listener.local_addr().unwrap()), db, handle);
    c.set_principal_user_id(42).await;
    let (tx, requests) = mpsc::channel(4);
    let server = async {
        let mut security = support::server_security();
        security.mode = secure_channel::Mode::Returning;
        security.store = Some(Arc::new(Keys));
        support::accept_with_security(listener.accept().await.unwrap().0, security, move |r, _| {
            let tx = tx.clone();
            let response = automatic(&r);
            async move {
                let outcome = if let Some(payload) = response {
                    rpc_result::Outcome::Payload(payload)
                } else {
                    let (reply, rx) = oneshot::channel();
                    tx.send((r, reply)).await.unwrap();
                    rx.await.unwrap_or(rpc_result::Outcome::Payload(vec![]))
                };
                Frame {
                    body: Some(frame::Body::Result(RpcResult {
                        outcome: Some(outcome),
                    })),
                    ..Default::default()
                }
            }
        })
        .await
        .unwrap()
    };
    let (result, host) = tokio::join!(c.connect(), server);
    result.unwrap();
    (c, Gateway { host, requests })
}

impl Gateway {
    pub(super) async fn notify_call(&self, entry: &p::Update) {
        self.host
            .host
            .notify(
                prost_types::Any {
                    type_url: tinkle_sdk_schema::sync::CALL_UPDATE_URL.into(),
                    value: entry.encode_to_vec(),
                }
                .encode_to_vec(),
            )
            .await
            .unwrap();
    }

    pub(super) async fn next(&mut self) -> (RpcRequest, Reply) {
        timeout(PAGE_TIME, self.requests.recv())
            .await
            .unwrap()
            .unwrap()
    }

    pub(super) async fn request(&mut self, method: &str, req: impl Message) -> Reply {
        let (r, reply) = self.next().await;
        assert_eq!(r.method, method);
        assert_eq!(r.payload, req.encode_to_vec());
        reply
    }

    pub(super) async fn dialogs(&mut self, cursor: Option<&str>) -> Reply {
        self.request(
            rpc::GET_DIALOGS,
            p::GetDialogsRequest {
                limit: Some(100),
                cursor: cursor.map(String::from),
                ..Default::default()
            },
        )
        .await
    }

    pub(super) async fn readback(&mut self, d: &p::Dialog) {
        respond(self.dialogs(None).await, page(d));
    }

    pub(super) async fn close(self, c: Client) {
        c.close().await;
        self.host.close().await;
        assert!(self.requests.is_empty());
    }
}

fn respond(reply: Reply, payload: Vec<u8>) {
    reply.send(rpc_result::Outcome::Payload(payload)).unwrap();
}

fn page(d: &p::Dialog) -> Vec<u8> {
    p::GetDialogsResponse {
        dialogs: vec![d.clone()],
        ..Default::default()
    }
    .encode_to_vec()
}

async fn local(c: &Client) -> crate::own_dialog::Snapshot {
    timeout(PAGE_TIME, c.local_own_dialog(42, peer()))
        .await
        .unwrap()
        .unwrap()
        .unwrap()
}

#[tokio::test]
async fn local_basis_conditions_save_and_clear_across_competition_and_recreation() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("dialogs");
    let open = || Arc::new(Storage::open(path.to_str().unwrap()).unwrap());
    let db = open();
    let (c, mut server) = connected(db.clone()).await;
    assert!(c.local_own_dialog(42, peer()).await.unwrap().is_none());
    assert!(c.local_own_dialog(43, peer()).await.is_err());
    assert!(server.requests.is_empty());

    let empty = row(SOURCE, 0, None);
    let (loaded, ()) = tokio::join!(c.load_own_dialog(42, peer()), server.readback(&empty));
    let basis = local(&c).await.basis.unwrap();
    assert_eq!(loaded.unwrap().basis.as_ref(), Some(&basis));
    assert_eq!(basis.len(), 64);
    let save = |basis| Command::Save {
        basis,
        text: "mine".into(),
    };
    let saved = row(SOURCE, 1, Some("mine"));
    let command = save(basis.clone());
    let (result, ()) = tokio::join!(c.own_dialog_command(42, peer(), command), async {
        server.readback(&empty).await;
        let request = p::SetDraftRequest {
            target: Some(peer()),
            draft: saved.draft.clone(),
            expected_dialog_id: Some(SOURCE),
            expected_draft_revision: Some(0),
        };
        respond(server.request(rpc::SET_DRAFT, request).await, vec![]);
        server.readback(&saved).await;
    });
    assert!(matches!(result.unwrap().outcome, Outcome::Confirmed));
    let original = local(&c).await.basis.unwrap();
    assert_ne!(original, basis);

    // Neither a later revision nor a recreated source with the same revision
    // can be substituted for the pair the editor captured.
    let newer = row(SOURCE, 2, Some("newer"));
    let recreated = row(3, 1, Some("recreated"));
    for (command, current) in [
        (save(original.clone()), &newer),
        (Command::Clear { basis: original }, &recreated),
    ] {
        let (result, ()) = tokio::join!(
            c.own_dialog_command(42, peer(), command),
            server.readback(current)
        );
        assert!(matches!(result.unwrap().outcome, Outcome::Stale));
        assert_eq!(local(&c).await.dialog, *current);
    }
    let clear = Command::Clear {
        basis: local(&c).await.basis.unwrap(),
    };
    let cleared = row(3, 2, None);
    let (result, ()) = tokio::join!(c.own_dialog_command(42, peer(), clear), async {
        server.readback(&recreated).await;
        let request = p::SetDraftRequest {
            target: Some(peer()),
            draft: None,
            expected_dialog_id: Some(3),
            expected_draft_revision: Some(1),
        };
        let reply = p::SetDraftResponse {
            updates: vec![changed(&saved), changed(&saved)],
        };
        respond(
            server.request(rpc::SET_DRAFT, request).await,
            reply.encode_to_vec(),
        );
        server.readback(&cleared).await;
    });
    assert!(matches!(result.unwrap().outcome, Outcome::Confirmed));
    assert_eq!(local(&c).await.dialog, cleared);
    assert_eq!(db.load_journal(OWNER, ROOM).unwrap(), None);
    assert!(db.own_dialog_proto("user:43", "room", 7).unwrap().is_none());
    server.close(c).await;
    drop(db);

    let db = open();
    let config = support::config("127.0.0.1:1".parse().unwrap());
    let offline = |handle| client(config.clone(), db.clone(), handle);
    let a = offline(8);
    a.set_principal_user_id(42).await;
    let reopened = local(&a).await;
    assert_eq!(reopened.dialog, cleared);
    let b = offline(9);
    b.set_principal_user_id(42).await;
    assert_ne!(local(&b).await.basis, reopened.basis);
    db.mark_rebuild(OWNER, ROOM).unwrap();
    assert!(a.local_own_dialog(42, peer()).await.unwrap().is_none());
    a.close().await;
    b.close().await;
}

#[tokio::test]
async fn desired_pin_and_space_repair_unfiltered_without_replaying_uncertain_writes() {
    let db = Arc::new(Storage::open_in_memory().unwrap());
    let (c, mut server) = connected(db.clone()).await;
    let pin = |pinned| Command::Pin { pinned };
    let mov = |space_id| Command::MoveToSpace { space_id };
    assert!(c.own_dialog_command(43, peer(), pin(true)).await.is_err());
    assert!(c.own_dialog_command(42, peer(), mov(-1)).await.is_err());
    assert!(server.requests.is_empty());
    let mut current = row(7, 5, Some("keep"));
    let revisions = c.subscribe_chat_revisions(42).await.unwrap();
    let mut before = revisions.next().await.unwrap().unwrap();
    for (command, lost) in [
        (pin(true), false),
        (mov(i64::MAX), false),
        (pin(false), true),
        (mov(0), true),
    ] {
        let target = Some(peer());
        let expected = match command {
            Command::Pin { pinned } => {
                current.pinned = pinned;
                let request = p::SetDialogPinRequest { target, pinned };
                (rpc::SET_DIALOG_PIN, request.encode_to_vec())
            }
            Command::MoveToSpace { space_id } => {
                current.space_id = space_id;
                let request = p::MoveDialogToSpaceRequest { target, space_id };
                (rpc::MOVE_DIALOG_TO_SPACE, request.encode_to_vec())
            }
            _ => unreachable!(),
        };
        let (result, ()) = tokio::join!(c.own_dialog_command(42, peer(), command), async {
            let (r, reply) = server.next().await;
            assert_eq!((r.method.as_str(), r.payload), expected);
            respond(reply, if lost { vec![255] } else { vec![] });
            let continuation = p::GetDialogsResponse {
                next_cursor: Some(" next /+ ".into()),
                ..Default::default()
            };
            respond(server.dialogs(None).await, continuation.encode_to_vec());
            respond(server.dialogs(Some(" next /+ ")).await, page(&current));
        });
        let receipt = result.unwrap();
        assert!(matches!(
            (receipt.outcome, lost),
            (Outcome::Confirmed, false) | (Outcome::Unconfirmed, true)
        ));
        assert_eq!(receipt.snapshot.unwrap().dialog, current);
        let after = timeout(PAGE_TIME, revisions.next())
            .await
            .unwrap()
            .unwrap()
            .unwrap();
        assert!(after.revision > before.revision);
        before = after;
        assert_eq!(local(&c).await.dialog, current);
    }
    let (result, ()) = tokio::join!(c.own_dialog_command(42, peer(), pin(true)), async {
        let (req, reply) = server.next().await;
        assert_eq!(req.method, rpc::SET_DIALOG_PIN);
        respond(reply, vec![]);
        respond(server.dialogs(None).await, vec![255]);
    });
    let receipt = result.unwrap();
    assert!(matches!(receipt.outcome, Outcome::Confirmed));
    assert!(receipt.snapshot.is_none());
    assert_eq!(local(&c).await.dialog, current);
    assert_eq!(db.load_journal(OWNER, ROOM).unwrap(), None);
    server.close(c).await;
}

#[tokio::test]
async fn plain_save_preserves_formatted_and_reply_drafts_until_explicit_clear() {
    let (c, mut server) = connected(Arc::new(Storage::open_in_memory().unwrap())).await;
    for revision in [1, 3] {
        let mut current = row(SOURCE, revision, Some("a🙂b"));
        let draft = current.draft.as_mut().unwrap();
        if revision == 1 {
            draft.entities.push(p::Entity {
                r#type: p::EntityType::CustomEmoji as i32,
                offset: 1,
                length: 2,
                custom_emoji_id: 9,
                asset_version: Some(1),
                fallback_text: Some("🙂".into()),
                ..Default::default()
            });
        } else {
            draft.reply_to_message_id = i64::MAX;
        }
        let (loaded, ()) = tokio::join!(c.load_own_dialog(42, peer()), server.readback(&current));
        assert_eq!(loaded.unwrap().dialog, current);
        let basis = local(&c).await.basis.unwrap();
        let save = Command::Save {
            basis: basis.clone(),
            text: "edited".into(),
        };
        let (result, ()) = tokio::join!(
            timeout(PAGE_TIME, c.own_dialog_command(42, peer(), save)),
            server.readback(&current)
        );
        let receipt = result.unwrap().unwrap();
        assert!(matches!(receipt.outcome, Outcome::Rejected));
        assert_eq!(receipt.snapshot.unwrap().dialog, current);
        let restore = c.send_restored_draft(42, peer(), "a🙂b".into(), basis.clone());
        let (result, ()) = tokio::join!(timeout(PAGE_TIME, restore), server.readback(&current));
        assert!(matches!(result.unwrap(), Err(crate::SendError::Conflict)));
        assert_eq!(local(&c).await.dialog, current);
        assert!(server.requests.is_empty());

        let clear = Command::Clear { basis };
        let cleared = row(SOURCE, revision + 1, None);
        let (result, ()) = tokio::join!(c.own_dialog_command(42, peer(), clear), async {
            server.readback(&current).await;
            let request = p::SetDraftRequest {
                target: Some(peer()),
                draft: None,
                expected_dialog_id: Some(SOURCE),
                expected_draft_revision: Some(revision),
            };
            respond(server.request(rpc::SET_DRAFT, request).await, vec![]);
            server.readback(&cleared).await;
        });
        assert!(matches!(result.unwrap().outcome, Outcome::Confirmed));
        assert_eq!(local(&c).await.dialog, cleared);
    }
    server.close(c).await;
}

#[tokio::test]
async fn draft_clear_zero_loses_race_without_rebasing_or_retrying() {
    let (c, mut server) = connected(Arc::new(Storage::open_in_memory().unwrap())).await;
    let empty = row(9, 0, None);
    let (loaded, ()) = tokio::join!(c.load_own_dialog(42, peer()), server.readback(&empty));
    let clear = Command::Clear {
        basis: loaded.unwrap().basis.unwrap(),
    };
    let competing = row(9, 1, Some("concurrent"));
    let (result, ()) = tokio::join!(c.own_dialog_command(42, peer(), clear), async {
        server.readback(&empty).await;
        let request = p::SetDraftRequest {
            target: Some(peer()),
            draft: None,
            expected_dialog_id: Some(9),
            expected_draft_revision: Some(0),
        };
        let reply = server.request(rpc::SET_DRAFT, request).await;
        reply
            .send(rpc_result::Outcome::Error(RpcError {
                code: ErrorCode::FailedPrecondition as i32,
                message: "private".into(),
            }))
            .unwrap();
        server.readback(&competing).await;
    });
    assert!(matches!(result.unwrap().outcome, Outcome::Rejected));
    assert_eq!(local(&c).await.dialog, competing);
    let mut unknown = empty;
    unknown.draft_revision = None;
    unknown.draft_dialog_id = None;
    let (loaded, ()) = tokio::join!(c.load_own_dialog(42, peer()), server.readback(&unknown));
    assert!(loaded.unwrap().basis.is_none());
    assert!(local(&c).await.basis.is_none());
    unknown.draft_revision = Some(0);
    let (loaded, ()) = tokio::join!(c.load_own_dialog(42, peer()), server.readback(&unknown));
    assert!(loaded.is_err());
    assert!(c.local_own_dialog(42, peer()).await.is_err());
    server.close(c).await;
}

#[tokio::test]
async fn cancelled_pin_and_readback_leave_only_session_read_demand() {
    let (c, mut server) = connected(Arc::new(Storage::open_in_memory().unwrap())).await;
    let g = c.session_generation().unwrap();
    let pin = p::SetDialogPinRequest {
        target: Some(peer()),
        pinned: true,
    };
    for during_read in [false, true] {
        let mut run = Box::pin(c.own_dialog_command(42, peer(), Command::Pin { pinned: true }));
        let held = tokio::select! {
            _ = &mut run => panic!("command finished before release"),
            reply = async {
                let reply = server.request(rpc::SET_DIALOG_PIN, pin).await;
                if during_read {
                    respond(reply, vec![]);
                    server.dialogs(None).await
                } else {
                    reply
                }
            } => reply,
        };
        let revision = g.dialogs.revision();
        drop(run);
        assert!(g.dialogs.revision() > revision);
        let _ = held.send(rpc_result::Outcome::Payload(vec![]));
        assert!(c.local_own_dialog(42, peer()).await.unwrap().is_none());
    }
    c.start(vec![]).await.unwrap();
    let mut repaired = row(1, 0, None);
    repaired.pinned = true;
    let reply = server.dialogs(None).await;
    // Sending the reply does not mean the supervisor has committed the repair.
    let revisions = c.subscribe_chat_revisions(42).await.unwrap();
    let before = revisions.next().await.unwrap().unwrap();
    respond(reply, page(&repaired));
    let after = timeout(PAGE_TIME, revisions.next())
        .await
        .unwrap()
        .unwrap()
        .unwrap();
    assert!(after.revision > before.revision);
    assert_eq!(local(&c).await.dialog, repaired);
    server.close(c).await;
}

#[tokio::test]
async fn held_move_cannot_hydrate_a_replaced_owner_or_cache() {
    for replace_account in [false, true] {
        let db = Arc::new(Storage::open_in_memory().unwrap());
        let (c, mut server) = connected(db.clone()).await;
        let command = Command::MoveToSpace { space_id: 0 };
        let (result, ()) = tokio::join!(c.own_dialog_command(42, peer(), command), async {
            let req = p::MoveDialogToSpaceRequest {
                target: Some(peer()),
                space_id: 0,
            };
            let reply = server.request(rpc::MOVE_DIALOG_TO_SPACE, req).await;
            if replace_account {
                c.set_principal_user_id(43).await;
                c.set_principal_user_id(42).await;
            } else {
                db.clear_principal(OWNER).unwrap();
            }
            let _ = reply.send(rpc_result::Outcome::Payload(vec![]));
        });
        assert!(result.is_err() || result.unwrap().snapshot.is_none());
        for principal in [OWNER, "user:43"] {
            assert!(db.own_dialog_proto(principal, "room", 7).unwrap().is_none());
        }
        server.close(c).await;
    }
}

#[tokio::test]
async fn denied_pin_withdraws_the_private_snapshot_without_a_retry() {
    let (c, mut server) = connected(Arc::new(Storage::open_in_memory().unwrap())).await;
    let original = row(7, 1, Some("private"));
    let (loaded, ()) = tokio::join!(c.load_own_dialog(42, peer()), server.readback(&original));
    assert!(loaded.unwrap().basis.is_some());
    let pin = Command::Pin { pinned: true };
    let (result, ()) = tokio::join!(c.own_dialog_command(42, peer(), pin), async {
        let request = p::SetDialogPinRequest {
            target: Some(peer()),
            pinned: true,
        };
        let reply = server.request(rpc::SET_DIALOG_PIN, request).await;
        reply
            .send(rpc_result::Outcome::Error(RpcError {
                code: ErrorCode::PermissionDenied as i32,
                message: "private".into(),
            }))
            .unwrap();
    });
    let receipt = result.unwrap();
    assert!(matches!(receipt.outcome, Outcome::Rejected));
    assert!(receipt.snapshot.is_none());
    assert!(c.local_own_dialog(42, peer()).await.is_err());
    server.close(c).await;
}

#[tokio::test]
async fn transport_loss_after_move_does_not_replay_on_a_fresh_session() {
    let db = Arc::new(Storage::open_in_memory().unwrap());
    let (c, mut server) = connected(db.clone()).await;
    let command = Command::MoveToSpace { space_id: 88 };
    let (result, held) = tokio::join!(c.own_dialog_command(42, peer(), command), async {
        let request = p::MoveDialogToSpaceRequest {
            target: Some(peer()),
            space_id: 88,
        };
        let held = server.request(rpc::MOVE_DIALOG_TO_SPACE, request).await;
        server.host.suspend();
        held
    });
    drop(held);
    let receipt = result.unwrap();
    assert!(matches!(receipt.outcome, Outcome::Unconfirmed));
    assert!(receipt.snapshot.is_none());
    server.close(c).await;
    let (c, mut server) = connected(db).await;
    let mut committed = row(7, 0, None);
    committed.space_id = 88;
    let (result, ()) = tokio::join!(c.load_own_dialog(42, peer()), server.readback(&committed));
    assert_eq!(result.unwrap().dialog, committed);
    assert_eq!(local(&c).await.dialog, committed);
    server.close(c).await;
}

async fn recipient_pass(reader: &Client, db: &Storage) -> Pass {
    let pass = Pass {
        id: 5,
        principal: OWNER.into(),
        incarnation: db.cache_principal_incarnation(OWNER).unwrap(),
    };
    pass.begin(db).unwrap();
    for transition in [Transition::Cut(b"prior"), Transition::Scanned] {
        reader
            .position(&pass)
            .await
            .unwrap()
            .commit(db, transition, || true)
            .unwrap();
    }
    pass
}

impl Gateway {
    pub(super) async fn page(
        &mut self,
        after: &'static [u8],
        next: &'static [u8],
        updates: Vec<p::Update>,
    ) {
        let request = p::ListUpdatesRequest {
            after_checkpoint: after.into(),
            limit: LIMIT,
        };
        let batch = p::UpdateBatch {
            updates,
            next_state: Some(p::UpdateState {
                checkpoint: next.into(),
            }),
        };
        let response = p::ListUpdatesResponse {
            result: Some(p::list_updates_response::Result::Complete(batch)),
        };
        respond(
            self.request(LIST_UPDATES, request).await,
            response.encode_to_vec(),
        );
    }

    async fn updates(&mut self, updates: Vec<p::Update>) {
        self.page(b"prior", b"next", updates).await;
    }

    pub(super) async fn reset(&mut self, reader: &Client, pass: &Pass) {
        let request = p::ListUpdatesRequest {
            after_checkpoint: b"next".as_slice().into(),
            limit: LIMIT,
        };
        let reset = p::UpdateResetRequired {
            baseline: Some(p::UpdateState {
                checkpoint: b"reset".as_slice().into(),
            }),
        };
        let response = p::ListUpdatesResponse {
            result: Some(p::list_updates_response::Result::ResetRequired(reset)),
        };
        let (step, ()) = tokio::join!(reader.update_step(pass, false), async {
            respond(
                self.request(LIST_UPDATES, request).await,
                response.encode_to_vec(),
            );
        });
        assert!(matches!(step, Ok(Step::Rescan)));
        let position = reader.position(pass).await.unwrap();
        assert!(position.pending() == Pending::Build);
        assert_eq!(position.checkpoint(), None);
        assert!(matches!(
            reader.update_step(pass, false).await,
            Ok(Step::Scan)
        ));
    }

    async fn continuation(&mut self) -> Reply {
        let empty = p::GetDialogsResponse {
            next_cursor: Some(" next /+ ".into()),
            ..Default::default()
        };
        respond(self.dialogs(None).await, empty.encode_to_vec());
        self.dialogs(Some(" next /+ ")).await
    }
}

pub(super) fn deny(reply: Reply) {
    reply
        .send(rpc_result::Outcome::Error(RpcError {
            code: ErrorCode::PermissionDenied as i32,
            message: "denied".into(),
        }))
        .unwrap();
}

pub(super) fn fail_checkpoint(sql: &rusqlite::Connection) {
    sql.execute_batch(
        "CREATE TRIGGER fail_cut BEFORE UPDATE OF checkpoint ON recipient_updates_v1
         BEGIN SELECT RAISE(ABORT,'checkpoint'); END;",
    )
    .unwrap();
}

#[tokio::test]
async fn recipient_dialog_changed_14_rereads_current_placement_after_reopen() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("placement");
    let open = || Arc::new(Storage::open(path.to_str().unwrap()).unwrap());
    let db = open();
    let (c, mut server) = connected(db.clone()).await;
    let reader = c.own_dialog_scope(42).await.unwrap();
    let pass = recipient_pass(&reader, &db).await;
    let old = row(SOURCE, 6, Some("private"));
    let (loaded, ()) = tokio::join!(c.load_own_dialog(42, peer()), server.readback(&old));
    assert_eq!(loaded.unwrap().dialog, old);
    let g = c.session_generation().unwrap();
    let before = g.dialogs.revision();
    let hint = |target| p::Update {
        change: Some(Change::DialogChanged(p::DialogChanged { target })),
    };
    let (step, ()) = tokio::join!(
        reader.update_step(&pass, true),
        server.updates(vec![hint(Some(peer())), hint(None)])
    );
    assert!(step.is_err());
    assert_eq!(g.dialogs.revision(), before);
    let position = reader.position(&pass).await.unwrap();
    assert_eq!(position.checkpoint(), Some(b"prior".as_slice()));
    assert!(position.pending() == Pending::None);

    let sql = rusqlite::Connection::open(&path).unwrap();
    fail_checkpoint(&sql);
    let (step, ()) = tokio::join!(
        reader.update_step(&pass, true),
        server.updates(vec![hint(Some(peer()))])
    );
    assert!(matches!(step, Err(TinkleError::CursorStore(_))));
    assert_eq!(g.dialogs.revision(), before);
    assert!(reader.position(&pass).await.unwrap().pending() == Pending::None);
    sql.execute_batch("DROP TRIGGER fail_cut").unwrap();
    drop(sql);
    let (step, ()) = tokio::join!(
        reader.update_step(&pass, true),
        server.updates(vec![hint(Some(peer())), hint(Some(peer()))])
    );
    assert!(matches!(step, Ok(Step::Rescan)));
    assert_eq!(g.dialogs.revision(), before + 1);
    assert_eq!(local(&c).await.dialog, old);
    let mut moved = old.clone();
    moved.space_id = i64::MAX;
    moved.pinned = true;
    let (late, ()) = tokio::join!(reader.repair_dialogs(&g, 42, g.dialogs.revision()), async {
        let held = server.dialogs(None).await;
        g.dialogs.hint(&[]);
        respond(held, page(&moved));
    });
    assert!(late.is_err());
    assert_eq!(local(&c).await.dialog, old);
    let (scan, ()) = tokio::join!(reader.repair_dialogs(&g, 42, g.dialogs.revision()), async {
        deny(server.dialogs(None).await);
    });
    assert!(scan.is_err());
    assert!(c.session_state.denied());
    assert!(c.local_own_dialog(42, peer()).await.is_err());
    server.close(c).await;
    drop((reader, g, db));

    let db = open();
    let (c, mut server) = connected(db.clone()).await;
    let reader = c.own_dialog_scope(42).await.unwrap();
    let g = c.session_generation().unwrap();
    let position = reader.position(&pass).await.unwrap();
    assert_eq!(position.checkpoint(), Some(b"next".as_slice()));
    assert!(position.pending() == Pending::Refresh);
    // An exhausted scan without a removal hint cannot withdraw the old row.
    let (scan, ()) = tokio::join!(reader.repair_dialogs(&g, 42, g.dialogs.revision()), async {
        respond(server.dialogs(None).await, vec![]);
    });
    scan.unwrap();
    assert_eq!(local(&c).await.dialog, old);
    let (scan, ()) = tokio::join!(reader.repair_dialogs(&g, 42, g.dialogs.revision()), async {
        respond(server.continuation().await, page(&moved));
    });
    scan.unwrap();
    assert_eq!(local(&c).await.dialog, moved);
    assert!(c.local_own_dialog(43, peer()).await.is_err());
    assert_eq!(db.load_journal(OWNER, ROOM).unwrap(), None);
    let position = reader.position(&pass).await.unwrap();
    assert_eq!(position.checkpoint(), Some(b"next".as_slice()));
    assert!(position.pending() == Pending::Refresh);
    server.reset(&reader, &pass).await;
    assert!(c.local_own_dialog(42, peer()).await.unwrap().is_none());
    server.close(c).await;
}

#[tokio::test]
async fn recipient_dialog_removed_15_confirms_only_explicit_absence_with_checkpoint() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("absence");
    let open = || Arc::new(Storage::open(path.to_str().unwrap()).unwrap());
    let db = open();
    let (c, mut server) = connected(db.clone()).await;
    let reader = c.own_dialog_scope(42).await.unwrap();
    let pass = recipient_pass(&reader, &db).await;
    let deployment = reader.recipient_deployment().await.unwrap();
    let mut old = row(SOURCE, 4, Some("prior"));
    old.top_message = 31;
    let other = p::Dialog {
        target: Some(parse_target_key("target:user:7").unwrap()),
        ..Default::default()
    };
    let original = p::GetDialogsResponse {
        dialogs: vec![old.clone(), other.clone()],
        messages: vec![p::Message {
            target: Some(peer()),
            message_id: 31,
            from_id: 8,
            message: "retained".into(),
            accept_seq: Some(71),
            body_revision: Some(1),
            ..Default::default()
        }],
        ..Default::default()
    };
    db.save_journal(OWNER, ROOM, 71).unwrap();
    let (loaded, ()) = tokio::join!(c.load_own_dialog(42, peer()), async {
        respond(server.dialogs(None).await, original.encode_to_vec());
    });
    assert_eq!(loaded.unwrap().dialog, old);
    assert_eq!(
        c.local_history(42, ROOM.into(), 1).await.unwrap()[0].message_id,
        31
    );
    let remove = |target| p::Update {
        change: Some(Change::DialogRemoved(p::DialogRemoved { target })),
    };
    let hints = || vec![remove(Some(peer())), remove(Some(peer()))];
    let (step, ()) = tokio::join!(
        reader.update_step(&pass, true),
        server.updates(vec![remove(Some(peer())), remove(None)])
    );
    assert!(step.is_err());
    let (step, ()) = tokio::join!(reader.update_step(&pass, true), async {
        server.updates(hints()).await;
        let cycle = p::GetDialogsResponse {
            next_cursor: Some(" next /+ ".into()),
            ..Default::default()
        };
        respond(server.continuation().await, cycle.encode_to_vec());
    });
    assert!(matches!(step, Err(TinkleError::Codec(_))));
    assert_eq!(local(&c).await.dialog, old);
    let (step, ()) = tokio::join!(reader.update_step(&pass, true), async {
        server.updates(hints()).await;
        deny(server.continuation().await);
    });
    assert!(step.is_err());
    assert!(c.session_state.denied());
    assert!(c.local_own_dialog(42, peer()).await.is_err());
    let position = pass.position(&db, &deployment).unwrap();
    assert_eq!(position.checkpoint(), Some(b"prior".as_slice()));
    assert!(position.pending() == Pending::None);
    server.close(c).await;
    drop((reader, db));

    let db = open();
    let (c, mut server) = connected(db.clone()).await;
    let reader = c.own_dialog_scope(42).await.unwrap();
    assert_eq!(local(&c).await.dialog, old);
    let g = c.session_generation().unwrap();
    let before = g.dialogs.revision();
    let sql = rusqlite::Connection::open(&path).unwrap();
    fail_checkpoint(&sql);
    let absent = async |server: &mut Gateway| {
        server.updates(hints()).await;
        let held = server.continuation().await;
        assert_eq!(local(&c).await.dialog, old);
        assert_eq!(
            pass.position(&db, &deployment).unwrap().checkpoint(),
            Some(b"prior".as_slice())
        );
        respond(held, vec![]);
    };
    let (step, ()) = tokio::join!(reader.update_step(&pass, true), absent(&mut server));
    assert!(matches!(step, Err(TinkleError::CursorStore(_))));
    assert_eq!(g.dialogs.revision(), before);
    assert_eq!(local(&c).await.dialog, old);
    let position = reader.position(&pass).await.unwrap();
    assert_eq!(position.checkpoint(), Some(b"prior".as_slice()));
    assert!(position.pending() == Pending::None);
    sql.execute_batch("DROP TRIGGER fail_cut").unwrap();
    drop(sql);
    let (step, ()) = tokio::join!(reader.update_step(&pass, true), absent(&mut server));
    assert!(matches!(step, Ok(Step::Rescan)));
    assert_eq!(g.dialogs.revision(), before + 1);
    assert!(c.local_own_dialog(42, peer()).await.unwrap().is_none());
    server.close(c).await;
    drop((reader, g, db));

    let db = open();
    let position = pass.position(&db, &deployment).unwrap();
    assert_eq!(position.checkpoint(), Some(b"next".as_slice()));
    assert!(position.pending() == Pending::Refresh);
    let (c, mut server) = connected(db.clone()).await;
    assert!(c.local_own_dialog(42, peer()).await.unwrap().is_none());
    assert_eq!(
        db.own_dialog_proto(OWNER, "user", 7).unwrap(),
        Some(other.encode_to_vec())
    );
    assert_eq!(
        c.local_history(42, ROOM.into(), 1).await.unwrap()[0].message_id,
        31
    );
    assert_eq!(db.load_journal(OWNER, ROOM).unwrap(), Some(71));
    let fresh = row(3, 0, None);
    let reader = c.own_dialog_scope(42).await.unwrap();
    let g = c.session_generation().unwrap();
    let (scan, ()) = tokio::join!(
        reader.repair_dialogs(&g, 42, g.dialogs.revision()),
        server.readback(&fresh)
    );
    scan.unwrap();
    assert_eq!(local(&c).await.dialog, fresh);
    assert_eq!(db.load_journal(OWNER, ROOM).unwrap(), Some(71));
    server.reset(&reader, &pass).await;
    assert!(c.local_own_dialog(42, peer()).await.unwrap().is_none());
    assert_eq!(db.load_journal(OWNER, ROOM).unwrap(), Some(71));
    server.close(c).await;
}

#[tokio::test]
async fn recipient_late_removal_cannot_hide_a_recreated_dialog() {
    let db = Arc::new(Storage::open_in_memory().unwrap());
    let (c, mut server) = connected(db.clone()).await;
    let reader = c.own_dialog_scope(42).await.unwrap();
    let pass = recipient_pass(&reader, &db).await;
    let old = row(SOURCE, 6, Some("old"));
    let (loaded, ()) = tokio::join!(c.load_own_dialog(42, peer()), server.readback(&old));
    let basis = loaded.unwrap().basis;
    let fresh = row(3, 6, Some("current"));
    let removal = p::Update {
        change: Some(Change::DialogRemoved(p::DialogRemoved {
            target: Some(peer()),
        })),
    };
    let hints = || vec![removal.clone(), changed(&old)];
    let (step, ()) = tokio::join!(reader.update_step(&pass, true), async {
        server.updates(hints()).await;
        let held = server.continuation().await;
        let (loaded, ()) = tokio::join!(c.load_own_dialog(42, peer()), server.readback(&fresh));
        assert_ne!(loaded.unwrap().basis, basis);
        respond(held, vec![]);
    });
    assert!(matches!(step, Err(TinkleError::CursorStore(_))));
    assert_eq!(
        reader.position(&pass).await.unwrap().checkpoint(),
        Some(b"prior".as_slice())
    );
    assert_eq!(local(&c).await.dialog, fresh);
    let (step, ()) = tokio::join!(reader.update_step(&pass, true), async {
        server.updates(hints()).await;
        respond(server.continuation().await, page(&fresh));
    });
    assert!(matches!(step, Ok(Step::Rescan)));
    assert_eq!(
        reader.position(&pass).await.unwrap().checkpoint(),
        Some(b"next".as_slice())
    );
    assert_eq!(local(&c).await.dialog, fresh);
    server.close(c).await;
}

#[tokio::test]
async fn recipient_draft_changed_17_commits_only_refresh_then_rereads_recreated_source() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("recipient");
    let open = || Arc::new(Storage::open(path.to_str().unwrap()).unwrap());
    let db = open();
    let (c, mut server) = connected(db.clone()).await;
    let g = c.session_generation().unwrap();
    let reader = c.own_dialog_scope(42).await.unwrap();
    let pass = recipient_pass(&reader, &db).await;
    let deployment = reader.recipient_deployment().await.unwrap();
    let old = row(SOURCE, 6, Some("prior"));
    let (loaded, ()) = tokio::join!(c.load_own_dialog(42, peer()), server.readback(&old));
    let basis = loaded.unwrap().basis;
    let before = g.dialogs.revision();
    let fresh = row(3, 0, None);
    let sql = rusqlite::Connection::open(&path).unwrap();
    fail_checkpoint(&sql);
    let (step, ()) = tokio::join!(
        reader.update_step(&pass, true),
        server.updates(vec![changed(&fresh)])
    );
    assert!(matches!(step, Err(TinkleError::CursorStore(_))));
    assert_eq!(g.dialogs.revision(), before);
    assert!(reader.position(&pass).await.unwrap().pending() == Pending::None);
    assert_eq!(local(&c).await.dialog, old);
    sql.execute_batch("DROP TRIGGER fail_cut").unwrap();
    drop(sql);
    for valid in [false, true] {
        let mut updates = vec![changed(&fresh), changed(&fresh), changed(&old)];
        if !valid {
            updates.push(changed(&row(0, 0, None)));
        }
        let batch = p::UpdateBatch {
            updates,
            next_state: Some(p::UpdateState {
                checkpoint: b"next".as_slice().into(),
            }),
        };
        let (step, ()) = tokio::join!(reader.update_step(&pass, true), async {
            let request = p::ListUpdatesRequest {
                after_checkpoint: b"prior".as_slice().into(),
                limit: LIMIT,
            };
            let response = p::ListUpdatesResponse {
                result: Some(p::list_updates_response::Result::Complete(batch)),
            };
            respond(
                server.request(LIST_UPDATES, request).await,
                response.encode_to_vec(),
            );
        });
        if valid {
            assert!(matches!(step, Ok(Step::Rescan)));
            assert_eq!(g.dialogs.revision(), before + 1);
        } else {
            assert!(step.is_err());
            assert_eq!(g.dialogs.revision(), before);
            assert_eq!(
                reader.position(&pass).await.unwrap().checkpoint(),
                Some(b"prior".as_slice())
            );
        }
        assert_eq!(local(&c).await.dialog, old);
    }
    let (scan, ()) = tokio::join!(reader.repair_dialogs(&g, 42, g.dialogs.revision()), async {
        deny(server.dialogs(None).await);
    });
    assert!(scan.is_err());
    assert!(c.session_state.denied());
    assert!(c.local_own_dialog(42, peer()).await.is_err());
    server.close(c).await;
    drop((reader, g, db));

    let db = open();
    let position = pass.position(&db, &deployment).unwrap();
    assert_eq!(position.checkpoint(), Some(b"next".as_slice()));
    assert!(position.pending() == Pending::Refresh);
    let (c, mut server) = connected(db.clone()).await;
    let reader = c.own_dialog_scope(42).await.unwrap();
    let g = c.session_generation().unwrap();
    let (result, ()) = tokio::join!(
        reader.repair_dialogs(&g, 42, g.dialogs.revision()),
        server.readback(&fresh)
    );
    result.unwrap();
    let repaired = local(&c).await;
    assert_eq!(repaired.dialog, fresh);
    assert!(repaired.basis.is_some());
    assert_ne!(repaired.basis, basis);
    assert!(c.local_own_dialog(43, peer()).await.is_err());
    assert!(db.own_dialog_proto("user:43", "room", 7).unwrap().is_none());
    assert_eq!(db.load_journal(OWNER, ROOM).unwrap(), None);
    let position = reader.position(&pass).await.unwrap();
    assert_eq!(position.checkpoint(), Some(b"next".as_slice()));
    assert!(position.pending() == Pending::Refresh);
    server.reset(&reader, &pass).await;
    assert!(c.local_own_dialog(42, peer()).await.unwrap().is_none());
    server.close(c).await;
}
