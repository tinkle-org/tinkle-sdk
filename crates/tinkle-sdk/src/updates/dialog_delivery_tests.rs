use super::*;
use crate::session_review_tests::mutation_response::{joined, message, scalar};

#[tokio::test]
async fn set_draft_delivery_and_recovery() {
    exercise(rpc::SET_DRAFT).await;
}

#[tokio::test]
async fn set_dialog_pin_delivery_and_recovery() {
    exercise(rpc::SET_DIALOG_PIN).await;
}

#[tokio::test]
async fn move_dialog_to_space_delivery_and_recovery() {
    exercise(rpc::MOVE_DIALOG_TO_SPACE).await;
}

#[derive(Debug, Clone, Copy, PartialEq)]
enum Case {
    Commit,
    Malformed,
    Denied,
    Cancel,
    CancelReadback,
    Lost,
    Account,
    Session,
    Wipe,
}
use Case::*;

async fn exercise(method: &str) {
    for direct in [false, true] {
        for case in [
            Commit,
            Malformed,
            Denied,
            Cancel,
            CancelReadback,
            Lost,
            Account,
            Session,
            Wipe,
        ] {
            if direct && case == CancelReadback {
                continue;
            }
            timeout(PAGE_TIME, run(method, direct, case))
                .await
                .unwrap_or_else(|_| panic!("{method} direct={direct} {case:?} stalled"));
        }
    }
}

async fn run(method: &str, direct: bool, case: Case) {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("dialogs");
    let path = path.to_str().unwrap();
    let db = Arc::new(Storage::open(path).unwrap());
    let identity = db.authored_cache_identity().unwrap();
    let (c, mut server) = connected(db.clone()).await;
    let original = row(SOURCE, 7, Some("original"));
    let (loaded, ()) = tokio::join!(c.load_own_dialog(42, peer()), server.readback(&original));
    let basis = loaded.unwrap().basis.unwrap();
    let target = Some(peer());
    let save = p::SetDraftRequest {
        target,
        expected_dialog_id: Some(SOURCE),
        expected_draft_revision: Some(7),
        draft: row(SOURCE, 8, Some("edited")).draft,
    };
    let pin = p::SetDialogPinRequest {
        target,
        pinned: true,
    };
    let mov = p::MoveDialogToSpaceRequest {
        target,
        space_id: i64::MAX,
    };
    let mut after = original.clone();
    let (command, expected) = match method {
        rpc::SET_DRAFT => {
            after = row(SOURCE, 8, Some("edited"));
            (
                Command::Save {
                    basis,
                    text: "edited".into(),
                },
                save.encode_to_vec(),
            )
        }
        rpc::SET_DIALOG_PIN => {
            after.pinned = true;
            (Command::Pin { pinned: true }, pin.encode_to_vec())
        }
        rpc::MOVE_DIALOG_TO_SPACE => {
            after.space_id = i64::MAX;
            (
                Command::MoveToSpace { space_id: i64::MAX },
                mov.encode_to_vec(),
            )
        }
        _ => unreachable!(),
    };
    let observer = c.subscribe_chat_revisions(42).await.unwrap();
    let before = observer.next().await.unwrap().unwrap();
    let held = c.subscribe_chat_revisions(42).await.unwrap();
    assert_eq!(held.next().await.unwrap(), Some(before));
    let generation = c.session_generation().unwrap();
    let mut work = Box::pin(async {
        if !direct {
            return c.own_dialog_command(42, peer(), command).await.map(Some);
        }
        let api = c.messages();
        let entries = match method {
            rpc::SET_DRAFT => api.set_draft(save).await?.updates,
            rpc::SET_DIALOG_PIN => api.set_dialog_pin(pin).await?.updates,
            _ => api.move_dialog_to_space(mov).await?.updates,
        };
        assert_eq!(entries.len(), 3);
        assert!(entries[1].change.is_none());
        Ok(None)
    });
    let tx = tokio::select! {
        _ = &mut work => panic!("missing dispatch"),
        tx = async {
            if !direct && method == rpc::SET_DRAFT {
                server.readback(&original).await;
            }
            let (req, tx) = server.next().await;
            assert_eq!((req.method.as_str(), req.payload), (method, expected));
            tx
        } => tx,
    };
    let demand = generation.dialogs.revision();
    // Even a higher revision in a sibling is not the readback or a write receipt.
    let hint = message(1, changed(&row(SOURCE, 99, Some("hint"))).encode_to_vec());
    let wire = joined([hint.clone(), message(1, message(999, [])), hint]);
    match case {
        Commit | Malformed | CancelReadback => {
            if case == Malformed {
                respond(tx, joined([wire, scalar(2, 1)]));
            } else {
                respond(tx, wire);
            }
            if direct {
                if case == Malformed {
                    assert!(matches!(work.await, Err(TinkleError::Codec(_))));
                } else {
                    assert!(work.await.unwrap().is_none());
                    assert!(generation.dialogs.revision() > demand);
                }
                assert_eq!(local(&c).await.dialog, original);
            } else {
                let read = tokio::select! {
                    _ = &mut work => panic!("missing readback"),
                    read = server.dialogs(None) => read,
                };
                assert_eq!(local(&c).await.dialog, original);
                if case == CancelReadback {
                    let pending = generation.dialogs.revision();
                    drop(work);
                    assert!(generation.dialogs.revision() > pending);
                    let _ = read.send(rpc_result::Outcome::Payload(page(&after)));
                } else {
                    respond(read, page(&after));
                    let receipt = work.await.unwrap().unwrap();
                    assert!(matches!(
                        (case, receipt.outcome),
                        (Commit, Outcome::Confirmed) | (Malformed, Outcome::Unconfirmed)
                    ));
                    assert_eq!(receipt.snapshot.unwrap().dialog, after);
                    assert!(observer.next().await.unwrap().unwrap().revision > before.revision);
                    assert_eq!(local(&c).await.dialog, after);
                    // Hold a selected committed revision through each replacement, including
                    // when the authoritative read succeeded but the command was unconfirmed.
                    let gates = (
                        Arc::new(tokio::sync::Notify::new()),
                        Arc::new(tokio::sync::Notify::new()),
                    );
                    let pull = crate::chats::engagement::held_revision(gates.clone(), &held);
                    let (late, ()) = tokio::join!(pull, async {
                        gates.0.notified().await;
                        replace(&c, case == Commit).await;
                        gates.1.notify_one();
                    });
                    assert_eq!(late.unwrap(), None);
                }
            }
        }
        Denied => {
            deny(tx);
            if direct {
                assert!(matches!(work.await, Err(e) if e.code() == ErrorCode::PermissionDenied));
            } else {
                let receipt = work.await.unwrap().unwrap();
                assert!(matches!(receipt.outcome, Outcome::Rejected));
                assert!(receipt.snapshot.is_none());
            }
            assert!(c.local_own_dialog(42, peer()).await.is_err());
        }
        Lost => {
            server.host.suspend();
            if direct {
                assert!(matches!(work.await, Err(e) if e.is_unknown_outcome()));
            } else {
                let receipt = work.await.unwrap().unwrap();
                assert!(matches!(receipt.outcome, Outcome::Unconfirmed));
                assert!(receipt.snapshot.is_none());
            }
            drop(tx);
        }
        Cancel => {
            drop(work);
            if !direct {
                assert!(generation.dialogs.revision() > demand);
            }
            let _ = tx.send(rpc_result::Outcome::Payload(wire));
            c.account().get_sessions().await.unwrap();
            assert_eq!(local(&c).await.dialog, original);
        }
        Account | Session | Wipe => {
            if case == Wipe {
                db.clear_principal(OWNER).unwrap();
            } else {
                replace(&c, case == Session).await;
            }
            let _ = tx.send(rpc_result::Outcome::Payload(wire));
            assert!(work.await.is_err());
            assert_eq!(observer.next().await.unwrap(), None);
        }
    }
    drop((observer, held, generation));
    server.close(c).await;
    drop(db);
    let db = Arc::new(Storage::open_existing(path, &identity).unwrap());
    assert!(db.own_dialog_proto("user:43", "room", 7).unwrap().is_none());
    assert_eq!(db.load_journal(OWNER, ROOM).unwrap(), None);
    let (c, mut server) = connected(db).await;
    if matches!(case, Lost | Cancel | CancelReadback | Commit | Malformed) {
        let committed = !direct && matches!(case, Commit | Malformed);
        assert_eq!(
            local(&c).await.dialog,
            if committed { after.clone() } else { original }
        );
        let (loaded, ()) = tokio::join!(c.load_own_dialog(42, peer()), server.readback(&after));
        assert_eq!(loaded.unwrap().dialog, after);
        assert_eq!(local(&c).await.dialog, after);
    }
    server.close(c).await;
}

async fn replace(c: &Client, session: bool) {
    if session {
        let mut enrollment = crate::Enrollment::new([9; 32], [8; 8], 1).unwrap();
        enrollment.active_user_id = Some(42);
        c.replace_trust_source(TrustSource::Returning {
            trust: support::trust(),
            enrollment,
        })
        .await
        .unwrap();
    } else {
        c.set_principal_user_id(43).await;
        c.set_principal_user_id(42).await;
    }
}
