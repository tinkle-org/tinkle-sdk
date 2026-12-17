#[path = "support/mutation_response.rs"]
mod mutation_response;
#[allow(dead_code)]
mod support;

use prost::Message;
use std::{future::Future, sync::Arc, time::Duration};
use syntra_core::{
    proto::{frame, rpc_result::Outcome, Frame, RpcError, RpcRequest, RpcResult},
    secure_channel::{self, Mode, Secret32},
};
use tinkle_sdk::{
    contact_reads::{
        AddContactOutcome, ContactBlockError, ContactBlockOutcome, ContactInput,
        ContactReadError as E, ContactWriteError, DeleteContactsOutcome, ImportContactsOutcome,
        SavedContactsOutcome,
    },
    Client, Enrollment, ErrorCode, InMemoryCursorStore, TinkleError, TrustSource,
};
use tinkle_sdk_schema::{
    methods::{self, contactsservice as rpc},
    proto as p,
};
use tokio::{
    sync::{mpsc, oneshot},
    time::timeout,
};

const WAIT: Duration = Duration::from_secs(3);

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

fn returning() -> TrustSource {
    let status = p::DeviceEnrollmentStatus {
        operation_id: "11111111-1111-4111-8111-111111111111".into(),
        session_id: "22222222-2222-4222-8222-222222222222".into(),
        handle: vec![8; 8].into(),
        enrollment_epoch: 1,
        scope: 1,
        state: p::DeviceEnrollmentState::Active as i32,
        user_id: 42,
        account_auth_epoch: 1,
        expires_at: Some(prost_types::Timestamp {
            seconds: 4_102_444_800,
            nanos: 0,
        }),
    };
    TrustSource::Returning {
        trust: support::trust(),
        enrollment: Enrollment::from_active_status([9; 32], &status).unwrap(),
    }
}

type Calls = mpsc::Receiver<(RpcRequest, oneshot::Sender<Outcome>)>;

async fn connected(
    source: TrustSource,
    principal: i64,
) -> (Client, syntra_net::tcp::HostHandle, Calls) {
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let mut security = support::server_security();
    if matches!(source, TrustSource::Returning { .. }) {
        security.mode = Mode::Returning;
        security.store = Some(Arc::new(Keys));
    }
    let client = Client::new(
        support::config(listener.local_addr().unwrap()),
        source,
        InMemoryCursorStore::new(),
    );
    let (send, calls) = mpsc::channel(2);
    let server = tokio::spawn(async move {
        support::accept_with_security(
            listener.accept().await.unwrap().0,
            security,
            move |req, _| {
                let send = send.clone();
                async move {
                    let outcome = match req.method.as_str() {
                        methods::accountservice::GET_SESSIONS => Outcome::Payload(vec![]),
                        methods::connectionservice::KEEP_ALIVE => payload(p::KeepAliveResponse {
                            sequence: p::KeepAliveRequest::decode(req.payload.as_slice())
                                .unwrap()
                                .sequence,
                        }),
                        _ => {
                            let (reply, result) = oneshot::channel();
                            send.send((req, reply)).await.unwrap();
                            result.await.unwrap()
                        }
                    };
                    Frame {
                        version: 1,
                        request_id: 1,
                        body: Some(frame::Body::Result(RpcResult {
                            outcome: Some(outcome),
                        })),
                    }
                }
            },
        )
        .await
        .unwrap()
    });
    client.set_principal_user_id(principal).await;
    client.connect().await.unwrap();
    (client, server.await.unwrap(), calls)
}

fn payload(response: impl Message) -> Outcome {
    Outcome::Payload(response.encode_to_vec())
}

fn blocked(count: i32, ids: &[i64]) -> Outcome {
    payload(p::GetBlockedResponse {
        blocked: ids
            .iter()
            .map(|&peer_id| p::PeerBlocked { peer_id })
            .collect(),
        count,
    })
}

async fn exchange<T>(
    calls: &mut Calls,
    operation: impl Future<Output = T>,
    method: &str,
    request: impl Message,
    outcome: Outcome,
) -> T {
    timeout(WAIT, async {
        let (result, ()) = tokio::join!(operation, async {
            let (req, reply) = calls.recv().await.unwrap();
            assert_eq!(req.method, method);
            assert_eq!(req.payload, request.encode_to_vec());
            reply.send(outcome).unwrap();
        });
        assert!(calls.is_empty());
        result
    })
    .await
    .unwrap()
}

fn target(user_id: i64) -> Option<p::Target> {
    Some(p::Target {
        kind: Some(p::target::Kind::UserId(user_id)),
    })
}

fn change(user_id: i64, blocked: bool) -> p::Update {
    p::Update {
        change: Some(p::update::Change::PeerBlockChanged(p::PeerBlockChanged {
            user_id,
            blocked,
        })),
    }
}

fn contacts_changed() -> p::Update {
    p::Update {
        change: Some(p::update::Change::ContactsChanged(p::ContactsChanged {})),
    }
}

// An unknown binary change (tag 100) cannot be emitted by the pinned schema.
// Put it before the method fields, with ordinary updates following those fields.
fn with_unknown_update(tag: u8, response: impl Message) -> Outcome {
    let mut wire = vec![(tag << 3) | 2, 3, 0xa2, 0x06, 0];
    response.encode(&mut wire).unwrap();
    Outcome::Payload(wire)
}

fn mixed_updates() -> Vec<p::Update> {
    vec![
        contacts_changed(),
        change(8, false),
        p::Update {
            change: Some(p::update::Change::UserChanged(p::UserChanged {
                user_id: 42,
            })),
        },
        contacts_changed(),
    ]
}

const PHONE: &str = "+12025550123";

#[tokio::test]
async fn all_contact_mutations_reject_duplicate_nested_hint_fields() {
    use mutation_response::{joined, message, scalar};
    let (c, host, mut calls) = connected(returning(), 42).await;
    let input = input("one", Some(8), Some(PHONE));
    // A known hint previously accepted two user IDs after prost kept the last one.
    let bad_hint = message(28, joined([scalar(1, 9), scalar(1, 8)]));
    let add = joined([
        message(1, row(&input).encode_to_vec()),
        message(2, &bad_hint),
    ]);
    assert!(matches!(
        exchange(
            &mut calls,
            c.add_contact(42, input.clone()),
            rpc::ADD_CONTACT,
            p::AddContactRequest {
                contact: Some(expected(&input))
            },
            Outcome::Payload(add)
        )
        .await
        .unwrap(),
        AddContactOutcome::Unconfirmed
    ));
    let import = joined([
        message(
            1,
            p::ImportedContact {
                user_id: 8,
                custom_id: "one".into(),
            }
            .encode_to_vec(),
        ),
        message(3, &bad_hint),
    ]);
    assert!(matches!(
        exchange(
            &mut calls,
            c.import_contacts(42, vec![input.clone()]),
            rpc::IMPORT_CONTACTS,
            p::ImportContactsRequest {
                contacts: vec![expected(&input)]
            },
            Outcome::Payload(import)
        )
        .await
        .unwrap(),
        ImportContactsOutcome::Unconfirmed
    ));
    assert!(matches!(
        exchange(
            &mut calls,
            c.delete_contacts(42, vec!["one".into()]),
            rpc::DELETE_CONTACTS,
            p::DeleteContactsRequest {
                custom_ids: vec!["one".into()]
            },
            Outcome::Payload(joined([scalar(1, 1), scalar(2, 1), message(4, &bad_hint)]))
        )
        .await
        .unwrap(),
        DeleteContactsOutcome::Unconfirmed
    ));
    let saved = joined([scalar(1, 1), message(2, &bad_hint)]);
    assert_eq!(
        exchange(
            &mut calls,
            c.delete_saved_contacts(42, vec![PHONE.into()]),
            rpc::DELETE_BY_PHONES,
            p::DeleteByPhonesRequest {
                phones: vec![PHONE.into()]
            },
            Outcome::Payload(saved.clone())
        )
        .await
        .unwrap(),
        SavedContactsOutcome::Unconfirmed
    );
    assert_eq!(
        exchange(
            &mut calls,
            c.clear_saved_contacts(42),
            rpc::RESET_SAVED,
            p::ResetSavedRequest {},
            Outcome::Payload(saved.clone())
        )
        .await
        .unwrap(),
        SavedContactsOutcome::Unconfirmed
    );
    assert_eq!(
        exchange(
            &mut calls,
            c.block_user(42, 8),
            rpc::BLOCK,
            p::BlockRequest { target: target(8) },
            Outcome::Payload(saved.clone())
        )
        .await
        .unwrap(),
        ContactBlockOutcome::Unconfirmed
    );
    assert_eq!(
        exchange(
            &mut calls,
            c.unblock_user(42, 8),
            rpc::UNBLOCK,
            p::UnblockRequest { target: target(8) },
            Outcome::Payload(saved)
        )
        .await
        .unwrap(),
        ContactBlockOutcome::Unconfirmed
    );
    assert!(calls.is_empty());
    c.close().await;
    host.close().await;
}

#[tokio::test]
async fn every_contact_mutation_can_lose_its_waiter_without_replaying_on_repair_read() {
    for method in [
        rpc::IMPORT_CONTACTS,
        rpc::ADD_CONTACT,
        rpc::DELETE_CONTACTS,
        rpc::DELETE_BY_PHONES,
        rpc::RESET_SAVED,
        rpc::BLOCK,
        rpc::UNBLOCK,
    ] {
        let (c, host, mut calls) = connected(returning(), 42).await;
        let input = input("one", Some(8), Some(PHONE));
        let mut command = Box::pin(async {
            match method {
                rpc::IMPORT_CONTACTS => {
                    let _ = c.import_contacts(42, vec![input.clone()]).await.unwrap();
                }
                rpc::ADD_CONTACT => {
                    let _ = c.add_contact(42, input.clone()).await.unwrap();
                }
                rpc::DELETE_CONTACTS => {
                    let _ = c.delete_contacts(42, vec!["one".into()]).await.unwrap();
                }
                rpc::DELETE_BY_PHONES => {
                    let _ = c
                        .delete_saved_contacts(42, vec![PHONE.into()])
                        .await
                        .unwrap();
                }
                rpc::RESET_SAVED => {
                    let _ = c.clear_saved_contacts(42).await.unwrap();
                }
                rpc::BLOCK => {
                    let _ = c.block_user(42, 8).await.unwrap();
                }
                _ => {
                    let _ = c.unblock_user(42, 8).await.unwrap();
                }
            }
        });
        let (request, late) = timeout(WAIT, async {
            tokio::select! {
                _ = &mut command => panic!("completed before reply: {method}"),
                call = calls.recv() => call.unwrap(),
            }
        })
        .await
        .unwrap();
        assert_eq!(request.method, method);
        drop(command);
        let success = match method {
            rpc::IMPORT_CONTACTS => payload(p::ImportContactsResponse {
                imported_contacts: vec![p::ImportedContact {
                    user_id: 8,
                    custom_id: "one".into(),
                }],
                ..Default::default()
            }),
            rpc::ADD_CONTACT => payload(p::AddContactResponse {
                contact: Some(row(&input)),
                updates: vec![],
            }),
            rpc::DELETE_CONTACTS => payload(p::DeleteContactsResponse {
                success: true,
                deleted_count: 1,
                ..Default::default()
            }),
            _ => Outcome::Payload(vec![8, 1]),
        };
        assert!(late.send(success).is_ok());
        // A fresh explicit read must be the next request, never the abandoned command.
        match method {
            rpc::BLOCK | rpc::UNBLOCK => {
                let page = exchange(
                    &mut calls,
                    c.load_blocked_peers(42, 0, 10),
                    rpc::GET_BLOCKED,
                    p::GetBlockedRequest {
                        offset: 0,
                        limit: 10,
                    },
                    blocked(1, &[9]),
                )
                .await
                .unwrap();
                assert_eq!(page.peer_ids, [9]);
            }
            rpc::DELETE_BY_PHONES | rpc::RESET_SAVED => {
                let saved = exchange(
                    &mut calls,
                    c.load_saved_contacts(42),
                    rpc::GET_SAVED,
                    p::GetSavedRequest {},
                    payload(p::GetSavedResponse::default()),
                )
                .await
                .unwrap();
                assert!(saved.is_empty());
            }
            _ => {
                let result = exchange(
                    &mut calls,
                    c.load_contacts(42),
                    rpc::GET_CONTACTS,
                    p::GetContactsRequest { hash: 0 },
                    payload(p::GetContactsResponse::default()),
                )
                .await
                .unwrap();
                assert!(result.contacts.is_empty());
            }
        }
        assert!(calls.is_empty());
        c.close().await;
        host.close().await;
    }
}

fn input(id: &str, user_id: Option<i64>, phone: Option<&str>) -> ContactInput {
    ContactInput {
        user_id,
        first_name: "Ada".into(),
        last_name: Some(String::new()),
        phone: phone.map(str::to_owned),
        custom_id: id.into(),
    }
}

fn expected(c: &ContactInput) -> p::ContactInput {
    p::ContactInput {
        user_id: c.user_id,
        first_name: c.first_name.clone(),
        last_name: c.last_name.clone(),
        phone: c.phone.clone(),
        custom_id: c.custom_id.clone(),
    }
}

fn row(c: &ContactInput) -> p::Contact {
    p::Contact {
        user_id: c.user_id.unwrap_or_default(),
        first_name: c.first_name.clone(),
        last_name: c.last_name.clone(),
        phone: c.phone.clone().unwrap_or_default(),
        custom_id: c.custom_id.clone(),
    }
}

#[tokio::test]
async fn import_contacts_preserves_unresolved_and_retry_entries_without_replay() {
    let (c, host, mut calls) = connected(returning(), 42).await;
    let entries = vec![
        input("001", Some(i64::MAX), None),
        input("retry", None, Some(PHONE)),
        input("003", None, Some("+12025550124")),
    ];
    let result = exchange(
        &mut calls,
        c.import_contacts(42, entries.clone()),
        rpc::IMPORT_CONTACTS,
        p::ImportContactsRequest {
            contacts: entries.iter().map(expected).collect(),
        },
        with_unknown_update(
            3,
            p::ImportContactsResponse {
                imported_contacts: vec![
                    p::ImportedContact {
                        custom_id: "003".into(),
                        user_id: 0,
                    },
                    p::ImportedContact {
                        custom_id: "001".into(),
                        user_id: i64::MAX,
                    },
                ],
                retry_contacts: vec![row(&entries[1])],
                updates: mixed_updates(),
            },
        ),
    )
    .await
    .unwrap();
    let ImportContactsOutcome::Confirmed {
        imported_contacts,
        retry_contacts,
    } = result
    else {
        panic!("expected a correlated import report")
    };
    assert_eq!(
        imported_contacts
            .iter()
            .map(|v| (v.custom_id.as_str(), v.user_id))
            .collect::<Vec<_>>(),
        [("003", 0), ("001", i64::MAX)]
    );
    assert_eq!(retry_contacts.len(), 1);
    let retry = &retry_contacts[0];
    assert_eq!(
        (
            retry.custom_id.as_str(),
            retry.user_id,
            retry.phone.as_str()
        ),
        ("retry", 0, PHONE)
    );
    assert_eq!(
        (retry.first_name.as_str(), retry.last_name.as_deref()),
        ("Ada", Some(""))
    );
    assert!(calls.is_empty());
    c.close().await;
    host.close().await;
}

#[tokio::test]
async fn add_contact_sends_both_selectors_once_and_returns_the_resolved_contact() {
    let (c, host, mut calls) = connected(returning(), 42).await;
    for user_id in [Some(i64::MAX), None] {
        let mut entry = input(&"李".repeat(255), user_id, Some(PHONE));
        entry.last_name = None;
        let result = exchange(
            &mut calls,
            c.add_contact(42, entry.clone()),
            rpc::ADD_CONTACT,
            p::AddContactRequest {
                contact: Some(expected(&entry)),
            },
            with_unknown_update(
                2,
                p::AddContactResponse {
                    contact: Some(p::Contact {
                        user_id: i64::MAX,
                        ..row(&entry)
                    }),
                    updates: mixed_updates(),
                },
            ),
        )
        .await
        .unwrap();
        let AddContactOutcome::Confirmed { contact } = result else {
            panic!("missing contact")
        };
        assert_eq!(contact.user_id, i64::MAX);
        assert_eq!(contact.custom_id, entry.custom_id);
        assert_eq!(
            (
                contact.first_name.as_str(),
                contact.last_name,
                contact.phone.as_str()
            ),
            ("Ada", None, PHONE)
        );
    }
    c.close().await;
    host.close().await;
}

#[tokio::test]
async fn delete_contacts_preserves_counts_and_explicit_failures_without_replay() {
    let (c, host, mut calls) = connected(returning(), 42).await;
    let ids: Vec<String> = ["001", "002", "003"].map(String::from).into();
    for (deleted, failures) in [
        (1, vec!["003", "001"]),
        (3, vec![]),
        (0, vec!["002", "001", "003"]),
    ] {
        let report = exchange(
            &mut calls,
            c.delete_contacts(42, ids.clone()),
            rpc::DELETE_CONTACTS,
            p::DeleteContactsRequest {
                custom_ids: ids.clone(),
            },
            with_unknown_update(
                4,
                p::DeleteContactsResponse {
                    success: failures.is_empty(),
                    deleted_count: deleted,
                    failed_custom_ids: failures.iter().map(|id| id.to_string()).collect(),
                    updates: mixed_updates(),
                },
            ),
        )
        .await
        .unwrap();
        let DeleteContactsOutcome::Confirmed {
            success,
            deleted_count,
            failed_custom_ids,
        } = report
        else {
            panic!("expected a deletion report")
        };
        assert_eq!((success, deleted_count), (failures.is_empty(), deleted));
        assert_eq!(failed_custom_ids, failures);
    }
    c.close().await;
    host.close().await;
}

#[tokio::test]
async fn saved_contacts_delete_by_phone_and_clear_use_distinct_single_requests() {
    let (c, host, mut calls) = connected(returning(), 42).await;
    let phones = vec![PHONE.to_owned(), "+441234567890".into()];
    let deleted = exchange(
        &mut calls,
        c.delete_saved_contacts(42, phones.clone()),
        rpc::DELETE_BY_PHONES,
        p::DeleteByPhonesRequest { phones },
        with_unknown_update(
            2,
            p::DeleteByPhonesResponse {
                success: true,
                updates: mixed_updates(),
            },
        ),
    )
    .await
    .unwrap();
    assert_eq!(deleted, SavedContactsOutcome::Confirmed);
    let cleared = exchange(
        &mut calls,
        c.clear_saved_contacts(42),
        rpc::RESET_SAVED,
        p::ResetSavedRequest {},
        with_unknown_update(
            2,
            p::ResetSavedResponse {
                success: true,
                updates: mixed_updates(),
            },
        ),
    )
    .await
    .unwrap();
    assert_eq!(cleared, SavedContactsOutcome::Confirmed);
    c.close().await;
    host.close().await;
}

#[tokio::test]
async fn invalid_contact_writes_and_foreign_owners_never_dispatch() {
    let (c, host, calls) = connected(returning(), 42).await;
    let valid = input("a", Some(7), None);
    timeout(WAIT, async {
        for invalid in [
            input("a", None, None),
            input("a", Some(-1), None),
            input("a", Some(0), Some(PHONE)),
            input("a", Some(42), None),
            input(" ", Some(7), None),
            input(&"李".repeat(256), Some(7), None),
            ContactInput {
                first_name: " ".into(),
                ..valid.clone()
            },
            ContactInput {
                last_name: Some("a".repeat(methods::UNARY_REQUEST_LIMIT)),
                ..valid.clone()
            },
        ] {
            assert!(matches!(
                c.add_contact(42, invalid.clone()).await,
                Err(ContactWriteError::InvalidInput)
            ));
            assert!(matches!(
                c.import_contacts(42, vec![invalid]).await,
                Err(ContactWriteError::InvalidInput)
            ));
        }
        for batch in [
            vec![],
            vec![valid.clone(); 2],
            (0..501)
                .map(|i| input(&i.to_string(), Some(100 + i), None))
                .collect(),
        ] {
            assert!(matches!(
                c.import_contacts(42, batch).await,
                Err(ContactWriteError::InvalidInput)
            ));
        }
        for phone in ["", "123", "+00123", "+1 234", "+1234567890123456", "+123x"] {
            assert!(matches!(
                c.delete_saved_contacts(42, vec![phone.into()]).await,
                Err(ContactWriteError::InvalidInput)
            ));
            assert!(matches!(
                c.import_contacts(42, vec![input("a", None, Some(phone))])
                    .await,
                Err(ContactWriteError::InvalidInput)
            ));
        }
        for values in [vec![], vec![" ".into()], vec![PHONE.to_owned(); 2]] {
            assert!(matches!(
                c.delete_contacts(42, values.clone()).await,
                Err(ContactWriteError::InvalidInput)
            ));
            assert!(matches!(
                c.delete_saved_contacts(42, values).await,
                Err(ContactWriteError::InvalidInput)
            ));
        }
        assert!(matches!(
            c.clear_saved_contacts(0).await,
            Err(ContactWriteError::InvalidOwner)
        ));
        for err in [
            c.import_contacts(43, vec![valid.clone()]).await.err(),
            c.add_contact(43, valid).await.err(),
            c.delete_contacts(43, vec!["a".into()]).await.err(),
            c.delete_saved_contacts(43, vec![PHONE.into()]).await.err(),
            c.clear_saved_contacts(43).await.err(),
        ] {
            assert!(matches!(err, Some(ContactWriteError::OwnerMismatch)));
        }
        assert!(calls.is_empty());
    })
    .await
    .unwrap();
    c.close().await;
    host.close().await;
}

#[tokio::test]
async fn full_import_batch_can_return_only_retries_without_an_invalidation() {
    let (c, host, mut calls) = connected(returning(), 42).await;
    let entries: Vec<_> = (0..500)
        .map(|i| input(&i.to_string(), Some(100 + i), None))
        .collect();
    let result = exchange(
        &mut calls,
        c.import_contacts(42, entries.clone()),
        rpc::IMPORT_CONTACTS,
        p::ImportContactsRequest {
            contacts: entries.iter().map(expected).collect(),
        },
        payload(p::ImportContactsResponse {
            retry_contacts: entries.iter().rev().map(row).collect(),
            ..Default::default()
        }),
    )
    .await
    .unwrap();
    let ImportContactsOutcome::Confirmed {
        imported_contacts,
        retry_contacts,
    } = result
    else {
        panic!("expected a complete retry list")
    };
    assert!(imported_contacts.is_empty());
    assert_eq!(retry_contacts.len(), 500);
    assert_eq!(retry_contacts[0].custom_id, "499");
    assert_eq!(retry_contacts[499].user_id, 100);
    assert!(calls.is_empty());
    c.close().await;
    host.close().await;
}

#[tokio::test]
async fn retry_only_import_and_saved_ack_do_not_depend_on_usable_updates() {
    let (c, host, mut calls) = connected(returning(), 42).await;
    let entry = input("retry", None, Some(PHONE));
    let result = exchange(
        &mut calls,
        c.import_contacts(42, vec![entry.clone()]),
        rpc::IMPORT_CONTACTS,
        p::ImportContactsRequest {
            contacts: vec![expected(&entry)],
        },
        payload(p::ImportContactsResponse {
            imported_contacts: vec![],
            retry_contacts: vec![row(&entry)],
            updates: mixed_updates(),
        }),
    )
    .await
    .unwrap();
    let ImportContactsOutcome::Confirmed {
        imported_contacts,
        retry_contacts,
    } = result
    else {
        panic!("updates must not discard a retry report")
    };
    assert!(imported_contacts.is_empty());
    assert_eq!(retry_contacts.len(), 1);
    assert_eq!(retry_contacts[0].custom_id, "retry");

    for success in [true, false] {
        let result = exchange(
            &mut calls,
            c.clear_saved_contacts(42),
            rpc::RESET_SAVED,
            p::ResetSavedRequest {},
            with_unknown_update(
                2,
                p::ResetSavedResponse {
                    success,
                    updates: vec![],
                },
            ),
        )
        .await
        .unwrap();
        assert_eq!(
            result,
            if success {
                SavedContactsOutcome::Confirmed
            } else {
                SavedContactsOutcome::Unconfirmed
            }
        );
    }
    c.close().await;
    host.close().await;
}

#[tokio::test]
async fn imports_and_adds_reject_foreign_duplicate_or_incomplete_reports() {
    let (c, host, mut calls) = connected(returning(), 42).await;
    let entry = input("a", Some(7), None);
    let imported = |id: &str, user_id| p::ImportedContact {
        custom_id: id.into(),
        user_id,
    };
    let report = |imported_contacts, retry_contacts, updates| {
        payload(p::ImportContactsResponse {
            imported_contacts,
            retry_contacts,
            updates,
        })
    };
    for reply in [
        report(vec![], vec![], vec![]),
        report(vec![imported("b", 7)], vec![], vec![]),
        report(vec![imported("a", 8)], vec![], vec![]),
        report(vec![imported("a", 7); 2], vec![], vec![]),
        report(vec![imported("a", 7)], vec![row(&entry)], vec![]),
        report(vec![], vec![], mixed_updates()),
        report(
            vec![],
            vec![p::Contact {
                phone: PHONE.into(),
                ..row(&entry)
            }],
            vec![],
        ),
        // Valid import followed by a truncated nested change.
        Outcome::Payload(vec![10, 5, 8, 7, 18, 1, b'a', 26, 3, 0xea, 1, 1]),
        Outcome::Payload(vec![10, 7, 8, 8, 8, 7, 18, 1, b'a']),
    ] {
        let result = exchange(
            &mut calls,
            c.import_contacts(42, vec![entry.clone()]),
            rpc::IMPORT_CONTACTS,
            p::ImportContactsRequest {
                contacts: vec![expected(&entry)],
            },
            reply,
        )
        .await
        .unwrap();
        assert!(matches!(result, ImportContactsOutcome::Unconfirmed));
    }
    let add = |contact, updates| p::AddContactResponse { contact, updates };
    let exact = add(Some(row(&entry)), vec![]).encode_to_vec();
    for reply in [
        payload(add(None, vec![contacts_changed()])),
        payload(add(
            Some(p::Contact {
                user_id: 0,
                ..row(&entry)
            }),
            vec![],
        )),
        payload(add(
            Some(p::Contact {
                user_id: 8,
                ..row(&entry)
            }),
            vec![],
        )),
        payload(add(
            Some(p::Contact {
                custom_id: "b".into(),
                ..row(&entry)
            }),
            vec![],
        )),
        Outcome::Payload([exact.clone(), vec![18, 1, 0xff]].concat()),
        Outcome::Payload(exact.repeat(2)),
        Outcome::Payload([exact, vec![24, 1]].concat()),
    ] {
        let result = exchange(
            &mut calls,
            c.add_contact(42, entry.clone()),
            rpc::ADD_CONTACT,
            p::AddContactRequest {
                contact: Some(expected(&entry)),
            },
            reply,
        )
        .await
        .unwrap();
        assert!(matches!(result, AddContactOutcome::Unconfirmed));
    }
    c.close().await;
    host.close().await;
}

#[tokio::test]
async fn deletions_reject_contradictions_foreign_updates_and_ambiguous_wire() {
    let (c, host, mut calls) = connected(returning(), 42).await;
    let ids = vec!["a".to_owned(), "b".into()];
    let report = |success, deleted_count, failed_custom_ids, updates| {
        payload(p::DeleteContactsResponse {
            success,
            deleted_count,
            failed_custom_ids,
            updates,
        })
    };
    for reply in [
        report(true, 1, vec!["a".into()], vec![]),
        report(false, 2, vec![], vec![]),
        report(true, 1, vec![], vec![]),
        report(false, 1, vec!["foreign".into()], vec![]),
        report(false, 0, vec!["b".into(); 2], vec![]),
        report(false, 1, ids.clone(), mixed_updates()),
        Outcome::Payload(vec![8, 1, 16, 2, 34, 1, 0xff]),
        report(true, -1, vec![], vec![]),
        Outcome::Payload(vec![8, 1, 16, 1, 16, 2]),
        Outcome::Payload(vec![8, 1, 16, 130, 128, 128, 128, 16]),
    ] {
        let result = exchange(
            &mut calls,
            c.delete_contacts(42, ids.clone()),
            rpc::DELETE_CONTACTS,
            p::DeleteContactsRequest {
                custom_ids: ids.clone(),
            },
            reply,
        )
        .await
        .unwrap();
        assert!(matches!(result, DeleteContactsOutcome::Unconfirmed));
    }
    for reply in [
        Outcome::Payload(vec![]),
        Outcome::Payload(vec![8, 0]),
        Outcome::Payload(vec![8, 2]),
        Outcome::Payload(vec![8, 0, 8, 1]),
        Outcome::Payload(vec![8, 1, 18, 2, 1]),
        Outcome::Payload(vec![8, 1, 24, 1]),
        Outcome::Payload(vec![8, 1, 18, 1, 0xff]),
        Outcome::Payload(vec![8, 1, 18, 3, 0xa2, 6, 1]), // truncated future case
        Outcome::Payload(vec![8, 1, 18, 4, 0xea, 1, 1, 0]), // malformed known case
        Outcome::Payload(vec![8, 1, 18, 6, 0xea, 1, 0, 0xa2, 6, 0]), // two cases
        with_unknown_update(
            2,
            p::ResetSavedResponse {
                success: false,
                updates: mixed_updates(),
            },
        ),
    ] {
        let phones = vec![PHONE.to_owned()];
        let deleted = exchange(
            &mut calls,
            c.delete_saved_contacts(42, phones.clone()),
            rpc::DELETE_BY_PHONES,
            p::DeleteByPhonesRequest { phones },
            reply.clone(),
        )
        .await
        .unwrap();
        assert_eq!(deleted, SavedContactsOutcome::Unconfirmed);
        let cleared = exchange(
            &mut calls,
            c.clear_saved_contacts(42),
            rpc::RESET_SAVED,
            p::ResetSavedRequest {},
            reply,
        )
        .await
        .unwrap();
        assert_eq!(cleared, SavedContactsOutcome::Unconfirmed);
    }
    c.close().await;
    host.close().await;
}

#[tokio::test]
async fn contact_writes_redact_refusals_and_never_replay_unknown_outcomes() {
    let (c, host, mut calls) = connected(returning(), 42).await;
    for code in [
        ErrorCode::Unavailable,
        ErrorCode::DeadlineExceeded,
        ErrorCode::InvalidArgument,
        ErrorCode::PermissionDenied,
    ] {
        let result = exchange(
            &mut calls,
            c.clear_saved_contacts(42),
            rpc::RESET_SAVED,
            p::ResetSavedRequest {},
            Outcome::Error(RpcError {
                code: code as i32,
                message: PHONE.into(),
            }),
        )
        .await;
        if matches!(code, ErrorCode::Unavailable | ErrorCode::DeadlineExceeded) {
            assert_eq!(result.unwrap(), SavedContactsOutcome::Unconfirmed);
        } else {
            let error = result.unwrap_err();
            assert!(!format!("{error:?} {error}").contains(PHONE));
            assert!(matches!(error, ContactWriteError::Client(e) if e.code() == code));
        }
    }
    assert!(matches!(
        c.clear_saved_contacts(42).await,
        Err(ContactWriteError::ScopeChanged)
    ));
    assert!(calls.is_empty());
    c.close().await;
    host.close().await;
}

#[tokio::test]
async fn held_import_rejects_duplicate_dispatch_and_late_confirmation_after_owner_change() {
    let (c, host, mut calls) = connected(returning(), 42).await;
    timeout(WAIT, async {
        let entries = vec![input("a", Some(7), None)];
        let command = c.import_contacts(42, entries.clone());
        tokio::pin!(command);
        let (req, reply) = tokio::select! {
            r = calls.recv() => r.unwrap(),
            _ = &mut command => panic!("premature completion"),
        };
        assert_eq!(req.method, rpc::IMPORT_CONTACTS);
        assert!(matches!(
            c.clone().import_contacts(42, entries).await,
            Err(ContactWriteError::InProgress)
        ));
        c.set_principal_user_id(43).await;
        let _ = reply.send(payload(p::ImportContactsResponse {
            imported_contacts: vec![p::ImportedContact {
                custom_id: "a".into(),
                user_id: 7,
            }],
            ..Default::default()
        }));
        assert!(matches!(
            command.await.unwrap(),
            ImportContactsOutcome::Unconfirmed
        ));
        assert!(calls.is_empty());
    })
    .await
    .unwrap();
    c.close().await;
    host.close().await;
}

#[tokio::test]
async fn commands_send_only_the_user_target_once_and_accept_optional_matching_changes() {
    let (c, host, mut calls) = connected(returning(), 42).await;
    let user = i64::MAX;
    for with_change in [false, true] {
        let updates = |blocked| {
            if with_change {
                vec![change(user, blocked)]
            } else {
                vec![]
            }
        };
        let block = exchange(
            &mut calls,
            c.block_user(42, user),
            rpc::BLOCK,
            p::BlockRequest {
                target: target(user),
            },
            payload(p::BlockResponse {
                blocked: true,
                updates: updates(true),
            }),
        )
        .await
        .unwrap();
        assert_eq!(block, ContactBlockOutcome::Confirmed);
        let unblock = exchange(
            &mut calls,
            c.unblock_user(42, user),
            rpc::UNBLOCK,
            p::UnblockRequest {
                target: target(user),
            },
            payload(p::UnblockResponse {
                unblocked: true,
                updates: updates(false),
            }),
        )
        .await
        .unwrap();
        assert_eq!(unblock, ContactBlockOutcome::Confirmed);
    }
    c.close().await;
    host.close().await;
}

#[tokio::test]
async fn block_and_unblock_ignore_independent_updates_before_and_after_the_ack() {
    let (c, host, mut calls) = connected(returning(), 42).await;
    for matching in [false, true] {
        let updates = |blocked: bool| {
            let mut entries = mixed_updates();
            entries.push(change(8, !blocked));
            if matching {
                entries.extend([change(7, blocked), change(7, blocked)]);
            }
            entries
        };
        let block = exchange(
            &mut calls,
            c.block_user(42, 7),
            rpc::BLOCK,
            p::BlockRequest { target: target(7) },
            with_unknown_update(
                2,
                p::BlockResponse {
                    blocked: true,
                    updates: updates(true),
                },
            ),
        )
        .await
        .unwrap();
        assert_eq!(block, ContactBlockOutcome::Confirmed);
        let unblock = exchange(
            &mut calls,
            c.unblock_user(42, 7),
            rpc::UNBLOCK,
            p::UnblockRequest { target: target(7) },
            with_unknown_update(
                2,
                p::UnblockResponse {
                    unblocked: true,
                    updates: updates(false),
                },
            ),
        )
        .await
        .unwrap();
        assert_eq!(unblock, ContactBlockOutcome::Confirmed);
    }
    // A valid PeerBlockChanged with blocked before user_id, before the acknowledgement.
    let block = exchange(
        &mut calls,
        c.block_user(42, 7),
        rpc::BLOCK,
        p::BlockRequest { target: target(7) },
        Outcome::Payload(vec![18, 7, 0xf2, 1, 4, 16, 1, 8, 7, 8, 1]),
    )
    .await
    .unwrap();
    assert_eq!(block, ContactBlockOutcome::Confirmed);
    c.close().await;
    host.close().await;
}

#[tokio::test]
async fn malformed_missing_duplicate_or_contradictory_confirmations_are_uncertain() {
    let (c, host, mut calls) = connected(returning(), 42).await;
    let response = |updates| {
        payload(p::BlockResponse {
            blocked: true,
            updates,
        })
    };
    for reply in [
        Outcome::Payload(vec![]),
        Outcome::Payload(vec![8, 0]),
        Outcome::Payload(vec![8, 2]),
        Outcome::Payload(vec![8, 0, 8, 1]),
        Outcome::Payload(vec![8, 1, 8, 1]),
        Outcome::Payload(vec![8, 1, 18, 5, 1]),
        Outcome::Payload(vec![8, 1, 24, 1]),
        payload(p::BlockResponse {
            blocked: false,
            updates: vec![change(7, true)],
        }),
        with_unknown_update(2, p::BlockResponse::default()),
        response(vec![p::Update::default()]),
        response(vec![change(0, true)]),
        // Malformed nested peer, non-boolean state, duplicate ID and two cases in one entry.
        Outcome::Payload(vec![8, 1, 18, 4, 0xf2, 1, 1, 8]),
        Outcome::Payload(vec![8, 1, 18, 7, 0xf2, 1, 4, 8, 7, 16, 2]),
        Outcome::Payload(vec![8, 1, 18, 9, 0xf2, 1, 6, 8, 8, 8, 7, 16, 1]),
        Outcome::Payload(vec![8, 1, 18, 8, 0xf2, 1, 2, 8, 7, 0xea, 1, 0]),
        response(vec![change(7, false)]),
        response(vec![change(7, false), contacts_changed(), change(7, true)]),
    ] {
        let outcome = exchange(
            &mut calls,
            c.block_user(42, 7),
            rpc::BLOCK,
            p::BlockRequest { target: target(7) },
            reply,
        )
        .await
        .unwrap();
        assert_eq!(outcome, ContactBlockOutcome::Unconfirmed);
    }
    for reply in [
        p::UnblockResponse::default(),
        p::UnblockResponse {
            unblocked: true,
            updates: vec![change(7, false), contacts_changed(), change(7, true)],
        },
    ] {
        let outcome = exchange(
            &mut calls,
            c.unblock_user(42, 7),
            rpc::UNBLOCK,
            p::UnblockRequest { target: target(7) },
            payload(reply),
        )
        .await
        .unwrap();
        assert_eq!(outcome, ContactBlockOutcome::Unconfirmed);
    }
    c.close().await;
    host.close().await;
}

#[tokio::test]
async fn commands_distinguish_redacted_refusals_from_ambiguous_rpc_errors() {
    let (c, host, mut calls) = connected(returning(), 42).await;
    for code in [
        ErrorCode::Unavailable,
        ErrorCode::DeadlineExceeded,
        ErrorCode::Internal,
        ErrorCode::ResourceExhausted,
        ErrorCode::Cancelled,
        ErrorCode::DataLoss,
        ErrorCode::NotFound,
        ErrorCode::PermissionDenied,
    ] {
        let result = exchange(
            &mut calls,
            c.unblock_user(42, 7),
            rpc::UNBLOCK,
            p::UnblockRequest { target: target(7) },
            Outcome::Error(RpcError {
                code: code as i32,
                message: "private diagnostic".into(),
            }),
        )
        .await;
        match code {
            ErrorCode::NotFound | ErrorCode::PermissionDenied => {
                let ContactBlockError::Client(error) = result.unwrap_err() else {
                    panic!("expected refusal");
                };
                assert_eq!(error.code(), code);
                assert!(!format!("{error:?}").contains("private diagnostic"));
            }
            _ => assert_eq!(result.unwrap(), ContactBlockOutcome::Unconfirmed),
        }
    }
    assert!(matches!(
        c.block_user(42, 7).await,
        Err(ContactBlockError::ScopeChanged)
    ));
    assert!(calls.is_empty());
    c.close().await;
    host.close().await;
}

#[tokio::test]
async fn commands_reject_self_invalid_ids_and_mismatched_accounts_locally() {
    for principal in [42, 43] {
        let (c, host, calls) = connected(returning(), principal).await;
        timeout(WAIT, async {
            for id in [0, -1, 42] {
                assert!(matches!(
                    c.block_user(42, id).await,
                    Err(ContactBlockError::InvalidUser)
                ));
                assert!(matches!(
                    c.unblock_user(42, id).await,
                    Err(ContactBlockError::InvalidUser)
                ));
            }
            assert!(matches!(
                c.block_user(0, 7).await,
                Err(ContactBlockError::InvalidOwner)
            ));
            assert!(matches!(
                c.block_user(43, 7).await,
                Err(ContactBlockError::OwnerMismatch)
            ));
            assert!(matches!(
                c.unblock_user(43, 7).await,
                Err(ContactBlockError::OwnerMismatch)
            ));
            assert!(calls.is_empty());
        })
        .await
        .unwrap();
        c.close().await;
        host.close().await;
    }
}

#[tokio::test]
async fn late_unblock_confirmation_after_denial_is_unconfirmed_on_the_open_socket() {
    let (c, host, mut calls) = connected(returning(), 42).await;
    exchange(
        &mut calls,
        c.load_contacts(42),
        rpc::GET_CONTACTS,
        p::GetContactsRequest { hash: 0 },
        payload(p::GetContactsResponse::default()),
    )
    .await
    .unwrap();
    timeout(WAIT, async {
        let command = c.unblock_user(42, 7);
        tokio::pin!(command);
        let (req, reply) = tokio::select! {
            r = calls.recv() => r.unwrap(),
            _ = &mut command => panic!("premature completion"),
        };
        assert_eq!(req.method, rpc::UNBLOCK);
        let denial = exchange(
            &mut calls,
            c.load_contacts(42),
            rpc::GET_CONTACTS,
            p::GetContactsRequest { hash: 0 },
            Outcome::Error(RpcError {
                code: ErrorCode::PermissionDenied as i32,
                message: "denied".into(),
            }),
        )
        .await;
        assert!(matches!(denial, Err(E::Client(e)) if e.code() == ErrorCode::PermissionDenied));
        assert!(c.is_connected().await);
        reply
            .send(payload(p::UnblockResponse {
                unblocked: true,
                updates: vec![change(7, false)],
            }))
            .unwrap();
        assert_eq!(command.await.unwrap(), ContactBlockOutcome::Unconfirmed);
        assert!(calls.is_empty());
    })
    .await
    .unwrap();
    c.close().await;
    host.close().await;
}

#[tokio::test]
async fn losing_the_original_connection_after_dispatch_leaves_the_attempt_unconfirmed() {
    let (c, host, mut calls) = connected(returning(), 42).await;
    timeout(WAIT, async {
        let command = c.block_user(42, 7);
        tokio::pin!(command);
        let (req, reply) = tokio::select! {
            r = calls.recv() => r.unwrap(),
            _ = &mut command => panic!("premature completion"),
        };
        assert_eq!(req.method, rpc::BLOCK);
        c.replace_trust_source(returning()).await.unwrap();
        let _ = reply.send(payload(p::BlockResponse {
            blocked: true,
            updates: vec![],
        }));
        assert_eq!(command.await.unwrap(), ContactBlockOutcome::Unconfirmed);
        assert!(calls.is_empty());
    })
    .await
    .unwrap();
    c.close().await;
    host.close().await;
}

#[tokio::test]
async fn independent_reads_preserve_contact_details_and_blocked_page_order() {
    let (c, host, mut calls) = connected(returning(), 42).await;
    let contacts = exchange(
        &mut calls,
        c.load_contacts(42),
        rpc::GET_CONTACTS,
        p::GetContactsRequest { hash: 0 },
        payload(p::GetContactsResponse {
            contacts: vec![p::Contact {
                user_id: i64::MAX,
                first_name: "李".into(),
                last_name: None,
                phone: "+12025550123".into(),
                custom_id: "001".into(),
            }],
            saved_count: 3,
        }),
    )
    .await
    .unwrap();
    assert_eq!((contacts.saved_count, contacts.contacts.len()), (3, 1));
    let row = &contacts.contacts[0];
    assert_eq!((row.user_id, row.last_name.as_ref()), (i64::MAX, None));
    assert_eq!(
        (&*row.first_name, &*row.phone, &*row.custom_id),
        ("李", "+12025550123", "001")
    );

    let saved = exchange(
        &mut calls,
        c.load_saved_contacts(42),
        rpc::GET_SAVED,
        p::GetSavedRequest {},
        payload(p::GetSavedResponse {
            contacts: vec![
                p::SavedContact {
                    phone: "+12025550124".into(),
                    first_name: "A".into(),
                    last_name: Some("B".into()),
                    date: Some(prost_types::Timestamp {
                        seconds: 4_100_000_000,
                        nanos: 123_456_789,
                    }),
                },
                p::SavedContact {
                    phone: "+12025550125".into(),
                    ..Default::default()
                },
            ],
        }),
    )
    .await
    .unwrap();
    assert_eq!(saved[0].saved_at_unix_ms, Some(4_100_000_000_123));
    assert_eq!(saved[0].last_name.as_deref(), Some("B"));
    assert_eq!(saved[1].saved_at_unix_ms, None);

    let page = exchange(
        &mut calls,
        c.load_blocked_peers(42, 5, 100),
        rpc::GET_BLOCKED,
        p::GetBlockedRequest {
            offset: 5,
            limit: 100,
        },
        blocked(i32::MAX, &[i64::MAX, 8]),
    )
    .await
    .unwrap();
    assert_eq!(page.peer_ids, [i64::MAX, 8]);
    assert_eq!((page.offset, page.total_count), (5, i32::MAX));
    c.close().await;
    host.close().await;
}

#[tokio::test]
async fn unimplemented_is_redacted_and_does_not_disable_blocked_reads() {
    let (c, host, mut calls) = connected(returning(), 42).await;
    let result = exchange(
        &mut calls,
        c.load_contacts(42),
        rpc::GET_CONTACTS,
        p::GetContactsRequest { hash: 0 },
        Outcome::Error(RpcError {
            code: ErrorCode::Unimplemented as i32,
            message: "private phone number".into(),
        }),
    )
    .await;
    let Err(E::Client(error)) = result else {
        panic!("expected client error")
    };
    assert_eq!(error.code(), ErrorCode::Unimplemented);
    assert!(!format!("{error:?}").contains("private phone number"));
    let page = exchange(
        &mut calls,
        c.load_blocked_peers(42, 4, 1),
        rpc::GET_BLOCKED,
        p::GetBlockedRequest {
            offset: 4,
            limit: 1,
        },
        blocked(3, &[]),
    )
    .await
    .unwrap();
    assert!(page.peer_ids.is_empty());
    assert_eq!(page.total_count, 3);
    c.close().await;
    host.close().await;
}

#[tokio::test]
async fn rejects_bad_inputs_and_unproved_or_mismatched_owners_without_dispatch() {
    for (source, principal, owner) in [
        (support::source(), 42, 42),
        (returning(), 0, 42),
        (returning(), 43, 43),
        (returning(), 43, 42),
        (returning(), 42, 43),
    ] {
        let bootstrap = matches!(source, TrustSource::Bootstrap(_));
        let (c, host, calls) = connected(source, principal).await;
        timeout(WAIT, async {
            for (offset, limit) in [(-1, 1), (0, 0), (0, 101)] {
                assert!(matches!(
                    c.load_blocked_peers(owner, offset, limit).await,
                    Err(E::InvalidPage)
                ));
            }
            assert!(matches!(
                c.load_saved_contacts(0).await,
                Err(E::InvalidOwner)
            ));
            for error in [
                c.load_contacts(owner).await.err(),
                c.load_saved_contacts(owner).await.err(),
                c.load_blocked_peers(owner, 0, 1).await.err(),
            ] {
                if bootstrap {
                    assert!(matches!(
                        error,
                        Some(E::Client(TinkleError::NotConnected(_)))
                    ));
                } else {
                    assert!(matches!(error, Some(E::OwnerMismatch)));
                }
            }
            assert!(calls.is_empty());
        })
        .await
        .unwrap();
        c.close().await;
        host.close().await;
    }
}

#[tokio::test]
async fn malformed_or_inconsistent_replies_never_publish_partial_lists() {
    let (c, host, mut calls) = connected(returning(), 42).await;
    for response in [
        Outcome::Payload(vec![0xff]),
        blocked(-1, &[]),
        blocked(1, &[8]),
        blocked(5, &[8, 9, 10]),
        blocked(5, &[8, 0]),
        blocked(5, &[8, 8]),
        blocked(5, &[42]),
    ] {
        let result = exchange(
            &mut calls,
            c.load_blocked_peers(42, 1, 2),
            rpc::GET_BLOCKED,
            p::GetBlockedRequest {
                offset: 1,
                limit: 2,
            },
            response,
        )
        .await;
        assert!(matches!(result, Err(E::InvalidResponse)));
    }
    for (saved_count, user_id) in [(-1, 1), (0, 1), (1, 0)] {
        let result = exchange(
            &mut calls,
            c.load_contacts(42),
            rpc::GET_CONTACTS,
            p::GetContactsRequest { hash: 0 },
            payload(p::GetContactsResponse {
                contacts: vec![p::Contact {
                    user_id,
                    ..Default::default()
                }],
                saved_count,
            }),
        )
        .await;
        assert!(matches!(result, Err(E::InvalidResponse)));
    }
    let result = exchange(
        &mut calls,
        c.load_saved_contacts(42),
        rpc::GET_SAVED,
        p::GetSavedRequest {},
        payload(p::GetSavedResponse {
            contacts: vec![p::SavedContact {
                phone: "+12025550123".into(),
                date: Some(prost_types::Timestamp {
                    seconds: i64::MAX,
                    nanos: 0,
                }),
                ..Default::default()
            }],
        }),
    )
    .await;
    assert!(matches!(result, Err(E::InvalidResponse)));
    c.close().await;
    host.close().await;
}

#[tokio::test]
async fn concurrent_denial_withdraws_access_even_on_the_same_open_socket() {
    let (c, host, mut calls) = connected(returning(), 42).await;
    // Finish serialized InitConnect before holding one of two concurrent requests.
    let empty = exchange(
        &mut calls,
        c.load_contacts(42),
        rpc::GET_CONTACTS,
        p::GetContactsRequest { hash: 0 },
        payload(p::GetContactsResponse::default()),
    )
    .await
    .unwrap();
    assert!(empty.contacts.is_empty());
    timeout(WAIT, async {
        let (held, ()) = tokio::join!(c.load_blocked_peers(42, 0, 2), async {
            let (req, reply) = calls.recv().await.unwrap();
            assert_eq!(req.method, rpc::GET_BLOCKED);
            let denial = exchange(
                &mut calls,
                c.load_contacts(42),
                rpc::GET_CONTACTS,
                p::GetContactsRequest { hash: 0 },
                Outcome::Error(RpcError {
                    code: ErrorCode::PermissionDenied as i32,
                    message: "denied".into(),
                }),
            )
            .await;
            assert!(matches!(denial, Err(E::Client(e)) if e.code() == ErrorCode::PermissionDenied));
            reply.send(blocked(1, &[13])).unwrap();
        });
        assert!(c.is_connected().await);
        assert!(matches!(held, Err(E::ScopeChanged)));
        assert!(matches!(
            c.load_saved_contacts(42).await,
            Err(E::ScopeChanged)
        ));
        assert!(calls.is_empty());
    })
    .await
    .unwrap();
    c.close().await;
    host.close().await;
}

#[tokio::test]
async fn pending_read_cannot_follow_principal_or_same_owner_source_replacement() {
    for same_owner in [false, true] {
        let (c, host, mut calls) = connected(returning(), 42).await;
        timeout(WAIT, async {
            let read = c.load_contacts(42);
            tokio::pin!(read);
            let (req, reply) = tokio::select! {
                r = calls.recv() => r.unwrap(),
                _ = &mut read => panic!("premature completion"),
            };
            assert_eq!(req.method, rpc::GET_CONTACTS);
            if same_owner {
                c.replace_trust_source(returning()).await.unwrap();
            } else {
                c.set_principal_user_id(43).await;
            }
            let _ = reply.send(payload(p::GetContactsResponse::default()));
            assert!(read.await.is_err());
            assert!(calls.is_empty());
        })
        .await
        .unwrap();
        c.close().await;
        host.close().await;
    }
}

mod user_reads {
    use super::*;
    use p::{user::UserType, user_presence::Status};
    use tinkle_sdk::contact_reads::{UserLastSeen, UserLookup, UserPresence, UserReadError};
    use tinkle_sdk_schema::methods::usersservice::{GET_USERS, GET_USER_COMPLETE};

    fn request(ids: &[i64]) -> p::GetUsersRequest {
        p::GetUsersRequest {
            users: ids
                .iter()
                .map(|&user_id| p::UserInput { user_id })
                .collect(),
        }
    }

    fn empty(id: i64) -> p::User {
        p::User {
            user_type: Some(UserType::Empty(p::user::Empty { id })),
        }
    }

    fn data(id: i64, status: Option<Status>) -> p::User {
        p::User {
            user_type: Some(UserType::Data(p::user::UserData {
                id,
                name: Some(String::new()),
                verified: Some(false),
                presence: status.map(|s| p::UserPresence { status: Some(s) }),
                ..Default::default()
            })),
        }
    }

    #[tokio::test]
    async fn exact_slots_across_batches_preserve_duplicates_and_presence() {
        let (c, host, mut calls) = connected(returning(), 42).await;
        let mut first: Vec<_> = (1..=100).rev().collect();
        first[0] = i64::MAX;
        let last = [42, 1, 1, 7];
        let ids = [first.as_slice(), &last].concat();
        let result = timeout(WAIT, async {
            let (result, ()) = tokio::join!(c.load_users(42, ids), async {
                let (req, reply) = calls.recv().await.unwrap();
                assert_eq!(req.method, GET_USERS);
                assert_eq!(req.payload, request(&first).encode_to_vec());
                reply
                    .send(payload(p::GetUsersResponse {
                        users: first.iter().copied().map(empty).collect(),
                    }))
                    .unwrap();
                let (req, reply) = calls.recv().await.unwrap();
                assert_eq!(req.method, GET_USERS);
                assert_eq!(req.payload, request(&last).encode_to_vec());
                reply
                    .send(payload(p::GetUsersResponse {
                        users: vec![
                            data(42, None),
                            data(1, Some(Status::Empty(p::EmptyStatus {}))),
                            data(1, Some(Status::Online(p::OnlineStatus {}))),
                            data(
                                7,
                                Some(Status::Offline(p::OfflineStatus { last_seen: None })),
                            ),
                        ],
                    }))
                    .unwrap();
            });
            result.unwrap()
        })
        .await
        .unwrap();
        assert_eq!(result.len(), 104);
        for (slot, id) in result.iter().zip(first) {
            assert!(matches!(slot, UserLookup::Empty { user_id } if *user_id == id));
        }
        for ((slot, id), expected) in result[100..].iter().zip(last).zip([
            None,
            Some(UserPresence::Unknown),
            Some(UserPresence::Online),
            Some(UserPresence::Offline { last_seen: None }),
        ]) {
            let UserLookup::Data { profile } = slot else {
                panic!("missing user data")
            };
            assert_eq!(profile.user_id, id);
            assert_eq!(profile.name.as_deref(), Some(""));
            assert_eq!((profile.verified, profile.bot), (Some(false), None));
            assert!(profile.presence == expected);
        }
        assert!(calls.is_empty());
        c.close().await;
        host.close().await;
    }

    #[tokio::test]
    async fn complete_profile_uses_only_current_disclosures() {
        use image::ImageEncoder;
        let (c, host, mut calls) = connected(returning(), 42).await;
        let id = i64::MAX;
        let mut jpeg = Vec::new();
        image::codecs::jpeg::JpegEncoder::new_with_quality(&mut jpeg, 90)
            .write_image(&[0; 6], 2, 1, image::ExtendedColorType::Rgb8)
            .unwrap();
        let profile = exchange(
            &mut calls,
            c.load_user_profile(42, id),
            GET_USER_COMPLETE,
            p::GetUserCompleteRequest { user_id: id },
            payload(p::GetUserCompleteResponse {
                id,
                phone_number: Some(PHONE.into()),
                name: Some("李".into()),
                username: None,
                about: Some(String::new()),
                verified: Some(false),
                premium: Some(true),
                fake: None,
                scam: Some(false),
                bot: Some(true),
                deleted: None,
                photo: Some(p::UserPhoto {
                    file_id: 21,
                    photo_id: 22,
                    representation_revision: Some(u64::MAX),
                    inline_preview: Some(p::InlinePreview {
                        width: 2,
                        height: 1,
                        jpeg: jpeg.clone().into(),
                    }),
                    thumbnail: Some(p::Thumbnail {
                        file_id: 23,
                        width: 40,
                        height: 20,
                    }),
                }),
                presence: Some(p::UserPresence {
                    status: Some(Status::Offline(p::OfflineStatus {
                        last_seen: Some(prost_types::Timestamp {
                            seconds: 0,
                            nanos: 123,
                        }),
                    })),
                }),
            }),
        )
        .await
        .unwrap();
        assert_eq!(profile.user_id, id);
        assert_eq!(profile.phone_number.as_deref(), Some(PHONE));
        assert_eq!(profile.name.as_deref(), Some("李"));
        assert_eq!(
            (profile.about.as_deref(), profile.username),
            (Some(""), None)
        );
        assert_eq!(
            (profile.verified, profile.premium, profile.fake),
            (Some(false), Some(true), None)
        );
        assert_eq!(
            (profile.scam, profile.bot, profile.deleted),
            (Some(false), Some(true), None)
        );
        let photo = profile.photo.unwrap();
        assert_eq!((photo.file_id, photo.photo_id), (21, 22));
        assert_eq!(photo.representation_revision, Some(u64::MAX));
        assert_eq!(photo.inline_preview.unwrap().jpeg, jpeg);
        let thumb = photo.thumbnail.unwrap();
        assert_eq!((thumb.file_id, thumb.width, thumb.height), (23, 40, 20));
        assert!(matches!(
            profile.presence,
            Some(UserPresence::Offline {
                last_seen: Some(UserLastSeen {
                    unix_seconds: 0,
                    nanos: 123
                })
            })
        ));
        let fresh = exchange(
            &mut calls,
            c.load_user_profile(42, id),
            GET_USER_COMPLETE,
            p::GetUserCompleteRequest { user_id: id },
            payload(p::GetUserCompleteResponse {
                id,
                ..Default::default()
            }),
        )
        .await
        .unwrap();
        assert!(fresh.presence.is_none() && fresh.phone_number.is_none() && fresh.photo.is_none());
        let result = exchange(
            &mut calls,
            c.load_user_profile(42, id),
            GET_USER_COMPLETE,
            p::GetUserCompleteRequest { user_id: id },
            Outcome::Error(RpcError {
                code: ErrorCode::NotFound as i32,
                message: PHONE.into(),
            }),
        )
        .await;
        let Err(UserReadError::Client(error)) = result else {
            panic!("expected RPC failure")
        };
        assert_eq!(error.code(), ErrorCode::NotFound);
        assert!(!format!("{error:?}").contains(PHONE));
        c.close().await;
        host.close().await;
    }

    #[tokio::test]
    async fn rejects_foreign_missing_extra_and_ambiguous_rows() {
        let (c, host, mut calls) = connected(returning(), 42).await;
        for users in [
            vec![empty(2), empty(1)],
            vec![data(3, None), empty(2)],
            vec![empty(1), empty(3)],
            vec![empty(1)],
            vec![empty(1), empty(2), empty(3)],
            vec![p::User::default(), empty(2)],
        ] {
            let result = exchange(
                &mut calls,
                c.load_users(42, vec![1, 2]),
                GET_USERS,
                request(&[1, 2]),
                payload(p::GetUsersResponse { users }),
            )
            .await;
            assert!(matches!(result, Err(UserReadError::InvalidResponse)));
        }
        for outcome in [
            payload(p::GetUserCompleteResponse {
                id: 7,
                ..Default::default()
            }),
            Outcome::Payload(vec![8, 7, 8, 1]), // Foreign ID overwritten by requested ID.
            Outcome::Payload(vec![8, 1, 106, 0]), // No status case.
            Outcome::Payload(vec![8, 1, 106, 4, 26, 0, 10, 0]), // Unknown and online.
            payload(p::GetUserCompleteResponse {
                id: 1,
                presence: Some(p::UserPresence {
                    status: Some(Status::Offline(p::OfflineStatus {
                        last_seen: Some(prost_types::Timestamp {
                            seconds: 0,
                            nanos: -1,
                        }),
                    })),
                }),
                ..Default::default()
            }),
        ] {
            let result = exchange(
                &mut calls,
                c.load_user_profile(42, 1),
                GET_USER_COMPLETE,
                p::GetUserCompleteRequest { user_id: 1 },
                outcome,
            )
            .await;
            assert!(matches!(result, Err(UserReadError::InvalidResponse)));
        }
        c.close().await;
        host.close().await;
    }

    #[tokio::test]
    async fn empty_invalid_and_wrong_viewer_reads_do_not_dispatch() {
        let (c, host, calls) = connected(returning(), 42).await;
        timeout(WAIT, async {
            assert!(c.load_users(42, vec![]).await.unwrap().is_empty());
            let mut ids = vec![1; 100];
            ids.push(-1);
            assert!(matches!(
                c.load_users(42, ids).await,
                Err(UserReadError::InvalidUser)
            ));
            assert!(matches!(
                c.load_users(43, vec![]).await,
                Err(UserReadError::OwnerMismatch)
            ));
            assert!(matches!(
                c.load_user_profile(43, 1).await,
                Err(UserReadError::OwnerMismatch)
            ));
            assert!(calls.is_empty());
        })
        .await
        .unwrap();
        c.close().await;
        host.close().await;

        let (c, host, calls) = connected(returning(), 43).await;
        assert!(matches!(
            timeout(WAIT, c.load_users(43, vec![7])).await.unwrap(),
            Err(UserReadError::OwnerMismatch)
        ));
        assert!(calls.is_empty());
        c.close().await;
        host.close().await;
    }

    #[tokio::test]
    async fn principal_aba_drops_pending_batch_and_stops_followups() {
        let (c, host, mut calls) = connected(returning(), 42).await;
        timeout(WAIT, async {
            let (result, ()) = tokio::join!(c.load_users(42, vec![7; 101]), async {
                let (req, reply) = calls.recv().await.unwrap();
                assert_eq!(req.method, GET_USERS);
                c.set_principal_user_id(43).await;
                c.set_principal_user_id(42).await;
                let _ = reply.send(payload(p::GetUsersResponse {
                    users: vec![empty(7); 100],
                }));
            });
            assert!(result.is_err());
            assert!(calls.is_empty());
        })
        .await
        .unwrap();
        c.close().await;
        host.close().await;
    }
}
