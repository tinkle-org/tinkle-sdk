use super::*;
use local::{observe, Observation};
use own_dialog_tests::{connected, deny, fail_checkpoint, Gateway};
use p::bot_command_scope::Scope;
use p::bot_launch_target::Target;
use rusqlite::Connection;
use syntra_core::proto::rpc_result::Outcome;

const BOT: i64 = 72;
const SUBJECT: i64 = i64::MAX;
const USER: &str = "user:42";

async fn start(path: &str) -> (Client, Client, Pass, Gateway, Connection) {
    let db = Arc::new(Storage::open(path).unwrap());
    let (client, gateway) = connected(db.clone()).await;
    let reader = client.own_dialog_scope(42).await.unwrap();
    let pass = Pass {
        id: 17,
        principal: USER.into(),
        incarnation: db.principal_cache_incarnation(USER).unwrap(),
    };
    pass.begin(&db).unwrap();
    let pos = reader.position(&pass).await.unwrap();
    if pos.checkpoint().is_none() && pos.pending() == Pending::None {
        for change in [Transition::Cut(b"cut"), Transition::Scanned] {
            reader
                .position(&pass)
                .await
                .unwrap()
                .commit(&db, change, || true)
                .unwrap();
        }
    }
    (
        client,
        reader,
        pass,
        gateway,
        Connection::open(path).unwrap(),
    )
}

fn hint(change: Change) -> p::Update {
    p::Update {
        change: Some(change),
    }
}

fn commands(tag: &str) -> p::GetCommandsRequest {
    p::GetCommandsRequest {
        bot_id: BOT,
        scope: Some(p::BotCommandScope {
            scope: Some(Scope::ChatParticipant(p::BotCommandScopeChatParticipant {
                chat_id: 19,
                user_id: SUBJECT,
            })),
        }),
        language_tag: tag.into(),
    }
}

fn changed(req: p::GetCommandsRequest) -> p::Update {
    hint(Change::BotCommandsChanged(p::BotCommandsChanged {
        bot_id: req.bot_id,
        scope: req.scope,
        language_tag: req.language_tag,
    }))
}

fn launch(user_id: i64) -> p::Update {
    hint(Change::BotLaunchTargetChanged(p::BotLaunchTargetChanged {
        bot_id: BOT,
        user_id,
    }))
}

fn metadata(language: Option<&str>) -> p::Update {
    hint(Change::BotChanged(p::BotChanged {
        bot_id: BOT,
        language_tag: language.map(String::from),
    }))
}

fn permissions() -> p::Update {
    hint(Change::BotPermissionsChanged(p::BotPermissionsChanged {
        bot_id: BOT,
    }))
}

fn owned() -> p::OwnedBot {
    p::OwnedBot {
        bot_id: BOT,
        name: "Assistant".into(),
        username: "first_bot".into(),
        active_usernames: vec!["first_bot".into(), "alternate_bot".into()],
    }
}

fn profile(tag: &str) -> p::GetBotProfileRequest {
    p::GetBotProfileRequest {
        bot_id: BOT,
        language_tag: tag.into(),
    }
}

fn settings(tag: &str) -> p::GetBotProfileResponse {
    p::GetBotProfileResponse {
        profile: Some(p::LocalizedBotProfile {
            display_name: format!("Name {tag}"),
            ..Default::default()
        }),
        requested_group_scopes: Some(p::ChatAdminScopes {
            pin_messages: true,
            ..Default::default()
        }),
        requested_broadcast_scopes: Some(Default::default()),
    }
}

fn target(user_id: i64) -> p::GetLaunchTargetRequest {
    p::GetLaunchTargetRequest {
        bot_id: BOT,
        user_id,
    }
}

fn destination(user_id: i64) -> p::BotLaunchTarget {
    let target = if user_id == 0 {
        Target::PlatformDefault(Default::default())
    } else {
        Target::MiniApp(p::BotLaunchTargetMiniApp {
            label: "Private".into(),
            url: "https://example.org/private".into(),
        })
    };
    p::BotLaunchTarget {
        target: Some(target),
    }
}

fn payload(message: impl Message) -> Outcome {
    Outcome::Payload(message.encode_to_vec())
}

fn missing() -> Outcome {
    Outcome::Error(syntra_core::proto::RpcError {
        code: crate::ErrorCode::NotFound as i32,
        message: String::new(),
    })
}

async fn ownership(server: &mut Gateway, bots: Vec<p::OwnedBot>) {
    server
        .request(rpc::LIST_OWNED_BOTS, p::ListOwnedBotsRequest {})
        .await
        .send(payload(p::ListOwnedBotsResponse { bots }))
        .unwrap();
}

async fn consent(server: &mut Gateway, can_send: bool) {
    server
        .request(rpc::CAN_MESSAGE_ME, p::CanMessageMeRequest { bot_id: BOT })
        .await
        .send(payload(p::CanMessageMeResponse { can_send }))
        .unwrap();
}

async fn write_consent(client: &Client, server: &mut Gateway) {
    let bots = client.bots();
    let grant = p::AllowMessagesFromRequest { bot_id: BOT };
    let (ack, ()) = tokio::join!(bots.allow_messages_from(grant), async {
        server
            .request(rpc::ALLOW_MESSAGES_FROM, grant)
            .await
            .send(payload(p::AllowMessagesFromResponse {
                success: true,
                updates: vec![],
            }))
            .unwrap();
    });
    assert!(ack.unwrap().success);
}

fn command_list(tag: &str) -> p::GetCommandsResponse {
    let mut result = p::GetCommandsResponse::default();
    if !tag.is_empty() {
        result.commands.push(p::BotCommand {
            name: "help".into(),
            description: "Private instructions".into(),
        });
    }
    result
}

async fn mixed(server: &mut Gateway) {
    let history = hint(Change::HistoryChanged(p::HistoryChanged {
        target: Some(parse_target_key("target:room:19").unwrap()),
    }));
    let entries = vec![
        history,
        changed(commands("zh-Hant-TW")),
        changed(commands("")),
        changed(commands("zh-Hant-TW")),
        launch(0),
        launch(SUBJECT),
        launch(SUBJECT),
        metadata(None),
        permissions(),
        metadata(Some("")),
        metadata(Some("es")),
        permissions(),
    ];
    server.page(b"cut", b"next", entries).await;
    ownership(server, vec![owned()]).await;
    for tag in ["", "es"] {
        server
            .request(rpc::GET_BOT_PROFILE, profile(tag))
            .await
            .send(payload(settings(tag)))
            .unwrap();
    }
    for tag in ["zh-Hant-TW", ""] {
        server
            .request(rpc::GET_COMMANDS, commands(tag))
            .await
            .send(payload(command_list(tag)))
            .unwrap();
    }
    for user in [0, SUBJECT] {
        server
            .request(rpc::GET_LAUNCH_TARGET, target(user))
            .await
            .send(payload(p::GetLaunchTargetResponse {
                launch_target: Some(destination(user)),
            }))
            .unwrap();
    }
    consent(server, false).await;
}

fn counts(sql: &Connection) -> (i64, i64) {
    sql.query_row(
        "SELECT count(*),coalesce(sum(recipient),0) FROM recipient_bots_v1",
        [],
        |r| Ok((r.get(0)?, r.get(1)?)),
    )
    .unwrap()
}

fn retained(sql: &Connection) -> i64 {
    sql.query_row(
        "SELECT count(*) FROM recipient_bot_keys_v1 WHERE length(sealed)=156",
        [],
        |r| r.get(0),
    )
    .unwrap()
}

// Recovery order depends on keyed fingerprints, never on plaintext selectors.
enum Recovery {
    Full,
    Missing,
    CommandsAndConsent,
}

async fn restored(server: &mut Gateway, recovery: Recovery) {
    ownership(server, vec![owned()]).await;
    let localized = !matches!(recovery, Recovery::CommandsAndConsent);
    let absent = matches!(recovery, Recovery::Missing);
    let mut expected = Vec::new();
    let tags = if localized {
        ["", "zh-Hant-TW"]
    } else {
        ["", "es"]
    };
    for tag in tags {
        expected.push((
            rpc::GET_COMMANDS,
            commands(tag).encode_to_vec(),
            if absent && !tag.is_empty() {
                missing()
            } else {
                payload(command_list(tag))
            },
        ));
    }
    expected.push((
        rpc::GET_BOT_PROFILE,
        profile("").encode_to_vec(),
        if absent {
            payload(p::GetBotProfileResponse::default())
        } else {
            payload(settings(""))
        },
    ));
    if localized {
        expected.push((
            rpc::GET_BOT_PROFILE,
            profile("es").encode_to_vec(),
            if absent {
                missing()
            } else {
                payload(settings("es"))
            },
        ));
        for id in [0, SUBJECT] {
            expected.push((
                rpc::GET_LAUNCH_TARGET,
                target(id).encode_to_vec(),
                if absent && id == SUBJECT {
                    missing()
                } else {
                    payload(p::GetLaunchTargetResponse {
                        launch_target: Some(destination(id)),
                    })
                },
            ));
        }
    }
    expected.push((
        rpc::CAN_MESSAGE_ME,
        p::CanMessageMeRequest { bot_id: BOT }.encode_to_vec(),
        payload(p::CanMessageMeResponse { can_send: true }),
    ));
    while !expected.is_empty() {
        let (request, answer) = server.next().await;
        let index = expected
            .iter()
            .position(|(method, wire, _)| request.method == *method && request.payload == *wire)
            .expect("unexpected or duplicate private read");
        answer.send(expected.swap_remove(index).2).unwrap();
    }
}

async fn verify(reader: &Client, pass: &Pass, read: Read, expected: Observation) {
    assert!(observe(reader, pass, read).await.unwrap() == Some(expected));
}

async fn unknown(reader: &Client, pass: &Pass, read: Read) {
    assert!(observe(reader, pass, read).await.unwrap().is_none());
}

async fn populated(reader: &Client, pass: &Pass, consent: bool) {
    for tag in ["zh-Hant-TW", ""] {
        verify(
            reader,
            pass,
            Read::Commands(commands(tag)),
            Observation::Commands(command_list(tag)),
        )
        .await;
    }
    for user in [0, SUBJECT] {
        verify(
            reader,
            pass,
            Read::Launch(target(user)),
            Observation::Launch(destination(user)),
        )
        .await;
    }
    for tag in ["", "es"] {
        verify(
            reader,
            pass,
            Read::Profile(profile(tag)),
            Observation::Profile(settings(tag).profile.unwrap()),
        )
        .await;
    }
    verify(
        reader,
        pass,
        Read::Aliases(BOT),
        Observation::Aliases(owned()),
    )
    .await;
    let mut requested = settings("");
    requested.profile = None;
    verify(
        reader,
        pass,
        Read::Requested(BOT),
        Observation::Requested(requested),
    )
    .await;
    verify(
        reader,
        pass,
        Read::Consent(BOT),
        Observation::Consent(consent),
    )
    .await;
    unknown(reader, pass, Read::Launch(target(17))).await;
    unknown(reader, pass, Read::Commands(commands("zh-Hant"))).await;
    unknown(reader, pass, Read::Profile(profile("fr"))).await;
}

#[tokio::test]
async fn mixed_checkpoint_rollback_reopen_and_reset() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("cache");
    let path = path.to_str().unwrap();
    for fail in [true, false] {
        let (client, reader, pass, mut server, sql) = start(path).await;
        if fail {
            fail_checkpoint(&sql);
        }
        let (step, ()) = tokio::join!(reader.update_step(&pass, true), mixed(&mut server));
        let pos = reader.position(&pass).await.unwrap();
        let db = reader.sqlite_storage().unwrap();
        if fail {
            assert!(matches!(step, Err(TinkleError::CursorStore(_))));
            assert_eq!(pos.checkpoint(), Some(b"cut".as_slice()));
            assert!(pos.targets(&db).unwrap().is_empty());
            assert_eq!(counts(&sql), (0, 0));
            assert_eq!(retained(&sql), 0);
            sql.execute_batch("DROP TRIGGER fail_cut").unwrap();
        } else {
            assert!(matches!(step, Ok(Step::Rescan)));
            assert_eq!(pos.targets(&db).unwrap(), ["target:room:19"]);
            populated(&reader, &pass, false).await;
        }
        server.close(client).await;
    }
    let (client, reader, pass, mut server, sql) = start(path).await;
    assert_eq!(counts(&sql), (9, 1));
    // Same enrollment, different Returning session. Only selectors survive.
    unknown(&reader, &pass, Read::Launch(target(SUBJECT))).await;
    unknown(&reader, &pass, Read::Consent(BOT)).await;
    let blocked = vec![p::Update::default(), launch(SUBJECT), metadata(Some(""))];
    let (step, ()) = tokio::join!(
        reader.update_step(&pass, false),
        server.page(b"next", b"blocked", blocked)
    );
    assert!(step.is_err());
    assert_eq!(counts(&sql), (7, 1));
    unknown(&reader, &pass, Read::Launch(target(0))).await;
    unknown(&reader, &pass, Read::Aliases(BOT)).await;
    server.reset(&reader, &pass).await;
    assert_eq!(counts(&sql), (0, 0));
    assert_eq!(retained(&sql), 9);
    server.close(client).await;
    drop((reader, sql));

    let (client, reader, pass, mut server, sql) = start(path).await;
    for fail in [true, false] {
        let pos = reader.position(&pass).await.unwrap();
        assert!(pos.pending() == Pending::Build);
        if fail {
            fail_checkpoint(&sql);
        }
        let (result, ()) = tokio::join!(
            reader.finish_recipient_scan(pos),
            restored(&mut server, Recovery::Full)
        );
        if fail {
            assert!(matches!(result, Err(TinkleError::CursorStore(_))));
            assert_eq!(counts(&sql), (0, 0));
            assert_eq!(retained(&sql), 9);
            sql.execute_batch("DROP TRIGGER fail_cut").unwrap();
        } else {
            result.unwrap();
        }
    }
    assert_eq!(counts(&sql), (9, 1));
    populated(&reader, &pass, true).await;
    assert_eq!(
        reader.position(&pass).await.unwrap().checkpoint(),
        Some(b"reset".as_slice())
    );
    server.close(client).await;
}

#[tokio::test]
async fn scoped_misses_settle_reset_without_fallback_or_false_consent() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("cache");
    let path = path.to_str().unwrap();
    let (client, reader, pass, mut server, sql) = start(path).await;
    let (step, ()) = tokio::join!(reader.update_step(&pass, true), mixed(&mut server));
    assert!(step.is_ok());
    server.reset(&reader, &pass).await;
    let pos = reader.position(&pass).await.unwrap();
    let (result, ()) = tokio::join!(
        reader.finish_recipient_scan(pos),
        restored(&mut server, Recovery::Missing)
    );
    result.unwrap();
    assert_eq!(retained(&sql), 9);
    assert_eq!(counts(&sql), (4, 1));
    for read in [
        Read::Commands(commands("zh-Hant-TW")),
        Read::Launch(target(SUBJECT)),
        Read::Profile(profile("es")),
        Read::Profile(profile("")),
        Read::Requested(BOT),
    ] {
        unknown(&reader, &pass, read).await;
    }
    verify(
        &reader,
        &pass,
        Read::Launch(target(0)),
        Observation::Launch(destination(0)),
    )
    .await;
    verify(
        &reader,
        &pass,
        Read::Consent(BOT),
        Observation::Consent(true),
    )
    .await;
    let (step, ()) = tokio::join!(reader.update_step(&pass, true), async {
        server
            .page(b"reset", b"next", vec![launch(0), permissions()])
            .await;
        ownership(&mut server, vec![owned()]).await;
        server
            .request(rpc::GET_LAUNCH_TARGET, target(0))
            .await
            .send(payload(p::GetLaunchTargetResponse::default()))
            .unwrap();
        server
            .request(rpc::GET_BOT_PROFILE, profile(""))
            .await
            .send(missing())
            .unwrap();
        server
            .request(rpc::CAN_MESSAGE_ME, p::CanMessageMeRequest { bot_id: BOT })
            .await
            .send(missing())
            .unwrap();
    });
    assert!(matches!(step, Ok(Step::Done)));
    unknown(&reader, &pass, Read::Launch(target(0))).await;
    unknown(&reader, &pass, Read::Consent(BOT)).await;
    server.reset(&reader, &pass).await;
    server.close(client).await;
    drop((reader, sql));

    let (client, reader, pass, mut server, _) = start(path).await;
    let pos = reader.position(&pass).await.unwrap();
    let (result, ()) = tokio::join!(
        reader.finish_recipient_scan(pos),
        restored(&mut server, Recovery::Full)
    );
    result.unwrap();
    populated(&reader, &pass, true).await;
    server.close(client).await;
}

#[tokio::test]
async fn writer_hides_committed_private_values_and_late_profile_loses_to_new_pass() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("cache");
    let (client, reader, pass, mut server, sql) = start(path.to_str().unwrap()).await;
    let (step, ()) = tokio::join!(reader.update_step(&pass, true), mixed(&mut server));
    assert!(step.is_ok());
    populated(&reader, &pass, false).await;
    let bots = client.bots();
    let grant = p::AllowMessagesFromRequest { bot_id: BOT };
    let (ack, ()) = tokio::join!(bots.allow_messages_from(grant), async {
        let held = server.request(rpc::ALLOW_MESSAGES_FROM, grant).await;
        for read in [
            Read::Launch(target(SUBJECT)),
            Read::Profile(profile("es")),
            Read::Requested(BOT),
            Read::Consent(BOT),
        ] {
            assert!(observe(&reader, &pass, read).await.is_err());
        }
        held.send(payload(p::AllowMessagesFromResponse {
            success: true,
            updates: vec![],
        }))
        .unwrap();
    });
    assert!(ack.unwrap().success);
    unknown(&reader, &pass, Read::Launch(target(SUBJECT))).await;
    unknown(&reader, &pass, Read::Profile(profile("es"))).await;
    unknown(&reader, &pass, Read::Requested(BOT)).await;
    unknown(&reader, &pass, Read::Consent(BOT)).await;
    server.reset(&reader, &pass).await;
    let mut replacement = pass.clone();
    replacement.id += 1;
    let pos = reader.position(&pass).await.unwrap();
    let (late, ()) = tokio::join!(reader.finish_recipient_scan(pos), async {
        ownership(&mut server, vec![owned()]).await;
        let (request, held) = server.next().await;
        assert_eq!(request.method, rpc::GET_BOT_PROFILE);
        replacement
            .begin(&reader.sqlite_storage().unwrap())
            .unwrap();
        held.send(payload(settings("es"))).unwrap();
    });
    assert!(late.is_err());
    assert_eq!(counts(&sql), (0, 0));
    assert_eq!(retained(&sql), 9);
    assert!(observe(&reader, &pass, Read::Launch(target(SUBJECT)))
        .await
        .is_err());
    let pos = reader.position(&replacement).await.unwrap();
    let (result, ()) = tokio::join!(
        reader.finish_recipient_scan(pos),
        restored(&mut server, Recovery::Full)
    );
    result.unwrap();
    populated(&reader, &replacement, true).await;
    reader
        .call_generation
        .as_ref()
        .unwrap()
        .profile_hint(&[permissions()]);
    unknown(&reader, &replacement, Read::Consent(BOT)).await;
    unknown(&reader, &replacement, Read::Requested(BOT)).await;
    server.close(client).await;
}

#[tokio::test]
async fn reset_rechecks_owner_and_never_expands_consent_to_management() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("cache");
    let path = path.to_str().unwrap();
    let (client, reader, pass, mut server, sql) = start(path).await;
    let (step, ()) = tokio::join!(reader.update_step(&pass, true), mixed(&mut server));
    assert!(step.is_ok());
    server.reset(&reader, &pass).await;
    let pos = reader.position(&pass).await.unwrap();
    let (result, ()) = tokio::join!(reader.finish_recipient_scan(pos), async {
        ownership(&mut server, vec![]).await;
        let held = server
            .request(rpc::CAN_MESSAGE_ME, p::CanMessageMeRequest { bot_id: BOT })
            .await;
        assert_eq!(retained(&sql), 1);
        write_consent(&client, &mut server).await;
        held.send(payload(p::CanMessageMeResponse { can_send: true }))
            .unwrap();
    });
    assert!(result.is_err());
    assert_eq!(counts(&sql), (0, 0));
    server.close(client).await;
    drop((reader, sql));

    let (client, reader, pass, mut server, sql) = start(path).await;
    let pos = reader.position(&pass).await.unwrap();
    let (result, ()) = tokio::join!(reader.finish_recipient_scan(pos), async {
        ownership(&mut server, vec![owned()]).await;
        consent(&mut server, false).await;
    });
    result.unwrap();
    assert_eq!(counts(&sql), (1, 1));
    assert_eq!(retained(&sql), 1);
    server.close(client).await;
}

#[tokio::test]
async fn substituted_recovery_ciphertext_cannot_select_an_override() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("cache");
    let (client, reader, pass, mut server, sql) = start(path.to_str().unwrap()).await;
    let (step, ()) = tokio::join!(reader.update_step(&pass, true), async {
        server
            .page(b"cut", b"next", vec![launch(0), launch(SUBJECT)])
            .await;
        ownership(&mut server, vec![owned()]).await;
        for id in [0, SUBJECT] {
            server
                .request(rpc::GET_LAUNCH_TARGET, target(id))
                .await
                .send(payload(p::GetLaunchTargetResponse {
                    launch_target: Some(destination(id)),
                }))
                .unwrap();
        }
    });
    assert!(step.is_ok());
    server.reset(&reader, &pass).await;
    assert_eq!(retained(&sql), 2);
    sql.execute_batch(
        "UPDATE recipient_bot_keys_v1 SET sealed=(SELECT sealed FROM recipient_bot_keys_v1
         ORDER BY rowid LIMIT 1) WHERE rowid=(SELECT max(rowid) FROM recipient_bot_keys_v1)",
    )
    .unwrap();
    let pos = reader.position(&pass).await.unwrap();
    assert!(reader.finish_recipient_scan(pos).await.is_err());
    assert!(reader.position(&pass).await.unwrap().pending() == Pending::Build);
    assert_eq!(counts(&sql), (0, 0));
    server.close(client).await;
}

#[tokio::test]
async fn successive_pages_retire_only_exact_selectors_until_logout() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("cache");
    let (client, reader, pass, mut server, sql) = start(path.to_str().unwrap()).await;
    let (store, _) = crate::enrollment::review_tests::fixture_store(&client, 4_102_444_800).await;
    client.bind_enrollment_store(store.clone()).await.unwrap();
    let (step, ()) = tokio::join!(reader.update_step(&pass, true), mixed(&mut server));
    assert!(step.is_ok());
    populated(&reader, &pass, false).await;
    let (step, ()) = tokio::join!(reader.update_step(&pass, false), async {
        let entries = vec![metadata(Some("es")), launch(SUBJECT), changed(commands(""))];
        server.page(b"next", b"absent", entries).await;
        ownership(&mut server, vec![owned()]).await;
        let held = server.request(rpc::GET_BOT_PROFILE, profile("es")).await;
        unknown(&reader, &pass, Read::Profile(profile("es"))).await;
        verify(
            &reader,
            &pass,
            Read::Consent(BOT),
            Observation::Consent(false),
        )
        .await;
        held.send(missing()).unwrap();
        server
            .request(rpc::GET_LAUNCH_TARGET, target(SUBJECT))
            .await
            .send(missing())
            .unwrap();
        server
            .request(rpc::GET_COMMANDS, commands(""))
            .await
            .send(missing())
            .unwrap();
    });
    assert!(step.is_ok());
    unknown(&reader, &pass, Read::Profile(profile("es"))).await;
    unknown(&reader, &pass, Read::Launch(target(SUBJECT))).await;
    unknown(&reader, &pass, Read::Commands(commands(""))).await;
    verify(
        &reader,
        &pass,
        Read::Commands(commands("zh-Hant-TW")),
        Observation::Commands(command_list("zh-Hant-TW")),
    )
    .await;
    verify(
        &reader,
        &pass,
        Read::Launch(target(0)),
        Observation::Launch(destination(0)),
    )
    .await;

    // Malformed readback cannot confirm the page or resurrect the exact target.
    let (step, ()) = tokio::join!(reader.update_step(&pass, false), async {
        server.page(b"absent", b"bad", vec![launch(0)]).await;
        ownership(&mut server, vec![owned()]).await;
        server
            .request(rpc::GET_LAUNCH_TARGET, target(0))
            .await
            .send(payload(p::GetLaunchTargetResponse {
                launch_target: Some(Default::default()),
            }))
            .unwrap();
    });
    assert!(step.is_err());
    assert_eq!(
        reader.position(&pass).await.unwrap().checkpoint(),
        Some(b"absent".as_slice())
    );
    unknown(&reader, &pass, Read::Launch(target(0))).await;
    verify(
        &reader,
        &pass,
        Read::Profile(profile("")),
        Observation::Profile(settings("").profile.unwrap()),
    )
    .await;
    verify(
        &reader,
        &pass,
        Read::Consent(BOT),
        Observation::Consent(false),
    )
    .await;
    assert_eq!(retained(&sql), 9);
    let (result, ()) = tokio::join!(client.logout(), async {
        let held = server
            .request(
                tinkle_sdk_schema::methods::accountservice::LOGOUT,
                p::LogoutRequest {},
            )
            .await;
        assert!(observe(&reader, &pass, Read::Consent(BOT)).await.is_err());
        held.send(payload(p::LogoutResponse { logged_out: true }))
            .unwrap();
    });
    assert!(result.unwrap());
    assert!(crate::SecureEnrollmentStore::load_active(store.as_ref())
        .await
        .unwrap()
        .is_none());
    assert!(observe(&reader, &pass, Read::Profile(profile("")))
        .await
        .is_err());
    assert_eq!(counts(&sql), (0, 0));
    assert_eq!(retained(&sql), 0);
    server.close(client).await;
}

#[tokio::test]
async fn failed_exact_withdrawal_hides_old_rows_even_after_an_unrelated_commit() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("cache");
    let (client, reader, pass, mut server, sql) = start(path.to_str().unwrap()).await;
    let (step, ()) = tokio::join!(reader.update_step(&pass, true), mixed(&mut server));
    assert!(step.is_ok());
    sql.execute_batch(
        "CREATE TRIGGER fail_bot_delete BEFORE DELETE ON recipient_bots_v1
         BEGIN SELECT RAISE(ABORT,'withdrawal'); END;",
    )
    .unwrap();
    let (step, ()) = tokio::join!(
        reader.update_step(&pass, false),
        server.page(b"next", b"blocked", vec![launch(SUBJECT)])
    );
    assert!(step.is_err());
    sql.execute_batch("DROP TRIGGER fail_bot_delete").unwrap();
    assert_eq!(counts(&sql), (9, 1));
    unknown(&reader, &pass, Read::Launch(target(SUBJECT))).await;
    let (step, ()) = tokio::join!(reader.update_step(&pass, false), async {
        server.page(b"next", b"other", vec![metadata(None)]).await;
        ownership(&mut server, vec![owned()]).await;
    });
    assert!(step.is_ok());
    verify(
        &reader,
        &pass,
        Read::Aliases(BOT),
        Observation::Aliases(owned()),
    )
    .await;
    unknown(&reader, &pass, Read::Launch(target(SUBJECT))).await;
    server.close(client).await;
}

#[tokio::test]
async fn loss_of_ownership_never_forwards_override_or_crosses_consent_roles() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("cache");
    let (client, reader, pass, mut server, sql) = start(path.to_str().unwrap()).await;
    let (step, ()) = tokio::join!(reader.update_step(&pass, true), mixed(&mut server));
    assert!(step.is_ok());
    let (step, ()) = tokio::join!(reader.update_step(&pass, false), async {
        let entries = vec![launch(SUBJECT), changed(commands("en")), metadata(None)];
        server.page(b"next", b"lost", entries).await;
        ownership(&mut server, vec![]).await;
    });
    assert!(step.is_ok());
    assert_eq!(counts(&sql), (1, 1));
    assert_eq!(retained(&sql), 1);
    unknown(&reader, &pass, Read::Profile(profile("es"))).await;
    unknown(&reader, &pass, Read::Launch(target(SUBJECT))).await;
    verify(
        &reader,
        &pass,
        Read::Consent(BOT),
        Observation::Consent(false),
    )
    .await;
    let (step, ()) = tokio::join!(reader.update_step(&pass, false), async {
        server.page(b"lost", b"dm", vec![permissions()]).await;
        ownership(&mut server, vec![]).await;
        consent(&mut server, true).await;
    });
    assert!(step.is_ok());
    verify(
        &reader,
        &pass,
        Read::Consent(BOT),
        Observation::Consent(true),
    )
    .await;
    reader
        .sqlite_storage()
        .unwrap()
        .clear_principal(USER)
        .unwrap();
    assert_eq!(counts(&sql), (0, 0));
    assert_eq!(retained(&sql), 0);
    server.close(client).await;
}

#[tokio::test]
async fn held_permission_reply_loses_to_repeat_withdrawal_and_denial_survives_restart() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("cache");
    let path = path.to_str().unwrap();
    let (client, reader, pass, mut server, sql) = start(path).await;
    let deployment = reader.recipient_deployment().await.unwrap();
    let (step, ()) = tokio::join!(reader.update_step(&pass, true), mixed(&mut server));
    assert!(step.is_ok());
    let (step, ()) = tokio::join!(reader.update_step(&pass, false), async {
        server.page(b"next", b"late", vec![permissions()]).await;
        ownership(&mut server, vec![owned()]).await;
        server
            .request(rpc::GET_BOT_PROFILE, profile(""))
            .await
            .send(payload(settings("")))
            .unwrap();
        let held = server
            .request(rpc::CAN_MESSAGE_ME, p::CanMessageMeRequest { bot_id: BOT })
            .await;
        assert_eq!(counts(&sql), (7, 0));
        let blocked = vec![permissions(), p::Update::default()];
        let (other, ()) = tokio::join!(
            reader.update_step(&pass, false),
            server.page(b"next", b"blocked", blocked)
        );
        assert!(other.is_err());
        held.send(payload(p::CanMessageMeResponse { can_send: true }))
            .unwrap();
    });
    assert!(step.is_err());
    assert_eq!(counts(&sql), (7, 0));
    let (step, ()) = tokio::join!(reader.update_step(&pass, false), async {
        let entries = vec![metadata(None), launch(SUBJECT)];
        server.page(b"next", b"denied", entries).await;
        ownership(&mut server, vec![owned()]).await;
        deny(
            server
                .request(rpc::GET_LAUNCH_TARGET, target(SUBJECT))
                .await,
        );
    });
    assert!(step.is_err());
    assert!(client.session_state.denied());
    assert!(observe(&reader, &pass, Read::Profile(profile("es")))
        .await
        .is_err());
    assert!(observe(&reader, &pass, Read::Launch(target(SUBJECT)))
        .await
        .is_err());
    server.close(client).await;
    drop((reader, sql));
    let db = Storage::open(path).unwrap();
    let pos = pass.position(&db, &deployment).unwrap();
    assert_eq!(pos.checkpoint(), Some(b"next".as_slice()));
    assert_eq!(counts(&Connection::open(path).unwrap()), (5, 0));
    drop(db);
    let (client, reader, pass, mut server, sql) = start(path).await;
    unknown(&reader, &pass, Read::Requested(BOT)).await;
    unknown(&reader, &pass, Read::Profile(profile("es"))).await;
    unknown(&reader, &pass, Read::Launch(target(SUBJECT))).await;
    server.reset(&reader, &pass).await;
    let pos = reader.position(&pass).await.unwrap();
    let (result, ()) = tokio::join!(reader.finish_recipient_scan(pos), async {
        ownership(&mut server, vec![owned()]).await;
        let (req, reply) = server.next().await;
        assert_eq!(req.method, rpc::GET_BOT_PROFILE);
        reply
            .send(Outcome::Error(syntra_core::proto::RpcError {
                code: crate::ErrorCode::Unavailable as i32,
                message: String::new(),
            }))
            .unwrap();
    });
    assert!(result.is_err());
    assert_eq!(counts(&sql), (0, 0));
    assert_eq!(retained(&sql), 9);
    let pos = reader.position(&pass).await.unwrap();
    assert!(pos.pending() == Pending::Build);
    let (result, ()) = tokio::join!(
        reader.finish_recipient_scan(pos),
        restored(&mut server, Recovery::Full)
    );
    result.unwrap();
    populated(&reader, &pass, true).await;
    server.close(client).await;
}

#[tokio::test]
async fn consent_write_retires_held_recipient_read_without_advancing_or_granting() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("cache");
    let (client, reader, pass, mut server, sql) = start(path.to_str().unwrap()).await;
    let (step, ()) = tokio::join!(reader.update_step(&pass, true), async {
        server.page(b"cut", b"next", vec![permissions()]).await;
        ownership(&mut server, vec![]).await;
        let held = server
            .request(rpc::CAN_MESSAGE_ME, p::CanMessageMeRequest { bot_id: BOT })
            .await;
        write_consent(&client, &mut server).await;
        held.send(payload(p::CanMessageMeResponse { can_send: true }))
            .unwrap();
    });
    assert!(step.is_err());
    assert_eq!(counts(&sql), (0, 0));
    assert_eq!(
        reader.position(&pass).await.unwrap().checkpoint(),
        Some(b"cut".as_slice())
    );
    let (step, ()) = tokio::join!(reader.update_step(&pass, true), async {
        server
            .page(b"cut", b"next", vec![permissions(), permissions()])
            .await;
        ownership(&mut server, vec![]).await;
        consent(&mut server, false).await;
    });
    assert!(step.is_ok());
    verify(
        &reader,
        &pass,
        Read::Consent(BOT),
        Observation::Consent(false),
    )
    .await;
    server.close(client).await;
}

#[tokio::test]
async fn superseded_owner_list_cannot_dispatch_a_private_override() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("cache");
    let (client, reader, pass, mut server, sql) = start(path.to_str().unwrap()).await;
    let (step, ()) = tokio::join!(reader.update_step(&pass, true), async {
        server.page(b"cut", b"next", vec![launch(SUBJECT)]).await;
        let held = server
            .request(rpc::LIST_OWNED_BOTS, p::ListOwnedBotsRequest {})
            .await;
        write_consent(&client, &mut server).await;
        held.send(payload(p::ListOwnedBotsResponse {
            bots: vec![owned()],
        }))
        .unwrap();
    });
    assert!(step.is_err());
    assert_eq!(counts(&sql), (0, 0));
    assert_eq!(
        reader.position(&pass).await.unwrap().checkpoint(),
        Some(b"cut".as_slice())
    );
    // The next request must be a new page, not a lookup for SUBJECT.
    let (step, ()) = tokio::join!(reader.update_step(&pass, true), async {
        server.page(b"cut", b"next", vec![launch(SUBJECT)]).await;
        ownership(&mut server, vec![]).await;
    });
    assert!(matches!(step, Ok(Step::Done)));
    assert_eq!(counts(&sql), (0, 0));
    server.close(client).await;
}

#[tokio::test]
async fn scoped_denial_and_missing_defaults_do_not_restore_consent_on_reopen() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("cache");
    let path = path.to_str().unwrap();
    let (client, reader, pass, mut server, sql) = start(path).await;
    let page = || vec![changed(commands("es")), permissions()];
    let (step, ()) = tokio::join!(reader.update_step(&pass, true), async {
        let mut entries = page();
        entries.insert(0, changed(commands("")));
        server.page(b"cut", b"prior", entries).await;
        ownership(&mut server, vec![owned()]).await;
        for tag in ["", "es"] {
            server
                .request(rpc::GET_COMMANDS, commands(tag))
                .await
                .send(payload(command_list(tag)))
                .unwrap();
        }
        server
            .request(rpc::GET_BOT_PROFILE, profile(""))
            .await
            .send(payload(settings("")))
            .unwrap();
        consent(&mut server, true).await;
    });
    assert!(matches!(step, Ok(Step::Done)));
    assert_eq!(counts(&sql), (4, 1));
    let (step, ()) = tokio::join!(reader.update_step(&pass, true), async {
        server.page(b"prior", b"next", page()).await;
        ownership(&mut server, vec![owned()]).await;
        let held = server.request(rpc::GET_COMMANDS, commands("es")).await;
        assert_eq!(counts(&sql), (1, 0));
        deny(held);
    });
    assert!(step.is_err());
    server.close(client).await;
    drop((reader, sql));

    let (client, reader, pass, mut server, sql) = start(path).await;
    assert_eq!(counts(&sql), (1, 0));
    unknown(&reader, &pass, Read::Commands(commands(""))).await;
    unknown(&reader, &pass, Read::Consent(BOT)).await;
    let mut reply = settings("");
    reply.requested_broadcast_scopes = None;
    let (step, ()) = tokio::join!(reader.update_step(&pass, true), async {
        server.page(b"prior", b"next", page()).await;
        ownership(&mut server, vec![owned()]).await;
        server
            .request(rpc::GET_COMMANDS, commands("es"))
            .await
            .send(payload(command_list("")))
            .unwrap();
        server
            .request(rpc::GET_BOT_PROFILE, profile(""))
            .await
            .send(payload(reply.clone()))
            .unwrap();
        consent(&mut server, false).await;
    });
    assert!(matches!(step, Ok(Step::Done)));
    assert_eq!(counts(&sql), (4, 1));
    reply.profile = None;
    verify(
        &reader,
        &pass,
        Read::Requested(BOT),
        Observation::Requested(reply),
    )
    .await;
    verify(
        &reader,
        &pass,
        Read::Commands(commands("es")),
        Observation::Commands(command_list("")),
    )
    .await;
    verify(
        &reader,
        &pass,
        Read::Consent(BOT),
        Observation::Consent(false),
    )
    .await;
    server.reset(&reader, &pass).await;
    assert_eq!(counts(&sql), (0, 0));
    let (step, ()) = tokio::join!(reader.update_step(&pass, true), async {
        restored(&mut server, Recovery::CommandsAndConsent).await;
        server.page(b"reset", b"later", vec![launch(SUBJECT)]).await;
        ownership(&mut server, vec![owned()]).await;
        server
            .request(rpc::GET_LAUNCH_TARGET, target(SUBJECT))
            .await
            .send(payload(p::GetLaunchTargetResponse {
                launch_target: Some(destination(SUBJECT)),
            }))
            .unwrap();
    });
    assert!(matches!(step, Ok(Step::Done)));
    assert_eq!(counts(&sql), (5, 1));
    verify(
        &reader,
        &pass,
        Read::Consent(BOT),
        Observation::Consent(true),
    )
    .await;
    verify(
        &reader,
        &pass,
        Read::Launch(target(SUBJECT)),
        Observation::Launch(destination(SUBJECT)),
    )
    .await;
    server.close(client).await;
}

#[tokio::test]
async fn command_scopes_remain_distinct_and_replaced_pass_rejects_held_read() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("cache");
    let (client, reader, pass, mut server, sql) = start(path.to_str().unwrap()).await;
    let requests = [
        Scope::Fallback(Default::default()),
        Scope::DirectChats(Default::default()),
        Scope::GroupChats(Default::default()),
        Scope::ChatAdministrators(Default::default()),
        Scope::Chat(p::BotCommandScopeChat { chat_id: 19 }),
        commands("es").scope.unwrap().scope.unwrap(),
    ]
    .map(|scope| p::GetCommandsRequest {
        scope: Some(p::BotCommandScope { scope: Some(scope) }),
        ..commands("es")
    });
    let (step, ()) = tokio::join!(reader.update_step(&pass, true), async {
        let entries = requests.iter().cloned().map(changed).collect();
        server.page(b"cut", b"next", entries).await;
        ownership(&mut server, vec![owned()]).await;
        for req in requests {
            server
                .request(rpc::GET_COMMANDS, req)
                .await
                .send(payload(command_list("es")))
                .unwrap();
        }
    });
    assert!(matches!(step, Ok(Step::Done)));
    assert_eq!(counts(&sql), (6, 0));
    let mut replacement = pass.clone();
    replacement.id += 1;
    let (step, ()) = tokio::join!(reader.update_step(&pass, true), async {
        server
            .page(
                b"next",
                b"late",
                vec![changed(commands("es")), launch(SUBJECT)],
            )
            .await;
        ownership(&mut server, vec![owned()]).await;
        let held = server.request(rpc::GET_COMMANDS, commands("es")).await;
        replacement
            .begin(&reader.sqlite_storage().unwrap())
            .unwrap();
        held.send(payload(command_list(""))).unwrap();
    });
    assert!(step.is_err());
    let pos = reader.position(&replacement).await.unwrap();
    assert_eq!(pos.checkpoint(), Some(b"next".as_slice()));
    assert_eq!(counts(&sql), (5, 0));
    server.close(client).await;
}

#[tokio::test]
async fn malformed_and_oversized_inputs_never_confirm() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("cache");
    let (client, reader, pass, mut server, sql) = start(path.to_str().unwrap()).await;
    let mut missing = commands("");
    missing.scope = None;
    let mut invalid_chat = commands("");
    invalid_chat.scope.as_mut().unwrap().scope = Some(Scope::Chat(Default::default()));
    for bad in [
        changed(missing),
        changed(invalid_chat),
        changed(commands("en--US")),
        launch(-1),
        metadata(Some("fr_CA")),
        hint(Change::BotPermissionsChanged(Default::default())),
        hint(Change::BotPermissionsChanged(p::BotPermissionsChanged {
            bot_id: 42,
        })),
    ] {
        let (step, ()) = tokio::join!(
            reader.update_step(&pass, true),
            server.page(b"cut", b"bad", vec![launch(0), bad])
        );
        assert!(step.is_err());
    }
    let (step, ()) = tokio::join!(reader.update_step(&pass, true), async {
        server.page(b"cut", b"bad", vec![launch(SUBJECT)]).await;
        ownership(&mut server, vec![owned(), owned()]).await;
    });
    assert!(step.is_err());
    let (step, ()) = tokio::join!(reader.update_step(&pass, true), async {
        server.page(b"cut", b"bad", vec![launch(SUBJECT)]).await;
        ownership(&mut server, vec![owned()]).await;
        let mut bad = destination(SUBJECT);
        let Some(Target::MiniApp(app)) = &mut bad.target else {
            panic!()
        };
        app.url = "http://example.org".into();
        server
            .request(rpc::GET_LAUNCH_TARGET, target(SUBJECT))
            .await
            .send(payload(p::GetLaunchTargetResponse {
                launch_target: Some(bad),
            }))
            .unwrap();
    });
    assert!(step.is_err());
    let (step, ()) = tokio::join!(reader.update_step(&pass, true), async {
        server.page(b"cut", b"bad", vec![permissions()]).await;
        ownership(&mut server, vec![owned()]).await;
        let mut reply = settings("");
        reply.profile.as_mut().unwrap().display_name = "x".repeat(65);
        server
            .request(rpc::GET_BOT_PROFILE, profile(""))
            .await
            .send(payload(reply))
            .unwrap();
    });
    assert!(step.is_err());
    let (step, ()) = tokio::join!(reader.update_step(&pass, true), async {
        server
            .page(b"cut", b"bad", vec![changed(commands(""))])
            .await;
        ownership(&mut server, vec![owned()]).await;
        let commands_list = (0..101)
            .map(|n| p::BotCommand {
                name: format!("cmd{n}"),
                description: "description".into(),
            })
            .collect();
        server
            .request(rpc::GET_COMMANDS, commands(""))
            .await
            .send(payload(p::GetCommandsResponse {
                commands: commands_list,
            }))
            .unwrap();
    });
    assert!(step.is_err());
    assert_eq!(counts(&sql), (0, 0));
    let pos = reader.position(&pass).await.unwrap();
    assert_eq!(pos.checkpoint(), Some(b"cut".as_slice()));
    server.close(client).await;
}
