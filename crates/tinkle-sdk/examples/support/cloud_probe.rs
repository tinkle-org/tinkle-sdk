//! Checks encrypted reads against the fixture's request log.
#[path = "../../tests/support/retirement_store.rs"]
#[allow(dead_code)]
mod retirement_store;
use super::{serve_control, tests::control};
use serde_json::json;
use std::{sync::Arc, time::Duration};
use tinkle_sdk::{Client, ClientConfig, ClientInfo, ServerTrust, SignInDetails, TrustSource};
use tinkle_sdk_schema::proto::SendCodeRequest;
use tokio::{
    net::TcpListener,
    time::{sleep, timeout},
};

pub(super) const HELP_READS: [&str; 6] = {
    use tinkle_sdk_schema::methods::helpservice as h;
    [
        h::GET_UPDATE_INFO,
        h::GET_SUPPORT,
        h::GET_INVITE_TEXT,
        h::GET_TERMS_OF_SERVICE_UPDATE,
        h::GET_COUNTRY_LIST,
        h::GET_TIMEZONE_LIST,
    ]
};

#[tokio::test]
async fn reconnect_resumes_journals_and_withdraws_only_the_room_message() -> anyhow::Result<()> {
    let tcp = TcpListener::bind("127.0.0.1:0").await?;
    let addr = tcp.local_addr()?;
    let server = tokio::spawn(serve_control(tcp));
    let f = control(
        addr,
        json!({"op":"create", "mobile_acceptance":true, "cloud_bootstrap":true}),
    )
    .await;
    let ctl = |op| control(addr, json!({"op":op,"id":f["id"]}));
    let dir = tempfile::tempdir()?;
    let path = dir.path().join("cache.sqlite");
    let client = sqlite_client(&f, &path)?;
    let result = timeout(Duration::from_secs(30), async {
        enroll(&client, dir.path()).await?;
        client.start_foreground_sync().await?;
        wait_for_snapshot(&client, 1).await?;
        check_cloud_rows(&client.sqlite_storage().unwrap(), 1)?;
        anyhow::ensure!(ctl("cloud_disconnect").await["offline"] == true);
        let port = serde_json::from_value::<u16>(f["port"].clone())?;
        let dial = tokio::net::TcpStream::connect(("127.0.0.1", port)).await;
        anyhow::ensure!(
            matches!(dial,Err(e) if e.kind()==std::io::ErrorKind::ConnectionRefused),
            "offline gateway still accepted TCP"
        );
        loop {
            let reply = ctl("cloud_advance").await;
            if reply["rev"] == 2 {
                break;
            }
            anyhow::ensure!(reply["draining"] == true);
            sleep(Duration::from_millis(50)).await;
        }
        wait_for_snapshot(&client, 2).await
    })
    .await;
    client.close().await;
    let trace = ctl("requests").await;
    anyhow::ensure!(ctl("close").await["closed"] == true);
    server.abort();
    let _ = server.await;
    result??;
    check_cloud_rows(
        &tinkle_sdk_storage::Storage::open(path.to_str().unwrap())?,
        2,
    )?;
    assert_ne!(trace["cloud_overflow"], true);
    let events = trace["cloud"].as_array().unwrap();
    for rev in [1, 2] {
        let reads = |name: &str| {
            events
                .iter()
                .filter(|e| e["rev"] == rev && e["name"] == name)
                .inspect(|e| assert!(e["returning"] == true && e["ok"] == true))
                .collect::<Vec<_>>()
        };
        let pages: Vec<_> = reads("GetDialogs")
            .iter()
            .map(|e| e["page"].as_i64())
            .collect();
        assert_eq!(pages, [Some(1), Some(2)]);
        for method in HELP_READS {
            assert_eq!(
                reads(method.rsplit('/').next().unwrap()).len(),
                1,
                "{method}"
            );
        }
        let config = reads("GetAppConfig");
        assert_eq!(
            config[0]["hash"],
            if rev == 1 { json!(null) } else { json!(901) }
        );
        for (name, cursor) in [("Cloud peer", 8), ("Cloud room", 27)] {
            let journal = reads("ListMessageChanges");
            let first = journal.iter().find(|e| e["target"] == name).unwrap();
            assert_eq!(first["after"], if rev == 1 { 0 } else { cursor });
            assert!(reads("GetHistory")
                .iter()
                .any(|e| e["target"] == name && e["offset"].is_null()));
        }
    }
    Ok(())
}

async fn wait_for_snapshot(client: &Client, rev: u32) -> anyhow::Result<()> {
    loop {
        if client.cloud_sync_status().await == tinkle_sdk::CloudSyncStatus::CaughtUp
            && local(async || client.cloud_config(42).await)
                .await?
                .is_some_and(|config| {
                    config.fresh
                        && config.enabled_features == rev - 1
                        && config.settings == 1
                        && config.data_centers == 1
                })
        {
            let help = local(async || client.local_help(42, "en").await).await?;
            if help.update.is_some()
                && help.support.is_some()
                && help.invitation.is_some()
                && help.terms.is_some()
                && help.countries.is_some()
                && help.timezones.is_some()
            {
                return Ok(());
            }
        }
        sleep(Duration::from_millis(25)).await;
    }
}

fn check_cloud_rows(db: &tinkle_sdk_storage::Storage, rev: i64) -> anyhow::Result<()> {
    use prost::Message;
    use tinkle_sdk_schema::proto::Dialog;
    let owner = "user:42";
    let rows = db.list_dialogs(owner, 10)?;
    assert_eq!(rows.len(), 2);
    for (row, kind, id, cursor, title) in [
        (&rows[0], "user", 71, 8, "Cloud peer"),
        (&rows[1], "room", 81, 27, "Cloud room"),
    ] {
        let peer = kind == "user";
        let key = format!("target:{kind}:{id}");
        assert_eq!(
            (row.peer_kind.as_str(), row.peer_id, row.pinned),
            (kind, id, peer)
        );
        assert_eq!(row.top_message, 101 + rev);
        assert_eq!(row.unread_count, i32::from(rev == 1));
        let dialog = Dialog::decode(row.proto.as_slice())?;
        assert_eq!(dialog.read_inbox_max_id, if rev == 1 { 0 } else { 103 });
        assert_eq!(dialog.read_outbox_max_id, peer.then_some(101));
        assert_eq!(dialog.draft_revision, Some(rev));
        assert_eq!(
            dialog.draft.map(|d| d.message),
            (peer || rev == 1).then(|| format!("{title} draft {rev}"))
        );
        assert_eq!(db.load_journal(owner, &key)?, Some(cursor + 5 * (rev - 1)));
        let first = if peer || rev == 1 { 101 } else { 102 };
        assert_eq!(
            db.cached_message_ids(owner, &key)?,
            (first..=101 + rev).collect::<Vec<_>>()
        );
        for message in db.get_messages(owner, &key, 10, None)? {
            assert_eq!(
                message.body,
                format!("{title} message {}", message.message_id)
            );
        }
    }
    Ok(())
}

pub(super) fn sqlite_client(
    f: &serde_json::Value,
    path: &std::path::Path,
) -> anyhow::Result<Client> {
    sqlite_client_with_rpc_limit(f, path, None)
}

pub(super) fn sqlite_client_with_rpc_limit(
    f: &serde_json::Value,
    path: &std::path::Path,
    limit: Option<Duration>,
) -> anyhow::Result<Client> {
    let mut cfg = ClientConfig::new(
        "127.0.0.1",
        ClientInfo::new(
            "fixture".into(),
            "host".into(),
            "1".into(),
            "1".into(),
            "1".into(),
            Default::default(),
        )?,
    );
    cfg.primary_port = serde_json::from_value(f["port"].clone())?;
    cfg.fallback_port = None;
    if let Some(limit) = limit {
        cfg.connection.max_rpc_timeout = limit;
    }
    Ok(Client::new_sqlite(
        cfg,
        TrustSource::Bootstrap(ServerTrust {
            server_public_key: serde_json::from_value(f["pin"].clone())?,
            server_key_id: 7,
            scope: "tinkle-mobile-fixture".into(),
        }),
        Arc::new(tinkle_sdk_storage::Storage::open(path.to_str().unwrap())?),
    ))
}

async fn enroll(client: &Client, dir: &std::path::Path) -> anyhow::Result<()> {
    enroll_as(client, dir, "+12025550147").await
}

pub(super) async fn enroll_as(
    client: &Client,
    dir: &std::path::Path,
    phone: &str,
) -> anyhow::Result<()> {
    client.connect().await?;
    let phone = String::from(phone);
    let code = client
        .auth()
        .send_code(SendCodeRequest {
            phone_number: phone.clone(),
            lang_code: "en".into(),
        })
        .await?;
    let operation = client
        .prepare_enrollment(Arc::new(retirement_store::DiskStore::new(
            dir.join("record"),
        )))
        .await?;
    let details = SignInDetails::new(phone, "123456".into(), code.verification_id)?;
    let candidate = client.auth().sign_in(details, &operation).await?;
    client
        .auth()
        .activate_enrollment(&candidate.enrollment)
        .await?;
    Ok(())
}

// Synchronization can commit again between a wake and the local snapshot. Retry only
// local reads in this single-enrollment fixture, under the probe's outer timeout.
async fn local<T>(read: impl AsyncFn() -> Result<T, tinkle_sdk::TinkleError>) -> anyhow::Result<T> {
    use tinkle_sdk::TinkleError;
    loop {
        match read().await {
            Err(TinkleError::SecureStore) => (),
            Err(TinkleError::Sync(reason)) if reason == "read scope changed" => (),
            result => return Ok(result?),
        }
        sleep(Duration::from_millis(10)).await;
    }
}

#[tokio::test]
async fn encrypted_history_page_returns_message_kinds() -> anyhow::Result<()> {
    use tinkle_sdk::chats::ChatMessageKind as Kind;
    let tcp = TcpListener::bind("127.0.0.1:0").await?;
    let addr = tcp.local_addr()?;
    let server = tokio::spawn(serve_control(tcp));
    let f = control(
        addr,
        json!({"op":"create","mobile_acceptance":true,"messages_display":true}),
    )
    .await;
    let dir = tempfile::tempdir()?;
    let client = sqlite_client(&f, &dir.path().join("cache.sqlite"))?;
    let result = timeout(Duration::from_secs(25), async {
        enroll(&client, dir.path()).await?;
        let revisions = local(async || client.subscribe_chat_revisions(42).await).await?;
        let chat = local(async || client.chat(tinkle_sdk::ChatId::User(71))).await?;
        client.start_foreground_sync().await?;
        let snapshot = loop {
            local(async || revisions.next().await)
                .await?
                .ok_or_else(|| anyhow::anyhow!("chat subscription closed"))?;
            let page = local(async || chat.local_messages(30).await).await?;
            if page.messages.len() >= 8 {
                break page;
            }
        };
        let bodies: Vec<_> = snapshot
            .messages
            .iter()
            .map(|m| (m.message_id, m.kind, m.text.as_str()))
            .collect();
        anyhow::ensure!(
            bodies
                == [
                    (94, Kind::Poll, "Which trail should we take?"),
                    (95, Kind::Document, ""),
                    (96, Kind::Audio, ""),
                    (97, Kind::Voice, ""),
                    (98, Kind::Contact, ""),
                    (99, Kind::Location, ""),
                    (100, Kind::Call, ""),
                    (101, Kind::Unknown, ""),
                ],
            "unexpected bodies in the cached history page"
        );
        let trace = control(addr, json!({"op":"requests","id":f["id"]})).await;
        anyhow::ensure!(
            trace["admissions"]
                .as_array()
                .unwrap()
                .contains(&json!("returning"))
                && trace["display_attempts"]
                    [tinkle_sdk_schema::methods::messagesservice::GET_HISTORY]
                    == true
        );
        anyhow::Ok(())
    })
    .await;
    client.close().await;
    let closed = control(addr, json!({"op":"close","id":f["id"]})).await;
    server.abort();
    let _ = server.await;
    anyhow::ensure!(closed["closed"] == true);
    result?
}

#[tokio::test]
async fn visible_list_notification() -> anyhow::Result<()> {
    list_probe(false).await
}

#[tokio::test]
async fn visible_list_pin_response_only() -> anyhow::Result<()> {
    list_probe(true).await
}

async fn list_probe(pin: bool) -> anyhow::Result<()> {
    use tinkle_sdk_schema::proto::{target, SetDialogPinRequest, Target};
    let tcp = TcpListener::bind("127.0.0.1:0").await?;
    let addr = tcp.local_addr()?;
    let server = tokio::spawn(serve_control(tcp));
    let f = control(
        addr,
        json!({"op":"create","mobile_acceptance":true,"visible_list":true}),
    )
    .await;
    let ctl = |op| control(addr, json!({"op":op,"id":f["id"]}));
    let dir = tempfile::tempdir()?;
    let client = sqlite_client(&f, &dir.path().join("cache.sqlite"))?;
    let result = timeout(Duration::from_secs(25), async {
        enroll(&client, dir.path()).await?;
        client.start_foreground_sync().await?;
        while client.cloud_sync_status().await != tinkle_sdk::CloudSyncStatus::CaughtUp {
            sleep(Duration::from_millis(35)).await;
        }
        let revisions = local(async || client.subscribe_chat_revisions(42).await).await?;
        for after in [false, true] {
            let sent = after && !pin;
            loop {
                local(async || revisions.next().await)
                    .await?
                    .ok_or_else(|| anyhow::anyhow!("chat subscription terminated"))?;
                // Exercise the pin after foreground discovery, even on a fast host.
                if pin
                    && !after
                    && local(async || client.local_recent_reactions().await)
                        .await?
                        .choices
                        .is_none()
                {
                    continue;
                }
                let page = local(async || client.local_chats(20).await).await?;
                let order: Vec<_> = page.chats.iter().map(|d| d.target_key.as_str()).collect();
                let expected = if after {
                    ["target:user:71", "target:room:71"]
                } else {
                    ["target:room:71", "target:user:71"]
                };
                if order == expected
                    && page.chats.iter().all(|d| {
                        let dm = d.kind == tinkle_sdk::chats::ChatKind::User;
                        d.peer_id == 71
                            && d.pinned == (dm && pin && after)
                            && d.unread_count == (if dm { 4 + i32::from(sent) } else { 2 })
                            && d.read_inbox_max_id == 0
                            && d.preview.as_ref().is_some_and(|m| {
                                m.target_key == d.target_key
                                    && m.message_id == d.top_message
                                    && m.text
                                        == if !dm {
                                            "Group preview 102"
                                        } else if sent {
                                            "Reference list"
                                        } else {
                                            "Direct preview 101"
                                        }
                            })
                    })
                {
                    break;
                }
            }
            if !after {
                if pin {
                    client
                        .messages()
                        .set_dialog_pin(SetDialogPinRequest {
                            target: Some(Target {
                                kind: Some(target::Kind::UserId(71)),
                            }),
                            pinned: true,
                        })
                        .await?;
                } else {
                    anyhow::ensure!(
                        control(
                            addr,
                            json!({"op":"reference_send","id":f["id"],"text":"Reference list"})
                        )
                        .await["sent"]
                            == 102
                    );
                }
            }
        }
        anyhow::Ok(())
    })
    .await;
    client.close().await;
    let trace = ctl("requests").await;
    anyhow::ensure!(ctl("close").await["closed"] == true);
    server.abort();
    let _ = server.await;
    anyhow::ensure!(
        result.is_ok(),
        "list subscription timed out; fixture events: {}",
        trace["list"]
    );
    if let Err(error) = result? {
        anyhow::bail!(
            "list subscription failed: {error}; fixture events: {}",
            trace["list"]
        );
    }
    let events = trace["list"].as_array().unwrap();
    // Separate the modeled foreground readers from the one explicit intent.
    // A new RPC must not disappear from the assertion merely because it starts with Get.
    let attempts: Vec<_> = events
        .iter()
        .filter_map(|e| e["rpc"].as_str())
        .filter(|m| {
            !matches!(
                *m,
                "GetSessions"
                    | "GetUserComplete"
                    | "GetUsers"
                    | "GetContacts"
                    | "GetBlocked"
                    | "GetSaved"
                    | "GetPrivacy"
                    | "GetNotificationSettings"
                    | "GetContentSettings"
                    | "GetProfilePhotos"
                    | "GetConfig"
                    | "GetAppConfig"
                    | "GetUpdateInfo"
                    | "GetSupport"
                    | "GetInviteText"
                    | "GetTermsOfServiceUpdate"
                    | "GetCountryList"
                    | "GetTimezoneList"
                    | "GetMyEntitlements"
                    | "ListPayments"
                    | "GetMyBoosts"
                    | "GetBoostConfiguration"
                    | "GetBoostStatus"
                    | "ListOwnedBots"
                    | "ListActiveCalls"
                    | "ListCallHistory"
                    | "ListGroupCalls"
                    | "ListGroupCallInvitations"
                    | "ListDailyFeed"
                    | "ListDailyArchive"
                    | "ListPosts"
                    | "ListPostFeed"
                    | "GetInstalledPacks"
                    | "GetOwnedPacks"
                    | "GetArchivedPacks"
                    | "GetRecentStickers"
                    | "GetFavoriteStickers"
                    | "GetRecentReactions"
                    | "BatchGetMessageReactions"
                    | "GetDialogs"
                    | "GetChatDetails"
                    | "GetRoomMembers"
                    | "GetRoomOnlineCount"
                    | "ListMessageChanges"
                    | "GetHistory"
                    | "GetMessages"
            )
        })
        .collect();
    anyhow::ensure!(
        attempts == [if pin { "SetDialogPin" } else { "SendMessage" }]
            && trace["list_overflow"] != true,
        "unexpected explicit attempts or trace overflow: {attempts:?}"
    );
    let first = events
        .iter()
        .position(|e| e["catalog"] == "initial")
        .unwrap();
    let rest = &events[first + 1..];
    let notifications: Vec<_> = rest.iter().filter(|e| e["notify"].is_string()).collect();
    if pin {
        anyhow::ensure!(notifications.is_empty());
    } else {
        anyhow::ensure!(
            notifications.len() == 1
                && notifications[0]["notify"] == "MessageAdded"
                && notifications[0]["socket"] == events[first]["socket"]
        );
    }
    anyhow::ensure!(!rest
        .iter()
        .any(|e| e["admit"].is_number() && e["sender"] == false));
    anyhow::ensure!(rest
        .iter()
        .any(|e| e["catalog"] == if pin { "pinned" } else { "sent" }
            && e["socket"] == events[first]["socket"]));
    Ok(())
}
