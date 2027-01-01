//! Real encrypted SDK consumers; no ACTIVE seed or direct cache writes.
#[path = "../../tests/support/retirement_store.rs"]
#[allow(dead_code)]
mod retirement_store;
use super::{
    account_workflows::{LAST_PEER, PEER_COUNT},
    cloud_probe::{enroll_as, sqlite_client, HELP_READS},
    serve_control,
    tests::control,
};
use prost::Message;
use serde_json::{json, Value};
use std::{io::Write, net::SocketAddr, sync::Arc, time::Duration};
use tinkle_sdk::{Client, LocalUser, TinkleError};
use tinkle_sdk_schema::{methods::usersservice as u, proto::*};
use tokio::{
    net::TcpListener,
    time::{sleep, timeout},
};

struct Fixture {
    address: SocketAddr,
    value: Value,
    task: tokio::task::JoinHandle<anyhow::Result<()>>,
    dir: tempfile::TempDir,
}
impl Fixture {
    async fn new() -> anyhow::Result<Self> {
        let listener = TcpListener::bind("127.0.0.1:0").await?;
        let address = listener.local_addr()?;
        let task = tokio::spawn(serve_control(listener));
        let value = control(
            address,
            json!({"op":"create","mobile_acceptance":true,"account_workflows":true}),
        )
        .await;
        Ok(Self {
            address,
            value,
            task,
            dir: tempfile::tempdir()?,
        })
    }
    async fn ctl(&self, mut value: Value) -> Value {
        value["id"] = self.value["id"].clone();
        control(self.address, value).await
    }
    async fn trace(&self) -> Value {
        self.ctl(json!({"op":"requests"})).await["account_workflows"].clone()
    }
    fn client(&self) -> anyhow::Result<Client> {
        sqlite_client(&self.value, &self.dir.path().join("cache.sqlite"))
    }
    async fn enrolled(&self) -> anyhow::Result<Client> {
        let c = self.client()?;
        enroll_as(&c, self.dir.path(), "+12025550147").await?;
        review_ready(&c).await?;
        Ok(c)
    }
    async fn synced(&self) -> anyhow::Result<Client> {
        let c = self.enrolled().await?;
        c.start_foreground_sync().await?;
        let ready = timeout(Duration::from_secs(60), async {
            let db = rusqlite::Connection::open(self.dir.path().join("cache.sqlite")).unwrap();
            loop {
                if initial_progress(&db).unwrap() == (PEER_COUNT, 12, 1, 2) {
                    break;
                }
                sleep(Duration::from_millis(20)).await;
            }
        })
        .await;
        if ready.is_err() {
            let db = rusqlite::Connection::open(self.dir.path().join("cache.sqlite"))?;
            let counts = initial_progress(&db)?;
            let trace = self.trace().await;
            let attempts = trace["attempts"].as_array().unwrap();
            let mut outcomes = std::collections::BTreeMap::new();
            for event in attempts {
                let key = (event["method"].as_str(), event["status"].as_str());
                *outcomes.entry(key).or_insert(0) += 1;
            }
            eprintln!("fixture method outcomes: {outcomes:?}");
            let saved = attempts
                .iter()
                .filter(|e| e["method"] == tinkle_sdk_schema::methods::contactsservice::GET_SAVED)
                .count();
            let profiles = attempts
                .iter()
                .filter(|e| e["method"] == u::GET_USER_COMPLETE)
                .count();
            anyhow::bail!("initial account sync incomplete: committed (basic users, preferences, owner, first extensions)={counts:?}; saved attempts={saved}, profile attempts={profiles}");
        }
        Ok(c)
    }
    async fn held(&self, method: &str, subject: Option<&str>) -> anyhow::Result<()> {
        timeout(Duration::from_secs(5), async {
            loop {
                if self.trace().await["attempts"]
                    .as_array()
                    .unwrap()
                    .iter()
                    .any(|e| {
                        e["method"] == method
                            && e["status"] == "held"
                            && subject.is_none_or(|s| e["subject"] == s)
                    })
                {
                    break;
                }
                sleep(Duration::from_millis(10)).await;
            }
        })
        .await?;
        Ok(())
    }
    async fn close(&self) {
        assert_eq!(self.ctl(json!({"op":"close"})).await["closed"], true);
    }
}
fn initial_progress(db: &rusqlite::Connection) -> rusqlite::Result<(i64, i64, i64, i64)> {
    db.query_row("SELECT (SELECT count(*) FROM directory_v1 WHERE user_id>0 AND basic IS NOT NULL), (SELECT count(*) FROM account_preferences_v1 WHERE payload IS NOT NULL), (SELECT count(*) FROM self_profile_v1 WHERE phone IS NOT NULL), (SELECT count(*) FROM directory_v1 WHERE user_id IN (1001,1002) AND extended IS NOT NULL)",[],|r|Ok((r.get(0)?,r.get(1)?,r.get(2)?,r.get(3)?)))
}

#[tokio::test]
async fn channel_visibility_can_be_retried_after_control_without_a_host() -> anyhow::Result<()> {
    let f = Fixture::new().await?;
    assert_eq!(
        f.ctl(json!({"op":"account_workflows_boost_room"})).await["ok"],
        true
    );
    let display = |step| f.ctl(json!({"op":"account_workflows_display", "step":step}));
    assert_eq!(display("populate").await["ok"], true);
    assert!(display("channel").await["error"].is_string());

    let c = f.enrolled().await?;
    assert_eq!(display("channel").await["ok"], true);
    assert!(display("channel").await["error"].is_string());
    assert_eq!(display("remove-channel").await["ok"], true);
    c.close().await;
    f.close().await;
    Ok(())
}

async fn complete_directory(f: &Fixture) -> anyhow::Result<()> {
    let db = rusqlite::Connection::open(f.dir.path().join("cache.sqlite"))?;
    timeout(Duration::from_secs(90), async {
        loop {
            let count: i64 = db
                .query_row(
                    "SELECT count(*) FROM directory_v1 WHERE user_id>0 AND extended IS NOT NULL",
                    [],
                    |r| r.get(0),
                )
                .unwrap();
            if count == PEER_COUNT {
                break;
            }
            sleep(Duration::from_millis(20)).await;
        }
    })
    .await
    .map_err(|_| {
        anyhow::anyhow!("directory extensions did not finish despite independent Retry lane")
    })?;
    Ok(())
}
impl Drop for Fixture {
    fn drop(&mut self) {
        self.task.abort();
    }
}
async fn review_ready(c: &Client) -> anyhow::Result<()> {
    let stream = c.subscribe_session_state().await?;
    timeout(Duration::from_secs(5), async {
        while stream.next().await.unwrap().sessions.is_none() {}
    })
    .await?;
    stream.stop();
    Ok(())
}

fn application_attempts(trace: &Value) -> usize {
    assert_eq!(trace["overflow"], false);
    trace["attempts"]
        .as_array()
        .unwrap()
        .iter()
        .filter(|e| e["method"] != tinkle_sdk_schema::methods::connectionservice::KEEP_ALIVE)
        .count()
}

fn local_ids(rows: &[LocalUser]) -> Vec<i64> {
    rows.iter()
        .map(|row| match row {
            LocalUser::Unknown { user_id } | LocalUser::Unavailable { user_id } => *user_id,
            LocalUser::Visible { profile } => profile.user_id,
        })
        .collect()
}

async fn stable<T, F, Fut>(mut read: F) -> Result<T, TinkleError>
where
    F: FnMut() -> Fut,
    Fut: std::future::Future<Output = Result<T, TinkleError>>,
{
    timeout(Duration::from_secs(5), async {
        loop {
            match read().await {
                Err(TinkleError::Sync(s))
                    if [
                        "directory scope changed",
                        "account preference scope changed",
                        "read scope changed",
                    ]
                    .contains(&s.as_str()) =>
                {
                    // Do not continuously contend with the writer whose commit we need.
                    sleep(Duration::from_millis(10)).await
                }
                other => return other,
            }
        }
    })
    .await
    .unwrap_or_else(|_| panic!("local scope did not settle: {}", std::any::type_name::<T>()))
}

#[tokio::test]
async fn enrollment_sync_batches_presence_and_offline_reopen() -> anyhow::Result<()> {
    let f = Fixture::new().await?;
    let c = f.synced().await?;
    c.stop().await;
    drop(c);
    f.ctl(json!({"op":"expect_restore"})).await;
    let c = f.client()?;
    c.restore_active_enrollment(Arc::new(retirement_store::DiskStore::new(
        f.dir.path().join("record"),
    )))
    .await?;
    review_ready(&c).await?;
    assert!(!c.foreground_sync_enabled());
    let trace = f.trace().await;
    assert_eq!(trace["version"], 1);
    assert_eq!(trace["peer_count"], PEER_COUNT);
    assert!(trace["attempts"]
        .as_array()
        .unwrap()
        .iter()
        .any(|e| e["method"] == u::GET_USERS && e["batch"] == 100));
    assert!(trace["attempts"]
        .as_array()
        .unwrap()
        .iter()
        .filter(|e| e["method"] == u::GET_USERS)
        .all(|e| (1..=100).contains(&e["batch"].as_u64().unwrap())));
    let before = application_attempts(&trace);
    assert!(stable(|| c.local_users(42, vec![])).await?.is_empty());
    assert!(c.local_users(42, (1001..=1101).collect()).await.is_err());
    for ids in [
        (1001..=1100).collect::<Vec<_>>(),
        (1101..=1200).collect(),
        (1201..=LAST_PEER).collect(),
    ] {
        let rows = stable(|| c.local_users(42, ids.clone())).await?;
        assert_eq!(local_ids(&rows), ids);
        assert!(rows
            .iter()
            .all(|r| matches!(r,LocalUser::Visible{profile} if profile.presence.is_none())));
    }
    assert!(c.local_users(43, vec![]).await.is_err());
    let mixed_ids = vec![1002, i64::MAX, 1001, 1002];
    let mixed = c.local_users(42, mixed_ids.clone()).await?;
    assert_eq!(local_ids(&mixed), mixed_ids);
    assert!(matches!(
        mixed.as_slice(),
        [
            LocalUser::Visible { .. },
            LocalUser::Unknown { user_id: i64::MAX },
            LocalUser::Visible { .. },
            LocalUser::Visible { .. }
        ]
    ));
    assert!(matches!(
        c.local_users(42, vec![i64::MAX, 42]).await?.as_slice(),
        [
            LocalUser::Unknown { user_id: i64::MAX },
            LocalUser::Unknown { user_id: 42 }
        ]
    ));
    assert!(matches!(
        c.local_user_profile(42, i64::MAX).await?,
        LocalUser::Unknown { user_id: i64::MAX }
    ));
    assert!(stable(|| c.local_saved_contacts(42, String::new(), 0, 100))
        .await?
        .is_none());
    let owner = c.local_user_profile(42, 42).await?;
    assert!(
        matches!(owner,LocalUser::Visible{profile} if profile.username.as_deref()==Some("fixture_owner") && profile.about.as_deref()==Some("Fixture details 1"))
    );
    assert_eq!(application_attempts(&f.trace().await), before);
    let live = c.load_users(42, vec![1001, 1002]).await?;
    assert_eq!(live.len(), 2);
    assert!(
        matches!(&live[0],tinkle_sdk::contact_reads::UserLookup::Data{profile} if profile.user_id==1001 && matches!(profile.presence,Some(tinkle_sdk::contact_reads::UserPresence::Unknown)))
    );
    assert!(
        matches!(&live[1],tinkle_sdk::contact_reads::UserLookup::Data{profile} if profile.user_id==1002 && profile.presence.is_none())
    );
    let first = stable(|| c.local_contacts(42, String::new(), 0, 100))
        .await?
        .unwrap();
    assert_eq!((first.contacts.len(), first.next_offset), (100, Some(100)));
    assert_eq!(
        first.contacts.iter().map(|c| c.user_id).collect::<Vec<_>>(),
        (1001..=1100).collect::<Vec<_>>()
    );
    let second = stable(|| c.local_contacts(42, String::new(), 100, 100))
        .await?
        .unwrap();
    assert_eq!(
        (second.contacts.len(), second.next_offset),
        (100, Some(200))
    );
    assert_eq!(
        second
            .contacts
            .iter()
            .map(|c| c.user_id)
            .collect::<Vec<_>>(),
        (1101..=1200).collect::<Vec<_>>()
    );
    let third = stable(|| c.local_contacts(42, String::new(), 200, 100))
        .await?
        .unwrap();
    assert_eq!((third.contacts.len(), third.next_offset), (5, None));
    assert_eq!(
        third.contacts.iter().map(|c| c.user_id).collect::<Vec<_>>(),
        (1201..=LAST_PEER).collect::<Vec<_>>()
    );
    c.stop().await;
    drop(c);
    assert_eq!(
        f.ctl(json!({"op":"account_workflows_offline"})).await["offline"],
        true
    );
    let before = f.trace().await["total"].clone();
    let offline = f.client()?;
    offline
        .restore_active_enrollment(Arc::new(retirement_store::DiskStore::new(
            f.dir.path().join("record"),
        )))
        .await?;
    assert!(!offline.is_connected().await);
    assert_eq!(
        offline
            .account()
            .local_self_profile()
            .await?
            .unwrap()
            .display_name,
        "Fixture Owner 1"
    );
    assert!(
        matches!(&offline.local_users(42,vec![LAST_PEER]).await?[0],LocalUser::Visible{profile} if profile.presence.is_none())
    );
    assert!(
        !offline
            .account()
            .local_sensitive_content(42)
            .await?
            .unwrap()
            .fresh
    );
    assert_eq!(f.trace().await["total"], before);
    offline.stop().await;
    timeout(Duration::from_secs(6), async {
        loop {
            let result = f.ctl(json!({"op":"account_workflows_online"})).await;
            if result["rev"] == 2 {
                break;
            }
            assert_eq!(result["draining"], true);
            sleep(Duration::from_millis(30)).await;
        }
    })
    .await?;
    assert_eq!(f.ctl(json!({"op":"expect_restore"})).await["armed"], true);
    let online = f.client()?;
    online
        .restore_active_enrollment(Arc::new(retirement_store::DiskStore::new(
            f.dir.path().join("record"),
        )))
        .await?;
    review_ready(&online).await?;
    assert!(online.is_connected().await);
    assert_eq!(
        online
            .account()
            .local_self_profile()
            .await?
            .unwrap()
            .display_name,
        "Fixture Owner 1"
    );
    online.stop().await;
    f.close().await;
    Ok(())
}

#[tokio::test]
async fn records_denied_failed_and_nested_attempts_before_reply() -> anyhow::Result<()> {
    let f = Fixture::new().await?;
    let c = f.client()?;
    c.connect().await?;
    assert!(c
        .call_raw(
            u::GET_USER_COMPLETE,
            GetUserCompleteRequest { user_id: 42 }.encode_to_vec(),
            1000
        )
        .await
        .is_err());
    let trace = f.trace().await;
    let events = trace["attempts"].as_array().unwrap();
    assert!(events.iter().any(|e| e["method"] == u::GET_USER_COMPLETE
        && e["nested"] == true
        && e["status"] == "error"));
    c.stop().await;
    let c = f.enrolled().await?;
    assert!(c.call_raw(u::GET_USERS, vec![0xff], 1000).await.is_err());
    assert!(c
        .call_raw(
            tinkle_sdk_schema::methods::connectionservice::INIT_CONNECT,
            InitConnectRequest {
                client: None,
                method: u::GET_USERS.into(),
                payload: GetUsersRequest {
                    users: vec![UserInput { user_id: 1001 }]
                }
                .encode_to_vec()
                .into()
            }
            .encode_to_vec(),
            1000
        )
        .await
        .is_err());
    assert!(c
        .call_raw("/secret/not-an-rpc", vec![], 1000)
        .await
        .is_err());
    let trace = f.trace().await;
    assert!(trace["attempts"]
        .as_array()
        .unwrap()
        .iter()
        .any(|e| e["method"] == "unknown" && e["status"] == "error"));
    let serialized = trace.to_string();
    for forbidden in [
        "secret/not-an-rpc",
        "123456",
        "verification",
        "resume_secret",
        "authorization_key",
        "\"payload\":",
    ] {
        assert!(!serialized.contains(forbidden));
    }
    assert!(f
        .ctl(json!({"op":"account_workflows_hold","lane":"unknown"}))
        .await["error"]
        .is_string());
    assert!(f
        .ctl(json!({"op":"account_workflows_snapshot","revision":3,"withheld":false}))
        .await["error"]
        .is_string());
    assert!(f
        .ctl(json!({"op":"account_workflows_hint","kind":"all","wire":"no"}))
        .await["error"]
        .is_string());
    for options in [
        json!({"op":"create","account_workflows":true}),
        json!({"op":"create","account_workflows":true,"mobile_acceptance":true,"enrollment_review":true}),
        json!({"op":"create","account_workflows":true,"mobile_acceptance":true,"unknown":true}),
    ] {
        assert!(control(f.address, options).await["error"].is_string());
    }
    c.stop().await;
    f.close().await;
    Ok(())
}

#[tokio::test]
async fn held_profile_withdraws_stale_result_and_recovers() -> anyhow::Result<()> {
    let f = Fixture::new().await?;
    let c = f.synced().await?;
    assert_eq!(
        f.ctl(json!({"op":"account_workflows_hold","lane":"profile"}))
            .await["ok"],
        true
    );
    assert!(
        f.ctl(json!({"op":"account_workflows_hint","kind":"owner"}))
            .await["notified"]
            .as_u64()
            .unwrap()
            > 0
    );
    f.held(u::GET_USER_COMPLETE, Some("owner")).await?;
    assert!(c.account().local_self_profile().await?.is_none());
    assert_eq!(
        f.ctl(json!({"op":"account_workflows_snapshot","revision":2,"withheld":false}))
            .await["ok"],
        true
    );
    let stream = c.account().subscribe_self_profile().await?;
    let before = timeout(Duration::from_secs(5), stream.next())
        .await??
        .unwrap();
    f.ctl(json!({"op":"account_workflows_hint","kind":"owner"}))
        .await;
    // Observe the second invalidation commit before releasing the old snapshot.
    timeout(Duration::from_secs(5), async {
        while stream.next().await.unwrap().unwrap() <= before {}
    })
    .await?;
    assert_eq!(
        f.ctl(json!({"op":"account_workflows_release","lane":"profile"}))
            .await["ok"],
        true
    );
    timeout(Duration::from_secs(10), async {
        loop {
            if c.account()
                .local_self_profile()
                .await?
                .is_some_and(|p| p.display_name == "Fixture Owner 2")
            {
                break;
            }
            sleep(Duration::from_millis(10)).await;
        }
        anyhow::Ok(())
    })
    .await??;
    stream.stop();
    c.stop().await;
    f.close().await;
    Ok(())
}

#[tokio::test]
async fn held_directory_never_commits_invalidated_disclosure() -> anyhow::Result<()> {
    let f = Fixture::new().await?;
    let c = f.synced().await?;
    complete_directory(&f).await?;
    let db = rusqlite::Connection::open(f.dir.path().join("cache.sqlite"))?;
    // Audit publication, not just the final winning value. No SDK data is seeded.
    db.execute_batch(
        "CREATE TABLE peer_publication_audit(value BLOB);
         CREATE TRIGGER audit_peer_basic_update AFTER UPDATE OF basic ON directory_v1
         WHEN NEW.user_id=1001 AND NEW.basic IS NOT NULL
         BEGIN INSERT INTO peer_publication_audit VALUES(NEW.basic); END;",
    )?;
    assert_eq!(
        f.ctl(json!({"op":"account_workflows_hold","lane":"directory"}))
            .await["ok"],
        true
    );
    f.ctl(json!({"op":"account_workflows_hint","kind":"peer","user_id":1001}))
        .await;
    f.held(u::GET_USERS, None).await?;
    assert!(matches!(
        stable(|| c.local_users(42, vec![1001])).await?[0],
        LocalUser::Unknown { .. }
    ));
    let revision = || {
        db.query_row(
            "SELECT revision FROM directory_v1 WHERE user_id=1001",
            [],
            |r| r.get::<_, i64>(0),
        )
        .unwrap()
    };
    let before = revision();
    f.ctl(json!({"op":"account_workflows_snapshot","revision":2,"withheld":false}))
        .await;
    f.ctl(json!({"op":"account_workflows_hint","kind":"peer","user_id":1001}))
        .await;
    timeout(Duration::from_secs(5), async {
        while revision() <= before {
            sleep(Duration::from_millis(10)).await;
        }
    })
    .await?;
    f.ctl(json!({"op":"account_workflows_release","lane":"directory"}))
        .await;
    timeout(Duration::from_secs(10),async {loop {
        if matches!(&stable(||c.local_users(42,vec![1001])).await?[0],LocalUser::Visible{profile} if profile.name.as_deref()==Some("Fixture Peer 1001 v2")) {break;}
        sleep(Duration::from_millis(10)).await;
    } anyhow::Ok(())}).await??;
    let stale: i64 = db.query_row(
        "SELECT count(*) FROM peer_publication_audit WHERE instr(value,'Fixture Peer 1001 v1')>0",
        [],
        |r| r.get(0),
    )?;
    assert_eq!(stale, 0);
    c.stop().await;
    f.close().await;
    Ok(())
}

#[tokio::test]
async fn hints_withdraw_without_foreground_retrieval() -> anyhow::Result<()> {
    let f = Fixture::new().await?;
    let c = f.synced().await?;
    c.stop().await;
    drop(c);
    assert_eq!(f.ctl(json!({"op":"expect_restore"})).await["armed"], true);
    let c = f.client()?;
    c.restore_active_enrollment(Arc::new(retirement_store::DiskStore::new(
        f.dir.path().join("record"),
    )))
    .await?;
    review_ready(&c).await?;
    assert!(!c.foreground_sync_enabled());
    let total = application_attempts(&f.trace().await);
    f.ctl(json!({"op":"account_workflows_snapshot","revision":2,"withheld":true}))
        .await;
    for kind in ["owner", "contacts", "preferences"] {
        f.ctl(json!({"op":"account_workflows_hint","kind":kind}))
            .await;
    }
    timeout(Duration::from_secs(5), async {
        loop {
            if c.account().local_self_profile().await?.is_none()
                && stable(|| c.local_contacts(42, String::new(), 0, 100))
                    .await?
                    .is_none()
                && stable(|| async { c.account().local_sensitive_content(42).await })
                    .await?
                    .is_none()
            {
                break;
            }
            sleep(Duration::from_millis(10)).await;
        }
        anyhow::Ok(())
    })
    .await??;
    assert!(matches!(
        c.local_user_profile(42, 1001).await?,
        LocalUser::Unknown { .. }
    ));
    assert_eq!(application_attempts(&f.trace().await), total);
    c.stop().await;
    drop(c);
    f.ctl(json!({"op":"account_workflows_offline"})).await;
    let c = f.client()?;
    c.restore_active_enrollment(Arc::new(retirement_store::DiskStore::new(
        f.dir.path().join("record"),
    )))
    .await?;
    assert!(c.account().local_self_profile().await?.is_none());
    assert!(matches!(
        c.local_user_profile(42, 1001).await?,
        LocalUser::Unknown { .. }
    ));
    assert_eq!(application_attempts(&f.trace().await), total);
    c.stop().await;
    f.close().await;
    Ok(())
}

#[tokio::test]
async fn withheld_reads_do_not_invent_presence_or_cached_identity() -> anyhow::Result<()> {
    let f = Fixture::new().await?;
    let c = f.synced().await?;
    let db = rusqlite::Connection::open(f.dir.path().join("cache.sqlite"))?;
    assert_eq!(
        f.ctl(json!({"op":"account_workflows_snapshot","revision":2,"withheld":true}))
            .await["ok"],
        true
    );
    assert_eq!(
        f.ctl(json!({"op":"account_workflows_hint","kind":"all"}))
            .await["notified"],
        1
    );
    timeout(Duration::from_secs(10), async {
        loop {
            // A full invalidation also restarts unrelated writers. Wait for actual
            // empty peer projections, not merely withdrawal of their previous values.
            let unavailable: i64 = db.query_row(
                "SELECT count(*) FROM directory_v1 WHERE principal='user:42'
                 AND user_id IN (1001,1002) AND basic=x'' AND extended=x''",
                [],
                |row| row.get(0),
            )?;
            if unavailable != 2 {
                sleep(Duration::from_millis(10)).await;
                continue;
            }
            let profile = c.account().local_self_profile().await?;
            let peer = stable(|| c.local_user_profile(42, 1001)).await?;
            if profile.is_none() && matches!(peer, LocalUser::Unavailable { .. }) {
                break;
            }
            sleep(Duration::from_millis(10)).await;
        }
        anyhow::Ok(())
    })
    .await??;
    let rows = c.load_users(42, vec![1001, 1002, 9999]).await?;
    assert!(matches!(
        rows.as_slice(),
        [
            tinkle_sdk::contact_reads::UserLookup::Empty { user_id: 1001 },
            tinkle_sdk::contact_reads::UserLookup::Empty { user_id: 1002 },
            tinkle_sdk::contact_reads::UserLookup::Empty { user_id: 9999 },
        ]
    ));
    let owner = c.load_user_profile(42, 42).await?;
    assert!(owner.phone_number.is_none() && owner.presence.is_none());
    assert!(owner.username.is_none() && owner.about.is_none());
    assert!(matches!(
        stable(|| c.local_users(42, vec![1001, i64::MAX]))
            .await?
            .as_slice(),
        [
            LocalUser::Unavailable { user_id: 1001 },
            LocalUser::Unknown { user_id: i64::MAX }
        ]
    ));
    let mixed_ids = vec![1002, i64::MAX, 1001, 1002];
    let mixed = stable(|| c.local_users(42, mixed_ids.clone())).await?;
    assert_eq!(local_ids(&mixed), mixed_ids);
    assert!(matches!(
        mixed.as_slice(),
        [
            LocalUser::Unavailable { user_id: 1002 },
            LocalUser::Unknown { user_id: i64::MAX },
            LocalUser::Unavailable { user_id: 1001 },
            LocalUser::Unavailable { user_id: 1002 },
        ]
    ));
    c.stop().await;
    f.close().await;
    Ok(())
}

#[tokio::test]
#[ignore = "child selected only by restores_cached_account_in_fresh_process_online_and_offline"]
async fn restore_child() -> anyhow::Result<()> {
    let nonce = std::env::var("TINKLE_FIXTURE_RESTORE_NONCE")?;
    let receipt = std::path::PathBuf::from(std::env::var("TINKLE_FIXTURE_RESTORE_RECEIPT")?);
    assert!(!nonce.is_empty());
    let fixture: Value = serde_json::from_str(&std::env::var("TINKLE_FIXTURE_RESTORE_ENDPOINT")?)?;
    let dir = std::path::PathBuf::from(std::env::var("TINKLE_FIXTURE_RESTORE_STATE_DIR")?);
    let c = sqlite_client(&fixture, &dir.join("cache.sqlite"))?;
    c.restore_active_enrollment(Arc::new(retirement_store::DiskStore::new(
        dir.join("record"),
    )))
    .await?;
    let offline = std::env::var("TINKLE_FIXTURE_RESTORE_OFFLINE").is_ok();
    if offline {
        assert!(!c.is_connected().await);
    } else {
        review_ready(&c).await?;
        assert!(c.is_connected().await);
        assert_eq!(
            c.session_status().await.authorization,
            tinkle_sdk::SessionAuthorization::Active
        );
    }
    assert_eq!(
        c.account()
            .local_self_profile()
            .await?
            .unwrap()
            .display_name,
        "Fixture Owner 1"
    );
    let rows = c.local_users(42, vec![LAST_PEER]).await?;
    assert_eq!(local_ids(&rows), vec![LAST_PEER]);
    assert!(matches!(rows.as_slice(),[LocalUser::Visible{profile}] if profile.presence.is_none()));
    assert!(!c.foreground_sync_enabled());
    c.stop().await;
    // A successful test executable exit can mean zero selected tests. This nonce
    // receipt exists only after the child actually restored and checked its cache.
    let mut file = std::fs::OpenOptions::new()
        .write(true)
        .create_new(true)
        .open(receipt)?;
    file.write_all(&serde_json::to_vec(
        &json!({"nonce":nonce,"offline":offline,"cache_checked":true}),
    )?)?;
    file.sync_all()?;
    Ok(())
}

#[tokio::test]
async fn restores_cached_account_in_fresh_process_online_and_offline() -> anyhow::Result<()> {
    let f = Fixture::new().await?;
    let c = f.synced().await?;
    c.stop().await;
    drop(c);
    for offline in [false, true] {
        if offline {
            assert_eq!(
                f.ctl(json!({"op":"account_workflows_offline"})).await["offline"],
                true
            );
        } else {
            assert_eq!(f.ctl(json!({"op":"expect_restore"})).await["armed"], true);
        }
        let before = f.ctl(json!({"op":"requests"})).await;
        let nonce = format!("{:032x}", rand::random::<u128>());
        let receipt = f.dir.path().join(format!("restart-{nonce}.json"));
        assert!(!receipt.exists());
        let mut command = tokio::process::Command::new(std::env::current_exe()?);
        command
            .args([
                "--exact",
                "account_workflows_probe::restore_child",
                "--ignored",
            ])
            .env("TINKLE_FIXTURE_RESTORE_ENDPOINT", f.value.to_string())
            .env("TINKLE_FIXTURE_RESTORE_STATE_DIR", f.dir.path())
            .env("TINKLE_FIXTURE_RESTORE_NONCE", &nonce)
            .env("TINKLE_FIXTURE_RESTORE_RECEIPT", &receipt)
            .kill_on_drop(true);
        if offline {
            command.env("TINKLE_FIXTURE_RESTORE_OFFLINE", "1");
        } else {
            command.env_remove("TINKLE_FIXTURE_RESTORE_OFFLINE");
        }
        assert!(timeout(Duration::from_secs(20), command.status())
            .await??
            .success());
        let actual: Value = serde_json::from_slice(&std::fs::read(receipt)?)?;
        assert_eq!(
            actual,
            json!({"nonce":nonce,"offline":offline,"cache_checked":true})
        );
        let after = f.ctl(json!({"op":"requests"})).await;
        let before_admissions = before["admissions"].as_array().unwrap();
        let after_admissions = after["admissions"].as_array().unwrap();
        assert!(after_admissions.starts_with(before_admissions));
        if offline {
            assert_eq!(
                before["account_workflows"]["total"],
                after["account_workflows"]["total"]
            );
            assert_eq!(before_admissions, after_admissions);
        } else {
            let admissions = &after_admissions[before_admissions.len()..];
            assert_eq!(admissions.iter().filter(|m| **m == "returning").count(), 1);
            assert!(admissions.iter().any(|m| *m == "bootstrap"));
            let old = before["account_workflows"]["attempts"].as_array().unwrap();
            let new = after["account_workflows"]["attempts"].as_array().unwrap();
            let window = &new[old.len()..];
            let disposition = window
                .iter()
                .filter(|e| {
                    e["method"]
                        == tinkle_sdk_schema::methods::authservice::GET_ENROLLMENT_DISPOSITION
                })
                .collect::<Vec<_>>();
            assert_eq!(disposition.len(), 1);
            assert!(disposition[0]["returning"] == false && disposition[0]["status"] == "payload");
            assert!(window.iter().any(|e| e["method"]
                == tinkle_sdk_schema::methods::accountservice::GET_SESSIONS
                && e["returning"] == true
                && e["status"] == "payload"));
            for method in [
                u::GET_USERS,
                u::GET_USER_COMPLETE,
                tinkle_sdk_schema::methods::authservice::SIGN_IN,
            ] {
                let count = |v: &Value| {
                    v["attempts"]
                        .as_array()
                        .unwrap()
                        .iter()
                        .filter(|e| e["method"] == method)
                        .count()
                };
                assert_eq!(
                    count(&before["account_workflows"]),
                    count(&after["account_workflows"])
                );
            }
        }
    }
    f.close().await;
    Ok(())
}

#[tokio::test]
async fn same_owner_replacement_requires_real_activation_and_review_eligibility(
) -> anyhow::Result<()> {
    let f = Fixture::new().await?;
    let c = f.enrolled().await?;
    let review = "77777777-7777-4777-8777-777777777777";
    let sessions = c.account().get_sessions().await?;
    assert!(sessions
        .iter()
        .any(|s| s.id == review && s.unconfirmed && !s.current));
    assert!(!c.account().confirm_session(review).await?.unconfirmed);
    review_ready(&c).await?;
    assert!(!c.account().confirm_session(review).await?.unconfirmed);
    review_ready(&c).await?;
    let error = c
        .account()
        .confirm_session("22222222-2222-4222-8222-222222222222")
        .await
        .unwrap_err();
    assert_eq!(error.code(), syntra_core::ErrorCode::FailedPrecondition);
    c.stop().await;
    drop(c);
    assert_eq!(
        f.ctl(json!({"op":"account_workflows_replace"})).await["ok"],
        true
    );
    let c = f.enrolled().await?;
    let sessions = c.account().get_sessions().await?;
    assert!(sessions
        .iter()
        .any(|s| s.current && s.unconfirmed && s.id == "88888888-8888-4888-8888-888888888888"));
    assert_eq!(
        c.account()
            .confirm_session(review)
            .await
            .unwrap_err()
            .code(),
        syntra_core::ErrorCode::FailedPrecondition
    );
    // An unconfirmed ACTIVE caller still has ordinary revocation authority.
    assert!(
        c.account()
            .revoke_session("99999999-9999-4999-8999-999999999999")
            .await?
    );
    assert!(
        f.trace().await["attempts"]
            .as_array()
            .unwrap()
            .iter()
            .filter(|e| e["method"] == tinkle_sdk_schema::methods::authservice::ACTIVATE_ENROLLMENT)
            .count()
            >= 2
    );
    c.stop().await;
    f.close().await;
    Ok(())
}

#[tokio::test]
async fn saved_page_is_retry_and_does_not_starve_other_private_reads() -> anyhow::Result<()> {
    let f = Fixture::new().await?;
    let c = f.synced().await?;
    // The Retry slot must not prevent the independent directory lane from finishing.
    complete_directory(&f).await?;
    c.stop().await;
    drop(c);
    f.ctl(json!({"op":"expect_restore"})).await;
    let c = f.client()?;
    c.restore_active_enrollment(Arc::new(retirement_store::DiskStore::new(
        f.dir.path().join("record"),
    )))
    .await?;
    review_ready(&c).await?;
    assert!(stable(|| c.local_saved_contacts(42, String::new(), 0, 100))
        .await?
        .is_none());
    let saved = c.load_saved_contacts(42).await;
    assert!(
        matches!(saved,Err(tinkle_sdk::contact_reads::ContactReadError::Client(error)) if error.code()==syntra_core::ErrorCode::Unavailable)
    );
    assert_eq!(
        stable(|| c.local_contacts(42, String::new(), 0, 100))
            .await?
            .unwrap()
            .saved_count,
        PEER_COUNT as i32
    );
    let peer = stable(|| c.local_user_profile(42, 1002)).await?;
    assert!(
        matches!(peer,LocalUser::Visible{profile} if profile.presence.is_none() && profile.phone_number.is_none() && profile.username.is_none() && profile.about.is_some())
    );
    let trace = f.trace().await;
    assert!(trace["attempts"]
        .as_array()
        .unwrap()
        .iter()
        .any(
            |e| e["method"] == tinkle_sdk_schema::methods::contactsservice::GET_SAVED
                && e["status"] == "error"
        ));
    c.stop().await;
    f.close().await;
    Ok(())
}

#[tokio::test]
async fn saved_ready_repairs_through_background_rpc_then_local_reads_stay_quiet(
) -> anyhow::Result<()> {
    use tinkle_sdk_schema::methods::contactsservice::GET_SAVED;
    let f = Fixture::new().await?;
    let c = f.enrolled().await?;
    assert!(!c.foreground_sync_enabled());
    let before = f.ctl(json!({"op":"requests"})).await;
    assert_eq!(before["account_workflows"]["saved_ready"], false);
    assert_eq!(before["account_workflows"]["saved_attempts"], 0);
    assert_eq!(before["account_workflows"]["saved_ready_transitions"], 0);
    assert!(stable(|| c.local_saved_contacts(42, String::new(), 0, 100))
        .await?
        .is_none());
    assert!(matches!(
        stable(|| c.local_user_profile(42, i64::MAX)).await?,
        LocalUser::Unknown { user_id: i64::MAX }
    ));
    assert!(c.account().local_self_profile().await?.is_none());
    let missed = f.ctl(json!({"op":"requests"})).await;
    assert_eq!(
        application_attempts(&before["account_workflows"]),
        application_attempts(&missed["account_workflows"])
    );
    assert_eq!(before["admissions"], missed["admissions"]);

    c.start_foreground_sync().await?;
    let db = rusqlite::Connection::open(f.dir.path().join("cache.sqlite"))?;
    // Wait for the independent profile commits before measuring local reads
    // against the directory fence. GetSaved is still unavailable.
    complete_directory(&f).await?;
    timeout(Duration::from_secs(60), async {
        loop {
            let trace = f.trace().await;
            let failed = trace["attempts"]
                .as_array()
                .unwrap()
                .iter()
                .filter(|e| e["method"] == GET_SAVED && e["status"] == "error")
                .count();
            // The independent foreground reactions read must settle before measuring silence.
            if initial_progress(&db)? == (PEER_COUNT, 12, 1, 2)
                && failed >= 2
                && stable(|| c.local_recent_reactions())
                    .await?
                    .choices
                    .is_some()
            {
                break;
            }
            sleep(Duration::from_millis(20)).await;
        }
        anyhow::Ok(())
    })
    .await??;
    assert!(stable(|| c.local_saved_contacts(42, String::new(), 0, 100))
        .await?
        .is_none());
    let retry = f.trace().await;
    assert!(retry["saved_attempts"].as_u64().unwrap() >= 2);
    assert_eq!(retry["saved_ready"], false);
    assert!(f
        .ctl(json!({"op":"account_workflows_saved_ready","saved_ready":false}))
        .await["error"]
        .is_string());
    assert_eq!(f.trace().await["saved_ready"], false);
    assert_eq!(
        f.ctl(json!({"op":"account_workflows_saved_ready"})).await,
        json!({"ok":true,"saved_ready":true})
    );
    timeout(Duration::from_secs(10), async {
        loop {
            if let Some(page) = stable(|| c.local_saved_contacts(42, String::new(), 0, 100)).await?
            {
                assert!(page.contacts.is_empty());
                assert_eq!(page.next_offset, None);
                break;
            }
            sleep(Duration::from_millis(20)).await;
        }
        anyhow::Ok(())
    })
    .await??;
    assert_eq!(
        f.ctl(json!({"op":"account_workflows_saved_ready"})).await,
        json!({"ok":true,"saved_ready":true})
    );
    assert!(f
        .ctl(json!({"op":"account_workflows_saved_ready","saved_ready":false}))
        .await["error"]
        .is_string());
    let settled = f.ctl(json!({"op":"requests"})).await;
    let settled_trace = &settled["account_workflows"];
    assert_eq!(settled_trace["saved_ready"], true);
    assert_eq!(settled_trace["saved_ready_transitions"], 1);
    assert!(
        settled_trace["saved_attempts"].as_u64().unwrap()
            > retry["saved_attempts"].as_u64().unwrap()
    );
    let old = retry["attempts"].as_array().unwrap();
    let new = settled_trace["attempts"].as_array().unwrap();
    for method in HELP_READS {
        let mut reads = new.iter().filter(|event| event["method"] == method);
        let read = reads
            .next()
            .unwrap_or_else(|| panic!("missing managed {method}"));
        assert!(read["returning"] == true && read["status"] == "payload");
        assert!(reads.next().is_none(), "unexpected repeat of {method}");
    }
    assert!(new.len() > old.len());
    assert_eq!(
        new[..old.len()]
            .iter()
            .map(|e| &e["method"])
            .collect::<Vec<_>>(),
        old.iter().map(|e| &e["method"]).collect::<Vec<_>>()
    );
    for event in old
        .iter()
        .filter(|e| e["method"] == GET_SAVED && e["status"] == "error")
    {
        assert!(new.iter().any(|e| e == event));
    }
    assert!(new[old.len()..]
        .iter()
        .any(|e| e["method"] == GET_SAVED && e["status"] == "payload" && e["returning"] == true));
    for _ in 0..3 {
        let page = stable(|| c.local_saved_contacts(42, String::new(), 0, 100))
            .await?
            .unwrap();
        assert!(page.contacts.is_empty());
        assert_eq!(page.next_offset, None);
        assert!(matches!(
            stable(|| c.local_user_profile(42, i64::MAX)).await?,
            LocalUser::Unknown { user_id: i64::MAX }
        ));
    }
    sleep(Duration::from_millis(1500)).await;
    let quiet = f.ctl(json!({"op":"requests"})).await;
    assert!(c.foreground_sync_enabled());
    assert_eq!(
        quiet["account_workflows"]["saved_attempts"],
        settled_trace["saved_attempts"]
    );
    assert_eq!(
        application_attempts(&quiet["account_workflows"]),
        application_attempts(settled_trace)
    );
    assert_eq!(quiet["admissions"], settled["admissions"]);
    c.stop().await;
    f.close().await;
    Ok(())
}

#[tokio::test]
async fn revocation_denial_commit_explicit_repeat_and_restore_never_replay() -> anyhow::Result<()> {
    let f = Fixture::new().await?;
    let c = f.enrolled().await?;
    let review = "77777777-7777-4777-8777-777777777777";
    assert!(f
        .ctl(json!({"op":"account_workflows_revoke_policy","denied":"yes"}))
        .await["error"]
        .is_string());
    assert_eq!(
        f.ctl(json!({"op":"account_workflows_revoke_policy","denied":true}))
            .await["ok"],
        true
    );
    assert_eq!(
        c.account().revoke_session(review).await.unwrap_err().code(),
        syntra_core::ErrorCode::PermissionDenied
    );
    assert_eq!(f.trace().await["revocation_attempts"], 1);
    assert_eq!(f.trace().await["revocation_mutations"], 0);
    c.stop().await;
    drop(c);
    f.ctl(json!({"op":"account_workflows_revoke_policy","denied":false}))
        .await;
    f.ctl(json!({"op":"expect_restore"})).await;
    let c = f.client()?;
    c.restore_active_enrollment(Arc::new(retirement_store::DiskStore::new(
        f.dir.path().join("record"),
    )))
    .await?;
    review_ready(&c).await?;
    assert!(c
        .account()
        .get_sessions()
        .await?
        .iter()
        .any(|s| s.id == review));
    assert_eq!(f.trace().await["revocation_attempts"], 1);
    assert!(c.account().revoke_session(review).await?);
    review_ready(&c).await?;
    assert!(!c
        .account()
        .get_sessions()
        .await?
        .iter()
        .any(|s| s.id == review));
    assert!(!c.account().revoke_session(review).await?);
    review_ready(&c).await?;
    assert_eq!(
        c.account()
            .confirm_session(review)
            .await
            .unwrap_err()
            .code(),
        syntra_core::ErrorCode::NotFound
    );
    c.stop().await;
    drop(c);
    f.ctl(json!({"op":"expect_restore"})).await;
    let c = f.client()?;
    c.restore_active_enrollment(Arc::new(retirement_store::DiskStore::new(
        f.dir.path().join("record"),
    )))
    .await?;
    review_ready(&c).await?;
    assert!(!c
        .account()
        .get_sessions()
        .await?
        .iter()
        .any(|s| s.id == review));
    let trace = f.trace().await;
    assert_eq!(trace["revocation_attempts"], 3);
    assert_eq!(trace["revocation_mutations"], 1);
    c.stop().await;
    f.close().await;
    Ok(())
}

#[tokio::test]
async fn logout_invalidates_authority_before_same_owner_reenrollment() -> anyhow::Result<()> {
    let f = Fixture::new().await?;
    let c = f.enrolled().await?;
    assert!(c.logout().await?);
    assert!(c.is_signed_out());
    c.stop().await;
    drop(c);
    let next_namespace = tempfile::tempdir()?;
    let c = f.client()?;
    enroll_as(&c, next_namespace.path(), "+12025550147").await?;
    review_ready(&c).await?;
    assert!(c
        .account()
        .get_sessions()
        .await?
        .iter()
        .any(|s| s.current && s.id == "88888888-8888-4888-8888-888888888888"));
    let trace = f.trace().await;
    for method in [
        tinkle_sdk_schema::methods::authservice::SEND_CODE,
        tinkle_sdk_schema::methods::authservice::SIGN_IN,
        tinkle_sdk_schema::methods::authservice::ACTIVATE_ENROLLMENT,
    ] {
        assert_eq!(
            trace["attempts"]
                .as_array()
                .unwrap()
                .iter()
                .filter(|e| e["method"] == method)
                .count(),
            2
        );
    }
    c.stop().await;
    f.close().await;
    Ok(())
}

#[tokio::test]
async fn held_read_cannot_cross_same_owner_enrollment_replacement() -> anyhow::Result<()> {
    let f = Fixture::new().await?;
    let c = f.enrolled().await?;
    f.ctl(json!({"op":"account_workflows_hold","lane":"profile"}))
        .await;
    let reader = c.clone();
    let pending = tokio::spawn(async move { reader.load_user_profile(42, 1001).await });
    f.held(u::GET_USER_COMPLETE, Some("peer")).await?;
    assert_eq!(
        f.ctl(json!({"op":"account_workflows_replace"})).await["ok"],
        true
    );
    f.ctl(json!({"op":"account_workflows_snapshot","revision":2,"withheld":false}))
        .await;
    c.stop().await;
    assert!(timeout(Duration::from_secs(5), pending).await??.is_err());
    drop(c);
    f.ctl(json!({"op":"account_workflows_release","lane":"profile"}))
        .await;
    let c = f.enrolled().await?;
    assert!(c.account().local_self_profile().await?.is_none());
    assert!(matches!(
        c.local_user_profile(42, 1001).await?,
        LocalUser::Unknown { .. }
    ));
    c.start_foreground_sync().await?;
    timeout(Duration::from_secs(10), async {
        loop {
            if c.account()
                .local_self_profile()
                .await?
                .is_some_and(|p| p.display_name == "Fixture Owner 2")
            {
                break;
            }
            sleep(Duration::from_millis(10)).await;
        }
        anyhow::Ok(())
    })
    .await??;
    c.stop().await;
    f.close().await;
    Ok(())
}
