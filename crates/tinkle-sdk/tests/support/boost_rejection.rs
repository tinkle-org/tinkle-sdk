use super::*;
use rusqlite::Connection;
use std::time::Duration;

async fn retry(client: &Client) -> Result<(), SendError> {
    client
        .change_boost_assignment(42, 8, Assignment::Target(CHANNEL))
        .await
}

fn retained(sql: &Connection, principal: &str, id: &str, body: &[u8]) {
    let found: bool = sql
        .query_row(
            "SELECT EXISTS(SELECT 1 FROM community_intent_v1 JOIN boost_origin_v1
             USING(principal,source,slot) WHERE principal=? AND slot='boost' AND uuid=? AND body=?
             AND channel=0 AND room=17 AND expires=4102444800)",
            (principal, id, body),
            |r| r.get(0),
        )
        .unwrap();
    assert!(found, "exact intent or original group missing");
    let repairs: i64 = sql
        .query_row("SELECT count(*) FROM boost_repair_v1", [], |r| r.get(0))
        .unwrap();
    assert_eq!(repairs, 0);
}

// Also used against the published descriptor, which cannot construct field 4.
fn stale(id: &str, revision: u8) -> Vec<u8> {
    assert_eq!(id.len(), 36);
    assert!(revision < 128);
    [&[0x22, 40, 0x0a, 36][..], id.as_bytes(), &[0x10, revision]].concat()
}

#[cfg(tinkle_boost_rejection)]
fn other_id(id: &str) -> String {
    let mut other = id.to_owned();
    other.replace_range(..1, if id.starts_with('0') { "1" } else { "0" });
    other
}

#[cfg(tinkle_boost_rejection)]
async fn fixture(mode: &str, request: &[u8]) -> Vec<u8> {
    use std::process::Stdio;
    use tokio::io::AsyncWriteExt;

    let codec =
        std::env::var_os("TINKLE_BOOST_FIXTURE").expect("candidate requires TINKLE_BOOST_FIXTURE");
    let mut child = tokio::process::Command::new(codec)
        .arg(mode)
        .stdin(Stdio::piped())
        .stdout(Stdio::piped())
        .stderr(Stdio::null())
        .kill_on_drop(true)
        .spawn()
        .unwrap();
    child
        .stdin
        .take()
        .unwrap()
        .write_all(request)
        .await
        .unwrap();
    let output = child.wait_with_output().await.unwrap();
    assert!(output.status.success(), "boost codec failed: {mode}");
    output.stdout
}

async fn exchange(
    client: &Client,
    calls: &mut Calls,
    body: &[u8],
    response: Vec<u8>,
) -> Result<(), SendError> {
    let (result, ()) = tokio::join!(
        retry(client),
        respond(
            calls,
            boostsservice::APPLY_BOOSTS,
            body,
            Outcome::Payload(response)
        )
    );
    assert!(calls.is_empty());
    result
}

#[tokio::test]
async fn stale_first_execution_after_lost_move_is_pin_gated() {
    tokio::time::timeout(Duration::from_secs(20), async {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("boost.sqlite");
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let (client, host, mut calls) = connect(&listener, &path).await;
        let (lost, (id, body)) = tokio::join!(retry(&client), async {
            preflight(&mut calls).await;
            let (sent, _withheld) = calls.recv().await.unwrap();
            assert_eq!(sent.method, boostsservice::APPLY_BOOSTS);
            let request = p::ApplyBoostsRequest::decode(sent.payload.as_slice()).unwrap();
            assert!(tinkle_sdk_schema::sync::session_id(&request.request_id));
            assert_eq!(request.expected_revision, 8);
            assert_eq!(request.assignment, Some(Assignment::Target(CHANNEL)));
            retained(&Connection::open(&path).unwrap(), "user:42", &request.request_id, &sent.payload);
            host.close().await;
            (request.request_id, sent.payload)
        });
        assert!(matches!(lost, Err(SendError::Rpc(e)) if e.is_unknown_outcome()));
        client.close().await;
        drop(client);
        assert!(calls.is_empty());

        let (client, host, mut calls) = connect(&listener, &path).await;
        let sql = Connection::open(&path).unwrap();
        client.account().get_sessions().await.unwrap();
        assert!(calls.is_empty(), "automatic retry on reopen");
        retained(&sql, "user:42", &id, &body);
        let rejection = stale(&id, 8);
        let Outcome::Payload(mut mixed) = receipt(assigned(9, CHANNEL)) else { unreachable!() };
        mixed.extend_from_slice(&rejection);
        // Even an otherwise valid acceptance must not hide an unknown/conflicting outcome.
        assert!(matches!(exchange(&client, &mut calls, &body, mixed).await,
            Err(SendError::Rpc(TinkleError::Codec(_)))));
        retained(&sql, "user:42", &id, &body);

        #[cfg(not(tinkle_boost_rejection))]
        {
            assert!(matches!(exchange(&client, &mut calls, &body, rejection).await,
                Err(SendError::Rpc(TinkleError::Codec(_)))));
            retained(&sql, "user:42", &id, &body);
        }
        #[cfg(tinkle_boost_rejection)]
        {
            let reject = fixture("reject", &body).await;
            let response = p::ApplyBoostsResponse::decode(reject.as_slice()).unwrap();
            assert!(response == p::ApplyBoostsResponse::decode(rejection.as_slice()).unwrap());
            assert!(response.stale_first_execution == Some(p::ApplyBoostsStaleFirstExecution {
                request_id: id.clone(),
                expected_revision: 8,
            }));
            invalid_rejections(&client, &mut calls, &sql, &id, &body, &rejection).await;
            cancelled_settlement(&client, &mut calls, &sql, &body, &reject).await;
            retained(&sql, "user:42", &id, &body);

            sql.execute_batch(
                "CREATE TRIGGER interrupt AFTER DELETE ON boost_origin_v1
                 BEGIN SELECT RAISE(ABORT,'interrupted cascade'); END;"
            ).unwrap();
            assert!(matches!(exchange(&client, &mut calls, &body, reject.clone()).await,
                Err(SendError::Storage)));
            sql.execute_batch("DROP TRIGGER interrupt").unwrap();
            retained(&sql, "user:42", &id, &body);

            // An identical operation under another owner is not ours to retire.
            sql.execute_batch(
                "INSERT INTO community_intent_v1 SELECT 'user:71',source,slot,uuid,body FROM community_intent_v1;
                 INSERT INTO boost_origin_v1 SELECT 'user:71',source,slot,channel,room,expires FROM boost_origin_v1;"
            ).unwrap();
            assert!(matches!(exchange(&client, &mut calls, &body, reject).await,
                Err(SendError::Conflict)));
            retired(&sql);
            retained(&sql, "user:71", &id, &body);
            client.account().get_sessions().await.unwrap();
            assert!(calls.is_empty(), "automatic retry after rejection");
            fresh_move(&client, &mut calls, &sql, &id).await;
        }
        client.close().await;
        host.close().await;
        assert!(calls.is_empty());
    }).await.unwrap();
}

#[cfg(tinkle_boost_rejection)]
async fn invalid_rejections(
    client: &Client,
    calls: &mut Calls,
    sql: &Connection,
    id: &str,
    body: &[u8],
    reject: &[u8],
) {
    let mut duplicate_revision = reject.to_vec();
    duplicate_revision[1] += 2;
    duplicate_revision.extend([0x10, 8]);
    let mut duplicate_uuid = reject.to_vec();
    duplicate_uuid[1] += 38;
    duplicate_uuid.extend_from_slice(&reject[2..40]);
    let update = p::ApplyBoostsResponse {
        updates: vec![p::Update {
            change: Some(p::update::Change::MyBoostsChanged(p::MyBoostsChanged {
                revision: 9,
            })),
        }],
        ..Default::default()
    }
    .encode_to_vec();
    let inventory = p::ApplyBoostsResponse {
        my_boosts: Some(assigned(9, CHANNEL)),
        ..Default::default()
    }
    .encode_to_vec();
    for (case, bytes) in [
        ("wrong UUID", stale(&other_id(id), 8)),
        ("wrong revision", stale(id, 9)),
        ("zero revision", stale(id, 0)),
        ("empty rejection", vec![0x22, 0]),
        ("missing UUID", vec![0x22, 2, 0x10, 8]),
        ("duplicate rejection", [reject, reject].concat()),
        ("duplicate UUID", duplicate_uuid),
        ("duplicate revision", duplicate_revision),
        ("explicit accepted zero", [reject, &[0x08, 0]].concat()),
        ("accepted revision", [reject, &[0x08, 9]].concat()),
        ("inventory", [reject, &inventory].concat()),
        ("valid update", [reject, &update].concat()),
        ("scalar update tag", [reject, &[0x18, 1]].concat()),
        ("undecodable update", [reject, &[0x1a, 1, 0xff]].concat()),
    ] {
        let result = exchange(client, calls, body, bytes).await;
        assert!(
            matches!(result, Err(SendError::Rpc(TinkleError::Codec(_)))),
            "{case}"
        );
        retained(sql, "user:42", id, body);
    }
}

#[cfg(tinkle_boost_rejection)]
async fn cancelled_settlement(
    client: &Client,
    calls: &mut Calls,
    sql: &Connection,
    body: &[u8],
    reject: &[u8],
) {
    let db = client.sqlite_storage().unwrap();
    let mut work = Box::pin(retry(client));
    let (sent, reply) = tokio::select! {
        _ = &mut work => panic!("retry completed before dispatch"),
        call = calls.recv() => call.unwrap(),
    };
    assert_eq!(sent.method, boostsservice::APPLY_BOOSTS);
    assert!(sent.payload == body);
    sql.execute_batch("BEGIN IMMEDIATE").unwrap();
    assert!(reply.send(Outcome::Payload(reject.to_vec())).is_ok());
    // A receipt read alone can occupy SQLite. Settlement also excludes a
    // same-connection connect() probe until the blocking writer has drained.
    let probe = loop {
        assert!(futures_util::poll!(&mut work).is_pending());
        tokio::task::yield_now().await;
        if db
            .try_capture_live_message_scope("user:42")
            .unwrap()
            .is_none()
        {
            let mut probe = Box::pin(client.connect());
            if futures_util::poll!(&mut probe).is_pending() {
                break probe;
            }
        }
    };
    drop(work);
    sql.execute_batch("ROLLBACK").unwrap();
    probe.await.unwrap();
    assert!(calls.is_empty());
}

#[cfg(tinkle_boost_rejection)]
fn retired(sql: &Connection) {
    let rows: (i64, i64) = sql
        .query_row(
            "SELECT (SELECT count(*) FROM community_intent_v1 WHERE principal='user:42'),
                    (SELECT count(*) FROM boost_origin_v1 WHERE principal='user:42')",
            [],
            |r| Ok((r.get(0)?, r.get(1)?)),
        )
        .unwrap();
    assert_eq!(rows, (0, 0));
}

#[cfg(tinkle_boost_rejection)]
async fn fresh_move(client: &Client, calls: &mut Calls, sql: &Connection, rejected: &str) {
    let current = inventory(client, calls, assigned(9, GROUP)).await;
    let (result, id) = tokio::join!(
        client.change_boost_assignment(42, current.revision, Assignment::Target(CHANNEL)),
        async {
            let before = p::GetMyBoostsResponse {
                my_boosts: Some(current),
            };
            respond(
                calls,
                boostsservice::GET_MY_BOOSTS,
                &[],
                Outcome::Payload(before.encode_to_vec()),
            )
            .await;
            let (sent, reply) = calls.recv().await.unwrap();
            assert_eq!(sent.method, boostsservice::APPLY_BOOSTS);
            let request = p::ApplyBoostsRequest::decode(sent.payload.as_slice()).unwrap();
            assert!(tinkle_sdk_schema::sync::session_id(&request.request_id));
            assert!(request.request_id != rejected);
            assert_eq!(request.expected_revision, 9);
            assert_eq!(request.assignment, Some(Assignment::Target(CHANNEL)));
            retained(sql, "user:42", &request.request_id, &sent.payload);
            let accept = fixture("accept", &sent.payload).await;
            let response = p::ApplyBoostsResponse::decode(accept.as_slice()).unwrap();
            assert_eq!(response.accepted_revision, 10);
            assert_eq!(response.my_boosts, Some(assigned(10, CHANNEL)));
            assert!(response.stale_first_execution.is_none());
            assert!(reply.send(Outcome::Payload(accept)).is_ok());
            request.request_id
        }
    );
    result.unwrap();
    retired(sql);
    let repairs: (i64, i64, i64) = sql
        .query_row(
            "SELECT count(*), sum(principal='user:42' AND uuid=?1 AND room=17 AND channel=0),
                              sum(principal='user:42' AND uuid=?1 AND room=17 AND channel=1)
             FROM boost_repair_v1",
            [&id],
            |r| Ok((r.get(0)?, r.get(1)?, r.get(2)?)),
        )
        .unwrap();
    assert_eq!(repairs, (2, 1, 1));
    assert!(calls.is_empty());
}

#[cfg(tinkle_boost_rejection)]
#[tokio::test]
async fn stale_reply_cannot_retire_a_changed_key_or_body() {
    tokio::time::timeout(Duration::from_secs(10), async {
        for replace_key in [false, true] {
            let dir = tempfile::tempdir().unwrap();
            let path = dir.path().join("boost.sqlite");
            let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
            let (client, host, mut calls) = connect(&listener, &path).await;
            let sql = Connection::open(&path).unwrap();
            let (result, (id, body)) = tokio::join!(retry(&client), async {
                preflight(&mut calls).await;
                let (sent, reply) = calls.recv().await.unwrap();
                assert_eq!(sent.method, boostsservice::APPLY_BOOSTS);
                let mut request = p::ApplyBoostsRequest::decode(sent.payload.as_slice()).unwrap();
                let reject = fixture("reject", &sent.payload).await;
                retained(&sql, "user:42", &request.request_id, &sent.payload);
                // Change only one column after dispatch to exercise each comparison independently.
                let replacement = if replace_key {
                    (other_id(&request.request_id), sent.payload)
                } else {
                    request.assignment = Some(Assignment::Release(()));
                    let body = request.encode_to_vec();
                    (request.request_id, body)
                };
                assert_eq!(sql.execute(
                    "UPDATE community_intent_v1 SET uuid=?,body=? WHERE principal='user:42' AND slot='boost'",
                    (&replacement.0, &replacement.1),
                ).unwrap(), 1);
                assert!(reply.send(Outcome::Payload(reject)).is_ok());
                replacement
            });
            retained(&sql, "user:42", &id, &body);
            client.close().await;
            host.close().await;
            assert!(calls.is_empty());
            assert!(matches!(result, Err(SendError::ScopeChanged | SendError::Storage)),
                "failed journal comparison must not confirm stale rejection");
        }
    }).await.unwrap();
}
