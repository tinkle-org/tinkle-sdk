//! Count synthetic traffic at the encrypted peer, not just at SDK call sites.
use super::*;
use crate::session_review_tests::support;
use std::sync::Mutex;
use syntra_core::{
    proto::{frame, Frame, RpcResult},
    secure_channel,
};
use tinkle_sdk_schema::methods::{
    accountservice, connectionservice, helpservice, messagesservice as rpc,
};

#[path = "foreground_traffic/offline.rs"]
mod offline;

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Cause {
    Initial,
    Restart,
    Screen,
    Demand,
    Resume,
    Reconnect,
    Hint,
    AfterHint,
    Fallback,
}

struct Traffic {
    cause: Cause,
    calls: Vec<(Cause, &'static str, Option<i64>)>,
    inventory: Vec<(Cause, String)>,
}

impl Traffic {
    fn record(&mut self, method: &'static str, target: Option<i64>) {
        assert!(self.calls.len() < 64);
        self.calls.push((self.cause, method, target));
    }

    fn reply(&mut self, method: &str, body: &[u8]) -> Vec<u8> {
        if let Some(bytes) = benefits_tests::empty_inventory_reply(method, body) {
            self.inventory.push((self.cause, method.to_owned()));
            return bytes;
        }
        let target = Some(parse_target_key("target:room:7").unwrap());
        let head = || p::Message {
            target,
            message_id: 17,
            from_id: 42,
            accept_seq: Some(1),
            date: Some(prost_types::Timestamp {
                seconds: 42,
                nanos: 0,
            }),
            body_revision: Some(1),
            message: "room".into(),
            ..Default::default()
        };
        match method {
            accountservice::GET_SESSIONS
            | helpservice::GET_CONFIG
            | helpservice::GET_APP_CONFIG => vec![],
            connectionservice::KEEP_ALIVE => p::KeepAliveResponse {
                sequence: p::KeepAliveRequest::decode(body).unwrap().sequence,
            }
            .encode_to_vec(),
            GET_UPDATE_STATE => {
                self.record(GET_UPDATE_STATE, None);
                p::GetUpdateStateResponse {
                    state: Some(state(b"cut")),
                }
                .encode_to_vec()
            }
            LIST_UPDATES => {
                let request = p::ListUpdatesRequest::decode(body).unwrap();
                let after = if self.cause == Cause::Initial {
                    b"cut".as_slice()
                } else {
                    b"covered"
                };
                assert!(request.after_checkpoint.as_ref() == after);
                self.record(LIST_UPDATES, None);
                p::ListUpdatesResponse {
                    result: Some(p::list_updates_response::Result::CaughtUp(state(
                        b"covered",
                    ))),
                }
                .encode_to_vec()
            }
            rpc::GET_DIALOGS => {
                self.record(rpc::GET_DIALOGS, None);
                p::GetDialogsResponse {
                    dialogs: vec![p::Dialog {
                        target,
                        top_message: 17,
                        ..Default::default()
                    }],
                    messages: vec![head()],
                    ..Default::default()
                }
                .encode_to_vec()
            }
            rpc::LIST_MESSAGE_CHANGES => {
                assert_eq!(
                    p::ListMessageChangesRequest::decode(body).unwrap().target,
                    target
                );
                self.record(rpc::LIST_MESSAGE_CHANGES, Some(7));
                p::ListMessageChangesResponse {
                    last_accept_seq: 2,
                    changes: vec![],
                    more_available: Some(false),
                }
                .encode_to_vec()
            }
            rpc::GET_HISTORY => {
                assert_eq!(p::GetHistoryRequest::decode(body).unwrap().target, target);
                self.record(rpc::GET_HISTORY, Some(7));
                p::GetHistoryResponse {
                    count: 1,
                    more_available: Some(false),
                    messages: vec![head()],
                    ..Default::default()
                }
                .encode_to_vec()
            }
            _ => panic!("unexpected foreground RPC: {method}"),
        }
    }
}

// Wait for an actual new poll AND the corresponding public completion, not a
// stale CaughtUp value on the socket that is being replaced.
async fn settled(client: &Client, traffic: &Mutex<Traffic>, cause: Cause) {
    timeout(Duration::from_secs(15), async {
        loop {
            let polled = traffic
                .lock()
                .unwrap()
                .calls
                .contains(&(cause, LIST_UPDATES, None));
            if polled && client.cloud_sync_status().await == Status::CaughtUp {
                break;
            }
            sleep(Duration::from_millis(10)).await;
        }
    })
    .await
    .unwrap_or_else(|_| panic!("not settled: {cause:?} {:?}", traffic.lock().unwrap().calls));
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn covered_supervisor_skips_routine_reads_but_repairs_a_new_dialog_hint() {
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let cfg = support::config(listener.local_addr().unwrap());
    let traffic = Arc::new(Mutex::new(Traffic {
        cause: Cause::Initial,
        calls: vec![],
        inventory: vec![],
    }));
    let records = traffic.clone();
    let (tx, mut hosts) = tokio::sync::mpsc::channel(4);
    let server = tokio::spawn(async move {
        for socket in 1..=4 {
            let mut security = support::server_security();
            security.mode = secure_channel::Mode::Returning;
            security.store = Some(Arc::new(own_dialog_tests::Keys));
            let log = records.clone();
            let host = support::accept_with_security(
                listener.accept().await.unwrap().0,
                security,
                move |r, _| {
                    let mut trace = log.lock().unwrap();
                    if r.method == LIST_UPDATES {
                        let expected = match trace.cause {
                            Cause::Initial => 1,
                            Cause::Restart | Cause::Demand => 2,
                            Cause::Resume => 3,
                            Cause::Reconnect | Cause::Hint | Cause::AfterHint => 4,
                            Cause::Screen | Cause::Fallback => panic!("unexpected recipient poll"),
                        };
                        assert_eq!(socket, expected);
                    }
                    let payload = trace.reply(&r.method, &r.payload);
                    async move {
                        Frame {
                            body: Some(frame::Body::Result(RpcResult {
                                outcome: Some(Outcome::Payload(payload)),
                            })),
                            ..Default::default()
                        }
                    }
                },
            )
            .await
            .unwrap();
            tx.send(host).await.unwrap();
        }
    });
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("covered.sqlite");
    let open = || {
        let db = Arc::new(Storage::open(path.to_str().unwrap()).unwrap());
        own_dialog_tests::client(cfg.clone(), db, 8)
    };
    let c = open();
    c.set_principal_user_id(42).await;
    c.start_cloud(Mode::Incremental).await.unwrap();
    settled(&c, &traffic, Cause::Initial).await;
    c.close().await;
    drop(c);
    hosts.recv().await.unwrap().close().await;

    traffic.lock().unwrap().cause = Cause::Restart;
    let c = open();
    c.set_principal_user_id(42).await;
    c.start_cloud(Mode::Incremental).await.unwrap();
    settled(&c, &traffic, Cause::Restart).await;
    traffic.lock().unwrap().cause = Cause::Screen;
    let before_reads = traffic.lock().unwrap().calls.len();
    assert_eq!(c.local_dialogs(42, 10).await.unwrap().len(), 1);
    for (id, count) in [(7, 1), (8, 0)] {
        let rows = c
            .local_history(42, format!("target:room:{id}"), 10)
            .await
            .unwrap();
        assert_eq!(rows.len(), count);
    }
    assert_eq!(traffic.lock().unwrap().calls.len(), before_reads);
    assert_eq!(c.cloud_sync_status().await, Status::CaughtUp);
    traffic.lock().unwrap().cause = Cause::Demand;
    c.request_sync(42).await.unwrap();
    settled(&c, &traffic, Cause::Demand).await;
    c.suspend().await;
    hosts.recv().await.unwrap().close().await;
    traffic.lock().unwrap().cause = Cause::Resume;
    c.resume().await;
    settled(&c, &traffic, Cause::Resume).await;
    traffic.lock().unwrap().cause = Cause::Reconnect;
    hosts.recv().await.unwrap().close().await;
    settled(&c, &traffic, Cause::Reconnect).await;
    traffic.lock().unwrap().cause = Cause::Hint;
    c.session_generation().unwrap().dialogs.hint(&[]);
    settled(&c, &traffic, Cause::Hint).await;
    traffic.lock().unwrap().cause = Cause::AfterHint;
    c.request_sync(42).await.unwrap();
    settled(&c, &traffic, Cause::AfterHint).await;
    traffic.lock().unwrap().cause = Cause::Fallback;
    c.foreground_sync.send_replace(Mode::Scan);
    c.request_sync(42).await.unwrap();
    timeout(PAGE_TIME, async {
        loop {
            let scanned = traffic.lock().unwrap().calls.contains(&(
                Cause::Fallback,
                rpc::GET_HISTORY,
                Some(7),
            ));
            if scanned && c.cloud_sync_status().await == Status::CaughtUp {
                break;
            }
            sleep(Duration::from_millis(10)).await;
        }
    })
    .await
    .unwrap();
    c.close().await;
    server.await.unwrap();
    hosts.recv().await.unwrap().close().await;
    let log = traffic.lock().unwrap();
    // The independent inventory worker may also read on connection changes.
    // Count this traffic separately from dialog/history recovery.
    for method in [
        tinkle_sdk_schema::methods::paymentsservice::GET_MY_ENTITLEMENTS,
        tinkle_sdk_schema::methods::boostsservice::GET_MY_BOOSTS,
    ] {
        assert!(log
            .inventory
            .iter()
            .any(|(cause, path)| *cause == Cause::Initial && path == method));
    }
    for cause in [
        Cause::Restart,
        Cause::Screen,
        Cause::Demand,
        Cause::Resume,
        Cause::Reconnect,
        Cause::AfterHint,
    ] {
        let calls: Vec<_> = log.calls.iter().filter(|x| x.0 == cause).collect();
        assert!(calls.iter().all(|x| x.1 == LIST_UPDATES), "{calls:?}");
    }
    for method in [
        GET_UPDATE_STATE,
        rpc::GET_DIALOGS,
        rpc::GET_HISTORY,
        rpc::LIST_MESSAGE_CHANGES,
    ] {
        assert_eq!(
            log.calls
                .iter()
                .filter(|x| x.0 == Cause::Initial && x.1 == method)
                .count(),
            1
        );
    }
    assert!(log.calls.contains(&(Cause::Hint, rpc::GET_DIALOGS, None)));
    assert!(log
        .calls
        .contains(&(Cause::Fallback, rpc::GET_DIALOGS, None)));
    assert!(!log.calls.contains(&(Cause::Fallback, LIST_UPDATES, None)));
    assert!(!log
        .calls
        .contains(&(Cause::Fallback, GET_UPDATE_STATE, None)));
}
