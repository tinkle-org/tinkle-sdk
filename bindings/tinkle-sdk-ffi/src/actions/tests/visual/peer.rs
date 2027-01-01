use super::*;
use std::{future::Future, time::Duration};
use syntra_core::{
    proto::{frame, rpc_result::Outcome, Frame, RpcError, RpcRequest, RpcResult},
    secure_channel::{self, Mode, Secret32},
    ErrorCode,
};
use tinkle_sdk_schema::methods;
use tokio::sync::{mpsc, oneshot};

#[allow(dead_code)]
#[path = "../../../../../../crates/tinkle-sdk/tests/support/mod.rs"]
mod support;

struct Keys;
impl secure_channel::KeyStore for Keys {
    fn lookup(&self, _: &secure_channel::Context) -> Result<Secret32, secure_channel::Error> {
        Ok(Secret32::new([9; 32]))
    }
}

type Call = (RpcRequest, oneshot::Sender<Outcome>);

#[derive(Clone, Copy, Debug)]
pub(crate) enum Case {
    Commit,
    CancelPending,
    DropWaiter,
    Denied,
    Unavailable,
    Malformed,
}

impl Case {
    pub(crate) fn check_failure(self, job: &FfiOutgoingJob) {
        assert!(matches!(job.state, FfiOutgoingState::ActionUnconfirmed));
        assert!(job.response.is_empty());
        let outcome = job.last_outcome.as_ref().unwrap();
        assert!(outcome.unknown_outcome);
        let expected = match self {
            Self::Denied => ErrorCode::PermissionDenied,
            Self::Unavailable => ErrorCode::Unavailable,
            Self::Malformed => ErrorCode::DataLoss,
            _ => unreachable!(),
        };
        assert_eq!(outcome.code, expected as i32);
    }
}

pub(crate) struct Peer {
    host: syntra_net::tcp::HostHandle,
    calls: mpsc::Receiver<Call>,
}

pub(crate) async fn bounded<T>(work: impl Future<Output = T>) -> T {
    tokio::time::timeout(Duration::from_secs(10), work)
        .await
        .expect("encrypted exchange stalled")
}

pub(crate) fn failure(code: ErrorCode) -> Outcome {
    Outcome::Error(RpcError {
        code: code as i32,
        message: "private diagnostic".into(),
    })
}

impl Peer {
    pub(crate) async fn connect() -> (Arc<TinkleClient>, Self) {
        Self::with_storage(crate::sqlite::SqliteStorage::open_in_memory().unwrap()).await
    }

    pub(crate) async fn with_storage(
        storage: Arc<crate::sqlite::SqliteStorage>,
    ) -> (Arc<TinkleClient>, Self) {
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let trust = support::trust();
        let client = admit(
            stored_client(listener.local_addr().unwrap().port(), &trust, storage),
            trust,
        )
        .await;
        let mut security = support::server_security();
        security.mode = Mode::Returning;
        security.store = Some(Arc::new(Keys));
        let (tx, calls) = mpsc::channel::<Call>(2);
        let accept = async {
            let stream = listener.accept().await.unwrap().0;
            support::accept_with_security(stream, security, move |request, _| {
                let tx = tx.clone();
                async move {
                    let outcome = match request.method.as_str() {
                        methods::accountservice::GET_SESSIONS => Outcome::Payload(vec![]),
                        methods::connectionservice::KEEP_ALIVE => Outcome::Payload(
                            p::KeepAliveResponse {
                                sequence: p::KeepAliveRequest::decode(request.payload.as_slice())
                                    .unwrap()
                                    .sequence,
                            }
                            .encode_to_vec(),
                        ),
                        _ => {
                            let (reply, rx) = oneshot::channel();
                            tx.send((request, reply)).await.unwrap();
                            rx.await.unwrap_or_else(|_| failure(ErrorCode::Unavailable))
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
            })
            .await
            .unwrap()
        };
        let (result, host) = tokio::join!(client.connect(), accept);
        result.unwrap();
        (client, Self { host, calls })
    }

    pub(crate) async fn hold(&mut self, attempt: impl Future) -> Call {
        tokio::select! {
            call = self.calls.recv() => call.expect("peer closed"),
            _ = attempt => panic!("operation returned before peer reply"),
        }
    }

    pub(crate) async fn close(self, client: &TinkleClient) {
        client.core_client().close().await;
        self.host.close().await;
        assert!(self.calls.is_empty(), "unexpected extra RPC");
    }
}
