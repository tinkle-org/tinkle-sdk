use super::*;
use crate::{ClientConfig, ClientInfo, Enrollment, InMemoryCursorStore, ServerTrust};
use prost::Message;
use syntra_core::secure_channel::{self as sc, Mode, Secret32};
use syntra_runtime::{FnHandler, HandlerOutcome};
use tinkle_sdk_schema::{
    methods::{connectionservice::INIT_CONNECT, filesservice::GET_FILE_INFO},
    proto::{InitConnectRequest, InitConnectResponse},
};
use tokio::{net::TcpListener, sync::Notify, time::timeout};

struct Keys;
impl sc::KeyStore for Keys {
    fn lookup(&self, _: &sc::Context) -> Result<Secret32, sc::Error> {
        Ok(Secret32::new([9; 32]))
    }
}

struct Peer {
    listener: TcpListener,
    security: sc::ServerConfig,
    upload_entered: Arc<Notify>,
}

impl Peer {
    async fn new(mode: Mode) -> (Client, Self) {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let (private_key, pin) = sc::generate_server_key().unwrap();
        let trust = ServerTrust {
            server_public_key: pin,
            server_key_id: 7,
            scope: "media-lane".into(),
        };
        let security = sc::ServerConfig {
            mode,
            carrier: sc::Carrier::Tcp,
            server_key_id: 7,
            scope: b"media-lane".to_vec(),
            private_key,
            store: Some(Arc::new(Keys)),
        };
        let source = if mode == Mode::Returning {
            TrustSource::Returning {
                trust,
                enrollment: Enrollment::new([9; 32], [8; 8], 1).unwrap(),
            }
        } else {
            TrustSource::Bootstrap(trust)
        };
        let info = ClientInfo::new(
            "fixture".into(),
            "test".into(),
            "1".into(),
            "1".into(),
            "1".into(),
            Default::default(),
        )
        .unwrap();
        let mut config = ClientConfig::new("127.0.0.1", info);
        // Select the fallback on the initial dial. All media handshakes must use its peer.
        let unused = TcpListener::bind("127.0.0.1:0").await.unwrap();
        config.primary_port = unused.local_addr().unwrap().port();
        config.fallback_port = Some(listener.local_addr().unwrap().port());
        (
            Client::new(config, source, InMemoryCursorStore::new()),
            Self {
                listener,
                security,
                upload_entered: Arc::default(),
            },
        )
    }

    async fn accept(&self, label: u8) -> syntra_net::tcp::HostHandle {
        let (stream, _) = self.listener.accept().await.unwrap();
        let entered = self.upload_entered.clone();
        let handler = Arc::new(FnHandler(
            move |method: String, bytes: Vec<u8>, token: syntra_runtime::CancelToken| {
                let entered = entered.clone();
                async move {
                    let wrapped = method == INIT_CONNECT;
                    let (method, bytes) = if wrapped {
                        let init = InitConnectRequest::decode(bytes.as_slice()).unwrap();
                        assert!(init.client.is_some());
                        (init.method, init.payload.to_vec())
                    } else {
                        (method, bytes)
                    };
                    if method == UPLOAD_PART && bytes == b"stall" {
                        entered.notify_one();
                        token.cancelled().await;
                    }
                    let payload = if is_part(&method) || method == GET_FILE_INFO {
                        vec![label, wrapped as u8]
                    } else {
                        vec![]
                    };
                    HandlerOutcome::Payload(if wrapped {
                        InitConnectResponse {
                            payload: payload.into(),
                        }
                        .encode_to_vec()
                    } else {
                        payload
                    })
                }
            },
        ));
        let factory: Arc<dyn syntra_net::AuthenticatorFactory> = Arc::new(
            |_: &sc::VerifiedIdentity| -> Result<Arc<dyn syntra_runtime::Authenticator>, _> {
                Ok(Arc::new(syntra_runtime::AllowAnonymous))
            },
        );
        syntra_net::tcp::accept_stream(
            stream,
            &self.security,
            factory,
            handler,
            Default::default(),
            Default::default(),
        )
        .await
        .unwrap()
    }
}

#[tokio::test]
async fn stalled_mutation_does_not_block_interactive_or_follow_media_replacement() {
    timeout(Duration::from_secs(5), async {
        let (client, peer) = Peer::new(Mode::Returning).await;
        let (connected, main) = tokio::join!(client.connect(), peer.accept(1));
        connected.unwrap();
        let transfer = client.clone().with_transfer_pin();
        let (first, media) = tokio::join!(transfer.call_raw(DOWNLOAD_PART, vec![], 2000), peer.accept(2));
        assert_eq!(first.unwrap(), [2, 1]); // independently wrapped first RPC
        let upload = transfer.call_raw(UPLOAD_PART, b"stall".to_vec(), 2000);
        tokio::pin!(upload);
        tokio::select! { _ = peer.upload_entered.notified() => {}, r = &mut upload => panic!("unexpected result: {r:?}") }
        assert_eq!(client.call_raw(GET_FILE_INFO, vec![], 1000).await.unwrap()[0], 1);
        media.close().await;
        assert!(upload.await.is_err());
        // No retry/dial by the old transfer, even after another operation opens a new lane.
        let (next, replacement) = tokio::join!(client.call_raw(DOWNLOAD_PART, vec![], 2000), peer.accept(3));
        assert_eq!(next.unwrap(), [3, 1]);
        assert!(transfer.call_raw(DOWNLOAD_PART, vec![], 500).await.is_err());
        assert_eq!(client.call_raw(UPLOAD_PART, vec![], 1000).await.unwrap(), [3, 0]);
        client.close().await;
        while !main.is_closed() || !replacement.is_closed() { tokio::task::yield_now().await; }
    }).await.unwrap();
}

#[tokio::test]
async fn bootstrap_parts_stay_on_original_connection() {
    timeout(Duration::from_secs(3), async {
        let (client, peer) = Peer::new(Mode::Bootstrap).await;
        let (connected, _main) = tokio::join!(client.connect(), peer.accept(1));
        connected.unwrap();
        assert_eq!(
            client.call_raw(UPLOAD_PART, vec![], 1000).await.unwrap(),
            [1, 1]
        );
        assert_eq!(
            client.call_raw(DOWNLOAD_PART, vec![], 1000).await.unwrap(),
            [1, 0]
        );
        client.close().await;
    })
    .await
    .unwrap();
}

#[tokio::test]
async fn signout_and_teardown_do_not_wait_for_unpolled_cold_part() {
    timeout(Duration::from_secs(3), async {
        let (client, peer) = Peer::new(Mode::Returning).await;
        let (connected, _main) = tokio::join!(client.connect(), peer.accept(1));
        connected.unwrap();
        let part = client.call_raw(UPLOAD_PART, vec![], 30_000);
        tokio::pin!(part);
        let (_stalled_socket, _) = tokio::select! { res = peer.listener.accept() => res.unwrap(), r = &mut part => panic!("unexpected result: {r:?}") };
        client.begin_signed_out(crate::SessionSignOutReason::SelfLogout);
        client.close().await;
        assert!(matches!(part.await, Err(TinkleError::SignedOut)));
        assert!(matches!(client.call_raw(DOWNLOAD_PART, vec![], 1000).await, Err(TinkleError::SignedOut)));
    }).await.unwrap();
}
