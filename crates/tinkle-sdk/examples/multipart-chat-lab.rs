//! Ordered loopback peer for the packaged Swift multipart/chat functional gate.
#[allow(dead_code)]
#[path = "support/mobile_acceptance.rs"]
mod mobile_acceptance;
#[allow(dead_code)]
#[path = "../tests/support/mod.rs"]
mod support;

use anyhow::{ensure, Result};
use prost::Message as Wire;
use sha2::{Digest, Sha256};
use std::sync::Arc;
use syntra_core::{
    proto::{frame, rpc_result::Outcome, Frame, RpcRequest, RpcResult},
    secure_channel::Mode,
};
use syntra_net::tcp::HostHandle;
use syntra_runtime::HandlerOutcome;
use tinkle_sdk_schema::{
    methods::{
        accountservice::GET_SESSIONS, connectionservice::KEEP_ALIVE, filesservice as f,
        messagesservice as m,
    },
    proto::*,
};
use tokio::io::AsyncReadExt;
use tokio::{
    net::TcpListener,
    sync::{mpsc, oneshot},
};

const PART: usize = 65536;
const SIZE: usize = 2 * PART + 17;
const FILE: i64 = 901;
const MAIN: usize = 1;
const MEDIA: usize = 2;
type Call = (usize, RpcRequest, oneshot::Sender<Vec<u8>>);

async fn accept(
    stream: tokio::net::TcpStream,
    id: usize,
    auth: &mobile_acceptance::Authority,
    tx: &mpsc::Sender<Call>,
) -> Result<HostHandle> {
    let mut security = support::server_security();
    if id != 0 {
        ensure!(auth.active(), "Returning socket before activation");
        security.mode = Mode::Returning;
        security.store = Some(Arc::new(auth.clone()));
    }
    let (mode, auth, tx) = (security.mode, auth.clone(), tx.clone());
    Ok(
        support::accept_with_security(stream, security, move |r, _| {
            let (tx, auth) = (tx.clone(), auth.clone());
            async move {
                if let Some((method, _, _)) = tinkle_sdk_schema::methods::ALL_METHODS
                    .iter()
                    .find(|entry| entry.0 == r.method)
                {
                    eprintln!("socket={id} {method}");
                }
                let bytes = if id == 0
                    || (id == MAIN && matches!(r.method.as_str(), GET_SESSIONS | KEEP_ALIVE))
                {
                    let HandlerOutcome::Payload(bytes) = auth.reply(mode, &r.method, &r.payload)
                    else {
                        panic!("unexpected setup RPC")
                    };
                    bytes
                } else {
                    let (reply, receive) = oneshot::channel();
                    tx.send((id, r, reply)).await.unwrap();
                    receive.await.unwrap_or_default()
                };
                Frame {
                    version: 1,
                    request_id: 1,
                    body: Some(frame::Body::Result(RpcResult {
                        outcome: Some(Outcome::Payload(bytes)),
                    })),
                }
            }
        })
        .await?,
    )
}

struct Script(mpsc::Receiver<Call>);
impl Script {
    async fn next<T: Wire + Default>(
        &mut self,
        id: usize,
        method: &str,
    ) -> Result<(T, oneshot::Sender<Vec<u8>>)> {
        let (actual, r, reply) = self
            .0
            .recv()
            .await
            .ok_or_else(|| anyhow::anyhow!("peer closed"))?;
        ensure!(
            actual == id && r.method == method,
            "expected socket {id} {method}; unexpected RPC on socket {actual}"
        );
        Ok((T::decode(r.payload.as_slice())?, reply))
    }

    async fn chat(&mut self, main: &HostHandle, revision: u64) -> Result<()> {
        let target = Some(Target {
            kind: Some(target::Kind::UserId(71)),
        });
        let hint = SendStatusChanged {
            target,
            idempotency_key: 19,
            revision,
        };
        main.host
            .notify(
                prost_types::Any {
                    type_url: "type.googleapis.com/tinkle.v1.SendStatusChanged".into(),
                    value: hint.encode_to_vec(),
                }
                .encode_to_vec(),
            )
            .await?;
        let (read, reply) = self
            .next::<MarkHistoryReadRequest>(MAIN, m::MARK_HISTORY_READ)
            .await?;
        ensure!(read.target == target && read.max_id == 100 + revision as i64);
        reply
            .send(
                MarkHistoryReadResponse {
                    success: true,
                    ..Default::default()
                }
                .encode_to_vec(),
            )
            .unwrap();
        // Swift sends this acknowledgement only after consuming the exact hint and read receipt.
        let (q, reply) = self.next::<SetTypingRequest>(MAIN, m::SET_TYPING).await?;
        Self::ack_typing(q, reply)
    }

    fn ack_typing(q: SetTypingRequest, reply: oneshot::Sender<Vec<u8>>) -> Result<()> {
        ensure!(q.target.and_then(|t| t.kind) == Some(target::Kind::UserId(71)) && q.action == 1);
        reply
            .send(SetTypingResponse { success: true }.encode_to_vec())
            .unwrap();
        Ok(())
    }

    async fn begin(&mut self, key: &str) -> Result<()> {
        let (q, reply) = self
            .next::<BeginUploadRequest>(MAIN, f::BEGIN_UPLOAD)
            .await?;
        ensure!(q.idempotency_key == key && q.size_bytes == SIZE as i64);
        reply
            .send(
                BeginUploadResponse {
                    upload_id: key.into(),
                    status: UploadStatus::Active as i32,
                    part_size_bytes: Some(PART as i64),
                    max_parallel_parts: Some(1),
                    expires_at: Some(prost_types::Timestamp {
                        seconds: 2_000_000_000,
                        nanos: 0,
                    }),
                    ..Default::default()
                }
                .encode_to_vec(),
            )
            .unwrap();
        let (q, reply) = self
            .next::<GetUploadStatusRequest>(MAIN, f::GET_UPLOAD_STATUS)
            .await?;
        Self::status(key, 0, q, reply)
    }

    fn status(
        key: &str,
        received: i64,
        q: GetUploadStatusRequest,
        reply: oneshot::Sender<Vec<u8>>,
    ) -> Result<()> {
        ensure!(q.upload_id == key);
        reply
            .send(
                GetUploadStatusResponse {
                    status: UploadStatus::Active as i32,
                    size_bytes: SIZE as i64,
                    expires_at: Some(prost_types::Timestamp {
                        seconds: 2_000_000_000,
                        nanos: 0,
                    }),
                    part_size_bytes: Some(PART as i64),
                    received_ranges: if received == 0 {
                        vec![]
                    } else {
                        vec![PartIndexRange {
                            start_index: 0,
                            end_index: received,
                        }]
                    },
                    ..Default::default()
                }
                .encode_to_vec(),
            )
            .unwrap();
        Ok(())
    }

    async fn part(&mut self, key: &str, index: i64) -> Result<(Vec<u8>, oneshot::Sender<Vec<u8>>)> {
        let (q, reply) = self
            .next::<UploadPartRequest>(MEDIA, f::UPLOAD_PART)
            .await?;
        ensure!(
            q.upload_id == key
                && q.part_index == index
                && q.data.len() == if index == 2 { 17 } else { PART }
        );
        ensure!(q.sha256.as_deref() == Some(&Sha256::digest(&q.data)[..]));
        Ok((q.data.to_vec(), reply))
    }
}

async fn scenario(
    listener: &TcpListener,
    auth: &mobile_acceptance::Authority,
    tx: &mpsc::Sender<Call>,
    s: &mut Script,
) -> Result<()> {
    let mut setup = vec![];
    let main = loop {
        let stream = listener.accept().await?.0;
        if auth.active() {
            break accept(stream, MAIN, auth, tx).await?;
        }
        ensure!(setup.len() < 8, "unexpected repeated Bootstrap setup");
        setup.push(accept(stream, 0, auth, tx).await?);
    };
    drop(setup);
    s.begin("roundtrip").await?;
    let media = tokio::select! { stream = listener.accept() => accept(stream?.0, MEDIA, auth, tx).await?, _ = s.0.recv() => anyhow::bail!("expected a separate media socket, got an interactive RPC") };
    let run = async {
        let mut data = vec![];
        for i in 0..3 {
            let (part, reply) = s.part("roundtrip", i).await?;
            data.extend(part);
            if i == 1 {
                s.chat(&main, 1).await?;
            }
            reply
                .send(
                    UploadPartResponse {
                        part_index: i,
                        ..Default::default()
                    }
                    .encode_to_vec(),
                )
                .unwrap();
        }
        let (complete, reply) = s
            .next::<CompleteUploadRequest>(MAIN, f::COMPLETE_UPLOAD)
            .await?;
        let hash = Sha256::digest(&data);
        ensure!(complete.upload_id == "roundtrip" && complete.sha256.as_deref() == Some(&hash[..]));
        let file = Some(FileInfo {
            file_id: FILE,
            size_bytes: SIZE as i64,
            sha256: hash.to_vec().into(),
            ..Default::default()
        });
        reply
            .send(CompleteUploadResponse { file: file.clone() }.encode_to_vec())
            .unwrap();
        let (info, reply) = s.next::<GetFileInfoRequest>(MAIN, f::GET_FILE_INFO).await?;
        ensure!(info.file_id == FILE);
        reply
            .send(
                GetFileInfoResponse {
                    file,
                    max_download_part_bytes: Some(PART as i32),
                }
                .encode_to_vec(),
            )
            .unwrap();
        for (i, chunk) in data.chunks(PART).enumerate() {
            let (q, reply) = s
                .next::<DownloadPartRequest>(MEDIA, f::DOWNLOAD_PART)
                .await?;
            ensure!(
                q.file_id == FILE
                    && q.offset == (i * PART) as i64
                    && (chunk.len() as i32..=PART as i32).contains(&q.limit)
            );
            if i == 1 {
                s.chat(&main, 2).await?;
            }
            reply
                .send(
                    DownloadPartResponse {
                        offset: q.offset,
                        data: chunk.to_vec().into(),
                        eof: i == 2,
                    }
                    .encode_to_vec(),
                )
                .unwrap();
        }
        s.begin("interrupted").await?;
        let (_, first) = s.part("interrupted", 0).await?;
        first
            .send(UploadPartResponse::default().encode_to_vec())
            .unwrap();
        let (_, withheld) = s.part("interrupted", 1).await?;
        media.close().await;
        drop(withheld);
        // If the manager probes, report only part zero. Do not mask a replay by reporting part one committed.
        loop {
            let (id, r, reply) = s.0.recv().await.unwrap();
            ensure!(id == MAIN);
            if r.method == f::GET_UPLOAD_STATUS {
                Script::status(
                    "interrupted",
                    1,
                    GetUploadStatusRequest::decode(r.payload.as_slice())?,
                    reply,
                )?;
            } else {
                ensure!(r.method == m::SET_TYPING, "unexpected RPC after loss");
                Script::ack_typing(SetTypingRequest::decode(r.payload.as_slice())?, reply)?;
                break;
            }
        }
        // Keep observing until the runner has joined the test and its client teardown.
        let mut stdin = tokio::io::stdin();
        tokio::select! { biased; _ = s.0.recv() => anyhow::bail!("extra application RPC after final chat receipt"), end = stdin.read_u8() => ensure!(end? == b'!') }
        Ok(())
    };
    tokio::select! { biased; _ = listener.accept() => anyhow::bail!("unexpected replacement socket"), result = run => result }
}

#[tokio::main]
async fn main() -> Result<()> {
    let listener = TcpListener::bind("127.0.0.1:0").await?;
    println!(
        "{}",
        serde_json::json!({"ports":[listener.local_addr()?.port()],"pin":support::trust().server_public_key})
    );
    let (tx, rx) = mpsc::channel(8);
    scenario(
        &listener,
        &mobile_acceptance::Authority::default(),
        &tx,
        &mut Script(rx),
    )
    .await
}
