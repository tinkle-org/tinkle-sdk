use super::{reply, support};
use prost::Message;
use std::sync::{
    atomic::{AtomicBool, Ordering},
    Arc,
};
use syntra_core::{
    proto::{frame, rpc_result::Outcome, Frame, RpcError, RpcRequest, RpcResult},
    ErrorCode,
};
use tinkle_sdk::{sha256, Client, Storage, UploadParams};
use tinkle_sdk_schema::proto as p;

const PART: i64 = 65536;
const OWNER: &str = "user:42";

async fn fixture(
    handle_rpc: impl Fn(RpcRequest) -> Frame + Send + Sync + 'static,
) -> (Client, Arc<Storage>, tokio::task::JoinHandle<()>) {
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let config = support::config(listener.local_addr().unwrap());
    let server = tokio::spawn(async move {
        let (stream, _) = listener.accept().await.unwrap();
        let handle = support::accept(stream, move |request, _| {
            std::future::ready(handle_rpc(request))
        })
        .await
        .unwrap();
        while !handle.is_closed() {
            tokio::time::sleep(std::time::Duration::from_millis(5)).await;
        }
        handle.close().await;
    });
    let storage = Arc::new(Storage::open_in_memory().unwrap());
    let client = Client::new_sqlite(config, support::source(), storage.clone());
    client.set_principal_user_id(42).await;
    client.connect().await.unwrap();
    (client, storage, server)
}

fn expires_at() -> Option<prost_types::Timestamp> {
    Some(prost_types::Timestamp {
        seconds: 2_000_000_000,
        nanos: 0,
    })
}

fn active_begin() -> p::BeginUploadResponse {
    p::BeginUploadResponse {
        upload_id: "session".into(),
        part_size_bytes: Some(PART),
        max_parallel_parts: Some(1),
        expires_at: expires_at(),
        status: p::UploadStatus::Active as i32,
        ..Default::default()
    }
}

fn file_info(data: &[u8]) -> p::FileInfo {
    p::FileInfo {
        file_id: 7,
        size_bytes: data.len() as i64,
        sha256: sha256(data).to_vec().into(),
        ..Default::default()
    }
}

#[tokio::test]
async fn adjacent_snapshot_pages_skip_confirmed_parts_but_overlaps_fail() {
    let data = vec![7; PART as usize + 3];
    for overlap in [false, true] {
        let file = file_info(&data);
        let expected = file.clone();
        let (client, storage, server) =
            fixture(move |r| match r.method.rsplit('/').next().unwrap() {
                "BeginUpload" => reply(active_begin().encode_to_vec()),
                "GetUploadStatus" => {
                    let request = p::GetUploadStatusRequest::decode(r.payload.as_slice()).unwrap();
                    let (start_index, end_index, next_page_token) =
                        match request.page_token.as_deref() {
                            None => (0, 1, Some("page-2".into())),
                            Some("page-2") => (i64::from(!overlap), 2, None),
                            other => panic!("unexpected page token {other:?}"),
                        };
                    reply(
                        p::GetUploadStatusResponse {
                            status: p::UploadStatus::Active as i32,
                            received_ranges: vec![p::PartIndexRange {
                                start_index,
                                end_index,
                            }],
                            next_page_token,
                            expires_at: expires_at(),
                            part_size_bytes: Some(PART),
                            size_bytes: file.size_bytes,
                            ..Default::default()
                        }
                        .encode_to_vec(),
                    )
                }
                "CompleteUpload" if !overlap => reply(
                    p::CompleteUploadResponse {
                        file: Some(file.clone()),
                    }
                    .encode_to_vec(),
                ),
                unexpected => panic!("unexpected RPC {unexpected}"),
            })
            .await;
        let result = client
            .upload_manager()
            .upload_bytes(UploadParams::new("ranges".into(), data.len()), data.clone())
            .await;
        let job = storage
            .get_file_transfer(OWNER, "upload:ranges")
            .unwrap()
            .unwrap();
        if overlap {
            assert!(result
                .unwrap_err()
                .to_string()
                .contains("invalid upload snapshot ranges"));
            assert_eq!(job.resume_offset, 0);
        } else {
            assert_eq!(result.unwrap(), expected);
            assert_eq!(job.resume_offset, 2);
        }
        client.close().await;
        server.await.unwrap();
    }
}

#[tokio::test]
async fn empty_native_upload_requires_completed_begin() {
    let expected = file_info(&[]);
    let file = expected.clone();
    let (client, storage, server) = fixture(move |r| {
        assert!(
            r.method.ends_with("/BeginUpload"),
            "unexpected RPC {}",
            r.method
        );
        let request = p::BeginUploadRequest::decode(r.payload.as_slice()).unwrap();
        assert_eq!(request.size_bytes, 0);
        let response = if request.idempotency_key == "invalid-active" {
            active_begin()
        } else {
            p::BeginUploadResponse {
                upload_id: "session".into(),
                status: p::UploadStatus::Completed as i32,
                file: Some(file.clone()),
                ..Default::default()
            }
        };
        reply(response.encode_to_vec())
    })
    .await;
    let manager = client.upload_manager();
    let params = UploadParams::new("empty".into(), 0);
    assert_eq!(
        manager.upload_bytes(params, vec![]).await.unwrap(),
        expected
    );
    let job = storage
        .get_file_transfer(OWNER, "upload:empty")
        .unwrap()
        .unwrap();
    assert_eq!(job.state, "complete");
    assert_eq!(job.file_id, expected.file_id);

    let invalid = UploadParams::new("invalid-active".into(), 0);
    let error = manager.upload_bytes(invalid, vec![]).await.unwrap_err();
    assert!(error
        .to_string()
        .contains("zero-byte BeginUpload must be completed"));
    client.close().await;
    server.await.unwrap();
}

#[tokio::test]
async fn retained_begin_terminal_outcomes_preserve_upload_session() {
    let data = vec![7; 3];
    for (status, expected) in [
        (p::UploadStatus::Completed, "complete"),
        (p::UploadStatus::Aborted, "aborted"),
        (p::UploadStatus::Expired, "expired"),
    ] {
        let file = file_info(&data);
        let terminal = p::BeginUploadResponse {
            upload_id: "session".into(),
            status: status as i32,
            file: (status == p::UploadStatus::Completed).then(|| file.clone()),
            ..Default::default()
        };
        let started = AtomicBool::new(false);
        let (client, storage, server) =
            fixture(move |r| match r.method.rsplit('/').next().unwrap() {
                "BeginUpload" if !started.swap(true, Ordering::SeqCst) => {
                    reply(active_begin().encode_to_vec())
                }
                "BeginUpload" => reply(terminal.encode_to_vec()),
                "GetUploadStatus" => Frame {
                    version: 1,
                    request_id: 1,
                    body: Some(frame::Body::Result(RpcResult {
                        outcome: Some(Outcome::Error(RpcError {
                            code: ErrorCode::Unavailable as i32,
                            message: String::new(),
                        })),
                    })),
                },
                unexpected => panic!("unexpected RPC {unexpected}"),
            })
            .await;
        let manager = client.upload_manager();
        let params = UploadParams::new("retained".into(), data.len());
        assert!(manager
            .upload_bytes(params.clone(), data.clone())
            .await
            .is_err());
        let job = || {
            storage
                .get_file_transfer(OWNER, "upload:retained")
                .unwrap()
                .unwrap()
        };
        assert_eq!(job().upload_id, "session");
        assert_eq!(job().state, "active");

        let result = manager.upload_bytes(params, data.clone()).await;
        if status == p::UploadStatus::Completed {
            assert_eq!(result.unwrap(), file);
        } else {
            assert!(result
                .unwrap_err()
                .to_string()
                .contains("upload terminal; fresh idempotency key required"));
        }
        let retained = job();
        assert_eq!(retained.upload_id, "session");
        assert_eq!(retained.state, expected);
        client.close().await;
        server.await.unwrap();
    }
}
