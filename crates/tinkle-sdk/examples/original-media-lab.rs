//! Ephemeral client-acceptance fixture. One verified enrollment per loopback listener.
#[allow(dead_code)]
#[path = "support/mobile_acceptance.rs"]
mod mobile_acceptance;
#[allow(dead_code)]
#[path = "../tests/support/mod.rs"]
mod support;

use prost::Message as Wire;
use sha2::{Digest, Sha256};
use std::{
    collections::HashMap,
    sync::{Arc, Mutex},
    time::{Duration, SystemTime},
};
use syntra_core::{
    proto::{frame, rpc_result::Outcome, Frame, RpcError, RpcResult},
    secure_channel::Mode,
    ErrorCode,
};
use syntra_runtime::HandlerOutcome;
use tinkle_sdk_schema::{
    methods::{filesservice as f, messagesservice as m, socialservice as s},
    proto::*,
};
use tokio::net::TcpListener;

const AUTHOR: i64 = 71;
const READER: i64 = 42;
const DAILY: i64 = 501;
const POST: i64 = 601;
fn room() -> Option<Target> {
    Some(Target {
        kind: Some(target::Kind::ChatId(20)),
    })
}

#[derive(Default)]
struct Lab {
    // Only enabled by the community simulator runner. Values are the actual committed payloads.
    likes: Option<HashMap<i64, Vec<u8>>>,
    uploads: HashMap<String, (BeginUploadRequest, Vec<u8>)>,
    files: HashMap<i64, (FileInfo, Vec<u8>)>,
    messages: Vec<(i64, i64)>,
    statuses: Vec<SendStatus>,
    daily: Option<Daily>,
    daily_request: Option<Vec<u8>>,
    post: Option<Post>,
    post_request: Vec<u8>,
    reader_detail: Option<file_access_context::Reference>,
}
impl Lab {
    fn access(
        &self,
        who: i64,
        id: i64,
        ctx: Option<FileAccessContext>,
    ) -> Option<&(FileInfo, Vec<u8>)> {
        use file_access_context::Reference::*;
        if who != READER {
            return None;
        }
        let reference = ctx?.reference?;
        // Test oracle: two visible objects can share the same main. Even then the
        // viewer must use the detail it opened on both metadata and range RPCs.
        if self.reader_detail.as_ref() != Some(&reference) {
            return None;
        }
        let allowed = match reference {
            Message(r) => r.target == room() && self.messages.contains(&(r.message_id, id)),
            DailyId(d) => self.daily.as_ref().is_some_and(|v| {
                v.daily_id == d && v.media.as_ref().is_some_and(|m| m.file_id == id)
            }),
            PostId(p) => self
                .post
                .as_ref()
                .is_some_and(|v| v.post_id == p && v.media.iter().any(|m| m.file_id == id)),
            _ => false,
        };
        self.files.get(&id).filter(|_| allowed)
    }
    fn social(&self, source: SocialMediaSource) -> Option<SocialMedia> {
        let social_media_source::Media::Photo(p) = source.media? else {
            return None;
        };
        self.files.get(&p.file_id)?;
        Some(SocialMedia {
            file_id: p.file_id,
            kind: Some(social_media::Kind::Photo(p.metadata?)),
            ..Default::default()
        })
    }
    fn rpc(&mut self, who: i64, path: &str, b: &[u8], drop_reply: &mut bool) -> Option<Vec<u8>> {
        macro_rules! req {
            ($t:ty) => {
                <$t>::decode(b).ok()?
            };
        }
        Some(match path {
            s::SET_POST_LIKE => {
                let likes = self.likes.as_mut()?;
                let r = req!(SetPostLikeRequest);
                (matches!(who, AUTHOR | READER)
                    && r.post_id == POST
                    && r.liked == Some(true)
                    && tinkle_sdk_schema::sync::session_id(&r.request_id))
                .then_some(())?;
                if let Some(original) = likes.get(&who) {
                    (original.as_slice() == b).then_some(())?;
                    eprintln!("like replay actor={who} exact=true");
                } else {
                    // Same desired state for another principal must have a different operation ID.
                    for bytes in likes.values() {
                        (req_id(bytes)? != r.request_id).then_some(())?;
                    }
                    likes.insert(who, b.to_vec());
                    eprintln!("like commit actor={who}");
                    *drop_reply = who == AUTHOR;
                }
                SetPostLikeResponse::default().encode_to_vec()
            }
            f::BEGIN_UPLOAD if who == AUTHOR => {
                let q = req!(BeginUploadRequest);
                // This lane uses small single-part images, not a general file service.
                (self.uploads.len() < 16 && (1..=65536).contains(&q.size_bytes)).then_some(())?;
                let id = format!("upload-{}", self.uploads.len() + 1);
                self.uploads.insert(id.clone(), (q, vec![]));
                BeginUploadResponse {
                    upload_id: id,
                    status: 1,
                    part_size_bytes: Some(65536),
                    max_parallel_parts: Some(1),
                    expires_at: Some(prost_types::Timestamp {
                        seconds: 2_000_000_000,
                        nanos: 0,
                    }),
                    ..Default::default()
                }
                .encode_to_vec()
            }
            f::GET_UPLOAD_STATUS if who == AUTHOR => {
                let q = req!(GetUploadStatusRequest);
                let (start, data) = self.uploads.get(&q.upload_id)?;
                let id = q.upload_id.strip_prefix("upload-")?.parse::<i64>().ok()? + 900;
                let file = self.files.get(&id).map(|(info, _)| info.clone());
                GetUploadStatusResponse {
                    status: if file.is_some() { 2 } else { 1 },
                    size_bytes: start.size_bytes,
                    part_size_bytes: file.is_none().then_some(65536),
                    expires_at: file.is_none().then_some(prost_types::Timestamp {
                        seconds: 2_000_000_000,
                        nanos: 0,
                    }),
                    received_ranges: if data.is_empty() {
                        vec![]
                    } else {
                        vec![PartIndexRange {
                            start_index: 0,
                            end_index: 1,
                        }]
                    },
                    file,
                    ..Default::default()
                }
                .encode_to_vec()
            }
            f::UPLOAD_PART if who == AUTHOR => {
                let q = req!(UploadPartRequest);
                let (start, data) = self.uploads.get_mut(&q.upload_id)?;
                (q.part_index == 0 && data.is_empty() && q.data.len() as i64 == start.size_bytes)
                    .then_some(())?;
                *data = q.data.to_vec();
                UploadPartResponse::default().encode_to_vec()
            }
            f::COMPLETE_UPLOAD if who == AUTHOR => {
                let q = req!(CompleteUploadRequest);
                let (start, data) = self.uploads.get(&q.upload_id)?;
                let hash = Sha256::digest(data).to_vec();
                (data.len() as i64 == start.size_bytes
                    && [start.sha256.as_deref(), q.sha256.as_deref()]
                        .into_iter()
                        .flatten()
                        .all(|v| v == hash))
                .then_some(())?;
                let id = q.upload_id.strip_prefix("upload-")?.parse::<i64>().ok()? + 900;
                let info = FileInfo {
                    file_id: id,
                    size_bytes: start.size_bytes,
                    sha256: hash.into(),
                    mime_type: start.mime_type.clone(),
                    file_name: start.file_name.clone(),
                    ..Default::default()
                };
                self.files.insert(id, (info.clone(), data.clone()));
                CompleteUploadResponse { file: Some(info) }.encode_to_vec()
            }
            f::GET_FILE_INFO => {
                let q = req!(GetFileInfoRequest);
                let (info, _) = self.access(who, q.file_id, q.file_access_context)?;
                GetFileInfoResponse {
                    file: Some(info.clone()),
                    max_download_part_bytes: Some(512),
                }
                .encode_to_vec()
            }
            f::DOWNLOAD_PART => {
                let q = req!(DownloadPartRequest);
                let (_, data) = self.access(who, q.file_id, q.file_access_context)?;
                (q.offset >= 0 && (1..=512).contains(&q.limit)).then_some(())?;
                let end = (q.offset as usize + q.limit as usize).min(data.len());
                DownloadPartResponse {
                    offset: q.offset,
                    eof: end == data.len(),
                    data: data.get(q.offset as usize..end)?.to_vec().into(),
                }
                .encode_to_vec()
            }
            m::SEND_MEDIA | m::SEND_ALBUM if who == AUTHOR => {
                let single = path == m::SEND_MEDIA;
                let (target, items) = if single {
                    let q = req!(SendMediaRequest);
                    (q.target, vec![(q.idempotency_key, q.media)])
                } else {
                    let q = req!(SendAlbumRequest);
                    (
                        q.target,
                        q.items
                            .into_iter()
                            .map(|i| (i.idempotency_key, i.media))
                            .collect(),
                    )
                };
                (target == room()
                    && items.len() == if single { 1 } else { 2 }
                    && self.statuses.len() == if single { 0 } else { 1 })
                .then_some(())?;
                let mut status = SendStatus {
                    target,
                    idempotency_key: items[0].0,
                    state: 3,
                    revision: 1,
                    retain_until: Some(
                        (SystemTime::now() + Duration::from_secs(31 * 86400)).into(),
                    ),
                    ..Default::default()
                };
                let mut rows = vec![];
                for (key, source) in items {
                    let media_source::Media::Photo(p) = source?.media? else {
                        return None;
                    };
                    self.files.get(&p.file_id)?;
                    (key != 0 && !status.accepted.iter().any(|r| r.idempotency_key == key))
                        .then_some(())?;
                    let id = 101 + (self.messages.len() + rows.len()) as i64;
                    rows.push((id, p.file_id));
                    status.accepted.push(SendReceipt {
                        idempotency_key: key,
                        message_id: Some(id),
                        album_id: (!single).then_some(31),
                        reference_withheld: Some(false),
                    });
                }
                self.messages.extend(rows);
                self.statuses.push(status.clone());
                if single {
                    SendMediaResponse {
                        send_status: Some(status),
                        ..Default::default()
                    }
                    .encode_to_vec()
                } else {
                    SendAlbumResponse {
                        send_status: Some(status),
                        ..Default::default()
                    }
                    .encode_to_vec()
                }
            }
            m::GET_MESSAGES if who == READER || who == AUTHOR => {
                let q = req!(GetMessagesRequest);
                (q.target == room()).then_some(())?;
                let mut messages = vec![];
                for id in q.message_ids {
                    let &(_, file_id) = self.messages.iter().find(|(m, _)| *m == id)?;
                    if who == READER {
                        self.reader_detail = Some(file_access_context::Reference::Message(
                            MessageFileReference {
                                target: room(),
                                message_id: id,
                            },
                        ));
                    }
                    messages.push(Message {
                        message_id: id,
                        accept_seq: Some(id),
                        album_id: (id > 101).then_some(31),
                        from_id: AUTHOR,
                        target: room(),
                        media: Some(Media {
                            media: Some(media::Media::Photo(Photo {
                                file_id,
                                ..Default::default()
                            })),
                        }),
                        ..Default::default()
                    });
                }
                GetMessagesResponse {
                    messages,
                    ..Default::default()
                }
                .encode_to_vec()
            }
            s::PUBLISH_DAILY if who == AUTHOR && self.daily.is_none() => {
                let q = req!(PublishDailyRequest);
                selected(q.audience?)?;
                self.daily = Some(Daily {
                    daily_id: DAILY,
                    author_id: AUTHOR,
                    media: Some(self.social(q.media?)?),
                    caption: q.caption,
                    expires_at: Some((SystemTime::now() + Duration::from_secs(86400)).into()),
                    ..Default::default()
                });
                if std::env::var("ORIGINAL_MEDIA_CRASH").as_deref() == Ok("daily") {
                    self.daily_request = Some(b.to_vec());
                    *drop_reply = true;
                }
                PublishDailyResponse {
                    daily_id: DAILY,
                    ..Default::default()
                }
                .encode_to_vec()
            }
            s::PUBLISH_DAILY if who == AUTHOR && self.daily_request.as_deref() == Some(b) => {
                PublishDailyResponse {
                    daily_id: DAILY,
                    ..Default::default()
                }
                .encode_to_vec()
            }
            s::PUBLISH_POST if who == AUTHOR => {
                let q = req!(PublishPostRequest);
                selected(q.audience?)?;
                if self.post.is_none() {
                    (q.media.len() == 2).then_some(())?;
                    self.post = Some(Post {
                        post_id: POST,
                        author_id: AUTHOR,
                        media: q
                            .media
                            .into_iter()
                            .map(|p| self.social(p))
                            .collect::<Option<_>>()?,
                        caption: q.caption,
                        ..Default::default()
                    });
                    self.post_request = b.to_vec();
                    *drop_reply = true;
                } else {
                    (b == self.post_request).then_some(())?;
                }
                PublishPostResponse {
                    post_id: POST,
                    ..Default::default()
                }
                .encode_to_vec()
            }
            s::GET_DAILY if who == READER && req!(GetDailyRequest).daily_id == DAILY => {
                self.reader_detail = Some(file_access_context::Reference::DailyId(DAILY));
                GetDailyResponse {
                    daily: Some(self.daily.clone()?),
                }
                .encode_to_vec()
            }
            s::GET_POST if who == READER && req!(GetPostRequest).post_id == POST => {
                self.reader_detail = Some(file_access_context::Reference::PostId(POST));
                GetPostResponse {
                    post: Some(self.post.clone()?),
                }
                .encode_to_vec()
            }
            _ => return None,
        })
    }
}
fn req_id(bytes: &[u8]) -> Option<String> {
    Some(SetPostLikeRequest::decode(bytes).ok()?.request_id)
}
fn selected(a: SocialAudience) -> Option<()> {
    (a.mode == 2 && a.user_ids == [READER]).then_some(())
}
async fn serve(l: TcpListener, who: i64, lab: Arc<Mutex<Lab>>) -> anyhow::Result<()> {
    let auth = mobile_acceptance::Authority::for_user(who);
    loop {
        let socket = l.accept().await?.0;
        let mut security = support::server_security();
        if auth.active() {
            security.mode = Mode::Returning;
            security.store = Some(Arc::new(auth.clone()));
        }
        let (mode, auth, lab) = (security.mode, auth.clone(), lab.clone());
        tokio::spawn(async move {
            let handle = support::accept_with_security(socket, security, move |r, h| {
                let (auth, lab) = (auth.clone(), lab.clone());
                async move {
                    let mut lost = false;
                    let result = if ["FilesService", "SocialService", "MessagesService"]
                        .iter()
                        .any(|s| r.method.starts_with(&format!("/tinkle.v1.{s}/")))
                    {
                        let bytes = (mode == Mode::Returning)
                            .then(|| {
                                lab.lock()
                                    .unwrap()
                                    .rpc(who, &r.method, &r.payload, &mut lost)
                            })
                            .flatten();
                        bytes.map_or_else(
                            || HandlerOutcome::error(ErrorCode::NotFound, "not found"),
                            HandlerOutcome::Payload,
                        )
                    } else {
                        auth.reply(mode, &r.method, &r.payload)
                    };
                    if let Some((label, _, _)) = tinkle_sdk_schema::methods::ALL_METHODS
                        .iter()
                        .find(|row| row.0 == r.method)
                    {
                        eprintln!(
                            "{label} ok={} lost={lost}",
                            matches!(result, HandlerOutcome::Payload(_))
                        );
                    } else {
                        eprintln!("unknown fixture RPC");
                    }
                    if lost {
                        auth.expect_disposition_probe();
                        if std::env::var_os("ORIGINAL_MEDIA_CRASH").is_some() {
                            // Commit is visible; never deliver a receipt to the process about to die.
                            std::future::pending::<()>().await;
                        }
                        h.close().await;
                    }
                    let outcome = match result {
                        HandlerOutcome::Payload(b) => Outcome::Payload(b),
                        HandlerOutcome::Error { code, message } => Outcome::Error(RpcError {
                            code: code as i32,
                            message,
                        }),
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
            .await;
            if let Ok(mut h) = handle {
                while !h.is_closed() {
                    tokio::time::sleep(Duration::from_millis(50)).await;
                }
                let _ = h.shutdown_transport(Duration::from_secs(1)).await;
            }
        });
    }
}
#[tokio::main]
async fn main() -> anyhow::Result<()> {
    let lab = Arc::new(Mutex::new(Lab {
        likes: (std::env::args().nth(1).as_deref() == Some("--community-like")).then(HashMap::new),
        ..Default::default()
    }));
    let mut ports = vec![];
    for who in [AUTHOR, READER, 77] {
        let l = TcpListener::bind("127.0.0.1:0").await?;
        ports.push(l.local_addr()?.port());
        tokio::spawn(serve(l, who, lab.clone()));
    }
    println!(
        "{}",
        serde_json::json!({"ports":ports,"pin":support::trust().server_public_key})
    );
    std::future::pending().await
}
