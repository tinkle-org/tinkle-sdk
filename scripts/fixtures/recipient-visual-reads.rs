mod visual_reads {
    use super::*;
    use rpc::{
        accountservice as a, channelsservice as c, messagesservice as m, stickersservice as s,
    };
    use tinkle_sdk_storage::OutgoingState as S;

    const USER: &str = "user:42";
    const OP: i64 = 7141;
    const CHANNEL: &str = "c0000042-0082-4000-8000-000000000042";
    const PROFILE: &str = "d0000043-0042-4000-8000-000000000043";
    const ASSET: &str = "e0000044-0042-4000-8000-000000000044";
    const ASSET_ID: i64 = 944;

    fn photo(id: i64) -> Option<p::ChatPhotoSource> {
        Some(p::ChatPhotoSource {
            input: Some(p::chat_photo_source::Input::FileId(id)),
        })
    }

    struct Case {
        id: &'static str,
        target: &'static str,
        method: &'static str,
        payload: Vec<u8>,
        read: &'static str,
        query: Vec<u8>,
        reply: Vec<u8>,
        receipt: Vec<u8>,
        evidence: Vec<u8>,
    }

    // Terminal cancellations carry neither a reference decision nor a display body.
    fn cases() -> [Case; 4] {
        let retain_until = Some(prost_types::Timestamp {
            seconds: 2_000_000_000,
            nanos: 0,
        });
        let chat = p::ChatPhotoUpdate {
            chat_id: 71,
            operation_id: OP,
            revision: 2,
            state: 5,
            retain_until,
            ..Default::default()
        };
        let channel = p::ChannelPhotoUpdate {
            channel_id: 82,
            request_id: CHANNEL.into(),
            revision: 2,
            state: 5,
            retain_until,
            ..Default::default()
        };
        let profile = p::ProfilePhotoUpdate {
            request_id: PROFILE.into(),
            revision: 2,
            state: 5,
            retain_until,
            ..Default::default()
        };
        let asset = p::AssetChange {
            request_id: ASSET.into(),
            asset_id: Some(ASSET_ID),
            revision: 2,
            state: 5,
            retain_until,
            ..Default::default()
        };
        [
            Case {
                id: "visual-chat",
                target: "target:room:71",
                method: m::EDIT_CHAT_PHOTO,
                payload: p::EditChatPhotoRequest {
                    chat_id: 71,
                    operation_id: OP,
                    photo: photo(941),
                }
                .encode_to_vec(),
                read: m::GET_CHAT_PHOTO_UPDATE,
                query: p::GetChatPhotoUpdateRequest {
                    chat_id: 71,
                    operation_id: OP,
                }
                .encode_to_vec(),
                evidence: chat.encode_to_vec(),
                reply: p::GetChatPhotoUpdateResponse {
                    photo_update: Some(chat),
                    photo: None,
                }
                .encode_to_vec(),
                receipt: p::EditChatPhotoResponse {
                    photo_update: Some(chat),
                    ..Default::default()
                }
                .encode_to_vec(),
            },
            Case {
                id: "visual-channel",
                target: "target:room:82",
                method: c::EDIT_PHOTO,
                payload: p::EditPhotoRequest {
                    channel_id: 82,
                    request_id: CHANNEL.into(),
                    photo: photo(942),
                }
                .encode_to_vec(),
                read: c::GET_PHOTO_UPDATE,
                query: p::GetPhotoUpdateRequest {
                    channel_id: 82,
                    request_id: CHANNEL.into(),
                }
                .encode_to_vec(),
                evidence: channel.encode_to_vec(),
                reply: p::GetPhotoUpdateResponse {
                    photo_update: Some(channel.clone()),
                    photo: None,
                }
                .encode_to_vec(),
                receipt: p::EditPhotoResponse {
                    photo_update: Some(channel),
                    ..Default::default()
                }
                .encode_to_vec(),
            },
            Case {
                id: "visual-profile",
                target: "target:user:42",
                method: a::SET_PROFILE_PHOTO,
                payload: p::SetProfilePhotoRequest {
                    request_id: PROFILE.into(),
                    expected_revision: 7,
                    source: Some(p::ProfilePhotoSource {
                        file_id: 943,
                        metadata: Some(p::ImageMetadata {
                            width: 2,
                            height: 2,
                            format: 1,
                            validation: Some(p::MediaValidation {
                                profile: 1,
                                version: 1,
                            }),
                            ..Default::default()
                        }),
                        ..Default::default()
                    }),
                }
                .encode_to_vec(),
                read: a::GET_PROFILE_PHOTO_UPDATE,
                query: p::GetProfilePhotoUpdateRequest {
                    request_id: PROFILE.into(),
                }
                .encode_to_vec(),
                evidence: profile.encode_to_vec(),
                reply: p::GetProfilePhotoUpdateResponse {
                    photo_update: Some(profile.clone()),
                    photo: None,
                }
                .encode_to_vec(),
                receipt: p::SetProfilePhotoResponse {
                    photo_update: Some(profile),
                    ..Default::default()
                }
                .encode_to_vec(),
            },
            Case {
                id: "visual-asset",
                target: "target:user:42",
                method: s::UPDATE_STICKER_ASSET,
                payload: p::UpdateStickerAssetRequest {
                    request_id: ASSET.into(),
                    asset_id: ASSET_ID,
                    expected_version: 5,
                    fallback_text: Some("original".into()),
                    ..Default::default()
                }
                .encode_to_vec(),
                read: s::GET_ASSET_CHANGE,
                query: p::GetAssetChangeRequest {
                    request_id: ASSET.into(),
                    asset_id: Some(ASSET_ID),
                }
                .encode_to_vec(),
                evidence: asset.encode_to_vec(),
                reply: p::GetAssetChangeResponse {
                    asset_change: Some(asset.clone()),
                    asset: None,
                }
                .encode_to_vec(),
                receipt: p::UpdateStickerAssetResponse {
                    asset_change: Some(asset),
                    ..Default::default()
                }
                .encode_to_vec(),
            },
        ]
    }

    pub(super) async fn prepare(client: &Client) {
        let mut jobs = Vec::new();
        for case in cases() {
            let job = client
                .sending()
                .enqueue_action_raw(case.id.into(), case.method.into(), case.payload)
                .await
                .unwrap();
            assert_eq!(job.state, S::ActionPrepared);
            assert_eq!(job.target_key, case.target);
            jobs.push(job);
        }
        // Model interruption at the durable dispatch fence. Never resume a command.
        let storage = client.sqlite_storage().unwrap();
        tokio::task::spawn_blocking(move || {
            for job in jobs {
                assert!(storage
                    .transition_outgoing_action(USER, &job, S::ActionDispatching, &[], None)
                    .unwrap());
            }
        })
        .await
        .unwrap();
    }

    pub(super) fn changes() -> Vec<Change> {
        vec![
            Change::ChatPhotoUpdateChanged(p::ChatPhotoUpdateChanged {
                chat_id: 71,
                operation_id: OP,
                revision: 2,
            }),
            Change::ChannelPhotoUpdateChanged(p::ChannelPhotoUpdateChanged {
                channel_id: 82,
                request_id: CHANNEL.into(),
                revision: 2,
            }),
            Change::ProfilePhotoUpdateChanged(p::ProfilePhotoUpdateChanged {
                request_id: PROFILE.into(),
                revision: 2,
            }),
            Change::AssetChangeChanged(p::AssetChangeChanged {
                request_id: ASSET.into(),
                asset_id: Some(ASSET_ID),
                revision: 2,
            }),
        ]
    }

    pub(super) fn answer(method: &str, bytes: &[u8]) -> Option<Vec<u8>> {
        match method {
            m::EDIT_CHAT_PHOTO | c::EDIT_PHOTO | a::SET_PROFILE_PHOTO | s::UPDATE_STICKER_ASSET => {
                panic!("unexpected visual command: {method}")
            }
            m::GET_CHAT_PHOTO_UPDATE
            | c::GET_PHOTO_UPDATE
            | a::GET_PROFILE_PHOTO_UPDATE
            | s::GET_ASSET_CHANGE => {
                let case = cases()
                    .into_iter()
                    .find(|case| case.read == method)
                    .unwrap();
                assert_eq!(bytes, case.query, "{method}");
                Some(case.reply)
            }
            _ => None,
        }
    }

    pub(super) async fn verify(client: &Client, db: &rusqlite::Connection, reads: &[String]) {
        for case in cases() {
            assert!(!reads.iter().any(|m| m == case.method));
            if !reads.is_empty() {
                assert!(
                    reads.iter().any(|m| m == case.read),
                    "missing {}",
                    case.read
                );
            }
            let matched: bool = db
                .query_row(
                    "SELECT EXISTS(SELECT 1 FROM outgoing_jobs
                 JOIN outgoing_action_evidence_v1 USING(principal,source,job_id)
                 WHERE principal=? AND source=? AND job_id=? AND target_key=? AND method=?
                 AND payload=? AND state=? AND revision=2 AND response=? AND evidence=?)",
                    (
                        USER,
                        &client.cloud_namespace,
                        case.id,
                        case.target,
                        case.method,
                        case.payload,
                        S::ActionCanceled as i64,
                        case.receipt,
                        case.evidence,
                    ),
                    |r| r.get(0),
                )
                .unwrap();
            assert!(matched, "unexpected retained receipt: {}", case.id);
        }
    }
}
