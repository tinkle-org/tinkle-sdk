//! One scoped send per paired simulator run. Raw requests and retry keys never leave this fixture.
use super::{mobile_acceptance::Authority, received_chat::Pair};
use prost::Message as Wire;
use serde_json::{json, Value};
use std::sync::Mutex;
use syntra_core::{secure_channel::Mode, ErrorCode};
use syntra_runtime::connection::CancelToken;
use syntra_runtime::HandlerOutcome;
use tinkle_sdk_schema::{
    methods::{messagesservice as m, socialservice as s},
    proto::*,
};

pub struct Fixture {
    kind: String,
    reply: String,
    schedule: String,
    state: Mutex<State>,
}

#[derive(Default)]
struct State {
    original: Option<(String, Vec<u8>, i64)>,
    message: Option<Message>,
    job: Option<ScheduledMessage>,
    retried: bool,
}

fn target(id: i64) -> Option<Target> {
    Some(Target {
        kind: Some(target::Kind::UserId(id)),
    })
}

pub fn event(log: &Mutex<Value>, value: Value) {
    let mut log = log.lock().unwrap();
    if !log["sends"].is_array() {
        log["sends"] = json!([]);
    }
    let events = log["sends"].as_array_mut().unwrap();
    if events.len() < 400 {
        events.push(value);
    } else {
        log["sends_overflow"] = json!(true);
    }
}

impl Fixture {
    pub fn new(kind: &str, reply: &str, schedule: &str) -> Option<Self> {
        if !["reply", "thread", "poll", "daily", "schedule"].contains(&kind)
            || !["received", "lost", "withheld"].contains(&reply)
            || ![
                "pending",
                "processing",
                "omitted",
                "delivered",
                "canceled",
                "failed",
            ]
            .contains(&schedule)
            || kind == "schedule" && reply == "withheld"
        {
            return None;
        }
        Some(Self {
            kind: kind.into(),
            reply: reply.into(),
            schedule: schedule.into(),
            state: Mutex::default(),
        })
    }

    // Receipt bytes and the retry comparison come from the same frozen request, not a second generated key.
    fn send(&self, method: &str, bytes: &[u8], log: &Mutex<Value>) -> Option<(Vec<u8>, bool)> {
        let mut state = self.state.lock().unwrap();
        let (key, text, reply, due, media) = if self.kind == "poll" {
            if method != m::SEND_MEDIA {
                return None;
            }
            let r = SendMediaRequest::decode(bytes).ok()?;
            if r.target != target(42) || r.reply_to.is_some() || r.schedule_date.is_some() {
                return None;
            }
            let Some(media_source::Media::Poll(poll)) = r.media?.media else {
                return None;
            };
            if poll.question != "Ownership poll"
                || poll.answers.len() != 2
                || poll
                    .answers
                    .iter()
                    .map(|a| a.text.as_str())
                    .collect::<Vec<_>>()
                    != ["First", "Second"]
                || poll.answers.iter().any(|a| a.option.is_empty())
                || poll.answers[0].option == poll.answers[1].option
            {
                return None;
            }
            (
                r.idempotency_key,
                String::new(),
                None,
                None,
                Some(Media {
                    media: Some(media::Media::Poll(Poll {
                        id: 501,
                        question: poll.question,
                        answers: poll.answers,
                        public_voters: poll.public_voters,
                        multiple_choice: poll.multiple_choice,
                        quiz: poll.quiz,
                        ..Default::default()
                    })),
                }),
            )
        } else {
            if method != m::SEND_MESSAGE {
                return None;
            }
            let r = SendMessageRequest::decode(bytes).ok()?;
            if r.target != target(42) || r.message != format!("Ownership {}", self.kind) {
                return None;
            }
            let expected = match self.kind.as_str() {
                "reply" => Some(ReplyInput {
                    reply_to_message_id: 101,
                    ..Default::default()
                }),
                "thread" => Some(ReplyInput {
                    reply_to_message_id: 101,
                    thread_root_id: Some(101),
                    ..Default::default()
                }),
                "daily" => Some(ReplyInput {
                    daily_id: Some(701),
                    ..Default::default()
                }),
                _ => None,
            };
            if r.reply_to != expected
                || (self.kind == "schedule") != r.schedule_date.is_some()
                || r.schedule_date.is_some_and(|d| i64::from(d) <= now())
            {
                return None;
            }
            (
                r.idempotency_key,
                r.message,
                r.reply_to,
                r.schedule_date,
                None,
            )
        };
        if key == 0 {
            return None;
        }
        let first = state.original.is_none();
        if let Some((original_method, original, original_key)) = &state.original {
            let exact = original_method == method && original == bytes;
            event(
                log,
                json!({"retry":true,"exact_bytes":exact,"same_key":*original_key == key}),
            );
            if !exact || *original_key != key {
                return None;
            }
            state.retried = true;
        } else {
            state.original = Some((method.into(), bytes.to_vec(), key));
            let row = Message {
                message_id: 102,
                from_id: 71,
                target: target(42),
                message: text,
                media,
                reply_to: reply.map(|r| MessageReplyHeader {
                    reply_to_message_id: r.reply_to_message_id,
                    thread_root_id: r.thread_root_id.unwrap_or(0),
                    daily_id: r.daily_id,
                    ..Default::default()
                }),
                date: Some(prost_types::Timestamp {
                    seconds: now(),
                    nanos: 0,
                }),
                schedule_date: due,
                scheduled_state: if due.is_some() {
                    MessageScheduledState::Pending
                } else {
                    MessageScheduledState::NotScheduled
                } as i32,
                accept_seq: due.is_none().then_some(2),
                body_revision: Some(1),
                ..Default::default()
            };
            if let Some(due) = due {
                state.job = Some(ScheduledMessage {
                    message_id: 102,
                    idempotency_key: key,
                    target: target(42),
                    scheduled_at: Some(prost_types::Timestamp {
                        seconds: due.into(),
                        nanos: 0,
                    }),
                    state: 1,
                    message: Some(row.clone()),
                    ..Default::default()
                });
            }
            state.message = Some(row);
            event(log, json!({"commit":self.kind,"scheduled":due.is_some()}));
        }
        let message = (self.reply != "withheld")
            .then(|| state.message.clone())
            .flatten();
        let body = if self.kind == "poll" {
            SendMediaResponse {
                message,
                ..Default::default()
            }
            .encode_to_vec()
        } else {
            SendMessageResponse {
                message,
                ..Default::default()
            }
            .encode_to_vec()
        };
        Some((body, first))
    }

    fn lookup(&self, state: &State) -> Vec<ScheduledMessage> {
        let Some(mut job) = state.job.clone() else {
            return vec![];
        };
        if self.schedule == "omitted" {
            return vec![];
        }
        if job.state == 1 {
            job.state = match self.schedule.as_str() {
                "processing" => 2,
                "delivered" => 3,
                "canceled" => 4,
                "failed" => 5,
                _ => 1,
            };
        }
        if job.state != 1 {
            job.message = None;
        }
        vec![job]
    }

    fn read_or_change(
        &self,
        actor: i64,
        method: &str,
        bytes: &[u8],
        log: &Mutex<Value>,
    ) -> Option<Vec<u8>> {
        let peer = target(if actor == 71 { 42 } else { 71 });
        let mut state = self.state.lock().unwrap();
        let initial = Message {
            message_id: 101,
            from_id: 42,
            target: peer,
            message: "Only in fixture history".into(),
            accept_seq: Some(1),
            body_revision: Some(1),
            date: Some(prost_types::Timestamp {
                seconds: 1700000101,
                nanos: 0,
            }),
            ..Default::default()
        };
        let sent = state
            .message
            .clone()
            .filter(|_| {
                self.kind != "schedule"
                    && (actor == 42
                        || self.reply == "received"
                        || self.reply == "lost" && state.retried)
            })
            .map(|r| Message {
                target: initial.target,
                ..r
            });
        Some(match method {
            m::GET_HISTORY => {
                if GetHistoryRequest::decode(bytes).ok()?.target != initial.target {
                    return None;
                }
                let messages: Vec<_> = sent.into_iter().chain([initial]).collect();
                event(
                    log,
                    json!({"history":actor,"sent_rows":messages.iter().filter(|m|m.message_id==102).count()}),
                );
                GetHistoryResponse {
                    count: messages.len() as i32,
                    messages,
                    more_available: Some(false),
                    ..Default::default()
                }
                .encode_to_vec()
            }
            m::GET_MESSAGES => {
                let r = GetMessagesRequest::decode(bytes).ok()?;
                if r.target != initial.target {
                    return None;
                }
                GetMessagesResponse {
                    messages: sent
                        .into_iter()
                        .chain([initial])
                        .filter(|m| r.message_ids.contains(&m.message_id))
                        .collect(),
                    ..Default::default()
                }
                .encode_to_vec()
            }
            m::GET_SCHEDULED_MESSAGES if actor == 71 => {
                let r = GetScheduledMessagesRequest::decode(bytes).ok()?;
                let job = state.job.as_ref()?;
                if r.target != target(42)
                    || !((r.idempotency_keys == [job.idempotency_key] && r.message_ids.is_empty())
                        || (r.message_ids == [102] && r.idempotency_keys.is_empty()))
                {
                    return None;
                }
                let messages = self.lookup(&state);
                event(log, json!({"lookup":messages.first().map(|j|j.state)}));
                GetScheduledMessagesResponse { messages }.encode_to_vec()
            }
            m::EDIT_MESSAGE if actor == 71 => {
                let r = EditMessageRequest::decode(bytes).ok()?;
                if r.target != target(42)
                    || r.message_id != 102
                    || r.message.is_some()
                    || self.lookup(&state).first()?.state != 1
                    || i64::from(r.schedule_date?) <= now()
                {
                    return None;
                }
                let job = state.job.as_mut()?;
                job.scheduled_at.as_mut()?.seconds = i64::from(r.schedule_date?);
                job.message.as_mut()?.schedule_date = r.schedule_date;
                event(log, json!({"edit":true}));
                EditMessageResponse {
                    message: job.message.clone(),
                    ..Default::default()
                }
                .encode_to_vec()
            }
            m::CANCEL_SCHEDULED_MESSAGES if actor == 71 => {
                let r = CancelScheduledMessagesRequest::decode(bytes).ok()?;
                if r.target != target(42)
                    || r.message_ids != [102]
                    || self.lookup(&state).first()?.state != 1
                {
                    return None;
                }
                let job = state.job.as_mut()?;
                job.state = 4;
                job.message = None;
                event(log, json!({"cancel":true}));
                CancelScheduledMessagesResponse {
                    messages: vec![job.clone()],
                    ..Default::default()
                }
                .encode_to_vec()
            }
            s::LIST_DAILY_FEED if actor == 71 && self.kind == "daily" => {
                ListDailyFeedRequest::decode(bytes).ok()?;
                ListDailyFeedResponse {
                    authors: vec![DailyAvailability {
                        user_id: 42,
                        has_active_dailies: true,
                        has_unseen_dailies: true,
                        next_expiry_at: daily().expires_at,
                    }],
                    ..Default::default()
                }
                .encode_to_vec()
            }
            s::LIST_DAILIES if actor == 71 && self.kind == "daily" => {
                if ListDailiesRequest::decode(bytes).ok()?.user_id != 42 {
                    return None;
                }
                ListDailiesResponse {
                    dailies: vec![daily()],
                    ..Default::default()
                }
                .encode_to_vec()
            }
            s::GET_DAILY if self.kind == "daily" => {
                if GetDailyRequest::decode(bytes).ok()?.daily_id != 701 {
                    return None;
                }
                GetDailyResponse {
                    daily: Some(daily()),
                }
                .encode_to_vec()
            }
            _ => return None,
        })
    }

    pub async fn reply(
        &self,
        authority: &Authority,
        pair: &Pair,
        (method, bytes): (&str, &[u8]),
        socket: u64,
        log: &Mutex<Value>,
        cancel: CancelToken,
    ) -> HandlerOutcome {
        let actor = authority.account();
        let name = tinkle_sdk_schema::methods::ALL_METHODS
            .iter()
            .find(|e| e.0 == method)
            .map_or("unknown", |e| e.0.rsplit('/').next().unwrap());
        if method != tinkle_sdk_schema::methods::connectionservice::KEEP_ALIVE {
            event(log, json!({"rpc":name,"actor":actor,"socket":socket}));
        }
        if matches!(method, m::SEND_MESSAGE | m::SEND_MEDIA) && actor == 71 {
            if let Some((body, first)) = self.send(method, bytes, log) {
                if first && self.kind != "schedule" {
                    let row = self.state.lock().unwrap().message.clone().unwrap();
                    let (host, peer) = pair.receiver_host.lock().unwrap().clone();
                    let hint = prost_types::Any {
                        type_url: "type.googleapis.com/tinkle.v1.MessageAdded".into(),
                        value: MessageAdded {
                            message: Some(Message {
                                target: target(71),
                                ..row
                            }),
                        }
                        .encode_to_vec(),
                    };
                    if let Some(host) = host.upgrade() {
                        if host.notify(hint.encode_to_vec()).await.is_ok() {
                            event(log, json!({"notify":peer}));
                        }
                    }
                }
                if first && self.reply == "lost" {
                    authority.expect_disposition_probe();
                    event(log, json!({"withholding":true}));
                    // Only process termination/cancellation releases this response; no timed success.
                    let _ = tokio::time::timeout(
                        std::time::Duration::from_secs(120),
                        cancel.cancelled(),
                    )
                    .await;
                    return HandlerOutcome::error(ErrorCode::Unavailable, "fixture reply withheld");
                }
                event(log, json!({"responding":true}));
                return HandlerOutcome::Payload(body);
            }
        } else if let Some(body) = self.read_or_change(actor, method, bytes, log) {
            return HandlerOutcome::Payload(body);
        } else if matches!(
            method,
            m::GET_DIALOGS | m::LIST_MESSAGE_CHANGES | m::SET_TYPING
        ) || method.starts_with("/tinkle.v1.UsersService/Get")
            || method.starts_with("/tinkle.v1.HelpService/Get")
            || matches!(
                method,
                tinkle_sdk_schema::methods::accountservice::GET_SESSIONS
                    | tinkle_sdk_schema::methods::connectionservice::KEEP_ALIVE
            )
        {
            return authority.reply(Mode::Returning, method, bytes);
        }
        event(log, json!({"denied":name,"actor":actor}));
        HandlerOutcome::error(
            ErrorCode::PermissionDenied,
            "not a send-ownership fixture operation",
        )
    }
}

fn now() -> i64 {
    std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .unwrap()
        .as_secs() as i64
}
fn daily() -> Daily {
    let published = now() - 60;
    Daily {
        daily_id: 701,
        author_id: 42,
        revision: 1,
        media: Some(SocialMedia {
            file_id: 801,
            kind: Some(social_media::Kind::Photo(ImageMetadata {
                width: 1,
                height: 1,
                ..Default::default()
            })),
            ..Default::default()
        }),
        caption: Some(SocialCaption {
            text: "Ownership Daily".into(),
            ..Default::default()
        }),
        published_at: Some(prost_types::Timestamp {
            seconds: published,
            nanos: 0,
        }),
        expires_at: Some(prost_types::Timestamp {
            seconds: published + 86400,
            nanos: 0,
        }),
        ..Default::default()
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn request(kind: &str, key: i64) -> (String, Vec<u8>) {
        if kind == "poll" {
            return (
                m::SEND_MEDIA.into(),
                SendMediaRequest {
                    target: target(42),
                    idempotency_key: key,
                    media: Some(MediaSource {
                        media: Some(media_source::Media::Poll(PollSource {
                            question: "Ownership poll".into(),
                            answers: vec![
                                PollAnswer {
                                    text: "First".into(),
                                    option: vec![0, 255].into(),
                                },
                                PollAnswer {
                                    text: "Second".into(),
                                    option: vec![128, 0].into(),
                                },
                            ],
                            ..Default::default()
                        })),
                    }),
                    ..Default::default()
                }
                .encode_to_vec(),
            );
        }
        (
            m::SEND_MESSAGE.into(),
            SendMessageRequest {
                target: target(42),
                message: format!("Ownership {kind}"),
                idempotency_key: key,
                schedule_date: (kind == "schedule").then(|| (now() + 3600) as i32),
                reply_to: match kind {
                    "reply" => Some(ReplyInput {
                        reply_to_message_id: 101,
                        ..Default::default()
                    }),
                    "thread" => Some(ReplyInput {
                        reply_to_message_id: 101,
                        thread_root_id: Some(101),
                        ..Default::default()
                    }),
                    "daily" => Some(ReplyInput {
                        daily_id: Some(701),
                        ..Default::default()
                    }),
                    _ => None,
                },
                ..Default::default()
            }
            .encode_to_vec(),
        )
    }

    #[test]
    fn exact_retry_each_family_one_commit_signed_keys() {
        for kind in ["reply", "thread", "poll", "daily", "schedule"] {
            for key in [i64::MIN, -9007199254740993, i64::MAX] {
                let f = Fixture::new(kind, "received", "pending").unwrap();
                let log = Mutex::new(json!({}));
                let (method, bytes) = request(kind, key);
                let (first, new) = f.send(&method, &bytes, &log).unwrap();
                assert!(new);
                let (retry, new) = f.send(&method, &bytes, &log).unwrap();
                assert!(!new);
                assert_eq!(first, retry);
                let mut changed = bytes.clone();
                changed.extend([0xF8, 0x07, 0x01]); // valid unknown field, different bytes
                assert!(f.send(&method, &changed, &log).is_none());
                let (_, new_key) = request(kind, 7);
                assert!(f.send(&method, &new_key, &log).is_none());
                assert_eq!(
                    log.lock().unwrap()["sends"]
                        .as_array()
                        .unwrap()
                        .iter()
                        .filter(|e| e.get("commit").is_some())
                        .count(),
                    1
                );
            }
        }
    }

    #[test]
    fn invalid_selectors_and_empty_inputs_never_commit() {
        for kind in ["reply", "thread", "daily", "schedule"] {
            let (_, bytes) = request(kind, 9);
            let original = SendMessageRequest::decode(bytes.as_slice()).unwrap();
            let mut bad = vec![SendMessageRequest::default()];
            let mut r = original.clone();
            r.idempotency_key = 0;
            bad.push(r);
            let mut r = original.clone();
            r.target = target(71);
            bad.push(r);
            let mut r = original.clone();
            r.message.clear();
            bad.push(r);
            let mut r = original.clone();
            r.reply_to = Some(ReplyInput {
                daily_id: Some(701),
                reply_to_message_id: 101,
                ..Default::default()
            });
            bad.push(r);
            let mut r = original;
            r.schedule_date = Some(1);
            bad.push(r);
            for r in bad {
                let f = Fixture::new(kind, "received", "pending").unwrap();
                assert!(f
                    .send(m::SEND_MESSAGE, &r.encode_to_vec(), &Mutex::new(json!({})))
                    .is_none());
                assert!(f.state.lock().unwrap().original.is_none());
            }
        }
    }

    #[test]
    fn schedule_queries_are_not_history_and_only_pending_can_change() {
        for status in [
            "pending",
            "processing",
            "omitted",
            "delivered",
            "canceled",
            "failed",
        ] {
            let f = Fixture::new("schedule", "received", status).unwrap();
            let log = Mutex::new(json!({}));
            let (method, bytes) = request("schedule", -99);
            f.send(&method, &bytes, &log).unwrap();
            let lookup = GetScheduledMessagesRequest {
                target: target(42),
                idempotency_keys: vec![-99],
                ..Default::default()
            }
            .encode_to_vec();
            let first = f
                .read_or_change(71, m::GET_SCHEDULED_MESSAGES, &lookup, &log)
                .unwrap();
            assert_eq!(
                Some(first),
                f.read_or_change(71, m::GET_SCHEDULED_MESSAGES, &lookup, &log)
            );
            assert!(f
                .read_or_change(42, m::GET_SCHEDULED_MESSAGES, &lookup, &log)
                .is_none());
            for actor in [42, 71] {
                let history = f
                    .read_or_change(
                        actor,
                        m::GET_HISTORY,
                        &GetHistoryRequest {
                            target: target(if actor == 71 { 42 } else { 71 }),
                            ..Default::default()
                        }
                        .encode_to_vec(),
                        &log,
                    )
                    .unwrap();
                assert_eq!(
                    GetHistoryResponse::decode(history.as_slice())
                        .unwrap()
                        .messages
                        .iter()
                        .map(|m| m.message_id)
                        .collect::<Vec<_>>(),
                    [101]
                );
            }
            let edit = EditMessageRequest {
                target: target(42),
                message_id: 102,
                schedule_date: Some((now() + 7200) as i32),
                ..Default::default()
            }
            .encode_to_vec();
            assert_eq!(
                f.read_or_change(71, m::EDIT_MESSAGE, &edit, &log).is_some(),
                status == "pending"
            );
            let cancel = CancelScheduledMessagesRequest {
                target: target(42),
                message_ids: vec![102],
            }
            .encode_to_vec();
            assert_eq!(
                f.read_or_change(71, m::CANCEL_SCHEDULED_MESSAGES, &cancel, &log)
                    .is_some(),
                status == "pending"
            );
            if status == "pending" {
                assert_eq!(f.lookup(&f.state.lock().unwrap())[0].state, 4);
            }
        }
    }

    #[test]
    fn successful_withheld_body_keeps_identity_private_on_retry() {
        for kind in ["reply", "thread", "daily", "poll"] {
            let f = Fixture::new(kind, "withheld", "pending").unwrap();
            let (method, bytes) = request(kind, 4);
            for first in [true, false] {
                let (body, new) = f.send(&method, &bytes, &Mutex::new(json!({}))).unwrap();
                assert_eq!(new, first);
                assert!(body.is_empty());
            }
            assert!(f.state.lock().unwrap().message.is_some());
        }
    }

    #[test]
    fn poll_options_and_schedule_selectors_fail_closed() {
        let (_, bytes) = request("poll", 9);
        for count in [0, 1, 11] {
            let mut r = SendMediaRequest::decode(bytes.as_slice()).unwrap();
            let Some(media_source::Media::Poll(p)) = &mut r.media.as_mut().unwrap().media else {
                panic!("poll");
            };
            p.answers = vec![p.answers[0].clone(); count];
            let f = Fixture::new("poll", "received", "pending").unwrap();
            assert!(f
                .send(m::SEND_MEDIA, &r.encode_to_vec(), &Mutex::new(json!({})))
                .is_none());
            assert!(f
                .send(m::SEND_MEDIA, &[255], &Mutex::new(json!({})))
                .is_none());
        }
        let f = Fixture::new("schedule", "received", "pending").unwrap();
        let log = Mutex::new(json!({}));
        let (method, bytes) = request("schedule", -99);
        f.send(&method, &bytes, &log).unwrap();
        for (target, message_ids, idempotency_keys) in [
            (target(42), vec![], vec![]),
            (target(71), vec![102], vec![]),
            (target(42), vec![102], vec![-99]),
            (target(42), vec![], vec![99]),
            (target(42), vec![102, 102], vec![]),
        ] {
            assert!(f
                .read_or_change(
                    71,
                    m::GET_SCHEDULED_MESSAGES,
                    &GetScheduledMessagesRequest {
                        target,
                        message_ids,
                        idempotency_keys
                    }
                    .encode_to_vec(),
                    &log
                )
                .is_none());
        }
        assert_eq!(f.state.lock().unwrap().job.as_ref().unwrap().state, 1);
        assert!(log.lock().unwrap()["sends"]
            .as_array()
            .unwrap()
            .iter()
            .all(|e| e.get("edit").is_none() && e.get("cancel").is_none()));
    }

    #[tokio::test]
    async fn encrypted_fixture_lost_reply_exact_retry_and_peer_history() -> anyhow::Result<()> {
        use super::super::{
            cloud_probe::{enroll_as, sqlite_client},
            serve_control,
            tests::control,
        };
        use std::time::Duration;
        // These are fixture probes, not two simulator apps and not application-outbox evidence.
        for kind in ["reply", "thread", "poll", "daily", "schedule"] {
            let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await?;
            let address = listener.local_addr()?;
            let b_dir = tempfile::tempdir()?;
            let a_dir = tempfile::tempdir()?;
            let server = tokio::spawn(serve_control(listener));
            let fixture = control(
                address,
                json!({"op":"create","mobile_acceptance":true,
                "send_kind":kind,"send_reply":"lost","send_schedule":"pending"}),
            )
            .await;
            let result = async {
                let b = sqlite_client(&fixture, &b_dir.path().join("cache.sqlite"))?;
                let a = sqlite_client(&fixture, &a_dir.path().join("cache.sqlite"))?;
                let check = tokio::time::timeout(Duration::from_secs(30), async {
                    for op in ["reference_send", "reference_remove"] {
                        anyhow::ensure!(control(
                            address,
                            json!({"op":op,"id":fixture["id"],"text":"Reference negative"})
                        )
                        .await["error"]
                            .is_string());
                    }
                    enroll_as(&b, b_dir.path(), "+12025550147").await?;
                    // A read is the barrier proving B's Returning socket has been registered.
                    b.call_raw(
                        m::GET_HISTORY,
                        GetHistoryRequest {
                            target: target(71),
                            ..Default::default()
                        }
                        .encode_to_vec(),
                        5000,
                    )
                    .await?;
                    enroll_as(&a, a_dir.path(), "+12025550148").await?;
                    let (method, bytes) = request(kind, i64::MIN + 1);
                    let lost = a.call_raw(&method, bytes.clone(), 1000).await;
                    anyhow::ensure!(lost.is_err_and(|e| e.code() == ErrorCode::DeadlineExceeded));
                    let history = |target| {
                        GetHistoryRequest {
                            target,
                            ..Default::default()
                        }
                        .encode_to_vec()
                    };
                    let read = a
                        .call_raw(m::GET_HISTORY, history(target(42)), 5000)
                        .await?;
                    anyhow::ensure!(
                        GetHistoryResponse::decode(read.as_slice())?.messages.len() == 1
                    );
                    let read = b
                        .call_raw(m::GET_HISTORY, history(target(71)), 5000)
                        .await?;
                    let peer = GetHistoryResponse::decode(read.as_slice())?.messages;
                    let retry = a.call_raw(&method, bytes, 5000).await?;
                    let row = if method == m::SEND_MEDIA {
                        SendMediaResponse::decode(retry.as_slice())?.message
                    } else {
                        SendMessageResponse::decode(retry.as_slice())?.message
                    }
                    .ok_or_else(|| anyhow::anyhow!("missing retry body for {kind}"))?;
                    anyhow::ensure!(
                        row.from_id == 71 && row.target == target(42) && row.message_id == 102
                    );
                    let read = a
                        .call_raw(m::GET_HISTORY, history(target(42)), 5000)
                        .await?;
                    let sender = GetHistoryResponse::decode(read.as_slice())?.messages;
                    let expected = if kind == "schedule" { 1 } else { 2 };
                    anyhow::ensure!(sender.len() == expected && peer.len() == expected);
                    for (outgoing, mut incoming) in sender.iter().zip(peer) {
                        anyhow::ensure!(incoming.target == target(71));
                        incoming.target = target(42);
                        anyhow::ensure!(*outgoing == incoming);
                    }
                    anyhow::ensure!(sender
                        .last()
                        .is_some_and(|m| m.message_id == 101 && m.from_id == 42));
                    if kind == "schedule" {
                        anyhow::ensure!(row.scheduled_state() == MessageScheduledState::Pending);
                        anyhow::ensure!(row.accept_seq.is_none());
                    } else {
                        anyhow::ensure!(row.accept_seq == Some(2) && sender[0] == row);
                    }
                    let trace = control(address, json!({"op":"requests","id":fixture["id"]})).await;
                    let events = trace["sends"]
                        .as_array()
                        .ok_or_else(|| anyhow::anyhow!("missing send trace"))?;
                    anyhow::ensure!(
                        events.iter().filter(|e| e.get("commit").is_some()).count() == 1
                    );
                    anyhow::ensure!(
                        events
                            .iter()
                            .filter(|e| e["retry"] == true
                                && e["exact_bytes"] == true
                                && e["same_key"] == true)
                            .count()
                            == 1
                    );
                    anyhow::ensure!(!events.iter().any(|e| e.get("denied").is_some()));
                    anyhow::Ok(())
                })
                .await;
                a.close().await;
                b.close().await;
                check??;
                anyhow::Ok(())
            }
            .await;
            let closed = control(address, json!({"op":"close","id":fixture["id"]})).await;
            server.abort();
            let _ = server.await;
            anyhow::ensure!(closed["closed"] == true);
            result?;
        }
        Ok(())
    }
}
