//! Foreground keyed community mutations. There is no startup replay or dispatch by method name.
use crate::{
    publications::{key, valid_policy, Kind},
    sending::{Flight, Scope},
    Client, SendError as E,
};
use prost::Message;
use std::sync::Arc;
use tinkle_sdk_schema::proto as p;

struct Attempt {
    caller: Client,
    scope: Arc<Scope>,
    _flight: Flight,
    slot: String,
    uuid: String,
    body: Vec<u8>,
}
impl Attempt {
    async fn prepare<M: Message>(
        client: &Client,
        owner: i64,
        slot: String,
        build: impl Fn(&str) -> M,
    ) -> Result<(Self, M), E> {
        let caller = client.own_dialog_scope(owner).await?;
        let scope = Scope::capture(&caller).await?;
        caller.transfer_application_fence()?;
        let flight = scope.flight(&format!("community/{slot}"))?;
        let fresh = key()?;
        let candidate = build(&fresh).encode_to_vec();
        let inc = scope.cache_incarnation();
        let subject = slot.clone();
        let (uuid, body) = scope
            .store(move |db, p, s| db.retain_community(p, s, inc, &subject, &fresh, &candidate))
            .await?;
        if !crate::enrollment::uuid(&uuid)
            || !uuid.bytes().all(|b| !b.is_ascii_uppercase())
            || uuid.as_bytes()[14] != b'4'
            || !matches!(uuid.as_bytes()[19], b'8' | b'9' | b'a' | b'b')
        {
            return Err(E::Storage);
        }
        let request = build(&uuid);
        if request.encode_to_vec() != body {
            return Err(E::Conflict);
        }
        caller.transfer_application_fence()?;
        Ok((
            Self {
                caller,
                scope,
                _flight: flight,
                slot,
                uuid,
                body,
            },
            request,
        ))
    }
    async fn finish(self) -> Result<(), E> {
        self.caller.transfer_application_fence()?;
        let inc = self.scope.cache_incarnation();
        self.scope
            .store(move |db, p, s| {
                db.finish_community(p, s, inc, &self.slot, &self.uuid, &self.body)
            })
            .await?;
        self.caller.transfer_application_fence()?;
        Ok(())
    }
}

fn positive(id: i64) -> Result<(), E> {
    if id > 0 {
        Ok(())
    } else {
        Err(E::InvalidRequest)
    }
}
// A freshly generated or verified canonical v4 key; use its random low 60 bits.
fn numeric(key: &str) -> i64 {
    i64::from_str_radix(&key.replace('-', "")[17..], 16).expect("internal v4 uuid") + 1
}

impl Client {
    pub async fn delete_own_history(
        &self,
        owner: i64,
        target: p::Target,
    ) -> Result<Option<u64>, E> {
        let slot = format!("history/{}", crate::client::target_key_of(&target)?);
        let (a, r) = Attempt::prepare(self, owner, slot, |id| p::DeleteHistoryRequest {
            target: Some(target),
            revoke: Some(false),
            operation_id: id.into(),
            ..Default::default()
        })
        .await?;
        let reply = a.caller.messages().delete_history(r).await?;
        if !reply.success || reply.operation_id != a.uuid {
            return Err(E::Conflict);
        }
        match reply.completed {
            Some(true) => {
                a.finish().await?;
                Ok(None)
            }
            Some(false) => {
                a.scope.check()?;
                a.caller.transfer_application_fence()?;
                Ok(Some(reply.processed_count))
            }
            None => Err(E::Conflict),
        }
    }
    pub async fn start_private_bot(&self, owner: i64, bot: i64) -> Result<(), E> {
        positive(bot)?;
        let target = Some(p::Target {
            kind: Some(p::target::Kind::UserId(bot)),
        });
        let (a, r) = Attempt::prepare(self, owner, format!("bot/{bot}"), |id| p::StartBotRequest {
            bot: target,
            target,
            start_param: String::new(),
            idempotency_key: numeric(id),
        })
        .await?;
        let m = a
            .caller
            .messages()
            .start_bot(r)
            .await?
            .message
            .ok_or(E::Conflict)?;
        if m.target != target || m.message_id <= 0 {
            return Err(E::Conflict);
        }
        a.finish().await
    }
    pub async fn set_message_reaction(
        &self,
        owner: i64,
        target: p::Target,
        message: i64,
        emoji: Option<String>,
        recent: bool,
    ) -> Result<(), E> {
        positive(message)?;
        if emoji.as_ref().is_some_and(|s| s.is_empty() || s.len() > 64) || recent && emoji.is_none()
        {
            return Err(E::InvalidRequest);
        }
        let slot = format!(
            "reaction/{}/{message}",
            crate::client::target_key_of(&target)?
        );
        let (a, r) = Attempt::prepare(self, owner, slot, |id| p::SendReactionRequest {
            target: Some(target),
            message_id: message,
            reactions: emoji
                .iter()
                .map(|e| p::Reaction {
                    emoticon: e.clone(),
                    ..Default::default()
                })
                .collect(),
            save_to_recents: recent.then_some(true),
            operation_id: id.into(),
            ..Default::default()
        })
        .await?;
        let m = a
            .caller
            .messages()
            .send_reaction(r)
            .await?
            .message
            .ok_or(E::Conflict)?;
        if m.target != Some(target) || m.message_id != message {
            return Err(E::Conflict);
        }
        a.finish().await
    }
    pub async fn create_owned_group(
        &self,
        owner: i64,
        title: String,
        mut members: Vec<i64>,
    ) -> Result<(i64, String, Vec<i64>), E> {
        let name = title.trim();
        if name.is_empty()
            || name.len() > 1024
            || members.is_empty()
            || members.len() > 1000
            || members.iter().any(|n| *n <= 0 || *n == owner)
        {
            return Err(E::InvalidRequest);
        }
        members.sort_unstable();
        if members.windows(2).any(|w| w[0] == w[1]) {
            return Err(E::InvalidRequest);
        }
        let (a, r) = Attempt::prepare(self, owner, "group".into(), |id| p::CreateChatRequest {
            title: name.into(),
            user_ids: members.clone(),
            operation_id: numeric(id),
            ttl_period: None,
        })
        .await?;
        let reply = a.caller.messages().create_chat(r).await?;
        let chat = reply.chat.ok_or(E::Conflict)?;
        let mut missing: Vec<_> = reply.missing.into_iter().map(|m| m.user_id).collect();
        missing.sort_unstable();
        if chat.chat_id <= 0
            || chat.owner_id != owner
            || chat.chat_type != p::ChatType::Group as i32
            || missing.iter().any(|n| members.binary_search(n).is_err())
            || missing.windows(2).any(|w| w[0] == w[1])
        {
            return Err(E::Conflict);
        }
        a.finish().await?;
        Ok((chat.chat_id, chat.title, missing))
    }
    pub async fn change_boost_assignment(
        &self,
        owner: i64,
        revision: u64,
        assignment: p::apply_boosts_request::Assignment,
    ) -> Result<(), E> {
        use p::{apply_boosts_request::Assignment, room_query_target::Room};
        if revision == 0
            || matches!(&assignment,Assignment::Target(t) if !matches!(t.room,Some(Room::ChatId(1..) | Room::ChannelId(1..))))
        {
            return Err(E::InvalidRequest);
        }
        let (a, r) = Attempt::prepare(self, owner, "boost".into(), |id| p::ApplyBoostsRequest {
            request_id: id.into(),
            expected_revision: revision,
            assignment: Some(assignment),
        })
        .await?;
        let reply = a.caller.boosts().apply_boosts(r).await?;
        if reply.accepted_revision < revision
            || !reply
                .my_boosts
                .is_some_and(|m| m.revision >= reply.accepted_revision)
        {
            return Err(E::Conflict);
        }
        a.finish().await
    }
    pub async fn set_publication_like(&self, owner: i64, post: i64, liked: bool) -> Result<(), E> {
        positive(post)?;
        let (a, r) = Attempt::prepare(self, owner, format!("like/{post}"), |id| {
            p::SetPostLikeRequest {
                post_id: post,
                liked: Some(liked),
                request_id: id.into(),
            }
        })
        .await?;
        a.caller.social().set_post_like(r).await?;
        a.finish().await
    }
    pub async fn mark_viewed_daily(&self, owner: i64, daily: i64) -> Result<(), E> {
        positive(daily)?;
        let (a, r) = Attempt::prepare(self, owner, format!("seen/{daily}"), |id| {
            p::MarkDailySeenRequest {
                daily_id: daily,
                request_id: id.into(),
            }
        })
        .await?;
        a.caller.social().mark_daily_seen(r).await?;
        a.finish().await
    }
    pub async fn save_owned_daily(&self, owner: i64, daily: i64) -> Result<i64, E> {
        positive(daily)?;
        let (a, r) = Attempt::prepare(self, owner, format!("save/{daily}"), |id| {
            p::SaveDailyAsPostRequest {
                daily_id: daily,
                request_id: id.into(),
                post_audience: None,
            }
        })
        .await?;
        let result = a.caller.social().save_daily_as_post(r).await?.post_id;
        if result <= 0 {
            return Err(E::Conflict);
        }
        a.finish().await?;
        Ok(result)
    }
    pub async fn delete_owned_publication(
        &self,
        owner: i64,
        kind: Kind,
        item: i64,
    ) -> Result<(), E> {
        positive(item)?;
        match kind {
            Kind::Daily => {
                let (a, r) = Attempt::prepare(self, owner, format!("delete/daily/{item}"), |id| {
                    p::DeleteDailyRequest {
                        daily_id: item,
                        request_id: id.into(),
                    }
                })
                .await?;
                a.caller.social().delete_daily(r).await?;
                a.finish().await
            }
            Kind::Post => {
                let (a, r) = Attempt::prepare(self, owner, format!("delete/post/{item}"), |id| {
                    p::DeletePostRequest {
                        post_id: item,
                        request_id: id.into(),
                    }
                })
                .await?;
                a.caller.social().delete_post(r).await?;
                a.finish().await
            }
        }
    }
    pub async fn edit_owned_publication(
        &self,
        owner: i64,
        kind: Kind,
        item: i64,
        text: Option<String>,
        mut audience: Option<p::SocialAudience>,
    ) -> Result<(), E> {
        positive(item)?;
        if text.is_none() && audience.is_none() || text.as_ref().is_some_and(|s| s.len() >= 65536) {
            return Err(E::InvalidRequest);
        }
        if let Some(a) = &mut audience {
            if a.user_ids.len() > 1000 || !valid_policy(owner, a) {
                return Err(E::InvalidRequest);
            }
            a.user_ids.sort_unstable();
        }
        let caption = text.map(|text| p::SocialCaption {
            text,
            ..Default::default()
        });
        match kind {
            Kind::Daily => {
                let (a, r) = Attempt::prepare(self, owner, format!("edit/daily/{item}"), |id| {
                    p::EditDailyRequest {
                        daily_id: item,
                        request_id: id.into(),
                        caption: caption.clone(),
                        audience: audience.clone(),
                    }
                })
                .await?;
                a.caller.social().edit_daily(r).await?;
                a.finish().await
            }
            Kind::Post => {
                let (a, r) = Attempt::prepare(self, owner, format!("edit/post/{item}"), |id| {
                    p::EditPostRequest {
                        post_id: item,
                        request_id: id.into(),
                        caption: caption.clone(),
                        audience: audience.clone(),
                    }
                })
                .await?;
                a.caller.social().edit_post(r).await?;
                a.finish().await
            }
        }
    }
}
