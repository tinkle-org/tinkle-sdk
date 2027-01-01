//! Foreground keyed community mutations. There is no startup replay or dispatch by method name.
use crate::sending::direct::rooms;
use crate::{
    publications::{key, valid_policy, Kind},
    sending::{Flight, Scope},
    Client, SendError as E,
};
use prost::Message;
use std::sync::Arc;
use tinkle_sdk_schema::methods::messagesservice::{CREATE_CHAT, START_BOT};
use tinkle_sdk_schema::proto as p;

mod boosts;
pub(crate) mod engagement;

pub(crate) fn valid_operation_key(uuid: &str) -> bool {
    crate::enrollment::uuid(uuid)
        && uuid.bytes().all(|b| !b.is_ascii_uppercase())
        && uuid.as_bytes()[14] == b'4'
        && matches!(uuid.as_bytes()[19], b'8' | b'9' | b'a' | b'b')
}

struct Attempt {
    caller: Client,
    owner: i64,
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
        let admission = caller.background_clone();
        let (live, _waiter) = tokio::sync::oneshot::channel::<()>();
        let (uuid, body) = scope
            .store(move |db, p, s| {
                db.retain_community_fenced(p, s, inc, &subject, &fresh, &candidate, || {
                    !live.is_closed() && admission.check_owner_read(Some(owner)).is_ok()
                })
            })
            .await?;
        if !valid_operation_key(&uuid) {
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
                owner,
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
        crate::chats::engagement::active(&self.caller)?;
        let scope = self.scope.clone();
        let caller = self.caller.background_clone();
        let inc = scope.cache_incarnation();
        // The SQLite worker can outlive the caller while waiting for a writer.
        let (live, _waiter) = tokio::sync::oneshot::channel::<()>();
        self.scope
            .store(move |db, p, s| {
                db.finish_community_fenced(p, s, inc, &self.slot, &self.uuid, &self.body, || {
                    !live.is_closed()
                        && scope.check().is_ok()
                        && caller.check_read_owner(self.owner).is_ok()
                })
            })
            .await?;
        crate::chats::engagement::active(&self.caller)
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
        let id = match target.kind.ok_or(E::InvalidRequest)? {
            p::target::Kind::UserId(id) => crate::ChatId::User(id),
            p::target::Kind::ChatId(id) => crate::ChatId::Room(id),
        };
        self.chat(id)?.delete_own_history_step(owner).await
    }
    /// Start a private bot interaction for the admitted owner. An explicit retry
    /// of a pending interaction uses the same key. Success grants no DM rights.
    pub async fn start_private_bot(&self, owner: i64, bot: i64) -> Result<(), E> {
        positive(bot)?;
        if bot == owner {
            return Err(E::InvalidRequest);
        }
        let target = Some(p::Target {
            kind: Some(p::target::Kind::UserId(bot)),
        });
        let (a, _) = Attempt::prepare(self, owner, format!("bot/{bot}"), |id| p::StartBotRequest {
            bot: target,
            target,
            start_param: String::new(),
            idempotency_key: numeric(id),
        })
        .await?;
        rooms::retained::<p::StartBotResponse>(&a.caller, START_BOT, &a.body).await?;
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
        let request = p::SendReactionRequest {
            target: Some(target),
            message_id: message,
            reactions: emoji
                .into_iter()
                .map(|emoticon| p::Reaction {
                    emoticon,
                    ..Default::default()
                })
                .collect(),
            save_to_recents: recent.then_some(true),
            ..Default::default()
        };
        let prepared = engagement::prepare(self, owner, request).await?;
        let id = match target.kind.ok_or(E::InvalidRequest)? {
            p::target::Kind::UserId(id) => crate::ChatId::User(id),
            p::target::Kind::ChatId(id) => crate::ChatId::Room(id),
        };
        let chat = prepared.attempt.caller.chat(id)?;
        // Both writers own the same slot. An exact retry through this entry must
        // not retire a cached replacement on a target-only acknowledgement.
        match chat.subject(message, vec![]).await {
            Ok(subject) => return engagement::replace(&chat, owner, subject, prepared).await,
            Err(E::NotFound) => {}
            Err(error) => return Err(error),
        }
        let socket = prepared
            .attempt
            .caller
            .bound_transfer_generation()
            .ok_or(E::ScopeChanged)?;
        let _dispatch = tokio::select! { biased;
            _ = socket.closed.cancelled() => return Err(E::ScopeChanged),
            guard = socket.engagement_dispatch.clone().read_owned() => guard,
        };
        engagement::reserve_uncached(&prepared.attempt, &prepared.frozen).await?;
        Box::pin(engagement::dispatch(owner, &prepared, None)).await
    }
    /// Create a group with 1–100 distinct invitees other than the owner.
    /// Returns the room ID, confirmed title and sorted missing invitee IDs, not a roster.
    /// A pending creation can only be retried with the same trimmed title and member set.
    pub async fn create_owned_group(
        &self,
        owner: i64,
        title: String,
        mut members: Vec<i64>,
    ) -> Result<(i64, String, Vec<i64>), E> {
        let name = title.trim();
        if !rooms::title(name)
            || members.is_empty()
            || members.len() > 100
            || members.iter().any(|n| *n <= 0 || *n == owner)
        {
            return Err(E::InvalidRequest);
        }
        members.sort_unstable();
        if members.windows(2).any(|w| w[0] == w[1]) {
            return Err(E::InvalidRequest);
        }
        let (a, _) = Attempt::prepare(self, owner, "group".into(), |id| p::CreateChatRequest {
            title: name.into(),
            user_ids: members.clone(),
            operation_id: numeric(id),
            ttl_period: None,
        })
        .await?;
        let reply =
            rooms::retained::<p::CreateChatResponse>(&a.caller, CREATE_CHAT, &a.body).await?;
        let chat = reply.chat.ok_or(E::Conflict)?;
        let mut missing: Vec<_> = reply.missing.into_iter().map(|m| m.user_id).collect();
        missing.sort_unstable();
        a.finish().await?;
        Ok((chat.chat_id, chat.title, missing))
    }
    /// Submit one assignment or release using the owner's inventory revision.
    /// After a lost reply, explicitly retry the same revision and assignment.
    /// A matching inventory or a generic conflict cannot settle the retained key.
    ///
    /// A fresh command checks the selected revision before journaling the
    /// previous room. An exact retry does not repeat that precondition.
    /// Success confirms acceptance only. Refresh the owner's inventory and
    /// reauthorize each displayed room separately, including the prior room on
    /// a move or release. The slot may already have expired or moved again.
    pub async fn change_boost_assignment(
        &self,
        owner: i64,
        revision: u64,
        assignment: p::apply_boosts_request::Assignment,
    ) -> Result<(), E> {
        self.dispatch_boost(owner, revision, assignment, None).await
    }

    /// Assign or move to a room, or release with `None`. A retry requires an
    /// exact outstanding change; a new intent requires no outstanding change.
    pub async fn submit_boost_assignment(
        &self,
        owner: i64,
        owner_revision: u64,
        destination: Option<crate::chats::BoostRoom>,
        retry: bool,
    ) -> Result<(), E> {
        use crate::chats::BoostRoom;
        use p::{apply_boosts_request::Assignment, room_query_target::Room};
        let assignment = match destination {
            None => Assignment::Release(()),
            Some(room) => Assignment::Target(p::RoomQueryTarget {
                room: Some(match room {
                    BoostRoom::Group(id) => Room::ChatId(id),
                    BoostRoom::Channel(id) => Room::ChannelId(id),
                }),
            }),
        };
        self.dispatch_boost(owner, owner_revision, assignment, Some(retry))
            .await
    }

    async fn dispatch_boost(
        &self,
        owner: i64,
        revision: u64,
        assignment: p::apply_boosts_request::Assignment,
        retry: Option<bool>,
    ) -> Result<(), E> {
        let (a, r) = Attempt::prepare_boost(self, owner, revision, assignment, retry).await?;
        let writer = a.caller.background_clone();
        let reply = tokio_util::task::AbortOnDropHandle::new(tokio::spawn(async move {
            writer.boosts().apply_boosts(r).await
        }))
        .await
        .map_err(|_| E::ScopeChanged)??;
        #[cfg(tinkle_boost_rejection)]
        if let Some(rejection) = reply.stale_first_execution {
            if rejection.request_id != a.uuid || rejection.expected_revision != revision {
                return Err(E::ScopeChanged);
            }
            // A rejection changes neither room. Delete only this exact
            // retained request and its dependent origin, never queue repairs.
            // A replaced journal is not a settled stale precondition.
            a.finish().await.map_err(|error| match error {
                E::Conflict => E::ScopeChanged,
                other => other,
            })?;
            return Err(E::Conflict);
        }
        if reply.accepted_revision < revision
            || !reply
                .my_boosts
                .is_some_and(|m| m.revision >= reply.accepted_revision)
        {
            return Err(E::Conflict);
        }
        let unchanged_expiry = reply
            .my_boosts
            .filter(|m| m.revision == revision)
            .and_then(|m| m.slot)
            .map(|slot| slot.expires_at);
        a.accept_boost(
            assignment,
            reply.accepted_revision > revision,
            unchanged_expiry,
        )
        .await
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
        crate::chats::engagement::active(&a.caller)?;
        let scope = a.scope.clone();
        let caller = a.caller.background_clone();
        let (live, _waiter) = tokio::sync::oneshot::channel::<()>();
        a.scope
            .store(move |db, p, s| {
                db.finish_saved_daily(
                    p,
                    s,
                    scope.cache_incarnation(),
                    (daily, result),
                    (&a.uuid, &a.body),
                    || {
                        !live.is_closed()
                            && scope.check().is_ok()
                            && caller.check_read_owner(owner).is_ok()
                    },
                )
            })
            .await?;
        crate::chats::engagement::active(&a.caller)?;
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
