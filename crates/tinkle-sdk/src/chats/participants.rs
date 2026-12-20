//! Disclosed prefixes in server order. Neither a local page nor a miss starts repair.
use super::{engagement, snapshots::Cache, Chat, LocalCoverage, StorageError, TinkleError};
use crate::recent_reactions::RecentReaction;
use prost::Message;
use std::collections::{HashMap, HashSet};
use tinkle_sdk_schema::{methods::messagesservice as rpc, proto as p};
use tinkle_sdk_storage::{participants::Repair, updates::RecentReactions};

/// One disclosed choice. A peer may have more than one distinct reaction.
pub struct Reactor {
    pub peer_id: i64,
    pub reaction: RecentReaction,
}

/// Coverage and count refer to the filtered list, not just this window.
pub struct LocalReactorPage {
    pub revision: i64,
    pub coverage: LocalCoverage,
    pub total_count: Option<i64>,
    pub older: Option<String>,
    pub reactors: Vec<Reactor>,
}

/// Distinct voters. Only complete coverage can establish an empty list.
pub struct LocalVoterPage {
    pub revision: i64,
    pub coverage: LocalCoverage,
    pub total_count: Option<i64>,
    pub older: Option<String>,
    pub voters: Vec<i64>,
}

/// SQLite-only projection. No side-loaded users, timestamps or network cursors.
#[derive(Message)]
pub(crate) struct Projection {
    #[prost(message, optional, tag = "1")]
    pub summary: Option<p::MessageReactions>,
    #[prost(message, optional, tag = "2")]
    pub reactors: Option<p::ListMessageReactionsResponse>,
    #[prost(message, optional, tag = "3")]
    pub voters: Option<p::GetPollVotesResponse>,
}

fn invalid() -> StorageError {
    StorageError::Corrupt("invalid participant projection".into())
}

pub(crate) fn subject(job: &Repair, owner: i64) -> Option<p::Message> {
    let m = p::Message::decode(job.body()).ok()?;
    let identity = (m.message_id, m.from_id, m.accept_seq?, m.body_revision?);
    (identity == job.identity()
        && m.from_id > 0
        && m.target == Some(super::snapshots::canonical(job.target()).ok()?)
        && !matches!(m.target?.kind, Some(p::target::Kind::UserId(id)) if id == owner)
        && super::snapshots::visible_for(&format!("user:{owner}"), &m)
        && engagement::valid_engagement(&m))
    .then_some(m)
}

pub(crate) fn public_poll(m: &p::Message) -> Option<&p::Poll> {
    engagement::poll(m).filter(|p| p.public_voters && engagement::valid_poll(p))
}

// Missing message summaries may be supplemented but never patched into a revisioned body.
impl Projection {
    pub(crate) fn validate(&self, m: &mut p::Message) -> Result<(), StorageError> {
        if let Some(s) = &self.summary {
            if m.reactions.is_some() || !s.recent_reactions.is_empty() {
                return Err(invalid());
            }
            m.reactions = Some(s.clone());
        }
        engagement::summary(m)?;
        if let Some(list) = &self.reactors {
            let s = m.reactions.as_ref().ok_or_else(invalid)?;
            let mut counts: HashMap<_, _> = s
                .results
                .iter()
                .filter_map(|r| r.reaction.as_ref().map(|key| (key, r.count)))
                .collect();
            let total: i64 = counts.values().copied().map(i64::from).sum();
            if total != i64::from(list.count) || list.reactions.len() as i64 > total {
                return Err(invalid());
            }
            let mut seen = HashSet::new();
            for row in &list.reactions {
                let key = row.reaction.as_ref().ok_or_else(invalid)?;
                let left = counts.get_mut(key).ok_or_else(invalid)?;
                if row.peer_id <= 0 || *left == 0 || !seen.insert((row.peer_id, key)) {
                    return Err(invalid());
                }
                *left -= 1;
            }
        }
        if let Some(list) = &self.voters {
            let poll = public_poll(m).ok_or_else(invalid)?;
            let mut seen = HashSet::new();
            let mut counts = HashMap::new();
            if list.count < 0 || list.voters.len() > list.count as usize {
                return Err(invalid());
            }
            for v in &list.voters {
                let mut options = HashSet::new();
                if v.user_id <= 0
                    || !seen.insert(v.user_id)
                    || v.options.is_empty()
                    || (!poll.multiple_choice && v.options.len() != 1)
                {
                    return Err(invalid());
                }
                for option in &v.options {
                    if !options.insert(option) || !poll.answers.iter().any(|a| a.option == option) {
                        return Err(invalid());
                    }
                    *counts.entry(option).or_insert(0) += 1;
                }
            }
            if let Some(r) = &poll.results {
                let complete = list.voters.len() == list.count as usize;
                if r.total_voters != list.count
                    || r.results.iter().any(|a| {
                        let n = counts.get(&a.option).copied().unwrap_or(0);
                        n > a.voters || (complete && n != a.voters)
                    })
                {
                    return Err(invalid());
                }
            }
        }
        Ok(())
    }
}

pub(super) fn supplement(
    cache: &Cache<'_>,
    deployment: &str,
    key: &str,
    m: &mut p::Message,
) -> Result<Projection, StorageError> {
    let Some(revision) = m.body_revision else {
        return Ok(Projection::default());
    };
    let Some(bytes) =
        cache
            .db
            .participant_page(cache.principal, deployment, key, m.message_id, revision)?
    else {
        return Ok(Projection::default());
    };
    let data = Projection::decode(bytes.as_slice()).map_err(|_| invalid())?;
    data.validate(m)?;
    Ok(data)
}

fn check(limit: u32, handles: &[Option<&str>]) -> Result<(), TinkleError> {
    if !(1..=100).contains(&limit) || handles.iter().flatten().any(|s| s.len() > 64) {
        return Err(TinkleError::Codec("invalid participant page".into()));
    }
    Ok(())
}

fn window<T>(
    cache: &Cache<'_>,
    binding: &[u8],
    cursor: Option<String>,
    limit: u32,
    rows: &mut Vec<T>,
    total: Option<i64>,
) -> Result<(LocalCoverage, Option<String>), StorageError> {
    let start = cache
        .pages
        .resolve::<usize>(cursor.as_deref(), binding)?
        .unwrap_or(0);
    let coverage = match total {
        Some(n) if n == rows.len() as i64 => LocalCoverage::Complete,
        None if rows.is_empty() => LocalCoverage::Unknown,
        _ => LocalCoverage::Partial,
    };
    let end = start + limit as usize;
    let older = (end < rows.len())
        .then(|| cache.pages.issue(binding, end))
        .transpose()?;
    rows.truncate(end);
    rows.drain(..start.min(rows.len()));
    Ok((coverage, older))
}

impl Chat {
    /// Read 1–100 cached reactors, optionally matching an exact reaction version.
    pub async fn local_reactors(
        &self,
        message_id: i64,
        reaction: Option<RecentReaction>,
        cursor: Option<String>,
        limit: u32,
    ) -> Result<LocalReactorPage, TinkleError> {
        check(limit, &[cursor.as_deref()])?;
        let filter = RecentReactions::new(reaction.into_iter().collect())
            .map_err(|_| TinkleError::Codec("invalid reaction".into()))?
            .into_items()
            .pop()
            .map(engagement::reaction);
        self.scope.check(&self.client)?;
        self.client
            .cache_read_admission(rpc::LIST_MESSAGE_REACTIONS, &self.scope.principal)?;
        let deployment = self.client.recipient_deployment().await?;
        let key = self.key.clone();
        self.engagement(message_id, move |cache, revision, message| {
            let mut binding = format!("reactors:{deployment}:{key}:{message_id}:").into_bytes();
            if let Some(f) = &filter {
                binding.extend(f.encode_to_vec());
            }
            let mut reactors = Vec::new();
            let mut total_count = None;
            if let Some(mut m) = message {
                if let Some(list) = supplement(cache, &deployment, &key, &mut m)?.reactors {
                    total_count = Some(match &filter {
                        None => i64::from(list.count),
                        Some(f) => m
                            .reactions
                            .iter()
                            .flat_map(|s| &s.results)
                            .find(|r| r.reaction.as_ref() == Some(f))
                            .map_or(0, |r| i64::from(r.count)),
                    });
                    for row in list.reactions {
                        let r = row.reaction.ok_or_else(invalid)?;
                        if filter.as_ref().is_some_and(|f| f != &r) {
                            continue;
                        }
                        let reaction = match r.asset_version {
                            Some(asset_version) => RecentReaction::Custom {
                                asset_version,
                                custom_emoji_id: r.custom_emoji_id,
                                emoticon: r.emoticon,
                            },
                            None => RecentReaction::Plain {
                                emoticon: r.emoticon,
                            },
                        };
                        reactors.push(Reactor {
                            peer_id: row.peer_id,
                            reaction,
                        });
                    }
                }
            }
            let (coverage, older) =
                window(cache, &binding, cursor, limit, &mut reactors, total_count)?;
            Ok(LocalReactorPage {
                revision,
                coverage,
                total_count,
                older,
                reactors,
            })
        })
        .await
    }

    /// Read 1–100 disclosed voters. An option must be a handle issued by local_poll.
    pub async fn local_poll_voters(
        &self,
        message_id: i64,
        option: Option<String>,
        cursor: Option<String>,
        limit: u32,
    ) -> Result<LocalVoterPage, TinkleError> {
        check(limit, &[cursor.as_deref(), option.as_deref()])?;
        self.scope.check(&self.client)?;
        self.client
            .cache_read_admission(rpc::GET_POLL_VOTES, &self.scope.principal)?;
        let deployment = self.client.recipient_deployment().await?;
        let key = self.key.clone();
        self.engagement(message_id, move |cache, revision, message| {
            let mut binding = format!("voters:{deployment}:{key}:{message_id}:").into_bytes();
            let mut voters = Vec::new();
            let mut total_count = None;
            if let Some(mut m) = message.filter(|m| public_poll(m).is_some()) {
                let data = supplement(cache, &deployment, &key, &mut m)?;
                let poll = public_poll(&m).ok_or_else(invalid)?;
                let filter = option
                    .map(|h| engagement::resolve_poll_option(cache, &key, message_id, poll, &h))
                    .transpose()?;
                if let Some(f) = &filter {
                    binding.extend_from_slice(f);
                }
                if let Some(list) = data.voters {
                    let complete = list.voters.len() == list.count as usize;
                    voters.extend(
                        list.voters
                            .into_iter()
                            .filter(|v| filter.as_ref().is_none_or(|f| v.options.contains(f)))
                            .map(|v| v.user_id),
                    );
                    total_count = match filter {
                        None => Some(i64::from(list.count)),
                        Some(_) if complete => Some(voters.len() as i64),
                        Some(f) => poll
                            .results
                            .iter()
                            .flat_map(|r| &r.results)
                            .find(|r| r.option == f)
                            .map(|r| i64::from(r.voters)),
                    };
                }
            } else if option.is_some() {
                return Err(StorageError::CacheScopeChanged);
            }
            let (coverage, older) =
                window(cache, &binding, cursor, limit, &mut voters, total_count)?;
            Ok(LocalVoterPage {
                revision,
                coverage,
                total_count,
                older,
                voters,
            })
        })
        .await
    }
}
