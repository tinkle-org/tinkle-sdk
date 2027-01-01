//! Discovery belongs to the supervisor. A list establishes membership;
//! exact disclosure establishes the body, never a file lease.
use super::super::daily_tray::now;
use super::*;
use std::collections::BTreeSet;
use tinkle_sdk_storage::daily_tray::{
    social::{Body, Collection},
    LocalDailyBadge,
};
use Collection::*;

struct Scan<'a> {
    client: &'a Client,
    owner: i64,
    revision: u64,
    remaining: usize,
    unsupported: &'a mut HashSet<&'static str>,
}

fn millis(t: prost_types::Timestamp) -> i64 {
    t.seconds * 1000 + i64::from(t.nanos / 1_000_000)
}

fn identity(
    author: i64,
    t: prost_types::Timestamp,
    media: &[p::SocialMedia],
) -> Result<[u8; 32], TinkleError> {
    let mut hash = Sha256::new();
    hash.update(author.to_be_bytes());
    hash.update(t.encode_length_delimited_to_vec());
    for entry in media {
        crate::client::publication_viewer::access::validate_media(entry)?;
        hash.update(entry.encode_length_delimited_to_vec());
    }
    Ok(hash.finalize().into())
}

type Order = (i64, i32, i64);
struct Entry {
    order: Order,
    author: i64,
    body: Body,
}

impl Scan<'_> {
    async fn read<T: Message + Default>(
        &mut self,
        method: &'static str,
        request: &impl Message,
        output: &str,
    ) -> Result<T, TinkleError> {
        self.client.check_owner_read(Some(self.owner))?;
        let g = self.client.call_generation.as_ref().ok_or_else(invalid)?;
        if g.daily_revision.load(Ordering::SeqCst) != self.revision {
            return Err(invalid());
        }
        let wire = Zeroizing::new(self.client.update_rpc(method, request).await.inspect_err(
            |e| {
                if e.code() == crate::ErrorCode::Unimplemented {
                    self.unsupported.insert(method);
                }
            },
        )?);
        self.client.check_owner_read(Some(self.owner))?;
        if g.daily_revision.load(Ordering::SeqCst) != self.revision {
            return Err(invalid());
        }
        self.remaining = self.remaining.checked_sub(wire.len()).ok_or_else(invalid)?;
        exact_fields(output, &wire)?;
        T::decode(wire.as_slice()).map_err(|_| invalid())
    }

    async fn daily(
        &mut self,
        mut row: p::Daily,
        author: i64,
        archive: bool,
    ) -> Result<Entry, TinkleError> {
        let daily_id = row.daily_id;
        let t = timestamp(row.published_at)?;
        let end = millis(timestamp(row.expires_at)?);
        if author != row.author_id || archive != (end <= now()?) || millis(t) > now()? {
            return Err(invalid());
        }
        daily_snapshot(row.clone(), &format!("user:{}", self.owner), true)?;
        let response: p::GetDailyResponse = self
            .read(
                rpc::GET_DAILY,
                &p::GetDailyRequest { daily_id },
                ".tinkle.v1.GetDailyResponse",
            )
            .await?;
        let mut exact = response.daily.ok_or_else(invalid)?;
        let seen = row.seen || exact.seen;
        row.seen = false;
        exact.seen = false;
        if exact != row {
            return Err(invalid());
        }
        Ok(Entry {
            order: (t.seconds, t.nanos, daily_id),
            author,
            body: Body {
                item: daily_id,
                revision: row.revision,
                media: identity(author, t, row.media.as_slice())?,
                bytes: row.encode_to_vec(),
                seen,
            },
        })
    }

    async fn post(&mut self, row: p::Post, author: Option<i64>) -> Result<Entry, TinkleError> {
        let post_id = row.post_id;
        let t = timestamp(row.published_at)?;
        if author.is_some_and(|id| id != row.author_id) || millis(t) > now()? {
            return Err(invalid());
        }
        post(row.clone(), &format!("user:{}", self.owner), true)?;
        let response: p::GetPostResponse = self
            .read(
                rpc::GET_POST,
                &p::GetPostRequest { post_id },
                ".tinkle.v1.GetPostResponse",
            )
            .await?;
        if response.post.as_ref() != Some(&row) {
            return Err(invalid());
        }
        Ok(Entry {
            order: (t.seconds, t.nanos, post_id),
            author: row.author_id,
            body: Body {
                item: post_id,
                revision: row.revision,
                media: identity(row.author_id, t, &row.media)?,
                bytes: row.encode_to_vec(),
                seen: false,
            },
        })
    }

    async fn available(&mut self, list: Collection) -> Result<Option<Vec<Entry>>, TinkleError> {
        let (method, exact) = match list {
            Active(_) => (rpc::LIST_DAILIES, rpc::GET_DAILY),
            Archive => (rpc::LIST_DAILY_ARCHIVE, rpc::GET_DAILY),
            Profile(_) => (rpc::LIST_POSTS, rpc::GET_POST),
            Feed => (rpc::LIST_POST_FEED, rpc::GET_POST),
        };
        if self.unsupported.contains(method) || self.unsupported.contains(exact) {
            return Ok(None);
        }
        match self.collect(list).await {
            Err(e) if e.code() == crate::ErrorCode::Unimplemented => Ok(None),
            other => other.map(Some),
        }
    }

    async fn collect(&mut self, list: Collection) -> Result<Vec<Entry>, TinkleError> {
        let mut rows = Vec::new();
        let mut tokens = HashSet::new();
        let mut ids = HashSet::new();
        let mut page_token = None;
        let page_size = Some(100);
        loop {
            let before = rows.len();
            let next = match list {
                Active(user_id) => {
                    let page: p::ListDailiesResponse = self
                        .read(
                            rpc::LIST_DAILIES,
                            &p::ListDailiesRequest {
                                user_id,
                                page_size,
                                page_token,
                            },
                            ".tinkle.v1.ListDailiesResponse",
                        )
                        .await?;
                    for row in page.dailies {
                        rows.push(self.daily(row, user_id, false).await?)
                    }
                    page.next_page_token
                }
                Archive => {
                    let page: p::ListDailyArchiveResponse = self
                        .read(
                            rpc::LIST_DAILY_ARCHIVE,
                            &p::ListDailyArchiveRequest {
                                page_size,
                                page_token,
                            },
                            ".tinkle.v1.ListDailyArchiveResponse",
                        )
                        .await?;
                    for row in page.dailies {
                        rows.push(self.daily(row, self.owner, true).await?)
                    }
                    page.next_page_token
                }
                Profile(user_id) => {
                    let page: p::ListPostsResponse = self
                        .read(
                            rpc::LIST_POSTS,
                            &p::ListPostsRequest {
                                user_id,
                                page_size,
                                page_token,
                            },
                            ".tinkle.v1.ListPostsResponse",
                        )
                        .await?;
                    for row in page.posts {
                        rows.push(self.post(row, Some(user_id)).await?)
                    }
                    page.next_page_token
                }
                Feed => {
                    let page: p::ListPostFeedResponse = self
                        .read(
                            rpc::LIST_POST_FEED,
                            &p::ListPostFeedRequest {
                                page_size,
                                page_token,
                            },
                            ".tinkle.v1.ListPostFeedResponse",
                        )
                        .await?;
                    for row in page.posts {
                        rows.push(self.post(row, None).await?)
                    }
                    page.next_page_token
                }
            };
            if rows.len() - before > 100 || rows[before..].iter().any(|r| !ids.insert(r.body.item))
            {
                return Err(invalid());
            }
            let Some(token) = next else { break };
            if !(1..=1024).contains(&token.len())
                || tokens.len() >= 9
                || !tokens.insert(token.clone())
            {
                return Err(invalid());
            }
            page_token = Some(token);
        }
        if rows.windows(2).any(|w| {
            if matches!(list, Active(_)) {
                w[0].order >= w[1].order
            } else {
                w[0].order <= w[1].order
            }
        }) {
            return Err(invalid());
        }
        Ok(rows)
    }
}

pub(in crate::client::cloud::updates) async fn refresh(
    client: &Client,
    pass: &Pass,
    revision: u64,
    badges: &[LocalDailyBadge],
    deadlines: &std::collections::HashMap<i64, prost_types::Timestamp>,
    unsupported: &mut HashSet<&'static str>,
) -> Result<Vec<(Collection, Vec<Body>)>, TinkleError> {
    let owner = client.publication_owner(pass)?;
    let mut scan = Scan {
        client,
        owner,
        revision,
        remaining: 4 * 1024 * 1024,
        unsupported,
    };
    let mut lists = Vec::new();
    let mut profiles = BTreeSet::from([owner]);
    let mut last = None;
    for badge in badges {
        let list = Active(badge.user_id);
        profiles.insert(badge.user_id);
        let Some(entries) = scan.available(list).await? else {
            continue;
        };
        let first = entries.first().ok_or_else(invalid)?.order;
        let latest = entries.last().ok_or_else(invalid)?.order;
        let order = (latest.0, latest.1, badge.user_id);
        let earliest = deadlines.get(&badge.user_id).ok_or_else(invalid)?;
        if last.is_some_and(|previous| previous <= order)
            || (first.0 + 86400, first.1) != (earliest.seconds, earliest.nanos)
            || badge.unseen != entries.iter().any(|r| !r.body.seen)
        {
            return Err(invalid());
        }
        last = Some(order);
        lists.push((list, entries.into_iter().map(|r| r.body).collect()));
    }
    for list in [Archive, Feed] {
        let Some(entries) = scan.available(list).await? else {
            continue;
        };
        profiles.extend(entries.iter().map(|r| r.author));
        lists.push((list, entries.into_iter().map(|r| r.body).collect()));
    }
    let mut offset = 0;
    while let Ok(Some(page)) = client
        .local_contacts(owner, String::new(), offset, 100)
        .await
    {
        profiles.extend(page.contacts.iter().map(|c| c.user_id));
        let Some(next) = page.next_offset else { break };
        if next <= offset || next >= 1000 {
            break;
        }
        offset = next;
    }
    for author in profiles {
        let list = Profile(author);
        let Some(entries) = scan.available(list).await? else {
            continue;
        };
        lists.push((list, entries.into_iter().map(|r| r.body).collect()));
    }
    Ok(lists)
}
