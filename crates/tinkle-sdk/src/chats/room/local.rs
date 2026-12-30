use super::*;
use crate::{
    chats::{closed, pagination::PageScope, read_db, Chat},
    client::self_profile::account_scope,
    TinkleError,
};
use prost::Message;
use sha2::{Digest, Sha256};
use std::collections::HashMap;
use tinkle_sdk_schema::proto::{self as p, ChannelParticipantRole as Role};
use tinkle_sdk_storage::{
    Storage,
    StorageError::{self, CacheScopeChanged},
};

#[derive(Clone, Copy, Debug)]
enum Query {
    Details,
    Authority,
    Member(i64),
    Members(RoomMemberFilter),
    Requests,
}

struct Selection {
    revision: i64,
    details: Option<RoomDetails>,
    members: Vec<RoomMember>,
    requests: Vec<JoinRequest>,
    coverage: LocalCoverage,
    next: Option<String>,
}

/// A new sealed observation always has fresh ciphertext, even if the visible
/// rows compare equal. Claim tickets change earlier, before a page is committed.
struct Source {
    principal: String,
    deployment: String,
    id: i64,
    session: Option<([u8; 16], u64)>,
    basic: bool,
}

impl Source {
    fn bytes(&self, db: &Storage) -> Result<Option<Vec<u8>>, StorageError> {
        match self.session {
            Some((session, cache)) => db.room_state(
                &self.principal,
                &self.deployment,
                cache,
                session,
                self.id,
                RoomProjection::now()?,
            ),
            None if self.basic => db.basic_room(&self.principal, &self.deployment, self.id),
            None => Ok(None),
        }
    }
}

impl RoomProjection {
    pub(crate) fn valid_photo(photo: &p::ChatPhoto) -> bool {
        photo.photo_id > 0
            && photo.file_id > 0
            && photo.photo_id != photo.file_id
            && photo.representation_revision != Some(0)
    }

    pub(crate) fn valid_ttl(ttl: i32) -> bool {
        (0..=31_536_000).contains(&ttl)
    }

    fn selected(&self, query: Query, owner: i64) -> (Vec<&RoomRow>, LocalCoverage) {
        use LocalCoverage::*;
        if let Query::Member(id) = query {
            // The viewer's own role always requires an exact read. A roster
            // entry cannot fill a withheld GetParticipant result.
            let row = self.exact.iter().find(|r| r.id == id).or_else(|| {
                if id == owner {
                    return None;
                }
                [&self.restricted, &self.members]
                    .into_iter()
                    .flatten()
                    .flat_map(|l| &l.rows)
                    .find(|r| r.id == id)
            });
            return (row.into_iter().collect(), Unknown);
        }
        let list = match query {
            Query::Requests => &self.requests,
            Query::Members(RoomMemberFilter::Restricted) => &self.restricted,
            Query::Members(_) => &self.members,
            _ => return (vec![], Unknown),
        };
        let Some(list) = list else {
            return (vec![], Unknown);
        };
        let admins = matches!(query, Query::Members(RoomMemberFilter::Admins));
        let rows = list
            .rows
            .iter()
            .filter(|r| !admins || matches!(r.role(), Role::Admin | Role::Owner))
            .collect();
        (rows, if list.complete { Complete } else { Partial })
    }
}

impl Chat {
    /// Management depends on the disclosed actor, never the contact directory.
    pub(crate) async fn room_authority(&self) -> Result<Option<RoomDetails>, TinkleError> {
        Ok(self
            .room_selection(Query::Authority, None, 1)
            .await?
            .details)
    }

    /// Return the last disclosed details and exact viewer observation, if current.
    pub async fn local_room_details(&self) -> Result<LocalRoomDetails, TinkleError> {
        let s = self.room_selection(Query::Details, None, 1).await?;
        Ok(LocalRoomDetails {
            revision: s.revision,
            details: s.details,
        })
    }

    /// Look up a disclosed member locally. Absence is not proof of non-membership.
    pub async fn local_room_member(&self, user_id: i64) -> Result<LocalRoomMember, TinkleError> {
        if user_id <= 0 {
            return Err(TinkleError::Configuration(
                "positive member required".into(),
            ));
        }
        let mut s = self.room_selection(Query::Member(user_id), None, 1).await?;
        Ok(LocalRoomMember {
            revision: s.revision,
            member: s.members.pop(),
        })
    }

    /// Page through committed rows only. A live multi-page traversal stays partial.
    pub async fn local_room_members(
        &self,
        filter: RoomMemberFilter,
        cursor: Option<String>,
        limit: u32,
    ) -> Result<LocalRoomMembers, TinkleError> {
        let s = self
            .room_selection(Query::Members(filter), cursor, limit)
            .await?;
        Ok(LocalRoomMembers {
            revision: s.revision,
            members: s.members,
            coverage: s.coverage,
            next: s.next,
        })
    }

    /// A missing reviewer observation is unknown, never an empty inbox.
    pub async fn local_join_requests(
        &self,
        cursor: Option<String>,
        limit: u32,
    ) -> Result<LocalJoinRequests, TinkleError> {
        let s = self.room_selection(Query::Requests, cursor, limit).await?;
        Ok(LocalJoinRequests {
            revision: s.revision,
            requests: s.requests,
            coverage: s.coverage,
            next: s.next,
        })
    }

    async fn room_selection(
        &self,
        query: Query,
        cursor: Option<String>,
        limit: u32,
    ) -> Result<Selection, TinkleError> {
        let id = self
            .key
            .strip_prefix("target:room:")
            .and_then(|s| s.parse::<i64>().ok())
            .filter(|&id| id > 0)
            .ok_or_else(|| TinkleError::Configuration("room required".into()))?;
        if !(1..=100).contains(&limit) || cursor.as_ref().is_some_and(|s| s.len() > 64) {
            return Err(TinkleError::Configuration("invalid room page".into()));
        }
        let client = &self.client;
        let source = self.scope.check(client)?;
        let owner = self.scope.owner;
        let account = client.local_collection_account(owner)?;
        // Choose the socket and its lease together so an offline basic read
        // cannot select bytes from the private session.
        let active = || {
            let socket = client.session_generation().ok()?;
            let session = client
                .session_state
                .preference_epoch(&socket)?
                .0
                .to_be_bytes();
            let lease = (|| {
                let profile = socket.profile.get()?;
                if profile.owner != owner || account.as_ref()? != &profile.account_digest() {
                    return None;
                }
                socket.room_demand.visible(id)?;
                Some((session, *socket.account_incarnation.get()?))
            })();
            Some((socket, lease))
        };
        let (socket, before) = active().map_or((None, None), |(g, lease)| (Some(g), lease));
        let deployment = format!(
            "{}:{}",
            client.recipient_deployment().await?,
            account.as_deref().unwrap_or_default()
        );
        let offline = socket.is_none() && account.is_some();
        let db = client
            .sqlite_storage()
            .ok_or_else(|| TinkleError::CursorStore("room queries require SQLite".into()))?;
        let selected = Source {
            principal: self.scope.principal.clone(),
            deployment,
            id,
            session: before,
            basic: offline && matches!(query, Query::Details),
        };
        let pages = client.local_pages.clone();
        let admission = self.scope.admission();
        let (mut out, selected, incarnation, stamp, expires) = read_db(move || {
            let proof = db.capture_dialog_scope(&selected.principal)?;
            let incarnation = proof.incarnation();
            let revision = db
                .chat_revision(&selected.principal, incarnation, None)?
                .ok_or(CacheScopeChanged)?;
            let mut out = Selection {
                revision,
                details: None,
                members: vec![],
                requests: vec![],
                coverage: LocalCoverage::Unknown,
                next: None,
            };
            let now = RoomProjection::now()?;
            let bytes = selected.bytes(&db)?;
            let stamp = bytes.as_deref().map(Sha256::digest);
            let projection = match (socket.as_ref(), before) {
                (Some(g), Some(_)) => bytes
                    .map(|bytes| g.room_demand.open(id, bytes))
                    .transpose()?
                    .filter(|v| {
                        v.observed <= now
                            && v.expires > now
                            && v.chat.chat_id == id
                            && v.ttl.is_none_or(RoomProjection::valid_ttl)
                            && v.chat
                                .photo
                                .as_ref()
                                .is_none_or(RoomProjection::valid_photo)
                    }),
                _ if selected.basic => bytes
                    .filter(|b| b.len() <= 65536)
                    .and_then(|bytes| p::Chat::decode(bytes.as_slice()).ok())
                    .filter(|c| {
                        c.chat_id == id
                            && matches!(c.chat_type, 1..=3)
                            && c.participants_count >= 0
                            && crate::sending::direct::rooms::title(&c.title)
                    })
                    .map(|c| RoomProjection {
                        chat: p::Chat {
                            chat_id: id,
                            title: c.title,
                            chat_type: c.chat_type,
                            participants_count: c.participants_count,
                            ..Default::default()
                        },
                        ..Default::default()
                    }),
                _ => None,
            };
            let Some(room) = projection else {
                if cursor.is_some() {
                    return Err(CacheScopeChanged);
                }
                return Ok((out, selected, incarnation, stamp, None));
            };
            if matches!(query, Query::Details | Query::Authority) {
                out.details = Some(room.details(owner)?);
            } else {
                let (rows, coverage) = room.selected(query, owner);
                out.coverage = coverage;
                let anchor = socket
                    .as_ref()
                    .ok_or(CacheScopeChanged)?
                    .room_demand
                    .page_anchor
                    .get_or_init(|| proof);
                if anchor.incarnation() != incarnation {
                    return Err(CacheScopeChanged);
                }
                let scope = PageScope::new(pages, admission, anchor);
                let binding = format!("room:{id}:{query:?}:{limit}:{before:?}:{stamp:?}");
                let start = scope
                    .resolve::<usize>(cursor.as_deref(), binding.as_bytes())?
                    .unwrap_or_default();
                let end = (start + limit as usize).min(rows.len());
                for row in rows.get(start..end).ok_or(CacheScopeChanged)? {
                    if matches!(query, Query::Requests) {
                        out.requests.push(JoinRequest {
                            user_id: row.id,
                            name: None,
                        });
                    } else {
                        out.members.push(row.member()?);
                    }
                }
                if end < rows.len() {
                    out.next = Some(scope.issue(binding.as_bytes(), end)?);
                }
            }
            Ok((
                out,
                selected,
                incarnation,
                stamp,
                (!offline).then_some(room.expires),
            ))
        })
        .await?;
        let ids: Vec<_> = out
            .members
            .iter()
            .map(|r| r.user_id)
            .chain(out.requests.iter().map(|r| r.user_id))
            .chain(
                out.details
                    .iter()
                    .filter(|_| matches!(query, Query::Details))
                    .filter_map(|v| v.viewer.as_ref().map(|r| r.user_id)),
            )
            .collect();
        let directory = if ids.is_empty() {
            None
        } else {
            let digest = account_scope(client, owner).await?;
            if account.as_ref() != Some(&digest) {
                return Err(closed());
            }
            Some(digest)
        };
        let db = client.sqlite_storage().ok_or_else(closed)?;
        let principal = self.scope.principal.clone();
        // The observer clock may advance for another chat while names are
        // selected. Recheck this disclosure and its installation instead.
        let mut names = read_db(move || {
            let mut names = HashMap::new();
            if let Some(scope) = directory {
                let key = db.directory_fence(&principal, &scope)?;
                for peer in db.directory_peers(&key, &ids)? {
                    if let Some(bytes) = peer.basic.filter(|b| !b.is_empty()) {
                        let profile = crate::contact_reads::cached_profile(&bytes, peer.id)
                            .map_err(|_| CacheScopeChanged)?;
                        names.insert(peer.id, profile.name);
                    }
                }
                if db.directory_fence(&principal, &scope)? != key {
                    return Err(CacheScopeChanged);
                }
            }
            if db.cache_principal_incarnation(&principal)? != incarnation
                || selected.bytes(&db)?.as_deref().map(Sha256::digest) != stamp
            {
                return Err(CacheScopeChanged);
            }
            Ok(names)
        })
        .await?;
        if !names.is_empty() {
            if !active()
                .is_some_and(|(g, _)| g.profile.get().is_some_and(|p| p.withdrawals.settled()))
            {
                return Err(closed());
            }
            for r in out
                .members
                .iter_mut()
                .chain(out.details.iter_mut().filter_map(|v| v.viewer.as_mut()))
            {
                r.name = names.remove(&r.user_id).flatten();
            }
            for r in &mut out.requests {
                r.name = names.remove(&r.user_id).flatten();
            }
        }
        if self.scope.check(client)? != source {
            return Err(closed());
        }
        let current = active();
        if before != current.as_ref().and_then(|(_, lease)| *lease)
            || client.local_collection_account(owner)? != account
            || offline && current.is_some()
            || expires.is_some_and(|t| !RoomProjection::now().is_ok_and(|now| now < t))
        {
            return Err(closed());
        }
        Ok(out)
    }
}
