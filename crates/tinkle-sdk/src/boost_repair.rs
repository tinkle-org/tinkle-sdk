//! One authorized room read per turn. A failed room must not starve the other
//! endpoint of a move or trigger another assignment.
use super::*;
use prost::Message;
use sha2::{Digest, Sha256};
use tinkle_sdk_storage::boosts::{Repair, Room};

pub(super) struct Sweep {
    source: String,
    sweep: i64,
    failed: bool,
    retry: Option<Instant>,
}

impl Sweep {
    pub(super) fn new(source: String) -> Self {
        Self {
            source,
            sweep: rand::random(),
            failed: false,
            retry: None,
        }
    }

    pub(super) async fn turn(
        &mut self,
        client: &Client,
        pass: &Pass,
    ) -> Result<Status, TinkleError> {
        if let Some(retry) = self.retry {
            if Instant::now() < retry {
                return Ok(if self.failed {
                    Status::Failed
                } else {
                    Status::CaughtUp
                });
            }
            self.retry = None;
            self.failed = false;
            self.sweep = rand::random();
        }
        let q = pass.clone();
        let source = self.source.clone();
        let sweep = self.sweep;
        let work = match client
            .cloud_db(move |db| q.next_boost_repair(db, source, sweep))
            .await
        {
            Ok(work) => work,
            Err(TinkleError::CursorStore(_)) => {
                client.check_cloud_generation()?;
                self.failed = true;
                None
            }
            Err(error) => return Err(error),
        };
        let Some(work) = work else {
            self.retry = Some(Instant::now() + RETRY);
            return Ok(if self.failed {
                Status::Failed
            } else {
                Status::CaughtUp
            });
        };
        if !matches!(timeout(PAGE_TIME, repair(client, work)).await, Ok(Ok(()))) {
            client.check_cloud_generation()?;
            self.failed = true;
        }
        Ok(Status::CatchingUp)
    }
}

async fn repair(client: &Client, work: Repair) -> Result<(), TinkleError> {
    let endpoint = work.room;
    let room = match work.room {
        Room::Group(id) => p::room_query_target::Room::ChatId(id),
        Room::Channel(id) => p::room_query_target::Room::ChannelId(id),
    };
    let request = p::GetBoostStatusRequest {
        target: Some(p::RoomQueryTarget { room: Some(room) }),
    };
    let owner = client.check_owner_read(None)?;
    let socket = client
        .bound_transfer_generation()
        .cloned()
        .ok_or(TinkleError::SignedOut)?;
    let before = socket.boost_changes.load(Ordering::SeqCst);
    let selector = Sha256::digest(request.encode_to_vec()).into();
    let rooms = socket
        .activity
        .boost_status
        .get()
        .ok_or(TinkleError::SignedOut)?;
    if !rooms.reserve(endpoint) {
        return Err(TinkleError::Sync("room boost repair deferred".into()));
    }
    let mut reader = client.background_clone();
    reader.boost_projection = Some(Arc::new(crate::chats::BoostProjection::Status));
    let response = reader.boosts().get_boost_status(request).await;
    if !socket.closed.is_cancelled() {
        rooms.finish_attempt(endpoint, &response);
    }
    let status = match response {
        Ok(s) => Some((
            s.revision,
            Sha256::digest(s.encode_to_vec()).into(),
            s.active_boost_count,
            s.shared_pin_limit,
        )),
        Err(e) if e.code() == crate::ErrorCode::NotFound => None,
        Err(e) => return Err(e),
    };
    let caller = client.background_clone();
    let (live, _waiter) = tokio::sync::oneshot::channel::<()>();
    client
        .cloud_db(move |db| {
            work.finish_observed(db, selector, status, || {
                !live.is_closed()
                    && caller.check_owner_read(Some(owner)).is_ok()
                    && socket.boost_writers.load(Ordering::SeqCst) == 0
                    && socket.boost_changes.load(Ordering::SeqCst) == before
                    && status.is_none_or(|(revision, ..)| {
                        socket
                            .activity
                            .check_boost_revision(endpoint, revision, true)
                            .is_ok()
                    })
            })
        })
        .await?;
    // A recovery fingerprint cannot populate the public projection. A newer
    // revision invalidates only the endpoint that authorized this read.
    if let (Some((revision, ..)), Some(socket)) = (status, client.bound_transfer_generation()) {
        if let Some(rooms) = socket.activity.boost_status.get() {
            rooms.changed(endpoint, revision);
        }
    }
    Ok(())
}
