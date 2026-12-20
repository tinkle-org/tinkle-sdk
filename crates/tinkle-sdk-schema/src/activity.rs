//! Closed, singular activity messages. Do not merge ambiguous selectors or times.
use crate::{
    proto::{self as p, update::Change},
    room_queries::{validate_online_count_request, validate_online_count_response},
    sync::{Notification, SyncError},
};
use prost::Message;

fn invalid() -> SyncError {
    SyncError::InvalidUpdate("invalid live activity".into())
}

fn exact<T: Message + Default>(bytes: &[u8]) -> Result<T, SyncError> {
    if bytes.len() > 256 {
        return Err(invalid());
    }
    let value = T::decode(bytes).map_err(|_| invalid())?;
    if value.encode_to_vec() != bytes {
        return Err(invalid());
    }
    Ok(value)
}

pub fn acknowledgement(bytes: &[u8]) -> Result<bool, SyncError> {
    // A proto3 false may be omitted or explicitly encoded.
    match bytes {
        [] | [8, 0] => Ok(false),
        [8, 1] => Ok(true),
        _ => Err(invalid()),
    }
}

pub fn sample(bytes: &[u8]) -> Result<Option<p::RoomOnlineCountSample>, SyncError> {
    let response = exact::<p::GetRoomOnlineCountResponse>(bytes)?;
    validate_online_count_response(&response).map_err(|_| invalid())?;
    Ok(response.sample)
}

fn validate(change: &Change) -> Result<(), SyncError> {
    match change {
        Change::TypingChanged(t) => {
            use p::target::Kind;
            if !matches!(
                t.target.and_then(|t| t.kind),
                Some(Kind::UserId(1..) | Kind::ChatId(1..))
            ) || t.actor_id <= 0
                || t.action() == p::TypingAction::Unspecified
                || t.thread_root_id.is_some_and(|r| r <= 0)
                || !t.expires_at.is_some_and(|at| {
                    (1..=253_402_300_799).contains(&at.seconds)
                        && (0..1_000_000_000).contains(&at.nanos)
                })
            {
                return Err(invalid());
            }
        }
        Change::RoomOnlineCountChanged(r) => {
            validate_online_count_request(&p::GetRoomOnlineCountRequest { target: r.target })
                .map_err(|_| invalid())?;
            validate_online_count_response(&p::GetRoomOnlineCountResponse { sample: r.sample })
                .map_err(|_| invalid())?;
        }
        _ => {}
    }
    Ok(())
}

pub(crate) fn validate_live(update: &p::Update, bytes: &[u8]) -> Result<(), SyncError> {
    if let Some(change @ (Change::TypingChanged(_) | Change::RoomOnlineCountChanged(_))) =
        &update.change
    {
        if bytes.len() > 256 || update.encode_to_vec() != bytes {
            return Err(invalid());
        }
        validate(change)?;
    }
    Ok(())
}

fn leaf(change: Change) -> Result<Notification, SyncError> {
    validate(&change)?;
    Ok(Notification::DialogUpdate(Box::new(p::Update {
        change: Some(change),
    })))
}

pub(crate) fn typing(bytes: &[u8]) -> Result<Notification, SyncError> {
    leaf(Change::TypingChanged(exact(bytes)?))
}

pub(crate) fn online(bytes: &[u8]) -> Result<Notification, SyncError> {
    leaf(Change::RoomOnlineCountChanged(exact(bytes)?))
}
