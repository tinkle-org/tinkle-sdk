//! A staff note belongs to the selected subject, never to the consumer directory.
use super::*;
use tinkle_sdk_schema::methods::helpservice as help;

pub(super) fn owns(path: &str) -> bool {
    matches!(path, help::GET_USER_INFO | help::EDIT_USER_INFO)
}

pub(super) enum Selection {
    Read(i64),
    Edit(p::EditUserInfoRequest),
}

fn invalid() -> TinkleError {
    TinkleError::Codec("invalid private user information".into())
}

impl Selection {
    pub(super) fn decode(path: &str, wire: &[u8]) -> Result<(Self, Vec<u8>), TinkleError> {
        match path {
            help::GET_USER_INFO => {
                let r = p::GetUserInfoRequest::decode(wire).map_err(|_| invalid())?;
                let id = r
                    .user
                    .filter(|u| u.user_id > 0)
                    .ok_or_else(invalid)?
                    .user_id;
                Ok((Self::Read(id), r.encode_to_vec()))
            }
            help::EDIT_USER_INFO => {
                let r = p::EditUserInfoRequest::decode(wire).map_err(|_| invalid())?;
                if !r.user.is_some_and(|u| u.user_id > 0) || r.message.is_empty() {
                    return Err(invalid());
                }
                crate::services::entities(&r.message, &r.entities)?;
                let bytes = r.encode_to_vec();
                Ok((Self::Edit(r), bytes))
            }
            _ => Err(invalid()),
        }
    }

    pub(super) fn validate(
        self,
        rpc: &MethodInfo,
        raw: &[u8],
        entries: &mut Vec<p::Update>,
    ) -> Result<Checked, TinkleError> {
        // Never forward note contents or staff hints to the ordinary update
        // router. Only independently framed withdrawals may affect it.
        if matches!(self, Self::Edit(_)) {
            *entries = mutation_response::channel_negatives(rpc.path, raw);
        }
        mutation_response::exact_fields(rpc.output_type, raw)?;
        let (id, info, bytes) = match self {
            Self::Read(id) => {
                let r = p::GetUserInfoResponse::decode(raw).map_err(|_| invalid())?;
                (id, r.user_info.ok_or_else(invalid)?, raw.to_vec())
            }
            Self::Edit(request) => {
                let id = request.user.ok_or_else(invalid)?.user_id;
                let mut r = p::EditUserInfoResponse::decode(raw).map_err(|_| invalid())?;
                let info = r.user_info.as_ref().ok_or_else(invalid)?;
                if info.message != request.message || info.entities != request.entities
                    || r.updates.len()>4096 || r.updates.iter().any(|u|!matches!(&u.change, Some(Change::WorkforceUserInfoChanged(v)) if v.user_id==id)) {
                    return Err(invalid());
                }
                r.updates.clear();
                let bytes = r.encode_to_vec();
                (id, r.user_info.ok_or_else(invalid)?, bytes)
            }
        };
        if !matches!(info.user.and_then(|u|u.user_type),Some(p::user::UserType::Data(data)) if data.id==id && data.deleted!=Some(true))
        {
            return Err(invalid());
        }
        crate::services::entities(&info.message, &info.entities)?;
        Ok(Checked {
            bytes,
            bodies: vec![],
            positives: vec![],
        })
    }
}
