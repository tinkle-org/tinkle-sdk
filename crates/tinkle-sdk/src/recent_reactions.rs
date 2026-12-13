//! Private display choices. A custom identity grants no access to an asset or file.
use crate::{Client, TinkleError};
use prost::{
    encoding::{decode_key, decode_varint, skip_field, WireType},
    Message,
};
use std::sync::Arc;
use tinkle_sdk_schema::proto as p;
pub use tinkle_sdk_storage::updates::RecentReaction;
use tinkle_sdk_storage::updates::RecentReactions;

impl Client {
    /// Read the ACTIVE owner's complete collection once, most recent first. The owner
    /// is a local assertion only. No write, replay progress or catalog lookup follows.
    pub async fn load_recent_reactions(
        &self,
        owner: i64,
    ) -> Result<Vec<RecentReaction>, TinkleError> {
        if owner <= 0 {
            return Err(TinkleError::Configuration("positive owner required".into()));
        }
        let (epoch, revision) = self.transfer_application_fence()?;
        let generation = self.session_generation()?;
        if self
            .bound_transfer_generation()
            .is_some_and(|g| !Arc::ptr_eq(g, &generation))
        {
            return Err(TinkleError::NotConnected(
                "recent reactions scope retired".into(),
            ));
        }
        let caller = self
            .for_application_scope(epoch, revision)
            .for_session_generation(generation);
        Ok(caller.fetch_recent_reactions(owner).await?.into_items())
    }
}

fn invalid() -> TinkleError {
    TinkleError::Codec("invalid recent reactions response".into())
}

/// Bound the repeated field before allocation. Accept any field order, but don't
/// let a duplicate selector overwrite an earlier identity or an unknown one clear it.
pub(crate) fn decode(mut wire: &[u8]) -> Result<RecentReactions, TinkleError> {
    if wire.len() > 4096 {
        return Err(invalid());
    }
    let mut items = Vec::new();
    while !wire.is_empty() {
        if items.len() == 32
            || decode_key(&mut wire).map_err(|_| invalid())? != (1, WireType::LengthDelimited)
        {
            return Err(invalid());
        }
        let len = usize::try_from(decode_varint(&mut wire).map_err(|_| invalid())?)
            .map_err(|_| invalid())?;
        let (body, rest) = wire.split_at_checked(len).ok_or_else(invalid)?;
        wire = rest;
        let mut fields = body;
        let mut seen = 0;
        while !fields.is_empty() {
            let (tag, kind) = decode_key(&mut fields).map_err(|_| invalid())?;
            if !(1..=3).contains(&tag) || seen & (1 << tag) != 0 {
                return Err(invalid());
            }
            seen |= 1 << tag;
            skip_field(kind, tag, &mut fields, Default::default()).map_err(|_| invalid())?;
        }
        let p::Reaction {
            emoticon,
            custom_emoji_id,
            asset_version,
        } = p::Reaction::decode(body).map_err(|_| invalid())?;
        items.push(match (custom_emoji_id, asset_version) {
            (0, None) => RecentReaction::Plain { emoticon },
            (_, Some(asset_version)) => RecentReaction::Custom {
                custom_emoji_id,
                asset_version,
                emoticon,
            },
            _ => return Err(invalid()),
        });
    }
    RecentReactions::new(items).map_err(|_| invalid())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn recent_reactions_reject_ambiguous_duplicate_and_oversized_identities() {
        let choice = |text: &str, custom_emoji_id, asset_version| p::Reaction {
            emoticon: text.into(),
            custom_emoji_id,
            asset_version,
        };
        let parse =
            |reactions| decode(&p::GetRecentReactionsResponse { reactions }.encode_to_vec());
        assert!(parse(vec![]).unwrap().into_items().is_empty());
        let full = "⭐".repeat(21) + "!";
        let mut items: Vec<_> = (1..=32).map(|n| choice(&full, i64::MAX, Some(n))).collect();
        assert_eq!(parse(items.clone()).unwrap().into_items().len(), 32);
        items.push(choice("plain", 0, None));
        assert!(parse(items).is_err());
        for item in [
            choice("", 0, None),
            choice("", 1, Some(1)),
            choice(&(full + "!"), 0, None),
            choice("x", -1, Some(1)),
            choice("x", 0, Some(1)),
            choice("x", 1, None),
            choice("x", 1, Some(0)),
            choice("x", 0, None),
            choice("different", 1, Some(1)),
        ] {
            assert!(parse(vec![choice("x", 0, None), choice("x", 1, Some(1)), item]).is_err());
        }
        assert!(decode(&[10, 9, 10, 1, b'x', 16, 2, 16, 1, 24, 1]).is_err());
        assert!(decode(&[10, 3, 10, 1]).is_err());
        assert!(decode(&[18, 0]).is_err());
        assert!(decode(&[0; 4097]).is_err());
    }
}
