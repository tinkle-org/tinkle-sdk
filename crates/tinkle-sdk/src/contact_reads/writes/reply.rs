use super::super::{body, changed};
use super::{
    contact, p, valid_name, valid_phone, AddContactOutcome, DeleteContactsOutcome, HashMap,
    HashSet, ImportContactsOutcome, ImportedContact, SavedContactsOutcome,
};
use prost::{
    encoding::{
        decode_key, decode_varint, skip_field,
        WireType::{LengthDelimited, Varint},
    },
    Message,
};

// Contact and ImportedContact contain only singular fields. Accept any field order.
fn row<T: Message + Default>(wire: &mut &[u8], last_tag: u32) -> Option<T> {
    let bytes = body(wire)?;
    let mut fields = bytes;
    let mut seen = 0;
    while !fields.is_empty() {
        let (tag, kind) = decode_key(&mut fields).ok()?;
        if tag > last_tag || seen & (1 << tag) != 0 {
            return None;
        }
        seen |= 1 << tag;
        skip_field(kind, tag, &mut fields, Default::default()).ok()?;
    }
    T::decode(bytes).ok()
}

pub(super) fn import(
    owner: i64,
    mut pending: HashMap<&str, &p::ContactInput>,
    mut wire: &[u8],
) -> Option<ImportContactsOutcome> {
    let mut imported_contacts = Vec::new();
    let mut retry_contacts = Vec::new();
    while !wire.is_empty() {
        match decode_key(&mut wire).ok()? {
            (1, LengthDelimited) => {
                let c: p::ImportedContact = row(&mut wire, 2)?;
                let input = pending.remove(c.custom_id.as_str())?;
                if c.user_id < 0
                    || c.user_id == owner
                    || input.user_id.is_some_and(|id| id != c.user_id)
                {
                    return None;
                }
                imported_contacts.push(ImportedContact {
                    user_id: c.user_id,
                    custom_id: c.custom_id,
                });
            }
            (2, LengthDelimited) => {
                let c: p::Contact = row(&mut wire, 5)?;
                let input = pending.remove(c.custom_id.as_str())?;
                if c.user_id != input.user_id.unwrap_or_default()
                    || c.phone != input.phone.as_deref().unwrap_or_default()
                    || c.first_name != input.first_name
                    || c.last_name != input.last_name
                {
                    return None;
                }
                retry_contacts.push(contact(c));
            }
            (3, LengthDelimited) => {
                changed(&mut wire)?;
            }
            _ => return None,
        }
    }
    if !pending.is_empty() {
        return None;
    }
    Some(ImportContactsOutcome::Confirmed {
        imported_contacts,
        retry_contacts,
    })
}

pub(super) fn add(
    owner: i64,
    input: &p::ContactInput,
    mut wire: &[u8],
) -> Option<AddContactOutcome> {
    let mut added = None;
    while !wire.is_empty() {
        match decode_key(&mut wire).ok()? {
            (1, LengthDelimited) if added.is_none() => {
                added = Some(row::<p::Contact>(&mut wire, 5)?)
            }
            (2, LengthDelimited) => {
                changed(&mut wire)?;
            }
            _ => return None,
        }
    }
    let c = added?;
    if c.user_id <= 0
        || c.user_id == owner
        || c.custom_id != input.custom_id
        || input.user_id.is_some_and(|id| id != c.user_id)
        || input.phone.as_ref().is_some_and(|phone| phone != &c.phone)
        || !c.phone.is_empty() && !valid_phone(&c.phone)
        || !valid_name(&c.first_name, c.last_name.as_deref())
    {
        return None;
    }
    Some(AddContactOutcome::Confirmed {
        contact: contact(c),
    })
}

fn boolean(wire: &mut &[u8]) -> Option<bool> {
    match decode_varint(wire).ok()? {
        0 => Some(false),
        1 => Some(true),
        _ => None,
    }
}

pub(super) fn delete(mut ids: HashSet<&str>, mut wire: &[u8]) -> Option<DeleteContactsOutcome> {
    let mut success = None;
    let mut count = None;
    let mut failed_custom_ids = Vec::new();
    while !wire.is_empty() {
        match decode_key(&mut wire).ok()? {
            (1, Varint) if success.is_none() => success = Some(boolean(&mut wire)?),
            (2, Varint) if count.is_none() => {
                count = Some(i32::try_from(decode_varint(&mut wire).ok()?).ok()?)
            }
            (3, LengthDelimited) => {
                let id = std::str::from_utf8(body(&mut wire)?).ok()?;
                if !ids.remove(id) {
                    return None;
                }
                failed_custom_ids.push(id.to_owned());
            }
            (4, LengthDelimited) => {
                changed(&mut wire)?;
            }
            _ => return None,
        }
    }
    let success = success.unwrap_or_default();
    let deleted_count = count.unwrap_or_default();
    if success != failed_custom_ids.is_empty() || deleted_count as usize != ids.len() {
        return None;
    }
    Some(DeleteContactsOutcome::Confirmed {
        success,
        deleted_count,
        failed_custom_ids,
    })
}

// DeleteByPhones and ResetSaved have the same success and invalidation fields.
pub(super) fn saved(mut wire: &[u8]) -> Option<SavedContactsOutcome> {
    let mut success = None;
    while !wire.is_empty() {
        match decode_key(&mut wire).ok()? {
            (1, Varint) if success.is_none() => success = Some(boolean(&mut wire)?),
            (2, LengthDelimited) => {
                changed(&mut wire)?;
            }
            _ => return None,
        }
    }
    success?.then_some(SavedContactsOutcome::Confirmed)
}
