// Appended inside the normal updates module of the disposable executable only.
pub(super) fn probe_reducer() {
    use tinkle_sdk_schema::sync::{recipient_policy, RecipientPolicy};

    for tag in 1..=78 {
        probe_example(tag);
        // Empty bodies probe required-field refusal vs. meaningful empty hints.
        // They are not purported valid examples of all 78 wire payloads.
        let mut raw = Vec::new();
        prost::encoding::encode_key(tag, prost::encoding::WireType::LengthDelimited, &mut raw);
        raw.push(0);
        let entry = p::Update::decode(raw.as_slice()).unwrap();
        let (_, allowed) = account_withdrawal(42, std::slice::from_ref(&entry));
        let change = entry.change.unwrap();
        let policy = recipient_policy(&change);
        let mut page = Page::new("user:42".into());
        let projected = page.project(change, &"a".repeat(64)).is_ok();
        let accepts_empty = matches!(tag, 11 | 29 | 32 | 33 | 36 | 39 | 40 | 54 | 56 | 65);
        assert_eq!(
            (projected, allowed),
            (accepts_empty, accepts_empty),
            "{tag}"
        );
        match policy {
            RecipientPolicy::LiveOnly => assert!(!allowed && matches!(tag, 52 | 53 | 58)),
            RecipientPolicy::Restricted => assert!(!allowed && matches!(tag, 55 | 59)),
            _ => assert!(!matches!(tag, 52 | 53 | 55 | 58 | 59)),
        }
        match tag {
            11 => assert!(page.recent_reactions),
            36 | 39 | 40 => assert!(!page.stickers.is_empty()),
            54 | 56 => assert!(page.applied.needs_refresh()),
            65 => assert!(page.calls.history),
            _ => {}
        }
    }
}

fn probe_example(tag: u32) {
    use examples::ROOM;
    use tinkle_sdk_schema::sync::{recipient_policy, RecipientPolicy::*};
    use tinkle_sdk_storage::unread::Kind;

    let original = p::Update {
        change: Some(examples::example(tag)),
    };
    let raw = original.encode_to_vec();
    let mut rest = raw.as_slice();
    let (actual, body) = field(&mut rest).unwrap();
    assert_eq!(actual, tag);
    assert!(rest.is_empty());
    // These eight messages have no fields in the pinned descriptor.
    assert_eq!(
        body.is_empty(),
        matches!(tag, 11 | 29 | 33 | 39 | 40 | 54 | 56 | 65)
    );
    let entry = decode_entry(&raw).unwrap();
    assert!(entry == original);
    // A duplicate selector must not silently become the last decoded arm.
    assert!(matches!(
        decode_entry(&[&raw[..], &raw[..]].concat()),
        Err(TinkleError::Codec(_))
    ));
    let policy = match tag {
        1..=3 | 7 | 8 | 67 | 70 | 71 => Project,
        5 => Receipt,
        22 | 66 | 68 | 72 => Withdraw,
        27 => Quarantine,
        52 | 53 | 58 => LiveOnly,
        55 | 59 => Restricted,
        _ => Reread,
    };
    let (work, allowed) = account_withdrawal(42, std::slice::from_ref(&entry));
    // A valid owner-only gallery hint is not valid for a different account.
    if tag == 34 {
        let (other, valid) = account_withdrawal(8, std::slice::from_ref(&entry));
        assert!(!valid && other.is_empty());
    }
    assert_eq!(
        requires_independent_withdrawal(&entry),
        !(28..=35).contains(&tag)
    );
    let change = entry.change.unwrap();
    assert_eq!(recipient_policy(&change), policy);
    let mut page = Page::new("user:42".into());
    let result = page.project(change, &"a".repeat(64));
    let reject = matches!(policy, LiveOnly | Restricted);
    assert_eq!(allowed, !reject);
    if reject {
        assert!(matches!(result, Err(TinkleError::Codec(_))));
    } else {
        result.unwrap();
    }

    let applied = &page.applied;
    assert_eq!(
        applied.needs_refresh(),
        matches!(tag, 1..=4 | 7 | 8 | 12 | 14..=19 | 27 | 35 | 54 | 56)
    );
    assert_eq!(applied.demand.sessions, matches!(tag, 35 | 56));
    assert_eq!(applied.demand.config, matches!(tag, 54 | 56));
    assert_eq!(applied.demand.actions, tag == 56);
    assert_eq!(applied.accepted.is_some(), tag == 5);
    assert_eq!(
        applied.messages.len(),
        usize::from(matches!(tag, 1..=3 | 7 | 8))
    );
    assert_eq!(page.recent_reactions, tag == 11);
    assert_eq!(!page.access.is_empty(), tag == 27);
    assert_eq!(!page.removed.is_empty(), tag == 15);
    assert_eq!(!work.is_empty(), matches!(tag, 28..=35 | 46));
    assert_eq!(work.profile, tag == 28);
    assert_eq!(work.contacts, tag == 29);
    assert_eq!(work.all_users, tag == 29);
    assert_eq!(work.blocked, tag == 30);
    let slots: &[u8] = match tag {
        31 => &[2],
        32 => &[7, 9],
        33 => &[10],
        34 | 46 => &[11],
        35 => &[12],
        _ => &[],
    };
    assert!(work.slots.iter().eq(slots));
    match tag {
        1 | 2 | 7 | 8 => {
            let (key, ops) = &applied.messages[0];
            assert_eq!(key, ROOM);
            assert!(ops.dialogs.is_empty() && ops.remove_messages.is_empty());
            assert_eq!(ops.messages.len(), 1);
            let id = if tag == 8 { 2 } else { 1 };
            assert_eq!(ops.messages[0].message_id, id);
            assert_eq!(
                ops.message_body_revisions,
                [(id, if tag == 1 { 1 } else { 2 })]
            );
        }
        3 => {
            let (key, ops) = &applied.messages[0];
            assert_eq!(key, ROOM);
            assert!(ops.messages.is_empty());
            assert_eq!(ops.remove_messages, [(ROOM.to_owned(), 1)]);
        }
        4 | 12 => {
            assert_eq!(applied.targets, [ROOM]);
            if tag == 12 {
                assert_eq!(applied.exact, [(ROOM.to_owned(), 1)]);
            } else {
                assert!(applied.exact.is_empty());
            }
        }
        5 => assert_eq!(applied.accepted.as_ref().unwrap().identities()[ROOM][&9], 1),
        14 | 17 => assert!(applied.refresh && page.removed.is_empty()),
        15 => assert!(page.removed.contains(&("room".into(), 7))),
        16 | 18 | 19 => {
            assert_eq!(applied.unread.len(), 1);
            let request = &applied.unread[0];
            assert_eq!(request.target, ROOM);
            assert_eq!(request.root, None);
            assert_eq!(
                request.kind,
                match tag {
                    16 => Kind::Markers,
                    18 => Kind::Mentions,
                    _ => Kind::Reactions,
                }
            );
        }
        27 => assert_eq!(page.access, [ROOM]),
        30 => assert!(work.users.contains(&8)),
        _ => {}
    }
    page.threads.check_threads(tag);
    page.sender.check_recovery(tag);
    page.rooms.check_rooms(tag);
    page.stickers.check_stickers(tag);
    page.visual.check_visual_jobs(tag);
    page.representations.check_representations(tag);
    page.bots.check_bots(tag);
    page.calls.check_calls(tag);
    page.publications.check_publications(tag);
    page.benefits.check_benefits(tag);
}

// Private request observations: appended as methods only to the corresponding
// copied Requests impl. No reconciliation, owner proof or worker is simulated.
pub(in crate::client::cloud::updates) fn check_threads(&self, tag: u32) {
    use super::examples::ROOM;
    assert_eq!(self.chats.contains_key(ROOM), tag == 6);
    assert_eq!(self.threads.contains_key(&(ROOM.into(), 1)), tag == 9);
    if tag == 6 {
        assert!(self.chats[ROOM].contains(&1));
    }
}

pub(in crate::client::cloud::updates) fn check_recovery(&self, tag: u32) {
    use crate::client::cloud::updates::examples::ROOM;
    assert_eq!(self.targets.contains_key(ROOM), tag == 10);
    assert_eq!(self.statuses.contains_key(ROOM), tag == 13);
    if tag == 13 {
        assert_eq!(self.statuses[ROOM][&9], 2);
    }
}

pub(in crate::client::cloud::updates) fn check_rooms(&self, tag: u32) {
    assert_eq!(self.added.get(&7).copied(), (tag == 20).then_some(1));
    let scope = match tag {
        20 | 21 => Scope::Basic,
        22 => Scope::Removed,
        23 => Scope::Members,
        24 => permission_scope(7, 8),
        25 => Scope::Settings,
        26 => Scope::Requests,
        _ => return assert!(self.scopes.is_empty()),
    };
    assert_eq!(self.scopes[&(7, scope)], (tag == 24).then_some(8));
}

pub(in crate::client::cloud::updates) fn check_stickers(&self, tag: u32) {
    assert_eq!(self.installed, tag == 36);
    assert_eq!(self.packs == [(8, 2)], tag == 37);
    assert_eq!(
        self.pins
            == [p::AssetReference {
                asset_id: 9,
                asset_version: 2
            }],
        tag == 38
    );
    assert!(self.heads.is_empty());
    assert_eq!(self.recent, tag == 39);
    assert_eq!(self.favorite, tag == 40);
}

pub(in crate::client::cloud::updates) fn check_visual_jobs(&self, tag: u32) {
    use super::examples::UUID;
    let (key, id) = match tag {
        41 => (Key::Chat(8), Some(7)),
        42 => (Key::Channel(UUID.into()), Some(7)),
        43 => (Key::Profile(UUID.into()), None),
        44 => (Key::Asset(UUID.into()), Some(9)),
        _ => return assert!(self.0.is_empty()),
    };
    assert_eq!(self.0[&key], (id, 2));
}

pub(in crate::client::cloud::updates) fn check_representations(&self, tag: u32) {
    let key = match tag {
        45 => Key::Chat(7),
        46 => Key::User(42),
        47 => Key::Asset(9, 3),
        _ => return assert!(self.0.is_empty()),
    };
    let demand = self.0[&key][0];
    assert_eq!(
        (demand.photo, demand.main, demand.minimum),
        (if tag == 47 { 0 } else { 8 }, 10, 2)
    );
}

pub(in crate::client::cloud::updates) fn check_bots(&self, tag: u32) {
    match tag {
        48 => assert!(
            matches!(&self.0[..], [Read::Commands(r)] if r.bot_id == 8 && r.language_tag == "en" && r.scope.is_some())
        ),
        49 => assert!(matches!(&self.0[..], [Read::Launch(r)] if r.bot_id == 8 && r.user_id == 42)),
        50 => assert!(
            matches!(&self.0[..], [Read::Profile(r)] if r.bot_id == 8 && r.language_tag == "en")
        ),
        51 => assert!(matches!(
            &self.0[..],
            [Read::Requested(8), Read::Consent(8)]
        )),
        _ => assert!(self.0.is_empty()),
    }
}

pub(in crate::client::cloud::updates) fn check_calls(&self, tag: u32) {
    assert_eq!(self.history, tag == 65);
    assert_eq!(self.invitations.contains_key(&8), tag == 62);
    let scope = match tag {
        57 => Scope::Direct(7),
        60..=64 | 66 => Scope::Group(7),
        _ => return assert!(self.calls.is_empty()),
    };
    let d = &self.calls[&scope];
    assert_eq!(d.withdrawn, tag == 66);
    assert_eq!(
        d.snapshot.as_ref().map(|s| s.revision),
        match tag {
            57 => Some(4),
            60 => Some(5),
            _ => None,
        }
    );
    assert_eq!(d.roster, if tag == 61 { 21 } else { 0 });
    assert_eq!(d.reminder, if tag == 63 { 2 } else { 0 });
    assert_eq!(d.shares, if tag == 64 { 2 } else { 0 });
}

pub(in crate::client::cloud::updates) fn check_publications(&self, tag: u32) {
    // Removals (68, 72) go to independent withdrawal, never positive facts.
    match tag {
        67 | 71 => {
            let [Fact::Item(item)] = &self.facts[..] else {
                panic!()
            };
            assert_eq!((item.author, item.revision, item.exact), (8, 2, false));
            assert!(
                item.scope
                    == if tag == 67 {
                        Scope::Daily(7)
                    } else {
                        Scope::Post(7)
                    }
            );
        }
        70 => assert!(matches!(&self.facts[..], [Fact::Seen(7)])),
        _ => assert!(self.facts.is_empty()),
    }
    assert_eq!(
        self.authors.as_slice(),
        if tag == 69 { &[8][..] } else { &[] }
    );
    assert!(if tag == 73 {
        self.items == [Scope::Post(7)]
    } else {
        self.items.is_empty()
    });
}

pub(in crate::client::cloud::updates) fn check_benefits(&self, tag: u32) {
    let key = match tag {
        74 => Selector::Payment("payment".into()),
        75 => Selector::Refund("refund".into()),
        76 => Selector::Entitlements,
        77 => Selector::Inventory,
        78 => Selector::Chat(7),
        _ => return assert!(self.0.is_empty()),
    };
    assert_eq!(self.0[&key], 2);
}
