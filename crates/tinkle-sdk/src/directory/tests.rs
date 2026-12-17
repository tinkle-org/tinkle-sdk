use super::*;

#[test]
fn security_legacy_photo_cannot_erase_a_known_clock_or_add_an_unordered_thumbnail() {
    let previous = UserProfile {
        user_id: 7,
        photo: Some(contact_reads::UserPhoto {
            file_id: 9,
            photo_id: 8,
            representation_revision: Some(3),
            thumbnail: None,
            inline_preview: None,
        }),
        ..contact_reads::cached_profile(
            &p::GetUserCompleteResponse {
                id: 7,
                ..Default::default()
            }
            .encode_to_vec(),
            7,
        )
        .unwrap()
    };
    let mut incoming = contact_reads::cached_profile(
        &p::GetUserCompleteResponse {
            id: 7,
            photo: Some(p::UserPhoto {
                file_id: 9,
                photo_id: 8,
                representation_revision: None,
                thumbnail: Some(p::Thumbnail {
                    file_id: 10,
                    width: 10,
                    height: 20,
                }),
                ..Default::default()
            }),
            ..Default::default()
        }
        .encode_to_vec(),
        7,
    )
    .unwrap();
    merge_photo(&previous, &mut incoming).unwrap();
    let photo = incoming.photo.unwrap();
    assert_eq!(photo.representation_revision, Some(3));
    assert!(photo.thumbnail.is_none());
}

#[test]
fn domain_basic_ingress_strips_transient_fields_and_rejects_invalid_references() {
    let mut user = p::User {
        user_type: Some(p::user::UserType::Data(p::user::UserData {
            id: 7,
            presence: Some(p::UserPresence {
                status: Some(p::user_presence::Status::Online(p::OnlineStatus {})),
            }),
            photo: Some(p::UserPhoto {
                file_id: 9,
                photo_id: 8,
                representation_revision: Some(1),
                inline_preview: Some(p::InlinePreview {
                    width: 1,
                    height: 1,
                    jpeg: vec![42; 10].into(),
                }),
                ..Default::default()
            }),
            ..Default::default()
        })),
    };
    let row = basic_user(&user).unwrap();
    let profile = contact_reads::cached_profile(row.basic.as_deref().unwrap(), 7).unwrap();
    assert!(profile.presence.is_none());
    assert!(profile.photo.unwrap().inline_preview.is_none());
    assert!(row.extended.is_none());
    let Some(p::user::UserType::Data(v)) = &mut user.user_type else {
        unreachable!()
    };
    v.photo.as_mut().unwrap().representation_revision = Some(0);
    assert!(basic_user(&user).is_err());
    assert!(basic_user(&p::User::default()).is_err());
}

#[test]
fn basic_sources_keep_photo_clocks_but_never_restore_a_withheld_selection() {
    let row = |revision, file_id, thumb: bool| {
        basic_user(&p::User {
            user_type: Some(p::user::UserType::Data(p::user::UserData {
                id: 7,
                photo: Some(p::UserPhoto {
                    file_id,
                    photo_id: 8,
                    representation_revision: revision,
                    thumbnail: thumb.then_some(p::Thumbnail {
                        file_id: 10,
                        width: 10,
                        height: 20,
                    }),
                    ..Default::default()
                }),
                ..Default::default()
            })),
        })
        .unwrap()
    };
    let old = row(Some(3), 9, true);
    let mut next = row(Some(2), 9, true);
    merge_basic(&old, &mut next).unwrap();
    let profile = contact_reads::cached_profile(next.basic.as_deref().unwrap(), 7).unwrap();
    assert_eq!(
        profile.photo.as_ref().unwrap().representation_revision,
        Some(3)
    );
    assert!(profile.photo.unwrap().thumbnail.is_some());
    assert!(next.extended.is_none());
    let mut hidden_thumbnail = row(Some(2), 9, false);
    merge_basic(&old, &mut hidden_thumbnail).unwrap();
    let photo = contact_reads::cached_profile(hidden_thumbnail.basic.as_deref().unwrap(), 7)
        .unwrap()
        .photo
        .unwrap();
    assert_eq!(photo.representation_revision, Some(3));
    assert!(photo.thumbnail.is_none());
    let mut conflicting = row(Some(3), 9, true);
    let mut value =
        p::GetUserCompleteResponse::decode(conflicting.basic.as_deref().unwrap()).unwrap();
    value
        .photo
        .as_mut()
        .unwrap()
        .thumbnail
        .as_mut()
        .unwrap()
        .file_id = 12;
    conflicting.basic = Some(value.encode_to_vec());
    assert!(merge_basic(&old, &mut conflicting).is_err());
    let mut replacement = row(Some(1), 11, false);
    merge_basic(&old, &mut replacement).unwrap();
    let photo = contact_reads::cached_profile(replacement.basic.as_deref().unwrap(), 7)
        .unwrap()
        .photo
        .unwrap();
    assert_eq!(photo.file_id, 11);
    assert_eq!(photo.representation_revision, Some(1));
    assert!(photo.thumbnail.is_none());
    let mut next = row(Some(3), 9, true);
    merge_basic(&row(None, 9, false), &mut next).unwrap();
    let photo = contact_reads::cached_profile(next.basic.as_deref().unwrap(), 7)
        .unwrap()
        .photo
        .unwrap();
    assert!(photo.representation_revision.is_none() && photo.thumbnail.is_none());
    let mut withheld = basic_user(&p::User {
        user_type: Some(p::user::UserType::Data(p::user::UserData {
            id: 7,
            ..Default::default()
        })),
    })
    .unwrap();
    merge_basic(&old, &mut withheld).unwrap();
    assert!(
        contact_reads::cached_profile(withheld.basic.as_deref().unwrap(), 7)
            .unwrap()
            .photo
            .is_none()
    );
}

#[test]
fn later_extended_values_replace_disclosed_basic_values_without_filling_withheld_fields() {
    let bytes = p::GetUserCompleteResponse {
        id: 7,
        name: Some("Before".into()),
        verified: Some(false),
        ..Default::default()
    }
    .encode_to_vec();
    let mut full = contact_reads::cached_profile(&bytes, 7).unwrap();
    full.name = Some("After".into());
    full.verified = Some(true);
    full.about = Some("extended only".into());
    let basic = contact_reads::cached_profile(&restrict_basic(&bytes, &full).unwrap(), 7).unwrap();
    assert_eq!(basic.name.as_deref(), Some("After"));
    assert_eq!(basic.verified, Some(true));
    assert!(basic.about.is_none());
}

#[test]
fn extended_photo_advances_only_the_same_disclosed_selection_and_main() {
    let bytes = p::GetUserCompleteResponse {
        id: 7,
        photo: Some(p::UserPhoto {
            file_id: 9,
            photo_id: 8,
            representation_revision: Some(1),
            ..Default::default()
        }),
        ..Default::default()
    }
    .encode_to_vec();
    let mut full = contact_reads::cached_profile(&bytes, 7).unwrap();
    let photo = full.photo.as_mut().unwrap();
    photo.representation_revision = Some(2);
    photo.thumbnail = Some(contact_reads::UserPhotoThumbnail {
        file_id: 10,
        width: 10,
        height: 20,
    });
    let basic = contact_reads::cached_profile(&restrict_basic(&bytes, &full).unwrap(), 7).unwrap();
    let photo = basic.photo.unwrap();
    assert_eq!(photo.representation_revision, Some(2));
    assert_eq!(photo.thumbnail.unwrap().file_id, 10);
    full.photo.as_mut().unwrap().photo_id = 11;
    assert!(
        contact_reads::cached_profile(&restrict_basic(&bytes, &full).unwrap(), 7)
            .unwrap()
            .photo
            .is_none()
    );
}

#[test]
fn extended_failure_rotates_past_a_page_without_reloading_basic() {
    let db = Storage::open_in_memory().unwrap();
    let key = db.directory_fence("user:500", "viewer").unwrap();
    let pending = |id| DirectoryPeer {
        id,
        basic: Some(
            p::GetUserCompleteResponse {
                id,
                ..Default::default()
            }
            .encode_to_vec(),
        ),
        extended: None,
    };
    let mut key = db
        .commit_directory(key, Write::Users((1..=105).map(pending).collect()))
        .unwrap();
    let mut finished = BTreeSet::new();
    for _ in 0..20 {
        let ids = db.directory_refresh_ids(&key, 0, false).unwrap();
        let (basic, extended) = plan(db.directory_peers(&key, &ids).unwrap());
        assert!(basic.is_empty());
        assert!(extended.len() <= EXTENDED_PER_TURN);
        for mut row in extended {
            let id = row.id;
            // Simulate interruption after rotating the head or a failed full RPC.
            key = db
                .commit_directory(key, Write::Users(vec![pending(id)]))
                .unwrap();
            if id != 1 {
                assert!(finished.insert(id));
                row.extended = row.basic.clone();
                key = db.commit_directory(key, Write::Users(vec![row])).unwrap();
            }
        }
        if finished.len() == 104 {
            break;
        }
    }
    assert_eq!(finished.len(), 104);
    assert_eq!(db.directory_refresh_ids(&key, 0, false).unwrap(), [1]);
}

#[test]
fn repeated_hint_cannot_republish_an_inflight_extension_or_displace_older_work() {
    let db = Storage::open_in_memory().unwrap();
    let key = db.directory_fence("user:42", "viewer").unwrap();
    let pending = |id| DirectoryPeer {
        id,
        basic: Some(
            p::GetUserCompleteResponse {
                id,
                ..Default::default()
            }
            .encode_to_vec(),
        ),
        extended: None,
    };
    let key = db
        .commit_directory(key, Write::Users(vec![pending(1), pending(2)]))
        .unwrap();
    let inflight = db
        .commit_directory(key, Write::Users(vec![pending(1)]))
        .unwrap();
    let mut current = inflight.clone();
    for _ in 0..5 {
        current = db
            .commit_directory(
                current,
                withdrawal(&[hint(Change::UserChanged(p::UserChanged { user_id: 1 }))]).unwrap(),
            )
            .unwrap();
    }
    assert_eq!(
        db.directory_refresh_ids(&current, 0, false).unwrap(),
        [2, 1]
    );
    let mut stale = pending(1);
    stale.extended = stale.basic.clone();
    assert!(matches!(
        db.commit_directory(inflight, Write::Users(vec![stale])),
        Err(StorageError::CacheScopeChanged)
    ));
    let (basic, extended) = plan(db.directory_peers(&current, &[2, 1]).unwrap());
    assert_eq!(basic, [1]);
    assert_eq!(extended[0].id, 2);
}

#[test]
fn interruption_does_not_prove_withdrawal() {
    assert!(!withdraw_on_error(&E::NetworkUnavailable));
    assert!(withdraw_on_error(&invalid()));
    assert!(withdraw_on_error(&E::SignedOut));
}

#[test]
fn reconnect_removal_hides_search_fields_before_peer_retrieval() {
    let db = Storage::open_in_memory().unwrap();
    let key = db.directory_fence("user:42", "active").unwrap();
    let roster = || {
        Write::Contacts(
            Some(
                p::GetContactsResponse {
                    contacts: vec![p::Contact {
                        user_id: 7,
                        custom_id: "entry".into(),
                        ..Default::default()
                    }],
                    saved_count: 1,
                }
                .encode_to_vec(),
            ),
            vec![7],
        )
    };
    let key = db.commit_directory(key, roster()).unwrap();
    let profile = p::GetUserCompleteResponse {
        id: 7,
        name: Some("Private".into()),
        ..Default::default()
    }
    .encode_to_vec();
    let peer = || {
        Write::Users(vec![DirectoryPeer {
            id: 7,
            basic: Some(profile.clone()),
            extended: Some(profile.clone()),
        }])
    };
    let key = db.commit_directory(key, peer()).unwrap();
    let key = db.commit_directory(key, roster()).unwrap();
    let visible = |key: &DirectoryFence| {
        let ids = db.directory_ids(key, 0).unwrap();
        db.directory_peers(key, &ids)
            .unwrap()
            .into_iter()
            .any(|row| matches!(slot(row, false).unwrap(), LocalUser::Visible { .. }))
    };
    assert!(visible(&key));
    // Rejecting a seed after withdrawal must roll back both changes.
    assert!(db
        .commit_directory(key.clone(), Write::Contacts(Some(vec![]), vec![0]))
        .is_err());
    assert!(visible(&key));
    let removed = db
        .commit_directory(key.clone(), Write::Contacts(Some(vec![]), vec![]))
        .unwrap();
    assert!(!withdraw_on_error(&E::NetworkUnavailable));
    assert_eq!(db.directory_lists(&removed).unwrap().contacts, Some(vec![]));
    assert!(!visible(&removed));
    assert!(db.directory_peers(&removed, &[7]).unwrap()[0]
        .extended
        .is_none());
    assert_eq!(db.directory_refresh_ids(&removed, 0, false).unwrap(), [7]);
    assert!(matches!(
        db.commit_directory(key, peer()),
        Err(StorageError::CacheScopeChanged)
    ));
}

fn hint(change: Change) -> p::Update {
    p::Update {
        change: Some(change),
    }
}

#[test]
fn unconditional_empty_lists_are_distinct_from_unknown_and_withdrawn() {
    assert!(p::GetContactsRequest { hash: 0 }.encode_to_vec().is_empty());
    let db = Storage::open_in_memory().unwrap();
    let key = db.directory_fence("user:42", "active").unwrap();
    let lists = db.directory_lists(&key).unwrap();
    assert!(lists.contacts.is_none() && lists.saved.is_none() && lists.blocked.is_none());
    let empty = contacts(contact_reads::ContactList {
        contacts: vec![],
        saved_count: 0,
    })
    .unwrap();
    let key = db
        .commit_directory(key, Write::Contacts(Some(empty.encode_to_vec()), vec![]))
        .unwrap();
    let key = db
        .commit_directory(key, Write::Saved(Some(saved(vec![]))))
        .unwrap();
    let key = db
        .commit_directory(key, Write::Blocked(Some(vec![]), vec![]))
        .unwrap();
    let lists = db.directory_lists(&key).unwrap();
    assert_eq!(lists.contacts, Some(vec![]));
    assert_eq!(lists.saved, Some(vec![]));
    assert_eq!(
        membership(&blocks(lists, 42).unwrap().unwrap(), 7),
        Some(false)
    );
    let key = db
        .commit_directory(
            key,
            withdrawal(&[hint(Change::ContactsChanged(Default::default()))]).unwrap(),
        )
        .unwrap();
    let lists = db.directory_lists(&key).unwrap();
    assert!(lists.contacts.is_none() && lists.saved.is_none() && lists.blocked.is_some());
}

#[test]
fn block_scan_rejects_self_and_duplicates_and_keeps_partial_unknown() {
    let scan = |ids: Vec<i64>| {
        blocks(
            DirectoryLists {
                blocked: Some(
                    p::GetBlockedResponse {
                        count: 2,
                        blocked: ids
                            .into_iter()
                            .map(|peer_id| p::PeerBlocked { peer_id })
                            .collect(),
                    }
                    .encode_to_vec(),
                ),
                ..Default::default()
            },
            42,
        )
    };
    assert!(scan(vec![42]).is_err());
    assert!(scan(vec![7, 7]).is_err());
    let rows = scan(vec![7]).unwrap().unwrap();
    assert_eq!(membership(&rows, 7), Some(true));
    assert_eq!(membership(&rows, 8), None);
}

#[test]
fn full_withholding_removes_basic_disclosures_without_promoting_private_fields() {
    let basic = p::GetUserCompleteResponse {
        id: 7,
        name: Some("Ari".into()),
        phone_number: Some("+12025550123".into()),
        photo: Some(p::UserPhoto {
            photo_id: 8,
            file_id: 9,
            representation_revision: Some(2),
            thumbnail: Some(p::Thumbnail {
                file_id: 10,
                width: 10,
                height: 20,
            }),
            ..Default::default()
        }),
        ..Default::default()
    }
    .encode_to_vec();
    let mut full = contact_reads::cached_profile(&basic, 7).unwrap();
    full.about = Some("extended".into());
    full.phone_number = None;
    full.photo.as_mut().unwrap().thumbnail = None;
    let narrowed = restrict_basic(&basic, &full).unwrap();
    let row = contact_reads::cached_profile(&narrowed, 7).unwrap();
    assert!(row.phone_number.is_none() && row.about.is_none());
    assert_eq!(row.name.as_deref(), Some("Ari"));
    assert!(row.photo.unwrap().thumbnail.is_none());
    full.photo.as_mut().unwrap().representation_revision = Some(3);
    let replaced = restrict_basic(&basic, &full).unwrap();
    assert_eq!(
        contact_reads::cached_profile(&replaced, 7)
            .unwrap()
            .photo
            .unwrap()
            .representation_revision,
        Some(3)
    );
    full.user_id = 8;
    assert!(restrict_basic(&basic, &full).is_err());
    full.user_id = 7;
    full.photo = None;
    assert!(
        contact_reads::cached_profile(&restrict_basic(&basic, &full).unwrap(), 7)
            .unwrap()
            .photo
            .is_none()
    );
}

#[test]
fn withdrawn_fields_and_ordered_slots_are_not_filled_from_another_projection() {
    let db = Storage::open_in_memory().unwrap();
    let key = db.directory_fence("user:42", "viewer").unwrap();
    let basic = p::GetUserCompleteResponse {
        id: 7,
        verified: Some(false),
        ..Default::default()
    };
    let mut full = basic.clone();
    full.about = Some("full only".into());
    let key = db
        .commit_directory(
            key,
            Write::Users(vec![
                unavailable(9),
                DirectoryPeer {
                    id: 7,
                    basic: Some(basic.encode_to_vec()),
                    extended: Some(full.encode_to_vec()),
                },
            ]),
        )
        .unwrap();
    let read = |key: &DirectoryFence, extended| {
        db.directory_peers(key, &[9, 7, 9, 8])
            .unwrap()
            .into_iter()
            .map(|v| slot(v, extended).unwrap())
            .collect::<Vec<_>>()
    };
    assert!(
        matches!(read(&key,false).as_slice(),[LocalUser::Unavailable{user_id:9},LocalUser::Visible{profile},LocalUser::Unavailable{user_id:9},LocalUser::Unknown{user_id:8}] if profile.about.is_none() && profile.verified==Some(false))
    );
    assert!(
        matches!(&read(&key,true)[1],LocalUser::Visible{profile} if profile.about.as_deref()==Some("full only"))
    );
    let update = hint(Change::UserChanged(p::UserChanged { user_id: 7 }));
    let key = db
        .commit_directory(key, withdrawal(&[update.clone(), update]).unwrap())
        .unwrap();
    for extended in [true, false] {
        assert!(matches!(
            &read(&key, extended)[1],
            LocalUser::Unknown { user_id: 7 }
        ));
    }
    assert_eq!(db.directory_ids(&key, 0).unwrap(), [7, 9]);
}

#[test]
fn hints_are_not_membership_and_filtered_absence_is_not_negative() {
    let block = |blocked| {
        hint(Change::PeerBlockChanged(p::PeerBlockChanged {
            user_id: 8,
            blocked,
        }))
    };
    assert!(
        matches!(withdrawal(&[block(false),block(true)]),Some(Write::Withdraw{blocked:true,contacts:false,ids,..}) if ids==[8])
    );
    assert!(matches!(
        withdrawal(&[hint(Change::ContactsChanged(Default::default()))]),
        Some(Write::Withdraw {
            contacts: true,
            blocked: false,
            all_users: true,
            ..
        })
    ));
    for changes in [
        vec![],
        vec![hint(Change::ReconciliationRequired(Default::default()))],
    ] {
        assert!(matches!(
            withdrawal(&changes),
            Some(Write::Withdraw {
                contacts: true,
                blocked: true,
                all_users: true,
                ..
            })
        ));
    }
    let mut rows = p::GetBlockedResponse::default();
    assert_eq!(membership(&rows, 7), Some(false));
    rows.count = 2;
    rows.blocked.push(p::PeerBlocked { peer_id: 8 });
    assert_eq!(membership(&rows, 7), None);
    assert_eq!(membership(&rows, 8), Some(true));
}

#[test]
fn transient_fields_never_enter_the_directory() {
    let mut v = contact_reads::cached_profile(
        &p::GetUserCompleteResponse {
            id: 7,
            ..Default::default()
        }
        .encode_to_vec(),
        7,
    )
    .unwrap();
    v.presence = Some(contact_reads::UserPresence::Online);
    v.photo = Some(contact_reads::UserPhoto {
        file_id: 11,
        photo_id: 12,
        inline_preview: Some(contact_reads::UserPhotoPreview {
            width: 1,
            height: 1,
            jpeg: vec![42; 10],
        }),
        representation_revision: Some(u64::MAX),
        thumbnail: None,
    });
    let bytes = profile(v).unwrap();
    let row = p::GetUserCompleteResponse::decode(&*bytes).unwrap();
    assert!(row.presence.is_none());
    let photo = row.photo.unwrap();
    assert!(photo.inline_preview.is_none());
    assert_eq!(photo.representation_revision, Some(u64::MAX));
    assert!(contact_reads::cached_profile(&bytes, 8).is_err());
}

#[test]
fn contacts_key_by_custom_id_and_search_is_literal() {
    let row = |id: &str| p::Contact {
        user_id: 7,
        custom_id: id.into(),
        first_name: "Éva".into(),
        ..Default::default()
    };
    let mut rows = p::GetContactsResponse {
        contacts: vec![row("a"), row("b")],
        saved_count: 3,
    };
    validate_contacts(&rows).unwrap();
    assert!(matches("éva", "Éva", None, ""));
    assert!(!matches("%", "Éva", None, ""));
    let (values, next) = page(rows.contacts.iter(), 0, 1);
    assert_eq!(values[0].custom_id, "a");
    assert_eq!(next, Some(1));
    rows.contacts.push(row("a"));
    assert!(validate_contacts(&rows).is_err());
}
