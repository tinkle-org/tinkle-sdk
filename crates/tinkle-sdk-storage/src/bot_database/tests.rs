use super::*;
use std::fs;

#[cfg(unix)]
#[test]
fn sqlite_open_failure_leaves_no_reserved_file() {
    let dir = tempfile::tempdir().unwrap();
    let mut parent = dir.path().to_owned();
    // Bundled SQLite's Unix VFS has a shorter path limit than the filesystem.
    while parent.as_os_str().len() < 600 {
        parent.push("long-parent-directory".repeat(3));
    }
    fs::create_dir_all(&parent).unwrap();
    fs::write(parent.join("control"), []).unwrap();

    let path = parent.join("inbox.sqlite");
    assert!(create_bot_inbox(&path).is_err());
    assert!(!path.exists());
    assert_eq!(fs::read_dir(&parent).unwrap().count(), 1);
}

#[test]
fn creation_refuses_orphan_sidecars_without_touching_them() {
    for suffix in ["wal", "shm", "journal"] {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("inbox");
        let sidecar = dir.path().join(format!("inbox-{suffix}"));
        fs::write(&sidecar, suffix).unwrap();

        assert!(create_bot_inbox(&path).is_err());
        assert!(!path.exists());
        assert_eq!(fs::read(sidecar).unwrap(), suffix.as_bytes());
    }
}

#[test]
fn publication_refuses_a_destination_created_during_initialization() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("inbox");
    let staging = tempfile::tempdir_in(dir.path()).unwrap();
    let staged = staging.path().join("inbox");
    require_unused(&path).unwrap();
    initialize_staged(&staged).unwrap();
    fs::write(&path, b"existing").unwrap();

    assert!(publish(&staged, &path).is_err());
    drop(staging);
    assert_eq!(fs::read(path).unwrap(), b"existing");
}

#[test]
fn published_main_file_reopens_in_wal_mode_and_requires_its_own_identity() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("inbox");
    let staging = tempfile::tempdir_in(dir.path()).unwrap();
    let staged = staging.path().join("inbox");
    let identity = initialize_staged(&staged).unwrap();
    publish(&staged, &path).unwrap();
    drop(staging);
    assert_eq!(fs::read_dir(dir.path()).unwrap().count(), 1);

    let database = open_existing(&path, Some(&identity)).unwrap();
    let mode: String = database
        .storage()
        .lock()
        .unwrap()
        .query_row("PRAGMA journal_mode", [], |row| row.get(0))
        .unwrap();
    assert_eq!(mode, "wal");

    drop(database);
    let new_path = dir.path().join("replacement");
    let replacement = create_bot_inbox(&new_path).unwrap();
    let new_identity = replacement.storage().authored_cache_identity().unwrap();
    drop(replacement);
    assert!(matches!(
        open_existing(&new_path, Some(&identity)),
        Err(StorageError::CacheScopeChanged)
    ));
    let replacement = reopen_bot_inbox(&new_path).unwrap();
    assert_eq!(
        replacement.storage().authored_cache_identity().unwrap(),
        new_identity
    );
}
