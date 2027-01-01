use super::*;
use std::{
    collections::HashSet,
    fs,
    io::ErrorKind,
    path::{Path, PathBuf},
};

fn preview_name(path: &Path) -> bool {
    path.file_name()
        .and_then(|s| s.to_str())
        .and_then(|s| s.strip_prefix("viewer-"))
        .and_then(|s| s.strip_suffix(".part"))
        .is_some_and(|nonce| nonce.len() == 6 && nonce.bytes().all(|b| b.is_ascii_alphanumeric()))
}

fn preview_root(base: &Path, namespace: &str) -> Result<PathBuf, Error> {
    if namespace.len() != 64 || !namespace.bytes().all(|b| b.is_ascii_hexdigit()) {
        return Err(Error::CacheScopeChanged);
    }
    let previews = base.join("previews");
    let root = previews.join(namespace);
    for dir in [
        base.parent().ok_or(Error::CacheScopeChanged)?,
        base,
        &previews,
        &root,
    ] {
        match fs::symlink_metadata(dir) {
            Ok(m) if m.is_dir() => {}
            Err(e) if e.kind() == ErrorKind::NotFound => break,
            _ => return Err(Error::CacheScopeChanged),
        }
    }
    Ok(root)
}

// Creation takes the same SQLite writer lock until the new copy is locked.
// A live renderer can drop its TempPath at any point during enumeration.
fn sweep_previews(
    tx: &Connection,
    principal: &str,
    namespace: &str,
    root: &Path,
) -> Result<u64, Error> {
    let mut freed = 0u64;
    match fs::read_dir(root) {
        Ok(entries) => {
            for entry in entries {
                let path = entry.map_err(inaccessible)?.path();
                if !preview_name(&path) {
                    continue;
                }
                match fs::symlink_metadata(&path) {
                    Ok(m) if m.is_file() => {}
                    Ok(_) => continue,
                    Err(e) if e.kind() == ErrorKind::NotFound => continue,
                    Err(e) => return Err(inaccessible(e)),
                }
                freed = freed.saturating_add(remove(&path)?);
            }
        }
        Err(e) if e.kind() == ErrorKind::NotFound => {}
        Err(e) => return Err(inaccessible(e)),
    }
    // A checkpoint referring to an unlinked private preview cannot resume a download.
    let mut stmt = tx.prepare(
        "SELECT j.job_id,j.temp_path FROM file_transfers j JOIN media_transfers_v1 m USING(principal,job_id)
         WHERE j.principal=? AND m.deployment=? AND j.kind='download' AND j.state='active'")?;
    let mut rows = stmt.query(params![principal, namespace])?;
    let mut stale = Vec::new();
    while let Some(row) = rows.next()? {
        let path = PathBuf::from(row.get::<_, String>(1)?);
        if path.parent() == Some(root)
            && preview_name(&path)
            && fs::symlink_metadata(path).is_err_and(|e| e.kind() == ErrorKind::NotFound)
        {
            stale.push(row.get::<_, String>(0)?);
        }
    }
    for id in stale {
        tx.execute(
            "DELETE FROM file_transfers WHERE principal=? AND job_id=?",
            params![principal, id],
        )?;
    }
    Ok(freed)
}

fn owned(name: &str, namespace: &str) -> bool {
    let suffix = if let Some(stem) = name.strip_suffix(".bin") {
        stem
    } else if let Some(stem) = name
        .strip_prefix("transfer-")
        .and_then(|s| s.strip_suffix(".part"))
    {
        let Some((key, nonce)) = stem.rsplit_once('-') else {
            return false;
        };
        if nonce.len() != 6 || !nonce.bytes().all(|c| c.is_ascii_alphanumeric()) {
            return false;
        }
        key
    } else {
        return false;
    };
    let mut pieces = suffix.split('-');
    let digest = |v: &str| v.len() == 64 && v.bytes().all(|b| b.is_ascii_hexdigit());
    pieces.next() == Some(namespace)
        && pieces.next().is_some_and(|id| {
            id.parse::<i64>()
                .is_ok_and(|i| i > 0 && i.to_string() == id)
        })
        && pieces.next().is_some_and(digest)
        && pieces.next().is_some_and(digest)
        && pieces.next().is_none()
}

fn inaccessible(_: std::io::Error) -> Error {
    Error::Unavailable("media cache unavailable".into())
}

enum EvictionLease {
    Missing,
    Busy,
    Locked(fs::File),
}

fn eviction_lease(path: &Path) -> Result<EvictionLease, Error> {
    let file = match fs::File::open(path) {
        Ok(file) => file,
        Err(e) if e.kind() == ErrorKind::NotFound => return Ok(EvictionLease::Missing),
        Err(e) => return Err(inaccessible(e)),
    };
    if file.try_lock().is_err() {
        return Ok(EvictionLease::Busy);
    }
    Ok(EvictionLease::Locked(file))
}

fn remove(path: &Path) -> Result<u64, Error> {
    let EvictionLease::Locked(file) = eviction_lease(path)? else {
        return Ok(0);
    };
    let size = file.metadata().map_err(inaccessible)?.len();
    match fs::remove_file(path) {
        Ok(()) => Ok(size),
        Err(e) if e.kind() == ErrorKind::NotFound => Ok(0),
        Err(e) => Err(inaccessible(e)),
    }
}

fn check_download_root(root: &Path) -> Result<(), Error> {
    match fs::symlink_metadata(root) {
        Err(e) if e.kind() == ErrorKind::NotFound => Ok(()),
        Ok(m) if m.is_dir() => Ok(()),
        _ => Err(Error::CacheScopeChanged),
    }
}

impl Storage {
    /// Hold the exclusive file lock through download and the renderer's entire lease.
    pub fn create_locked_preview(
        &self,
        principal: &str,
        namespace: &str,
        incarnation: u64,
    ) -> Result<tempfile::NamedTempFile, Error> {
        let base = self.preparation_directory(principal)?;
        let mut db = self.lock()?;
        let tx = db.transaction_with_behavior(TransactionBehavior::Immediate)?;
        check(&tx, principal, incarnation)?;
        let root = preview_root(&base, namespace)?;
        sweep_previews(&tx, principal, namespace, &root)?;
        fs::create_dir_all(&root).map_err(inaccessible)?;
        let file = tempfile::Builder::new()
            .prefix("viewer-")
            .suffix(".part")
            .tempfile_in(root)
            .map_err(inaccessible)?;
        file.as_file()
            .try_lock()
            .map_err(|_| Error::Unavailable("preview lock unavailable".into()))?;
        tx.commit()?;
        Ok(file)
    }

    /// Evict least-recently-used copies only. A displaced file, an interrupted rename,
    /// and an orphaned partial have no effect on pending uploads or their receipts.
    pub fn trim_downloads(
        &self,
        principal: &str,
        namespace: &str,
        incarnation: u64,
        root: &Path,
        max_bytes: u64,
    ) -> Result<u64, Error> {
        let base = self.preparation_directory(principal)?;
        let mut db = self.lock()?;
        let tx = db.transaction_with_behavior(TransactionBehavior::Immediate)?;
        check(&tx, principal, incarnation)?;
        preview_root(&base, namespace)?;
        check_download_root(root)?;
        trim_cache_entries(&tx, principal, namespace, root, max_bytes)?;
        tx.commit()?;

        // Unlink only after availability is committed. A fresh writer lock and
        // snapshot protect copies published or checkpointed by another connection.
        let tx = db.transaction_with_behavior(TransactionBehavior::Immediate)?;
        check(&tx, principal, incarnation)?;
        let previews = preview_root(&base, namespace)?;
        check_download_root(root)?;
        let freed = sweep_downloads(&tx, principal, namespace, root)?
            .saturating_add(sweep_previews(&tx, principal, namespace, &previews)?);
        tx.commit()?;
        Ok(freed)
    }
}

fn trim_cache_entries(
    tx: &Connection,
    principal: &str,
    namespace: &str,
    root: &Path,
    max_bytes: u64,
) -> Result<(), Error> {
    let mut eligible = Vec::new();
    let mut total = 0u64;
    {
        let mut stmt = tx.prepare(
            "SELECT j.file_scope,j.file_id,j.temp_path,c.relative_path,c.pinned,c.actual_size
             FROM media_transfers_v1 m JOIN file_transfers j USING(principal,job_id)
             JOIN file_cache_entries c ON c.principal=j.principal AND c.scope=j.file_scope
                AND c.file_id=j.file_id AND c.relative_path=substr(j.job_id,10)||'.bin'
             WHERE m.principal=? AND m.deployment=? AND j.kind='download' AND j.state='complete'
             ORDER BY c.last_access ASC,m.rowid ASC",
        )?;
        let mut rows = stmt.query(params![principal, namespace])?;
        while let Some(row) = rows.next()? {
            let path = PathBuf::from(row.get::<_, String>(2)?);
            let name: String = row.get(3)?;
            if path != root.join(&name) || !owned(&name, namespace) {
                continue;
            }
            let current = match fs::symlink_metadata(&path) {
                Ok(m) if m.is_file() => Some(m.len()),
                Ok(_) => None,
                Err(e) if e.kind() == ErrorKind::NotFound => None,
                Err(e) => return Err(inaccessible(e)),
            };
            let valid = current == Some(row.get::<_, u64>(5)?);
            if valid {
                total = total.saturating_add(current.unwrap_or_default());
            }
            if !valid || !row.get::<_, bool>(4)? {
                eligible.push((
                    path,
                    row.get::<_, String>(0)?,
                    row.get::<_, i64>(1)?,
                    current.filter(|_| valid),
                ));
            }
        }
    }
    for (path, scope, id, size) in eligible {
        let _lease = if let Some(size) = size {
            if total <= max_bytes {
                continue;
            }
            let lease = eviction_lease(&path)?;
            if matches!(lease, EvictionLease::Busy) {
                continue;
            }
            total -= size;
            Some(lease)
        } else {
            None
        };
        tx.execute(
            "DELETE FROM file_cache_entries WHERE principal=? AND scope=? AND file_id=?",
            params![principal, scope, id],
        )?;
    }
    Ok(())
}

// Only paths unreferenced by the current checkpoint/publication snapshot are
// eligible. The exclusive file lock also protects readers and in-flight writers.
fn sweep_downloads(
    tx: &Connection,
    principal: &str,
    namespace: &str,
    root: &Path,
) -> Result<u64, Error> {
    let mut stmt = tx.prepare(
        "SELECT j.temp_path,c.relative_path
         FROM media_transfers_v1 m JOIN file_transfers j USING(principal,job_id)
         LEFT JOIN file_cache_entries c ON c.principal=j.principal AND c.scope=j.file_scope
            AND c.file_id=j.file_id AND c.relative_path=substr(j.job_id,10)||'.bin'
            AND j.state='complete'
         WHERE m.principal=? AND m.deployment=? AND j.kind='download'
            AND (j.state<>'complete' OR c.relative_path IS NOT NULL)",
    )?;
    let mut rows = stmt.query(params![principal, namespace])?;
    let mut retained = HashSet::new();
    while let Some(row) = rows.next()? {
        let path = PathBuf::from(row.get::<_, String>(0)?);
        let name: Option<String> = row.get(1)?;
        if path.parent() == Some(root) && name.is_none_or(|name| path == root.join(name)) {
            retained.insert(path);
        }
    }
    let mut freed = 0u64;
    match fs::read_dir(root) {
        Ok(entries) => {
            for entry in entries {
                let entry = entry.map_err(inaccessible)?;
                let path = entry.path();
                if !retained.contains(&path)
                    && entry
                        .file_name()
                        .to_str()
                        .is_some_and(|s| owned(s, namespace))
                    && entry.file_type().map_err(inaccessible)?.is_file()
                {
                    freed = freed.saturating_add(remove(&path)?);
                }
            }
        }
        Err(e) if e.kind() == ErrorKind::NotFound => {}
        Err(e) => return Err(inaccessible(e)),
    }
    Ok(freed)
}

#[cfg(test)]
mod tests {
    use super::*;

    fn published_copy(
        db: &Storage,
        principal: &str,
        scope: &str,
        root: &Path,
        id: i64,
    ) -> (FileTransferJob, Measurement, String) {
        let key = format!("{scope}-{id}-{scope}-{scope}");
        let name = format!("{key}.bin");
        let path = root.join(&name);
        fs::write(&path, [1; 7]).unwrap();
        let job = FileTransferJob {
            job_id: format!("download:{key}"),
            kind: "download".into(),
            file_scope: scope.into(),
            file_id: id,
            upload_id: String::new(),
            state: "complete".into(),
            session_json: "proof".into(),
            temp_path: path.to_str().unwrap().into(),
            resume_offset: 7,
            updated_at: id,
        };
        let facts = Measurement {
            deployment: scope.into(),
            incarnation: 0,
            total: 7,
            digest: [1; 32],
            representation: None,
        };
        db.save_download(principal, &job, &facts, Some(&name))
            .unwrap();
        (job, facts, name)
    }

    #[test]
    fn trim_rollback_preserves_bytes_for_all_available_rows() {
        let dir = tempfile::tempdir().unwrap();
        let root = dir.path();
        let db = Storage::open_in_memory().unwrap();
        let p = "user:42";
        let scope = "a".repeat(64);
        let (_, _, first) = published_copy(&db, p, &scope, root, 1);
        let (_, _, second) = published_copy(&db, p, &scope, root, 2);
        let before = db.transfer_progress(p, &scope, 0, None).unwrap();
        assert!(before.1.iter().all(|row| row.available));
        db.lock()
            .unwrap()
            .execute_batch(
                "CREATE TRIGGER stop_trim BEFORE DELETE ON file_cache_entries WHEN OLD.file_id=2
                 BEGIN SELECT RAISE(ABORT,'interrupted'); END;",
            )
            .unwrap();

        assert!(db.trim_downloads(p, &scope, 0, root, 0).is_err());
        assert_eq!(db.transfer_progress(p, &scope, 0, None).unwrap(), before);
        assert_eq!(fs::read(root.join(first)).unwrap(), [1; 7]);
        assert_eq!(fs::read(root.join(second)).unwrap(), [1; 7]);
    }

    #[test]
    fn sweep_uses_current_rows_after_another_connection_republishes() {
        let dir = tempfile::tempdir().unwrap();
        let root = dir.path();
        let path = root.join("cache");
        let open = || Storage::open(path.to_str().unwrap()).unwrap();
        let db = open();
        let p = "user:42";
        let scope = "a".repeat(64);
        let (job, facts, name) = published_copy(&db, p, &scope, root, 1);
        let (_, _, evicted) = published_copy(&db, p, &scope, root, 2);
        let mut conn = db.lock().unwrap();
        let tx = conn
            .transaction_with_behavior(TransactionBehavior::Immediate)
            .unwrap();
        trim_cache_entries(&tx, p, &scope, root, 0).unwrap();
        tx.commit().unwrap();
        open().save_download(p, &job, &facts, Some(&name)).unwrap();

        let tx = conn
            .transaction_with_behavior(TransactionBehavior::Immediate)
            .unwrap();
        assert_eq!(sweep_downloads(&tx, p, &scope, root).unwrap(), 7);
        tx.commit().unwrap();
        assert!(!root.join(evicted).exists());
        assert_eq!(fs::read(root.join(name)).unwrap(), [1; 7]);
    }

    #[test]
    fn reopened_cache_sweeps_only_unlocked_viewer_copies_and_stale_prefixes() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("cache");
        let open = || Storage::open(path.to_str().unwrap()).unwrap();
        let db = open();
        let p = "user:42";
        let namespace = "a".repeat(64);
        let live = db.create_locked_preview(p, &namespace, 0).unwrap();
        let root = live.path().parent().unwrap();
        let orphan = root.join("viewer-Ab1234.part");
        let foreign = root.join("viewer-foreign.part");
        fs::write(&orphan, [7; 12]).unwrap();
        fs::write(&foreign, [8; 12]).unwrap();
        #[cfg(unix)]
        std::os::unix::fs::symlink(&foreign, root.join("viewer-link12.part")).unwrap();
        let facts = Measurement {
            deployment: namespace.clone(),
            incarnation: 0,
            total: 12,
            digest: [1; 32],
            representation: None,
        };
        for (id, file) in [(1, orphan.as_path()), (2, live.path())] {
            let job = FileTransferJob {
                job_id: format!("download:{id}"),
                kind: "download".into(),
                file_scope: namespace.clone(),
                file_id: id,
                upload_id: String::new(),
                state: "active".into(),
                session_json: "proof".into(),
                temp_path: file.to_str().unwrap().into(),
                resume_offset: 7,
                updated_at: 1,
            };
            db.save_download(p, &job, &facts, None).unwrap();
        }
        drop(db);
        let db = open();
        let downloads = dir.path().join("downloads");
        assert_eq!(
            db.trim_downloads(p, &namespace, 0, &downloads, u64::MAX)
                .unwrap(),
            12
        );
        assert!(!orphan.exists());
        assert!(live.path().exists() && foreign.exists());
        #[cfg(unix)]
        assert!(root.join("viewer-link12.part").is_symlink());
        assert!(db.get_file_transfer(p, "download:1").unwrap().is_none());
        assert!(db.get_file_transfer(p, "download:2").unwrap().is_some());
        fs::write(&orphan, [9; 12]).unwrap();
        drop(live);
        let next = db.create_locked_preview(p, &namespace, 0).unwrap();
        assert!(!orphan.exists() && next.path().exists());
        assert!(db.get_file_transfer(p, "download:2").unwrap().is_none());
    }

    #[test]
    fn quota_skips_locked_and_foreign_copies_and_preserves_restart_work() {
        let dir = tempfile::tempdir().unwrap();
        let root = dir.path();
        let db = Storage::open_in_memory().unwrap();
        let p = "user:42";
        let scope = "a".repeat(64);
        let name = |n| format!("{scope}-{n}-{scope}-{scope}");
        let write = |path: &Path| fs::write(path, [1; 7]).unwrap();
        let path = |n| root.join(format!("{}.bin", name(n)));
        for n in 1..=2 {
            published_copy(&db, p, &scope, root, n);
        }
        let partial = root.join(format!("transfer-{}-abc123.part", name(3)));
        write(&partial);
        let facts = Measurement {
            deployment: scope.clone(),
            incarnation: 0,
            total: 7,
            digest: [1; 32],
            representation: None,
        };
        let job = FileTransferJob {
            job_id: format!("download:{}", name(3)),
            kind: "download".into(),
            file_scope: scope.clone(),
            file_id: 3,
            upload_id: String::new(),
            state: "active".into(),
            session_json: "proof".into(),
            temp_path: partial.to_str().unwrap().into(),
            resume_offset: 7,
            updated_at: 3,
        };
        db.save_download(p, &job, &facts, None).unwrap();
        let held = fs::File::open(path(1)).unwrap();
        held.try_lock_shared().unwrap();
        let orphan = root.join(format!("transfer-{}-def234.part", name(4)));
        let foreign = root.join(format!("{}-4-{scope}-{scope}.bin", "b".repeat(64)));
        write(&orphan);
        write(&path(5));
        write(&foreign);
        assert_eq!(db.trim_downloads(p, &scope, 0, root, 7).unwrap(), 21);
        assert!(!path(2).exists() && !path(5).exists() && !orphan.exists());
        assert!(path(1).exists() && foreign.exists());
        assert!(partial.exists());
        drop(held);
        assert_eq!(db.trim_downloads(p, &scope, 0, root, 0).unwrap(), 7);
        assert!(db
            .transfer_progress(p, &scope, 0, None)
            .unwrap()
            .1
            .iter()
            .all(|row| !row.available));
        assert_eq!(db.list_file_transfers(p, None).unwrap().len(), 3);
    }
}
