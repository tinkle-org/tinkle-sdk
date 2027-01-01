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
                freed = freed.saturating_add(remove(&path)?.unwrap_or_default());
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

// SQLite serializes publishers; the file lock protects readers, including other processes.
fn remove(path: &Path) -> Result<Option<u64>, Error> {
    let file = match fs::File::open(path) {
        Ok(file) => file,
        Err(e) if e.kind() == ErrorKind::NotFound => return Ok(Some(0)),
        Err(e) => return Err(inaccessible(e)),
    };
    if file.try_lock().is_err() {
        return Ok(None);
    }
    let size = file.metadata().map_err(inaccessible)?.len();
    match fs::remove_file(path) {
        Ok(()) => Ok(Some(size)),
        Err(e) if e.kind() == ErrorKind::NotFound => Ok(Some(0)),
        Err(e) => Err(inaccessible(e)),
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
        let previews = preview_root(&base, namespace)?;
        match fs::symlink_metadata(root) {
            Err(e) if e.kind() == ErrorKind::NotFound => {}
            Ok(m) if m.is_dir() => {}
            _ => return Err(Error::CacheScopeChanged),
        }
        let mut retained = HashSet::new();
        let mut eligible = Vec::new();
        let mut total = 0u64;
        let mut freed = sweep_previews(&tx, principal, namespace, &previews)?;
        {
            let mut stmt=tx.prepare(
                "SELECT j.file_scope,j.file_id,j.temp_path,j.state,c.relative_path,c.pinned,c.actual_size
                 FROM media_transfers_v1 m JOIN file_transfers j USING(principal,job_id)
                 LEFT JOIN file_cache_entries c ON c.principal=j.principal AND c.scope=j.file_scope
                    AND c.file_id=j.file_id AND c.relative_path=substr(j.job_id,10)||'.bin'
                 WHERE m.principal=? AND m.deployment=? AND j.kind='download'
                 ORDER BY c.last_access ASC,m.rowid ASC")?;
            let mut rows = stmt.query(params![principal, namespace])?;
            while let Some(row) = rows.next()? {
                let path = std::path::PathBuf::from(row.get::<_, String>(2)?);
                if path.parent() != Some(root) {
                    continue;
                }
                if row.get::<_, String>(3)? != "complete" {
                    retained.insert(path);
                    continue;
                }
                let Some(name) = row.get::<_, Option<String>>(4)? else {
                    continue;
                };
                if path != root.join(&name) || !owned(&name, namespace) {
                    continue;
                }
                let current = match fs::symlink_metadata(&path) {
                    Ok(m) if m.is_file() => Some(m.len()),
                    Ok(_) => None,
                    Err(e) if e.kind() == ErrorKind::NotFound => None,
                    Err(e) => return Err(inaccessible(e)),
                };
                let valid = current == Some(row.get::<_, u64>(6)?);
                if valid {
                    total = total.saturating_add(current.unwrap_or_default());
                    retained.insert(path.clone());
                }
                if !valid || !row.get::<_, bool>(5)? {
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
            if let Some(size) = size {
                if total <= max_bytes {
                    continue;
                }
                let Some(removed) = remove(&path)? else {
                    continue;
                };
                total -= size;
                freed = freed.saturating_add(removed);
            }
            tx.execute(
                "DELETE FROM file_cache_entries WHERE principal=? AND scope=? AND file_id=?",
                params![principal, scope, id],
            )?;
        }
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
                        freed = freed.saturating_add(remove(&path)?.unwrap_or_default());
                    }
                }
            }
            Err(e) if e.kind() == ErrorKind::NotFound => {}
            Err(e) => return Err(inaccessible(e)),
        }
        tx.commit()?;
        Ok(freed)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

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
        let facts = Measurement {
            deployment: scope.clone(),
            incarnation: 0,
            total: 7,
            digest: [1; 32],
            representation: None,
        };
        for n in 1..=3 {
            let active = n == 3;
            let file = if active {
                root.join(format!("transfer-{}-abc123.part", name(n)))
            } else {
                path(n)
            };
            write(&file);
            let job = FileTransferJob {
                job_id: format!("download:{}", name(n)),
                kind: "download".into(),
                file_scope: scope.clone(),
                file_id: n,
                upload_id: String::new(),
                state: if active { "active" } else { "complete" }.into(),
                session_json: "proof".into(),
                temp_path: file.to_str().unwrap().into(),
                resume_offset: 7,
                updated_at: n,
            };
            db.save_download(
                p,
                &job,
                &facts,
                (!active).then_some(file.file_name().unwrap().to_str().unwrap()),
            )
            .unwrap();
        }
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
        assert!(root
            .join(format!("transfer-{}-abc123.part", name(3)))
            .exists());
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
