//! Test host only: atomic private-file snapshots, not a platform secure store.
use async_trait::async_trait;
use std::{
    collections::{BTreeMap, BTreeSet},
    fs::{self, File, OpenOptions},
    io::Write,
    os::unix::fs::OpenOptionsExt,
    sync::{
        atomic::{AtomicBool, Ordering},
        Arc, Mutex,
    },
};
use tinkle_sdk::{
    EnrollmentNamespaceSnapshot, SecretBlob, SecureEnrollmentStore, SecureStoreError, SecureWrite,
};
use tokio::sync::Notify;
use zeroize::{Zeroize, Zeroizing};

/// Reopened adapters share cancellation IDs and process-owned restore permits,
/// but must read the current incarnation, revision and records from disk.
#[derive(Default)]
struct RestoreLocks {
    held: BTreeMap<String, File>,
    cancelled: BTreeSet<String>,
}

pub(super) struct DiskStore {
    directory: Arc<tempfile::TempDir>,
    permits: Arc<Mutex<RestoreLocks>>,
    pub events: Mutex<Vec<SecureWrite>>,
    pub gate: AtomicBool,
    pub entered: Notify,
    pub release: Notify,
    pub fail_finish: AtomicBool,
}

struct Namespace {
    incarnation: String,
    revision: u64,
    cleanup_pending: bool,
    pending: BTreeSet<String>,
    rows: BTreeMap<String, Vec<u8>>,
}

impl Namespace {
    fn token(&self) -> String {
        format!("{}:{}", self.incarnation, self.revision)
    }

    fn erase(&mut self) {
        for value in self.rows.values_mut() {
            value.zeroize();
        }
        self.rows.clear();
        self.pending.clear();
    }
}

impl Drop for Namespace {
    fn drop(&mut self) {
        self.erase();
    }
}

impl DiskStore {
    pub fn new() -> Arc<Self> {
        Self::open(Arc::new(tempfile::tempdir().unwrap()), Default::default())
    }

    pub fn reopen(&self) -> Arc<Self> {
        Self::open(self.directory.clone(), self.permits.clone())
    }

    fn open(directory: Arc<tempfile::TempDir>, permits: Arc<Mutex<RestoreLocks>>) -> Arc<Self> {
        Arc::new(Self {
            directory,
            permits,
            events: Mutex::default(),
            gate: AtomicBool::new(false),
            entered: Notify::new(),
            release: Notify::new(),
            fail_finish: AtomicBool::new(false),
        })
    }

    /// All reads and mutations contend with install exclusion; no expiring lease.
    fn lock(&self) -> Result<File, SecureStoreError> {
        let file = OpenOptions::new()
            .read(true)
            .write(true)
            .create(true)
            .truncate(false)
            .mode(0o600)
            .open(self.directory.path().join("install"))
            .map_err(|_| SecureStoreError)?;
        file.try_lock().map_err(|_| SecureStoreError)?;
        Ok(file)
    }

    fn read(&self, lock: &File) -> Result<Namespace, SecureStoreError> {
        match fs::read(self.directory.path().join("namespace")) {
            Ok(raw) => {
                let (incarnation, revision, cleanup_pending, pending, rows) =
                    serde_json::from_slice(&Zeroizing::new(raw)).map_err(|_| SecureStoreError)?;
                Ok(Namespace {
                    incarnation,
                    revision,
                    cleanup_pending,
                    pending,
                    rows,
                })
            }
            Err(e) if e.kind() == std::io::ErrorKind::NotFound => {
                let state = Namespace {
                    incarnation: format!("fixture-{:032x}", rand::random::<u128>()),
                    revision: 0,
                    cleanup_pending: false,
                    pending: BTreeSet::new(),
                    rows: BTreeMap::new(),
                };
                self.write(lock, &state)?;
                Ok(state)
            }
            Err(_) => Err(SecureStoreError),
        }
    }

    /// Acknowledge the complete snapshot only after file and directory fsync.
    fn write(&self, _lock: &File, state: &Namespace) -> Result<(), SecureStoreError> {
        let raw = Zeroizing::new(
            serde_json::to_vec(&(
                &state.incarnation,
                state.revision,
                state.cleanup_pending,
                &state.pending,
                &state.rows,
            ))
            .map_err(|_| SecureStoreError)?,
        );
        let dir = self.directory.path();
        let tmp = dir.join("pending");
        let mut file = OpenOptions::new()
            .create(true)
            .truncate(true)
            .write(true)
            .mode(0o600)
            .open(&tmp)
            .map_err(|_| SecureStoreError)?;
        file.write_all(&raw)
            .and_then(|_| file.sync_all())
            .and_then(|_| fs::rename(tmp, dir.join("namespace")))
            .and_then(|_| File::open(dir)?.sync_all())
            .map_err(|_| SecureStoreError)
    }

    fn load(&self, id: &str) -> Result<Option<SecretBlob>, SecureStoreError> {
        let lock = self.lock()?;
        let mut state = self.read(&lock)?;
        if state.cleanup_pending {
            return Err(SecureStoreError);
        }
        Ok(state.rows.remove(id).map(SecretBlob::new))
    }

    pub async fn snapshot(&self) -> EnrollmentNamespaceSnapshot {
        self.namespace_snapshot().await.unwrap().unwrap()
    }

    pub async fn assert_cleared(&self) {
        let reopened = self.reopen();
        let state = reopened.snapshot().await;
        assert!(state.cleanup_pending && state.active.is_none() && !state.has_pending);
        assert!(reopened.load_active().await.is_err());
        let lock = reopened.lock().unwrap();
        assert!(reopened.read(&lock).unwrap().rows.is_empty());
    }

    /// Simulate deliberate host recovery, never a reset on failed cleanup.
    fn reset(&self) -> Result<(), SecureStoreError> {
        let lock = self.lock()?;
        let mut state = self.read(&lock)?;
        assert!(state.cleanup_pending && state.rows.is_empty());
        state.incarnation.push_str("-reset");
        state.revision = 0;
        state.cleanup_pending = false;
        self.write(&lock, &state)
    }
}

#[async_trait]
impl SecureEnrollmentStore for DiskStore {
    async fn begin_restore(
        &self,
        incarnation: &str,
        expected: &str,
        active: &SecretBlob,
        id: &str,
    ) -> Result<bool, SecureStoreError> {
        let lock = self.lock()?;
        let state = self.read(&lock)?;
        let mut permits = self.permits.lock().unwrap();
        if state.cleanup_pending
            || state.incarnation != incarnation
            || state.token() != expected
            || state.rows.get("active").map(Vec::as_slice) != Some(active.expose_secret())
            || permits.cancelled.contains(id)
        {
            return Ok(false);
        }
        permits.held.insert(id.into(), lock);
        Ok(true)
    }

    async fn end_restore(&self, id: &str) -> Result<(), SecureStoreError> {
        let mut permits = self.permits.lock().unwrap();
        permits.cancelled.insert(id.into());
        permits.held.remove(id);
        Ok(())
    }

    async fn namespace_snapshot(
        &self,
    ) -> Result<Option<EnrollmentNamespaceSnapshot>, SecureStoreError> {
        let lock = self.lock()?;
        let mut state = self.read(&lock)?;
        Ok(Some(EnrollmentNamespaceSnapshot {
            incarnation: state.incarnation.clone(),
            revision: state.token(),
            cleanup_pending: state.cleanup_pending,
            active: state.rows.remove("active").map(SecretBlob::new),
            has_pending: !state.pending.is_empty(),
        }))
    }

    async fn begin_clear(&self, expected: &str) -> Result<bool, SecureStoreError> {
        let lock = self.lock()?;
        let mut state = self.read(&lock)?;
        if expected != state.token() {
            return Ok(false);
        }
        state.cleanup_pending = true;
        self.write(&lock, &state)?;
        Ok(true)
    }

    async fn finish_clear(&self, expected: &str) -> Result<bool, SecureStoreError> {
        if self.fail_finish.load(Ordering::SeqCst) {
            return Err(SecureStoreError);
        }
        let lock = self.lock()?;
        let mut state = self.read(&lock)?;
        if expected != state.token() || !state.cleanup_pending {
            return Ok(false);
        }
        state.erase();
        self.write(&lock, &state)?;
        Ok(true)
    }

    async fn clear(&self) -> Result<(), SecureStoreError> {
        panic!("conditional host must use begin_clear/finish_clear")
    }

    async fn commit(
        &self,
        _: SecureWrite,
        _: &str,
        _: &SecretBlob,
    ) -> Result<(), SecureStoreError> {
        panic!("conditional host must use commit_current")
    }

    async fn commit_current(
        &self,
        expected: &str,
        kind: SecureWrite,
        id: &str,
        blob: &SecretBlob,
    ) -> Result<Option<String>, SecureStoreError> {
        if kind == SecureWrite::Candidate && self.gate.load(Ordering::SeqCst) {
            self.entered.notify_one();
            self.release.notified().await;
        }
        let lock = self.lock()?;
        let mut state = self.read(&lock)?;
        if state.cleanup_pending || expected != state.token() {
            return Ok(None);
        }
        if (kind == SecureWrite::Operation) == state.rows.contains_key(id) {
            return Err(SecureStoreError);
        }
        let mut replace = |key: &str| {
            if let Some(mut old) = state.rows.insert(key.into(), blob.expose_secret().to_vec()) {
                old.zeroize();
            }
        };
        replace(id);
        if kind == SecureWrite::Active {
            replace("active");
            state.pending.remove(id);
        } else {
            state.pending.insert(id.into());
        }
        state.revision += 1;
        self.write(&lock, &state)?;
        self.events.lock().unwrap().push(kind);
        Ok(Some(state.token()))
    }

    async fn load_operation(&self, id: &str) -> Result<Option<SecretBlob>, SecureStoreError> {
        self.load(id)
    }

    async fn load_active(&self) -> Result<Option<SecretBlob>, SecureStoreError> {
        self.load("active")
    }
}

/// A read-only pre-clear record without conditional observation. A fresh
/// Returning must reach the fixture's key lookup, not fail on a local marker.
pub(super) struct Retained(pub SecretBlob);

#[async_trait]
impl SecureEnrollmentStore for Retained {
    async fn clear(&self) -> Result<(), SecureStoreError> {
        panic!("read-only snapshot")
    }

    async fn commit(
        &self,
        _: SecureWrite,
        _: &str,
        _: &SecretBlob,
    ) -> Result<(), SecureStoreError> {
        panic!("read-only snapshot")
    }

    async fn load_operation(&self, _: &str) -> Result<Option<SecretBlob>, SecureStoreError> {
        Err(SecureStoreError)
    }

    async fn load_active(&self) -> Result<Option<SecretBlob>, SecureStoreError> {
        Ok(Some(SecretBlob::new(self.0.expose_secret().to_vec())))
    }
}

async fn commit(store: &DiskStore, kind: SecureWrite, blob: &SecretBlob) -> String {
    store
        .commit_current(&store.snapshot().await.revision, kind, "operation", blob)
        .await
        .unwrap()
        .unwrap()
}

#[tokio::test]
async fn clear_fences_queued_writes_and_reset_fences_the_previous_incarnation() {
    let one = DiskStore::new();
    let other = DiskStore::new();
    let blob = SecretBlob::new(vec![11, 22, 33]);
    let revision = commit(&one, SecureWrite::Operation, &blob).await;
    commit(&other, SecureWrite::Operation, &blob).await;
    one.gate.store(true, Ordering::SeqCst);
    let queued = one.commit_current(&revision, SecureWrite::Candidate, "operation", &blob);
    let clear = async {
        one.entered.notified().await;
        for _ in 0..2 {
            assert!(one.begin_clear(&revision).await.unwrap());
            assert!(one.finish_clear(&revision).await.unwrap());
        }
        one.release.notify_one();
    };
    let (result, ()) = super::bounded(async { tokio::join!(queued, clear) }).await;
    assert!(result.unwrap().is_none());
    one.assert_cleared().await;
    assert!(one.load_operation("operation").await.is_err());
    let retained = other.load_operation("operation").await.unwrap().unwrap();
    assert!(retained.expose_secret() == blob.expose_secret());
    one.reset().unwrap();
    let successor = commit(&one, SecureWrite::Operation, &blob).await;
    assert_ne!(successor, revision);
    assert!(!one.begin_clear(&revision).await.unwrap());
    assert!(!one.finish_clear(&revision).await.unwrap());
    assert!(one
        .commit_current(&revision, SecureWrite::Operation, "stale", &blob)
        .await
        .unwrap()
        .is_none());
    assert!(one.load_operation("operation").await.unwrap().is_some());
}

#[tokio::test]
async fn restore_pins_the_exact_active_record_across_reopened_adapters() {
    let store = DiskStore::new();
    let blob = SecretBlob::new(vec![11, 22, 33]);
    commit(&store, SecureWrite::Operation, &blob).await;
    let rev = commit(&store, SecureWrite::Active, &blob).await;
    let incarnation = store.snapshot().await.incarnation;
    for (name, token, record) in [
        ("wrong", rev.as_str(), &blob),
        (incarnation.as_str(), "wrong", &blob),
        (
            incarnation.as_str(),
            rev.as_str(),
            &SecretBlob::new(vec![99]),
        ),
    ] {
        assert!(!store
            .begin_restore(name, token, record, "mismatch")
            .await
            .unwrap());
    }
    assert!(store
        .begin_restore(&incarnation, &rev, &blob, "install")
        .await
        .unwrap());
    let peer = store.reopen();
    assert!(peer
        .commit_current(&rev, SecureWrite::Operation, "blocked", &blob)
        .await
        .is_err());
    assert!(peer.begin_clear(&rev).await.is_err());
    assert!(peer.finish_clear(&rev).await.is_err());
    assert!(peer.reset().is_err());
    peer.end_restore("unrelated").await.unwrap();
    assert!(peer.begin_clear(&rev).await.is_err());
    peer.end_restore("install").await.unwrap();
    peer.end_restore("install").await.unwrap();
    let next = peer
        .commit_current(&rev, SecureWrite::Operation, "released", &blob)
        .await
        .unwrap()
        .unwrap();
    peer.end_restore("cancelled").await.unwrap();
    assert!(!store
        .begin_restore(&incarnation, &next, &blob, "cancelled")
        .await
        .unwrap());
    assert!(store
        .begin_restore(&incarnation, &next, &blob, "next")
        .await
        .unwrap());
    store.end_restore("next").await.unwrap();
}
