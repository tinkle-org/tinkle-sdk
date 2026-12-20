//! Local continuation tokens are meaningful only to the client that issued them.
use rand::RngCore;
use sha2::{Digest, Sha256};
use std::{
    any::Any,
    collections::VecDeque,
    sync::{Arc, Mutex},
    time::{Duration, Instant},
};
use tinkle_sdk_storage::{DialogCacheFence, StorageError};

/// Coverage of the underlying authorized records, independent of the current page size.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum LocalCoverage {
    Unknown,
    Partial,
    Complete,
}

type Admission = (u64, u64, u64);

#[derive(Default)]
pub(crate) struct LocalPages(Mutex<VecDeque<Entry>>);

struct Entry {
    token: String,
    expires: Instant,
    admission: Admission,
    proof: DialogCacheFence,
    binding: [u8; 32],
    position: Box<dyn Any + Send + Sync>,
}

pub(super) struct PageScope<'a> {
    pages: Arc<LocalPages>,
    admission: Admission,
    proof: &'a DialogCacheFence,
}

impl<'a> PageScope<'a> {
    pub(super) fn new(
        pages: Arc<LocalPages>,
        admission: Admission,
        proof: &'a DialogCacheFence,
    ) -> Self {
        Self {
            pages,
            admission,
            proof,
        }
    }

    pub(super) fn resolve<T: Clone + 'static>(
        &self,
        cursor: Option<&str>,
        binding: &[u8],
    ) -> Result<Option<T>, StorageError> {
        let Some(cursor) = cursor else {
            return Ok(None);
        };
        let pages = self
            .pages
            .0
            .lock()
            .map_err(|_| StorageError::CacheScopeChanged)?;
        let digest: [u8; 32] = Sha256::digest(binding).into();
        let entry = pages.iter().find(|e| e.token == cursor).filter(|e| {
            e.expires > Instant::now()
                && e.admission == self.admission
                && &e.proof == self.proof
                && e.binding == digest
        });
        entry
            .and_then(|e| e.position.downcast_ref::<T>())
            .cloned()
            .map(Some)
            .ok_or(StorageError::CacheScopeChanged)
    }

    pub(super) fn issue<T: Send + Sync + 'static>(
        &self,
        binding: &[u8],
        position: T,
    ) -> Result<String, StorageError> {
        let mut random = [0u8; 16];
        rand::rngs::OsRng
            .try_fill_bytes(&mut random)
            .map_err(|_| StorageError::CacheScopeChanged)?;
        let token = format!("local:{:032x}", u128::from_be_bytes(random));
        let mut pages = self
            .pages
            .0
            .lock()
            .map_err(|_| StorageError::CacheScopeChanged)?;
        let now = Instant::now();
        pages.retain(|e| e.expires > now);
        if pages.iter().any(|e| e.token == token) {
            return Err(StorageError::CacheScopeChanged);
        }
        if pages.len() >= 128 {
            pages.pop_front();
        }
        pages.push_back(Entry {
            token: token.clone(),
            expires: now + Duration::from_secs(300),
            admission: self.admission,
            proof: self.proof.clone(),
            binding: Sha256::digest(binding).into(),
            position: Box::new(position),
        });
        Ok(token)
    }
}

#[test]
fn local_continuations_expire_even_at_the_same_revision() {
    let db = tinkle_sdk_storage::Storage::open_in_memory().unwrap();
    let proof = db.capture_dialog_scope("user:42").unwrap();
    let scope = PageScope::new(Arc::default(), (1, 2, 3), &proof);
    let token = scope.issue(b"query", 7i64).unwrap();
    let read = || scope.resolve::<i64>(Some(&token), b"query");
    assert_eq!(read().unwrap(), Some(7));
    scope.pages.0.lock().unwrap()[0].expires = Instant::now();
    assert!(matches!(read(), Err(StorageError::CacheScopeChanged)));
}
