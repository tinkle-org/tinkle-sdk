use crate::TinkleError;
use tinkle_sdk_storage::StorageError;
use tokio::sync::Semaphore;

static WORKERS: Semaphore = Semaphore::const_new(8);

pub(crate) async fn read_db<T: Send + 'static>(
    f: impl FnOnce() -> Result<T, StorageError> + Send + 'static,
) -> Result<T, TinkleError> {
    let permit = WORKERS.acquire().await.map_err(|_| closed())?;
    tokio::task::spawn_blocking(move || {
        let _permit = permit;
        f()
    })
    .await
    .map_err(|_| TinkleError::CursorStore("cache read worker failed".into()))?
    .map_err(|e| match e {
        StorageError::CacheScopeChanged => closed(),
        _ => TinkleError::CursorStore("cache read failed".into()),
    })
}

pub(crate) fn closed() -> TinkleError {
    TinkleError::Sync("read scope changed".into())
}
