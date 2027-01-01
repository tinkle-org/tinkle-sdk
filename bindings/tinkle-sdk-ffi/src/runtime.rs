//! Process-wide Tokio runtime for the FFI layer.
//!
//! `tinkle-sdk` spawns background tasks (`tokio::spawn` for the
//! notification pump) and relies on Tokio timers. Foreign callers drive
//! our async methods on their own executors, so we keep one shared
//! multi-thread runtime alive for the process. The host app calls
//! [`tinkle_sdk_ffi_init`] once at startup (and [`init`] is also invoked
//! lazily from [`crate::TinkleClient::new`], so construction never runs
//! without a runtime in place).

use crate::{FfiError, MessageMutationControl};
use std::sync::{Arc, OnceLock};

static RUNTIME: OnceLock<tokio::runtime::Runtime> = OnceLock::new();

fn build() -> tokio::runtime::Runtime {
    tokio::runtime::Builder::new_multi_thread()
        .enable_all()
        .thread_name("tinkle-sdk-ffi")
        .build()
        .expect("tinkle-sdk-ffi: failed to build process-wide Tokio runtime")
}

/// Ensure the process-wide runtime exists. Idempotent; cheap after the
/// first call.
pub fn init() {
    let _ = RUNTIME.get_or_init(build);
}

/// Poll nested RPCs on a Rust worker, not on the foreign executor's stack.
/// The set owns the task, so dropping a waiter never detaches a command.
pub(crate) async fn on_worker<T: Send + 'static>(
    work: impl std::future::Future<Output = Result<T, FfiError>> + Send + 'static,
) -> Result<T, FfiError> {
    let mut tasks = tokio::task::JoinSet::new();
    tasks.spawn(Box::pin(work));
    match tasks.join_next().await {
        Some(Ok(result)) => result,
        Some(Err(failure)) if failure.is_panic() => {
            Err(FfiError::Internal("native work interrupted".into()))
        }
        _ => Err(FfiError::Cancelled),
    }
}

pub(crate) async fn controlled<T: Send + 'static>(
    control: Option<Arc<MessageMutationControl>>,
    work: impl std::future::Future<Output = Result<T, tinkle_sdk::TinkleError>> + Send + 'static,
) -> Result<T, FfiError> {
    let token = crate::chats::token(control)?.unwrap_or_default();
    on_worker(async move {
        tokio::select! {
            biased;
            _ = token.cancelled() => Err(FfiError::Cancelled),
            result = work => Ok(result?),
        }
    })
    .await
}

#[cfg(test)]
#[tokio::test]
async fn dropping_a_foreign_waiter_aborts_its_worker() {
    let (started, ready) = tokio::sync::oneshot::channel();
    let (ownership, released) = tokio::sync::oneshot::channel::<()>();
    let mut waiter = Box::pin(on_worker::<()>(async move {
        let _ownership = ownership;
        started.send(()).unwrap();
        std::future::pending().await
    }));
    tokio::select! {
        result = &mut waiter => panic!("unexpected completion: {result:?}"),
        started = ready => started.unwrap(),
    }
    drop(waiter);
    assert!(
        tokio::time::timeout(std::time::Duration::from_secs(2), released)
            .await
            .unwrap()
            .is_err()
    );
}

/// Idempotent foreign-callable init. Hosts call this at process startup.
#[uniffi::export]
pub fn tinkle_sdk_ffi_init() {
    init();
}
