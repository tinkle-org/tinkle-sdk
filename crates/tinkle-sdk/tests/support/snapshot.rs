use super::WAIT;
use tinkle_sdk::TinkleError;
use tokio::time::timeout;

// Retry only a raced local snapshot, never a failed store, mutation or semantic value.
pub(super) async fn stable_snapshot<T, F, Fut>(mut read: F) -> Result<T, TinkleError>
where
    F: FnMut() -> Fut,
    Fut: std::future::Future<Output = Result<T, TinkleError>>,
{
    timeout(WAIT, async {
        loop {
            match read().await {
                Err(TinkleError::Sync(reason))
                    if matches!(
                        reason.as_str(),
                        "directory scope changed"
                            | "account preference scope changed"
                            | "read scope changed"
                    ) =>
                {
                    tokio::task::yield_now().await;
                }
                other => return other,
            }
        }
    })
    .await
    .expect("final snapshot never stabilized")
}
