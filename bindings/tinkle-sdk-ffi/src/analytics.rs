use crate::{runtime::controlled, FfiError, MessageMutationControl, TinkleClient};
use std::sync::Arc;
pub use tinkle_sdk::chats::analytics::*;

#[uniffi::remote(Enum)]
enum ReportSubject {
    Group,
    Channel,
    GroupMessage,
    ChannelMessage,
    GroupPoll,
    ChannelPoll,
    Daily,
    Post,
}
#[uniffi::remote(Enum)]
enum ReportMetric {
    Subscribers,
    Messages,
    Members,
    Reactions,
    Publications,
    Likes,
    Voters,
}
#[uniffi::remote(Enum)]
enum ChartState {
    Pending,
    Ready,
    Withheld,
    NoCoverage,
}
#[uniffi::remote(Record)]
struct ReportQuery {
    subject: ReportSubject,
    subject_id: i64,
    room_id: Option<i64>,
    start_seconds: i64,
    end_seconds: i64,
}
#[uniffi::remote(Record)]
struct ReportTime {
    seconds: i64,
    nanos: i32,
}
#[uniffi::remote(Record)]
struct ReportInterval {
    start: ReportTime,
    end: ReportTime,
}
#[uniffi::remote(Record)]
struct ReportTiming {
    coverage: Option<ReportInterval>,
    generated_at: ReportTime,
    data_through: Option<ReportTime>,
}
#[uniffi::remote(Record)]
struct ReportValue {
    metric: ReportMetric,
    count: Option<u64>,
}
#[uniffi::remote(Record)]
struct ReportPoint {
    interval: ReportInterval,
    count: Option<u64>,
}
#[uniffi::remote(Record)]
struct ReportChart {
    metric: ReportMetric,
    state: ChartState,
    timing: Option<ReportTiming>,
    points: Vec<ReportPoint>,
    retry_at: Option<ReportTime>,
    expires_at: Option<ReportTime>,
}
#[uniffi::remote(Record)]
struct ReportAccess {
    metrics: Vec<ReportMetric>,
    daily: bool,
    supported: Option<ReportInterval>,
}
#[uniffi::remote(Record)]
struct LocalAnalytics {
    revision: i64,
    access: Option<ReportAccess>,
    summary: Option<ReportTiming>,
    values: Vec<ReportValue>,
    chart: Option<ReportChart>,
}

#[cfg(test)]
#[tokio::test]
async fn analytics_control_cancels_before_dispatch_and_during_wait() {
    let control = MessageMutationControl::new();
    control.cancel();
    let never_start = async { panic!("cancelled report ran") };
    assert!(matches!(
        controlled::<()>(Some(control), never_start).await,
        Err(FfiError::Cancelled)
    ));
    let control = MessageMutationControl::new();
    let cancel = control.clone();
    let work = async move {
        cancel.cancel();
        std::future::pending().await
    };
    assert!(matches!(
        controlled::<()>(Some(control.clone()), work).await,
        Err(FfiError::Cancelled)
    ));
    assert!(matches!(
        controlled(Some(control), async { Ok(()) }).await,
        Err(FfiError::Codec(_))
    ));
    assert!(controlled(None, async { Ok(()) }).await.is_ok());
}

#[uniffi::export(async_runtime = "tokio")]
impl TinkleClient {
    pub fn analytics_current(&self, owner: i64, revision: i64) -> bool {
        self.core_client().analytics_current(owner, revision)
    }
    pub async fn local_analytics(
        &self,
        owner: i64,
        query: ReportQuery,
        after: Option<i64>,
        control: Option<Arc<MessageMutationControl>>,
    ) -> Result<LocalAnalytics, FfiError> {
        let client = self.core_client().clone();
        controlled(control, async move {
            client.local_analytics(owner, query, after).await
        })
        .await
    }
    pub async fn request_analytics_access(
        &self,
        owner: i64,
        query: ReportQuery,
        control: Option<Arc<MessageMutationControl>>,
    ) -> Result<(), FfiError> {
        let client = self.core_client().clone();
        controlled(control, async move {
            client.request_analytics_access(owner, query).await
        })
        .await
    }
    pub async fn request_analytics_summary(
        &self,
        owner: i64,
        query: ReportQuery,
        control: Option<Arc<MessageMutationControl>>,
    ) -> Result<(), FfiError> {
        let client = self.core_client().clone();
        controlled(control, async move {
            client.request_analytics_summary(owner, query).await
        })
        .await
    }
    pub async fn request_analytics_series(
        &self,
        owner: i64,
        query: ReportQuery,
        metric: ReportMetric,
        control: Option<Arc<MessageMutationControl>>,
    ) -> Result<(), FfiError> {
        let client = self.core_client().clone();
        controlled(control, async move {
            client.request_analytics_series(owner, query, metric).await
        })
        .await
    }
    pub async fn resume_analytics_series(
        &self,
        owner: i64,
        query: ReportQuery,
        metric: ReportMetric,
        control: Option<Arc<MessageMutationControl>>,
    ) -> Result<(), FfiError> {
        let client = self.core_client().clone();
        controlled(control, async move {
            client.resume_analytics_series(owner, query, metric).await
        })
        .await
    }
}
