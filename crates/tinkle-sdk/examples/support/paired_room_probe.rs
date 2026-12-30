//! Host fixture checks only: these clients are not the paired application acceptance.
#![cfg(any(target_os = "linux", target_os = "macos", target_os = "windows"))]

use super::{
    cloud_probe::{enroll_as, sqlite_client, sqlite_client_with_rpc_limit},
    room_call::ROOM,
    serve_control,
    tests::control,
};
use serde_json::json;
use std::time::Duration;
use tinkle_sdk::{
    restricted::{Outcome, RestrictedHost, Room},
    Client, SyncEvent,
};
use tinkle_sdk_schema::proto::{group_call, GetGroupCallRequest, JoinGroupCallRequest};

async fn expect_call_change(client: &Client) -> anyhow::Result<()> {
    while let Some(event) = client.next_event().await {
        if matches!(event, SyncEvent::CallsChanged) {
            return Ok(());
        }
    }
    anyhow::bail!("call event stream closed")
}

#[tokio::test]
async fn paired_room_encrypted_end_and_lost_reply_notify_the_original_participant(
) -> anyhow::Result<()> {
    for lost in [false, true] {
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await?;
        let address = listener.local_addr()?;
        let server = tokio::spawn(serve_control(listener));
        let fixture = control(address, json!({"op":"create","mobile_acceptance":true,"paired_room":true,"room_call":"voice","lose_end_reply":lost})).await;
        let b_dir = tempfile::tempdir()?;
        let a_dir = tempfile::tempdir()?;
        let b = sqlite_client(&fixture, &b_dir.path().join("cache.sqlite"))?;
        // Let the SDK observe the withheld reply deadline without dropping the operation.
        let a = sqlite_client_with_rpc_limit(
            &fixture,
            &a_dir.path().join("cache.sqlite"),
            lost.then_some(Duration::from_secs(1)),
        )?;
        let result = tokio::time::timeout(Duration::from_secs(30), async {
            for op in ["reference_send", "reference_remove"] {
                anyhow::ensure!(control(address, json!({"op":op,"id":fixture["id"],"text":"Reference negative"})).await["error"].is_string());
            }
            enroll_as(&b, b_dir.path(), "+12025550147").await?;
            let ms = std::time::SystemTime::now().duration_since(std::time::UNIX_EPOCH)?.as_millis();
            let joined = b
                .calls()
                .join_group_call(JoinGroupCallRequest {
                    group_call_id: 802,
                    previous_participant_id: 0,
                    idempotency_key: format!("{:08x}-{:04x}-7fff-8fff-ffffffffffff", ms >> 16, ms & 65535),
                })
                .await?;
            anyhow::ensure!(joined.session.is_some());
            enroll_as(&a, a_dir.path(), "+12025550148").await?;
            // Startup review uses the enrollment lock. Wait for its committed projection
            // before the synchronous opt-in, which fails closed on a busy enrollment lock.
            loop {
                match a.account().local_session_summaries(71).await {
                    Ok(Some(summary)) if summary.fresh => break,
                    Ok(_) => {},
                    Err(tinkle_sdk::TinkleError::Sync(reason))
                        if matches!(reason.as_str(), "account preference scope changed" | "read scope changed") => {},
                    Err(error) => return Err(error.into()),
                }
                tokio::time::sleep(Duration::from_millis(20)).await;
            }
            let manager = RestrictedHost::opt_in(&a, 71)?;
            let review = manager.review_end_group_call(Room::Group(ROOM), 802).await?;
            let revision = review.revision();
            let outcome = review.confirm_end_group_call().await?;
            let expected = if lost { Outcome::Uncertain } else { Outcome::Confirmed };
            anyhow::ensure!(outcome == expected, "expected {expected:?}, got {outcome:?}");
            expect_call_change(&b).await?;
            if !lost {
                // Only the manager's successful reply carries the update back to A.
                expect_call_change(&a).await?;
            }
            for client in [&b, &a] {
                let current = client
                    .calls()
                    .get_group_call(GetGroupCallRequest { group_call_id: 802 })
                    .await?;
                anyhow::ensure!(current.group_call.is_some_and(|call| {
                    call.group_call_id == 802
                        && call.revision > revision
                        && call.participant_count == 0
                        && matches!(call.state, Some(group_call::State::EndedAt(_)))
                }));
            }
            let trace = control(address, json!({"op":"requests","id":fixture["id"]})).await;
            let attempts = trace["call_attempts"].as_array().ok_or_else(|| anyhow::anyhow!("missing call attempts"))?;
            anyhow::ensure!(attempts.iter().filter(|v| *v == "EndGroupCall").count() == 1);
            anyhow::ensure!(attempts.iter().filter(|v| *v == "JoinGroupCall").count() == 1);
            let events = trace["list"].as_array().ok_or_else(|| anyhow::anyhow!("missing paired events"))?;
            let identities: Vec<_> = events.iter().filter(|e| e["returning"] == true).collect();
            anyhow::ensure!(identities.len() == 2 && identities[0]["identity"] == 42 && identities[1]["identity"] == 71);
            anyhow::ensure!(events.iter().any(|e| *e == json!({"notify":"GroupCallChanged","from":identities[1]["socket"],"socket":identities[0]["socket"]})));
            anyhow::ensure!(events.iter().filter(|e| e["end_reply_dropped"] == true).count() == usize::from(lost));
            anyhow::Ok(())
        }).await;
        a.close().await;
        b.close().await;
        let closed = control(address, json!({"op":"close","id":fixture["id"]})).await;
        server.abort();
        let _ = server.await;
        anyhow::ensure!(closed["closed"] == true);
        result??;
    }
    Ok(())
}
