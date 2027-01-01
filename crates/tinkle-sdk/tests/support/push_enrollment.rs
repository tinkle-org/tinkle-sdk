//! Single-process protected-store fixture, not a platform or cross-process store.
use prost::Message;
use std::sync::{Arc, Mutex};
use tinkle_sdk::{Client, SecretBlob, SecureEnrollmentStore, SecureStoreError, SecureWrite};
use tinkle_sdk_schema::proto::{DeviceEnrollmentState, DeviceEnrollmentStatus, DeviceKeyScope};

pub(super) fn status(owner: i64) -> DeviceEnrollmentStatus {
    DeviceEnrollmentStatus {
        operation_id: "11111111-1111-4111-8111-111111111111".into(),
        session_id: "22222222-2222-4222-8222-222222222222".into(),
        handle: vec![8; 8].into(),
        enrollment_epoch: 1,
        scope: DeviceKeyScope::Account as i32,
        state: DeviceEnrollmentState::Active as i32,
        user_id: owner,
        account_auth_epoch: 1,
        expires_at: Some(prost_types::Timestamp {
            seconds: 4_102_444_800,
            nanos: 0,
        }),
    }
}

struct Store(Mutex<Option<SecretBlob>>);

#[async_trait::async_trait]
impl SecureEnrollmentStore for Store {
    async fn clear(&self) -> Result<(), SecureStoreError> {
        self.0.lock().unwrap().take();
        Ok(())
    }

    async fn commit(
        &self,
        _: SecureWrite,
        _: &str,
        _: &SecretBlob,
    ) -> Result<(), SecureStoreError> {
        Err(SecureStoreError)
    }

    async fn load_operation(&self, _: &str) -> Result<Option<SecretBlob>, SecureStoreError> {
        Err(SecureStoreError)
    }

    async fn load_active(&self) -> Result<Option<SecretBlob>, SecureStoreError> {
        Ok(self
            .0
            .lock()
            .unwrap()
            .as_ref()
            .map(|blob| SecretBlob::new(blob.expose_secret().to_vec())))
    }
}

/// Install through the public ACTIVE restore path, never by assigning the cache principal.
pub(super) async fn restore(client: &Client, trust: &tinkle_sdk::ServerTrust, owner: i64) {
    let status = status(owner);
    restore_status(client, trust, status).await;
}

pub(super) async fn restore_status(
    client: &Client,
    trust: &tinkle_sdk::ServerTrust,
    status: DeviceEnrollmentStatus,
) {
    let metadata = status.encode_to_vec();
    let mut record = b"TINKLE-ENROLL-1".to_vec();
    record.extend_from_slice(status.operation_id.as_bytes());
    record.extend_from_slice(&[7; 32]); // fixture capability
    record.extend_from_slice(&trust.server_public_key);
    record.extend_from_slice(&trust.server_key_id.to_be_bytes());
    record.extend_from_slice(&(trust.scope.len() as u16).to_be_bytes());
    record.extend_from_slice(trust.scope.as_bytes());
    record.extend_from_slice(&(metadata.len() as u32).to_be_bytes());
    record.extend_from_slice(&metadata);
    record.extend_from_slice(&[9; 32]); // fixture Returning key
    let actual = client
        .restore_active_enrollment(Arc::new(Store(Mutex::new(Some(SecretBlob::new(record))))))
        .await
        .unwrap();
    assert_eq!(actual, status);
}
