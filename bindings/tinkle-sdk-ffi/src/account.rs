//! Current-account reads and device-session management for native hosts.

use crate::{FfiError, TinkleClient};
use std::sync::Arc;

/// Personal data for the current account. Keep this snapshot out of logs and host caches.
#[derive(uniffi::Record)]
pub struct SelfProfile {
    /// Exact positive account ID as a decimal string.
    pub user_id: String,
    /// Required international phone number.
    pub phone: String,
    /// Empty when the account has no name.
    pub display_name: String,
    /// Always absent. Profile photos require a separate authorized read.
    pub avatar_url: Option<String>,
}

impl From<tinkle_sdk::SelfProfile> for SelfProfile {
    fn from(profile: tinkle_sdk::SelfProfile) -> Self {
        Self {
            user_id: profile.user_id.to_string(),
            phone: profile.phone,
            display_name: profile.display_name,
            avatar_url: None,
        }
    }
}

#[derive(uniffi::Object)]
pub struct SelfProfileSubscription {
    inner: tinkle_sdk::SelfProfileSubscription,
}

#[uniffi::export(async_runtime = "tokio")]
impl SelfProfileSubscription {
    /// Current revision, then committed changes. Discard prior data on termination.
    pub async fn next(&self) -> Result<Option<i64>, FfiError> {
        Ok(self.inner.next().await?)
    }

    /// Stop this observer without interrupting account sync.
    pub fn stop(&self) {
        self.inner.stop();
    }
}

/// Copied gallery view. Internal file IDs and file-access references stay in Rust.
#[derive(Debug, Clone, PartialEq, Eq, uniffi::Record)]
pub struct OwnerPhotoGalleryView {
    pub revision: u64,
    pub selected: i64,
    pub ids: Vec<i64>,
}

/// First cause of irreversible local sign-out; cleanup retries never replace it.
#[derive(Debug, Clone, Copy, PartialEq, Eq, uniffi::Enum)]
pub enum AccountSignOutReason {
    /// The host requested local sign-out.
    SelfLogout,
    /// Exact current authority evidence retired this enrollment.
    SessionRetired,
    AccountDeleted,
}

impl From<tinkle_sdk::SessionSignOutReason> for AccountSignOutReason {
    fn from(value: tinkle_sdk::SessionSignOutReason) -> Self {
        match value {
            tinkle_sdk::SessionSignOutReason::SelfLogout => Self::SelfLogout,
            tinkle_sdk::SessionSignOutReason::SessionRetired => Self::SessionRetired,
            tinkle_sdk::SessionSignOutReason::AccountDeleted => Self::AccountDeleted,
        }
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, uniffi::Enum)]
pub enum AccountDeletion {
    Deleted,
    NotDeleted,
    Unconfirmed,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, uniffi::Enum)]
pub enum SensitiveContentPreference {
    Disabled,
    Enabled,
}

impl From<tinkle_sdk::SensitiveContentPreference> for SensitiveContentPreference {
    fn from(value: tinkle_sdk::SensitiveContentPreference) -> Self {
        match value {
            tinkle_sdk::SensitiveContentPreference::Disabled => Self::Disabled,
            tinkle_sdk::SensitiveContentPreference::Enabled => Self::Enabled,
        }
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, uniffi::Enum)]
pub enum SensitiveContentOutcome {
    AlreadySet,
    Confirmed,
    /// A fresh observation, when available, is not proof the change committed.
    Unconfirmed {
        observed: Option<SensitiveContentPreference>,
    },
}

impl From<tinkle_sdk::SensitiveContentOutcome> for SensitiveContentOutcome {
    fn from(value: tinkle_sdk::SensitiveContentOutcome) -> Self {
        match value {
            tinkle_sdk::SensitiveContentOutcome::AlreadySet => Self::AlreadySet,
            tinkle_sdk::SensitiveContentOutcome::Confirmed => Self::Confirmed,
            tinkle_sdk::SensitiveContentOutcome::Unconfirmed { observed } => Self::Unconfirmed {
                observed: observed.map(Into::into),
            },
        }
    }
}

#[uniffi::export(async_runtime = "tokio")]
impl TinkleClient {
    /// Read only if the displayed owner matches the authenticated account.
    pub async fn load_sensitive_content(
        &self,
        owner: i64,
    ) -> Result<SensitiveContentPreference, FfiError> {
        Ok(self
            .core_client()
            .account()
            .load_sensitive_content(owner)
            .await?
            .into())
    }

    /// Never replay an unconfirmed or cancelled change. Reload before a new decision.
    pub async fn set_sensitive_content(
        &self,
        owner: i64,
        desired: SensitiveContentPreference,
    ) -> Result<SensitiveContentOutcome, FfiError> {
        let desired = match desired {
            SensitiveContentPreference::Disabled => {
                tinkle_sdk::SensitiveContentPreference::Disabled
            }
            SensitiveContentPreference::Enabled => tinkle_sdk::SensitiveContentPreference::Enabled,
        };
        Ok(self
            .core_client()
            .account()
            .set_sensitive_content(owner, desired)
            .await?
            .into())
    }

    /// Read committed owner data without connecting. An absent profile means unknown.
    pub async fn local_self_profile(&self) -> Result<Option<SelfProfile>, FfiError> {
        Ok(self
            .core_client()
            .account()
            .local_self_profile()
            .await?
            .map(Into::into))
    }

    /// Observe local revisions without starting synchronization.
    pub async fn subscribe_self_profile(&self) -> Result<Arc<SelfProfileSubscription>, FfiError> {
        Ok(Arc::new(SelfProfileSubscription {
            inner: self
                .core_client()
                .account()
                .subscribe_self_profile()
                .await?,
        }))
    }

    /// Compatibility network request. Never use as a fallback on a local miss.
    pub async fn get_self_profile(&self) -> Result<SelfProfile, FfiError> {
        let profile = self.core_client().account().get_self_profile().await?;
        Ok(profile.into())
    }

    /// Read the owner gallery for the displayed account without returning download metadata.
    pub async fn owner_photo_gallery(&self, owner: i64) -> Result<OwnerPhotoGalleryView, FfiError> {
        let gallery = self
            .core_client()
            .account()
            .get_owner_photo_gallery_for(owner)
            .await?;
        Ok(OwnerPhotoGalleryView {
            revision: gallery.gallery_revision,
            selected: gallery.selected_photo_id,
            ids: gallery
                .photos
                .into_iter()
                .map(|photo| photo.photo_id)
                .collect(),
        })
    }

    /// Deletes only the authenticated account. Never retry an unconfirmed mutation.
    pub async fn account_delete_account(&self) -> Result<AccountDeletion, FfiError> {
        Ok(match self.core_client().account().delete_account().await? {
            tinkle_sdk::DeleteAccountOutcome::Deleted => AccountDeletion::Deleted,
            tinkle_sdk::DeleteAccountOutcome::NotDeleted => AccountDeletion::NotDeleted,
            tinkle_sdk::DeleteAccountOutcome::Unconfirmed => AccountDeletion::Unconfirmed,
        })
    }
}

/// Retained, secret-free account state; independent of conversation synchronization.
#[derive(Debug, Clone, PartialEq, Eq, uniffi::Record)]
pub struct AccountState {
    /// Monotonic local revision, not a server checkpoint.
    pub revision: u64,
    /// The authoritative lifecycle view also returned by session_status.
    pub status: AccountStatus,
    /// Immutable sign-out cause when known.
    pub reason: Option<AccountSignOutReason>,
    /// None means unavailable/unfetched, Some(empty) is a fetched empty list.
    /// Hosts prompt only for unconfirmed && !current; confirmation eligibility
    /// requires a confirmed current session and is enforced by the server.
    pub sessions: Option<Vec<AccountSession>>,
}

impl From<tinkle_sdk::SessionState> for AccountState {
    /// Project owned records only; no prost or credential-bearing objects cross UniFFI.
    fn from(state: tinkle_sdk::SessionState) -> Self {
        Self {
            revision: state.revision,
            status: state.status.into(),
            reason: state.reason.map(Into::into),
            sessions: state
                .sessions
                .map(|sessions| sessions.into_iter().map(Into::into).collect()),
        }
    }
}

/// Authorization projection without device review, enrollment or transport details.
#[derive(Debug, Clone, PartialEq, Eq, uniffi::Record)]
pub struct AccountAuthorizationState {
    /// Unknown is not a sign-out.
    pub authorization: AccountAuthorization,
    /// First terminal cause, if known.
    pub reason: Option<AccountSignOutReason>,
    /// Local cleanup may continue after authorization is fenced.
    pub cleanup: AccountCleanup,
}

/// Native-owned observer; the binding host must scope delivery to its client and runtime.
#[derive(uniffi::Object)]
pub struct AccountAuthorizationSubscription {
    inner: tinkle_sdk::SessionAuthorizationSubscription,
}

#[uniffi::export(async_runtime = "tokio")]
impl AccountAuthorizationSubscription {
    /// Await the current snapshot or a change, coalescing unread states. End is not sign-out.
    pub async fn next(&self) -> Option<AccountAuthorizationState> {
        self.inner
            .next()
            .await
            .map(|state| AccountAuthorizationState {
                authorization: state.authorization.into(),
                reason: state.reason.map(Into::into),
                cleanup: state.cleanup.into(),
            })
    }

    /// End this observer without stopping the client or its retirement reader.
    pub fn stop(&self) {
        self.inner.stop();
    }
}

/// Opaque one-consumer subscription. It does not retain TinkleClient or a foreign callback.
#[derive(uniffi::Object)]
pub struct AccountStateSubscription {
    inner: tinkle_sdk::SessionStateSubscription,
}

#[uniffi::export(async_runtime = "tokio")]
impl AccountStateSubscription {
    /// Await the initial/latest snapshot. Stop or Client release returns None.
    pub async fn next(&self) -> Option<AccountState> {
        self.inner.next().await.map(Into::into)
    }
    /// Unblock pending next calls and release the consumer slot synchronously.
    pub fn stop(&self) {
        self.inner.stop();
    }
}

/// Foreground transport availability, independent of account retirement.
#[derive(Debug, Clone, Copy, PartialEq, Eq, uniffi::Enum)]
pub enum AccountNetwork {
    /// A live encrypted connection is available.
    Available,
    /// No live encrypted connection is available.
    Unavailable,
}

/// Authorization knowledge; Unknown must never be interpreted as retired.
#[derive(Debug, Clone, Copy, PartialEq, Eq, uniffi::Enum)]
pub enum AccountAuthorization {
    /// Current server authorization cannot be established.
    Unknown,
    /// This Returning channel authenticated successfully.
    Active,
    /// This coordinator is irreversibly signed out.
    SignedOut,
}

impl From<tinkle_sdk::SessionAuthorization> for AccountAuthorization {
    fn from(value: tinkle_sdk::SessionAuthorization) -> Self {
        match value {
            tinkle_sdk::SessionAuthorization::Unknown => Self::Unknown,
            tinkle_sdk::SessionAuthorization::Active => Self::Active,
            tinkle_sdk::SessionAuthorization::SignedOut => Self::SignedOut,
        }
    }
}

/// Retained local cleanup progress, distinct from remote revocation confirmation.
#[derive(Debug, Clone, Copy, PartialEq, Eq, uniffi::Enum)]
pub enum AccountCleanup {
    /// Local cleanup has not started.
    NotStarted,
    /// Cleanup runs independently of host waiters.
    Pending,
    /// Required local storage and cache work acknowledged completion.
    Complete,
    /// Cleanup needs a retry; the coordinator remains signed out.
    Failed,
}

impl From<tinkle_sdk::SessionCleanup> for AccountCleanup {
    fn from(value: tinkle_sdk::SessionCleanup) -> Self {
        match value {
            tinkle_sdk::SessionCleanup::NotStarted => Self::NotStarted,
            tinkle_sdk::SessionCleanup::Pending => Self::Pending,
            tinkle_sdk::SessionCleanup::Complete => Self::Complete,
            tinkle_sdk::SessionCleanup::Failed => Self::Failed,
        }
    }
}

/// Last independent enrollment observation; only Retired supplies negative evidence.
#[derive(Debug, Clone, Copy, PartialEq, Eq, uniffi::Enum)]
pub enum AccountEnrollmentObservation {
    /// No observation has completed.
    NotObserved,
    /// No usable permanent-retirement evidence was returned.
    Unknown,
    /// Exact current retirement was accepted; inspect cleanup separately.
    Retired,
    /// A newer installation or protected namespace invalidated the observation.
    Superseded,
    /// The bounded request did not obtain a usable response.
    Unavailable,
    /// Endpoint proof is rejected or unverified pending explicit recovery.
    Parked,
    /// Conditional host persistence is unsupported.
    Unsupported,
}

/// Account lifecycle query, separate from conversation synchronization.
#[derive(Debug, Clone, PartialEq, Eq, uniffi::Record)]
pub struct AccountStatus {
    /// Current encrypted transport availability.
    pub network: AccountNetwork,
    /// Current authorization knowledge.
    pub authorization: AccountAuthorization,
    /// Retained local cleanup status.
    pub cleanup: AccountCleanup,
    /// Restart-safe completion additionally requires cleanup == Complete.
    pub restart_safe_store: bool,
    /// Negative-only observation, never confirmation of a Logout invocation.
    pub enrollment_observation: AccountEnrollmentObservation,
}

impl From<tinkle_sdk::SessionStatus> for AccountStatus {
    /// Preserve all lifecycle distinctions without inferring retirement from errors.
    fn from(status: tinkle_sdk::SessionStatus) -> Self {
        Self {
            network: match status.network {
                tinkle_sdk::SessionNetwork::Available => AccountNetwork::Available,
                tinkle_sdk::SessionNetwork::Unavailable => AccountNetwork::Unavailable,
            },
            authorization: status.authorization.into(),
            cleanup: status.cleanup.into(),
            restart_safe_store: status.restart_safe_store,
            enrollment_observation: match status.enrollment_observation {
                tinkle_sdk::EnrollmentObservation::NotObserved => {
                    AccountEnrollmentObservation::NotObserved
                }
                tinkle_sdk::EnrollmentObservation::Unknown => AccountEnrollmentObservation::Unknown,
                tinkle_sdk::EnrollmentObservation::Retired => AccountEnrollmentObservation::Retired,
                tinkle_sdk::EnrollmentObservation::Superseded => {
                    AccountEnrollmentObservation::Superseded
                }
                tinkle_sdk::EnrollmentObservation::Unavailable => {
                    AccountEnrollmentObservation::Unavailable
                }
                tinkle_sdk::EnrollmentObservation::Parked => AccountEnrollmentObservation::Parked,
                tinkle_sdk::EnrollmentObservation::Unsupported => {
                    AccountEnrollmentObservation::Unsupported
                }
            },
        }
    }
}

/// One active device; identifiers and descriptive labels are not credentials.
#[derive(Debug, Clone, PartialEq, Eq, uniffi::Record)]
pub struct AccountSession {
    /// Neutral session UUID used for display and revocation.
    pub id: String,
    /// Client-reported device model.
    pub device_model: String,
    /// Client-reported platform.
    pub platform: String,
    /// Client-reported operating system version.
    pub system_version: String,
    /// Client-reported application version.
    pub app_version: String,
    /// Application build identifier, preserving leading zeroes.
    pub app_build: String,
    /// Creation time in Unix seconds.
    pub created_date: i64,
    /// Last activity time in Unix seconds.
    pub active_date: i64,
    /// Server-reported address; hosts must treat this as personal data.
    pub ip: String,
    /// Country code, empty when unknown.
    pub country: String,
    /// Region, empty when unknown.
    pub region: String,
    /// Whether this session issued the listing request.
    pub current: bool,
    /// True until another confirmed session recognizes this login; never prompt for current.
    pub unconfirmed: bool,
}

impl From<tinkle_sdk_schema::proto::Session> for AccountSession {
    /// Transfer the complete secret-free projection without parsing labels or dates.
    fn from(session: tinkle_sdk_schema::proto::Session) -> Self {
        Self {
            id: session.id,
            device_model: session.device_model,
            platform: session.platform,
            system_version: session.system_version,
            app_version: session.app_version,
            app_build: session.app_build,
            created_date: session.created_date,
            active_date: session.active_date,
            ip: session.ip,
            country: session.country,
            region: session.region,
            current: session.current,
            unconfirmed: session.unconfirmed,
        }
    }
}

#[uniffi::export(async_runtime = "tokio")]
impl TinkleClient {
    /// Observe authorization on this client without opening another connection or reading the device list.
    pub fn subscribe_authorization(&self) -> Arc<AccountAuthorizationSubscription> {
        Arc::new(AccountAuthorizationSubscription {
            inner: self.core_client().subscribe_authorization(),
        })
    }

    /// Atomically register the Client's sole app consumer with the latest retained state.
    pub async fn subscribe_session_state(&self) -> Result<Arc<AccountStateSubscription>, FfiError> {
        Ok(Arc::new(AccountStateSubscription {
            inner: self
                .core_client()
                .subscribe_session_state()
                .await
                .map_err(FfiError::from)?,
        }))
    }

    /// Confirm one other login, once. Unknown mutation outcomes must not be automatically replayed.
    pub async fn confirm_session(&self, session_id: String) -> Result<AccountSession, FfiError> {
        self.core_client()
            .account()
            .confirm_session(&session_id)
            .await
            .map(Into::into)
            .map_err(confirmation_error)
    }
    /// Query transport, authorization, and retained cleanup without network I/O.
    pub async fn session_status(&self) -> AccountStatus {
        self.core_client().session_status().await.into()
    }

    /// List active devices on the current authenticated channel.
    pub async fn get_sessions(&self) -> Result<Vec<AccountSession>, FfiError> {
        self.core_client()
            .account()
            .get_sessions()
            .await
            .map(|sessions| sessions.into_iter().map(AccountSession::from).collect())
            .map_err(FfiError::from)
    }

    /// Revoke one neutral session UUID once; unknown outcomes are never replayed.
    pub async fn revoke_session(&self, session_id: String) -> Result<bool, FfiError> {
        self.core_client()
            .account()
            .revoke_session(&session_id)
            .await
            .map_err(revocation_error)
    }

    /// Revoke every other device while retaining this device's enrollment.
    /// An ambiguous result is Network with an unknown outcome, never Retryable;
    /// do not automatically repeat this mutation after response loss or timeout.
    pub async fn revoke_other_sessions(&self) -> Result<bool, FfiError> {
        self.core_client()
            .account()
            .revoke_other_sessions()
            .await
            .map_err(revocation_error)
    }
}

/// Keep ambiguous revocation outcomes nonretryable without changing other error mappings.
fn revocation_error(error: tinkle_sdk::TinkleError) -> FfiError {
    if error.is_unknown_outcome() {
        FfiError::Network("revocation outcome unknown; do not retry automatically".into())
    } else {
        FfiError::from(error)
    }
}

/// A lost confirmation reply is not a retryable read or proof that the mutation did not commit.
fn confirmation_error(error: tinkle_sdk::TinkleError) -> FfiError {
    if error.is_unknown_outcome() {
        FfiError::Network("confirmation outcome unknown; do not retry automatically".into())
    } else {
        FfiError::from(error)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    /// Offline native construction exercises the real proc-macro exports without credentials.
    fn offline_client() -> Arc<TinkleClient> {
        TinkleClient::new(
            crate::ClientConfigFfi {
                host: "127.0.0.1".into(),
                primary_port: 9,
                fallback_port: None,
                client_info: crate::ClientInfoFfi {
                    device_model: "fixture".into(),
                    platform: "test".into(),
                    os_version: "1".into(),
                    app_version: "1".into(),
                    app_build: "0001".into(),
                    options: crate::ClientOptionsFfi {
                        agent: String::new(),
                        device_id: String::new(),
                        install_id: String::new(),
                        accept_language: String::new(),
                        time_zone: String::new(),
                        user_agent: String::new(),
                    },
                },
            },
            crate::TrustSourceFfi::bootstrap(crate::ServerTrustFfi {
                server_public_key: vec![1; 32],
                server_key_id: 7,
                scope: "fixture".into(),
            })
            .unwrap(),
            crate::InMemoryFfiStore::new(),
        )
        .unwrap()
    }

    #[tokio::test]
    /// Cancelling a next waiter does not consume the single app consumer or discard terminal state.
    async fn exported_state_subscription_cancellation_stop_and_late_attach() {
        let client = offline_client();
        let stream = client.subscribe_session_state().await.unwrap();
        assert_eq!(
            stream.next().await.unwrap().status,
            client.session_status().await
        );
        assert!(client.subscribe_session_state().await.is_err());
        let waiting = stream.clone();
        let task = tokio::spawn(async move { waiting.next().await });
        tokio::task::yield_now().await;
        task.abort();
        let _ = task.await;
        client.logout().await.unwrap();
        let terminal = stream.next().await.unwrap();
        assert_eq!(terminal.reason, Some(AccountSignOutReason::SelfLogout));
        assert_eq!(
            terminal.status.authorization,
            AccountAuthorization::SignedOut
        );
        assert_eq!(terminal.status.cleanup, AccountCleanup::Complete);
        stream.stop();
        assert!(stream.next().await.is_none());
        let late = client.subscribe_session_state().await.unwrap();
        assert_eq!(late.next().await.unwrap(), terminal);
        client.shutdown().await;
        assert!(late.next().await.is_none());
    }

    #[tokio::test]
    async fn authorization_export_keeps_the_native_retirement_reader() {
        let client = offline_client();
        let native = client.subscribe_session_state().await.unwrap();
        let observer = client.subscribe_authorization();
        assert_eq!(
            observer.next().await.unwrap().authorization,
            AccountAuthorization::Unknown
        );
        observer.stop();
        assert!(observer.next().await.is_none());

        client.logout().await.unwrap();
        let late = client.subscribe_authorization();
        let expected = AccountAuthorizationState {
            authorization: AccountAuthorization::SignedOut,
            reason: Some(AccountSignOutReason::SelfLogout),
            cleanup: AccountCleanup::Complete,
        };
        assert_eq!(late.next().await, Some(expected));
        assert_eq!(
            native.next().await.unwrap().reason,
            Some(AccountSignOutReason::SelfLogout)
        );
        client.shutdown().await;
        assert!(late.next().await.is_none());
    }

    #[tokio::test]
    async fn sensitive_content_exports_require_authorization() {
        let client = offline_client();
        assert!(matches!(
            client.load_sensitive_content(42).await,
            Err(FfiError::NotConnected)
        ));
        assert!(matches!(
            client
                .set_sensitive_content(42, SensitiveContentPreference::Enabled)
                .await,
            Err(FfiError::NotConnected)
        ));
        client.logout().await.unwrap();
        assert!(matches!(
            client
                .set_sensitive_content(42, SensitiveContentPreference::Disabled)
                .await,
            Err(FfiError::Auth(_))
        ));
        client.shutdown().await;
    }

    #[test]
    fn sensitive_content_export_keeps_uncertainty_after_readback() {
        for (observed, expected) in [
            (None, None),
            (
                Some(tinkle_sdk::SensitiveContentPreference::Disabled),
                Some(SensitiveContentPreference::Disabled),
            ),
            (
                Some(tinkle_sdk::SensitiveContentPreference::Enabled),
                Some(SensitiveContentPreference::Enabled),
            ),
        ] {
            assert_eq!(
                SensitiveContentOutcome::from(tinkle_sdk::SensitiveContentOutcome::Unconfirmed {
                    observed
                }),
                SensitiveContentOutcome::Unconfirmed { observed: expected }
            );
        }
    }

    #[tokio::test]
    async fn self_profile_export_distinguishes_offline_and_signed_out() {
        let client = offline_client();
        assert!(client.local_self_profile().await.is_err());
        assert!(client.subscribe_self_profile().await.is_err());
        assert!(matches!(
            client.get_self_profile().await,
            Err(FfiError::NotConnected)
        ));
        client.logout().await.unwrap();
        assert!(matches!(
            client.local_self_profile().await,
            Err(FfiError::Auth(_))
        ));
        assert!(matches!(
            client.subscribe_self_profile().await,
            Err(FfiError::Auth(_))
        ));
        assert!(matches!(
            client.get_self_profile().await,
            Err(FfiError::Auth(_))
        ));
        client.shutdown().await;
    }

    #[test]
    fn self_profile_export_preserves_decimal_width_and_omits_avatar() {
        let profile = SelfProfile::from(tinkle_sdk::SelfProfile {
            user_id: i64::MAX,
            phone: "+12025550148".into(),
            display_name: "Fixture Owner".into(),
        });
        assert_eq!(profile.user_id, "9223372036854775807");
        assert_eq!(profile.phone, "+12025550148");
        assert_eq!(profile.display_name, "Fixture Owner");
        assert_eq!(profile.avatar_url, None);
    }

    #[tokio::test]
    async fn deletion_export_without_returning_cannot_sign_out_the_client() {
        let client = crate::client::disconnected_test_client();
        assert!(matches!(
            client.account_delete_account().await,
            Err(FfiError::NotConnected)
        ));
        assert!(!client.core_client().is_signed_out());
    }

    #[test]
    /// Missing and explicitly empty snapshots stay distinct and review flags are not inferred.
    fn exported_state_projection_preserves_review_flags_and_absence() {
        let session = AccountSession::from(tinkle_sdk_schema::proto::Session {
            unconfirmed: true,
            current: false,
            ..Default::default()
        });
        assert!(session.unconfirmed && !session.current);
        let current = AccountSession::from(tinkle_sdk_schema::proto::Session {
            unconfirmed: true,
            current: true,
            ..Default::default()
        });
        assert!(current.unconfirmed && current.current);
    }

    #[tokio::test]
    #[ignore = "run via scripts/with-native-fixture.py --port 0 cargo test --locked -p tinkle-sdk-ffi exported_targeted_revocation_returning_lost_response -- --ignored"]
    /// Lose a synthetic Returning mutation reply; reconnect must preserve peers without replay.
    /// This exercises SDK transport/exports, not account authority or retirement policy.
    async fn exported_targeted_revocation_returning_lost_response_is_unknown_and_never_replayed() {
        use std::sync::{
            atomic::{AtomicBool, Ordering},
            Arc,
        };
        use tokio::{
            io::{AsyncBufReadExt, AsyncReadExt, AsyncWriteExt, BufReader},
            net::{TcpListener, TcpStream},
        };

        let regression = async {
            let port: u16 = std::env::var("TINKLE_NATIVE_FIXTURE_CONTROL_PORT")
                .expect("run with the native fixture wrapper")
                .parse()
                .unwrap();
            let mut control =
                BufReader::new(TcpStream::connect(("127.0.0.1", port)).await.unwrap());
            control
                .get_mut()
                .write_all(
                    b"{\"op\":\"create\",\"session_review\":true,\"targeted_revocation\":true}\n",
                )
                .await
                .unwrap();
            let mut reply = String::new();
            control.read_line(&mut reply).await.unwrap();
            // This fixture control reply contains only numeric id/port/pin fields.
            // Application payloads and Syntra framing remain entirely SDK-owned.
            let field = |name: &str| {
                reply
                    .split_once(&format!("\"{name}\":"))
                    .expect("missing fixture field")
                    .1
            };
            let id: u64 = field("id")
                .split([',', '}'])
                .next()
                .unwrap()
                .parse()
                .unwrap();
            let gateway_port: u16 = field("port")
                .split([',', '}'])
                .next()
                .unwrap()
                .parse()
                .unwrap();
            let pin: Vec<u8> = field("pin")
                .strip_prefix('[')
                .unwrap()
                .split(']')
                .next()
                .unwrap()
                .split(',')
                .map(|byte| byte.parse().unwrap())
                .collect();
            assert_eq!(pin.len(), 32);
            let relay = TcpListener::bind("127.0.0.1:0").await.unwrap();
            let relay_port = relay.local_addr().unwrap().port();
            let discard = Arc::new(AtomicBool::new(false));
            let discarded = Arc::new(AtomicBool::new(false));
            let discard_next = discard.clone();
            let observed = discarded.clone();
            let relay_task = tokio::spawn(async move {
                // Forward opaque bytes only: Syntra owns both encrypted handshakes and RPC framing.
                for connection in 0..2 {
                    let (mut client, _) = relay.accept().await.unwrap();
                    let mut gateway = TcpStream::connect(("127.0.0.1", gateway_port))
                        .await
                        .unwrap();
                    if connection == 1 {
                        tokio::io::copy_bidirectional(&mut client, &mut gateway)
                            .await
                            .unwrap();
                        continue;
                    }
                    let (mut client_read, mut client_write) = client.into_split();
                    let (mut gateway_read, mut gateway_write) = gateway.into_split();
                    tokio::select! {
                        result = tokio::io::copy(&mut client_read, &mut gateway_write) => { result.unwrap(); }
                        _ = async {
                            let mut bytes = [0; 8192];
                            loop {
                                let count = gateway_read.read(&mut bytes).await.unwrap();
                                if count == 0 { break; }
                                if discard_next.load(Ordering::SeqCst) {
                                    observed.store(true, Ordering::SeqCst);
                                    break;
                                }
                                client_write.write_all(&bytes[..count]).await.unwrap();
                            }
                        } => {}
                    }
                }
            });
            let client = TinkleClient::new(
                crate::ClientConfigFfi {
                    host: "127.0.0.1".into(),
                    primary_port: relay_port,
                    fallback_port: None,
                    client_info: crate::ClientInfoFfi {
                        device_model: "fixture".into(),
                        platform: "test".into(),
                        os_version: "1".into(),
                        app_version: "1".into(),
                        app_build: "1".into(),
                        options: crate::ClientOptionsFfi {
                            agent: String::new(),
                            device_id: String::new(),
                            install_id: String::new(),
                            accept_language: String::new(),
                            time_zone: String::new(),
                            user_agent: String::new(),
                        },
                    },
                },
                crate::TrustSourceFfi::bootstrap(crate::ServerTrustFfi {
                    server_public_key: pin.clone(),
                    server_key_id: 7,
                    scope: "fixture".into(),
                })
                .unwrap(),
                crate::InMemoryFfiStore::new(),
            )
            .unwrap();
            // Test-only host adoption of validated synthetic ACTIVE material. No public bypass API.
            let mut active = tinkle_sdk_schema::proto::DeviceEnrollmentStatus {
                operation_id: "11111111-1111-4111-8111-111111111111".into(),
                session_id: "22222222-2222-4222-8222-222222222222".into(),
                handle: vec![8; 8].into(),
                enrollment_epoch: 1,
                account_auth_epoch: 1,
                user_id: 42,
                scope: tinkle_sdk_schema::proto::DeviceKeyScope::Account as i32,
                state: tinkle_sdk_schema::proto::DeviceEnrollmentState::Active as i32,
                expires_at: Some(Default::default()),
            };
            active.expires_at.as_mut().unwrap().seconds = 253_402_300_799;
            client
                .core_client()
                .replace_trust_source(tinkle_sdk::TrustSource::Returning {
                    trust: tinkle_sdk::ServerTrust {
                        server_public_key: pin.try_into().unwrap(),
                        server_key_id: 7,
                        scope: "fixture".into(),
                    },
                    enrollment: tinkle_sdk::Enrollment::from_active_status([0x22; 32], &active)
                        .unwrap(),
                })
                .await
                .unwrap();
            let states = client.subscribe_session_state().await.unwrap();
            client.connect().await.unwrap();
            let before = loop {
                let state = states.next().await.unwrap();
                if let Some(sessions) = state.sessions {
                    assert_eq!(state.status.authorization, AccountAuthorization::Active);
                    break sessions;
                }
            };
            assert_eq!(before.len(), 3);
            let target = "78e5c289-656b-4428-a091-2dddf6828465";
            assert!(before
                .iter()
                .any(|session| session.id == target && session.unconfirmed && !session.current));
            // Initial snapshot has arrived; discard ciphertext only after initialization/readiness.
            discard.store(true, Ordering::SeqCst);
            let error = client.revoke_session(target.into()).await.unwrap_err();
            assert!(
                discarded.load(Ordering::SeqCst),
                "the peer reply must actually be lost"
            );
            assert!(matches!(error, FfiError::Network(message)
                if message == "revocation outcome unknown; do not retry automatically"));
            assert!(!client.is_signed_out());
            loop {
                let state = states.next().await.unwrap();
                assert_eq!(state.reason, None);
                assert_eq!(state.status.cleanup, AccountCleanup::NotStarted);
                if state.status.network == AccountNetwork::Unavailable {
                    assert_eq!(state.status.authorization, AccountAuthorization::Unknown);
                    assert!(
                        state.sessions.is_none(),
                        "loss is not an authoritative empty snapshot"
                    );
                    break;
                }
            }
            client.reconnect().await.unwrap();
            let remaining: Vec<_> = before
                .into_iter()
                .filter(|session| session.id != target)
                .collect();
            loop {
                let state = states.next().await.unwrap();
                if let Some(sessions) = state.sessions {
                    assert_eq!(state.status.network, AccountNetwork::Available);
                    assert_eq!(state.status.authorization, AccountAuthorization::Active);
                    assert_eq!(state.status.cleanup, AccountCleanup::NotStarted);
                    assert_eq!(state.reason, None);
                    assert_eq!(
                        sessions, remaining,
                        "full snapshot preserves caller and untouched peer"
                    );
                    break;
                }
            }
            assert_eq!(client.get_sessions().await.unwrap(), remaining);
            // Query executions only after reconnect and a successful exported read on that channel.
            let mut control =
                BufReader::new(TcpStream::connect(("127.0.0.1", port)).await.unwrap());
            control
                .get_mut()
                .write_all(format!("{{\"op\":\"requests\",\"id\":{id}}}\n").as_bytes())
                .await
                .unwrap();
            let mut log = String::new();
            control.read_line(&mut log).await.unwrap();
            assert!(
                log.contains(&format!("\"revocations\":[\"{target}\"]")),
                "exactly one server execution required"
            );
            assert!(
                log.contains("\"revocation_mutations\":1"),
                "target mutation must have executed before reply loss"
            );
            assert!(
                log.contains("\"admissions\":[\"returning\",\"returning\"]"),
                "both connections must be encrypted Returning"
            );
            states.stop();
            client.shutdown().await;
            relay_task.await.unwrap();
            let mut control =
                BufReader::new(TcpStream::connect(("127.0.0.1", port)).await.unwrap());
            control
                .get_mut()
                .write_all(format!("{{\"op\":\"close\",\"id\":{id}}}\n").as_bytes())
                .await
                .unwrap();
            let mut reply = String::new();
            control.read_line(&mut reply).await.unwrap();
            assert_eq!(reply.trim(), "{\"closed\":true}");
        };
        tokio::time::timeout(std::time::Duration::from_secs(15), regression)
            .await
            .expect("native FFI response-loss regression timed out");
    }

    #[test]
    /// Ambiguous transport and RPC outcomes must not become retryable revocation errors.
    fn revocation_unknown_outcomes_are_not_retryable() {
        use syntra_core::{ErrorCode, SyntraError};
        let mut errors = vec![
            SyntraError::Unavailable("lost response".into()),
            SyntraError::DeadlineExceeded("expired".into()),
            SyntraError::Closed("closed".into()),
        ];
        for code in [
            ErrorCode::Unavailable,
            ErrorCode::DeadlineExceeded,
            ErrorCode::Internal,
            ErrorCode::Unknown,
        ] {
            errors.push(SyntraError::Rpc {
                code,
                raw_code: None,
                message: "untrusted diagnostic".into(),
            });
        }
        for error in errors {
            let error = tinkle_sdk::TinkleError::Syntra(error);
            assert!(error.is_unknown_outcome());
            assert!(matches!(
                confirmation_error(error.clone()),
                FfiError::Network(_)
            ));
            assert!(matches!(
                revocation_error(error),
                FfiError::Network(message)
                    if message == "revocation outcome unknown; do not retry automatically"
            ));
        }
    }

    #[test]
    /// Preserve normal FFI error categories and messages for nonambiguous failures.
    fn revocation_preserves_other_error_mappings() {
        use syntra_core::{ErrorCode, SyntraError};
        let mut errors = vec![
            tinkle_sdk::TinkleError::NotConnected("offline".into()),
            tinkle_sdk::TinkleError::SignedOut,
            tinkle_sdk::TinkleError::Codec("invalid input".into()),
            tinkle_sdk::TinkleError::NetworkUnavailable,
            tinkle_sdk::TinkleError::Syntra(SyntraError::Cancelled("cancelled".into())),
        ];
        for code in [
            ErrorCode::Unauthenticated,
            ErrorCode::PermissionDenied,
            ErrorCode::ResourceExhausted,
            ErrorCode::InvalidArgument,
            ErrorCode::NotFound,
            ErrorCode::AlreadyExists,
            ErrorCode::FailedPrecondition,
            ErrorCode::OutOfRange,
            ErrorCode::Unimplemented,
            ErrorCode::Cancelled,
            ErrorCode::Aborted,
            ErrorCode::DataLoss,
            ErrorCode::Unspecified,
        ] {
            errors.push(tinkle_sdk::TinkleError::Syntra(SyntraError::Rpc {
                code,
                raw_code: None,
                message: "rejected".into(),
            }));
        }
        for error in errors {
            assert!(!error.is_unknown_outcome());
            let expected = FfiError::from(error.clone());
            let actual = revocation_error(error);
            assert_eq!(
                std::mem::discriminant(&actual),
                std::mem::discriminant(&expected)
            );
            assert_eq!(actual.to_string(), expected.to_string());
        }
    }

    /// Mapping preserves every public field, including large dates and build strings.
    #[test]
    fn session_projection_preserves_all_fields() {
        let session = tinkle_sdk_schema::proto::Session {
            id: "78e5c289-656b-4428-a091-2dddf6828465".into(),
            device_model: "device".into(),
            platform: "ios".into(),
            system_version: "1".into(),
            app_version: "2".into(),
            app_build: "00042".into(),
            created_date: i64::MAX - 1,
            active_date: i64::MAX,
            ip: "127.0.0.1".into(),
            country: "US".into(),
            region: "CA".into(),
            current: true,
            unconfirmed: false,
        };
        let mapped = AccountSession::from(session.clone());
        assert_eq!(mapped.id, session.id);
        assert_eq!(mapped.device_model, session.device_model);
        assert_eq!(mapped.platform, session.platform);
        assert_eq!(mapped.system_version, session.system_version);
        assert_eq!(mapped.app_version, session.app_version);
        assert_eq!(mapped.app_build, session.app_build);
        assert_eq!(mapped.created_date, session.created_date);
        assert_eq!(mapped.active_date, session.active_date);
        assert_eq!(mapped.ip, session.ip);
        assert_eq!(mapped.country, session.country);
        assert_eq!(mapped.region, session.region);
        assert_eq!(mapped.current, session.current);
        assert_eq!(mapped.unconfirmed, session.unconfirmed);
    }
}
