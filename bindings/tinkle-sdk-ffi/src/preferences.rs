//! Copied owner-only preferences. Missing snapshots mean unknown, never defaults.
use crate::{
    FfiError, OwnerPhotoGalleryView, SensitiveContentOutcome, SensitiveContentPreference,
    TinkleClient,
};
use tinkle_sdk as sdk;

macro_rules! choices {
    ($name:ident { $($variant:ident),+ }) => {
        #[derive(Clone,Copy,uniffi::Enum)]
        pub enum $name { $($variant),+ }
        impl From<$name> for sdk::$name {
            fn from(value:$name)->Self {match value {$($name::$variant=>Self::$variant),+}}
        }
        impl From<sdk::$name> for $name {
            fn from(value:sdk::$name)->Self {match value {$(sdk::$name::$variant=>Self::$variant),+}}
        }
    };
}
choices!(PrivacyTopic {
    Calls,
    Presence,
    PhoneNumber,
    About,
    ProfilePhoto,
    ChatInvites
});
choices!(PrivacyAudience {
    Everyone,
    Contacts,
    Nobody
});
choices!(PrivacyDecision { Allow, Deny });
choices!(NotificationCategory {
    Users,
    Groups,
    Channels
});

#[derive(uniffi::Record)]
pub struct NotificationPatch {
    pub enabled: Option<bool>,
    pub preview: Option<bool>,
    pub sound: Option<String>,
}
#[derive(uniffi::Record)]
pub struct NotificationPreference {
    pub category: NotificationCategory,
    pub enabled: Option<bool>,
    pub preview: Option<bool>,
    pub sound: String,
}
impl From<sdk::NotificationPreference> for NotificationPreference {
    fn from(v: sdk::NotificationPreference) -> Self {
        Self {
            category: v.category.into(),
            enabled: v.enabled,
            preview: v.preview,
            sound: v.sound,
        }
    }
}
#[derive(uniffi::Record)]
pub struct PrivacyException {
    pub user_id: i64,
    pub decision: PrivacyDecision,
}
#[derive(uniffi::Record)]
pub struct PrivacyPreference {
    pub topic: PrivacyTopic,
    pub audience: PrivacyAudience,
    pub exceptions: Vec<PrivacyException>,
}
impl From<sdk::PrivacyPreference> for PrivacyPreference {
    fn from(v: sdk::PrivacyPreference) -> Self {
        Self {
            topic: v.topic.into(),
            audience: v.audience.into(),
            exceptions: v
                .exceptions
                .into_iter()
                .map(|e| PrivacyException {
                    user_id: e.user_id,
                    decision: e.decision.into(),
                })
                .collect(),
        }
    }
}
#[derive(uniffi::Record)]
pub struct SessionSummary {
    pub device_model: String,
    pub platform: String,
    pub app_version: String,
    pub active_date: i64,
    pub current: bool,
}

#[derive(uniffi::Record)]
pub struct LocalNotificationPreference {
    pub fresh: bool,
    pub value: NotificationPreference,
}
#[derive(uniffi::Record)]
pub struct LocalPrivacyPreference {
    pub fresh: bool,
    pub value: PrivacyPreference,
}
#[derive(uniffi::Record)]
pub struct LocalSensitiveContent {
    pub fresh: bool,
    pub value: SensitiveContentPreference,
}
#[derive(uniffi::Record)]
pub struct LocalOwnerPhotoGallery {
    pub fresh: bool,
    pub value: OwnerPhotoGalleryView,
}
#[derive(uniffi::Record)]
pub struct LocalSessionSummaries {
    pub fresh: bool,
    pub value: Vec<SessionSummary>,
}

#[uniffi::export(async_runtime = "tokio")]
impl TinkleClient {
    pub async fn local_notification_preference(
        &self,
        owner: i64,
        category: NotificationCategory,
    ) -> Result<Option<LocalNotificationPreference>, FfiError> {
        Ok(self
            .core_client()
            .account()
            .local_notification_preference(owner, category.into())
            .await?
            .map(|r| LocalNotificationPreference {
                fresh: r.fresh,
                value: r.value.into(),
            }))
    }
    pub async fn local_privacy_preference(
        &self,
        owner: i64,
        topic: PrivacyTopic,
    ) -> Result<Option<LocalPrivacyPreference>, FfiError> {
        Ok(self
            .core_client()
            .account()
            .local_privacy_preference(owner, topic.into())
            .await?
            .map(|r| LocalPrivacyPreference {
                fresh: r.fresh,
                value: r.value.into(),
            }))
    }
    pub async fn local_sensitive_content(
        &self,
        owner: i64,
    ) -> Result<Option<LocalSensitiveContent>, FfiError> {
        Ok(self
            .core_client()
            .account()
            .local_sensitive_content(owner)
            .await?
            .map(|r| LocalSensitiveContent {
                fresh: r.fresh,
                value: r.value.into(),
            }))
    }
    pub async fn local_owner_photo_gallery(
        &self,
        owner: i64,
    ) -> Result<Option<LocalOwnerPhotoGallery>, FfiError> {
        Ok(self
            .core_client()
            .account()
            .local_owner_photo_gallery(owner)
            .await?
            .map(|r| LocalOwnerPhotoGallery {
                fresh: r.fresh,
                value: OwnerPhotoGalleryView {
                    revision: r.value.revision,
                    selected: r.value.selected,
                    ids: r.value.ids,
                },
            }))
    }
    pub async fn local_session_summaries(
        &self,
        owner: i64,
    ) -> Result<Option<LocalSessionSummaries>, FfiError> {
        Ok(self
            .core_client()
            .account()
            .local_session_summaries(owner)
            .await?
            .map(|r| LocalSessionSummaries {
                fresh: r.fresh,
                value: r
                    .value
                    .into_iter()
                    .map(|d| SessionSummary {
                        device_model: d.device_model,
                        platform: d.platform,
                        app_version: d.app_version,
                        active_date: d.active_date,
                        current: d.current,
                    })
                    .collect(),
            }))
    }
    pub async fn change_notification_preference(
        &self,
        owner: i64,
        category: NotificationCategory,
        patch: NotificationPatch,
    ) -> Result<NotificationPreference, FfiError> {
        Ok(self
            .core_client()
            .account()
            .change_notification_preference(
                owner,
                category.into(),
                sdk::NotificationPatch {
                    enabled: patch.enabled,
                    preview: patch.preview,
                    sound: patch.sound,
                },
            )
            .await?
            .into())
    }
    pub async fn reset_notification_preferences(&self, owner: i64) -> Result<(), FfiError> {
        Ok(self
            .core_client()
            .account()
            .reset_notification_preferences(owner)
            .await?)
    }
    /// Omit exceptions to preserve existing rules; pass an empty list to clear them.
    pub async fn change_privacy_preference(
        &self,
        owner: i64,
        topic: PrivacyTopic,
        audience: PrivacyAudience,
        exceptions: Option<Vec<PrivacyException>>,
    ) -> Result<PrivacyPreference, FfiError> {
        let exceptions = exceptions.map(|rows| {
            rows.into_iter()
                .map(|e| sdk::PrivacyException {
                    user_id: e.user_id,
                    decision: e.decision.into(),
                })
                .collect()
        });
        Ok(self
            .core_client()
            .account()
            .change_privacy_preference(owner, topic.into(), audience.into(), exceptions)
            .await?
            .into())
    }
    pub async fn change_sensitive_content(
        &self,
        owner: i64,
        desired: SensitiveContentPreference,
    ) -> Result<SensitiveContentOutcome, FfiError> {
        let desired = match desired {
            SensitiveContentPreference::Disabled => sdk::SensitiveContentPreference::Disabled,
            SensitiveContentPreference::Enabled => sdk::SensitiveContentPreference::Enabled,
        };
        Ok(self
            .core_client()
            .account()
            .change_sensitive_content(owner, desired)
            .await?
            .into())
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    #[test]
    fn unset_is_not_false() {
        let n = NotificationPreference::from(sdk::NotificationPreference {
            category: sdk::NotificationCategory::Groups,
            enabled: None,
            preview: Some(false),
            sound: String::new(),
        });
        assert_eq!((n.enabled, n.preview), (None, Some(false)));
    }
}
