use super::*;
use std::collections::HashSet;

macro_rules! choices {
    ($name:ident { $($variant:ident=$number:literal),+ }) => {
        #[derive(Clone, Copy, PartialEq, Eq, Debug)]
        pub enum $name { $($variant=$number),+ }
        impl TryFrom<i32> for $name {
            type Error=TinkleError;
            fn try_from(n:i32)->Result<Self,TinkleError>{match n { $($number=>Ok(Self::$variant),)+ _=>Err(invalid()) }}
        }
    };
}
choices!(PrivacyTopic {Calls=1, Presence=2, PhoneNumber=3, About=4, ProfilePhoto=5, ChatInvites=6});
choices!(PrivacyAudience {Everyone=1, Contacts=2, Nobody=3});
choices!(PrivacyDecision {Allow=1, Deny=2});
choices!(NotificationCategory {Users=1, Groups=2, Channels=3});

#[derive(PartialEq, Eq, Clone)]
pub struct PrivacyException {
    pub user_id: i64,
    pub decision: PrivacyDecision,
}
/// Owner-only display data, not a disclosure decision for any peer. Never use a
/// cached exception list to fill an omitted list on a write.
#[derive(PartialEq, Eq, Clone)]
pub struct PrivacyPreference {
    pub topic: PrivacyTopic,
    pub audience: PrivacyAudience,
    pub exceptions: Vec<PrivacyException>,
}
#[derive(PartialEq, Eq, Clone)]
pub struct NotificationPreference {
    pub category: NotificationCategory,
    pub enabled: Option<bool>,
    pub preview: Option<bool>,
    pub sound: String,
}
#[derive(Default)]
pub struct NotificationPatch {
    pub enabled: Option<bool>,
    pub preview: Option<bool>,
    pub sound: Option<String>,
}

/// Last observed metadata, never a review, revocation or authentication input.
pub struct SessionSummary {
    pub device_model: String,
    pub platform: String,
    pub app_version: String,
    pub active_date: i64,
    pub current: bool,
}
pub struct PrivateGallery {
    pub revision: u64,
    pub selected: i64,
    pub ids: Vec<i64>,
}

/// None means unknown or withdrawn. Stale values are historical display data only.
/// Even a fresh observation is neither permission nor evidence of a prior write.
pub struct LocalPreference<T> {
    pub fresh: bool,
    pub value: T,
}

fn text(s: &str) -> bool {
    s.len() <= 256 && !s.chars().any(char::is_control)
}

impl NotificationPatch {
    pub(super) fn validate(&self) -> Result<(), TinkleError> {
        if (self.enabled.is_none() && self.preview.is_none() && self.sound.is_none())
            || self.sound.as_deref().is_some_and(|s| !text(s))
        {
            return Err(TinkleError::Configuration(
                "invalid notification change".into(),
            ));
        }
        Ok(())
    }
    pub(super) fn matches(&self, row: &p::NotificationSetting) -> bool {
        (self.enabled.is_none() || self.enabled == row.enabled)
            && (self.preview.is_none() || self.preview == row.preview)
            && self.sound.as_ref().is_none_or(|s| s == &row.sound)
    }
}

pub(super) fn notification(
    row: p::NotificationSetting,
    category: NotificationCategory,
) -> Result<NotificationPreference, TinkleError> {
    if row.scope != category as i32 || !text(&row.sound) {
        return Err(invalid());
    }
    Ok(NotificationPreference {
        category,
        enabled: row.enabled,
        preview: row.preview,
        sound: row.sound,
    })
}

pub(super) fn notifications(rows: Vec<p::NotificationSetting>) -> Result<Vec<Value>, TinkleError> {
    let mut seen = HashSet::new();
    if rows.len() > 3 {
        return Err(invalid());
    }
    let mut values = rows
        .into_iter()
        .map(|row| {
            let category = NotificationCategory::try_from(row.scope)?;
            if !seen.insert(row.scope) {
                return Err(invalid());
            }
            let value = encoded(6 + category as u8, &row);
            notification(row, category)?;
            Ok(value)
        })
        .collect::<Result<Vec<_>, TinkleError>>()?;
    // The listing covers every category, including an account with no settings.
    // Remember coverage separately from a configured row; never invent switches.
    for slot in NOTIFICATIONS {
        if !seen.contains(&i32::from(slot - 6)) {
            values.push(Value {
                slot,
                payload: Vec::new(),
                gallery_revision: None,
            });
        }
    }
    Ok(values)
}

pub(super) fn reset_notifications(
    rows: Vec<p::NotificationSetting>,
) -> Result<Vec<Value>, TinkleError> {
    if rows.len() != NOTIFICATIONS.len()
        || rows
            .iter()
            .any(|row| row.enabled != Some(true) || row.preview != Some(true))
    {
        return Err(invalid());
    }
    notifications(rows)
}

impl PrivacyPreference {
    pub(super) fn validate(&mut self, owner: i64) -> Result<(), TinkleError> {
        if self.exceptions.len() > 1024 {
            return Err(invalid());
        }
        self.exceptions.sort_unstable_by_key(|e| e.user_id);
        if self
            .exceptions
            .iter()
            .any(|e| e.user_id <= 0 || e.user_id == owner)
            || self
                .exceptions
                .windows(2)
                .any(|w| w[0].user_id == w[1].user_id)
        {
            return Err(invalid());
        }
        Ok(())
    }
    pub(super) fn setting(&self) -> p::PrivacySetting {
        p::PrivacySetting {
            kind: self.topic as i32,
            allow_value: self.audience as i32,
            rules: self
                .exceptions
                .iter()
                .map(|e| p::PrivacyRule {
                    target_id: e.user_id,
                    action: e.decision as i32,
                })
                .collect(),
        }
    }
}

pub(super) fn privacy(
    owner: i64,
    topic: PrivacyTopic,
    row: p::PrivacySetting,
) -> Result<PrivacyPreference, TinkleError> {
    if row.kind != topic as i32 || row.rules.len() > 1024 {
        return Err(invalid());
    }
    let mut pref = PrivacyPreference {
        topic,
        audience: row.allow_value.try_into()?,
        exceptions: row
            .rules
            .into_iter()
            .map(|r| {
                Ok(PrivacyException {
                    user_id: r.target_id,
                    decision: r.action.try_into()?,
                })
            })
            .collect::<Result<_, TinkleError>>()?,
    };
    pref.validate(owner)?;
    Ok(pref)
}

pub(super) fn gallery(
    revision: u64,
    selected: i64,
    ids: Vec<i64>,
) -> Result<PrivateGallery, TinkleError> {
    if revision == 0
        || ids.len() > 10
        || ids
            .iter()
            .enumerate()
            .any(|(i, id)| *id <= 0 || ids[..i].contains(id))
        || (selected != 0 && !ids.contains(&selected))
    {
        return Err(invalid());
    }
    Ok(PrivateGallery {
        revision,
        selected,
        ids,
    })
}

fn devices(sessions: &[p::Session], current_id: &str) -> Result<Vec<SessionSummary>, TinkleError> {
    let mut seen = HashSet::new();
    if sessions.len() > 128
        || (!sessions.is_empty() && sessions.iter().filter(|s| s.current).count() != 1)
    {
        return Err(invalid());
    }
    sessions
        .iter()
        .map(|s| {
            if !tinkle_sdk_schema::sync::session_id(&s.id)
                || !seen.insert(s.id.as_str())
                || s.current != (s.id == current_id)
                || !text(&s.device_model)
                || !text(&s.platform)
                || !text(&s.app_version)
                || s.active_date < 0
                || s.created_date < 0
            {
                return Err(invalid());
            }
            Ok(SessionSummary {
                device_model: s.device_model.clone(),
                platform: s.platform.clone(),
                app_version: s.app_version.clone(),
                active_date: s.active_date,
                current: s.current,
            })
        })
        .collect()
}

// Dedicated local records deliberately cannot represent media references or login IDs.
#[derive(prost::Message, Clone)]
pub(super) struct GalleryRow {
    #[prost(uint64, tag = "1")]
    pub revision: u64,
    #[prost(int64, tag = "2")]
    pub selected: i64,
    #[prost(int64, repeated, tag = "3")]
    pub ids: Vec<i64>,
}
#[derive(prost::Message, Clone)]
pub(super) struct DeviceRows {
    #[prost(message, repeated, tag = "1")]
    pub rows: Vec<DeviceRow>,
}
#[derive(prost::Message, Clone)]
pub(super) struct DeviceRow {
    #[prost(string, tag = "1")]
    pub model: String,
    #[prost(string, tag = "2")]
    pub platform: String,
    #[prost(string, tag = "3")]
    pub version: String,
    #[prost(int64, tag = "4")]
    pub active: i64,
    #[prost(bool, tag = "5")]
    pub current: bool,
}
impl DeviceRows {
    pub(super) fn filtered(sessions: &[p::Session], current_id: &str) -> Result<Self, TinkleError> {
        Ok(Self {
            rows: devices(sessions, current_id)?
                .into_iter()
                .map(|d| DeviceRow {
                    model: d.device_model,
                    platform: d.platform,
                    version: d.app_version,
                    active: d.active_date,
                    current: d.current,
                })
                .collect(),
        })
    }
    pub(super) fn summaries(self) -> Result<Vec<SessionSummary>, TinkleError> {
        if self.rows.len() > 128
            || (!self.rows.is_empty() && self.rows.iter().filter(|s| s.current).count() != 1)
        {
            return Err(invalid());
        }
        self.rows
            .into_iter()
            .map(|s| {
                if !text(&s.model) || !text(&s.platform) || !text(&s.version) || s.active < 0 {
                    return Err(invalid());
                }
                Ok(SessionSummary {
                    device_model: s.model,
                    platform: s.platform,
                    app_version: s.version,
                    active_date: s.active,
                    current: s.current,
                })
            })
            .collect()
    }
}
