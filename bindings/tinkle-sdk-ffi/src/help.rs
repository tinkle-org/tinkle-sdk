use crate::{FfiError, TinkleClient};
use std::sync::Arc;
use tinkle_sdk::cloud_config::{
    self as core, HelpConfiguration, HelpCountry, HelpDocument, HelpRelease, HelpSupport,
    HelpTerms, HelpTimezone, LocalHelp,
};

#[uniffi::remote(Record)]
struct HelpConfiguration {
    fresh: bool,
    ttl_seconds: i32,
    data_centers: u32,
    enabled_features: u32,
    settings: u32,
    dark_mode: Option<bool>,
    new_onboarding: Option<bool>,
    default_language: Option<String>,
}
#[uniffi::remote(Record)]
struct HelpRelease {
    version: String,
    mandatory: bool,
    url: String,
    description: String,
}
#[uniffi::remote(Record)]
struct HelpSupport {
    email: String,
    phone: Option<String>,
    url: String,
}
#[uniffi::remote(Record)]
struct HelpCountry {
    iso2: String,
    name: String,
    phone_code: String,
}
#[uniffi::remote(Record)]
struct HelpTimezone {
    id: String,
    name: String,
    country: String,
}
#[uniffi::remote(Record)]
struct HelpDocument {
    id: String,
    url: String,
    effective_date: String,
}
#[uniffi::remote(Record)]
struct HelpTerms {
    pending: Option<HelpDocument>,
}
#[uniffi::remote(Record)]
struct LocalHelp {
    revision: i64,
    configuration: Option<HelpConfiguration>,
    update: Option<HelpRelease>,
    support: Option<HelpSupport>,
    invitation: Option<String>,
    countries: Option<Vec<HelpCountry>>,
    timezones: Option<Vec<HelpTimezone>>,
    terms: Option<HelpTerms>,
}
#[derive(uniffi::Object)]
pub struct HelpRevisionSubscription {
    inner: core::HelpRevisionSubscription,
}
#[uniffi::export(async_runtime = "tokio")]
impl HelpRevisionSubscription {
    pub async fn next(&self) -> Result<Option<i64>, FfiError> {
        Ok(self.inner.next().await?)
    }
    pub fn stop(&self) {
        self.inner.stop()
    }
}
#[uniffi::export(async_runtime = "tokio")]
impl TinkleClient {
    pub async fn local_help(&self, owner: i64, language: String) -> Result<LocalHelp, FfiError> {
        Ok(self.core_client().local_help(owner, &language).await?)
    }
    pub async fn subscribe_help_revisions(
        &self,
        owner: i64,
    ) -> Result<Arc<HelpRevisionSubscription>, FfiError> {
        Ok(Arc::new(HelpRevisionSubscription {
            inner: self.core_client().subscribe_help_revisions(owner).await?,
        }))
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use uniffi::{Lift, Lower};
    type Tag = crate::UniFfiTag;

    #[test]
    fn help_coverage_and_exact_revisions_survive_lifting() {
        for known in [false, true] {
            let snapshot = LocalHelp {
                revision: i64::MAX,
                configuration: None,
                update: None,
                support: None,
                invitation: None,
                countries: known.then(Vec::new),
                timezones: None,
                terms: known.then_some(HelpTerms { pending: None }),
            };
            let wire = <LocalHelp as Lower<Tag>>::lower(snapshot);
            let row = <LocalHelp as Lift<Tag>>::try_lift(wire).unwrap();
            assert_eq!(row.revision, i64::MAX);
            assert_eq!(row.terms.is_some_and(|t| t.pending.is_none()), known);
            assert_eq!(row.countries.is_some_and(|rows| rows.is_empty()), known);
            assert!(row.configuration.is_none() && row.timezones.is_none());
        }
    }
}
