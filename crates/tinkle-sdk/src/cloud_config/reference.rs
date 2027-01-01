//! Display data only. No arbitrary settings, service routes, grants or consent commands.
use super::*;
use crate::{chats::ChatScope, CancelToken};
use tinkle_sdk_schema::{methods::helpservice::GET_CONFIG, proto as p};
use tinkle_sdk_storage::cloud_config::HelpReference;

pub struct HelpConfiguration {
    pub fresh: bool,
    pub ttl_seconds: i32,
    pub data_centers: u32,
    pub enabled_features: u32,
    pub settings: u32,
    pub dark_mode: Option<bool>,
    pub new_onboarding: Option<bool>,
    pub default_language: Option<String>,
}
pub struct HelpRelease {
    pub version: String,
    pub mandatory: bool,
    pub url: String,
    pub description: String,
}
pub struct HelpSupport {
    pub email: String,
    pub phone: Option<String>,
    pub url: String,
}
pub struct HelpCountry {
    pub iso2: String,
    pub name: String,
    pub phone_code: String,
}
pub struct HelpTimezone {
    pub id: String,
    pub name: String,
    pub country: String,
}
pub struct HelpDocument {
    pub id: String,
    pub url: String,
    pub effective_date: String,
}
pub struct HelpTerms {
    pub pending: Option<HelpDocument>,
}
pub struct LocalHelp {
    pub revision: i64,
    pub configuration: Option<HelpConfiguration>,
    pub update: Option<HelpRelease>,
    pub support: Option<HelpSupport>,
    pub invitation: Option<String>,
    pub countries: Option<Vec<HelpCountry>>,
    pub timezones: Option<Vec<HelpTimezone>>,
    pub terms: Option<HelpTerms>,
}

fn language(tag: &str) -> String {
    let base = tag
        .split(['-', '_', ',', ';'])
        .next()
        .unwrap_or_default()
        .trim();
    if base.len() == 2 && base.bytes().all(|c| c.is_ascii_alphabetic()) {
        base.to_ascii_lowercase()
    } else {
        "en".into()
    }
}

// Release notes can differ between regions. Directory requests, by contrast,
// take a two-letter language and may share the same base across regions.
fn preferred(tag: &str) -> String {
    let normalized = tag
        .split([',', ';'])
        .next()
        .unwrap_or_default()
        .trim()
        .replace('_', "-")
        .to_ascii_lowercase();
    let mut parts = normalized.split('-');
    let base = language(&normalized);
    if parts.next() == Some(&base)
        && parts.all(|part| {
            (1..=8).contains(&part.len()) && part.bytes().all(|b| b.is_ascii_alphanumeric())
        })
    {
        normalized
    } else {
        base
    }
}
fn text(s: &str, max: usize) -> bool {
    !s.trim().is_empty() && s.len() <= max && !s.chars().any(|c| c.is_control() && c != '\n')
}
fn host(s: &str) -> bool {
    s.len() <= 253
        && s.contains('.')
        && s.split('.').all(|part| {
            !part.is_empty()
                && part.len() <= 63
                && !part.starts_with('-')
                && !part.ends_with('-')
                && part.bytes().all(|b| b.is_ascii_alphanumeric() || b == b'-')
        })
        && s.rsplit('.')
            .next()
            .is_some_and(|last| last.bytes().all(|b| b.is_ascii_alphabetic()))
}
fn destination(url: &str) -> bool {
    url.len() <= 4096
        && !url
            .chars()
            .any(|c| c.is_whitespace() || c.is_control() || c == '\\')
        && url
            .strip_prefix("https://")
            .and_then(|rest| rest.split(['/', '?', '#']).next())
            .is_some_and(host)
}
fn number(s: &str) -> bool {
    !s.is_empty() && s.bytes().all(|b| b.is_ascii_digit())
}
fn version(s: &str) -> bool {
    let (core, build) = s.split_once('+').map_or((s, None), |(a, b)| (a, Some(b)));
    let (core, pre) = core
        .split_once('-')
        .map_or((core, None), |(a, b)| (a, Some(b)));
    let component =
        |v: &str| number(v) && (v == "0" || !v.starts_with('0')) && v.parse::<u32>().is_ok();
    let identifiers = |v: &str| {
        v.split('.').all(|part| {
            !part.is_empty() && part.bytes().all(|b| b.is_ascii_alphanumeric() || b == b'-')
        })
    };
    s.len() <= 128
        && core.split('.').count() == 3
        && core.split('.').all(component)
        && build.is_none_or(identifiers)
        && pre.is_none_or(|v| identifiers(v) && v.split('.').all(|id| !number(id) || component(id)))
}
fn date(s: &str) -> bool {
    if !s.is_ascii() || s.len() < 20 || s.len() > 35 {
        return false;
    }
    let Some(time) = s.strip_suffix('Z') else {
        return false;
    };
    let (stamp, fraction) = time
        .split_once('.')
        .map_or((time, None), |(a, b)| (a, Some(b)));
    if stamp.len() != 19 || fraction.is_some_and(|v| !number(v)) {
        return false;
    }
    let n = |a, b| stamp[a..b].parse::<u32>().unwrap_or(u32::MAX);
    let year = n(0, 4);
    let days = match n(5, 7) {
        2 if year.is_multiple_of(4) && (!year.is_multiple_of(100) || year.is_multiple_of(400)) => {
            29
        }
        2 => 28,
        4 | 6 | 9 | 11 => 30,
        1 | 3 | 5 | 7 | 8 | 10 | 12 => 31,
        _ => 0,
    };
    stamp.bytes().enumerate().all(|(i, c)| match i {
        4 | 7 => c == b'-',
        10 => c == b'T',
        13 | 16 => c == b':',
        _ => c.is_ascii_digit(),
    }) && year > 0
        && (1..=days).contains(&n(8, 10))
        && n(11, 13) < 24
        && n(14, 16) < 60
        && n(17, 19) < 60
}
fn iso(s: &str) -> bool {
    s.len() == 2 && s.bytes().all(|b| b.is_ascii_uppercase())
}
fn release(r: &p::GetUpdateInfoResponse) -> bool {
    version(&r.version)
        && destination(&r.url)
        && (r.description.is_empty() || text(&r.description, 16384))
}
fn support(r: &p::GetSupportResponse) -> bool {
    destination(&r.url)
        && r.email.len() <= 254
        && r.email.split_once('@').is_some_and(|(name, domain)| {
            !name.is_empty()
                && name
                    .bytes()
                    .all(|c| c.is_ascii_alphanumeric() || b"._+-".contains(&c))
                && host(domain)
        })
        && (r.phone.is_empty()
            || (r.phone.len() <= 32
                && r.phone.bytes().any(|c| c.is_ascii_digit())
                && r.phone
                    .bytes()
                    .all(|c| c.is_ascii_digit() || b"+ -()".contains(&c))))
}
fn invitation(r: &p::GetInviteTextResponse) -> bool {
    text(&r.message, 4096)
}
fn terms(r: &p::GetTermsOfServiceUpdateResponse) -> bool {
    r.pending.as_ref().is_none_or(|d| {
        text(&d.id, 256)
            && !d.id.chars().any(char::is_whitespace)
            && destination(&d.url)
            && date(&d.effective_date)
    })
}
fn countries(r: &p::GetCountryListResponse) -> bool {
    let mut ids = HashSet::new();
    matches!(r.text_direction.as_str(), "ltr" | "rtl")
        && r.countries.len() <= 300
        && r.countries.iter().all(|c| {
            iso(&c.iso2)
                && ids.insert(&c.iso2)
                && text(&c.name, 256)
                && !c.name.contains('\n')
                && c.phone_code
                    .strip_prefix('+')
                    .is_some_and(|v| v.len() <= 6 && !v.starts_with('0') && number(v))
        })
}
fn zones(r: &p::GetTimezoneListResponse) -> bool {
    let mut ids = HashSet::new();
    matches!(r.text_direction.as_str(), "ltr" | "rtl")
        && r.timezones.len() <= 1024
        && r.timezones.iter().all(|z| {
            iso(&z.country)
                && text(&z.name, 256)
                && !z.name.contains('\n')
                && ids.insert(&z.id)
                && z.id.len() <= 128
                && (z.id.contains('/') || z.id == "UTC")
                && z.id.split('/').all(|part| {
                    !part.is_empty()
                        && !part.starts_with('-')
                        && part
                            .bytes()
                            .all(|c| c.is_ascii_alphanumeric() || b"_+-".contains(&c))
                })
        })
}
fn decode<T: Message + Default>(bytes: Option<Vec<u8>>, valid: fn(&T) -> bool) -> Option<T> {
    T::decode(bytes?.as_slice()).ok().filter(valid)
}
fn checked<T: Message>(
    read: impl std::future::Future<Output = Result<T, TinkleError>>,
    valid: fn(&T) -> bool,
) -> impl std::future::Future<Output = Option<Vec<u8>>> {
    // Keep six concurrent service futures off the foreground supervisor's stack.
    let read = Box::pin(read);
    async move {
        tokio::time::timeout(Duration::from_secs(5), read)
            .await
            .ok()?
            .ok()
            .filter(valid)
            .map(|r| r.encode_to_vec())
    }
}

impl Client {
    fn help_locale(&self) -> (String, String) {
        let info = self.config().client_info.proto();
        (info.platform, preferred(&info.accept_language))
    }

    // Revalidate independently of policy and recipient progress. Never send a list
    // validator: only a complete response with direction can establish empty.
    pub(super) async fn help_loop(&self, g: &Arc<LiveGeneration>) {
        let mut pairs = g.cloud.confirmed.subscribe();
        let (platform, lang) = self.help_locale();
        let mut retry = Duration::from_secs(2);
        loop {
            pairs.borrow_and_update();
            if let Some(proof) = g.cloud.confirmation() {
                tokio::select! {
                    _=pairs.changed()=>continue,
                    result=self.refresh_help(g,proof,platform.clone(),lang.clone())=>{
                        if !matches!(result,Ok(true)) {
                            tokio::select!{_=pairs.changed()=>{},_=tokio::time::sleep(retry)=>{}}
                            retry=(retry*2).min(Duration::from_secs(60));
                            continue
                        }
                    }
                }
            }
            retry = Duration::from_secs(2);
            if pairs.changed().await.is_err() {
                return;
            }
        }
    }

    async fn refresh_help(
        &self,
        g: &Arc<LiveGeneration>,
        proof: Arc<ConfigProof>,
        platform: String,
        lang: String,
    ) -> Result<bool, TinkleError> {
        if !self.config_owner_current()
            || self.is_locally_suspended()
            || self.session_state.denied()
        {
            return Err(storage_error());
        }
        let help = self.help();
        let (release, support, invitation, countries, zones, terms) = tokio::join!(
            checked(
                help.get_update_info(p::GetUpdateInfoRequest {
                    source: platform.clone()
                }),
                release
            ),
            checked(help.get_support(Default::default()), support),
            checked(help.get_invite_text(Default::default()), invitation),
            checked(
                help.get_country_list(p::GetCountryListRequest {
                    lang_code: language(&lang),
                    hash: None
                }),
                countries
            ),
            checked(
                help.get_timezone_list(p::GetTimezoneListRequest {
                    lang_code: language(&lang),
                    hash: None
                }),
                zones
            ),
            checked(help.get_terms_of_service_update(Default::default()), terms)
        );
        let mut complete = release.is_some()
            && support.is_some()
            && invitation.is_some()
            && countries.is_some()
            && zones.is_some()
            && terms.is_some();
        let row = HelpReference {
            release,
            support,
            invitation,
            countries,
            zones,
            terms,
        };
        self.save_reference(g, proof.clone(), platform.clone(), lang.clone(), row)
            .await?;
        let info = self.config().client_info.proto();
        for other in info
            .accept_language
            .split(',')
            .skip(1)
            .take(3)
            .map(language)
            .filter(|l| l != &language(&lang))
        {
            if !g.cloud.fresh(proof.revision()) || !self.config_owner_current() {
                return Err(storage_error());
            }
            let (countries, zones) = tokio::join!(
                checked(
                    help.get_country_list(p::GetCountryListRequest {
                        lang_code: other.clone(),
                        hash: None
                    }),
                    self::countries
                ),
                checked(
                    help.get_timezone_list(p::GetTimezoneListRequest {
                        lang_code: other.clone(),
                        hash: None
                    }),
                    self::zones
                )
            );
            complete &= countries.is_some() && zones.is_some();
            self.save_reference(
                g,
                proof.clone(),
                platform.clone(),
                format!("lists:{other}"),
                HelpReference {
                    countries,
                    zones,
                    ..Default::default()
                },
            )
            .await?;
        }
        Ok(complete)
    }

    async fn save_reference(
        &self,
        g: &Arc<LiveGeneration>,
        proof: Arc<ConfigProof>,
        platform: String,
        lang: String,
        row: HelpReference,
    ) -> Result<(), TinkleError> {
        let caller = self.background_clone();
        let generation = g.clone();
        let (live, _waiter) = tokio::sync::oneshot::channel::<()>();
        self.cloud_db(move |db| {
            proof.commit_help(db, &platform, &lang, row, || {
                !live.is_closed()
                    && generation.cloud.fresh(proof.revision())
                    && caller.transfer_application_fence().is_ok()
                    && caller.session_state.active_on(&generation)
                    && !caller.session_state.denied()
                    && caller.config_owner_current()
                    && !caller.is_locally_suspended()
                    && !caller.owner_gone().is_cancelled()
            })
        })
        .await
    }

    async fn help_slot(
        &self,
        owner: i64,
        scope: &ChatScope,
        requested: Option<&str>,
    ) -> Result<(ConfigSlot, bool), TinkleError> {
        let source = scope.check(self)?;
        let principal = format!("user:{owner}");
        let db = self.sqlite_storage().ok_or_else(storage_error)?;
        let installation = if self.committed_sync_enabled() {
            Some(self.recipient_deployment().await?)
        } else {
            None
        };
        let (platform, lang) = self.help_locale();
        let lists = requested.map(|tag| {
            let base = language(tag);
            if base == language(&lang) {
                lang.clone()
            } else if self
                .config()
                .client_info
                .proto()
                .accept_language
                .split(',')
                .skip(1)
                .take(3)
                .any(|other| language(other) == base)
            {
                format!("lists:{base}")
            } else if language(&lang) == "en" {
                lang.clone()
            } else {
                "lists:en".to_owned()
            }
        });
        let deployment = source.clone();
        let guard = self.checkpoint_save.clone().lock_owned().await;
        let slot = tokio::task::spawn_blocking(move || {
            let _guard = guard;
            db.help_read(
                &principal,
                &deployment,
                installation.as_deref(),
                lists
                    .as_deref()
                    .map(|l| (platform.as_str(), lang.as_str(), l)),
            )
        })
        .await
        .map_err(|_| storage_error())?
        .map_err(|_| storage_error())?;
        if scope.check(self)? != source || !self.config_owner_current() {
            return Err(TinkleError::SignedOut);
        }
        let fresh = self.session_state.generation().is_some_and(|g| {
            self.session_state.active_on(&g)
                && g.cloud
                    .confirmation()
                    .is_some_and(|proof| proof.covers(&slot))
        });
        Ok((slot, fresh))
    }

    /// Last committed values only. An unknown field is not a negative answer.
    pub async fn local_help(&self, owner: i64, language: &str) -> Result<LocalHelp, TinkleError> {
        let scope = ChatScope::capture(self, owner, GET_CONFIG)?;
        let mut incarnation = None;
        for _ in 0..4 {
            let (mut slot, fresh) = self.help_slot(owner, &scope, Some(language)).await?;
            if *incarnation.get_or_insert(slot.incarnation()) != slot.incarnation() {
                return Err(storage_error());
            }
            let snapshot = Self::project_help(&mut slot, fresh);
            let (now, current) = self.help_slot(owner, &scope, None).await?;
            if now.incarnation() != slot.incarnation() {
                return Err(storage_error());
            }
            if now.help_revision == slot.help_revision && current == fresh {
                return Ok(snapshot);
            }
        }
        Err(storage_error())
    }

    fn project_help(slot: &mut ConfigSlot, fresh: bool) -> LocalHelp {
        let configuration = slot.row.as_ref().and_then(|row| {
            let service = p::GetConfigResponse::decode(row.service.as_slice())
                .ok()
                .filter(valid_service)?;
            let body = cached_app(row)?.config?;
            let flag = |name: &str| {
                body.features
                    .iter()
                    .find(|f| f.name == name)
                    .map(|f| f.enabled)
            };
            Some(HelpConfiguration {
                fresh,
                ttl_seconds: service.expires,
                data_centers: service.dc_options.len() as u32,
                enabled_features: body.features.iter().filter(|f| f.enabled).count() as u32,
                settings: body.settings.len() as u32,
                dark_mode: flag("dark_mode"),
                new_onboarding: flag("new_onboarding"),
                default_language: body
                    .settings
                    .iter()
                    .find(|s| s.key == "default_language" && self::language(&s.value) == s.value)
                    .map(|s| s.value.clone()),
            })
        });
        let r = slot.reference.take().unwrap_or_default();
        LocalHelp {
            revision: slot.help_revision,
            configuration,
            update: decode(r.release, release).map(|v| HelpRelease {
                version: v.version,
                mandatory: v.mandatory,
                url: v.url,
                description: v.description,
            }),
            support: decode(r.support, support).map(|v| HelpSupport {
                email: v.email,
                url: v.url,
                phone: (!v.phone.is_empty()).then_some(v.phone),
            }),
            invitation: decode(r.invitation, invitation).map(|v| v.message),
            countries: decode(r.countries, countries).map(|v| {
                v.countries
                    .into_iter()
                    .map(|c| HelpCountry {
                        iso2: c.iso2,
                        name: c.name,
                        phone_code: c.phone_code,
                    })
                    .collect()
            }),
            timezones: decode(r.zones, zones).map(|v| {
                v.timezones
                    .into_iter()
                    .map(|z| HelpTimezone {
                        id: z.id,
                        name: z.name,
                        country: z.country,
                    })
                    .collect()
            }),
            terms: decode(r.terms, terms).map(|v| HelpTerms {
                pending: v.pending.map(|d| HelpDocument {
                    id: d.id,
                    url: d.url,
                    effective_date: d.effective_date,
                }),
            }),
        }
    }

    pub async fn subscribe_help_revisions(
        &self,
        owner: i64,
    ) -> Result<HelpRevisionSubscription, TinkleError> {
        let scope = ChatScope::capture(self, owner, GET_CONFIG)?;
        let wake = self
            .sqlite_storage()
            .ok_or_else(storage_error)?
            .help_wakes();
        let incarnation = self.help_slot(owner, &scope, None).await?.0.incarnation();
        Ok(HelpRevisionSubscription {
            wake,
            client: self.background_clone(),
            scope,
            owner,
            incarnation,
            last: Default::default(),
            stop: CancelToken::new(),
        })
    }
}

pub struct HelpRevisionSubscription {
    wake: watch::Receiver<()>,
    client: Client,
    scope: ChatScope,
    owner: i64,
    incarnation: u64,
    last: tokio::sync::Mutex<Option<(i64, bool)>>,
    stop: CancelToken,
}
impl HelpRevisionSubscription {
    pub fn stop(&self) {
        self.stop.cancel()
    }
    /// Freshness can change without a new durable revision. Arm the watches
    /// before the SQLite read so neither a new proof nor a hint can be lost.
    pub async fn next(&self) -> Result<Option<i64>, TinkleError> {
        tokio::select! { biased;
            _ = self.stop.cancelled() => Ok(None),
            _ = self.scope.retired(&self.client) => Ok(None),
            result = self.pull() => result,
        }
    }

    async fn pull(&self) -> Result<Option<i64>, TinkleError> {
        let mut last = self
            .last
            .try_lock()
            .map_err(|_| TinkleError::Subscription("Help pull pending".into()))?;
        let mut wake = self.wake.clone();
        let mut authorization = self.client.session_state.authorization_changes();
        loop {
            wake.borrow_and_update();
            let pair = self
                .client
                .session_state
                .generation()
                .map(|g| (g.cloud.demand.subscribe(), g.cloud.confirmed.subscribe()));
            let (slot, fresh) = match self.client.help_slot(self.owner, &self.scope, None).await {
                Ok(v) => v,
                Err(_) if self.scope.check(&self.client).is_err() => {
                    self.stop();
                    return Ok(None);
                }
                Err(e) => return Err(e),
            };
            if self.stop.is_cancelled() || slot.incarnation() != self.incarnation {
                self.stop();
                return Ok(None);
            }
            let state = (slot.help_revision, fresh);
            if *last != Some(state) {
                *last = Some(state);
                return Ok(Some(state.0));
            }
            let changed = async {
                let Some((mut demand, mut confirmed)) = pair else {
                    return std::future::pending::<()>().await;
                };
                let until = confirmed.borrow().as_ref().map(|(_, _, end)| *end);
                tokio::select! {
                    _ = demand.changed() => {},
                    _ = confirmed.changed() => {},
                    _ = async { if let Some(end) = until { tokio::time::sleep_until(end).await } }, if fresh => {},
                }
            };
            tokio::select! {
                _ = wake.changed() => {},
                _ = authorization.changed() => {},
                _ = changed => {},
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn absent_incomplete_and_malformed_references_do_not_imply_a_negative() {
        assert!(decode(None, terms).is_none());
        assert!(decode(Some(vec![]), terms).unwrap().pending.is_none());
        assert!(decode(Some(vec![0xff]), terms).is_none());
        assert!(decode(Some(vec![]), release).is_none());
        assert!(decode(Some(vec![]), countries).is_none());
        assert!(decode(Some(vec![]), zones).is_none());
        assert!(date("2024-02-29T23:59:59Z"));
        assert!(!date("2026-02-29T23:59:59Z"));
        assert!(version("1.2.3-rc.1+build"));
        for v in ["1.2", "01.2.3", "1.2.3-..", "1.2.3+bad notes"] {
            assert!(!version(v))
        }
        for url in [
            "http://help.invalid",
            "https://a@help.invalid",
            "https://help.invalid:80",
            "https://help.invalid\\@user",
            "file:///local",
        ] {
            assert!(!destination(url))
        }
        assert_eq!(language("ZH-Hant"), "zh");
        assert_eq!(preferred("ZH-Hant, en"), "zh-hant");
        assert_eq!(language("invalid"), "en");
        let mut list = p::GetTimezoneListResponse {
            text_direction: "rtl".into(),
            timezones: vec![p::Timezone {
                id: "Europe/London".into(),
                country: "GB".into(),
                name: "London".into(),
            }],
            ..Default::default()
        };
        assert!(zones(&list));
        list.timezones.push(list.timezones[0].clone());
        assert!(!zones(&list));
        list.timezones[1].id = "Europe/../Paris".into();
        assert!(!zones(&list));
    }
}
