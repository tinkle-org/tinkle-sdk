use super::*;
use crate::SensitiveContentOutcome;

// An empty reply update list is omission, unlike an empty coordinator batch.
fn reply_invalidations(owner: i64, updates: &[p::Update], values: &[Value]) -> BTreeSet<u8> {
    if updates.is_empty() {
        return BTreeSet::new();
    }
    let mut slots = affected(owner, updates);
    // A single receipt cannot settle a domain-wide withdrawal, including
    // malformed scope hints that affected() treats as a complete refresh.
    let refresh_all_categories =
        values.len() == 1 && NOTIFICATIONS.iter().all(|s| slots.contains(s));
    if updates.len() <= 4096
        && !updates
            .iter()
            .any(|u| matches!(u.change, None | Some(Change::ReconciliationRequired(_))))
    {
        for value in values {
            if !refresh_all_categories || !NOTIFICATIONS.contains(&value.slot) {
                slots.remove(&value.slot);
            }
        }
    }
    slots
}

impl Scope {
    async fn command<T: Message + Default>(
        &self,
        method: &str,
        request: impl Message,
    ) -> Result<T, TinkleError> {
        self.check().await?;
        let result = self
            .client
            .call_raw(method, request.encode_to_vec(), 10000)
            .await
            .map_err(sanitized);
        let bytes = result?;
        let reply = crate::service_catalog::mutation_response::validate(method, &bytes)
            .and_then(|()| decode_response(method, &bytes));
        if reply.is_err() {
            let _ = Box::pin(unusable_reply(&self.client, self.owner)).await;
        }
        reply
    }

    // A durable miss precedes dispatch. Cancellation or an ambiguous reply leaves
    // a read obligation, never a replayable mutation. Overlapping hints win CAS.
    async fn finish(
        &mut self,
        values: Vec<Value>,
        updates: &[p::Update],
    ) -> Result<(), TinkleError> {
        if updates.is_empty() {
            return self.commit(values).await;
        }
        let extra = reply_invalidations(self.owner, updates, &values);
        if values.iter().any(|v| extra.contains(&v.slot)) {
            return self.check().await;
        }
        self.check().await?;
        let snapshot = self.snapshot.clone();
        let generation = self.generation.clone().ok_or_else(retired)?;
        let has_extra = !extra.is_empty();
        let applied = self
            .client
            .cloud_db(move |db| {
                match db.apply_preferences(&snapshot, &generation, &values, &[]) {
                    Err(tinkle_sdk_storage::StorageError::CacheScopeChanged) if has_extra => {
                        // Sibling negatives already belong to the retained writer.
                        Ok(false)
                    }
                    result => result.map(|()| true),
                }
            })
            .await?;
        self.check().await?;
        if !applied {
            return Err(retired());
        }
        Ok(())
    }

    async fn accept<T>(
        &mut self,
        updates: &[p::Update],
        result: Result<(T, Vec<Value>), TinkleError>,
    ) -> Result<T, TinkleError> {
        let values = match &result {
            Ok((_, values)) => values.as_slice(),
            Err(_) => &[],
        };
        let slots = reply_invalidations(self.owner, updates, values);
        retain_reply_hints(&self.client, self.owner, updates, &slots)?;
        let _ = reply_general_hints(&self.client, updates).await;
        reply_negatives_ready(&self.client, self.owner).await?;
        match result {
            Ok((response, values)) => {
                self.finish(values, updates).await?;
                Ok(response)
            }
            Err(error) => Err(error),
        }
    }

    async fn begin_change(&mut self, slots: Vec<u8>) -> Result<(), TinkleError> {
        self.check().await?;
        let snapshot = self.snapshot.clone();
        self.snapshot = Arc::new(
            self.client
                .cloud_db(move |db| db.begin_preference_change(&snapshot, &slots))
                .await?,
        );
        self.check().await
    }
}

impl Account<'_> {
    /// Omitted fields stay untouched. An explicit empty sound selects the default.
    pub async fn change_notification_preference(
        &self,
        owner: i64,
        category: NotificationCategory,
        patch: NotificationPatch,
    ) -> Result<NotificationPreference, TinkleError> {
        patch.validate()?;
        let _flight = Flight::reserve(self.client)?;
        let mut scope = Scope::capture(self.client, owner, true).await?;
        let _producer = scope.client.account_producer()?;
        let slot = 6 + category as u8;
        scope.begin_change(vec![slot]).await?;
        let reply: p::UpdateNotificationSettingResponse = scope
            .command(
                rpc::UPDATE_NOTIFICATION_SETTING,
                p::UpdateNotificationSettingRequest {
                    scope: category as i32,
                    enabled: patch.enabled,
                    preview: patch.preview,
                    sound: patch.sound.clone(),
                },
            )
            .await?;
        let result = reply
            .setting
            .filter(|r| patch.matches(r))
            .ok_or_else(invalid)
            .and_then(|row| {
                let value = encoded(slot, &row);
                Ok((notification(row, category)?, vec![value]))
            });
        scope.accept(&reply.updates, result).await
    }

    pub async fn reset_notification_preferences(&self, owner: i64) -> Result<(), TinkleError> {
        let _flight = Flight::reserve(self.client)?;
        let mut scope = Scope::capture(self.client, owner, true).await?;
        let _producer = scope.client.account_producer()?;
        scope.begin_change(NOTIFICATIONS.to_vec()).await?;
        let reply: p::ResetNotificationSettingsResponse = scope
            .command(
                rpc::RESET_NOTIFICATION_SETTINGS,
                p::ResetNotificationSettingsRequest {},
            )
            .await?;
        scope
            .accept(
                &reply.updates,
                reset_notifications(reply.settings).map(|values| ((), values)),
            )
            .await
    }

    /// None preserves exceptions from a fresh owner read. Some(empty) explicitly removes them.
    pub async fn change_privacy_preference(
        &self,
        owner: i64,
        topic: PrivacyTopic,
        audience: PrivacyAudience,
        exceptions: Option<Vec<PrivacyException>>,
    ) -> Result<PrivacyPreference, TinkleError> {
        let _flight = Flight::reserve(self.client)?;
        let mut scope = Scope::capture(self.client, owner, true).await?;
        let _producer = scope.client.account_producer()?;
        let kind = topic as i32;
        let slot = topic as u8;
        let exceptions = match exceptions {
            Some(v) => v,
            None => {
                // A denial retires authorization before call returns. Withdraw now,
                // while the original generation can still commit the repair demand.
                scope.begin_change(vec![slot]).await?;
                let reply: p::GetPrivacyResponse = scope
                    .call(rpc::GET_PRIVACY, p::GetPrivacyRequest { kind })
                    .await?;
                privacy(owner, topic, reply.setting.ok_or_else(invalid)?)?.exceptions
            }
        };
        let mut wanted = PrivacyPreference {
            topic,
            audience,
            exceptions,
        };
        wanted
            .validate(owner)
            .map_err(|_| TinkleError::Configuration("invalid privacy exceptions".into()))?;
        // Fence invalidations during the preservation read, including a second miss.
        scope.begin_change(vec![slot]).await?;
        let reply: p::SetPrivacyResponse = scope
            .command(
                rpc::SET_PRIVACY,
                p::SetPrivacyRequest {
                    kind,
                    allow_value: audience as i32,
                    rules: wanted
                        .exceptions
                        .iter()
                        .map(|e| p::PrivacyRuleInput {
                            target_id: e.user_id,
                            action: e.decision as i32,
                        })
                        .collect(),
                },
            )
            .await?;
        let result = reply.setting.ok_or_else(invalid).and_then(|row| {
            let result = privacy(owner, topic, row)?;
            if result != wanted {
                return Err(invalid());
            }
            let value = encoded(slot, &result.setting());
            Ok((result, vec![value]))
        });
        scope.accept(&reply.updates, result).await
    }

    /// Reuse the single-toggle coordinator; even successful recovery is only an observation.
    pub async fn change_sensitive_content(
        &self,
        owner: i64,
        desired: SensitiveContentPreference,
    ) -> Result<SensitiveContentOutcome, TinkleError> {
        let _flight = Flight::reserve(self.client)?;
        let mut scope = Scope::capture(self.client, owner, true).await?;
        let _producer = scope.client.account_producer()?;
        scope.begin_change(vec![CONTENT]).await?;
        let result = scope
            .client
            .account()
            .set_sensitive_content_once(owner, desired)
            .await
            .map_err(sanitized)?;
        match result {
            // A recovery read supplies preference state, never confirmation of the toggle.
            SensitiveContentOutcome::Unconfirmed {
                observed: Some(state),
            } => scope.commit(vec![content(state)]).await?,
            SensitiveContentOutcome::Unconfirmed { observed: None } => scope.check().await?,
            SensitiveContentOutcome::Confirmed | SensitiveContentOutcome::AlreadySet => {
                scope.commit(vec![content(desired)]).await?
            }
        }
        Ok(result)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    #[test]
    fn reply_omission_scope_all_and_unusable_results_are_distinct() {
        let values = [encoded(
            7,
            &p::NotificationSetting {
                scope: 1,
                ..Default::default()
            },
        )];
        let hint = |scopes| p::Update {
            change: Some(Change::NotificationSettingsChanged(
                p::NotificationSettingsChanged { scopes },
            )),
        };
        assert!(reply_invalidations(1, &[], &values).is_empty());
        assert!(reply_invalidations(1, &[hint(vec![1])], &values).is_empty());
        assert_eq!(
            reply_invalidations(1, &[hint(vec![])], &values),
            BTreeSet::from(NOTIFICATIONS)
        );
        assert_eq!(
            reply_invalidations(1, &[hint(vec![1, 2]), hint(vec![2])], &values),
            BTreeSet::from([8])
        );
        assert_eq!(
            reply_invalidations(1, &[hint(vec![])], &[]),
            BTreeSet::from(NOTIFICATIONS)
        );
        assert_eq!(
            reply_invalidations(1, &[p::Update::default()], &values).len(),
            12
        );
    }
}
