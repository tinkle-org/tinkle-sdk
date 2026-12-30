use super::*;

impl Position {
    /// A matching typed dialog and chat from a new discovery read can route
    /// the blocked page. Keep the negative fence until exact basic readback.
    #[doc(hidden)]
    pub fn record_room_routes(
        &mut self,
        db: &Storage,
        routes: BTreeMap<i64, i32>,
        current: impl FnOnce() -> bool,
    ) -> Result<(), StorageError> {
        let mut conn = db.lock()?;
        let tx = conn.transaction_with_behavior(rusqlite::TransactionBehavior::Immediate)?;
        self.check_owner(&tx)?;
        let p = &self.pass.principal;
        if self.checkpoint().is_none() || Storage::dialog_scope_tx(&tx, p)? != self.proof {
            return Err(CacheScopeChanged);
        }
        let batch = self.rooms.as_mut().ok_or(CacheScopeChanged)?;
        for (&id, &kind) in &routes {
            if !batch.required.contains(&(id, Scope::Basic))
                || batch.required.contains(&(id, Scope::Removed))
                || batch.routes.contains_key(&id)
                || !(1..=3).contains(&kind)
                || tx.execute(
                    "UPDATE recipient_rooms_v1 SET route=?4 WHERE principal=?1 AND deployment=?2 AND room=?3
                     AND route IS NULL AND hidden=1 AND NOT EXISTS(SELECT 1 FROM conversation_quarantine
                     WHERE principal=?1 AND target='target:room:'||?3)",
                    params![p,self.deployment,id,kind],
                )? != 1
            {
                return Err(CacheScopeChanged);
            }
            tx.execute(
                "INSERT OR IGNORE INTO recipient_room_watches_v1 VALUES(?,?,?,1,zeroblob(32),NULL)",
                params![p, self.deployment, id],
            )?;
        }
        if !current() {
            return Err(CacheScopeChanged);
        }
        tx.commit()?;
        batch.routes.extend(routes);
        Ok(())
    }

    /// Read one exact committed projection. Neither an absent row nor an empty
    /// collection is evidence of authority.
    #[doc(hidden)]
    pub fn room_observation(
        &self,
        db: &Storage,
        room: i64,
        scope: Scope,
    ) -> Result<Option<(i32, Vec<u8>)>, StorageError> {
        let mut conn = db.lock()?;
        let tx = conn.transaction()?;
        self.check_owner(&tx)?;
        if self.checkpoint().is_none()
            || !tx.table_exists(None, "recipient_room_values_v1")?
            || hidden(&tx, &self.pass.principal, room)?
        {
            return Ok(None);
        }
        if Storage::dialog_scope_tx(&tx, &self.pass.principal)? != self.proof {
            return Err(CacheScopeChanged);
        }
        let (domain, key) = scope.key();
        Ok(tx
            .query_row(
                "SELECT route,value FROM recipient_room_values_v1 JOIN recipient_rooms_v1
             USING(principal,deployment,room) WHERE principal=? AND deployment=? AND room=?
             AND domain=? AND selector=? AND hidden=0 AND EXISTS(
                 SELECT 1 FROM chats c WHERE c.principal=recipient_rooms_v1.principal AND c.chat_id=room)",
                params![self.pass.principal, self.deployment, room, domain, key],
                |row| Ok((row.get(0)?, row.get(1)?)),
            )
            .optional()?)
    }

    // Reserve all four list pages and one supporting basic per distinct room.
    // With the 64 KiB response cap this also bounds a turn to 2 MiB.
    fn selections(&self, tx: &Transaction<'_>) -> Result<(Vec<Selection>, bool), StorageError> {
        if !tx.table_exists(None, "recipient_room_rebuild_v1")? {
            return Ok((Vec::new(), false));
        }
        let mut stmt = tx.prepare(
            "SELECT room,route,domain,selector,subject FROM recipient_room_rebuild_v1 r
             WHERE principal=? AND deployment=? AND NOT EXISTS(
                SELECT 1 FROM recipient_room_scratch_v1 s WHERE s.principal=r.principal
                AND s.deployment=r.deployment AND s.room=r.room AND s.domain=r.domain AND s.selector=r.selector)
             ORDER BY room,domain,selector LIMIT 33",
        )?;
        let mut rows = stmt.query(params![self.pass.principal, self.deployment])?;
        let mut selected = Vec::new();
        let mut prior = None;
        let mut calls = 0;
        while let Some(row) = rows.next()? {
            let room = row.get(0)?;
            let route = row.get(1)?;
            let key = row.get(3)?;
            let scope = match row.get::<_, i32>(2)? {
                1 => Scope::Basic,
                2 => Scope::Members,
                3 => Scope::Permission(key),
                4 => Scope::Settings,
                5 if route != 1 => Scope::Requests,
                _ => return Err(CacheScopeChanged),
            };
            if room <= 0 || !(1..=3).contains(&route) || scope.key().1 != key {
                return Err(CacheScopeChanged);
            }
            calls += i32::from(prior != Some(room))
                + match scope {
                    Scope::Basic => 0,
                    Scope::Members | Scope::Requests => 4,
                    _ => 1,
                };
            if calls > 32 {
                return Ok((selected, true));
            }
            prior = Some(room);
            selected.push(Selection {
                room,
                route,
                scope,
                subject: row.get(4)?,
            });
        }
        Ok((selected, false))
    }

    /// True only if there is a nonfinal turn to run before scan completion.
    #[doc(hidden)]
    pub fn room_build_more(&self, db: &Storage) -> Result<bool, StorageError> {
        let mut conn = db.lock()?;
        let tx = conn.transaction()?;
        self.check_owner(&tx)?;
        if self.pending != Pending::Build {
            return Err(CacheScopeChanged);
        }
        Ok(self.selections(&tx)?.1)
    }

    /// Persist a bounded prefix without releasing any observation, watch,
    /// discovery obligation or checkpoint. A competing prefix must lose.
    #[doc(hidden)]
    pub fn save_room_progress(
        &self,
        db: &Storage,
        current: impl FnOnce() -> bool,
    ) -> Result<(), StorageError> {
        let mut conn = db.lock()?;
        let tx = conn.transaction_with_behavior(rusqlite::TransactionBehavior::Immediate)?;
        self.check_owner(&tx)?;
        self.check_discovery(&tx)?;
        let batch = self.rooms.as_ref().ok_or(CacheScopeChanged)?;
        let (selected, more) = self.selections(&tx)?;
        if self.pending != Pending::Build
            || !more
            || selected.is_empty()
            || batch.rebuild != selected
            || Storage::dialog_scope_tx(&tx, &self.pass.principal)? != self.proof
        {
            return Err(CacheScopeChanged);
        }
        batch.save(&tx, self)?;
        if !current() {
            return Err(CacheScopeChanged);
        }
        tx.commit()?;
        Ok(())
    }

    /// Capture this installation's held selectors, including withdrawn observations.
    #[doc(hidden)]
    pub fn room_rebuild_scopes(
        &mut self,
        db: &Storage,
        pass: &Pass,
        deployment: &str,
        classify: fn(i64, &[u8]) -> Option<i32>,
    ) -> Result<Vec<Selection>, StorageError> {
        let mut conn = db.lock()?;
        let tx = conn.transaction()?;
        self.check_owner(&tx)?;
        if self.pending != Pending::Build
            || self.rooms.is_some()
            || &self.pass != pass
            || self.deployment != deployment
            || Storage::dialog_scope_tx(&tx, &pass.principal)? != self.proof
        {
            return Err(CacheScopeChanged);
        }
        self.check_discovery(&tx)?;
        let (selected, _) = self.selections(&tx)?;
        if !selected.is_empty() {
            let mut batch = Batch::default();
            for s in &selected {
                if batch
                    .routes
                    .insert(s.room, s.route)
                    .is_some_and(|k| k != s.route)
                {
                    return Err(CacheScopeChanged);
                }
                if batch.required.insert((s.room, Scope::Basic)) {
                    let discovered: Option<Vec<u8>> = tx.query_row(
                        "SELECT substr(proto,1,65537) FROM chats WHERE principal=? AND chat_id=?",
                        params![pass.principal, s.room], |row| row.get(0),
                    ).optional()?;
                    if discovered.is_some_and(|bytes| classify(s.room, &bytes) != Some(s.route)) {
                        return Err(CacheScopeChanged);
                    }
                }
                batch.required.insert((s.room, s.scope));
            }
            batch.rebuild.clone_from(&selected);
            self.rooms = Some(Box::new(batch));
        }
        Ok(selected)
    }

    /// A scoped list refusal settles without publishing an empty collection.
    #[doc(hidden)]
    pub fn withhold_room_list(&mut self, room: i64, scope: Scope) -> Result<(), StorageError> {
        let batch = self.rooms.as_mut().ok_or(CacheScopeChanged)?;
        let key = (room, scope);
        if !matches!(scope, Scope::Members | Scope::Requests)
            || !batch.required.contains(&key)
            || batch.facts.contains_key(&key)
            || !batch.withheld.insert(key)
        {
            return Err(CacheScopeChanged);
        }
        Ok(())
    }

    /// Publish and release the exact reset set atomically with scan completion.
    pub(in crate::updates) fn finish_room_build(
        &self,
        tx: &Transaction<'_>,
    ) -> Result<(), StorageError> {
        let (selected, more) = self.selections(tx)?;
        if more {
            return Err(CacheScopeChanged);
        }
        let Some(batch) = &self.rooms else {
            if !selected.is_empty() || (tx.table_exists(None, "recipient_room_rebuild_v1")? &&
                tx.query_row("SELECT EXISTS(SELECT 1 FROM recipient_room_rebuild_v1 WHERE principal=? AND deployment=?)",
                    params![self.pass.principal, self.deployment], |r| r.get::<_, bool>(0))?) {
                return Err(CacheScopeChanged);
            }
            return Ok(());
        };
        if batch.rebuild != selected || selected.is_empty() {
            return Err(CacheScopeChanged);
        }
        let p = &self.pass.principal;
        let d = &self.deployment;
        batch.commit(tx, self)?;
        tx.execute(
            "DELETE FROM recipient_room_rebuild_v1 WHERE principal=? AND deployment=?",
            params![p, d],
        )?;
        Ok(())
    }
}

impl Batch {
    fn save(&self, tx: &Transaction<'_>, pos: &Position) -> Result<(), StorageError> {
        let p = &pos.pass.principal;
        let d = &pos.deployment;
        for (&room, &route) in &self.routes {
            let fenced: bool = tx.query_row(
                "SELECT EXISTS(SELECT 1 FROM recipient_rooms_v1 WHERE principal=?1 AND deployment=?2
                 AND room=?3 AND route=?4 AND hidden=1)
                 AND NOT EXISTS(SELECT 1 FROM chats WHERE principal=?1 AND chat_id=?3)
                 AND NOT EXISTS(SELECT 1 FROM entity_files WHERE principal=?1 AND kind='chat' AND entity_id=?3)",
                params![p, d, room, route],
                |row| row.get(0),
            )?;
            if !fenced {
                return Err(CacheScopeChanged);
            }
        }
        for &(room, scope) in &self.required {
            let (domain, selector) = scope.key();
            let fact = self.facts.get(&(room, scope));
            if fact.is_none() && !self.withheld.contains(&(room, scope)) {
                return Err(CacheScopeChanged);
            }
            tx.execute(
                "INSERT INTO recipient_room_scratch_v1 VALUES(?,?,?,?,?,?,?,?,?)
                 ON CONFLICT DO UPDATE SET digest=excluded.digest,items=excluded.items,
                 value=excluded.value,chat=excluded.chat WHERE excluded.domain=1",
                params![
                    p,
                    d,
                    room,
                    domain,
                    selector,
                    fact.map(|v| v.digest),
                    fact.map(|v| v.items),
                    fact.map(|v| &v.value),
                    fact.and_then(|v| v.chat.as_ref()).map(|r| &r.proto)
                ],
            )?;
        }
        Ok(())
    }

    /// Nothing in scratch is visible until all selected reads (including
    /// explicit refusals) and every supporting basic are present together.
    pub(super) fn publish_build(
        &self,
        tx: &Transaction<'_>,
        pos: &Position,
    ) -> Result<(), StorageError> {
        self.save(tx, pos)?;
        let p = &pos.pass.principal;
        let d = &pos.deployment;
        let missing: bool = tx.query_row(
            "SELECT EXISTS(SELECT 1 FROM recipient_room_rebuild_v1 r
             LEFT JOIN recipient_rooms_v1 f USING(principal,deployment,room)
             LEFT JOIN recipient_room_scratch_v1 s USING(principal,deployment,room,domain,selector)
             WHERE r.principal=?1 AND r.deployment=?2 AND
             (s.room IS NULL OR f.hidden IS NOT 1 OR f.route IS NOT r.route
              OR NOT EXISTS(SELECT 1 FROM recipient_room_scratch_v1 b
                 WHERE b.principal=?1 AND b.deployment=?2 AND b.room=r.room AND b.domain=1)
              OR EXISTS(SELECT 1 FROM conversation_quarantine q
                 WHERE q.principal=?1 AND q.target='target:room:'||r.room)))",
            params![p, d],
            |row| row.get(0),
        )?;
        if missing {
            return Err(CacheScopeChanged);
        }
        tx.execute(
            "UPDATE recipient_rooms_v1 SET hidden=0 WHERE principal=?1 AND deployment=?2 AND room IN
             (SELECT room FROM recipient_room_rebuild_v1 WHERE principal=?1 AND deployment=?2)",
            params![p,d],
        )?;
        // Stream one row at a time; the original hydration writer still owns
        // provenance. Never publish a scratch row after its watch was removed.
        let mut stmt = tx.prepare(
            "SELECT room,chat FROM recipient_room_scratch_v1 b WHERE principal=?1 AND deployment=?2 AND domain=1
             AND EXISTS(SELECT 1 FROM recipient_room_rebuild_v1 r WHERE r.principal=?1 AND r.deployment=?2 AND r.room=b.room)",
        )?;
        let mut rows = stmt.query(params![p, d])?;
        while let Some(row) = rows.next()? {
            let chat_id = row.get(0)?;
            if hidden(tx,p,chat_id)? || tx.query_row(
                "SELECT EXISTS(SELECT 1 FROM chats WHERE principal=?1 AND chat_id=?2)
                 OR EXISTS(SELECT 1 FROM entity_files WHERE principal=?1 AND kind='chat' AND entity_id=?2)",
                params![p,chat_id], |r| r.get::<_,bool>(0))? {
                return Err(CacheScopeChanged);
            }
            let mut ops = CacheOps::default();
            ops.chats.push(ChatRow {
                chat_id,
                proto: row.get(1)?,
            });
            Storage::hydrate_entity_snapshot_tx(tx, p, &ops)?;
        }
        tx.execute(
            "INSERT INTO recipient_room_reads_v1 SELECT principal,deployment,room,domain,selector,digest,items
             FROM recipient_room_rebuild_v1 JOIN recipient_room_scratch_v1 USING(principal,deployment,room,domain,selector)
             WHERE principal=? AND deployment=? AND value IS NOT NULL",
            params![p,d],
        )?;
        tx.execute(
            "INSERT INTO recipient_room_values_v1 SELECT principal,deployment,room,domain,selector,subject,value
             FROM recipient_room_rebuild_v1 JOIN recipient_room_scratch_v1 USING(principal,deployment,room,domain,selector)
             WHERE principal=? AND deployment=? AND value IS NOT NULL",
            params![p,d],
        )?;
        tx.execute(
            "DELETE FROM recipient_room_scratch_v1 WHERE principal=? AND deployment=?",
            params![p, d],
        )?;
        Ok(())
    }
}
