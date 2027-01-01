//! Local-only adoption. A retained request is not evidence of which enrollment wrote it.
use super::*;

pub struct RetainedUpload<'a> {
    pub database: &'a str,
    pub job_id: &'a str,
    pub proof: &'a str,
    pub upload_id: Option<&'a str>,
    pub file_id: Option<i64>,
    pub facts: &'a Measurement,
}

impl Storage {
    /// Move an exact unscoped upload into its independently authenticated namespace.
    /// Rotate the checkpoint token so an earlier worker cannot publish after handoff.
    pub fn adopt_upload(&self, principal: &str, old: RetainedUpload<'_>) -> Result<(), Error> {
        crate::check_file_scope(&old.facts.deployment)?;
        let mut conn = self.lock()?;
        let tx = conn.transaction_with_behavior(TransactionBehavior::Immediate)?;
        check(&tx, principal, old.facts.incarnation)?;
        if Self::authored_database_id(&tx)? != old.database {
            return Err(Error::CacheScopeChanged);
        }
        let id = old.job_id;
        let current = transfer_intent::read(&tx, principal, id)?.ok_or(Error::IntentConflict)?;
        let job = &current.job;
        if !id.starts_with("upload:")
            || job.kind != "upload"
            || !job.temp_path.is_empty()
            || job.session_json != old.proof
            || old.facts.representation.is_some()
            || old.file_id.is_some_and(|file| file <= 0)
            || old.upload_id.is_some_and(str::is_empty)
            || old.file_id.unwrap_or_default() != job.file_id
            || (job.state == "complete") != old.file_id.is_some()
            || !matches!(
                job.state.as_str(),
                "begin" | "active" | "completing" | "complete"
            )
        {
            return Err(Error::IntentConflict);
        }
        let geometry = tx.query_row(
            "SELECT n.upload_id,n.part_size,n.incarnation=i.incarnation
             FROM file_upload_negotiations_v1 n JOIN file_transfer_intents_v1 i USING(principal,job_id)
             WHERE principal=?1 AND job_id=?2",
            params![principal,id], |r| Ok((r.get::<_,String>(0)?,r.get::<_,i64>(1)?,r.get::<_,bool>(2)?))
        ).optional()?;
        if geometry.as_ref().is_some_and(|(remote, part, same)| {
            !same || !(1..=1_048_576).contains(part) || old.upload_id != Some(remote.as_str())
        }) || (matches!(job.state.as_str(), "active" | "completing") && geometry.is_none())
            || (!job.upload_id.is_empty() && old.upload_id != Some(job.upload_id.as_str()))
            || (job.upload_id.is_empty() && geometry.is_none() && old.upload_id.is_some())
        {
            return Err(Error::IntentConflict);
        }
        let registered: bool = tx.query_row(
            "SELECT EXISTS(SELECT 1 FROM media_transfers_v1 WHERE principal=? AND job_id=?)",
            params![principal, id],
            |r| r.get(0),
        )?;
        if registered {
            if job.file_scope != old.facts.deployment {
                return Err(Error::IntentConflict);
            }
            old.facts.record(&tx, principal, job)?;
            return Ok(());
        }
        // Replace the intent and its negotiation in a single transaction, leaving
        // ordinary checkpoint writes subject to the immutable-scope trigger.
        if !job.file_scope.is_empty() || current.revision >= i64::MAX as u64
            || tx.execute(
                "DELETE FROM file_transfer_intents_v1 WHERE principal=? AND job_id=? AND proof=?
                 AND revision=? AND writing_revision IS NULL",
                params![principal,id,old.proof,current.revision])? != 1
            || tx.execute(
                "UPDATE file_transfers SET file_scope=? WHERE principal=? AND job_id=? AND file_scope=''",
                params![old.facts.deployment,principal,id])? != 1
        {
            return Err(Error::IntentConflict);
        }
        tx.execute(
            "INSERT INTO file_transfer_intents_v1(principal,job_id,proof,revision) VALUES(?,?,?,?)",
            params![principal, id, old.proof, current.revision + 1],
        )?;
        if let Some((remote, part, _)) = geometry {
            tx.execute("INSERT INTO file_upload_negotiations_v1(principal,job_id,incarnation,upload_id,part_size)
                SELECT principal,job_id,incarnation,?3,?4 FROM file_transfer_intents_v1
                WHERE principal=?1 AND job_id=?2",params![principal,id,remote,part])?;
        }
        old.facts.record(&tx, principal, job)?;
        // Old offsets are diagnostic part counts, not confirmed byte ranges.
        if job.state == "complete" {
            tx.execute(
                "UPDATE media_transfers_v1 SET confirmed=total WHERE principal=? AND job_id=?",
                params![principal, id],
            )?;
        }
        tx.commit()?;
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn adoption_rejects_nul_without_rotating_the_checkpoint() {
        let db = Storage::open_in_memory().unwrap();
        let principal = "user:42";
        let database = db.authored_cache_identity().unwrap();
        let job = FileTransferJob {
            job_id: "upload:work".into(),
            kind: "upload".into(),
            file_scope: String::new(),
            file_id: 0,
            upload_id: String::new(),
            state: "begin".into(),
            session_json: "original".into(),
            temp_path: String::new(),
            resume_offset: 0,
            updated_at: 1,
        };
        let original = db
            .create_or_compare_file_transfer_intent(principal, &job, &job.session_json)
            .unwrap();
        let mut facts = Measurement {
            deployment: "east\0west".into(),
            incarnation: 0,
            total: 7,
            digest: [1; 32],
            representation: None,
        };
        let adopt = |facts: &Measurement| {
            db.adopt_upload(
                principal,
                RetainedUpload {
                    database: &database,
                    job_id: &job.job_id,
                    proof: &job.session_json,
                    upload_id: None,
                    file_id: None,
                    facts,
                },
            )
        };
        assert!(matches!(adopt(&facts), Err(Error::InvalidInput(_))));
        let unchanged = db
            .file_transfer_intent(principal, &job.job_id)
            .unwrap()
            .unwrap();
        assert!(unchanged.job.file_scope.is_empty());
        assert_eq!(unchanged.revision, original.revision);

        facts.deployment = "east".into();
        adopt(&facts).unwrap();
        let adopted = db
            .file_transfer_intent(principal, &job.job_id)
            .unwrap()
            .unwrap();
        assert_eq!(adopted.job.file_scope, facts.deployment);
        assert_eq!(adopted.revision, original.revision + 1);
    }
}
