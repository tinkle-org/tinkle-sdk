use super::*;
use sha2::{Digest, Sha256};

pub struct Draft {
    pub basis: String,
    pub snapshot: Snapshot,
}

pub enum DraftChange {
    Stage {
        handles: Vec<String>,
        preparations: Vec<String>,
    },
    Remove {
        handle: String,
    },
    Submit {
        order: Vec<String>,
        caption: Option<String>,
        audience: p::SocialAudience,
        also_post: bool,
    },
    Retry,
}

impl Slot {
    // A revision alone cannot distinguish a substituted original or a recreated cache.
    fn basis(&self, owner: i64, kind: Kind, incarnation: u64, revision: i64) -> String {
        let digest = Sha256::new()
            .chain_update(owner.to_be_bytes())
            .chain_update([kind as u8])
            .chain_update(incarnation.to_be_bytes())
            .chain_update(revision.to_be_bytes())
            .chain_update(self.encode_to_vec())
            .finalize();
        format!("{digest:x}")
    }
}

impl Client {
    /// Read only the current slot. A pending command never schedules delivery.
    pub async fn local_publication_draft(&self, owner: i64, kind: Kind) -> Result<Draft, E> {
        let mut basis = String::new();
        let snapshot = Slot::publication(self, owner, kind, false, |slot, inc, rev| {
            basis = slot.basis(owner, kind, inc, rev);
            Ok(Command::Inspect)
        })
        .await?;
        Ok(Draft { basis, snapshot })
    }

    /// Apply intent to the displayed draft, not whatever now occupies its slot.
    pub async fn change_publication_draft(
        &self,
        owner: i64,
        kind: Kind,
        basis: String,
        change: DraftChange,
    ) -> Result<Snapshot, E> {
        let caller = self.own_dialog_scope(owner).await?;
        let command = match change {
            DraftChange::Stage {
                handles,
                preparations,
            } => {
                if handles.len() != preparations.len()
                    || !(1..=kind.limit()).contains(&handles.len())
                {
                    return Err(E::InvalidRequest);
                }
                let scope = Scope::capture(&caller).await?;
                let sources =
                    crate::sending::Sending::prepared_sources(&scope, preparations).await?;
                scope.check()?;
                Command::Stage(
                    handles
                        .into_iter()
                        .zip(sources)
                        .map(|(handle, source)| Item::prepared(handle, source))
                        .collect::<Result<_, _>>()?,
                )
            }
            DraftChange::Remove { handle } => Command::Remove(handle),
            DraftChange::Submit {
                order,
                caption,
                audience,
                also_post,
            } => {
                if audience.encoded_len() > UNARY_REQUEST_LIMIT {
                    return Err(E::InvalidRequest);
                }
                Command::Submit {
                    order,
                    caption,
                    audience,
                    also_post,
                }
            }
            DraftChange::Retry => Command::Retry,
        };
        Slot::publication(&caller, owner, kind, true, move |slot, inc, rev| {
            if slot.basis(owner, kind, inc, rev) != basis {
                return Err(E::Conflict);
            }
            match &command {
                Command::Retry if slot.original.is_none() => Err(E::NotFound),
                Command::Remove(handle) if !slot.items.iter().any(|i| &i.handle == handle) => {
                    Err(E::NotFound)
                }
                _ => Ok(command),
            }
        })
        .await
    }
}
