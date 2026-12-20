use super::{p, Attempt, Client, E};
use crate::chats::engagement::{active, rejected, Subject};
use tinkle_sdk_storage::updates::{EngagementRead, ReactionIntent};

// The compatibility command has no local subject and therefore no body transaction.
pub(super) async fn queue_saved_choices(attempt: &Attempt) -> Result<(), E> {
    let deployment = attempt.caller.recipient_deployment().await?;
    attempt
        .scope
        .store(move |db, principal, _| {
            db.capture_dialog_scope(principal)?
                .queue_engagement(db, &deployment, true, &[])
        })
        .await
}

pub(crate) async fn replace(
    chat: &crate::chats::Chat,
    client: &Client,
    owner: i64,
    subject: Subject,
    request: p::SendReactionRequest,
) -> Result<(), E> {
    let slot = format!("reaction/{}/{}", subject.key, request.message_id);
    let (attempt, frozen) = Attempt::prepare(client, owner, slot, |id| p::SendReactionRequest {
        operation_id: id.into(),
        ..request.clone()
    })
    .await?;
    subject.check(&attempt.caller, &attempt.scope)?;
    let repair = chat
        .reserve_engagement(
            &attempt.caller,
            &subject,
            EngagementRead::Reactions {
                recents: request.save_to_recents == Some(true),
            },
        )
        .await?;
    let result = async {
        subject.check(&attempt.caller, &attempt.scope)?;
        let reply = attempt
            .caller
            .messages()
            .send_reaction(frozen)
            .await
            .map_err(rejected)?
            .message
            .ok_or(E::Conflict)?;
        let ops = subject.reply_ops(owner, &reply)?;
        let chosen: Vec<_> = reply
            .reactions
            .as_ref()
            .ok_or(E::Conflict)?
            .results
            .iter()
            .filter(|r| r.chosen)
            .filter_map(|r| r.reaction.as_ref())
            .collect();
        if chosen.len() != request.reactions.len()
            || chosen.iter().any(|c| !request.reactions.contains(c))
        {
            return Err(E::Conflict);
        }
        let deployment = if request.save_to_recents == Some(true) {
            Some(attempt.caller.recipient_deployment().await?)
        } else {
            None
        };
        subject.check(&attempt.caller, &attempt.scope)?;
        attempt
            .scope
            .store(move |db, _, source| {
                subject.fence.commit_engagement(
                    db,
                    &ops,
                    Some(ReactionIntent {
                        source,
                        uuid: &attempt.uuid,
                        body: &attempt.body,
                        refresh_recents: deployment.as_deref(),
                    }),
                )
            })
            .await?;
        Ok(())
    }
    .await;
    repair.complete(result).await?;
    active(&attempt.caller)
}
