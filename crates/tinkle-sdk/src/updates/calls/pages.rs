//! Tokens are opaque and ephemeral. Only the normalized, complete traversal
//! contributes to a digest, so a different page split cannot change a fact.
use super::*;
use crate::call_updates::Watch;

#[derive(Default)]
pub(super) struct Traversal {
    tokens: BTreeSet<String>,
}

impl Traversal {
    pub(super) fn complete(&mut self, count: usize, next: &str) -> Result<bool, TinkleError> {
        if count > 100 || count == 0 && (!next.is_empty() || !self.tokens.is_empty()) {
            return Err(invalid());
        }
        if next.is_empty() {
            return Ok(true);
        }
        if next.len() > 1024 || self.tokens.len() >= 9 || !self.tokens.insert(next.to_owned()) {
            return Err(invalid());
        }
        Ok(false)
    }
}

impl Reader<'_> {
    pub(super) async fn roster_pages(
        &mut self,
        call: &p::GroupCall,
        guards: &[Watch],
    ) -> Result<p::ListGroupCallParticipantsResponse, TinkleError> {
        if call.participant_count > 1000 {
            return Err(invalid());
        }
        let mut request = p::ListGroupCallParticipantsRequest {
            group_call_id: call.group_call_id,
            page_size: 100,
            page_token: String::new(),
        };
        let mut all = p::ListGroupCallParticipantsResponse {
            participants_revision: call.participants_revision,
            ..Default::default()
        };
        let mut traversal = Traversal::default();
        loop {
            for guard in guards {
                guard.check()?;
            }
            let page: p::ListGroupCallParticipantsResponse = self
                .read(rpc::LIST_GROUP_CALL_PARTICIPANTS, &request)
                .await?;
            let done = traversal.complete(page.participants.len(), &page.next_page_token)?;
            if page.participants_revision != call.participants_revision
                || !done
                    && all.participants.len() + page.participants.len()
                        >= call.participant_count as usize
            {
                return Err(invalid());
            }
            all.participants.extend(page.participants);
            if done {
                for guard in guards {
                    guard.check()?;
                }
                return Ok(all);
            }
            request.page_token = page.next_page_token;
        }
    }

    pub(super) async fn inbox_pages(
        &mut self,
        guards: &[Watch],
    ) -> Result<p::ListGroupCallInvitationsResponse, TinkleError> {
        let mut request = p::ListGroupCallInvitationsRequest {
            page_size: 100,
            page_token: String::new(),
        };
        let mut all = p::ListGroupCallInvitationsResponse::default();
        let mut traversal = Traversal::default();
        loop {
            for guard in guards {
                guard.check()?;
            }
            let page: p::ListGroupCallInvitationsResponse = self
                .read(rpc::LIST_GROUP_CALL_INVITATIONS, &request)
                .await?;
            let done = traversal.complete(page.invitations.len(), &page.next_page_token)?;
            if page.revision == 0 || all.revision != 0 && page.revision != all.revision {
                return Err(invalid());
            }
            all.revision = page.revision;
            all.invitations.extend(page.invitations);
            if done {
                for guard in guards {
                    guard.check()?;
                }
                return Ok(all);
            }
            request.page_token = page.next_page_token;
        }
    }
}
