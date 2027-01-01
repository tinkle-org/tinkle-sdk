//! Private full-description exchange. Losing the future after dispatch also
//! loses the sequence; only a replacement generation can start over.
use super::*;
use std::collections::HashMap;

#[derive(Clone, PartialEq, Eq, Hash)]
pub struct Stream {
    pub participant_id: i64,
    pub source: i32,
    pub presentation_id: String,
}

#[derive(Clone, PartialEq, Eq)]
pub struct Track {
    pub mid: String,
    pub stream: Stream,
}
pub struct Answer {
    pub description: String,
    pub accepted: Vec<Track>,
}

#[derive(Default)]
pub(super) struct Exchange {
    offers: u64,
    reports: u64,
    lost: bool,
    bindings: HashMap<String, Stream>,
    accepted: Vec<Track>,
    policy: Option<Watch>,
    planned: Option<(Vec<Stream>, Watch)>,
}

fn sections(
    sdp: &str,
    tracks: &[Track],
    me: i64,
    offer: bool,
) -> Result<Vec<(String, String)>, TinkleError> {
    if sdp.len() > 262144
        || sdp.contains('\0')
        || sdp.lines().next() != Some("v=0")
        || tracks.len() > 128
    {
        return Err(invalid());
    }
    let mut bundle = HashMap::new();
    let mut parts: Vec<Vec<&str>> = Vec::new();
    for line in sdp.lines() {
        if line.starts_with("m=") {
            if parts.len() == 128 {
                return Err(invalid());
            }
            parts.push(vec![line]);
        } else if let Some(group) = line.strip_prefix("a=group:BUNDLE ") {
            if !parts.is_empty() {
                return Err(invalid());
            }
            let master = group.split_ascii_whitespace().next().ok_or_else(invalid)?;
            for mid in group.split_ascii_whitespace() {
                if bundle.insert(mid, master).is_some() {
                    return Err(invalid());
                }
            }
        } else if let Some(part) = parts.last_mut() {
            part.push(line)
        } else if line.starts_with("a=candidate:") {
            return Err(invalid());
        }
    }
    let mut seen = HashSet::new();
    let mut mapped = HashSet::new();
    let mut transports = HashSet::new();
    let mut complete = HashSet::new();
    let mut layout = Vec::new();
    for part in parts {
        let header: Vec<_> = part[0].split_ascii_whitespace().collect();
        let mut mids = part.iter().filter_map(|s| s.strip_prefix("a=mid:"));
        let mid = mids.next().ok_or_else(invalid)?;
        if mids.next().is_some()
            || !crate::sending::direct::group_calls::mid(mid)
            || !seen.insert(mid)
            || header.len() < 4
            || !matches!(header[0], "m=audio" | "m=video")
        {
            return Err(invalid());
        }
        layout.push((mid.to_owned(), header[0].to_owned()));
        let mut gathered = false;
        for line in part.iter().filter(|s| s.starts_with("a=candidate:")) {
            let fields: Vec<_> = line.split_ascii_whitespace().collect();
            if fields.len() < 8 || fields[6] != "typ" || offer && fields[7] != "relay" {
                return Err(invalid());
            }
            gathered = true;
        }
        if header[1] == "0" && !part.contains(&"a=bundle-only") {
            continue;
        }
        let tag = bundle.get(mid).copied().unwrap_or(mid);
        transports.insert(tag);
        if mid == tag && gathered && part.contains(&"a=end-of-candidates") {
            complete.insert(tag);
        }
        let directions: Vec<_> = part
            .iter()
            .copied()
            .filter(|s| {
                matches!(
                    *s,
                    "a=sendonly" | "a=recvonly" | "a=inactive" | "a=sendrecv"
                )
            })
            .collect();
        if directions == ["a=inactive"] {
            continue;
        }
        let stream = &tracks
            .iter()
            .find(|t| t.mid == mid)
            .ok_or_else(invalid)?
            .stream;
        let direction = if (stream.participant_id == me) == offer {
            "a=sendonly"
        } else {
            "a=recvonly"
        };
        if directions != [direction]
            || (header[0] == "m=audio") != matches!(stream.source, 1 | 4)
            || !mapped.insert(stream)
        {
            return Err(invalid());
        }
    }
    if layout.is_empty()
        || mapped.len() != tracks.len()
        || !transports.is_subset(&complete)
        || bundle.keys().any(|m| !seen.contains(m))
    {
        return Err(invalid());
    }
    Ok(layout)
}

#[test]
fn gathered_bundle_allows_only_exact_active_answer_subset() {
    let offer = concat!(
        "v=0\r\na=group:BUNDLE a b\r\n",
        "m=audio 9 UDP/TLS/RTP/SAVPF 111\r\na=mid:a\r\na=sendonly\r\n",
        "a=candidate:1 1 UDP 1 192.0.2.1 9 typ relay\r\na=end-of-candidates\r\n",
        "m=video 9 UDP/TLS/RTP/SAVPF 96\r\na=mid:b\r\na=recvonly\r\n"
    );
    let tracks = [
        Track {
            mid: "a".into(),
            stream: Stream {
                participant_id: 7,
                source: 1,
                presentation_id: String::new(),
            },
        },
        Track {
            mid: "b".into(),
            stream: Stream {
                participant_id: 8,
                source: 2,
                presentation_id: String::new(),
            },
        },
    ];
    let layout = sections(offer, &tracks, 7, true).unwrap();
    let answer = offer
        .replace("recvonly", "inactive")
        .replace("sendonly", "recvonly");
    assert_eq!(sections(&answer, &tracks[..1], 7, false).unwrap(), layout);
    assert!(sections(&answer, &tracks, 7, false).is_err());
    for malformed in [
        offer.replace("a=end-of-candidates", ""),
        offer.replace("relay", "host"),
        offer.replace("a=mid:b", "a=mid:a"),
        offer.replace("recvonly", "sendonly"),
        offer.replace("BUNDLE a b", "BUNDLE a c"),
    ] {
        assert!(sections(&malformed, &tracks, 7, true).is_err());
    }
}

impl Endpoint {
    /// Provider input is explicit local intent only. Remote publications and
    /// share identities come from the authorized roster, never from the host.
    pub async fn media_plan(
        &self,
        microphone: bool,
        camera: bool,
        screen: bool,
    ) -> Result<Vec<Stream>, TinkleError> {
        let mut exchange = self.media.try_lock().map_err(|_| stale())?;
        exchange.planned = None;
        if exchange.lost {
            return Err(stale());
        }
        let (facts, policy) = self.policy().await?;
        let mut plan = Vec::new();
        for row in &facts.participants {
            for source in 1..=3 {
                let local = row.participant_id == self.session.participant_id;
                if local
                    && !match source {
                        1 => microphone,
                        2 => camera,
                        _ => screen,
                    }
                {
                    continue;
                }
                let stream = Stream {
                    participant_id: row.participant_id,
                    source,
                    presentation_id: if source == 3 {
                        self.presentations
                            .share_for(row.participant_id)
                            .unwrap_or_default()
                    } else {
                        String::new()
                    },
                };
                if self.authorized(&facts, &stream) {
                    plan.push(stream)
                } else if local {
                    return Err(stale());
                }
            }
        }
        policy.check()?;
        if plan.len() > 128 {
            return Err(invalid());
        }
        exchange.planned = Some((plan.clone(), policy));
        Ok(plan)
    }
    fn publisher(&self) -> p::call_presentation_endpoint::Endpoint {
        p::call_presentation_endpoint::Endpoint::Group(self.session.clone())
    }

    pub async fn list_presentations(
        &self,
    ) -> Result<Vec<crate::presentations::Share>, TinkleError> {
        let (facts, guard) = self.policy().await?;
        let rows = self
            .presentations
            .list(&self.c.client, self.publisher(), |s| {
                facts.video
                    && facts.presentation_allowed
                    && facts.participants.iter().any(|r| {
                        Some(r.participant_id) == s.participant_id
                            && r.user_id == s.presenter_user_id
                            && r.role >= 2
                            && r.restrictions.is_some_and(|b| !b.presentation_restricted)
                            && r.joined_at
                                .zip(s.started_at)
                                .is_some_and(|(a, b)| (a.seconds, a.nanos) <= (b.seconds, b.nanos))
                    })
            })
            .await?;
        guard.check()?;
        if !self.current() {
            return Err(stale());
        }
        Ok(rows)
    }
    pub async fn start_presentation(&self, consent: bool) -> Result<String, TinkleError> {
        if !consent {
            return Err(stale());
        }
        let (facts, guard) = self.policy().await?;
        if !facts.video
            || !facts.presentation_allowed
            || !facts.participants.iter().any(|r| {
                r.participant_id == self.session.participant_id
                    && r.role >= 2
                    && r.restrictions.is_some_and(|b| !b.presentation_restricted)
            })
        {
            return Err(stale());
        }
        let id = self
            .presentations
            .start(&self.c.client, self.publisher(), consent)
            .await?;
        guard.check()?;
        self.list_presentations().await?;
        if !self
            .presentations
            .permits(self.session.participant_id, &id, true)
        {
            return Err(stale());
        }
        Ok(id)
    }
    pub async fn stop_presentation(&self, id: String) -> Result<(), TinkleError> {
        if !self.current() {
            return Err(stale());
        }
        self.presentations
            .stop(&self.c.client, self.publisher(), id)
            .await
    }
    async fn policy(&self) -> Result<(Facts, Watch), TinkleError> {
        if !self.current() {
            return Err(stale());
        }
        let incoming = self.c.generation.call_visibility.watch(CallScope::Snapshot(
            self.session.group_call_id,
            0,
            0,
        ));
        let call = self.live().await.inspect_err(|_| self.retire())?;
        let watch = self.c.generation.call_visibility.watch_snapshot(&call);
        incoming.check()?;
        let result = self
            .c
            .facts(
                &[watch.clone(), self.watch.clone(), self.active.clone()],
                call,
                self.session.clone(),
            )
            .await;
        if result.is_err() {
            self.retire()
        }
        if !self.current() {
            return Err(stale());
        }
        let facts = result?;
        if !facts.video
            || !facts.presentation_allowed
            || !facts.participants.iter().any(|r| {
                r.participant_id == self.session.participant_id
                    && r.role >= 2
                    && r.restrictions.is_some_and(|b| !b.presentation_restricted)
            })
        {
            self.presentations.withhold();
        }
        Ok((facts, watch))
    }

    fn authorized(&self, f: &Facts, t: &Stream) -> bool {
        let Some(row) = f
            .participants
            .iter()
            .find(|r| r.participant_id == t.participant_id)
        else {
            return false;
        };
        let Some(bans) = row.restrictions else {
            return false;
        };
        let local = t.participant_id == self.session.participant_id;
        let m = row.media.unwrap_or_default();
        row.role >= 2
            && match t.source {
                1 => {
                    t.presentation_id.is_empty()
                        && !bans.microphone_restricted
                        && (local || m.microphone_enabled)
                }
                2 => {
                    t.presentation_id.is_empty()
                        && f.video
                        && !bans.camera_restricted
                        && (local || m.camera_enabled)
                }
                3 | 4 => {
                    f.video
                        && f.presentation_allowed
                        && !bans.presentation_restricted
                        && (local || m.presentation_enabled)
                        && self
                            .presentations
                            .permits(t.participant_id, &t.presentation_id, local)
                }
                _ => false,
            }
    }

    pub async fn negotiate(
        &self,
        offer: String,
        tracks: Vec<Track>,
    ) -> Result<Answer, TinkleError> {
        let _writer = self.c.writer()?;
        let mut exchange = self.media.try_lock().map_err(|_| stale())?;
        let me = self.session.participant_id;
        let layout = sections(&offer, &tracks, me, true)?;
        let (planned, permission) = exchange.planned.take().ok_or_else(stale)?;
        permission.check()?;
        if planned.len() != tracks.len() || tracks.iter().any(|t| !planned.contains(&t.stream)) {
            return Err(stale());
        }
        if exchange.lost
            || tracks.iter().any(|t| {
                exchange
                    .bindings
                    .get(&t.mid)
                    .is_some_and(|s| s != &t.stream)
            })
        {
            return Err(stale());
        }
        let (facts, policy) = self.policy().await?;
        if tracks.iter().any(|t| !self.authorized(&facts, &t.stream)) {
            return Err(stale());
        }
        let sequence = exchange.offers.checked_add(1).ok_or_else(stale)?;
        let request = p::NegotiateGroupCallConnectionRequest {
            session: Some(self.session.clone()),
            sequence,
            offer_sdp: offer,
            tracks: tracks
                .iter()
                .map(|t| p::GroupCallTrack {
                    mid: t.mid.clone(),
                    participant_id: t.stream.participant_id,
                    source: t.stream.source,
                    presentation_id: t.stream.presentation_id.clone(),
                })
                .collect(),
        };
        policy.check()?;
        permission.check()?;
        exchange.lost = true;
        let calls = self.c.client.calls();
        let reply = match calls.negotiate_group_call_connection(request.clone()).await {
            Err(e) if e.is_unknown_outcome() && self.current() && policy.check().is_ok() => {
                calls.negotiate_group_call_connection(request).await?
            }
            other => other?,
        };
        if reply.sequence != sequence || reply.session.as_ref() != Some(&self.session) {
            return Err(stale());
        }
        let accepted: Vec<_> = reply
            .tracks
            .into_iter()
            .map(|t| Track {
                mid: t.mid,
                stream: Stream {
                    participant_id: t.participant_id,
                    source: t.source,
                    presentation_id: t.presentation_id,
                },
            })
            .collect();
        if accepted.iter().any(|t| !tracks.contains(t))
            || sections(&reply.answer_sdp, &accepted, me, false)? != layout
        {
            return Err(invalid());
        }
        let (fresh, guard) = self.policy().await?;
        policy.check()?;
        permission.check()?;
        if accepted.iter().any(|t| !self.authorized(&fresh, &t.stream)) {
            return Err(stale());
        }
        for t in tracks {
            exchange.bindings.insert(t.mid, t.stream);
        }
        exchange.accepted = accepted.clone();
        exchange.policy = Some(guard);
        exchange.offers = sequence;
        exchange.lost = false;
        Ok(Answer {
            description: reply.answer_sdp,
            accepted,
        })
    }

    pub fn permits_track(&self, mid: &str) -> bool {
        self.current()
            && self.media.try_lock().is_ok_and(|x| {
                !x.lost
                    && x.policy.as_ref().is_some_and(|w| w.check().is_ok())
                    && x.accepted.iter().any(|t| {
                        t.mid == mid
                            && (t.stream.source < 3
                                || self.presentations.permits(
                                    t.stream.participant_id,
                                    &t.stream.presentation_id,
                                    t.stream.participant_id == self.session.participant_id,
                                ))
                    })
            })
    }

    pub async fn report_media(&self, mids: Vec<String>) -> Result<(), TinkleError> {
        let _writer = self.c.writer()?;
        let mut x = self.media.try_lock().map_err(|_| stale())?;
        if x.lost || mids.len() > 4 || mids.iter().collect::<HashSet<_>>().len() != mids.len() {
            return Err(stale());
        }
        let (facts, policy) = self.policy().await?;
        if !mids.is_empty() {
            x.policy.as_ref().ok_or_else(stale)?.check()?
        }
        if mids.iter().any(|m| {
            !x.accepted.iter().any(|t| {
                t.mid == *m
                    && t.stream.participant_id == self.session.participant_id
                    && self.authorized(&facts, &t.stream)
            })
        }) {
            return Err(stale());
        }
        let sequence = x.reports.checked_add(1).ok_or_else(stale)?;
        policy.check()?;
        x.reports = sequence;
        self.c
            .client
            .calls()
            .set_group_call_media_state(p::SetGroupCallMediaStateRequest {
                session: Some(self.session.clone()),
                sequence,
                published_mids: mids,
            })
            .await?;
        if !self.current() {
            return Err(stale());
        }
        Ok(())
    }
}
