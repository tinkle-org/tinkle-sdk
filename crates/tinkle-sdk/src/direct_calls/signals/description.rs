//! Resolve trickle ICE against the description that produced it. Neither the
//! renderer nor an application-supplied index can select another generation.
use super::{invalid, valid_target, TinkleError};
use std::collections::HashSet;
use tinkle_sdk_schema::proto::call_signal_payload::IceTarget;

#[derive(Default)]
pub(super) struct Description {
    sections: Vec<IceTarget>,
    ended: HashSet<u32>,
}

pub(super) fn relay(candidate: &str) -> bool {
    let mut fields = candidate.split_ascii_whitespace();
    candidate.starts_with("candidate:")
        && !candidate.contains(['\n', '\r', '\0'])
        && fields.nth(6) == Some("typ")
        && fields.next() == Some("relay")
}

impl Description {
    pub(super) fn parse(sdp: &str, video: bool) -> Result<Self, TinkleError> {
        if sdp.len() > 1_048_576 || sdp.contains('\0') || sdp.lines().next() != Some("v=0") {
            return Err(invalid());
        }
        let mut value = Self::default();
        let mut inherited: Option<&str> = None;
        let mut explicit = false;
        let mut mids = HashSet::new();
        for line in sdp.lines() {
            if line.contains('\r') {
                return Err(invalid());
            }
            if let Some(media) = line.strip_prefix("m=") {
                let kind = media.split_ascii_whitespace().next();
                if value.sections.len() == 32
                    || !(kind == Some("audio") || video && kind == Some("video"))
                {
                    return Err(invalid());
                }
                value.sections.push(IceTarget {
                    line: Some(value.sections.len() as u32),
                    mid: None,
                    ufrag: inherited.unwrap_or_default().to_owned(),
                });
                explicit = false;
            } else if let Some(id) = line.strip_prefix("a=mid:") {
                let section = value.sections.last_mut().ok_or_else(invalid)?;
                if !token(id) || section.mid.is_some() || !mids.insert(id) {
                    return Err(invalid());
                }
                section.mid = Some(id.to_owned());
            } else if let Some(ufrag) = line.strip_prefix("a=ice-ufrag:") {
                if !token(ufrag) || explicit {
                    return Err(invalid());
                }
                explicit = true;
                if let Some(section) = value.sections.last_mut() {
                    section.ufrag = ufrag.to_owned();
                } else {
                    inherited = Some(ufrag);
                }
            } else if line.starts_with("a=candidate:") && !relay(&line[2..]) {
                return Err(invalid());
            }
        }
        if value.sections.is_empty() || !value.sections.iter().all(valid_target) {
            return Err(invalid());
        }
        Ok(value)
    }

    pub(super) fn resolve(
        &mut self,
        mid: Option<&str>,
        line: Option<u32>,
        ufrag: Option<&str>,
        end: bool,
    ) -> Result<IceTarget, TinkleError> {
        if mid.is_none() && line.is_none() {
            return Err(invalid());
        }
        let section = self
            .sections
            .iter()
            .find(|section| {
                mid.is_none_or(|key| section.mid.as_deref() == Some(key))
                    && line.is_none_or(|n| section.line == Some(n))
                    && ufrag.is_none_or(|key| section.ufrag == key)
            })
            .ok_or_else(invalid)?;
        let index = section.line.ok_or_else(invalid)?;
        if self.ended.contains(&index) {
            return Err(invalid());
        }
        if end {
            self.ended.insert(index);
        }
        Ok(section.clone())
    }

    pub(super) fn finish(&mut self) -> Result<Vec<IceTarget>, TinkleError> {
        if self.sections.is_empty() || !self.ended.is_empty() {
            return Err(invalid());
        }
        self.ended.extend(0..self.sections.len() as u32);
        Ok(self.sections.clone())
    }

    pub(super) fn installed(&self) -> bool {
        !self.sections.is_empty()
    }
}

fn token(s: &str) -> bool {
    (1..=256).contains(&s.len()) && s.bytes().all(|b| b.is_ascii_graphic())
}

#[cfg(test)]
mod tests {
    use super::*;
    const AUDIO: &str = "v=0\r\na=ice-ufrag:root\r\nm=audio 9 UDP/TLS/RTP/SAVPF 111\r\na=mid:a\r\n";
    #[test]
    fn locators_and_end_markers_are_scoped_to_the_originating_ice_section() {
        let both =
            format!("{AUDIO}m=video 9 UDP/TLS/RTP/SAVPF 96\r\na=mid:v\r\na=ice-ufrag:view\r\n");
        assert!(Description::parse(&both, false).is_err());
        let mut d = Description::parse(&both, true).unwrap();
        assert_eq!(d.resolve(None, Some(0), None, false).unwrap().ufrag, "root");
        assert!(d.resolve(Some("v"), Some(0), None, false).is_err());
        assert!(d.resolve(Some("v"), None, Some("root"), false).is_err());
        assert!(d.resolve(None, None, Some("view"), false).is_err());
        assert!(d.resolve(Some("v"), None, Some("view"), true).is_ok());
        assert!(d.resolve(None, Some(1), None, false).is_err());
        assert!(d.resolve(Some("v"), None, None, true).is_err());
        assert!(d.resolve(Some("a"), Some(0), Some("root"), false).is_ok());
        let mut next = Description::parse(&both, true).unwrap();
        assert_eq!(next.finish().unwrap().len(), 2);
        assert!(next.finish().is_err());
        for line in [
            "a=mid:b",
            "a=candidate:1 1 udp 1 127.0.0.1 80 typ host",
            "a=ice-ufrag:u\r\na=ice-ufrag:v",
            "m=video 9 UDP/TLS/RTP/SAVPF 96\r\na=mid:a",
        ] {
            assert!(Description::parse(&format!("{AUDIO}{line}"), true).is_err());
        }
    }
}
