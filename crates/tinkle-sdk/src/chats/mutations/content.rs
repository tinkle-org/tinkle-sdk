use super::{invalid, p, TinkleError};
use p::EntityType as Kind;

/// Supplying text also replaces its entities. Omit text to leave both alone.
#[derive(Clone, Default)]
pub struct MessageContentEdit {
    pub text: Option<String>,
    pub entities: Vec<MessageEntity>,
    pub suppress_link_preview: Option<bool>,
    /// Key of an already completed preparation, never a file ID or path.
    pub replacement_attachment_key: Option<String>,
}

#[derive(Clone)]
pub struct MessageEntity {
    pub offset_utf16: i32,
    pub length_utf16: i32,
    pub kind: MessageEntityKind,
}

#[derive(Clone)]
pub enum MessageEntityKind {
    Bold,
    Italic,
    Underline,
    Strikethrough,
    Code,
    Pre {
        language: String,
    },
    Url,
    TextUrl {
        url: String,
    },
    Mention,
    MentionName {
        user_id: i64,
    },
    Phone,
    Email,
    Hashtag,
    Cashtag,
    BotCommand,
    CustomEmoji {
        asset_id: i64,
        version: u64,
        fallback: String,
    },
    Spoiler,
    Blockquote,
}

impl MessageEntity {
    fn wire(self) -> p::Entity {
        use MessageEntityKind::*;
        let mut span = p::Entity {
            offset: self.offset_utf16,
            length: self.length_utf16,
            ..Default::default()
        };
        span.r#type = match self.kind {
            Bold => Kind::Bold,
            Italic => Kind::Italic,
            Underline => Kind::Underline,
            Strikethrough => Kind::Strikethrough,
            Code => Kind::Code,
            Pre { language } => {
                span.language = language;
                Kind::Pre
            }
            Url => Kind::Url,
            TextUrl { url } => {
                span.url = url;
                Kind::TextUrl
            }
            Mention => Kind::Mention,
            MentionName { user_id } => {
                span.user_id = user_id;
                Kind::MentionName
            }
            Phone => Kind::Phone,
            Email => Kind::Email,
            Hashtag => Kind::Hashtag,
            Cashtag => Kind::Cashtag,
            BotCommand => Kind::BotCommand,
            CustomEmoji {
                asset_id,
                version,
                fallback,
            } => {
                span.custom_emoji_id = asset_id;
                span.asset_version = Some(version);
                span.fallback_text = Some(fallback);
                Kind::CustomEmoji
            }
            Spoiler => Kind::Spoiler,
            Blockquote => Kind::Blockquote,
        } as i32;
        span
    }
}

impl MessageContentEdit {
    pub(super) fn request(
        self,
        target: p::Target,
        id: i64,
    ) -> Result<p::EditMessageRequest, TinkleError> {
        if id <= 0
            || self.entities.len() > 100
            || self.text.is_none()
                && (!self.entities.is_empty()
                    || self.suppress_link_preview.is_none()
                        && self.replacement_attachment_key.is_none())
        {
            return Err(invalid());
        }
        let entities: Vec<_> = self.entities.into_iter().map(MessageEntity::wire).collect();
        validate(self.text.as_deref().unwrap_or_default(), &entities)?;
        Ok(p::EditMessageRequest {
            target: Some(target),
            message_id: id,
            message: self.text,
            entities,
            suppress_link_preview: self.suppress_link_preview,
            ..Default::default()
        })
    }
}

fn formatting(kind: Kind) -> bool {
    matches!(
        kind,
        Kind::Bold
            | Kind::Italic
            | Kind::Underline
            | Kind::Strikethrough
            | Kind::Spoiler
            | Kind::Blockquote
    )
}

pub(super) fn validate(text: &str, spans: &[p::Entity]) -> Result<(), TinkleError> {
    crate::services::entities(text, spans)?;
    // The common validator proved both scalar boundaries and the text budget.
    for (i, a) in spans.iter().enumerate() {
        let kind = a.r#type();
        if (kind == Kind::TextUrl) != !a.url.is_empty()
            || (kind == Kind::MentionName && a.user_id <= 0)
            || (kind != Kind::MentionName && a.user_id != 0)
            || (kind != Kind::Pre && !a.language.is_empty())
            || a.fallback_text.as_ref().is_some_and(|s| {
                !text
                    .encode_utf16()
                    .skip(a.offset as usize)
                    .take(a.length as usize)
                    .eq(s.encode_utf16())
            })
        {
            return Err(invalid());
        }
        let end = a.offset + a.length;
        for b in &spans[..i] {
            let other_end = b.offset + b.length;
            if end <= b.offset || other_end <= a.offset {
                continue;
            }
            let other = b.r#type();
            if matches!(kind, Kind::Code | Kind::Pre)
                || matches!(other, Kind::Code | Kind::Pre)
                || kind == other && a.offset == b.offset && end == other_end
                || !(formatting(kind) && a.offset <= b.offset && end >= other_end
                    || formatting(other) && b.offset <= a.offset && other_end >= end)
            {
                return Err(invalid());
            }
        }
    }
    Ok(())
}

pub(crate) fn check_edit_patch(
    request: &p::EditMessageRequest,
    body: &p::Message,
) -> Result<(), TinkleError> {
    validate(&body.message, &body.entities)?;
    if body.target != request.target
        || body.message_id != request.message_id
        || body.body_revision.is_some_and(|v| v <= 0)
        || request.message.as_ref().is_some_and(|text| {
            text != &body.message
                || request.entities.len() != body.entities.len()
                || !body.entities.iter().all(|e| request.entities.contains(e))
        })
        || request
            .suppress_link_preview
            .is_some_and(|flag| body.suppress_link_preview != Some(flag))
        || request
            .schedule_date
            .is_some_and(|date| body.schedule_date != Some(date))
        || request
            .media
            .as_ref()
            .is_some_and(|media| !matches_media(media, body))
    {
        return Err(invalid());
    }
    Ok(())
}

fn matches_media(source: &p::MediaSource, body: &p::Message) -> bool {
    use p::{media::Media, media_attribute::Kind, media_source::Media as Source};
    let Some(media) = body.media.as_ref().and_then(|m| m.media.as_ref()) else {
        return false;
    };
    match (&source.media, media) {
        (Some(Source::Photo(s)), Media::Photo(photo)) => s.file_id == photo.file_id,
        (Some(Source::Geo(s)), Media::Geo(g)) => s.lat == g.lat && s.long == g.long,
        (Some(Source::Contact(s)), Media::Contact(c)) => {
            s.phone_number == c.phone_number
                && s.first_name == c.first_name
                && s.last_name == c.last_name
                && s.user_id == c.user_id
        }
        (Some(Source::Poll(s)), Media::Poll(p)) => {
            s.question == p.question
                && s.answers == p.answers
                && s.public_voters == p.public_voters
                && s.multiple_choice == p.multiple_choice
                && s.quiz == p.quiz
        }
        (Some(Source::Sticker(s)), Media::Document(d)) => {
            s.file_id == d.file_id
                && d.attributes
                    .iter()
                    .any(|a| matches!(&a.kind, Some(Kind::Sticker(_))))
        }
        (Some(Source::Document(s)), Media::Document(d)) => s.file_id == d.file_id,
        (Some(Source::Video(s)), Media::Document(d)) => {
            s.file_id == d.file_id
                && d.attributes
                    .iter()
                    .any(|a| matches!(a.kind, Some(Kind::Video(_))))
        }
        (Some(Source::Voice(s)), Media::Document(d)) => {
            s.file_id == d.file_id
                && d.attributes
                    .iter()
                    .any(|a| matches!(&a.kind, Some(Kind::Audio(m)) if m.voice_message))
        }
        (Some(Source::Audio(s)), Media::Document(d)) => {
            s.file_id == d.file_id
                && d.attributes
                    .iter()
                    .any(|a| matches!(&a.kind, Some(Kind::Audio(m)) if !m.voice_message))
        }
        _ => false,
    }
}
