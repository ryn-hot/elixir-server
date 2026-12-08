//! Reads the display fields of one explicitly submitted Kodi NFO document.
use chrono::{Datelike, NaiveDate};
use quick_xml::{
    Reader, XmlVersion,
    escape::resolve_xml_entity,
    events::{BytesDecl, BytesRef, BytesStart, Event},
};

use crate::http::error::{ApiError, ApiResult};

use super::OverrideFields;

const MAX_BYTES: usize = 64 * 1024;
const MAX_DEPTH: usize = 16;
const MAX_EVENTS: usize = 4096;
const MAX_GENRES: usize = 32;

pub(super) fn parse(kind: &str, xml: &str) -> ApiResult<OverrideFields> {
    let root: &[u8] = match kind {
        "movie" => b"movie",
        "series" | "anime" => b"tvshow",
        "episode" => b"episodedetails",
        _ => return Err(ApiError::bad_request("unsupported NFO target type")),
    };
    if xml.len() > MAX_BYTES {
        return Err(ApiError::bad_request("NFO XML must fit within 64 KiB"));
    }
    if !xml.chars().all(valid_char) {
        return Err(invalid_xml());
    }
    let mut reader = Reader::from_str(xml);
    reader.config_mut().expand_empty_elements = true;
    reader.config_mut().check_comments = true;
    let mut fields = OverrideFields {
        title: None,
        description: None,
        year: None,
        genres: None,
    };
    let mut depth = 0;
    let mut root_seen = false;
    let mut comment_or_declaration = false;
    let mut capture: Option<Capture> = None;
    let mut premiered = None;

    for _ in 0..MAX_EVENTS {
        match reader.read_event().map_err(|_| invalid_xml())? {
            Event::Start(tag) => {
                depth += 1;
                if depth > MAX_DEPTH {
                    return Err(ApiError::bad_request(
                        "NFO XML elements are nested too deeply",
                    ));
                }
                let name = tag.name();
                let field = match depth {
                    1 => {
                        if root_seen || name.as_ref() != root {
                            return Err(ApiError::bad_request(
                                "NFO XML must contain one root matching the selected media type",
                            ));
                        }
                        root_seen = true;
                        None
                    }
                    2 => Field::from_tag(name.as_ref(), kind == "episode"),
                    _ if capture.is_some() => {
                        return Err(ApiError::bad_request(
                            "NFO display fields must contain plain text",
                        ));
                    }
                    _ => None,
                };
                validate_attributes(&tag, depth == 1 || field.is_some())?;
                if let Some(field) = field {
                    capture = Some(Capture {
                        field,
                        text: String::new(),
                        chars: 0,
                    });
                }
            }
            Event::End(_) => {
                if depth == 2
                    && let Some(capture) = capture.take()
                {
                    capture.apply(&mut fields, &mut premiered)?;
                }
                depth -= 1;
            }
            Event::Text(text) => {
                let text = text
                    .xml_content(XmlVersion::Implicit1_0)
                    .map_err(|_| invalid_xml())?;
                if depth <= 1
                    && !text
                        .bytes()
                        .all(|byte| matches!(byte, b' ' | b'\t' | b'\r' | b'\n'))
                {
                    return Err(invalid_xml());
                }
                append(&mut capture, &text)?;
            }
            Event::CData(text) => {
                if depth < 2 {
                    return Err(invalid_xml());
                }
                let text = text
                    .xml_content(XmlVersion::Implicit1_0)
                    .map_err(|_| invalid_xml())?;
                append(&mut capture, &text)?;
            }
            Event::GeneralRef(reference) => {
                if depth < 2 {
                    return Err(invalid_xml());
                }
                let value = resolve_reference(&reference)?;
                append(&mut capture, value.encode_utf8(&mut [0; 4]))?;
            }
            Event::Decl(declaration) => {
                if root_seen || comment_or_declaration {
                    return Err(invalid_xml());
                }
                validate_declaration(&declaration)?;
                comment_or_declaration = true;
            }
            Event::Comment(_) => comment_or_declaration = true,
            Event::DocType(_) | Event::PI(_) => {
                return Err(ApiError::bad_request(
                    "NFO XML cannot contain a document type or processing instructions",
                ));
            }
            Event::Empty(_) => return Err(invalid_xml()),
            Event::Eof if root_seen && depth == 0 => {
                fields.year = fields.year.or(premiered);
                if fields.title.is_none()
                    && fields.description.is_none()
                    && fields.year.is_none()
                    && fields.genres.is_none()
                {
                    return Err(ApiError::bad_request(
                        "NFO XML has no supported display fields",
                    ));
                }
                return Ok(fields);
            }
            Event::Eof => return Err(invalid_xml()),
        }
    }

    Err(ApiError::bad_request("NFO XML contains too many events"))
}

fn validate_declaration(declaration: &BytesDecl<'_>) -> ApiResult<()> {
    if declaration.version().map_err(|_| invalid_xml())?.as_ref() != b"1.0" {
        return Err(ApiError::bad_request("NFO XML must use XML 1.0"));
    }
    if let Some(encoding) = declaration.encoding() {
        if !encoding
            .map_err(|_| invalid_xml())?
            .eq_ignore_ascii_case(b"utf-8")
        {
            return Err(ApiError::bad_request("NFO XML must use UTF-8"));
        }
    }
    Ok(())
}

fn validate_attributes(tag: &BytesStart<'_>, unqualified: bool) -> ApiResult<()> {
    for attr in tag.attributes().with_checks(true) {
        let attr = attr.map_err(|_| invalid_xml())?;
        if unqualified && attr.key.as_ref() == b"xmlns" && !attr.value.is_empty() {
            return Err(ApiError::bad_request(
                "NFO display elements cannot use a namespace",
            ));
        }
        let value = attr
            .normalized_value_with(XmlVersion::Implicit1_0, 1, resolve_xml_entity)
            .map_err(|_| invalid_xml())?;
        if !value.chars().all(valid_char) {
            return Err(invalid_xml());
        }
    }
    Ok(())
}

fn resolve_reference(reference: &BytesRef<'_>) -> ApiResult<char> {
    match &**reference {
        b"amp" => Ok('&'),
        b"lt" => Ok('<'),
        b"gt" => Ok('>'),
        b"quot" => Ok('"'),
        b"apos" => Ok('\''),
        _ => reference
            .resolve_char_ref()
            .map_err(|_| invalid_xml())?
            .filter(|value| valid_char(*value))
            .ok_or_else(|| {
                ApiError::bad_request("NFO XML contains an unsupported entity reference")
            }),
    }
}

fn valid_char(ch: char) -> bool {
    matches!(ch, '\u{9}' | '\u{A}' | '\u{D}' | '\u{20}'..='\u{D7FF}' | '\u{E000}'..='\u{FFFD}' | '\u{10000}'..='\u{10FFFF}')
}

fn invalid_xml() -> ApiError {
    ApiError::bad_request("NFO XML is malformed")
}

fn append(capture: &mut Option<Capture>, text: &str) -> ApiResult<()> {
    if let Some(capture) = capture {
        capture.chars += text.chars().count();
        if capture.chars > capture.field.max_chars() + 128 {
            return Err(ApiError::bad_request(
                "NFO display field exceeds its character limit",
            ));
        }
        capture.text.push_str(text);
    }
    Ok(())
}

#[derive(Clone, Copy)]
enum Field {
    Title,
    Plot,
    Year,
    Premiered,
    Genre,
}

impl Field {
    fn from_tag(name: &[u8], episode: bool) -> Option<Self> {
        match name {
            b"title" => Some(Self::Title),
            b"plot" => Some(Self::Plot),
            b"year" if !episode => Some(Self::Year),
            b"premiered" if !episode => Some(Self::Premiered),
            b"genre" if !episode => Some(Self::Genre),
            _ => None,
        }
    }

    fn max_chars(self) -> usize {
        match self {
            Self::Title => 256,
            Self::Plot => 16 * 1024,
            Self::Year => 4,
            Self::Premiered => 10,
            Self::Genre => 80,
        }
    }
}

struct Capture {
    field: Field,
    text: String,
    chars: usize,
}

impl Capture {
    fn apply(self, fields: &mut OverrideFields, premiered: &mut Option<i32>) -> ApiResult<()> {
        let value = self.text.trim();
        if value.chars().count() > self.field.max_chars() {
            return Err(ApiError::bad_request(
                "NFO display field exceeds its character limit",
            ));
        }
        match self.field {
            Field::Title => {
                if value.is_empty() {
                    return Err(ApiError::bad_request("NFO title cannot be empty"));
                }
                set_once(&mut fields.title, value.to_owned())
            }
            Field::Premiered if value.is_empty() => Ok(()),
            Field::Premiered => {
                let invalid = || ApiError::bad_request("NFO premiered date must be YYYY-MM-DD");
                let bytes = value.as_bytes();
                if bytes.len() != 10
                    || bytes[4] != b'-'
                    || bytes[7] != b'-'
                    || !bytes
                        .iter()
                        .enumerate()
                        .all(|(index, byte)| matches!(index, 4 | 7) || byte.is_ascii_digit())
                {
                    return Err(invalid());
                }
                let year = NaiveDate::parse_from_str(value, "%Y-%m-%d")
                    .map_err(|_| invalid())?
                    .year();
                if !(1800..=9999).contains(&year) {
                    return Err(ApiError::bad_request(
                        "NFO year must be between 1800 and 9999",
                    ));
                }
                set_once(premiered, year)
            }
            Field::Plot => set_once(&mut fields.description, value.to_owned()),
            Field::Year if value.is_empty() => Ok(()),
            Field::Year => {
                let year = value
                    .parse::<i32>()
                    .ok()
                    .filter(|year| (1800..=9999).contains(year))
                    .ok_or_else(|| {
                        ApiError::bad_request("NFO year must be between 1800 and 9999")
                    })?;
                set_once(&mut fields.year, year)
            }
            Field::Genre => {
                if value.is_empty() {
                    return Err(ApiError::bad_request("NFO genre cannot be empty"));
                }
                let genres = fields.genres.get_or_insert_with(Vec::new);
                if genres.len() == MAX_GENRES {
                    return Err(ApiError::bad_request(
                        "NFO XML contains more than 32 genres",
                    ));
                }
                genres.push(value.to_owned());
                Ok(())
            }
        }
    }
}

fn set_once<T>(field: &mut Option<T>, value: T) -> ApiResult<()> {
    if field.is_some() {
        return Err(ApiError::bad_request(
            "NFO XML repeats a single-value display field",
        ));
    }
    *field = Some(value);
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn maps_only_display_fields_from_posted_kodi_xml() {
        let fields = parse(
            "movie",
            r#"<?xml version="1.0" encoding="UTF-8"?>
            <movie><title>Clue &amp; &#x2605;</title><year>1985</year>
              <plot><![CDATA[A plot with a <literal>.]]></plot>
              <genre>Comedy</genre><genre>Mystery</genre>
              <thumb>https://example.invalid/poster.png</thumb>
              <actor><title>Unrelated title</title></actor>
              <uniqueid type="imdb">tt1234567</uniqueid>
            </movie>"#,
        )
        .unwrap();
        assert_eq!(fields.title.as_deref(), Some("Clue & ★"));
        assert_eq!(fields.year, Some(1985));
        assert_eq!(
            fields.description.as_deref(),
            Some("A plot with a <literal>.")
        );
        assert_eq!(fields.genres.unwrap(), ["Comedy", "Mystery"]);
    }

    #[test]
    fn rejects_unsafe_or_ambiguous_documents() {
        for xml in [
            "<!DOCTYPE movie [<!ENTITY x SYSTEM 'file:///testing-only'>]><movie><title>&x;</title></movie>",
            "<movie><title>&custom;</title></movie>",
            "<movie><ignore test='&custom;'/><title>Hi</title></movie>",
            "<movie><title>&#x1;</title></movie>",
            "<?look-up path='ignored'?><movie><title>A</title></movie>",
            "<movie><title>A</title></movie><movie><title>B</title></movie>",
            "<movie><title>A</title><title>B</title></movie>",
            "<movie><year>1700</year></movie>",
            "<movie><plot><title>Nested</title></plot></movie>",
            "<movie><title>A</movie>",
        ] {
            assert!(parse("movie", xml).is_err(), "{xml}");
        }
        assert!(parse("episode", "<tvshow><title>A</title></tvshow>").is_err());
        assert!(parse("series", "<tvshow><title>A</title></tvshow>").is_ok());
        assert!(
            parse(
                "episode",
                "<episodedetails><title>A</title></episodedetails>"
            )
            .is_ok()
        );
    }

    #[test]
    fn bounds_body_depth_and_fields() {
        let text = "x".repeat(MAX_BYTES);
        assert!(parse("movie", &format!("<movie><plot>{text}</plot></movie>")).is_err());
        let title = "★".repeat(257);
        assert!(parse("movie", &format!("<movie><title>{title}</title></movie>")).is_err());
        let genres = "<genre>x</genre>".repeat(33);
        assert!(parse("movie", &format!("<movie>{genres}</movie>")).is_err());
        let nested = "<unknown>".repeat(MAX_DEPTH);
        let ends = "</unknown>".repeat(MAX_DEPTH);
        assert!(
            parse(
                "movie",
                &format!("<movie>{nested}{ends}<title>A</title></movie>")
            )
            .is_err()
        );
    }

    #[test]
    fn derives_premiere_year_only_for_titles_without_an_explicit_year() {
        assert_eq!(
            parse(
                "series",
                "<tvshow><premiered>2004-02-29</premiered></tvshow>"
            )
            .unwrap()
            .year,
            Some(2004)
        );
        assert_eq!(
            parse(
                "movie",
                "<movie><premiered>2004-02-29</premiered><year>2005</year></movie>"
            )
            .unwrap()
            .year,
            Some(2005)
        );
        assert!(
            parse(
                "series",
                "<tvshow><premiered>2003-02-29</premiered></tvshow>"
            )
            .is_err()
        );
        assert!(
            parse(
                "series",
                "<tvshow><premiered>2004-2-29</premiered></tvshow>"
            )
            .is_err()
        );
        let episode = parse("episode", "<episodedetails><title>A</title><year>bogus</year><genre>Ignored</genre></episodedetails>").unwrap();
        assert!(episode.year.is_none() && episode.genres.is_none());
    }
}
