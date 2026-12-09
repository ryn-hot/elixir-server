//! Compare subtitle cue activity with bounded windows of the selected audio stream.

use std::{io, ops::Range, path::Path, process::Stdio, time::Duration};

use serde::{Deserialize, Serialize};
use tokio::{io::AsyncReadExt, process::Command};
use tokio_util::sync::CancellationToken;

const MAX_SUBTITLE_BYTES: usize = 8 * 1024 * 1024;
const MAX_CUES: usize = 50_000;
const MAX_TIME_MS: i64 = 48 * 60 * 60 * 1000;
const SAMPLE_RATE: usize = 8_000;
const STEP_MS: i64 = 50;
const FRAME_SAMPLES: usize = SAMPLE_RATE * STEP_MS as usize / 1000;
const MAX_OFFSET_MS: i64 = 15_000;
const MAX_DECODE_MS: i64 = 15 * 60 * 1000;
const MAX_DECODE_RUNS: usize = 21;
const TIME_LIMIT: Duration = Duration::from_secs(90);
const RATES: [(u32, u32); 7] = [
    (1, 1),
    (1000, 1001),
    (1001, 1000),
    (24, 25),
    (25, 24),
    (960, 1001),
    (1001, 960),
];

#[derive(Clone, Copy, Debug, Eq, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub(crate) enum SubtitleFormat {
    Srt,
    #[serde(alias = "vtt")]
    Webvtt,
    Ass,
    Ssa,
}

impl SubtitleFormat {
    pub(crate) fn from_extension(extension: &str) -> Option<Self> {
        match extension
            .trim_start_matches('.')
            .to_ascii_lowercase()
            .as_str()
        {
            "srt" | "subrip" => Some(Self::Srt),
            "vtt" | "webvtt" => Some(Self::Webvtt),
            "ass" => Some(Self::Ass),
            "ssa" => Some(Self::Ssa),
            _ => None,
        }
    }

    fn styled(self) -> bool {
        matches!(self, Self::Ass | Self::Ssa)
    }
}

/// Maps a source cue time to `source_ms * rate_num / rate_den + offset_ms`.
#[derive(Clone, Copy, Debug, Eq, PartialEq, Serialize, Deserialize)]
pub(crate) struct TimingTransform {
    pub offset_ms: i64,
    pub rate_num: u32,
    pub rate_den: u32,
}

impl TimingTransform {
    pub(crate) const IDENTITY: Self = Self {
        offset_ms: 0,
        rate_num: 1,
        rate_den: 1,
    };

    fn map(self, time: i64) -> i64 {
        let numerator = i64::from(self.rate_num);
        let denominator = i64::from(self.rate_den);
        (time * numerator + denominator / 2) / denominator + self.offset_ms
    }

    fn valid_for(self, format: SubtitleFormat) -> bool {
        (-MAX_OFFSET_MS..=MAX_OFFSET_MS).contains(&self.offset_ms)
            && RATES.contains(&(self.rate_num, self.rate_den))
            && (!format.styled() || self.rate_num == self.rate_den)
    }
}

#[derive(Clone, Copy, Debug, Serialize, Deserialize)]
pub(crate) struct Alignment {
    pub transform: TimingTransform,
    /// Relative match strength. This value is not a calibrated probability.
    pub confidence: f64,
}

#[derive(Clone, Copy, Debug, Serialize)]
pub(crate) struct TimingSample {
    pub original_start_ms: i64,
    pub original_end_ms: i64,
    pub proposed_start_ms: i64,
    pub proposed_end_ms: i64,
}

pub(crate) fn preview(
    input: &[u8],
    format: SubtitleFormat,
    transform: TimingTransform,
) -> Result<Vec<TimingSample>, AlignmentError> {
    if !transform.valid_for(format) {
        return Err(AlignmentError::Unsupported);
    }
    let (_, text) = Encoding::decode(input)?;
    let mut cues = read_cues(&text, format)?;
    check_styled_boundaries(&cues, format, transform)?;
    cues.sort_unstable_by_key(|cue| (cue.start.ms, cue.end.ms));
    Ok(cues
        .into_iter()
        .filter(|cue| dialogue_text(&text[cue.body.clone()]))
        .filter_map(|cue| {
            let proposed_start_ms = transform.map(cue.start.ms).max(0);
            let proposed_end_ms = transform.map(cue.end.ms);
            (proposed_end_ms > proposed_start_ms).then_some(TimingSample {
                original_start_ms: cue.start.ms,
                original_end_ms: cue.end.ms,
                proposed_start_ms,
                proposed_end_ms,
            })
        })
        .take(3)
        .collect())
}

#[derive(Clone, Copy, Debug, Eq, PartialEq, thiserror::Error)]
pub(crate) enum AlignmentError {
    #[error("Invalid subtitle or audio input.")]
    InvalidInput,
    #[error("This subtitle format cannot preserve that timing correction.")]
    Unsupported,
    #[error("Could not find a reliable subtitle match.")]
    LowConfidence,
    #[error("Subtitle timing analysis was cancelled.")]
    Cancelled,
    #[error("The selected audio stream could not be analyzed.")]
    DecodeFailed,
}

#[derive(Clone, Copy)]
enum Encoding {
    Utf8,
    Utf8Bom,
    Utf16Le,
    Utf16Be,
    OriginalBytes,
}

impl Encoding {
    fn decode(bytes: &[u8]) -> Result<(Self, String), AlignmentError> {
        if bytes.is_empty() || bytes.len() > MAX_SUBTITLE_BYTES {
            return Err(AlignmentError::InvalidInput);
        }
        if let Some(text) = bytes.strip_prefix(&[0xef, 0xbb, 0xbf]) {
            return Ok((Self::Utf8Bom, utf8(text)?));
        }
        let unicode = if let Some(text) = bytes.strip_prefix(&[0xff, 0xfe]) {
            Some((Self::Utf16Le, text))
        } else {
            bytes
                .strip_prefix(&[0xfe, 0xff])
                .map(|text| (Self::Utf16Be, text))
        };
        if let Some((kind, text)) = unicode {
            let words = text.chunks_exact(2);
            if !words.remainder().is_empty() {
                return Err(AlignmentError::InvalidInput);
            }
            let words: Vec<_> = words
                .map(|part| {
                    let bytes = [part[0], part[1]];
                    match kind {
                        Self::Utf16Le => u16::from_le_bytes(bytes),
                        _ => u16::from_be_bytes(bytes),
                    }
                })
                .collect();
            return String::from_utf16(&words)
                .map(|text| (kind, text))
                .map_err(|_| AlignmentError::InvalidInput);
        }
        if bytes.contains(&0) {
            return Err(AlignmentError::InvalidInput);
        }
        match std::str::from_utf8(bytes) {
            Ok(text) => Ok((Self::Utf8, text.to_owned())),
            // Timecode delimiters are ASCII. Keep the original bytes of legacy encodings.
            Err(_) => Ok((
                Self::OriginalBytes,
                bytes.iter().map(|&byte| char::from(byte)).collect(),
            )),
        }
    }

    fn encode(self, text: String) -> Vec<u8> {
        match self {
            Self::Utf8 => text.into_bytes(),
            Self::Utf8Bom => [vec![0xef, 0xbb, 0xbf], text.into_bytes()].concat(),
            Self::OriginalBytes => text.chars().map(|ch| ch as u8).collect(),
            Self::Utf16Le | Self::Utf16Be => {
                let little = matches!(self, Self::Utf16Le);
                let mut bytes = if little {
                    vec![0xff, 0xfe]
                } else {
                    vec![0xfe, 0xff]
                };
                for word in text.encode_utf16() {
                    bytes.extend(if little {
                        word.to_le_bytes()
                    } else {
                        word.to_be_bytes()
                    });
                }
                bytes
            }
        }
    }
}

fn utf8(bytes: &[u8]) -> Result<String, AlignmentError> {
    std::str::from_utf8(bytes)
        .map(str::to_owned)
        .map_err(|_| AlignmentError::InvalidInput)
}

#[derive(Clone, Debug)]
struct Stamp {
    range: Range<usize>,
    ms: i64,
    hours: bool,
    delimiter: char,
}

#[derive(Debug)]
struct Cue {
    range: Range<usize>,
    body: Range<usize>,
    start: Stamp,
    end: Stamp,
}

fn stamp(text: &str, input: Range<usize>, format: SubtitleFormat) -> Result<Stamp, AlignmentError> {
    let raw = &text[input.clone()];
    let clock = raw.trim();
    let begin = input.start + raw.len() - raw.trim_start().len();
    let invalid = || AlignmentError::InvalidInput;
    let (whole, fraction, delimiter) = if format == SubtitleFormat::Srt {
        clock
            .split_once(',')
            .map(|(a, b)| (a, b, ','))
            .or_else(|| clock.split_once('.').map(|(a, b)| (a, b, '.')))
    } else {
        clock.split_once('.').map(|(a, b)| (a, b, '.'))
    }
    .ok_or_else(invalid)?;
    let digits = |s: &str| !s.is_empty() && s.bytes().all(|b| b.is_ascii_digit());
    let precision = if format.styled() { 2 } else { 3 };
    if fraction.len() != precision || !digits(fraction) {
        return Err(invalid());
    }
    let mut fields = whole.rsplit(':');
    let sec = fields.next().ok_or_else(invalid)?;
    let min = fields.next().ok_or_else(invalid)?;
    let hour = fields.next();
    if fields.next().is_some()
        || (hour.is_none() && format != SubtitleFormat::Webvtt)
        || sec.len() != 2
        || min.len() != 2
        || !digits(sec)
        || !digits(min)
        || hour.is_some_and(|value| !digits(value) || value.len() > 3)
    {
        return Err(invalid());
    }
    let number = |s: &str| s.parse::<i64>().map_err(|_| invalid());
    let hours = number(hour.unwrap_or("0"))?;
    let minutes = number(min)?;
    let seconds = number(sec)?;
    let milliseconds = number(fraction)? * if format.styled() { 10 } else { 1 };
    let ms = (((hours * 60) + minutes) * 60 + seconds) * 1000 + milliseconds;
    if seconds > 59 || minutes > 59 || ms > MAX_TIME_MS {
        return Err(invalid());
    }
    Ok(Stamp {
        range: begin..begin + clock.len(),
        ms,
        hours: hour.is_some(),
        delimiter,
    })
}

fn text_cue(
    block: &[Range<usize>],
    text: &str,
    format: SubtitleFormat,
) -> Result<Option<Cue>, AlignmentError> {
    let Some(first) = block.first() else {
        return Ok(None);
    };
    let head = text[first.clone()].trim();
    if format == SubtitleFormat::Webvtt
        && (head == "WEBVTT"
            || head.starts_with("WEBVTT ")
            || head.starts_with("WEBVTT\t")
            || head == "NOTE"
            || head.starts_with("NOTE ")
            || head.starts_with("NOTE\t")
            || matches!(head, "STYLE" | "REGION"))
    {
        return Ok(None);
    }
    let timing = if head.contains("-->") {
        Some(first)
    } else {
        block.get(1)
    };
    let Some(timing) = timing else {
        return Err(AlignmentError::InvalidInput);
    };
    let line = &text[timing.clone()];
    let marker = line.find("-->").ok_or(AlignmentError::InvalidInput)?;
    let right = &line[marker + 3..];
    let end = right
        .trim_start()
        .split_whitespace()
        .next()
        .ok_or(AlignmentError::InvalidInput)?;
    let right_start = timing.start + marker + 3 + right.len() - right.trim_start().len();
    let start = stamp(text, timing.start..timing.start + marker, format)?;
    let end = stamp(text, right_start..right_start + end.len(), format)?;
    let block_end = block.last().map_or(timing.end, |range| range.end);
    if end.ms <= start.ms || timing.end == block_end {
        return Err(AlignmentError::InvalidInput);
    }
    Ok(Some(Cue {
        range: first.start..block_end,
        body: timing.end..block_end,
        start,
        end,
    }))
}

fn text_cues(text: &str, format: SubtitleFormat) -> Result<Vec<Cue>, AlignmentError> {
    if format == SubtitleFormat::Webvtt {
        let head = text.lines().next().unwrap_or_default();
        if head != "WEBVTT" && !head.starts_with("WEBVTT ") && !head.starts_with("WEBVTT\t") {
            return Err(AlignmentError::InvalidInput);
        }
        // The map assigns cue times to an HLS transport clock. Without the
        // segment timeline we cannot translate that clock into source time.
        if text
            .lines()
            .skip(1)
            .take_while(|line| !line.trim().is_empty())
            .any(|line| line.trim_start().starts_with("X-TIMESTAMP-MAP="))
        {
            return Err(AlignmentError::Unsupported);
        }
    }
    let mut block = Vec::new();
    let mut cues = Vec::new();
    let mut offset = 0;
    for line in text.split_inclusive('\n').chain(std::iter::once("")) {
        let end = offset + line.len();
        if line.trim().is_empty() {
            cues.extend(text_cue(&block, text, format)?);
            block.clear();
            if cues.len() > MAX_CUES {
                return Err(AlignmentError::InvalidInput);
            }
        } else {
            block.push(offset..end);
        }
        offset = end;
    }
    Ok(cues)
}

#[derive(Clone, Copy)]
struct EventColumns {
    count: usize,
    start: usize,
    end: usize,
}

impl EventColumns {
    fn parse(raw: &str) -> Result<Self, AlignmentError> {
        let fields: Vec<_> = raw.split(',').map(str::trim).collect();
        let column = |name: &str| {
            fields
                .iter()
                .position(|field| field.eq_ignore_ascii_case(name))
                .ok_or(AlignmentError::InvalidInput)
        };
        if fields.len() > 32 || column("Text")? + 1 != fields.len() {
            return Err(AlignmentError::InvalidInput);
        }
        Ok(Self {
            count: fields.len(),
            start: column("Start")?,
            end: column("End")?,
        })
    }

    fn dialogue(
        self,
        text: &str,
        range: Range<usize>,
        values: usize,
        format: SubtitleFormat,
    ) -> Result<Cue, AlignmentError> {
        let raw = &text[values..range.end];
        let mut field_start = values;
        let fields: Vec<_> = raw
            .splitn(self.count, ',')
            .map(|field| {
                let start = field_start;
                let end = start + field.len();
                field_start = end + 1;
                start..end
            })
            .collect();
        if fields.len() != self.count {
            return Err(AlignmentError::InvalidInput);
        }
        let start = stamp(text, fields[self.start].clone(), format)?;
        let end = stamp(text, fields[self.end].clone(), format)?;
        if end.ms <= start.ms {
            return Err(AlignmentError::InvalidInput);
        }
        Ok(Cue {
            range,
            body: fields[self.count - 1].clone(),
            start,
            end,
        })
    }
}

fn styled_cues(text: &str, format: SubtitleFormat) -> Result<Vec<Cue>, AlignmentError> {
    let mut in_events = false;
    let mut columns = EventColumns {
        count: 10,
        start: 1,
        end: 2,
    };
    let mut cues = Vec::new();
    let mut offset = 0;
    for line in text.split_inclusive('\n') {
        let range = offset..offset + line.len();
        offset = range.end;
        let trimmed = line.trim();
        if trimmed.starts_with('[') && trimmed.ends_with(']') {
            in_events = trimmed.eq_ignore_ascii_case("[Events]");
        } else if in_events && let Some((kind, values)) = line.split_once(':') {
            if kind.trim().eq_ignore_ascii_case("Format") {
                columns = EventColumns::parse(values)?;
            } else if kind.trim().eq_ignore_ascii_case("Dialogue") {
                let begin = range.start + kind.len() + 1;
                cues.push(columns.dialogue(text, range, begin, format)?);
                if cues.len() > MAX_CUES {
                    return Err(AlignmentError::InvalidInput);
                }
            }
        }
    }
    Ok(cues)
}

fn read_cues(text: &str, format: SubtitleFormat) -> Result<Vec<Cue>, AlignmentError> {
    if text.contains('\0') {
        return Err(AlignmentError::InvalidInput);
    }
    let cues = if format.styled() {
        styled_cues(text, format)
    } else {
        text_cues(text, format)
    }?;
    if cues.is_empty() {
        return Err(AlignmentError::InvalidInput);
    }
    Ok(cues)
}

fn format_stamp(ms: i64, original: &Stamp, format: SubtitleFormat) -> String {
    let hours = ms / 3_600_000;
    let minutes = ms / 60_000 % 60;
    let seconds = ms / 1000 % 60;
    let fraction = ms % 1000;
    if format.styled() {
        format!("{hours}:{minutes:02}:{seconds:02}.{:02}", fraction / 10)
    } else if format == SubtitleFormat::Webvtt && !original.hours && hours == 0 {
        format!("{minutes:02}:{seconds:02}.{fraction:03}")
    } else {
        format!(
            "{hours:02}:{minutes:02}:{seconds:02}{}{fraction:03}",
            original.delimiter
        )
    }
}

fn check_styled_boundaries(
    cues: &[Cue],
    format: SubtitleFormat,
    transform: TimingTransform,
) -> Result<(), AlignmentError> {
    // Clamping a visible styled event to zero restarts its animation or karaoke.
    if format.styled()
        && cues
            .iter()
            .any(|cue| transform.map(cue.start.ms) < 0 && transform.map(cue.end.ms) > 0)
    {
        return Err(AlignmentError::Unsupported);
    }
    Ok(())
}

pub(crate) fn rewrite(
    input: &[u8],
    format: SubtitleFormat,
    transform: TimingTransform,
) -> Result<Vec<u8>, AlignmentError> {
    if !transform.valid_for(format) {
        return Err(AlignmentError::Unsupported);
    }
    let (encoding, text) = Encoding::decode(input)?;
    let cues = read_cues(&text, format)?;
    check_styled_boundaries(&cues, format, transform)?;
    if transform == TimingTransform::IDENTITY {
        return Ok(input.to_vec());
    }
    let mut result = String::with_capacity(text.len());
    let mut cursor = 0;
    let mut wrote_cue = false;
    for cue in cues {
        let start = transform.map(cue.start.ms).max(0);
        let end = transform.map(cue.end.ms);
        result.push_str(&text[cursor..cue.range.start]);
        if end > start {
            wrote_cue = true;
            let mut stamps = vec![(&cue.start, start), (&cue.end, end)];
            let inline = if format == SubtitleFormat::Webvtt {
                vtt_inline_timestamps(&text, cue.body.clone())
            } else {
                Vec::new()
            };
            stamps.extend(inline.iter().map(|stamp| (stamp, transform.map(stamp.ms))));
            stamps.sort_unstable_by_key(|(stamp, _)| stamp.range.start);
            cursor = cue.range.start;
            for (stamp, ms) in stamps {
                result.push_str(&text[cursor..stamp.range.start]);
                let event_boundary = stamp.range == cue.start.range || stamp.range == cue.end.range;
                if event_boundary || (start < ms && ms < end) {
                    result.push_str(&format_stamp(ms, stamp, format));
                    cursor = stamp.range.end;
                } else {
                    // Keep the tag delimiters out of a WebVTT cue after clipping its start.
                    result.pop();
                    cursor = stamp.range.end + 1;
                }
            }
            result.push_str(&text[cursor..cue.range.end]);
        }
        cursor = cue.range.end;
    }
    if !wrote_cue {
        return Err(AlignmentError::InvalidInput);
    }
    result.push_str(&text[cursor..]);
    let result = encoding.encode(result);
    if result.len() > MAX_SUBTITLE_BYTES {
        return Err(AlignmentError::InvalidInput);
    }
    Ok(result)
}

fn vtt_inline_timestamps(text: &str, body: Range<usize>) -> Vec<Stamp> {
    let mut stamps = Vec::new();
    let mut rest = &text[body.clone()];
    let mut offset = body.start;
    while let Some(open) = rest.find('<') {
        let start = offset + open + 1;
        let Some(close) = rest[open + 1..].find('>') else {
            break;
        };
        let end = start + close;
        if let Ok(found) = stamp(text, start..end, SubtitleFormat::Webvtt)
            && found.range == (start..end)
        {
            stamps.push(found);
        }
        offset = end + 1;
        rest = &text[offset..body.end];
    }
    stamps
}

#[derive(Debug)]
struct ReferenceWindow {
    span: Range<i64>,
    cues: Vec<bool>,
}

fn dialogue_text(body: &str) -> bool {
    // Captions consisting solely of styling, descriptions, music or signs give no speech anchor.
    let mut until = None;
    let mut letters = 0;
    for ch in body.chars() {
        if let Some(end) = until {
            if ch == end {
                until = None;
            }
            continue;
        }
        match ch {
            '[' => until = Some(']'),
            '(' => until = Some(')'),
            '{' => until = Some('}'),
            '<' => until = Some('>'),
            '♪' | '♫' => return false,
            _ if ch.is_alphabetic() => letters += 1,
            _ => {}
        }
    }
    letters >= 3
}

fn reference_windows(cues: &[Cue], subtitle: &str) -> Result<Vec<ReferenceWindow>, AlignmentError> {
    let mut spans: Vec<Range<i64>> = cues
        .iter()
        .filter(|cue| (100..=10_000).contains(&(cue.end.ms - cue.start.ms)))
        .filter(|cue| dialogue_text(&subtitle[cue.body.clone()]))
        .map(|cue| cue.start.ms..cue.end.ms)
        .collect();
    if spans.len() < 8 {
        return Err(AlignmentError::LowConfidence);
    }
    spans.sort_unstable_by_key(|span| (span.start, span.end));
    let mut merged: Vec<Range<i64>> = Vec::new();
    for span in spans {
        if let Some(previous) = merged.last_mut()
            && span.start <= previous.end
        {
            previous.end = previous.end.max(span.end);
            continue;
        }
        merged.push(span);
    }
    let first = merged.first().ok_or(AlignmentError::LowConfidence)?.start;
    let last = merged.last().ok_or(AlignmentError::LowConfidence)?.end;
    let start = (first - 1200).max(0) / STEP_MS * STEP_MS;
    let end = (last + 1200) / STEP_MS * STEP_MS;
    let span = end - start;
    if span < 18_000 {
        return Err(AlignmentError::LowConfidence);
    }
    let length = (span / 3).min(24_000) / STEP_MS * STEP_MS;
    let mut windows = Vec::new();
    for part in 0..3 {
        let region_start = (start + span * part / 3) / STEP_MS * STEP_MS;
        let region_end = (start + span * (part + 1) / 3) / STEP_MS * STEP_MS;
        let allowance = (region_end - region_start - length).max(0);
        let mut candidates = Vec::new();
        for position in 0..=6 {
            let begin = region_start + (allowance * position / (6 * STEP_MS)) * STEP_MS;
            let range = begin..begin + length;
            let offset = merged.partition_point(|cue| cue.end <= range.start);
            let mut active = merged[offset..].iter().peekable();
            let mut bits = Vec::with_capacity((length / STEP_MS) as usize);
            for tick in (range.clone()).step_by(STEP_MS as usize) {
                let center = tick + STEP_MS / 2;
                while active.peek().is_some_and(|cue| cue.end <= center) {
                    active.next();
                }
                bits.push(active.peek().is_some_and(|cue| cue.contains(&center)));
            }
            let speaking = bits.iter().filter(|&&active| active).count();
            let changes = bits.windows(2).filter(|pair| pair[0] != pair[1]).count();
            if changes >= 3
                && speaking * 100 >= bits.len() * 16
                && speaking * 100 <= bits.len() * 86
            {
                let balance = speaking.min(bits.len() - speaking);
                candidates.push((
                    changes * balance,
                    ReferenceWindow {
                        span: range,
                        cues: bits,
                    },
                ));
            }
        }
        let Some((_, best)) = candidates.into_iter().max_by_key(|(score, _)| *score) else {
            return Err(AlignmentError::LowConfidence);
        };
        windows.push(best);
    }
    Ok(windows)
}

#[derive(Debug)]
struct AudioWindow {
    span: Range<i64>,
    activity: Vec<f32>,
}

fn decode_spans(
    windows: &[ReferenceWindow],
    rates: &[(u32, u32)],
    duration: i64,
) -> Result<Vec<Range<i64>>, AlignmentError> {
    let mut spans = Vec::new();
    for &(rate_num, rate_den) in rates {
        let rate = TimingTransform {
            offset_ms: 0,
            rate_num,
            rate_den,
        };
        for window in windows {
            let start =
                (rate.map(window.span.start) - MAX_OFFSET_MS - STEP_MS).max(0) / STEP_MS * STEP_MS;
            let end = (rate.map(window.span.end) + MAX_OFFSET_MS + STEP_MS).min(duration);
            if end > start {
                spans.push(start..end);
            }
        }
    }
    spans.sort_unstable_by_key(|span| span.start);
    let mut merged: Vec<Range<i64>> = Vec::new();
    for span in spans {
        if let Some(previous) = merged.last_mut()
            && span.start <= previous.end + 1000
        {
            previous.end = previous.end.max(span.end);
            continue;
        }
        merged.push(span);
    }
    if merged.len() > MAX_DECODE_RUNS
        || merged.iter().map(|span| span.end - span.start).sum::<i64>() > MAX_DECODE_MS
    {
        return Err(AlignmentError::LowConfidence);
    }
    Ok(merged)
}

fn seconds(ms: i64) -> String {
    format!("{}.{:03}", ms / 1000, ms % 1000)
}

async fn decode_audio(path: &Path, stream_index: i32, span: &Range<i64>) -> io::Result<Vec<u8>> {
    let mut ffmpeg = Command::new("ffmpeg");
    ffmpeg
        .args([
            "-hide_banner",
            "-nostdin",
            "-loglevel",
            "error",
            "-protocol_whitelist",
            "file,pipe",
            "-threads",
            "1",
            "-filter_threads",
            "1",
            "-ss",
        ])
        .arg(seconds(span.start))
        .arg("-i")
        .arg(path)
        .arg("-map")
        .arg(format!("0:{stream_index}"))
        .args(["-vn", "-sn", "-dn", "-t"])
        .arg(seconds(span.end - span.start))
        .args(["-ac", "1", "-ar"])
        .arg(SAMPLE_RATE.to_string())
        .args(["-f", "s16le", "pipe:1"])
        .stdin(Stdio::null())
        .stderr(Stdio::null())
        .stdout(Stdio::piped())
        .kill_on_drop(true);
    let mut child = ffmpeg.spawn()?;
    let stdout = child
        .stdout
        .take()
        .ok_or_else(|| io::Error::other("missing audio pipe"))?;
    // One extra second accommodates timestamp rounding. Never accept more than the requested window.
    let bound = ((span.end - span.start + 1000) as u64 * SAMPLE_RATE as u64 / 1000) * 2;
    let mut samples = Vec::new();
    stdout.take(bound + 1).read_to_end(&mut samples).await?;
    if samples.len() as u64 > bound {
        child.kill().await.ok();
        return Err(io::Error::other("audio sample bound exceeded"));
    }
    if !child.wait().await?.success() || samples.is_empty() {
        return Err(io::Error::other("audio decode failed"));
    }
    Ok(samples)
}

#[derive(Clone, Copy, Debug)]
struct VoiceFrame {
    energy: f32,
    periodicity: f32,
    crossings: usize,
    derivative: f32,
}

fn voice_frame(bytes: &[u8]) -> VoiceFrame {
    let mut samples = [0_f32; FRAME_SAMPLES / 2];
    for (output, input) in samples.iter_mut().zip(bytes.chunks_exact(4)) {
        *output = (f32::from(i16::from_le_bytes([input[0], input[1]]))
            + f32::from(i16::from_le_bytes([input[2], input[3]])))
            * 0.5;
    }
    let mean = samples.iter().sum::<f32>() / samples.len() as f32;
    for sample in &mut samples {
        *sample -= mean;
    }
    let squares = samples.iter().map(|v| v * v).sum::<f32>();
    let energy = (squares / samples.len() as f32).sqrt();
    let derivative = samples
        .windows(2)
        .map(|pair| (pair[1] - pair[0]).powi(2))
        .sum::<f32>();
    let crossings = samples
        .windows(2)
        .filter(|pair| (pair[0] >= 0.0) != (pair[1] >= 0.0))
        .count();
    let mut periodicity = 0_f32;
    // 75–360 Hz pitch search at 4 kHz, excluding silent and near-constant frames.
    if energy >= 65.0 && (3..=100).contains(&crossings) {
        for lag in 11..=54 {
            let mut dot = 0_f32;
            let mut power_a = 0_f32;
            let mut power_b = 0_f32;
            for (&a, &b) in samples.iter().zip(&samples[lag..]) {
                dot += a * b;
                power_a += a * a;
                power_b += b * b;
            }
            periodicity = periodicity.max(dot / (power_a * power_b + 1.0).sqrt());
        }
    }
    VoiceFrame {
        energy,
        periodicity,
        crossings,
        derivative: derivative / (squares + 1.0),
    }
}

fn voice_activity(
    pcm: &[u8],
    cancel: &CancellationToken,
    deadline: std::time::Instant,
) -> Result<Vec<f32>, AlignmentError> {
    let mut frames = Vec::new();
    for (index, frame) in pcm.chunks_exact(FRAME_SAMPLES * 2).enumerate() {
        if index % 32 == 0 {
            if cancel.is_cancelled() {
                return Err(AlignmentError::Cancelled);
            }
            if std::time::Instant::now() >= deadline {
                return Err(AlignmentError::LowConfidence);
            }
        }
        frames.push(voice_frame(frame));
    }
    if frames.len() < 20 {
        return Ok(Vec::new());
    }
    let mut energies: Vec<_> = frames.iter().map(|frame| frame.energy).collect();
    energies.sort_unstable_by(f32::total_cmp);
    let floor = energies[energies.len() / 5];
    let signal = energies[energies.len() * 4 / 5];
    let threshold = (floor * 2.4)
        .min(signal * 0.78)
        .max(signal * 0.105)
        .max(72.0);
    let voiced: Vec<_> = frames
        .iter()
        .map(|frame| {
            frame.energy >= threshold
                && frame.periodicity >= 0.57
                && (5..=95).contains(&frame.crossings)
                && (0.016..=1.35).contains(&frame.derivative)
        })
        .collect();
    Ok(frames
        .iter()
        .enumerate()
        .map(|(index, frame)| {
            let start = index.saturating_sub(2);
            let end = (index + 3).min(frames.len());
            let nearby = voiced[start..end].iter().filter(|&&voice| voice).count();
            if nearby >= 2 && frame.energy >= threshold {
                if voiced[index] { 1.0 } else { 0.72 }
            } else if nearby >= 2 && frame.energy >= threshold * 0.65 {
                0.43
            } else {
                0.0
            }
        })
        .collect())
}

#[derive(Clone, Copy, Debug)]
struct Hypothesis {
    transform: TimingTransform,
    overall: f64,
    windows: [f64; 3],
}

fn score(
    window: &ReferenceWindow,
    audio: &[AudioWindow],
    transform: TimingTransform,
) -> Option<f64> {
    let window_start = transform.map(window.span.start).max(0);
    let audio = audio
        .iter()
        .find(|audio| audio.span.contains(&window_start))?;
    let mut inside = 0_usize;
    let mut outside = 0_usize;
    let mut hit = 0.0;
    let mut miss = 0.0;
    for (index, &active) in window.cues.iter().enumerate() {
        let time = window.span.start + index as i64 * STEP_MS + STEP_MS / 2;
        let source = transform.map(time) - audio.span.start;
        if source < 0 {
            continue;
        }
        let Some(&voice) = audio.activity.get((source / STEP_MS) as usize) else {
            continue;
        };
        if active {
            inside += 1;
            hit += f64::from(voice);
        } else {
            outside += 1;
            miss += f64::from(voice);
        }
    }
    if (inside + outside) * 4 < window.cues.len() * 3 || inside < 12 || outside < 12 {
        return None;
    }
    let inside = hit / inside as f64;
    let outside = miss / outside as f64;
    Some(inside - outside)
}

fn estimate(
    windows: &[ReferenceWindow],
    audio: &[AudioWindow],
    rates: &[(u32, u32)],
    cancel: &CancellationToken,
) -> Result<Alignment, AlignmentError> {
    let mut candidates = Vec::new();
    let mut local_peaks = [[f64::NEG_INFINITY; 3]; RATES.len()];
    for (rate, &(rate_num, rate_den)) in rates.iter().enumerate() {
        for offset_ms in (-MAX_OFFSET_MS..=MAX_OFFSET_MS).step_by(STEP_MS as usize) {
            if cancel.is_cancelled() {
                return Err(AlignmentError::Cancelled);
            }
            let transform = TimingTransform {
                offset_ms,
                rate_num,
                rate_den,
            };
            let mut scores = [f64::NEG_INFINITY; 3];
            for (index, window) in windows.iter().enumerate() {
                let Some(value) = score(window, audio, transform) else {
                    continue;
                };
                scores[index] = value;
                local_peaks[rate][index] = local_peaks[rate][index].max(value);
            }
            let overall = scores.iter().sum::<f64>() / 3.0;
            candidates.push((
                rate,
                Hypothesis {
                    transform,
                    overall,
                    windows: scores,
                },
            ));
        }
    }
    candidates.sort_unstable_by(|(_, a), (_, b)| b.overall.total_cmp(&a.overall));
    let &(rate, winner) = candidates.first().ok_or(AlignmentError::LowConfidence)?;
    let start = windows
        .first()
        .ok_or(AlignmentError::LowConfidence)?
        .span
        .start;
    let end = windows
        .last()
        .ok_or(AlignmentError::LowConfidence)?
        .span
        .end;
    let supported = |rate: usize, hypothesis: Hypothesis| {
        hypothesis.overall >= 0.24
            && hypothesis
                .windows
                .iter()
                .zip(local_peaks[rate])
                .all(|(&value, peak)| value >= 0.11 && peak - value <= 0.14)
    };
    if !supported(rate, winner) {
        return Err(AlignmentError::LowConfidence);
    }
    let baseline = candidates
        .iter()
        .find(|(rate, _)| *rate == 0)
        .map(|(_, baseline)| *baseline);
    let select = if rate != 0 {
        let drift = (winner.transform.map(end) - winner.transform.map(start) - (end - start)).abs();
        if drift < 500 || baseline.is_some_and(|baseline| winner.overall - baseline.overall < 0.055)
        {
            baseline
                .filter(|&baseline| supported(0, baseline))
                .ok_or(AlignmentError::LowConfidence)?
        } else {
            winner
        }
    } else {
        winner
    };
    let alternative = candidates
        .iter()
        .map(|(_, hypothesis)| *hypothesis)
        .find(|candidate| {
            [start, end].into_iter().any(|position| {
                (select.transform.map(position) - candidate.transform.map(position)).abs() >= 550
            })
        });
    if alternative.is_some_and(|alternative| select.overall - alternative.overall < 0.055) {
        return Err(AlignmentError::LowConfidence);
    }
    let transform = if select.transform.rate_num == select.transform.rate_den
        && select.transform.offset_ms.abs() <= 150
    {
        TimingTransform::IDENTITY
    } else {
        select.transform
    };
    Ok(Alignment {
        transform,
        confidence: select.overall.clamp(0.0, 1.0),
    })
}

/// Infer a source-relative correction without changing source audio or subtitles.
/// Callers serialize this bounded background job and revalidate source identity before using it.
pub(crate) async fn align(
    audio_path: &Path,
    audio_stream_index: i32,
    duration_seconds: f64,
    subtitle: &[u8],
    format: SubtitleFormat,
    cancel: &CancellationToken,
) -> Result<Alignment, AlignmentError> {
    if cancel.is_cancelled() {
        return Err(AlignmentError::Cancelled);
    }
    if audio_stream_index < 0
        || !duration_seconds.is_finite()
        || !(18.0..=(MAX_TIME_MS as f64 / 1000.0)).contains(&duration_seconds)
    {
        return Err(AlignmentError::InvalidInput);
    }
    let (_, subtitle) = Encoding::decode(subtitle)?;
    let cues = read_cues(&subtitle, format)?;
    let windows = reference_windows(&cues, &subtitle)?;
    let duration = (duration_seconds * 1000.0).round() as i64;
    let rates = if format.styled() {
        &RATES[..1]
    } else {
        &RATES[..]
    };
    let spans = decode_spans(&windows, rates, duration)?;
    let deadline = std::time::Instant::now() + TIME_LIMIT;
    let analyze = async {
        let path = tokio::fs::canonicalize(audio_path)
            .await
            .map_err(|_| AlignmentError::DecodeFailed)?;
        let metadata = tokio::fs::metadata(&path)
            .await
            .map_err(|_| AlignmentError::DecodeFailed)?;
        if !metadata.is_file() {
            return Err(AlignmentError::InvalidInput);
        }
        let mut audio = Vec::new();
        for span in spans {
            let samples = decode_audio(&path, audio_stream_index, &span)
                .await
                .map_err(|_| AlignmentError::DecodeFailed)?;
            let stop = cancel.clone();
            let activity =
                tokio::task::spawn_blocking(move || voice_activity(&samples, &stop, deadline))
                    .await
                    .map_err(|_| AlignmentError::DecodeFailed)??;
            audio.push(AudioWindow { span, activity });
        }
        estimate(&windows, &audio, rates, cancel)
    };
    tokio::select! {
        biased;
        _ = cancel.cancelled() => Err(AlignmentError::Cancelled),
        outcome = tokio::time::timeout(TIME_LIMIT, analyze) => outcome.unwrap_or(Err(AlignmentError::LowConfidence)),
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn playback_alignment_preserves_vtt_settings_and_inline_times() {
        let input = b"\xef\xbb\xbfWEBVTT - Title\r\nKind: captions\r\n\r\nNOTE don't edit\r\n\r\ncue-name\r\n00:01.000 --> 00:03.100 line:20% align:start\r\n<c.speech>Hello <00:02.000>there</c>\r\n";
        let transform = TimingTransform {
            offset_ms: 250,
            ..TimingTransform::IDENTITY
        };
        let rewritten = rewrite(input, SubtitleFormat::Webvtt, transform).unwrap();
        let expected = b"\xef\xbb\xbfWEBVTT - Title\r\nKind: captions\r\n\r\nNOTE don't edit\r\n\r\ncue-name\r\n00:01.250 --> 00:03.350 line:20% align:start\r\n<c.speech>Hello <00:02.250>there</c>\r\n";
        assert_eq!(rewritten, expected);
    }

    #[test]
    fn playback_alignment_preserves_styled_fields_and_original_encoding() {
        let original = b"[Script Info]\r\nTitle: caf\xe9\r\n[Events]\r\nFormat: Layer, End, Start, Style, Text\r\nDialogue: 0,0:00:04.00,0:00:02.00,Sign,{\\pos(10,20)\\k50}Hello, caf\xe9\r\n";
        let transform = TimingTransform {
            offset_ms: -750,
            ..TimingTransform::IDENTITY
        };
        let result = rewrite(original, SubtitleFormat::Ass, transform).unwrap();
        assert_eq!(result, b"[Script Info]\r\nTitle: caf\xe9\r\n[Events]\r\nFormat: Layer, End, Start, Style, Text\r\nDialogue: 0,0:00:03.25,0:00:01.25,Sign,{\\pos(10,20)\\k50}Hello, caf\xe9\r\n");
        let drift = TimingTransform {
            offset_ms: -750,
            rate_num: 960,
            rate_den: 1001,
        };
        assert_eq!(
            rewrite(original, SubtitleFormat::Ass, drift),
            Err(AlignmentError::Unsupported)
        );
        let utf16 =
            Encoding::Utf16Le.encode("1\r\n00:00:00,200 --> 00:00:01,100\r\nBonjour !\r\n".into());
        let rewritten = rewrite(&utf16, SubtitleFormat::Srt, transform).unwrap();
        let expected =
            Encoding::Utf16Le.encode("1\r\n00:00:00,000 --> 00:00:00,350\r\nBonjour !\r\n".into());
        assert_eq!(rewritten, expected);
    }

    #[test]
    fn playback_alignment_refuses_retiming_across_incompatible_clocks() {
        let mapped = b"WEBVTT\nX-TIMESTAMP-MAP=LOCAL:00:00:00.000,MPEGTS:129000\n\n00:02.000 --> 00:04.000\nHello\n";
        let styled = b"[Events]\nFormat: Layer, Start, End, Text\nDialogue: 0,0:00:00.25,0:00:03.00,{\\k50}Hello\n";
        let earlier = TimingTransform {
            offset_ms: -500,
            ..TimingTransform::IDENTITY
        };
        for (bytes, format) in [
            (&mapped[..], SubtitleFormat::Webvtt),
            (&styled[..], SubtitleFormat::Ass),
        ] {
            assert!(matches!(
                preview(bytes, format, earlier),
                Err(AlignmentError::Unsupported)
            ));
            assert_eq!(
                rewrite(bytes, format, earlier),
                Err(AlignmentError::Unsupported)
            );
        }
    }

    fn references() -> Vec<ReferenceWindow> {
        [1_500, 66_000, 231_000]
            .into_iter()
            .enumerate()
            .map(|(index, start)| {
                let pattern = match index {
                    0 => [(12, 31), (53, 90), (112, 148), (193, 234), (264, 283)],
                    1 => [(20, 38), (57, 134), (148, 165), (180, 217), (250, 286)],
                    _ => [(5, 37), (53, 64), (88, 149), (188, 218), (230, 264)],
                };
                ReferenceWindow {
                    span: start..start + 15_000,
                    cues: (0..300)
                        .map(|frame| pattern.iter().any(|&(a, b)| (a..b).contains(&frame)))
                        .collect(),
                }
            })
            .collect()
    }

    fn synthetic_activity(
        windows: &[ReferenceWindow],
        transforms: &[TimingTransform],
    ) -> Vec<AudioWindow> {
        let duration = 275_000;
        let mut activity = vec![0.0; (duration / STEP_MS) as usize];
        for (window, transform) in windows.iter().zip(transforms) {
            for (index, &active) in window.cues.iter().enumerate() {
                if !active {
                    continue;
                }
                let source = window.span.start + index as i64 * STEP_MS;
                let begin = transform.map(source).max(0) / STEP_MS;
                let end = transform.map(source + STEP_MS).max(0) / STEP_MS;
                activity[begin as usize..end.max(begin + 1) as usize].fill(1.0);
            }
        }
        vec![AudioWindow {
            span: 0..duration,
            activity,
        }]
    }

    #[test]
    fn playback_alignment_recovers_offsets_drift_and_neutral_and_declines_different_cuts() {
        let windows = references();
        let cancel = CancellationToken::new();
        let neutral = TimingTransform::IDENTITY;
        for transform in [
            neutral,
            TimingTransform {
                offset_ms: 2_350,
                ..neutral
            },
            TimingTransform {
                offset_ms: -850,
                ..neutral
            },
            TimingTransform {
                offset_ms: 1_000,
                rate_num: 960,
                rate_den: 1001,
            },
        ] {
            let audio = synthetic_activity(&windows, &[transform; 3]);
            let measured = estimate(&windows, &audio, &RATES, &cancel)
                .unwrap()
                .transform;
            for time in [5_000, 70_000, 240_000] {
                assert!(
                    (transform.map(time) - measured.map(time)).abs() <= 150,
                    "{transform:?} but inferred {measured:?}"
                );
            }
            if transform == neutral {
                assert_eq!(measured, neutral);
            }
        }
        let edit = synthetic_activity(
            &windows,
            &[-3_000, 1100, -2500].map(|offset_ms| TimingTransform {
                offset_ms,
                ..neutral
            }),
        );
        assert!(matches!(
            estimate(&windows, &edit, &RATES, &cancel),
            Err(AlignmentError::LowConfidence)
        ));
        let silence = synthetic_activity(&[], &[]);
        assert!(matches!(
            estimate(&windows, &silence, &RATES, &cancel),
            Err(AlignmentError::LowConfidence)
        ));
        let music = vec![AudioWindow {
            span: 0..275_000,
            activity: vec![0.95; 5500],
        }];
        assert!(matches!(
            estimate(&windows, &music, &RATES, &cancel),
            Err(AlignmentError::LowConfidence)
        ));
    }

    #[cfg(target_os = "macos")]
    #[tokio::test]
    #[ignore = "requires the macOS speech synthesizer and a local FFmpeg binary"]
    async fn playback_alignment_recovers_offset_on_local_speech() {
        let temp = tempfile::tempdir().unwrap();
        let spoken = temp.path().join("spoken.aiff");
        let status = Command::new("/usr/bin/say")
            .arg("-o")
            .arg(&spoken)
            .args(["-r", "185", "Please put the subtitle below these words."])
            .status()
            .await
            .unwrap();
        assert!(status.success());
        let clip = decode_audio(&spoken, 0, &(0..5_000)).await.unwrap();
        let clip: Vec<_> = clip
            .chunks_exact(2)
            .map(|s| i16::from_le_bytes([s[0], s[1]]))
            .collect();
        let start = clip.iter().position(|v| v.unsigned_abs() > 125).unwrap();
        let end = clip.iter().rposition(|v| v.unsigned_abs() > 125).unwrap() + 1;
        let clip = &clip[start..end];
        let delay = 1_150;
        let duration = 76;
        let mut audio = vec![0_i16; duration * SAMPLE_RATE];
        let mut srt = String::new();
        for (index, time) in [2, 6, 12, 18, 25, 28, 35, 40, 45, 49, 57, 60, 67, 71]
            .into_iter()
            .enumerate()
        {
            let offset = time * SAMPLE_RATE;
            audio[offset..offset + clip.len()].copy_from_slice(clip);
            let from = time as i64 * 1000 + delay;
            let until = from + (clip.len() * 1000 / SAMPLE_RATE) as i64;
            let template = Stamp {
                range: 0..0,
                ms: 0,
                hours: true,
                delimiter: ',',
            };
            srt.push_str(&format!(
                "{}\n{} --> {}\nPlease put the subtitle below these words.\n\n",
                index + 1,
                format_stamp(from, &template, SubtitleFormat::Srt),
                format_stamp(until, &template, SubtitleFormat::Srt)
            ));
        }
        let wav = temp.path().join("fixture.wav");
        let size = (audio.len() * 2) as u32;
        let mut bytes = Vec::new();
        bytes.extend_from_slice(b"RIFF");
        bytes.extend((size + 36).to_le_bytes());
        bytes.extend_from_slice(b"WAVEfmt \x10\x00\x00\x00\x01\x00\x01\x00");
        bytes.extend((SAMPLE_RATE as u32).to_le_bytes());
        bytes.extend((SAMPLE_RATE as u32 * 2).to_le_bytes());
        bytes.extend_from_slice(b"\x02\x00\x10\x00data");
        bytes.extend(size.to_le_bytes());
        for sample in audio {
            bytes.extend(sample.to_le_bytes());
        }
        std::fs::write(&wav, bytes).unwrap();
        let result = align(
            &wav,
            0,
            duration as f64,
            srt.as_bytes(),
            SubtitleFormat::Srt,
            &CancellationToken::new(),
        )
        .await
        .unwrap();
        assert!(
            (result.transform.offset_ms + delay).abs() <= 250,
            "{result:?}"
        );
        assert_eq!(
            (result.transform.rate_num, result.transform.rate_den),
            (1, 1)
        );
    }
}
