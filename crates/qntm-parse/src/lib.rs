//! Scene, P2P, anime and non-video release-name parser.
//!
//! Phase 2 scaffold: covers the common naming conventions and classifies
//! non-video releases. The large hand-checked corpus (≥2,000 names) is tracked
//! as an open gap in `docs/GAPS.md`.

use std::sync::LazyLock;

use regex::Regex;
use serde::{Deserialize, Serialize};

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "lowercase")]
pub enum ReleaseKind {
    Movie,
    Series,
    Anime,
    Music,
    Book,
    Software,
    Other,
}

impl ReleaseKind {
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::Movie => "movie",
            Self::Series => "series",
            Self::Anime => "anime",
            Self::Music => "music",
            Self::Book => "book",
            Self::Software => "software",
            Self::Other => "other",
        }
    }
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct ParsedRelease {
    pub raw: String,
    pub title: String,
    pub year: Option<u16>,
    pub resolution: Option<String>,
    pub source: Option<String>,
    pub codec: Option<String>,
    pub hdr: Option<String>,
    pub audio: Option<String>,
    pub group: Option<String>,
    pub languages: Vec<String>,
    pub multi: bool,
    pub season: Option<u16>,
    pub episode: Option<u16>,
    pub episode_end: Option<u16>,
    pub complete: bool,
    pub kind: ReleaseKind,
}

static QUALITY: LazyLock<Vec<(Regex, &'static str)>> = LazyLock::new(|| {
    vec![
        (Regex::new(r"(?i)\b(?:2160p?|4k|uhd)\b").unwrap(), "2160p"),
        (Regex::new(r"(?i)\b1080p?\b").unwrap(), "1080p"),
        (Regex::new(r"(?i)\b720p?\b").unwrap(), "720p"),
        (Regex::new(r"(?i)\b576p?\b").unwrap(), "576p"),
        (Regex::new(r"(?i)\b480p?\b").unwrap(), "480p"),
        (Regex::new(r"(?i)\b360p?\b").unwrap(), "360p"),
    ]
});

static SOURCE: LazyLock<Vec<(Regex, &'static str)>> = LazyLock::new(|| {
    vec![
        (Regex::new(r"(?i)\bremux\b").unwrap(), "REMUX"),
        (Regex::new(r"(?i)\bblu-?ray\b").unwrap(), "BluRay"),
        (Regex::new(r"(?i)\bweb-?dl\b").unwrap(), "WEB-DL"),
        (Regex::new(r"(?i)\bweb-?rip\b").unwrap(), "WEBRip"),
        (Regex::new(r"(?i)\bhdtv\b").unwrap(), "HDTV"),
        (Regex::new(r"(?i)\bdvd-?rip\b").unwrap(), "DVDRip"),
        (Regex::new(r"(?i)\bbr-?rip\b").unwrap(), "BRRip"),
        (Regex::new(r"(?i)\bhdcam\b").unwrap(), "HDCAM"),
        (Regex::new(r"(?i)\bcam\b").unwrap(), "CAM"),
        (Regex::new(r"(?i)\btele-?sync\b|\bts\b").unwrap(), "TS"),
        (Regex::new(r"(?i)\btc\b|\btelecine\b").unwrap(), "TC"),
        (Regex::new(r"(?i)\bpdvd\b").unwrap(), "PDVD"),
        (Regex::new(r"(?i)\br5\b").unwrap(), "R5"),
    ]
});

static CODEC: LazyLock<Vec<(Regex, &'static str)>> = LazyLock::new(|| {
    vec![
        (Regex::new(r"(?i)\b(?:x265|h[ .]?265|hevc)\b").unwrap(), "x265"),
        (Regex::new(r"(?i)\b(?:x264|h[ .]?264|avc)\b").unwrap(), "x264"),
        (Regex::new(r"(?i)\bav1\b").unwrap(), "AV1"),
        (Regex::new(r"(?i)\bvp9\b").unwrap(), "VP9"),
        (Regex::new(r"(?i)\b(?:xvid|divx)\b").unwrap(), "XviD"),
    ]
});

static AUDIO: LazyLock<Vec<(Regex, &'static str)>> = LazyLock::new(|| {
    vec![
        (Regex::new(r"(?i)\batmos\b").unwrap(), "Atmos"),
        (Regex::new(r"(?i)\btrue-?hd\b").unwrap(), "TrueHD"),
        (Regex::new(r"(?i)\bdts-?hd(?:[ .]?ma)?\b").unwrap(), "DTS-HD"),
        (Regex::new(r"(?i)\bdts\b").unwrap(), "DTS"),
        (Regex::new(r"(?i)\b(?:ddp?5[ .]?1|eac3|ac3|dd\+)\b").unwrap(), "DD"),
        (Regex::new(r"(?i)\baac\b").unwrap(), "AAC"),
        (Regex::new(r"(?i)\bflac\b").unwrap(), "FLAC"),
        (Regex::new(r"(?i)\bmp3\b").unwrap(), "MP3"),
    ]
});

static LANGUAGES: LazyLock<Vec<(&'static str, Regex)>> = LazyLock::new(|| {
    vec![
        ("en", Regex::new(r"(?i)\b(?:english|eng)\b").unwrap()),
        ("fr", Regex::new(r"(?i)\b(?:french|truefrench|vff|vfq|vfi|vf2|vf|vostfr)\b").unwrap()),
        ("de", Regex::new(r"(?i)\b(?:german|deutsch|ger)\b").unwrap()),
        ("es", Regex::new(r"(?i)\b(?:spanish|espanol|castellano|latino|esp|spa)\b").unwrap()),
        ("it", Regex::new(r"(?i)\b(?:italian|ita)\b").unwrap()),
        ("pt", Regex::new(r"(?i)\b(?:portuguese|dublado|pt[ -]?br)\b").unwrap()),
        ("nl", Regex::new(r"(?i)\b(?:dutch|flemish)\b").unwrap()),
        ("sv", Regex::new(r"(?i)\b(?:swedish|swe)\b").unwrap()),
        ("da", Regex::new(r"(?i)\bdanish\b").unwrap()),
        ("no", Regex::new(r"(?i)\bnorwegian\b").unwrap()),
        ("fi", Regex::new(r"(?i)\bfinnish\b").unwrap()),
        ("pl", Regex::new(r"(?i)\b(?:polish|pldub|lektor|pol)\b").unwrap()),
        ("cs", Regex::new(r"(?i)\b(?:czech|cze)\b").unwrap()),
        ("hu", Regex::new(r"(?i)\b(?:hungarian|hun)\b").unwrap()),
        ("ro", Regex::new(r"(?i)\bromanian\b").unwrap()),
        ("el", Regex::new(r"(?i)\bgreek\b").unwrap()),
        ("tr", Regex::new(r"(?i)\b(?:turkish|tur)\b").unwrap()),
        ("ru", Regex::new(r"(?i)\b(?:russian|rus)\b").unwrap()),
        ("uk", Regex::new(r"(?i)\b(?:ukrainian|ukr)\b").unwrap()),
        ("ar", Regex::new(r"(?i)\barabic\b").unwrap()),
        ("he", Regex::new(r"(?i)\bhebrew\b").unwrap()),
        ("hi", Regex::new(r"(?i)\bhindi\b").unwrap()),
        ("ta", Regex::new(r"(?i)\btamil\b").unwrap()),
        ("te", Regex::new(r"(?i)\btelugu\b").unwrap()),
        ("ja", Regex::new(r"(?i)\b(?:japanese|jpn)\b").unwrap()),
        ("ko", Regex::new(r"(?i)\b(?:korean|kor)\b").unwrap()),
        ("zh", Regex::new(r"(?i)\b(?:chinese|mandarin|cantonese|chs|cht)\b").unwrap()),
        ("th", Regex::new(r"(?i)\bthai\b").unwrap()),
        ("vi", Regex::new(r"(?i)\bvietnamese\b").unwrap()),
    ]
});

static MULTI: LazyLock<Regex> =
    LazyLock::new(|| Regex::new(r"(?i)\b(?:multi(?:[ -]?(?:audio|lang|subs?))?|dual[ -]?audio|dual)\b").unwrap());
static NORDIC: LazyLock<Regex> = LazyLock::new(|| Regex::new(r"(?i)\bnordic\b").unwrap());
static QUALITY_START: LazyLock<Regex> = LazyLock::new(|| {
    Regex::new(r"(?i)\b(?:\d{3,4}p|4k|uhd|web(?:-?dl|rip)?|blu-?ray|bdrip|brrip|hdtv|dvdrip|hdrip|remux)\b").unwrap()
});
static TAGS_START: LazyLock<Regex> = LazyLock::new(|| {
    Regex::new(r"(?i)\b(?:(?:19|20)\d{2}|S\d{1,2}(?:E\d{1,3})?|\d{1,2}x\d{2,3}|\d{3,4}p|4k|uhd|web(?:-?dl|rip)?|blu-?ray|bdrip|brrip|hdtv|dvdrip|hdrip|remux)\b").unwrap()
});
static MARKER: LazyLock<Regex> = LazyLock::new(|| {
    Regex::new(r"(?i)^(?:(?:19|20)\d{2}|S\d{1,2}(?:E\d{1,3}){0,2}|\d{1,2}x\d{2,3}|DL|DUAL|DUBBED|SUBBED|SUBS?|AUDIO)$")
        .unwrap()
});
static SXE: LazyLock<Regex> =
    LazyLock::new(|| Regex::new(r"(?i)\bS(\d{1,2})[ ._-]?E(\d{1,3})(?:[ ._-]?E?(\d{1,3}))?\b").unwrap());
static X_FORMAT: LazyLock<Regex> = LazyLock::new(|| Regex::new(r"(?i)\b(\d{1,2})x(\d{1,3})\b").unwrap());
static CHANNEL_LAYOUT: LazyLock<Regex> = LazyLock::new(|| Regex::new(r"(?i)\b[257][ .]?[01]\b").unwrap());
static HDR10_PLUS_TAG: LazyLock<Regex> = LazyLock::new(|| Regex::new(r"(?i)hdr10\+").unwrap());
static STREAM_SERVICES: LazyLock<Regex> =
    LazyLock::new(|| Regex::new(r"(?i)\b(?:NF|AMZN|DSNP|HMAX|ATVP|PCOK|HULU|PMTP|STAN|CRAV)\b").unwrap());
static CLEAN_TAGS: LazyLock<Regex> = LazyLock::new(|| {
    Regex::new(r"(?i)\b(?:10bit|8bit|hdr10\+?|hdr|sdr|dovi|dv|dolby[ .]?vision|proper|repack|extended|uncut|unrated|remastered|imax|multi|dual|subs?|dubbed|dub)\b").unwrap()
});
static EPISODE_TAG_STRIP: LazyLock<Regex> =
    LazyLock::new(|| Regex::new(r"(?i)\bS\d{1,2}(?:[ ._-]?E\d{1,3})?(?:[ ._-]?E?\d{1,3})?\b").unwrap());
static X_TAG_STRIP: LazyLock<Regex> = LazyLock::new(|| Regex::new(r"(?i)\b\d{1,2}x\d{1,3}\b").unwrap());
static SEASON_TAG_STRIP: LazyLock<Regex> =
    LazyLock::new(|| Regex::new(r"(?i)\b(?:season|series)[ ._-]?\d{1,2}\b").unwrap());
static COMPLETE_TAG_STRIP: LazyLock<Regex> =
    LazyLock::new(|| Regex::new(r"(?i)\b(?:complete|full)[ ._-]+(?:series|season)\b").unwrap());
static DV_WORD: LazyLock<Regex> = LazyLock::new(|| Regex::new(r"(?i)\bdv\b").unwrap());
static HDR10PLUS_WORD: LazyLock<Regex> = LazyLock::new(|| Regex::new(r"(?i)\bhdr10\s?\+").unwrap());
static HDR10_WORD: LazyLock<Regex> = LazyLock::new(|| Regex::new(r"(?i)\bhdr10\b").unwrap());
static HDR_WORD: LazyLock<Regex> = LazyLock::new(|| Regex::new(r"(?i)\bhdr\b").unwrap());
static SEASON_PACK: LazyLock<Regex> = LazyLock::new(|| Regex::new(r"(?i)\bS(\d{1,2})\b").unwrap());
static SEASON_WORD: LazyLock<Regex> = LazyLock::new(|| Regex::new(r"(?i)\bseason[ ._-]?(\d{1,2})\b").unwrap());
static COMPLETE: LazyLock<Regex> =
    LazyLock::new(|| Regex::new(r"(?i)\b(?:complete|full)[ ._-]+(?:series|season)\b").unwrap());
static YEAR: LazyLock<Regex> = LazyLock::new(|| Regex::new(r"\b(19\d{2}|20[0-2]\d)\b").unwrap());
static FANSUB: LazyLock<Regex> =
    LazyLock::new(|| Regex::new(r"^\[[^\]]{2,40}\][ ._]?.+[ ._]-(?:[ ._]\d{1,4})").unwrap());
static FANSUB_EPISODE: LazyLock<Regex> =
    LazyLock::new(|| Regex::new(r"(?i)^\[[^\]]{2,40}\][ ._]?.+?[ ._]-[ ._](\d{1,4})\b").unwrap());
static BRACKETS: LazyLock<Regex> = LazyLock::new(|| Regex::new(r"\[[^\]]*\]").unwrap());
static PARENS: LazyLock<Regex> = LazyLock::new(|| Regex::new(r"\([^)]*\)").unwrap());
static TRAILING_GROUP: LazyLock<Regex> = LazyLock::new(|| Regex::new(r"-[A-Za-z0-9@._]{2,24}$").unwrap());
static BRACKET_GROUP: LazyLock<Regex> = LazyLock::new(|| Regex::new(r"[\[(]([A-Za-z0-9@._-]{2,24})[\])]\s*$").unwrap());
static LEADING_GROUP: LazyLock<Regex> = LazyLock::new(|| Regex::new(r"^\[([^\]]{2,40})\]").unwrap());

/// Lowercase, strip diacritics and punctuation; used for title matching.
pub fn normalize_title(value: &str) -> String {
    let mut out = String::with_capacity(value.len());
    let mut last_space = true;
    for ch in value.normalize_ascii_lower().chars() {
        if ch.is_ascii_alphanumeric() {
            out.push(ch);
            last_space = false;
        } else if !last_space {
            out.push(' ');
            last_space = true;
        }
    }
    out.trim().to_string()
}

trait NormalizeAsciiLower {
    fn normalize_ascii_lower(&self) -> String;
}
impl NormalizeAsciiLower for str {
    fn normalize_ascii_lower(&self) -> String {
        // Fold the common Latin-1 accented letters without pulling in a Unicode table crate.
        let mut out = String::with_capacity(self.len());
        for ch in self.chars() {
            let mapped = match ch {
                'À' | 'Á' | 'Â' | 'Ã' | 'Ä' | 'Å' | 'à' | 'á' | 'â' | 'ã' | 'ä' | 'å' => 'a',
                'Ç' | 'ç' => 'c',
                'È' | 'É' | 'Ê' | 'Ë' | 'è' | 'é' | 'ê' | 'ë' => 'e',
                'Ì' | 'Í' | 'Î' | 'Ï' | 'ì' | 'í' | 'î' | 'ï' => 'i',
                'Ñ' | 'ñ' => 'n',
                'Ò' | 'Ó' | 'Ô' | 'Õ' | 'Ö' | 'Ø' | 'ò' | 'ó' | 'ô' | 'õ' | 'ö' | 'ø' => 'o',
                'Ù' | 'Ú' | 'Û' | 'Ü' | 'ù' | 'ú' | 'û' | 'ü' => 'u',
                'Ý' | 'Ÿ' | 'ý' | 'ÿ' => 'y',
                'Ž' | 'ž' => 'z',
                'Š' | 'š' => 's',
                'Ć' | 'ć' | 'Č' | 'č' => 'c',
                'Ł' | 'ł' => 'l',
                other => other.to_ascii_lowercase(),
            };
            out.push(mapped);
        }
        out
    }
}

fn find_year(spaced: &str) -> Option<u16> {
    YEAR.find_iter(spaced).filter_map(|m| m.as_str().parse::<u16>().ok()).last()
}

fn find_episode(spaced: &str) -> (Option<u16>, Option<u16>, Option<u16>, bool) {
    if let Some(caps) = SXE.captures(spaced) {
        let season = caps.get(1).and_then(|m| m.as_str().parse().ok());
        let episode = caps.get(2).and_then(|m| m.as_str().parse().ok());
        let end = caps.get(3).and_then(|m| m.as_str().parse().ok());
        return (season, episode, end, false);
    }
    if let Some(caps) = X_FORMAT.captures(spaced) {
        let season = caps.get(1).and_then(|m| m.as_str().parse().ok());
        let episode = caps.get(2).and_then(|m| m.as_str().parse().ok());
        return (season, episode, None, false);
    }
    if let Some(caps) = SEASON_PACK.captures(spaced) {
        return (caps.get(1).and_then(|m| m.as_str().parse().ok()), None, None, true);
    }
    if let Some(caps) = SEASON_WORD.captures(spaced) {
        return (caps.get(1).and_then(|m| m.as_str().parse().ok()), None, None, true);
    }
    if COMPLETE.is_match(spaced) {
        return (None, None, None, true);
    }
    (None, None, None, false)
}

/// The technical tag tail where language words live.
fn tag_tail(spaced: &str) -> String {
    let stripped = TRAILING_GROUP.replace(spaced, "");
    let start = QUALITY_START.find(&stripped).or_else(|| TAGS_START.find(&stripped)).map(|m| m.start()).unwrap_or(0);
    if start == 0 {
        return stripped.trim().to_string();
    }
    let before = stripped[..start].trim();
    let words: Vec<&str> = before.split_whitespace().collect();
    let mut kept: Vec<&str> = Vec::new();
    for word in words.iter().skip(1).rev() {
        if MARKER.is_match(word) {
            continue;
        }
        let is_language = MULTI.is_match(word)
            || NORDIC.is_match(word)
            || LANGUAGES.iter().any(|(_, pattern)| pattern.is_match(word));
        if !is_language {
            break;
        }
        kept.insert(0, word);
    }
    let suffix = &stripped[start..];
    if kept.is_empty() { suffix.trim().to_string() } else { format!("{} {}", kept.join(" "), suffix.trim()) }
}

fn detect_languages(spaced: &str) -> (Vec<String>, bool) {
    let tail = tag_tail(spaced);
    let mut languages = Vec::new();
    for (code, pattern) in LANGUAGES.iter() {
        if pattern.is_match(&tail) {
            languages.push((*code).to_string());
        }
    }
    if NORDIC.is_match(&tail) {
        for code in ["sv", "da", "no", "fi"] {
            if !languages.iter().any(|existing| existing == code) {
                languages.push(code.to_string());
            }
        }
    }
    (languages, MULTI.is_match(&tail))
}

fn find_group(spaced: &str) -> Option<String> {
    if let Some(caps) = LEADING_GROUP.captures(spaced) {
        let candidate = caps.get(1)?.as_str().trim();
        if !candidate.is_empty() && !candidate.chars().all(|c| c.is_ascii_digit()) {
            return Some(candidate.to_string());
        }
    }
    if let Some(caps) = BRACKET_GROUP.captures(spaced) {
        let candidate = caps.get(1)?.as_str();
        let all_digits = candidate.chars().all(|c| c.is_ascii_digit());
        let looks_like_crc = candidate.len() >= 8 && candidate.chars().all(|c| c.is_ascii_hexdigit());
        if !all_digits && !looks_like_crc {
            return Some(candidate.to_string());
        }
    }
    if let Some(caps) = TRAILING_GROUP.captures(spaced) {
        let candidate = caps.get(0)?.as_str().trim_start_matches('-');
        if !candidate.chars().all(|c| c.is_ascii_digit())
            && !["mkv", "mp4", "avi"].contains(&candidate.to_ascii_lowercase().as_str())
        {
            return Some(candidate.to_string());
        }
    }
    None
}

fn clean_title(spaced: &str, year: Option<u16>, fansub: bool, video: bool) -> String {
    let mut text = spaced.to_string();
    if fansub {
        // Fansub names: "[Group] Title - 12 (1080p)" -> "Title".
        text = LEADING_GROUP.replace(&text, "").to_string();
        if let Some(idx) = text.rfind(" - ") {
            let right = text[idx + 3..].trim();
            if right.chars().take_while(|c| c.is_ascii_digit()).count() >= 1 {
                text = text[..idx].to_string();
            }
        }
    }
    for (pattern, _) in QUALITY.iter() {
        text = pattern.replace_all(&text, " ").to_string();
    }
    for (pattern, _) in SOURCE.iter() {
        text = pattern.replace_all(&text, " ").to_string();
    }
    for (pattern, _) in CODEC.iter() {
        text = pattern.replace_all(&text, " ").to_string();
    }
    for (pattern, _) in AUDIO.iter() {
        text = pattern.replace_all(&text, " ").to_string();
    }
    // Language tags in the technical tail are metadata, not part of the title.
    if let Some(start) = TAGS_START.find(&text).map(|m| m.start()).filter(|start| *start > 0) {
        let (head, tail) = text.split_at(start);
        let mut cleaned_tail = tail.to_string();
        for (_, pattern) in LANGUAGES.iter() {
            cleaned_tail = pattern.replace_all(&cleaned_tail, " ").to_string();
        }
        cleaned_tail = MULTI.replace_all(&cleaned_tail, " ").to_string();
        cleaned_tail = NORDIC.replace_all(&cleaned_tail, " ").to_string();
        text = format!("{head}{cleaned_tail}");
    }
    if video {
        text = CHANNEL_LAYOUT.replace_all(&text, " ").to_string();
    }
    text = HDR10_PLUS_TAG.replace_all(&text, " ").to_string();
    text = STREAM_SERVICES.replace_all(&text, " ").to_string();
    text = CLEAN_TAGS.replace_all(&text, " ").to_string();
    text = BRACKETS.replace_all(&text, " ").to_string();
    text = PARENS.replace_all(&text, " ").to_string();
    if let Some(year) = year {
        let year = year.to_string();
        text = text.split_whitespace().filter(|word| *word != year).collect::<Vec<_>>().join(" ");
    }
    text = EPISODE_TAG_STRIP.replace_all(&text, " ").to_string();
    text = X_TAG_STRIP.replace_all(&text, " ").to_string();
    text = SEASON_TAG_STRIP.replace_all(&text, " ").to_string();
    text = COMPLETE_TAG_STRIP.replace_all(&text, " ").to_string();
    text = TRAILING_GROUP.replace(&text, "").to_string();
    text = text.replace(['.', '_'], " ").replace(['-', '–', '—'], " ").split_whitespace().collect::<Vec<_>>().join(" ");
    if text.is_empty() { spaced.trim().to_string() } else { text }
}

fn extension(spaced: &str) -> Option<String> {
    let token = spaced.split_whitespace().last()?;
    let (_, ext) = token.rsplit_once('.')?;
    let lower = ext.to_ascii_lowercase();
    if lower.len() >= 2 && lower.len() <= 4 && lower.chars().all(|c| c.is_ascii_alphanumeric()) {
        Some(lower)
    } else {
        None
    }
}

fn classify(
    ext: Option<&str>,
    resolution: &Option<String>,
    source: &Option<String>,
    season: Option<u16>,
    episode: Option<u16>,
    fansub: bool,
) -> ReleaseKind {
    if let Some(ext) = ext {
        if ["epub", "pdf", "mobi", "azw3", "cbz", "cbr", "djvu"].contains(&ext) {
            return ReleaseKind::Book;
        }
        if ["flac", "mp3", "m4a", "ogg", "wav", "opus", "aac"].contains(&ext)
            && resolution.is_none()
            && source.is_none()
            && season.is_none()
            && episode.is_none()
        {
            return ReleaseKind::Music;
        }
        if ["exe", "msi", "dmg", "pkg", "deb", "rpm", "apk", "iso"].contains(&ext) {
            return ReleaseKind::Software;
        }
    }
    if fansub {
        return ReleaseKind::Anime;
    }
    if season.is_some() || episode.is_some() {
        return ReleaseKind::Series;
    }
    if resolution.is_some() || source.is_some() {
        return ReleaseKind::Movie;
    }
    ReleaseKind::Movie
}

/// Parse a raw release, torrent or file name.
pub fn parse_release(raw: &str) -> ParsedRelease {
    let original = raw.trim();
    let mut spaced = original.to_string();
    // Keep the extension for classification, then strip it from the working name.
    let ext = extension(&spaced);
    if let Some(ext) = &ext {
        let suffix = format!(".{ext}");
        if spaced.to_ascii_lowercase().ends_with(&suffix) {
            spaced.truncate(spaced.len() - suffix.len());
        }
    }
    spaced = spaced.replace(['.', '_'], " ");
    let year = find_year(&spaced).filter(|y| *y >= 1900);
    let (season, mut episode, episode_end, mut complete) = find_episode(&spaced);
    let fansub = FANSUB.is_match(original);
    if fansub
        && episode.is_none()
        && let Some(caps) = FANSUB_EPISODE.captures(original)
    {
        episode = caps.get(1).and_then(|m| m.as_str().parse().ok());
    }
    if fansub && complete {
        complete = false;
    }
    let resolution = QUALITY.iter().find(|(re, _)| re.is_match(&spaced)).map(|(_, value)| (*value).to_string());
    let source = SOURCE.iter().find(|(re, _)| re.is_match(&spaced)).map(|(_, value)| (*value).to_string());
    let codec = CODEC.iter().find(|(re, _)| re.is_match(&spaced)).map(|(_, value)| (*value).to_string());
    let audio = AUDIO.iter().find(|(re, _)| re.is_match(&spaced)).map(|(_, value)| (*value).to_string());
    let hdr = {
        let lower = spaced.to_ascii_lowercase();
        if lower.contains("dolby vision") || lower.contains("dovi") || DV_WORD.is_match(&spaced) {
            Some("DV".to_string())
        } else if HDR10PLUS_WORD.is_match(&spaced) {
            Some("HDR10+".to_string())
        } else if HDR10_WORD.is_match(&spaced) {
            Some("HDR10".to_string())
        } else if HDR_WORD.is_match(&spaced) {
            Some("HDR".to_string())
        } else {
            None
        }
    };
    let (languages, multi) = detect_languages(&spaced);
    let group = find_group(original).or_else(|| find_group(&spaced));
    let kind = classify(ext.as_deref(), &resolution, &source, season, episode, fansub);
    let title = clean_title(
        &spaced,
        year,
        fansub,
        matches!(kind, ReleaseKind::Movie | ReleaseKind::Series | ReleaseKind::Anime),
    );
    if fansub && season.is_none() && episode.is_some() && complete {
        complete = false;
    }
    // A bare season marker with no episode stays a pack; a year is not a season.
    if season.is_some() && episode.is_none() && !complete {
        complete = true;
    }
    ParsedRelease {
        raw: original.to_string(),
        title,
        year,
        resolution,
        source,
        codec,
        hdr,
        audio,
        group,
        languages,
        multi,
        season: if season.is_some() && kind == ReleaseKind::Music { None } else { season },
        episode: if kind == ReleaseKind::Music { None } else { episode },
        episode_end,
        complete,
        kind,
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn parses_sintel() {
        let p = parse_release("Sintel");
        assert_eq!(p.title, "Sintel");
        assert_eq!(p.kind, ReleaseKind::Movie);
        assert_eq!(p.year, None);
    }

    #[test]
    fn parses_scene_movie_tags() {
        let p = parse_release("The.Matrix.1999.2160p.UHD.BluRay.REMUX.DV.HDR.TrueHD.7.1.Atmos.x265-GROUP");
        assert_eq!(p.title, "The Matrix");
        assert_eq!(p.year, Some(1999));
        assert_eq!(p.resolution.as_deref(), Some("2160p"));
        assert_eq!(p.source.as_deref(), Some("REMUX"));
        assert_eq!(p.codec.as_deref(), Some("x265"));
        assert_eq!(p.hdr.as_deref(), Some("DV"));
        assert_eq!(p.audio.as_deref(), Some("Atmos"));
        assert_eq!(p.group.as_deref(), Some("GROUP"));
        assert_eq!(p.kind, ReleaseKind::Movie);
    }

    #[test]
    fn parses_series_episode_and_languages() {
        let p = parse_release("Severance.S02E03.FRENCH.1080p.WEB-DL.DDP5.1.H.264-GRP");
        assert_eq!(p.title, "Severance");
        assert_eq!(p.season, Some(2));
        assert_eq!(p.episode, Some(3));
        assert_eq!(p.resolution.as_deref(), Some("1080p"));
        assert_eq!(p.languages, vec!["fr"]);
        assert_eq!(p.kind, ReleaseKind::Series);
    }

    #[test]
    fn parses_anime_fansub() {
        let p = parse_release("[SubsPlease] Frieren - 12 (1080p) [ABCDEF12].mkv");
        assert_eq!(p.title, "Frieren");
        assert_eq!(p.episode, Some(12));
        assert_eq!(p.resolution.as_deref(), Some("1080p"));
        assert_eq!(p.group.as_deref(), Some("SubsPlease"));
        assert_eq!(p.kind, ReleaseKind::Anime);
    }

    #[test]
    fn classifies_non_video_releases() {
        assert_eq!(parse_release("Artist - Album (2024).FLAC").kind, ReleaseKind::Music);
        assert_eq!(parse_release("Some Author - A Book.epub").kind, ReleaseKind::Book);
        assert_eq!(parse_release("Tool v1.2.3 Setup.exe").kind, ReleaseKind::Software);
    }

    #[test]
    fn normalizes_titles() {
        assert_eq!(normalize_title("Amélie & Friends!"), "amelie friends");
    }
}
