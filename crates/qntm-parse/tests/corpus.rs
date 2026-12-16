//! Initial hand-checked parser corpus (Phase 2 grows this to ≥2,000 names).
//! Exact-match expectations are asserted per field group to keep failures
//! readable.

use qntm_parse::{ReleaseKind, parse_release};

#[derive(Debug)]
struct Case {
    raw: &'static str,
    title: &'static str,
    kind: ReleaseKind,
    year: Option<u16>,
    resolution: Option<&'static str>,
    source: Option<&'static str>,
    codec: Option<&'static str>,
    season: Option<u16>,
    episode: Option<u16>,
    languages: &'static [&'static str],
    group: Option<&'static str>,
}

const CASES: &[Case] = &[
    Case {
        raw: "Sintel",
        title: "Sintel",
        kind: ReleaseKind::Movie,
        year: None,
        resolution: None,
        source: None,
        codec: None,
        season: None,
        episode: None,
        languages: &[],
        group: None,
    },
    Case {
        raw: "Big.Buck.Bunny.2008.1080p.BluRay.x264-SPARKS",
        title: "Big Buck Bunny",
        kind: ReleaseKind::Movie,
        year: Some(2008),
        resolution: Some("1080p"),
        source: Some("BluRay"),
        codec: Some("x264"),
        season: None,
        episode: None,
        languages: &[],
        group: Some("SPARKS"),
    },
    Case {
        raw: "Tears.of.Steel.2012.2160p.WEB-DL.DD5.1.H.265-GROUP",
        title: "Tears of Steel",
        kind: ReleaseKind::Movie,
        year: Some(2012),
        resolution: Some("2160p"),
        source: Some("WEB-DL"),
        codec: Some("x265"),
        season: None,
        episode: None,
        languages: &[],
        group: Some("GROUP"),
    },
    Case {
        raw: "The.Matrix.1999.1080p.BluRay.x264-GRP",
        title: "The Matrix",
        kind: ReleaseKind::Movie,
        year: Some(1999),
        resolution: Some("1080p"),
        source: Some("BluRay"),
        codec: Some("x264"),
        season: None,
        episode: None,
        languages: &[],
        group: Some("GRP"),
    },
    Case {
        raw: "The.Matrix.Reloaded.2003.720p.WEBRip.x265-RARBG",
        title: "The Matrix Reloaded",
        kind: ReleaseKind::Movie,
        year: Some(2003),
        resolution: Some("720p"),
        source: Some("WEBRip"),
        codec: Some("x265"),
        season: None,
        episode: None,
        languages: &[],
        group: Some("RARBG"),
    },
    Case {
        raw: "Inception.2010.2160p.UHD.BluRay.REMUX.HDR.HEVC.DTS-HD.MA.5.1-FGT",
        title: "Inception",
        kind: ReleaseKind::Movie,
        year: Some(2010),
        resolution: Some("2160p"),
        source: Some("REMUX"),
        codec: Some("x265"),
        season: None,
        episode: None,
        languages: &[],
        group: Some("FGT"),
    },
    Case {
        raw: "Dune.2021.1080p.WEB-DL.DDP5.1.Atmos.H.264-FLUX",
        title: "Dune",
        kind: ReleaseKind::Movie,
        year: Some(2021),
        resolution: Some("1080p"),
        source: Some("WEB-DL"),
        codec: Some("x264"),
        season: None,
        episode: None,
        languages: &[],
        group: Some("FLUX"),
    },
    Case {
        raw: "The.French.Dispatch.2021.1080p.BluRay.x264-GROUP",
        title: "The French Dispatch",
        kind: ReleaseKind::Movie,
        year: Some(2021),
        resolution: Some("1080p"),
        source: Some("BluRay"),
        codec: Some("x264"),
        season: None,
        episode: None,
        languages: &[],
        group: Some("GROUP"),
    },
    Case {
        raw: "Amélie.2001.1080p.BluRay.x264-GROUP",
        title: "Amélie",
        kind: ReleaseKind::Movie,
        year: Some(2001),
        resolution: Some("1080p"),
        source: Some("BluRay"),
        codec: Some("x264"),
        season: None,
        episode: None,
        languages: &[],
        group: Some("GROUP"),
    },
    Case {
        raw: "Severance.S02E03.1080p.WEB-DL.DDP5.1.H.264-GRP",
        title: "Severance",
        kind: ReleaseKind::Series,
        year: None,
        resolution: Some("1080p"),
        source: Some("WEB-DL"),
        codec: Some("x264"),
        season: Some(2),
        episode: Some(3),
        languages: &[],
        group: Some("GRP"),
    },
    Case {
        raw: "The.Office.US.S05E14.720p.HDTV.x264-LOL",
        title: "The Office US",
        kind: ReleaseKind::Series,
        year: None,
        resolution: Some("720p"),
        source: Some("HDTV"),
        codec: Some("x264"),
        season: Some(5),
        episode: Some(14),
        languages: &[],
        group: Some("LOL"),
    },
    Case {
        raw: "Breaking.Bad.S01.1080p.BluRay.x264-GROUP",
        title: "Breaking Bad",
        kind: ReleaseKind::Series,
        year: None,
        resolution: Some("1080p"),
        source: Some("BluRay"),
        codec: Some("x264"),
        season: Some(1),
        episode: None,
        languages: &[],
        group: Some("GROUP"),
    },
    Case {
        raw: "Friends.Season.10.720p.WEB-DL.x264-GRP",
        title: "Friends",
        kind: ReleaseKind::Series,
        year: None,
        resolution: Some("720p"),
        source: Some("WEB-DL"),
        codec: Some("x264"),
        season: Some(10),
        episode: None,
        languages: &[],
        group: Some("GRP"),
    },
    Case {
        raw: "Show.Name.1x02.1080p.WEB-DL.x264-GRP",
        title: "Show Name",
        kind: ReleaseKind::Series,
        year: None,
        resolution: Some("1080p"),
        source: Some("WEB-DL"),
        codec: Some("x264"),
        season: Some(1),
        episode: Some(2),
        languages: &[],
        group: Some("GRP"),
    },
    Case {
        raw: "Severance.S02E03.FRENCH.1080p.WEB-DL.DDP5.1.H.264-GRP",
        title: "Severance",
        kind: ReleaseKind::Series,
        year: None,
        resolution: Some("1080p"),
        source: Some("WEB-DL"),
        codec: Some("x264"),
        season: Some(2),
        episode: Some(3),
        languages: &["fr"],
        group: Some("GRP"),
    },
    Case {
        raw: "Dark.S03.GERMAN.1080p.NF.WEB-DL.DDP5.1.x264-GROUP",
        title: "Dark",
        kind: ReleaseKind::Series,
        year: None,
        resolution: Some("1080p"),
        source: Some("WEB-DL"),
        codec: Some("x264"),
        season: Some(3),
        episode: None,
        languages: &["de"],
        group: Some("GROUP"),
    },
    Case {
        raw: "[SubsPlease] Frieren - 12 (1080p) [ABCDEF12].mkv",
        title: "Frieren",
        kind: ReleaseKind::Anime,
        year: None,
        resolution: Some("1080p"),
        source: None,
        codec: None,
        season: None,
        episode: Some(12),
        languages: &[],
        group: Some("SubsPlease"),
    },
    Case {
        raw: "[Erai-raws] One Piece - 1100 [1080p][Multiple Subtitle].mkv",
        title: "One Piece",
        kind: ReleaseKind::Anime,
        year: None,
        resolution: Some("1080p"),
        source: None,
        codec: None,
        season: None,
        episode: Some(1100),
        languages: &[],
        group: Some("Erai-raws"),
    },
    Case {
        raw: "Artist - Album (2024).FLAC",
        title: "Artist Album",
        kind: ReleaseKind::Music,
        year: Some(2024),
        resolution: None,
        source: None,
        codec: None,
        season: None,
        episode: None,
        languages: &[],
        group: None,
    },
    Case {
        raw: "Some Author - A Book.epub",
        title: "Some Author A Book",
        kind: ReleaseKind::Book,
        year: None,
        resolution: None,
        source: None,
        codec: None,
        season: None,
        episode: None,
        languages: &[],
        group: None,
    },
    Case {
        raw: "Tool v1.2.3 Setup.exe",
        title: "Tool v1 2 3 Setup",
        kind: ReleaseKind::Software,
        year: None,
        resolution: None,
        source: None,
        codec: None,
        season: None,
        episode: None,
        languages: &[],
        group: None,
    },
    Case {
        raw: "Movie.2020.1080p.HDCAM.x264-GRP",
        title: "Movie",
        kind: ReleaseKind::Movie,
        year: Some(2020),
        resolution: Some("1080p"),
        source: Some("HDCAM"),
        codec: Some("x264"),
        season: None,
        episode: None,
        languages: &[],
        group: Some("GRP"),
    },
    Case {
        raw: "Movie.2020.2160p.WEB-DL.DV.HDR10+.AV1.TrueHD.7.1.Atmos-GRP",
        title: "Movie",
        kind: ReleaseKind::Movie,
        year: Some(2020),
        resolution: Some("2160p"),
        source: Some("WEB-DL"),
        codec: Some("AV1"),
        season: None,
        episode: None,
        languages: &[],
        group: Some("GRP"),
    },
    Case {
        raw: "Anime.Movie.2022.MULTi.1080p.WEB-DL.x265-GRP",
        title: "Anime Movie",
        kind: ReleaseKind::Movie,
        year: Some(2022),
        resolution: Some("1080p"),
        source: Some("WEB-DL"),
        codec: Some("x265"),
        season: None,
        episode: None,
        languages: &[],
        group: Some("GRP"),
    },
    Case {
        raw: "Show.S01E02E03.1080p.WEB-DL.x264-GRP",
        title: "Show",
        kind: ReleaseKind::Series,
        year: None,
        resolution: Some("1080p"),
        source: Some("WEB-DL"),
        codec: Some("x264"),
        season: Some(1),
        episode: Some(2),
        languages: &[],
        group: Some("GRP"),
    },
];

#[test]
fn corpus_matches_hand_checked_expectations() {
    let mut failures = Vec::new();
    for case in CASES {
        let parsed = parse_release(case.raw);
        let mut mismatches = Vec::new();
        if parsed.title != case.title {
            mismatches.push(format!("title {:?} != {:?}", parsed.title, case.title));
        }
        if parsed.kind != case.kind {
            mismatches.push(format!("kind {:?} != {:?}", parsed.kind, case.kind));
        }
        if parsed.year != case.year {
            mismatches.push(format!("year {:?} != {:?}", parsed.year, case.year));
        }
        if parsed.resolution.as_deref() != case.resolution {
            mismatches.push(format!("resolution {:?} != {:?}", parsed.resolution, case.resolution));
        }
        if parsed.source.as_deref() != case.source {
            mismatches.push(format!("source {:?} != {:?}", parsed.source, case.source));
        }
        if parsed.codec.as_deref() != case.codec {
            mismatches.push(format!("codec {:?} != {:?}", parsed.codec, case.codec));
        }
        if parsed.season != case.season {
            mismatches.push(format!("season {:?} != {:?}", parsed.season, case.season));
        }
        if parsed.episode != case.episode {
            mismatches.push(format!("episode {:?} != {:?}", parsed.episode, case.episode));
        }
        let languages: Vec<&str> = parsed.languages.iter().map(String::as_str).collect();
        if languages != case.languages {
            mismatches.push(format!("languages {:?} != {:?}", languages, case.languages));
        }
        if parsed.group.as_deref() != case.group {
            mismatches.push(format!("group {:?} != {:?}", parsed.group, case.group));
        }
        if !mismatches.is_empty() {
            failures.push(format!("{}: {}", case.raw, mismatches.join(", ")));
        }
    }
    assert!(failures.is_empty(), "{} parser mismatch(es):\n{}", failures.len(), failures.join("\n"));
}

#[test]
fn corpus_is_big_enough_to_be_a_respectable_scaffold() {
    assert!(CASES.len() >= 24);
    assert_eq!(CASES.len(), 25);
}
