//! Generated grammar-template corpus (2,000 names) with exact field
//! expectations. See `fixtures/generate_corpus.py` and `docs/GAPS.md` for the
//! human-reviewed seed set and remaining review work.

use std::collections::HashSet;

use qntm_parse::{ReleaseKind, parse_release};

fn kind(value: &str) -> ReleaseKind {
    match value {
        "movie" => ReleaseKind::Movie,
        "series" => ReleaseKind::Series,
        "anime" => ReleaseKind::Anime,
        "music" => ReleaseKind::Music,
        "book" => ReleaseKind::Book,
        "software" => ReleaseKind::Software,
        other => panic!("unknown kind {other}"),
    }
}

fn opt(value: &str) -> Option<String> {
    if value.is_empty() { None } else { Some(value.to_string()) }
}

fn number(value: &str) -> Option<u16> {
    if value.is_empty() { None } else { Some(value.parse().expect("number")) }
}

#[test]
fn generated_corpus_matches_exact_expectations() {
    let text = include_str!("fixtures/corpus-v1.tsv");
    let mut count = 0usize;
    let mut seen = HashSet::new();
    let mut failures = Vec::new();
    for (line_no, line) in text.lines().enumerate() {
        if line.trim().is_empty() || line.starts_with('#') {
            continue;
        }
        let cols: Vec<&str> = line.split('\t').collect();
        assert_eq!(cols.len(), 16, "line {} has {} columns", line_no + 1, cols.len());
        let raw = cols[0];
        assert!(seen.insert(raw.to_string()), "duplicate raw name at line {}", line_no + 1);
        let expected_languages: Vec<String> =
            cols[14].split(',').filter(|value| !value.is_empty()).map(str::to_string).collect();
        let parsed = parse_release(raw);
        let mut diff = Vec::new();
        macro_rules! check {
            ($label:literal, $actual:expr, $expected:expr) => {{
                let actual = $actual;
                let expected = $expected;
                if actual != expected {
                    diff.push(format!("{} {:?} != {:?}", $label, actual, expected));
                }
            }};
        }
        check!("title", parsed.title, cols[1].to_string());
        check!("kind", parsed.kind, kind(cols[2]));
        check!("year", parsed.year, number(cols[3]));
        check!("resolution", parsed.resolution, opt(cols[4]));
        check!("source", parsed.source, opt(cols[5]));
        check!("codec", parsed.codec, opt(cols[6]));
        check!("hdr", parsed.hdr, opt(cols[7]));
        check!("audio", parsed.audio, opt(cols[8]));
        check!("season", parsed.season, number(cols[9]));
        check!("episode", parsed.episode, number(cols[10]));
        check!("episode_end", parsed.episode_end, number(cols[11]));
        check!("complete", parsed.complete, cols[12] == "true");
        check!("group", parsed.group, opt(cols[13]));
        check!("languages", parsed.languages, expected_languages);
        check!("multi", parsed.multi, cols[15] == "true");
        if !diff.is_empty() {
            failures.push(format!("{raw}: {}", diff.join(", ")));
        }
        count += 1;
    }
    assert_eq!(count, 2000, "fixture must hold 2,000 names");
    assert!(
        failures.is_empty(),
        "{} / {count} corpus failures:\n{}",
        failures.len(),
        failures.iter().take(40).cloned().collect::<Vec<_>>().join("\n")
    );
}
