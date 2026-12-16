//! Catalog matching (TMDB / AniList and later catalogs).
//!
//! Phase 0 seam: the [`Catalog`] trait and a deterministic candidate matcher
//! with evidence and confidence scores. Concrete HTTP catalog adapters are
//! tracked in `docs/GAPS.md`.

use std::future::Future;
use std::pin::Pin;

use qntm_parse::{ParsedRelease, ReleaseKind, normalize_title};
use serde::{Deserialize, Serialize};
use thiserror::Error;

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct CatalogItem {
    /// Catalog-native id (TMDB id, AniList id, IMDb id, …).
    pub id: String,
    pub title: String,
    pub year: Option<u16>,
    /// `movie` / `series` / `anime` / `music` / `book` / `software` / `other`.
    pub kind: Option<String>,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct CatalogQuery {
    pub title: String,
    pub year: Option<u16>,
    pub kind: Option<String>,
}

impl From<&ParsedRelease> for CatalogQuery {
    fn from(release: &ParsedRelease) -> Self {
        Self { title: release.title.clone(), year: release.year, kind: Some(release.kind.as_str().to_string()) }
    }
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct MatchDecision {
    /// The catalog item id chosen.
    pub catalog_id: String,
    pub catalog_title: String,
    /// 0..1 confidence, higher is better.
    pub confidence: f32,
    /// Why this candidate won: title, year and kind comparisons.
    pub evidence: Vec<String>,
}

#[derive(Debug, Error)]
pub enum MatchError {
    #[error("catalog request failed: {0}")]
    Request(String),
    #[error("catalog returned an invalid response: {0}")]
    Response(String),
}

/// A metadata catalog adapter (TMDB, AniList, …). Implementations must be
/// polite to their upstream and cache aggressively; the trait is boxable so
/// callers can pass any set of catalogs.
pub trait Catalog: Send + Sync {
    fn name(&self) -> &str;
    fn search<'a>(
        &'a self,
        query: &'a CatalogQuery,
    ) -> Pin<Box<dyn Future<Output = Result<Vec<CatalogItem>, MatchError>> + Send + 'a>>;
}

fn year_bonus(release_year: Option<u16>, candidate_year: Option<u16>) -> (f32, Option<String>) {
    match (release_year, candidate_year) {
        (Some(a), Some(b)) if a == b => (0.15, Some(format!("year match ({a})"))),
        (Some(a), Some(b)) if a.abs_diff(b) == 1 => (0.02, Some(format!("year close ({a} vs {b})"))),
        (Some(a), Some(b)) => (-0.35, Some(format!("year mismatch ({a} vs {b})"))),
        _ => (0.0, None),
    }
}

fn kind_bonus(release: &ParsedRelease, candidate_kind: Option<&str>) -> (f32, Option<String>) {
    let Some(kind) = candidate_kind else {
        return (0.0, None);
    };
    let same = match release.kind {
        ReleaseKind::Series | ReleaseKind::Anime => matches!(kind, "series" | "anime" | "tv"),
        ReleaseKind::Movie => matches!(kind, "movie" | "film"),
        ReleaseKind::Music => kind == "music",
        ReleaseKind::Book => kind == "book",
        ReleaseKind::Software => kind == "software",
        ReleaseKind::Other => true,
    };
    if same {
        (0.05, Some(format!("kind match ({kind})")))
    } else {
        (-0.25, Some(format!("kind mismatch ({} vs {kind})", release.kind.as_str())))
    }
}

/// Pick the best matching catalog item for a parsed release, or `None` when
/// no candidate reaches the conservative confidence floor.
///
/// Matching is deterministic: normalized title equality (with a small
/// tolerance for prefix/word subsets) plus year and kind evidence. Unmatched
/// releases are intentionally not dropped by the index; callers simply leave
/// them raw-file searchable.
pub fn best_match(release: &ParsedRelease, candidates: &[CatalogItem]) -> Option<MatchDecision> {
    let wanted = normalize_title(&release.title);
    if wanted.is_empty() {
        return None;
    }
    let wanted_tokens: Vec<&str> = wanted.split(' ').collect();
    let mut best: Option<MatchDecision> = None;
    for candidate in candidates {
        let got = normalize_title(&candidate.title);
        if got.is_empty() {
            continue;
        }
        let mut evidence = Vec::new();
        let mut score: f32;
        if got == wanted {
            score = 1.0;
            evidence.push("normalized title exact match".to_string());
        } else {
            let got_tokens: Vec<&str> = got.split(' ').collect();
            let shared = wanted_tokens.iter().filter(|token| got_tokens.contains(token)).count();
            let coverage = shared as f32 / wanted_tokens.len().max(1) as f32;
            if coverage < 0.6 {
                continue;
            }
            score = 0.55 + 0.35 * coverage;
            evidence.push(format!("title token coverage {:.2}", coverage));
            if got.starts_with(&wanted) || wanted.starts_with(&got) {
                score += 0.05;
                evidence.push("title prefix match".to_string());
            }
        }
        let (y_bonus, y_evidence) = year_bonus(release.year, candidate.year);
        score += y_bonus;
        if let Some(note) = y_evidence {
            evidence.push(note);
        }
        let (k_bonus, k_evidence) = kind_bonus(release, candidate.kind.as_deref());
        score += k_bonus;
        if let Some(note) = k_evidence {
            evidence.push(note);
        }
        let confidence = score.clamp(0.0, 1.0);
        if confidence < 0.5 {
            continue;
        }
        let decision = MatchDecision {
            catalog_id: candidate.id.clone(),
            catalog_title: candidate.title.clone(),
            confidence,
            evidence,
        };
        if best.as_ref().is_none_or(|current| decision.confidence > current.confidence) {
            best = Some(decision);
        }
    }
    best
}

#[cfg(test)]
mod tests {
    use super::*;
    use qntm_parse::parse_release;

    fn item(id: &str, title: &str, year: Option<u16>, kind: &str) -> CatalogItem {
        CatalogItem { id: id.into(), title: title.into(), year, kind: Some(kind.into()) }
    }

    #[test]
    fn exact_title_and_year_wins() {
        let release = parse_release("The.Matrix.1999.1080p.BluRay.x264-GRP");
        let candidates = vec![
            item("603", "The Matrix", Some(1999), "movie"),
            item("605", "The Matrix Reloaded", Some(2003), "movie"),
        ];
        let decision = best_match(&release, &candidates).expect("match");
        assert_eq!(decision.catalog_id, "603");
        assert!(decision.confidence >= 0.99);
        assert!(decision.evidence.iter().any(|e| e.contains("year match")));
    }

    #[test]
    fn year_disambiguates_remakes() {
        let release = parse_release("Dune.2021.2160p.WEB-DL.x265-GRP");
        let candidates = vec![item("841", "Dune", Some(1984), "movie"), item("438631", "Dune", Some(2021), "movie")];
        let decision = best_match(&release, &candidates).expect("match");
        assert_eq!(decision.catalog_id, "438631");
    }

    #[test]
    fn accents_fold_and_kind_helps_anime() {
        let release = parse_release("[SubsPlease] Frieren - 12 (1080p) [ABCDEF12].mkv");
        let candidates = vec![item("154587", "Frieren: Beyond Journey's End", None, "anime")];
        let decision = best_match(&release, &candidates).expect("prefix should match");
        assert_eq!(decision.catalog_id, "154587");
        let amelie = parse_release("Amélie.2001.1080p.BluRay.x264-GRP");
        let candidate = vec![item("194", "Amelie", Some(2001), "movie")];
        assert_eq!(best_match(&amelie, &candidate).unwrap().catalog_id, "194");
    }

    #[test]
    fn unrelated_titles_do_not_match() {
        let release = parse_release("Completely.Different.Film.2024.1080p.WEB-DL.x264-GRP");
        let candidates = vec![item("1", "Sintel", Some(2010), "movie")];
        assert!(best_match(&release, &candidates).is_none());
    }
}
