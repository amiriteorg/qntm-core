//! Community-curated Undernet catalog: operator-readable JSON with explicit scope, tags,
//! politeness limits and Tor requirements for each source.

use std::collections::HashSet;
use std::path::Path;
use std::sync::Arc;

use regex::Regex;
use serde::{Deserialize, Serialize};
use url::Url;

pub const CATALOG_SCHEMA: &str = "qntm-undernet-catalog/v1";
pub const KNOWN_KINDS: &[&str] = &["forum", "wiki", "zine", "archive", "mailing-list", "blog", "other"];

#[derive(Debug, thiserror::Error)]
pub enum CatalogError {
    #[error("catalog io error: {0}")]
    Io(#[from] std::io::Error),
    #[error("catalog json error: {0}")]
    Json(#[from] serde_json::Error),
    #[error("catalog schema must be {CATALOG_SCHEMA}, got {0:?}")]
    Schema(String),
    #[error("invalid source {id:?}: {message}")]
    Source { id: String, message: String },
    #[error("invalid scope pattern for source {id:?}: {message}")]
    Pattern { id: String, message: String },
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct Catalog {
    pub schema: String,
    #[serde(default)]
    pub sources: Vec<Source>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct Source {
    pub id: String,
    pub name: String,
    pub home: String,
    pub kind: String,
    #[serde(default)]
    pub tags: Vec<String>,
    #[serde(default)]
    pub lang: Option<String>,
    /// Regexes that a URL must match (all URLs if empty).
    #[serde(default)]
    pub include: Vec<String>,
    /// Regexes that exclude a URL.
    #[serde(default)]
    pub exclude: Vec<String>,
    /// Extra seed URLs (feeds, indexes, archive pages) besides the home page.
    #[serde(default)]
    pub seeds: Vec<String>,
    #[serde(default)]
    pub max_depth: Option<u32>,
    #[serde(default)]
    pub max_pages: Option<u32>,
    /// Route requests for this source through the configured Tor SOCKS proxy.
    #[serde(default)]
    pub tor: bool,
    #[serde(default)]
    pub notes: Option<String>,
}

/// Compiled scope for a source, reused by every crawl worker.
#[derive(Debug, Clone)]
pub struct Scope {
    pub source_id: String,
    pub name: String,
    pub host: String,
    pub kind: String,
    pub tags: Vec<String>,
    pub lang: Option<String>,
    include: Vec<Regex>,
    exclude: Vec<Regex>,
    pub tor: bool,
    pub max_depth: u32,
    pub max_pages: Option<u32>,
}

fn normalize_host(host: &str) -> String {
    let lower = host.to_ascii_lowercase();
    lower.strip_prefix("www.").unwrap_or(&lower).to_string()
}

fn parse_http_url(raw: &str) -> Result<Url, String> {
    let url = Url::parse(raw).map_err(|error| format!("not a valid URL ({raw:?}): {error}"))?;
    if url.scheme() != "http" && url.scheme() != "https" {
        return Err(format!("only http(s) URLs are allowed: {raw:?}"));
    }
    if !url.username().is_empty() || url.password().is_some() {
        return Err("URLs with embedded credentials are not allowed".into());
    }
    if url.host_str().is_none() {
        return Err("URL has no host".into());
    }
    Ok(url)
}

/// Canonical form used for dedupe and frontier identity: lowercase host, no fragment,
/// no tracking parameters and no trailing slash (except the root).
pub fn canonical_url(raw: &str, base: Option<&str>) -> Result<String, String> {
    let joined = match base {
        Some(base) => Url::parse(base)
            .map_err(|error| format!("invalid base URL {base:?}: {error}"))?
            .join(raw)
            .map_err(|error| format!("invalid relative URL {raw:?}: {error}"))?,
        None => Url::parse(raw).map_err(|error| format!("invalid URL {raw:?}: {error}"))?,
    };
    let mut url = parse_http_url(joined.as_str())?;
    url.set_fragment(None);
    url.set_username("").map_err(|_| "could not clear username".to_string())?;
    url.set_password(None).map_err(|_| "could not clear password".to_string())?;
    if (url.scheme() == "http" && url.port() == Some(80)) || (url.scheme() == "https" && url.port() == Some(443)) {
        let _ = url.set_port(None);
    }
    let kept: Vec<(String, String)> = url
        .query_pairs()
        .filter(|(key, _)| {
            let key = key.to_ascii_lowercase();
            !key.starts_with("utm_") && !matches!(key.as_str(), "fbclid" | "gclid" | "ref" | "ref_src")
        })
        .map(|(key, value)| (key.into_owned(), value.into_owned()))
        .collect();
    if kept.is_empty() {
        url.set_query(None);
    } else {
        let mut pairs = url.query_pairs_mut();
        pairs.clear();
        for (key, value) in kept {
            pairs.append_pair(&key, &value);
        }
    }
    let path = url.path().trim_end_matches('/').to_string();
    if path.is_empty() {
        url.set_path("/");
    } else {
        url.set_path(&path);
    }
    Ok(url.to_string())
}

pub fn host_of(url: &Url) -> String {
    url.host_str().map(normalize_host).unwrap_or_default()
}

pub fn is_onion(url: &Url) -> bool {
    url.host_str().is_some_and(|host| host.to_ascii_lowercase().ends_with(".onion"))
}

impl Catalog {
    pub fn load(path: &Path) -> Result<Self, CatalogError> {
        let text = std::fs::read_to_string(path)?;
        Self::parse(&text)
    }

    pub fn parse(text: &str) -> Result<Self, CatalogError> {
        let catalog: Catalog = serde_json::from_str(text)?;
        catalog.validate()?;
        Ok(catalog)
    }

    pub fn validate(&self) -> Result<(), CatalogError> {
        if self.schema != CATALOG_SCHEMA {
            return Err(CatalogError::Schema(self.schema.clone()));
        }
        let mut ids = HashSet::new();
        for source in &self.sources {
            let id = source.id.clone();
            if source.id.is_empty()
                || source.id.len() > 64
                || !source.id.chars().all(|c| c.is_ascii_alphanumeric() || c == '-' || c == '_')
            {
                return Err(CatalogError::Source { id, message: "id must be 1-64 ASCII letters/digits/-/_".into() });
            }
            if !ids.insert(source.id.clone()) {
                return Err(CatalogError::Source { id, message: "duplicate source id".into() });
            }
            if source.name.trim().is_empty() {
                return Err(CatalogError::Source { id, message: "name is required".into() });
            }
            if !KNOWN_KINDS.contains(&source.kind.as_str()) {
                return Err(CatalogError::Source {
                    id,
                    message: format!("kind must be one of {}", KNOWN_KINDS.join(", ")),
                });
            }
            for tag in &source.tags {
                if tag.trim().is_empty() || tag.len() > 40 {
                    return Err(CatalogError::Source { id, message: "tags must be 1-40 characters".into() });
                }
            }
            let home =
                parse_http_url(&source.home).map_err(|message| CatalogError::Source { id: id.clone(), message })?;
            if is_onion(&home) && !source.tor {
                return Err(CatalogError::Source { id, message: "onion sources must set tor: true".into() });
            }
            for seed in &source.seeds {
                let seed_url =
                    parse_http_url(seed).map_err(|message| CatalogError::Source { id: id.clone(), message })?;
                if is_onion(&seed_url) && !source.tor {
                    return Err(CatalogError::Source { id, message: "onion seeds require tor: true".into() });
                }
            }
            if let Some(depth) = source.max_depth
                && depth > 8
            {
                return Err(CatalogError::Source { id, message: "max_depth is capped at 8".into() });
            }
            if source.max_pages == Some(0) {
                return Err(CatalogError::Source { id, message: "max_pages must be >= 1".into() });
            }
            for pattern in source.include.iter().chain(source.exclude.iter()) {
                Regex::new(pattern)
                    .map_err(|error| CatalogError::Pattern { id: id.clone(), message: error.to_string() })?;
            }
        }
        Ok(())
    }

    pub fn source(&self, id: &str) -> Option<&Source> {
        self.sources.iter().find(|source| source.id == id)
    }

    /// Sources with compiled scopes plus canonical seed URLs (home first, then extra seeds).
    pub fn scopes(&self) -> Result<Vec<(Scope, Vec<String>)>, CatalogError> {
        let mut out = Vec::with_capacity(self.sources.len());
        for source in &self.sources {
            let home = parse_http_url(&source.home)
                .map_err(|message| CatalogError::Source { id: source.id.clone(), message })?;
            let include = source
                .include
                .iter()
                .map(|pattern| {
                    Regex::new(pattern)
                        .map_err(|error| CatalogError::Pattern { id: source.id.clone(), message: error.to_string() })
                })
                .collect::<Result<Vec<_>, _>>()?;
            let exclude = source
                .exclude
                .iter()
                .map(|pattern| {
                    Regex::new(pattern)
                        .map_err(|error| CatalogError::Pattern { id: source.id.clone(), message: error.to_string() })
                })
                .collect::<Result<Vec<_>, _>>()?;
            let scope = Scope {
                source_id: source.id.clone(),
                name: source.name.clone(),
                host: host_of(&home),
                kind: source.kind.clone(),
                tags: source.tags.iter().map(|tag| tag.to_ascii_lowercase()).collect(),
                lang: source.lang.clone(),
                include,
                exclude,
                tor: source.tor,
                max_depth: source.max_depth.unwrap_or(2),
                max_pages: source.max_pages,
            };
            let mut seeds = vec![
                canonical_url(&source.home, None)
                    .map_err(|message| CatalogError::Source { id: source.id.clone(), message })?,
            ];
            for seed in &source.seeds {
                let canonical = canonical_url(seed, Some(&source.home))
                    .map_err(|message| CatalogError::Source { id: source.id.clone(), message })?;
                if !seeds.contains(&canonical) {
                    seeds.push(canonical);
                }
            }
            out.push((scope, seeds));
        }
        Ok(out)
    }
}

impl Scope {
    /// A focused crawl stays on the source host (ignoring a leading `www.`) and obeys the
    /// include/exclude regexes. Non-http(s) URLs (mailto:, javascript:, magnets) never match.
    pub fn allows(&self, url: &Url) -> bool {
        if url.scheme() != "http" && url.scheme() != "https" {
            return false;
        }
        if host_of(url) != self.host {
            return false;
        }
        let text = url.as_str();
        if !self.include.is_empty() && !self.include.iter().any(|pattern| pattern.is_match(text)) {
            return false;
        }
        !self.exclude.iter().any(|pattern| pattern.is_match(text))
    }
}

/// Optional curated source metadata used by the crawler/API/UI.
pub type SharedScope = Arc<Scope>;

#[cfg(test)]
mod tests {
    use super::*;

    fn catalog(home: &str, extra: &str) -> Catalog {
        Catalog::parse(&format!(
            r#"{{"schema":"{CATALOG_SCHEMA}","sources":[{{"id":"example","name":"Example","home":"{home}","kind":"forum","tags":["rpg"],"lang":"en"{extra}}}]}}"#
        ))
        .unwrap()
    }

    #[test]
    fn validates_curated_sources_and_compiles_scopes() {
        let parsed =
            catalog("https://example.org/forum/", r#","include":["/thread/"],"exclude":["/login"],"max_depth":3"#);
        assert!(parsed.validate().is_ok());
        let (scope, seeds) = parsed.scopes().unwrap().into_iter().next().unwrap();
        assert_eq!(seeds, vec!["https://example.org/forum"]);
        assert!(
            scope.allows(&Url::parse("https://www.example.org/forum/thread/42").unwrap()),
            "www host is treated as the same site"
        );
        assert!(scope.allows(&Url::parse("https://example.org/forum/thread/42").unwrap()));
        assert!(!scope.allows(&Url::parse("https://example.org/forum/login").unwrap()));
        assert!(!scope.allows(&Url::parse("https://other.org/forum/thread/42").unwrap()));
        assert!(!scope.allows(&Url::parse("mailto:someone@example.org").unwrap()));
    }

    #[test]
    fn rejects_bad_catalogs_and_onion_without_tor() {
        let bad_schema = Catalog::parse(r#"{"schema":"other","sources":[]}"#);
        assert!(bad_schema.is_err());
        let onion = Catalog::parse(&format!(
            r#"{{"schema":"{CATALOG_SCHEMA}","sources":[{{"id":"hidden","name":"Hidden","home":"http://abc.onion/","kind":"wiki"}}]}}"#
        ));
        assert!(onion.is_err());
        let bad_kind = Catalog::parse(&format!(
            r#"{{"schema":"{CATALOG_SCHEMA}","sources":[{{"id":"x","name":"X","home":"https://example.org/","kind":"mall"}}]}}"#
        ));
        assert!(bad_kind.is_err());
        let bad_regex = Catalog::parse(&format!(
            r#"{{"schema":"{CATALOG_SCHEMA}","sources":[{{"id":"x","name":"X","home":"https://example.org/","kind":"wiki","include":["("]}}]}}"#
        ));
        assert!(bad_regex.is_err());
    }

    #[test]
    fn canonical_url_strips_tracking_fragments_and_default_ports() {
        assert_eq!(
            canonical_url("https://Example.org:443/a/b/?utm_source=x&id=2#frag", None).unwrap(),
            "https://example.org/a/b?id=2"
        );
        assert_eq!(
            canonical_url("/thread/1#post", Some("https://example.org/forum/")).unwrap(),
            "https://example.org/thread/1"
        );
    }
}
