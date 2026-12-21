//! Focused Undernet crawler: curated catalog -> scoped frontier -> robots.txt + per-host pacing
//! -> scraped page/feed -> Tantivy/SQLite index, with restart-safe queue state.

use std::collections::HashMap;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant, SystemTime, UNIX_EPOCH};

use serde::{Deserialize, Serialize};
use sha1::{Digest, Sha1};
use url::Url;

use crate::catalog::{Catalog, Scope, canonical_url, host_of, is_onion};
use crate::extract::{MAX_PAGE_TEXT_CHARS, ParsedPage, extract_feed_links, extract_html, plain_text_page};
use crate::fetch::{FetchError, Fetcher, HttpFetcher, HttpFetcherConfig};
use crate::index::{QueueItem, WebIndex, WebPage, WebSourceRecord};
use crate::robots::{DEFAULT_AGENT, RobotsPolicy, parse_robots};

const MAX_LINKS_PER_PAGE: usize = 120;
const MIN_WORDS_DEFAULT: usize = 12;

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
pub enum CrawlPreset {
    Gentle,
    Normal,
    Aggressive,
}

impl CrawlPreset {
    pub fn max_concurrency(self) -> usize {
        match self {
            Self::Gentle => 2,
            Self::Normal => 4,
            Self::Aggressive => 8,
        }
    }

    pub fn per_host_delay(self) -> Duration {
        match self {
            Self::Gentle => Duration::from_millis(1_000),
            Self::Normal => Duration::from_millis(500),
            Self::Aggressive => Duration::from_millis(200),
        }
    }

    pub fn max_bytes(self) -> usize {
        match self {
            Self::Gentle => 2 * 1024 * 1024,
            Self::Normal => 4 * 1024 * 1024,
            Self::Aggressive => 8 * 1024 * 1024,
        }
    }
}

#[derive(Debug, Clone)]
pub struct CrawlConfig {
    pub preset: CrawlPreset,
    pub max_pages: usize,
    pub max_depth: u32,
    pub max_concurrency: usize,
    pub per_host_delay: Duration,
    pub timeout: Duration,
    pub max_bytes: usize,
    pub max_attempts: u32,
    pub retry_delay: Duration,
    pub min_words: usize,
    pub tor_proxy: Option<String>,
    pub allow_private: bool,
    pub user_agent: String,
    /// Optional wall-clock budget; None means run until the frontier is empty.
    pub time_budget: Option<Duration>,
}

impl CrawlConfig {
    pub fn for_preset(preset: CrawlPreset) -> Self {
        Self {
            preset,
            max_pages: 200,
            max_depth: 2,
            max_concurrency: preset.max_concurrency(),
            per_host_delay: preset.per_host_delay(),
            timeout: Duration::from_secs(15),
            max_bytes: preset.max_bytes(),
            max_attempts: 2,
            retry_delay: Duration::from_secs(60),
            min_words: MIN_WORDS_DEFAULT,
            tor_proxy: std::env::var("QNTM_TOR_PROXY").ok().filter(|value| !value.trim().is_empty()),
            allow_private: false,
            user_agent: DEFAULT_AGENT.to_string(),
            time_budget: None,
        }
    }

    pub fn gentle() -> Self {
        Self::for_preset(CrawlPreset::Gentle)
    }

    pub fn http_config(&self) -> HttpFetcherConfig {
        HttpFetcherConfig {
            timeout: self.timeout,
            max_bytes: self.max_bytes,
            user_agent: self.user_agent.clone(),
            tor_proxy: self.tor_proxy.clone(),
            allow_private: self.allow_private,
        }
    }
}

#[derive(Debug, thiserror::Error)]
pub enum CrawlError {
    #[error("catalog error: {0}")]
    Catalog(#[from] crate::catalog::CatalogError),
    #[error("index error: {0}")]
    Index(#[from] crate::index::WebIndexError),
    #[error("fetcher error: {0}")]
    Fetcher(#[from] FetchError),
}

#[derive(Debug, Clone, Default, Serialize, Deserialize)]
pub struct CrawlReport {
    pub sources: u64,
    pub discovered: u64,
    pub fetched: u64,
    pub indexed: u64,
    pub skipped: u64,
    pub failed: u64,
    pub robots_blocked: u64,
    pub tor_requests: u64,
    pub pages_total: u64,
    pub queued: u64,
    pub queue_failed: u64,
    pub queue_skipped: u64,
    pub duration_ms: u64,
}

struct RobotsCache {
    entries: HashMap<String, RobotsPolicy>,
}

struct CrawlState {
    index: Arc<WebIndex>,
    fetcher: Arc<dyn Fetcher>,
    scopes: HashMap<String, Scope>,
    config: CrawlConfig,
    started: Instant,
    host_next: tokio::sync::Mutex<HashMap<String, i64>>,
    robots: tokio::sync::Mutex<RobotsCache>,
    source_pages: Mutex<HashMap<String, u32>>,
    pages_started: AtomicUsize,
    active: AtomicUsize,
    report: Arc<Mutex<CrawlReport>>,
}

fn now_secs() -> i64 {
    SystemTime::now().duration_since(UNIX_EPOCH).map(|duration| duration.as_secs() as i64).unwrap_or_default()
}

fn epoch_ms() -> i64 {
    SystemTime::now().duration_since(UNIX_EPOCH).map(|duration| duration.as_millis() as i64).unwrap_or_default()
}

fn content_hash(text: &str) -> String {
    let mut hasher = Sha1::new();
    hasher.update(text.as_bytes());
    hasher.finalize().iter().map(|byte| format!("{byte:02x}")).collect()
}

impl CrawlState {
    fn budget_exceeded(&self) -> bool {
        if self.pages_started.load(Ordering::SeqCst) >= self.config.max_pages.max(1) {
            return true;
        }
        self.config.time_budget.is_some_and(|budget| self.started.elapsed() >= budget)
    }

    async fn robots_for(&self, origin: &str, via_tor: bool) -> RobotsPolicy {
        let mut cache = self.robots.lock().await;
        if let Some(policy) = cache.entries.get(origin) {
            return policy.clone();
        }
        let url = format!("{origin}/robots.txt");
        let policy = match self.fetcher.fetch(&url, via_tor).await {
            Ok(fetched) if fetched.status == 200 => parse_robots(&fetched.text_lossy(), DEFAULT_AGENT),
            Ok(fetched) if (400..500).contains(&fetched.status) => RobotsPolicy::allow_all(),
            _ => RobotsPolicy::disallow_all(),
        };
        cache.entries.insert(origin.to_string(), policy.clone());
        policy
    }

    async fn wait_host_slot(&self, host: &str, delay: Duration) {
        let delay_ms = delay.as_millis() as i64;
        let wait_ms = {
            let mut next = self.host_next.lock().await;
            let now = epoch_ms();
            let current = *next.get(host).unwrap_or(&0);
            let slot = now.max(current);
            next.insert(host.to_string(), slot + delay_ms);
            slot - now
        };
        if wait_ms > 0 {
            tokio::time::sleep(Duration::from_millis(wait_ms as u64)).await;
        }
    }

    fn origin_of(url: &Url) -> String {
        let host = url.host_str().unwrap_or_default();
        match url.port() {
            Some(port) => format!("{}://{host}:{port}", url.scheme()),
            None => format!("{}://{host}", url.scheme()),
        }
    }
}

fn increment(report: &Mutex<CrawlReport>, apply: impl FnOnce(&mut CrawlReport)) {
    let mut guard = report.lock().unwrap_or_else(|poison| poison.into_inner());
    apply(&mut guard);
}

fn enqueue_links(
    state: &CrawlState,
    source_id: &str,
    page_url: &str,
    depth: u32,
    links: &[String],
    report: &Mutex<CrawlReport>,
) {
    let Some(scope) = state.scopes.get(source_id) else {
        return;
    };
    if depth >= scope.max_depth {
        return;
    }
    let mut added = 0u64;
    let mut seen = 0usize;
    for link in links {
        if seen >= MAX_LINKS_PER_PAGE {
            break;
        }
        let Ok(url) = Url::parse(link) else { continue };
        if !scope.allows(&url) {
            continue;
        }
        seen += 1;
        let Ok(canonical) = canonical_url(link, None) else { continue };
        if canonical == page_url {
            continue;
        }
        if state.index.enqueue(&canonical, &scope.source_id, depth + 1, now_secs()).unwrap_or(false) {
            added += 1;
        }
    }
    if added > 0 {
        increment(report, |r| r.discovered += added);
    }
}

fn to_page(scope: &Scope, url: &str, final_url: &str, http_status: u16, parsed: ParsedPage, now: i64) -> WebPage {
    let mut tags = scope.tags.clone();
    for tag in &parsed.tags {
        let tag = tag.to_ascii_lowercase();
        if !tags.contains(&tag) && tags.len() < 30 {
            tags.push(tag);
        }
    }
    let word_count = parsed.word_count();
    WebPage {
        url: url.to_string(),
        final_url: final_url.to_string(),
        source_id: scope.source_id.clone(),
        title: parsed.title.clone(),
        description: parsed.description.clone(),
        text: truncate_text(&parsed.text, MAX_PAGE_TEXT_CHARS),
        headings: parsed.headings,
        tags,
        kind: scope.kind.clone(),
        lang: parsed.lang.clone().or_else(|| scope.lang.clone()),
        domain: Url::parse(final_url).ok().map(|url| host_of(&url)).unwrap_or_default(),
        published_at: parsed.published_at,
        fetched_at: now,
        http_status,
        word_count,
        content_hash: content_hash(&parsed.text),
    }
}

fn truncate_text(text: &str, max_chars: usize) -> String {
    if text.chars().count() <= max_chars { text.to_string() } else { text.chars().take(max_chars).collect() }
}

async fn process_item(state: &CrawlState, item: QueueItem) {
    let Some(scope) = state.scopes.get(&item.source_id) else {
        let _ = state.index.mark_skipped(&item.url, "unknown source");
        increment(&state.report, |r| r.skipped += 1);
        return;
    };
    let Ok(parsed_url) = Url::parse(&item.url) else {
        let _ = state.index.mark_skipped(&item.url, "invalid URL");
        increment(&state.report, |r| r.skipped += 1);
        return;
    };
    let host = host_of(&parsed_url);
    let via_tor = scope.tor || is_onion(&parsed_url);
    if via_tor {
        increment(&state.report, |r| r.tor_requests += 1);
    }
    let policy = state.robots_for(&CrawlState::origin_of(&parsed_url), via_tor).await;
    if !policy.is_allowed(&parsed_url) {
        let _ = state.index.mark_skipped(&item.url, "robots.txt disallow");
        increment(&state.report, |r| {
            r.robots_blocked += 1;
            r.skipped += 1;
        });
        return;
    }
    let delay = state.config.per_host_delay.max(policy.crawl_delay.unwrap_or_default());
    state.wait_host_slot(&host, delay).await;

    let fetched = match state.fetcher.fetch(&item.url, via_tor).await {
        Ok(fetched) => fetched,
        Err(error) => {
            let retry_at = now_secs() + state.config.retry_delay.as_secs() as i64 * i64::from(item.attempts);
            let _ = state.index.mark_failed(
                &item.url,
                item.attempts,
                &error.to_string(),
                retry_at,
                state.config.max_attempts,
            );
            increment(&state.report, |r| r.failed += 1);
            return;
        }
    };
    increment(&state.report, |r| r.fetched += 1);
    if (400..500).contains(&fetched.status) {
        let _ = state.index.mark_skipped(&item.url, &format!("HTTP {}", fetched.status));
        increment(&state.report, |r| r.skipped += 1);
        return;
    }
    if fetched.status >= 500 || fetched.status == 429 {
        let retry_at = now_secs() + state.config.retry_delay.as_secs() as i64 * i64::from(item.attempts);
        let reason = format!("HTTP {}", fetched.status);
        let _ = state.index.mark_failed(&item.url, item.attempts, &reason, retry_at, state.config.max_attempts);
        increment(&state.report, |r| r.failed += 1);
        return;
    }
    if fetched.status < 200 || fetched.status >= 300 {
        let _ = state.index.mark_skipped(&item.url, &format!("HTTP {}", fetched.status));
        increment(&state.report, |r| r.skipped += 1);
        return;
    }

    let now = now_secs();
    if fetched.is_feed() {
        let links = extract_feed_links(&fetched.final_url, &fetched.text_lossy());
        let link_count = links.len();
        enqueue_links(state, &item.source_id, &item.url, item.depth, &links, &state.report);
        let _ = state.index.mark_indexed(&item.url);
        let _ = link_count;
        increment(&state.report, |r| r.skipped += 1);
        return;
    }
    let parsed_page = if fetched.is_html() {
        Some(extract_html(&fetched.final_url, &fetched.text_lossy()))
    } else if fetched.is_plain_text() {
        Some(plain_text_page(&fetched.final_url, &fetched.text_lossy()))
    } else {
        None
    };
    let Some(parsed_page) = parsed_page else {
        let _ = state.index.mark_skipped(&item.url, "unsupported content type");
        increment(&state.report, |r| r.skipped += 1);
        return;
    };
    if parsed_page.word_count() < state.config.min_words || parsed_page.text.trim().is_empty() {
        let _ = state.index.mark_skipped(&item.url, "thin page");
        increment(&state.report, |r| r.skipped += 1);
        return;
    }
    let links = parsed_page.links.clone();
    let page = to_page(scope, &item.url, &fetched.final_url, fetched.status, parsed_page, now);
    match state.index.upsert_page(&page) {
        Ok(()) => {
            let _ = state.index.mark_indexed(&item.url);
            increment(&state.report, |r| r.indexed += 1);
            enqueue_links(state, &item.source_id, &item.url, item.depth, &links, &state.report);
        }
        Err(error) => {
            let retry_at = now + state.config.retry_delay.as_secs() as i64 * i64::from(item.attempts);
            let _ = state.index.mark_failed(
                &item.url,
                item.attempts,
                &error.to_string(),
                retry_at,
                state.config.max_attempts,
            );
            increment(&state.report, |r| r.failed += 1);
        }
    }
}

async fn worker(state: Arc<CrawlState>) {
    loop {
        if state.budget_exceeded() {
            break;
        }
        let item = match state.index.claim_next(now_secs(), state.config.max_attempts) {
            Ok(Some(item)) => item,
            Ok(None) => {
                if state.active.load(Ordering::SeqCst) == 0 {
                    break;
                }
                tokio::time::sleep(Duration::from_millis(25)).await;
                continue;
            }
            Err(_) => break,
        };
        let source_allowed = match state.scopes.get(&item.source_id) {
            Some(scope) => match scope.max_pages {
                Some(cap) => {
                    let mut counts = state.source_pages.lock().unwrap_or_else(|poison| poison.into_inner());
                    let count = counts.entry(item.source_id.clone()).or_insert(0);
                    if *count >= cap {
                        false
                    } else {
                        *count += 1;
                        true
                    }
                }
                None => true,
            },
            None => true,
        };
        if !source_allowed {
            let _ = state.index.mark_skipped(&item.url, "source page budget reached");
            increment(&state.report, |r| r.skipped += 1);
            continue;
        }
        let global = state.pages_started.fetch_add(1, Ordering::SeqCst) + 1;
        if global > state.config.max_pages.max(1) {
            let _ = state.index.mark_skipped(&item.url, "page budget reached");
            increment(&state.report, |r| r.skipped += 1);
            continue;
        }
        state.active.fetch_add(1, Ordering::SeqCst);
        process_item(&state, item).await;
        state.active.fetch_sub(1, Ordering::SeqCst);
    }
}

/// Sync the curated catalog into the index, seed its scoped home/seed URLs, then crawl with a
/// bounded worker pool until the frontier is empty, the page/time budget is reached or cancelled.
pub async fn run_crawl(
    index: Arc<WebIndex>,
    fetcher: Arc<dyn Fetcher>,
    catalog: &Catalog,
    config: CrawlConfig,
) -> Result<CrawlReport, CrawlError> {
    catalog.validate()?;
    let started = Instant::now();
    let now = now_secs();
    index.sync_sources(catalog, now)?;
    let _ = index.recover_fetching()?;
    let mut scopes = HashMap::new();
    let mut discovered = 0u64;
    for (scope, seeds) in catalog.scopes()? {
        let source_id = scope.source_id.clone();
        scopes.insert(source_id.clone(), scope);
        for seed in seeds {
            if index.enqueue(&seed, &source_id, 0, now)? {
                discovered += 1;
            }
        }
    }
    let report = Arc::new(Mutex::new(CrawlReport {
        sources: catalog.sources.len() as u64,
        discovered,
        ..CrawlReport::default()
    }));
    let shared = Arc::new(CrawlState {
        index: Arc::clone(&index),
        fetcher,
        scopes,
        config,
        started,
        host_next: tokio::sync::Mutex::new(HashMap::new()),
        robots: tokio::sync::Mutex::new(RobotsCache { entries: HashMap::new() }),
        source_pages: Mutex::new(HashMap::new()),
        pages_started: AtomicUsize::new(0),
        active: AtomicUsize::new(0),
        report,
    });
    let mut handles = Vec::new();
    for _ in 0..shared.config.max_concurrency.max(1) {
        let state = Arc::clone(&shared);
        handles.push(tokio::spawn(async move { worker(state).await }));
    }
    for handle in handles {
        let _ = handle.await;
    }
    let mut out = shared.report.lock().unwrap_or_else(|poison| poison.into_inner()).clone();
    let stats = index.stats()?;
    out.pages_total = stats.pages;
    out.queued = stats.queued;
    out.queue_failed = stats.failed;
    out.queue_skipped = stats.skipped;
    out.duration_ms = started.elapsed().as_millis() as u64;
    Ok(out)
}

/// Convenience constructor for the real HTTP/Tor fetcher using a crawl config.
pub fn http_fetcher(config: &CrawlConfig) -> Result<HttpFetcher, FetchError> {
    HttpFetcher::new(config.http_config())
}

/// List curated sources (catalog) as records ready for storage/display.
pub fn source_records(catalog: &Catalog) -> Vec<WebSourceRecord> {
    catalog
        .sources
        .iter()
        .map(|source| WebSourceRecord {
            id: source.id.clone(),
            name: source.name.clone(),
            home: source.home.clone(),
            kind: source.kind.clone(),
            tags: source.tags.clone(),
            lang: source.lang.clone(),
            tor: source.tor,
            notes: source.notes.clone(),
        })
        .collect()
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::catalog::CATALOG_SCHEMA;
    use crate::fetch::Fetched;
    use crate::index::WebSearchQuery;
    use std::future::Future;
    use std::pin::Pin;

    struct FakeFetcher {
        routes: HashMap<String, (u16, Option<String>, String)>,
        recorded: Mutex<Vec<(String, bool)>>,
    }

    impl FakeFetcher {
        fn new() -> Self {
            Self { routes: HashMap::new(), recorded: Mutex::new(Vec::new()) }
        }

        fn route(mut self, url: &str, content_type: &str, body: &str) -> Self {
            self.routes.insert(url.to_string(), (200, Some(content_type.to_string()), body.to_string()));
            self
        }

        fn status(mut self, url: &str, status: u16, body: &str) -> Self {
            self.routes.insert(url.to_string(), (status, Some("text/html".to_string()), body.to_string()));
            self
        }
    }

    impl Fetcher for FakeFetcher {
        fn fetch<'a>(
            &'a self,
            url: &'a str,
            via_tor: bool,
        ) -> Pin<Box<dyn Future<Output = Result<Fetched, FetchError>> + Send + 'a>> {
            Box::pin(async move {
                self.recorded.lock().unwrap().push((url.to_string(), via_tor));
                if url.ends_with(".onion/robots.txt") && !via_tor {
                    return Err(FetchError::TorRequired("onion requires tor".into()));
                }
                if let Some((status, content_type, body)) = self.routes.get(url) {
                    Ok(Fetched {
                        final_url: url.to_string(),
                        status: *status,
                        content_type: content_type.clone(),
                        body: body.clone().into_bytes(),
                    })
                } else {
                    Ok(Fetched {
                        final_url: url.to_string(),
                        status: 404,
                        content_type: Some("text/html".to_string()),
                        body: Vec::new(),
                    })
                }
            })
        }
    }

    fn body(title: &str, extra: &str) -> String {
        format!(
            "<!doctype html><html lang=\"en\"><head><title>{title}</title><meta name=\"description\" content=\"About {title}\"></head>\
             <body><article><h1>{title}</h1><p>This is a long enough page about fan wikis, forums, zines and archives for the crawler to index properly.</p><p>{extra}</p></article></body></html>"
        )
    }

    #[tokio::test]
    async fn focused_crawl_honours_scope_robots_depth_feeds_and_tor() {
        let dir = tempfile::tempdir().unwrap();
        let index = Arc::new(WebIndex::open(dir.path()).unwrap());
        let catalog = Catalog::parse(&format!(
            r#"{{"schema":"{CATALOG_SCHEMA}","sources":[
                {{"id":"wiki","name":"Fan Wiki","home":"https://wiki.example/","kind":"wiki","tags":["fan-wiki"],"lang":"en","exclude":["/private/"],"max_depth":2}},
                {{"id":"feed","name":"Mailing List","home":"https://feed.example/feed.xml","kind":"mailing-list","tags":["lists"],"max_depth":2}},
                {{"id":"hidden","name":"Onion Archive","home":"http://hidden.onion/","kind":"archive","tags":["tor"],"tor":true,"max_depth":1}}
            ]}}"#
        ))
        .unwrap();
        let fetcher = FakeFetcher::new()
            .route("https://wiki.example/robots.txt", "text/plain", "User-agent: *\nDisallow: /wiki/secret\n")
            .route(
                "https://wiki.example/",
                "text/html",
                &body(
                    "Home",
                    r#"Links: <a href="/wiki/zines">Zines</a> <a href="/wiki/secret">Secret</a> <a href="/private/x">Private</a> <a href="https://other.example/out">Out</a>"#,
                ),
            )
            .route(
                "https://wiki.example/wiki/zines",
                "text/html",
                &body(
                    "Zines",
                    r#"Zines are small-press self-published works. <a href="/wiki/archive">Archive</a>"#,
                ),
            )
            .route(
                "https://wiki.example/wiki/archive",
                "text/html",
                &body("Archive", r#"Archived issues and scans. <a href="/wiki/deep">Deep</a>"#),
            )
            .route("https://wiki.example/wiki/secret", "text/html", &body("Secret", "should not fetch"))
            .route("https://wiki.example/wiki/deep", "text/html", &body("Deep", "beyond depth budget"))
            .route(
                "https://feed.example/feed.xml",
                "application/rss+xml",
                r#"<rss><channel><item><link>https://feed.example/posts/one</link></item></channel></rss>"#,
            )
            .route(
                "https://feed.example/posts/one",
                "text/html",
                &body("Mailing List Post", "A public mailing list message about archiving zines and forums."),
            )
            .route(
                "http://hidden.onion/",
                "text/html",
                &body("Onion Archive", "A legitimate onion wiki archive page for readers."),
            );
        let mut config = CrawlConfig::gentle();
        config.max_pages = 50;
        config.max_concurrency = 2;
        config.per_host_delay = Duration::ZERO;
        config.retry_delay = Duration::ZERO;
        config.min_words = 8;
        config.tor_proxy = None;
        let report = run_crawl(Arc::clone(&index), Arc::new(fetcher), &catalog, config).await.unwrap();
        assert_eq!(report.robots_blocked, 1, "robots.txt blocks /wiki/secret");
        assert_eq!(report.tor_requests, 1, "the onion page is routed through Tor");
        assert!(report.indexed >= 5, "home, zines, archive, feed post and onion page: {report:?}");
        assert_eq!(report.queue_failed, 0);

        let found = index.search(&WebSearchQuery { text: "zines".into(), limit: 20, ..Default::default() }).unwrap();
        assert!(found.hits.iter().any(|hit| hit.title == "Zines"));
        for hidden in ["Secret", "Deep", "Out"] {
            let results =
                index.search(&WebSearchQuery { text: hidden.into(), limit: 10, ..Default::default() }).unwrap();
            assert!(!results.hits.iter().any(|hit| hit.title == hidden), "{hidden} must not be indexed");
        }
        let post = index
            .search(&WebSearchQuery { text: "mailing list message".into(), limit: 10, ..Default::default() })
            .unwrap();
        assert_eq!(post.hits.first().map(|hit| hit.title.as_str()), Some("Mailing List Post"));
        let wiki = index
            .search(&WebSearchQuery {
                text: "archives".into(),
                kind: Some("wiki".into()),
                tag: Some("fan-wiki".into()),
                limit: 10,
                ..Default::default()
            })
            .unwrap();
        assert!(wiki.hits.iter().all(|hit| hit.kind == "wiki" && hit.tags.iter().any(|tag| tag == "fan-wiki")));
        let sources = index.list_sources().unwrap();
        assert_eq!(sources.len(), 3);
        assert!(sources.iter().any(|source| source.id == "hidden" && source.tor));
    }

    #[tokio::test]
    async fn failed_pages_retry_then_fail_and_thin_pages_are_skipped() {
        let dir = tempfile::tempdir().unwrap();
        let index = Arc::new(WebIndex::open(dir.path()).unwrap());
        let catalog = Catalog::parse(&format!(
            r#"{{"schema":"{CATALOG_SCHEMA}","sources":[{{"id":"site","name":"Site","home":"https://site.example/","kind":"forum","max_depth":1}}]}}"#
        ))
        .unwrap();
        let fetcher = FakeFetcher::new()
            .route(
                "https://site.example/",
                "text/html",
                "<html><body><article><p>Home page with plenty of words about a forum and community archives for everyone.</p><a href=\"/broken\">broken</a><a href=\"/thin\">thin</a></article></body></html>",
            )
            .status("https://site.example/broken", 500, "server error")
            .route("https://site.example/thin", "text/html", "<html><body><p>short</p></body></html>");
        let mut config = CrawlConfig::gentle();
        config.max_pages = 10;
        config.max_concurrency = 1;
        config.per_host_delay = Duration::ZERO;
        config.retry_delay = Duration::ZERO;
        config.max_attempts = 2;
        config.min_words = 8;
        let report = run_crawl(Arc::clone(&index), Arc::new(fetcher), &catalog, config).await.unwrap();
        assert_eq!(report.indexed, 1);
        assert_eq!(report.failed, 2, "two attempts before failing");
        assert_eq!(report.queue_failed, 1);
        assert_eq!(report.skipped, 1, "thin page skipped");
        assert_eq!(index.stats().unwrap().pages, 1);
    }
}
