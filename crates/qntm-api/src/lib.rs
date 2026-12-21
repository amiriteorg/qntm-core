//! qntm-core HTTP API v0.
//!
//! Phase 0 surface: `/search`, `/streams/:type/:id`, `/torznab`, `/stats` and
//! the Stremio manifest/catalog/stream endpoints. Stream resolution is a
//! labelled stub (`EmptyStreamResolver`) until the Phase 3 frontend migration;
//! search, Torznab-out and stats are backed by the real qntm-index.

use std::collections::HashMap;
use std::future::Future;
use std::pin::Pin;
use std::sync::Arc;

use axum::body::Body;
use axum::extract::{Path, Query, State};
use axum::http::{HeaderValue, StatusCode, header};
use axum::response::{IntoResponse, Response};
use axum::routing::get;
use axum::{Json, Router};
use qntm_dht::politeness::PolitenessBudget;
use qntm_dht::{Dht, DhtStatus};
use qntm_index::{CrawlStats, IndexStats, QntmIndex, SearchHit, SearchQuery, SearchResults};
use qntm_undernet::{WebIndex, WebSearchQuery, WebSearchResults};
use serde::{Deserialize, Serialize};
use serde_json::{Value, json};
use tracing::warn;

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct StreamEntry {
    pub name: String,
    pub title: String,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub url: Option<String>,
    #[serde(flatten)]
    pub extra: HashMap<String, Value>,
}

#[derive(Debug, thiserror::Error)]
pub enum StreamError {
    #[error("stream resolution is not implemented in this phase")]
    NotImplemented,
    #[error("stream resolution failed: {0}")]
    Failed(String),
}

/// Stream resolution seam, ported from quantum-stremio's stream builder.
/// Phase 0 supplies [`EmptyStreamResolver`] as an explicit stub; Phase 3 plugs
/// in the debrid/cache-aware resolver.
pub trait StreamResolver: Send + Sync {
    fn resolve<'a>(
        &'a self,
        media_type: &'a str,
        id: &'a str,
    ) -> Pin<Box<dyn Future<Output = Result<Vec<StreamEntry>, StreamError>> + Send + 'a>>;
}

/// Explicit Phase 0 stub: the endpoint contract exists, no stream source is
/// wired yet. Responses carry `x-qntm-stage: phase0-stub`.
#[derive(Debug, Default, Clone, Copy)]
pub struct EmptyStreamResolver;

impl StreamResolver for EmptyStreamResolver {
    fn resolve<'a>(
        &'a self,
        _media_type: &'a str,
        _id: &'a str,
    ) -> Pin<Box<dyn Future<Output = Result<Vec<StreamEntry>, StreamError>> + Send + 'a>> {
        Box::pin(async { Ok(Vec::new()) })
    }
}

#[derive(Clone)]
pub struct ApiState {
    pub index: Arc<QntmIndex>,
    pub streams: Arc<dyn StreamResolver>,
    /// Static status snapshot (tests / callers without a live client).
    pub dht_status: Option<DhtStatus>,
    /// Live DHT client; when present `/stats` reads its status on each request.
    pub dht: Option<Arc<Dht>>,
    /// Optional Undernet deep-web index (attached by `qntm serve` / `qntm und,ernet`).
    pub web: Option<Arc<WebIndex>>,
    pub politeness: PolitenessBudget,
}

impl ApiState {
    pub fn new(index: Arc<QntmIndex>) -> Self {
        Self {
            index,
            streams: Arc::new(EmptyStreamResolver),
            dht_status: None,
            dht: None,
            web: None,
            politeness: PolitenessBudget::gentle(),
        }
    }

    pub fn with_streams(mut self, streams: Arc<dyn StreamResolver>) -> Self {
        self.streams = streams;
        self
    }

    pub fn with_dht_status(mut self, status: Option<DhtStatus>) -> Self {
        self.dht_status = status;
        self
    }

    /// Attach a live DHT handle so `/stats` reports current routing/query counters.
    pub fn with_dht(mut self, dht: Arc<Dht>) -> Self {
        self.dht = Some(dht);
        self
    }

    pub fn with_politeness(mut self, politeness: PolitenessBudget) -> Self {
        self.politeness = politeness;
        self
    }

    /// Attach the Undernet web index so `/undernet/*` and `/quantum/search` can query it.
    pub fn with_web(mut self, web: Arc<WebIndex>) -> Self {
        self.web = Some(web);
        self
    }
}

/// Serve the v0 router on a bound listener (used by `qntm serve`).
pub async fn serve(listener: tokio::net::TcpListener, state: ApiState) -> std::io::Result<()> {
    axum::serve(listener, router(state)).await
}

pub fn router(state: ApiState) -> Router {
    Router::new()
        .route("/health", get(health))
        .route("/search", get(search))
        .route("/quantum/search", get(quantum_search))
        .route("/undernet/search", get(undernet_search))
        .route("/undernet/stats", get(undernet_stats))
        .route("/undernet/sources", get(undernet_sources))
        .route("/streams/{media_type}/{id}", get(streams_new))
        .route("/torznab", get(torznab))
        .route("/stats", get(stats))
        .route("/manifest.json", get(manifest))
        .route("/{cfg}/manifest.json", get(manifest))
        .route("/catalog/{media_type}/{id}", get(catalog))
        .route("/catalog/{media_type}/{id}/{extra}", get(catalog_extra))
        .route("/{cfg}/catalog/{media_type}/{id}", get(catalog))
        .route("/{cfg}/catalog/{media_type}/{id}/{extra}", get(catalog_extra))
        .route("/stream/{media_type}/{id}", get(stream))
        .route("/{cfg}/stream/{media_type}/{id}", get(stream))
        .with_state(state)
}

fn json_error(status: StatusCode, message: impl Into<String>) -> Response {
    (status, Json(json!({ "error": message.into() }))).into_response()
}

async fn health() -> Json<Value> {
    Json(json!({ "ok": true, "version": env!("CARGO_PKG_VERSION") }))
}

async fn search(State(state): State<ApiState>, Query(params): Query<HashMap<String, String>>) -> Response {
    let query = SearchQuery {
        text: params.get("q").cloned().unwrap_or_default(),
        kind: params.get("kind").cloned(),
        resolution: params.get("resolution").cloned(),
        group: params.get("group").cloned(),
        min_seeders: params.get("min_seeders").and_then(|value| value.parse().ok()),
        limit: params.get("limit").and_then(|value| value.parse().ok()).unwrap_or(20),
        offset: params.get("offset").and_then(|value| value.parse().ok()).unwrap_or(0),
    };
    match state.index.search(&query) {
        Ok(results) => Json(SearchResponse::from_results(&query, results)).into_response(),
        Err(error) => {
            warn!(%error, "search failed");
            json_error(StatusCode::INTERNAL_SERVER_ERROR, "search failed")
        }
    }
}

#[derive(Debug, Serialize)]
struct SearchResponse {
    query: String,
    total: usize,
    took_ms: f64,
    hits: Vec<SearchHit>,
}

impl SearchResponse {
    fn from_results(query: &SearchQuery, results: SearchResults) -> Self {
        Self { query: query.text.clone(), total: results.total, took_ms: results.took_ms, hits: results.hits }
    }
}

fn query_param(params: &HashMap<String, String>, key: &str) -> Option<String> {
    params.get(key).map(|value| value.trim().to_string()).filter(|value| !value.is_empty())
}

fn parse_limit_offset(params: &HashMap<String, String>) -> (usize, usize) {
    let limit = params.get("limit").and_then(|value| value.parse().ok()).unwrap_or(20);
    let offset = params.get("offset").and_then(|value| value.parse().ok()).unwrap_or(0);
    (limit, offset)
}

/// Unified Quantum search: torrents from the own index plus Undernet deep-web pages.
async fn quantum_search(State(state): State<ApiState>, Query(params): Query<HashMap<String, String>>) -> Response {
    let text = params.get("q").cloned().unwrap_or_default();
    let (limit, offset) = parse_limit_offset(&params);
    let torrent_query = SearchQuery {
        text: text.clone(),
        kind: query_param(&params, "kind"),
        resolution: query_param(&params, "resolution"),
        group: query_param(&params, "group"),
        min_seeders: query_param(&params, "min_seeders").and_then(|value| value.parse().ok()),
        limit,
        offset,
    };
    let torrents = match state.index.search(&torrent_query) {
        Ok(results) => results,
        Err(error) => {
            warn!(%error, "quantum search failed");
            return json_error(StatusCode::INTERNAL_SERVER_ERROR, "search failed");
        }
    };
    let web = match state.web.as_ref() {
        Some(web) => {
            let web_query = WebSearchQuery {
                text: text.clone(),
                kind: query_param(&params, "web_kind"),
                source: query_param(&params, "source"),
                tag: query_param(&params, "tag"),
                lang: query_param(&params, "lang"),
                domain: query_param(&params, "domain"),
                limit,
                offset,
            };
            match web.search(&web_query) {
                Ok(results) => results,
                Err(error) => {
                    warn!(%error, "undernet search failed");
                    WebSearchResults { hits: Vec::new(), total: 0, took_ms: 0.0 }
                }
            }
        }
        None => WebSearchResults { hits: Vec::new(), total: 0, took_ms: 0.0 },
    };
    Json(json!({ "query": text, "torrents": torrents, "web": web })).into_response()
}

async fn undernet_search(State(state): State<ApiState>, Query(params): Query<HashMap<String, String>>) -> Response {
    let Some(web) = state.web.as_ref() else {
        return json_error(StatusCode::NOT_FOUND, "Undernet index is not attached");
    };
    let (limit, offset) = parse_limit_offset(&params);
    let query = WebSearchQuery {
        text: params.get("q").cloned().unwrap_or_default(),
        kind: query_param(&params, "kind"),
        source: query_param(&params, "source"),
        tag: query_param(&params, "tag"),
        lang: query_param(&params, "lang"),
        domain: query_param(&params, "domain"),
        limit,
        offset,
    };
    match web.search(&query) {
        Ok(results) => Json(json!({
            "query": query.text,
            "total": results.total,
            "took_ms": results.took_ms,
            "hits": results.hits,
        }))
        .into_response(),
        Err(error) => {
            warn!(%error, "undernet search failed");
            json_error(StatusCode::INTERNAL_SERVER_ERROR, "undernet search failed")
        }
    }
}

async fn undernet_stats(State(state): State<ApiState>) -> Response {
    let Some(web) = state.web.as_ref() else {
        return json_error(StatusCode::NOT_FOUND, "Undernet index is not attached");
    };
    match web.stats() {
        Ok(stats) => Json(json!({ "version": env!("CARGO_PKG_VERSION"), "undernet": stats })).into_response(),
        Err(error) => {
            warn!(%error, "undernet stats failed");
            json_error(StatusCode::INTERNAL_SERVER_ERROR, "undernet stats failed")
        }
    }
}

async fn undernet_sources(State(state): State<ApiState>) -> Response {
    let Some(web) = state.web.as_ref() else {
        return json_error(StatusCode::NOT_FOUND, "Undernet index is not attached");
    };
    match web.list_sources() {
        Ok(sources) => Json(json!({ "sources": sources })).into_response(),
        Err(error) => {
            warn!(%error, "undernet sources failed");
            json_error(StatusCode::INTERNAL_SERVER_ERROR, "undernet sources failed")
        }
    }
}

async fn streams_new(State(state): State<ApiState>, Path((media_type, id)): Path<(String, String)>) -> Response {
    stream_response(&state, &media_type, &id).await
}

async fn stream(
    State(state): State<ApiState>,
    Path((_cfg, media_type, id)): Path<(String, String, String)>,
) -> Response {
    stream_response(&state, &media_type, &id).await
}

async fn stream_response(state: &ApiState, media_type: &str, id: &str) -> Response {
    if media_type != "movie" && media_type != "series" {
        return json_error(StatusCode::BAD_REQUEST, "media type must be movie or series");
    }
    let id = id.strip_suffix(".json").unwrap_or(id);
    match state.streams.resolve(media_type, id).await {
        Ok(streams) => {
            let mut response = Json(json!({ "streams": streams })).into_response();
            response.headers_mut().insert("x-qntm-stage", HeaderValue::from_static("phase0-stub"));
            response
        }
        Err(StreamError::NotImplemented) => {
            json_error(StatusCode::NOT_IMPLEMENTED, "stream resolution is not implemented")
        }
        Err(StreamError::Failed(message)) => {
            warn!(%message, "stream resolution failed");
            json_error(StatusCode::BAD_GATEWAY, "stream resolution failed")
        }
    }
}

async fn stats(State(state): State<ApiState>) -> Response {
    let index = match state.index.stats() {
        Ok(stats) => stats,
        Err(error) => {
            warn!(%error, "stats failed");
            return json_error(StatusCode::INTERNAL_SERVER_ERROR, "stats failed");
        }
    };
    let crawl = match state.index.crawl_stats() {
        Ok(stats) => stats,
        Err(error) => {
            warn!(%error, "crawl stats failed");
            return json_error(StatusCode::INTERNAL_SERVER_ERROR, "crawl stats failed");
        }
    };
    let dht = state.dht.as_ref().map(|dht| dht.status()).or_else(|| state.dht_status.clone());
    Json(StatsResponse { version: env!("CARGO_PKG_VERSION"), index, crawl, dht, politeness: state.politeness })
        .into_response()
}

#[derive(Debug, Serialize)]
struct StatsResponse {
    version: &'static str,
    index: IndexStats,
    crawl: CrawlStats,
    dht: Option<DhtStatus>,
    politeness: PolitenessBudget,
}

async fn manifest() -> Json<Value> {
    Json(json!({
        "id": "community.qntm",
        "version": env!("CARGO_PKG_VERSION"),
        "name": "QNTM Core",
        "description": "QNTM Core v0 — own-index search and streams.",
        "types": ["movie", "series"],
        "resources": [
            { "name": "catalog", "types": ["movie", "series"] },
            { "name": "stream", "types": ["movie", "series"] }
        ],
        "catalogs": [
            {
                "type": "movie",
                "id": "qntm-search",
                "name": "QNTM · Index search",
                "extra": [{ "name": "search", "isRequired": true }, { "name": "skip" }]
            },
            {
                "type": "series",
                "id": "qntm-search",
                "name": "QNTM · Index search",
                "extra": [{ "name": "search", "isRequired": true }, { "name": "skip" }]
            }
        ],
        "behaviorHints": { "configurable": false }
    }))
}

async fn catalog(
    State(state): State<ApiState>,
    Path((media_type, id)): Path<(String, String)>,
    Query(params): Query<HashMap<String, String>>,
) -> Response {
    let search = params.get("search").cloned().unwrap_or_default();
    let id = id.strip_suffix(".json").unwrap_or(&id);
    catalog_response(&state, &media_type, id, &search, 0)
}

async fn catalog_extra(
    State(state): State<ApiState>,
    Path((media_type, id, extra)): Path<(String, String, String)>,
) -> Response {
    let extra = extra.strip_suffix(".json").unwrap_or(&extra);
    let parsed = parse_extra(extra);
    let search = parsed.get("search").cloned().unwrap_or_default();
    let skip = parsed.get("skip").and_then(|value| value.parse().ok()).unwrap_or(0);
    catalog_response(&state, &media_type, &id, &search, skip)
}

fn parse_extra(raw: &str) -> HashMap<String, String> {
    raw.split('&')
        .filter_map(|pair| pair.split_once('='))
        .map(|(key, value)| (key.to_string(), value.replace("%20", " ")))
        .collect()
}

fn catalog_response(state: &ApiState, media_type: &str, id: &str, search: &str, skip: usize) -> Response {
    if media_type != "movie" && media_type != "series" {
        return json_error(StatusCode::BAD_REQUEST, "media type must be movie or series");
    }
    if id != "qntm-search" || search.trim().is_empty() {
        return Json(json!({ "metas": [] })).into_response();
    }
    let query = SearchQuery { text: search.to_string(), limit: 20, offset: skip, ..Default::default() };
    match state.index.search(&query) {
        Ok(results) => {
            let metas: Vec<Value> = results
                .hits
                .iter()
                .map(|hit| {
                    json!({
                        "id": format!("qntm:{}", hit.info_hash),
                        "type": media_type,
                        "name": hit.title,
                        "releaseInfo": hit.resolution,
                    })
                })
                .collect();
            Json(json!({ "metas": metas })).into_response()
        }
        Err(error) => {
            warn!(%error, "catalog search failed");
            json_error(StatusCode::INTERNAL_SERVER_ERROR, "catalog search failed")
        }
    }
}

async fn torznab(State(state): State<ApiState>, Query(params): Query<HashMap<String, String>>) -> Response {
    let mode = params.get("t").map(String::as_str).unwrap_or("search");
    if mode == "caps" {
        return xml_response(torznab_caps());
    }
    let text = params.get("q").cloned().unwrap_or_default();
    let limit = params.get("limit").and_then(|value| value.parse().ok()).unwrap_or(20);
    let offset = params.get("offset").and_then(|value| value.parse().ok()).unwrap_or(0);
    let kind = match params.get("cat").map(String::as_str) {
        Some("5000") => Some("series".to_string()),
        Some("2000") => Some("movie".to_string()),
        _ => None,
    };
    let query = SearchQuery { text, kind, limit, offset, ..Default::default() };
    match state.index.search(&query) {
        Ok(results) => {
            let total = results.total;
            let body = torznab_search(&results.hits, offset, total);
            xml_response(body).into_response()
        }
        Err(error) => {
            warn!(%error, "torznab search failed");
            json_error(StatusCode::INTERNAL_SERVER_ERROR, "torznab search failed")
        }
    }
}

fn xml_response(body: String) -> Response {
    Response::builder()
        .status(StatusCode::OK)
        .header(header::CONTENT_TYPE, "application/xml; charset=utf-8")
        .body(Body::from(body))
        .unwrap_or_else(|_| StatusCode::INTERNAL_SERVER_ERROR.into_response())
}

fn xml_escape(value: &str) -> String {
    value.replace('&', "&amp;").replace('<', "&lt;").replace('>', "&gt;").replace('"', "&quot;").replace('\'', "&apos;")
}

fn torznab_caps() -> String {
    format!(
        r#"<?xml version="1.0" encoding="UTF-8"?>
<caps>
  <server title="QNTM Core" version="{}"/>
  <limits max="100" default="20"/>
  <searching>
    <search available="yes" supportedParams="q"/>
    <tv-search available="yes" supportedParams="q,season,ep"/>
    <movie-search available="yes" supportedParams="q,imdbid"/>
  </searching>
  <categories>
    <category id="2000" name="Movies">
      <subcat id="2040" name="HD"/>
      <subcat id="2045" name="UHD"/>
    </category>
    <category id="5000" name="TV">
      <subcat id="5040" name="HD"/>
      <subcat id="5045" name="UHD"/>
    </category>
    <category id="3000" name="Audio"/>
    <category id="7000" name="Books"/>
  </categories>
</caps>
"#,
        env!("CARGO_PKG_VERSION")
    )
}

fn torznab_search(hits: &[SearchHit], offset: usize, total: usize) -> String {
    let mut out = String::from(
        r#"<?xml version="1.0" encoding="UTF-8"?>
<rss version="2.0" xmlns:torznab="http://torznab.com/schemas/2015/feed">
<channel>
  <title>QNTM Core</title>
  <description>QNTM Core Torznab search</description>
"#,
    );
    out.push_str(&format!("  <response offset=\"{offset}\" total=\"{total}\"/>\n"));
    for hit in hits {
        let category = match hit.kind.as_str() {
            "series" | "anime" => "5000",
            "music" => "3000",
            "book" => "7000",
            _ => "2000",
        };
        let magnet = format!("magnet:?xt=urn:btih:{}&dn={}", hit.info_hash, url_encode_component(&hit.title));
        out.push_str("  <item>\n");
        out.push_str(&format!("    <title>{}</title>\n", xml_escape(&hit.title)));
        out.push_str(&format!("    <guid isPermaLink=\"false\">{}</guid>\n", xml_escape(&hit.info_hash)));
        out.push_str(&format!("    <link>{}</link>\n", xml_escape(&magnet)));
        out.push_str(&format!("    <size>{}</size>\n", hit.total_size));
        if let Some(peers) = hit.seeders {
            out.push_str(&format!("    <torznab:attr name=\"seeders\" value=\"{peers}\"/>\n"));
        }
        out.push_str(&format!("    <torznab:attr name=\"category\" value=\"{category}\"/>\n"));
        out.push_str(&format!("    <torznab:attr name=\"infohash\" value=\"{}\"/>\n", hit.info_hash));
        out.push_str(&format!("    <torznab:attr name=\"size\" value=\"{}\"/>\n", hit.total_size));
        out.push_str("  </item>\n");
    }
    out.push_str("</channel>\n</rss>\n");
    out
}

fn url_encode_component(value: &str) -> String {
    let mut out = String::new();
    for byte in value.bytes() {
        if byte.is_ascii_alphanumeric() || matches!(byte, b'-' | b'_' | b'.' | b'~') {
            out.push(byte as char);
        } else {
            out.push_str(&format!("%{byte:02X}"));
        }
    }
    out
}

/// Build an index hit's Stremio-facing id for future stream resolution.
pub fn stremio_id_for_hash(hash: &str) -> String {
    format!("qntm:{hash}")
}

#[cfg(test)]
mod tests {
    use super::*;
    use axum::body::to_bytes;
    use tower::ServiceExt;

    fn fixture_state() -> (tempfile::TempDir, ApiState) {
        let dir = tempfile::tempdir().unwrap();
        let index = Arc::new(QntmIndex::open(dir.path()).unwrap());
        index
            .upsert_torrent(&qntm_index::TorrentInput {
                info_hash: "08ada5a7a6183aae1e09d831df6748d566095a10".into(),
                name: "Sintel".into(),
                files: vec![
                    qntm_index::IndexFile { path: "Sintel.mkv".into(), size: 100_000_000 },
                    qntm_index::IndexFile { path: "Sintel.srt".into(), size: 2_000 },
                ],
                total_size: 100_002_000,
                piece_length: Some(1 << 20),
                private: false,
                peers: Some(12),
                source: "dht".into(),
                seen_at: 1_800_000_000,
            })
            .unwrap();
        (dir, ApiState::new(index))
    }

    async fn body_text(response: Response) -> String {
        let bytes = to_bytes(response.into_body(), usize::MAX).await.unwrap();
        String::from_utf8(bytes.to_vec()).unwrap()
    }

    #[tokio::test]
    async fn search_and_stats_answer_from_the_index() {
        let (_dir, state) = fixture_state();
        let app = router(state);
        let response = app
            .clone()
            .oneshot(axum::http::Request::builder().uri("/search?q=sintel").body(Body::empty()).unwrap())
            .await
            .unwrap();
        assert_eq!(response.status(), StatusCode::OK);
        let body: Value = serde_json::from_str(&body_text(response).await).unwrap();
        assert_eq!(body["total"], 1);
        assert_eq!(body["hits"][0]["info_hash"], "08ada5a7a6183aae1e09d831df6748d566095a10");

        let response =
            app.oneshot(axum::http::Request::builder().uri("/stats").body(Body::empty()).unwrap()).await.unwrap();
        assert_eq!(response.status(), StatusCode::OK);
        let body: Value = serde_json::from_str(&body_text(response).await).unwrap();
        assert_eq!(body["index"]["torrents"], 1);
        assert_eq!(body["crawl"]["indexed"], 1);
        assert_eq!(body["politeness"]["max_packets_per_sec"], 20);
    }

    #[tokio::test]
    async fn undernet_and_unified_quantum_search_routes_work() {
        let dir = tempfile::tempdir().unwrap();
        let index = Arc::new(QntmIndex::open(dir.path()).unwrap());
        index
            .upsert_torrent(&qntm_index::TorrentInput {
                info_hash: "08ada5a7a6183aae1e09d831df6748d566095a10".into(),
                name: "Sintel".into(),
                files: vec![qntm_index::IndexFile { path: "Sintel.mkv".into(), size: 100_000_000 }],
                total_size: 100_000_000,
                piece_length: Some(1 << 20),
                private: false,
                peers: Some(12),
                source: "dht".into(),
                seen_at: 1_800_000_000,
            })
            .unwrap();
        let web = Arc::new(qntm_undernet::WebIndex::open(dir.path()).unwrap());
        let catalog = qntm_undernet::Catalog::parse(
            r#"{"schema":"qntm-undernet-catalog/v1","sources":[{"id":"wiki","name":"Fan Wiki","home":"https://wiki.example/","kind":"wiki","tags":["zines","fan-wiki"],"lang":"en"}]}"#,
        )
        .unwrap();
        web.sync_sources(&catalog, 1).unwrap();
        web.upsert_page(&qntm_undernet::WebPage {
            url: "https://wiki.example/wiki/zines".into(),
            final_url: "https://wiki.example/wiki/zines".into(),
            source_id: "wiki".into(),
            title: "Zine Archive".into(),
            description: Some("A fan wiki about zines".into()),
            text: "Zines are small circulation self-published works catalogued by fans.".into(),
            headings: vec!["Zine Archive".into()],
            tags: vec!["fan-wiki".into(), "zines".into()],
            kind: "wiki".into(),
            lang: Some("en".into()),
            domain: "wiki.example".into(),
            published_at: None,
            fetched_at: 1,
            http_status: 200,
            word_count: 10,
            content_hash: "h".into(),
        })
        .unwrap();
        let state = ApiState::new(index).with_web(web);
        let app = router(state);

        let response = app
            .clone()
            .oneshot(
                axum::http::Request::builder()
                    .uri("/undernet/search?q=zines&kind=wiki&tag=zines")
                    .body(Body::empty())
                    .unwrap(),
            )
            .await
            .unwrap();
        assert_eq!(response.status(), StatusCode::OK);
        let body: Value = serde_json::from_str(&body_text(response).await).unwrap();
        assert_eq!(body["total"], 1);
        assert_eq!(body["hits"][0]["title"], "Zine Archive");
        assert_eq!(body["hits"][0]["kind"], "wiki");

        let stats = app
            .clone()
            .oneshot(axum::http::Request::builder().uri("/undernet/stats").body(Body::empty()).unwrap())
            .await
            .unwrap();
        let stats: Value = serde_json::from_str(&body_text(stats).await).unwrap();
        assert_eq!(stats["undernet"]["pages"], 1);
        assert_eq!(stats["undernet"]["sources"], 1);

        let sources = app
            .clone()
            .oneshot(axum::http::Request::builder().uri("/undernet/sources").body(Body::empty()).unwrap())
            .await
            .unwrap();
        let sources: Value = serde_json::from_str(&body_text(sources).await).unwrap();
        assert_eq!(sources["sources"][0]["id"], "wiki");

        let unified = app
            .oneshot(axum::http::Request::builder().uri("/quantum/search?q=zines").body(Body::empty()).unwrap())
            .await
            .unwrap();
        assert_eq!(unified.status(), StatusCode::OK);
        let unified: Value = serde_json::from_str(&body_text(unified).await).unwrap();
        assert_eq!(unified["web"]["total"], 1);
        assert_eq!(unified["web"]["hits"][0]["url"], "https://wiki.example/wiki/zines");
        assert!(unified["torrents"]["hits"].is_array());
    }

    #[tokio::test]
    async fn stream_endpoint_is_an_explicit_phase0_stub() {
        let (_dir, state) = fixture_state();
        let app = router(state);
        let response = app
            .oneshot(axum::http::Request::builder().uri("/streams/movie/tt0133093").body(Body::empty()).unwrap())
            .await
            .unwrap();
        assert_eq!(response.status(), StatusCode::OK);
        assert_eq!(response.headers().get("x-qntm-stage").unwrap(), "phase0-stub");
        let body: Value = serde_json::from_str(&body_text(response).await).unwrap();
        assert_eq!(body["streams"], json!([]));
    }

    #[tokio::test]
    async fn torznab_caps_search_and_stremio_routes_work() {
        let (_dir, state) = fixture_state();
        let app = router(state);
        let caps = app
            .clone()
            .oneshot(axum::http::Request::builder().uri("/torznab?t=caps").body(Body::empty()).unwrap())
            .await
            .unwrap();
        assert_eq!(caps.status(), StatusCode::OK);
        let caps_text = body_text(caps).await;
        assert!(caps_text.contains("<caps>"));
        assert!(caps_text.contains("category id=\"2000\""));

        let search = app
            .clone()
            .oneshot(axum::http::Request::builder().uri("/torznab?t=search&q=sintel").body(Body::empty()).unwrap())
            .await
            .unwrap();
        let search_text = body_text(search).await;
        assert!(search_text.contains("<title>Sintel</title>"));
        assert!(search_text.contains("magnet:?xt=urn:btih:08ada5a7a6183aae1e09d831df6748d566095a10"));
        assert!(search_text.contains("<torznab:attr name=\"infohash\""));

        let manifest = app
            .clone()
            .oneshot(axum::http::Request::builder().uri("/manifest.json").body(Body::empty()).unwrap())
            .await
            .unwrap();
        let manifest_body: Value = serde_json::from_str(&body_text(manifest).await).unwrap();
        assert_eq!(manifest_body["id"], "community.qntm");
        assert_eq!(manifest_body["resources"].as_array().unwrap().len(), 2);

        let catalog = app
            .clone()
            .oneshot(
                axum::http::Request::builder()
                    .uri("/catalog/movie/qntm-search/search=sintel.json")
                    .body(Body::empty())
                    .unwrap(),
            )
            .await
            .unwrap();
        let catalog_body: Value = serde_json::from_str(&body_text(catalog).await).unwrap();
        assert_eq!(catalog_body["metas"][0]["name"], "Sintel");
        assert!(catalog_body["metas"][0]["id"].as_str().unwrap().starts_with("qntm:"));

        let prefixed = app
            .oneshot(
                axum::http::Request::builder().uri("/demo/stream/movie/tt0133093.json").body(Body::empty()).unwrap(),
            )
            .await
            .unwrap();
        assert_eq!(prefixed.status(), StatusCode::OK);
        let prefixed_body: Value = serde_json::from_str(&body_text(prefixed).await).unwrap();
        assert_eq!(prefixed_body["streams"], json!([]));
    }

    #[test]
    fn openapi_schema_is_committed_and_covers_v0_paths() {
        let schema: Value = serde_json::from_str(include_str!("../../../docs/openapi.json")).unwrap();
        assert_eq!(schema["openapi"], "3.1.0");
        let paths = schema["paths"].as_object().unwrap();
        for path in ["/search", "/streams/{mediaType}/{id}", "/torznab", "/stats", "/manifest.json"] {
            assert!(paths.contains_key(path), "missing OpenAPI path {path}");
        }
        let tools: &Vec<Value> = schema["x-mcp-tools"]["tools"].as_array().unwrap();
        let names: Vec<&str> = tools.iter().filter_map(Value::as_str).collect();
        assert_eq!(names, ["search", "best_release", "resolve_streams", "play"]);
    }

    #[test]
    fn mcp_tool_contract_is_committed_for_phase_three() {
        let doc: Value = serde_json::from_str(include_str!("../../../docs/mcp-tools.json")).unwrap();
        assert_eq!(doc["schema"], "qntm-mcp-tools/v0");
        let tools = doc["tools"].as_array().unwrap();
        let names: Vec<&str> = tools.iter().filter_map(|tool| tool["name"].as_str()).collect();
        assert_eq!(names, ["search", "best_release", "resolve_streams", "play"]);
        for tool in tools {
            assert_eq!(tool["phase"], 3);
            assert_eq!(tool["status"], "contract-only");
            assert!(tool["description"].as_str().is_some_and(|text| text.len() > 20));
            assert!(tool["inputSchema"].is_object());
            assert!(tool["outputSchema"].is_object());
        }
    }
}
