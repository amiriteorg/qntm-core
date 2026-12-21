//! Persistent Undernet index: SQLite for curated sources, pages and the resumable crawl queue;
//! Tantivy for fast BM25 full-text search with snippets and exact facet filters.

use std::path::Path;
use std::sync::Mutex;
use std::time::Instant;

use rusqlite::{Connection, OptionalExtension, params};
use serde::{Deserialize, Serialize};
use tantivy::collector::{Count, TopDocs};
use tantivy::directory::MmapDirectory;
use tantivy::query::{AllQuery, BooleanQuery, Occur, QueryParser, TermQuery};
use tantivy::schema::{
    FAST, Field, IndexRecordOption, STORED, STRING, Schema, TantivyDocument, TextFieldIndexing, TextOptions, Value,
};
use tantivy::snippet::SnippetGenerator;
use tantivy::tokenizer::{AsciiFoldingFilter, LowerCaser, RemoveLongFilter, SimpleTokenizer, TextAnalyzer};
use tantivy::{Index, IndexReader, IndexWriter, ReloadPolicy, Term};

use crate::catalog::Catalog;

pub const UNDERNET_SCHEMA_VERSION: u32 = 1;
pub const MAX_SEARCH_LIMIT: usize = 100;
const WRITER_HEAP_BYTES: usize = 30_000_000;
const TOKENIZER: &str = "undernet";
const TANTIVY_DIR: &str = "undernet-tantivy-v1";
const SQLITE_FILE: &str = "undernet.sqlite";

#[derive(Debug, thiserror::Error)]
pub enum WebIndexError {
    #[error("sqlite error: {0}")]
    Sqlite(#[from] rusqlite::Error),
    #[error("tantivy error: {0}")]
    Tantivy(#[from] tantivy::TantivyError),
    #[error("io error: {0}")]
    Io(#[from] std::io::Error),
    #[error("unsupported undernet schema version {0}")]
    SchemaVersion(u32),
}

pub type Result<T> = std::result::Result<T, WebIndexError>;

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct WebSourceRecord {
    pub id: String,
    pub name: String,
    pub home: String,
    pub kind: String,
    pub tags: Vec<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub lang: Option<String>,
    pub tor: bool,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub notes: Option<String>,
}

#[derive(Debug, Clone)]
pub struct WebPage {
    pub url: String,
    pub final_url: String,
    pub source_id: String,
    pub title: String,
    pub description: Option<String>,
    pub text: String,
    pub headings: Vec<String>,
    pub tags: Vec<String>,
    pub kind: String,
    pub lang: Option<String>,
    pub domain: String,
    pub published_at: Option<String>,
    pub fetched_at: i64,
    pub http_status: u16,
    pub word_count: usize,
    pub content_hash: String,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct QueueItem {
    pub url: String,
    pub source_id: String,
    pub depth: u32,
    /// Attempt number just claimed (1-based).
    pub attempts: u32,
}

#[derive(Debug, Clone, Default, Serialize, Deserialize)]
pub struct WebQueueStats {
    pub queued: u64,
    pub fetching: u64,
    pub failed: u64,
    pub skipped: u64,
}

#[derive(Debug, Clone, Default, Serialize, Deserialize)]
pub struct WebIndexStats {
    pub schema_version: u32,
    pub pages: u64,
    pub sources: u64,
    pub queued: u64,
    pub fetching: u64,
    pub failed: u64,
    pub skipped: u64,
    pub tantivy_docs: u64,
    pub last_fetched_at: Option<i64>,
}

#[derive(Debug, Clone, Default, Serialize, Deserialize)]
pub struct WebSearchQuery {
    pub text: String,
    pub kind: Option<String>,
    pub source: Option<String>,
    pub tag: Option<String>,
    pub lang: Option<String>,
    pub domain: Option<String>,
    pub limit: usize,
    pub offset: usize,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct WebSearchHit {
    pub url: String,
    pub title: String,
    pub source_id: String,
    pub kind: String,
    pub tags: Vec<String>,
    pub lang: Option<String>,
    pub domain: String,
    pub description: Option<String>,
    pub snippet: String,
    pub published_at: Option<String>,
    pub fetched_at: i64,
    pub word_count: u64,
    pub score: f32,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct WebSearchResults {
    pub hits: Vec<WebSearchHit>,
    pub total: usize,
    pub took_ms: f64,
}

#[derive(Clone, Copy)]
struct Fields {
    url: Field,
    source_id: Field,
    title: Field,
    body: Field,
    headings: Field,
    description: Field,
    tags: Field,
    kind: Field,
    lang: Field,
    domain: Field,
    published_at: Field,
    fetched_at: Field,
    word_count: Field,
    content_hash: Field,
}

fn build_schema() -> (Schema, Fields) {
    let text = |stored: bool| {
        let indexing = TextFieldIndexing::default()
            .set_tokenizer(TOKENIZER)
            .set_index_option(IndexRecordOption::WithFreqsAndPositions);
        let options = TextOptions::default().set_indexing_options(indexing);
        if stored { options.set_stored() } else { options }
    };
    let mut b = Schema::builder();
    let fields = Fields {
        url: b.add_text_field("url", STRING | STORED),
        source_id: b.add_text_field("source_id", STRING | STORED | FAST),
        title: b.add_text_field("title", text(true)),
        body: b.add_text_field("body", text(true)),
        headings: b.add_text_field("headings", text(true)),
        description: b.add_text_field("description", STORED),
        tags: b.add_text_field("tags", STRING | STORED),
        kind: b.add_text_field("kind", STRING | STORED | FAST),
        lang: b.add_text_field("lang", STRING | STORED | FAST),
        domain: b.add_text_field("domain", STRING | STORED | FAST),
        published_at: b.add_text_field("published_at", STORED),
        fetched_at: b.add_i64_field("fetched_at", STORED | FAST),
        word_count: b.add_u64_field("word_count", STORED | FAST),
        content_hash: b.add_text_field("content_hash", STRING | STORED),
    };
    (b.build(), fields)
}

fn register_tokenizer(index: &Index) {
    let analyzer = TextAnalyzer::builder(SimpleTokenizer::default())
        .filter(RemoveLongFilter::limit(60))
        .filter(LowerCaser)
        .filter(AsciiFoldingFilter)
        .build();
    index.tokenizers().register(TOKENIZER, analyzer);
}

const SCHEMA_SQL: &str = r#"
CREATE TABLE IF NOT EXISTS web_meta (
    key TEXT PRIMARY KEY,
    value TEXT NOT NULL
);
CREATE TABLE IF NOT EXISTS web_sources (
    id TEXT PRIMARY KEY,
    name TEXT NOT NULL,
    home TEXT NOT NULL,
    kind TEXT NOT NULL,
    tags TEXT NOT NULL,
    lang TEXT,
    tor INTEGER NOT NULL DEFAULT 0,
    notes TEXT,
    updated_at INTEGER NOT NULL
);
CREATE TABLE IF NOT EXISTS web_pages (
    url TEXT PRIMARY KEY,
    final_url TEXT NOT NULL,
    source_id TEXT NOT NULL,
    title TEXT NOT NULL,
    description TEXT,
    headings TEXT NOT NULL,
    tags TEXT NOT NULL,
    kind TEXT NOT NULL,
    lang TEXT,
    domain TEXT NOT NULL,
    published_at TEXT,
    fetched_at INTEGER NOT NULL,
    http_status INTEGER NOT NULL,
    word_count INTEGER NOT NULL,
    content_hash TEXT NOT NULL
);
CREATE INDEX IF NOT EXISTS idx_web_pages_source ON web_pages(source_id);
CREATE INDEX IF NOT EXISTS idx_web_pages_fetched ON web_pages(fetched_at);
CREATE TABLE IF NOT EXISTS web_queue (
    url TEXT PRIMARY KEY,
    source_id TEXT NOT NULL,
    depth INTEGER NOT NULL,
    state TEXT NOT NULL DEFAULT 'queued',
    available_at INTEGER NOT NULL,
    claimed_at INTEGER,
    attempts INTEGER NOT NULL DEFAULT 0,
    last_error TEXT
);
CREATE INDEX IF NOT EXISTS idx_web_queue_due ON web_queue(state, available_at);
"#;

fn open_store(path: &Path) -> Result<Connection> {
    let conn = Connection::open(path)?;
    conn.pragma_update(None, "foreign_keys", "ON")?;
    conn.pragma_update(None, "journal_mode", "WAL")?;
    conn.execute_batch(SCHEMA_SQL)?;
    let existing: Option<String> =
        conn.query_row("SELECT value FROM web_meta WHERE key = 'schema_version'", [], |row| row.get(0)).optional()?;
    match existing.as_deref().and_then(|value| value.parse::<u32>().ok()) {
        Some(version) if version != UNDERNET_SCHEMA_VERSION => return Err(WebIndexError::SchemaVersion(version)),
        Some(_) => {}
        None => {
            conn.execute(
                "INSERT INTO web_meta (key, value) VALUES ('schema_version', ?1)",
                params![UNDERNET_SCHEMA_VERSION.to_string()],
            )?;
        }
    }
    Ok(conn)
}

pub struct WebIndex {
    index: Index,
    reader: IndexReader,
    writer: Mutex<IndexWriter>,
    conn: Mutex<Connection>,
    fields: Fields,
}

impl WebIndex {
    /// Open or create the Undernet index under `dir` (`undernet.sqlite` + `undernet-tantivy-v1/`).
    pub fn open(dir: &Path) -> Result<Self> {
        std::fs::create_dir_all(dir)?;
        let conn = open_store(&dir.join(SQLITE_FILE))?;
        let (schema, fields) = build_schema();
        let tantivy_dir = dir.join(TANTIVY_DIR);
        std::fs::create_dir_all(&tantivy_dir)?;
        let directory = MmapDirectory::open(&tantivy_dir)
            .map_err(|error| WebIndexError::Io(std::io::Error::other(error.to_string())))?;
        let index = Index::open_or_create(directory, schema.clone())?;
        if index.schema() != schema {
            return Err(WebIndexError::Tantivy(tantivy::TantivyError::SchemaError(
                "Tantivy schema does not match Undernet v1".into(),
            )));
        }
        register_tokenizer(&index);
        let reader = index.reader_builder().reload_policy(ReloadPolicy::OnCommitWithDelay).try_into()?;
        let writer = index.writer_with_num_threads(1, WRITER_HEAP_BYTES)?;
        Ok(Self { index, reader, writer: Mutex::new(writer), conn: Mutex::new(conn), fields })
    }

    pub fn sync_sources(&self, catalog: &Catalog, now: i64) -> Result<()> {
        let conn = self.conn.lock().unwrap_or_else(|poison| poison.into_inner());
        for source in &catalog.sources {
            conn.execute(
                "INSERT INTO web_sources (id, name, home, kind, tags, lang, tor, notes, updated_at)
                 VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7, ?8, ?9)
                 ON CONFLICT(id) DO UPDATE SET
                    name = excluded.name, home = excluded.home, kind = excluded.kind,
                    tags = excluded.tags, lang = excluded.lang, tor = excluded.tor,
                    notes = excluded.notes, updated_at = excluded.updated_at",
                params![
                    source.id,
                    source.name,
                    source.home,
                    source.kind,
                    serde_json::to_string(&source.tags).unwrap_or_else(|_| "[]".into()),
                    source.lang,
                    if source.tor { 1 } else { 0 },
                    source.notes,
                    now
                ],
            )?;
        }
        Ok(())
    }

    pub fn list_sources(&self) -> Result<Vec<WebSourceRecord>> {
        let conn = self.conn.lock().unwrap_or_else(|poison| poison.into_inner());
        let mut stmt =
            conn.prepare("SELECT id, name, home, kind, tags, lang, tor, notes FROM web_sources ORDER BY name, id")?;
        let rows = stmt.query_map([], |row| {
            let tags_json: String = row.get(4)?;
            Ok(WebSourceRecord {
                id: row.get(0)?,
                name: row.get(1)?,
                home: row.get(2)?,
                kind: row.get(3)?,
                tags: serde_json::from_str(&tags_json).unwrap_or_default(),
                lang: row.get(5)?,
                tor: row.get::<_, i64>(6)? != 0,
                notes: row.get(7)?,
            })
        })?;
        rows.collect::<std::result::Result<Vec<_>, _>>().map_err(Into::into)
    }

    pub fn upsert_page(&self, page: &WebPage) -> Result<()> {
        {
            let conn = self.conn.lock().unwrap_or_else(|poison| poison.into_inner());
            conn.execute(
                "INSERT INTO web_pages (url, final_url, source_id, title, description, headings, tags, kind, lang, domain,
                                        published_at, fetched_at, http_status, word_count, content_hash)
                 VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7, ?8, ?9, ?10, ?11, ?12, ?13, ?14, ?15)
                 ON CONFLICT(url) DO UPDATE SET
                    final_url = excluded.final_url, source_id = excluded.source_id, title = excluded.title,
                    description = excluded.description, headings = excluded.headings, tags = excluded.tags,
                    kind = excluded.kind, lang = excluded.lang, domain = excluded.domain,
                    published_at = excluded.published_at, fetched_at = excluded.fetched_at,
                    http_status = excluded.http_status, word_count = excluded.word_count,
                    content_hash = excluded.content_hash",
                params![
                    page.url,
                    page.final_url,
                    page.source_id,
                    page.title,
                    page.description,
                    serde_json::to_string(&page.headings).unwrap_or_else(|_| "[]".into()),
                    serde_json::to_string(&page.tags).unwrap_or_else(|_| "[]".into()),
                    page.kind,
                    page.lang,
                    page.domain,
                    page.published_at,
                    page.fetched_at,
                    page.http_status as i64,
                    page.word_count as i64,
                    page.content_hash
                ],
            )?;
        }
        let f = self.fields;
        let mut doc = TantivyDocument::default();
        doc.add_text(f.url, &page.url);
        doc.add_text(f.source_id, &page.source_id);
        doc.add_text(f.title, &page.title);
        doc.add_text(f.body, &page.text);
        for heading in &page.headings {
            doc.add_text(f.headings, heading);
        }
        if let Some(description) = &page.description {
            doc.add_text(f.description, description);
        }
        for tag in &page.tags {
            doc.add_text(f.tags, tag.to_ascii_lowercase());
        }
        doc.add_text(f.kind, &page.kind);
        if let Some(lang) = &page.lang {
            doc.add_text(f.lang, lang);
        }
        doc.add_text(f.domain, &page.domain);
        if let Some(published) = &page.published_at {
            doc.add_text(f.published_at, published);
        }
        doc.add_i64(f.fetched_at, page.fetched_at);
        doc.add_u64(f.word_count, page.word_count as u64);
        doc.add_text(f.content_hash, &page.content_hash);
        let mut writer = self.writer.lock().unwrap_or_else(|poison| poison.into_inner());
        writer.delete_term(Term::from_field_text(f.url, &page.url));
        writer.add_document(doc)?;
        writer.commit()?;
        drop(writer);
        self.reader.reload()?;
        Ok(())
    }

    /// Queue a URL once. Returns true when newly queued.
    pub fn enqueue(&self, url: &str, source_id: &str, depth: u32, now: i64) -> Result<bool> {
        let conn = self.conn.lock().unwrap_or_else(|poison| poison.into_inner());
        let changed = conn.execute(
            "INSERT OR IGNORE INTO web_queue (url, source_id, depth, state, available_at, attempts, claimed_at)
             VALUES (?1, ?2, ?3, 'queued', ?4, 0, NULL)",
            params![url, source_id, depth as i64, now],
        )?;
        Ok(changed == 1)
    }

    pub fn claim_next(&self, now: i64, max_attempts: u32) -> Result<Option<QueueItem>> {
        let conn = self.conn.lock().unwrap_or_else(|poison| poison.into_inner());
        let tx = conn.unchecked_transaction()?;
        let row: Option<(String, String, i64, i64)> = tx
            .query_row(
                "SELECT url, source_id, depth, attempts FROM web_queue
                 WHERE state = 'queued' AND available_at <= ?1 AND attempts < ?2
                 ORDER BY depth ASC, available_at ASC, url ASC LIMIT 1",
                params![now, i64::from(max_attempts)],
                |row| Ok((row.get(0)?, row.get(1)?, row.get(2)?, row.get(3)?)),
            )
            .optional()?;
        let Some((url, source_id, depth, attempts)) = row else {
            tx.commit()?;
            return Ok(None);
        };
        let attempts = attempts + 1;
        tx.execute(
            "UPDATE web_queue SET state = 'fetching', claimed_at = ?2, attempts = ?3 WHERE url = ?1",
            params![url, now, attempts],
        )?;
        tx.commit()?;
        Ok(Some(QueueItem { url, source_id, depth: depth.max(0) as u32, attempts: attempts.max(1) as u32 }))
    }

    pub fn mark_indexed(&self, url: &str) -> Result<()> {
        let conn = self.conn.lock().unwrap_or_else(|poison| poison.into_inner());
        conn.execute("DELETE FROM web_queue WHERE url = ?1", params![url])?;
        Ok(())
    }

    pub fn mark_skipped(&self, url: &str, reason: &str) -> Result<()> {
        let conn = self.conn.lock().unwrap_or_else(|poison| poison.into_inner());
        conn.execute("UPDATE web_queue SET state = 'skipped', last_error = ?2 WHERE url = ?1", params![url, reason])?;
        Ok(())
    }

    pub fn mark_failed(&self, url: &str, attempts: u32, error: &str, retry_at: i64, max_attempts: u32) -> Result<()> {
        let conn = self.conn.lock().unwrap_or_else(|poison| poison.into_inner());
        if attempts >= max_attempts {
            conn.execute("UPDATE web_queue SET state = 'failed', last_error = ?2 WHERE url = ?1", params![url, error])?;
        } else {
            conn.execute(
                "UPDATE web_queue SET state = 'queued', available_at = ?2, last_error = ?3 WHERE url = ?1",
                params![url, retry_at, error],
            )?;
        }
        Ok(())
    }

    /// Return any in-flight claims to the queue after a crash/restart.
    pub fn recover_fetching(&self) -> Result<u64> {
        let conn = self.conn.lock().unwrap_or_else(|poison| poison.into_inner());
        let changed =
            conn.execute("UPDATE web_queue SET state = 'queued', claimed_at = NULL WHERE state = 'fetching'", [])?;
        Ok(changed as u64)
    }

    pub fn queue_stats(&self) -> Result<WebQueueStats> {
        let conn = self.conn.lock().unwrap_or_else(|poison| poison.into_inner());
        let mut stats = WebQueueStats::default();
        let mut stmt = conn.prepare("SELECT state, COUNT(*) FROM web_queue GROUP BY state")?;
        let rows = stmt.query_map([], |row| Ok((row.get::<_, String>(0)?, row.get::<_, i64>(1)?)))?;
        for row in rows {
            let (state, count) = row?;
            let count = count.max(0) as u64;
            match state.as_str() {
                "queued" => stats.queued = count,
                "fetching" => stats.fetching = count,
                "failed" => stats.failed = count,
                "skipped" => stats.skipped = count,
                _ => {}
            }
        }
        Ok(stats)
    }

    pub fn stats(&self) -> Result<WebIndexStats> {
        let conn = self.conn.lock().unwrap_or_else(|poison| poison.into_inner());
        let pages: i64 = conn.query_row("SELECT COUNT(*) FROM web_pages", [], |row| row.get(0))?;
        let sources: i64 = conn.query_row("SELECT COUNT(*) FROM web_sources", [], |row| row.get(0))?;
        let last_fetched_at: Option<i64> =
            conn.query_row("SELECT MAX(fetched_at) FROM web_pages", [], |row| row.get(0))?;
        drop(conn);
        let queue = self.queue_stats()?;
        Ok(WebIndexStats {
            schema_version: UNDERNET_SCHEMA_VERSION,
            pages: pages.max(0) as u64,
            sources: sources.max(0) as u64,
            queued: queue.queued,
            fetching: queue.fetching,
            failed: queue.failed,
            skipped: queue.skipped,
            tantivy_docs: self.reader.searcher().num_docs(),
            last_fetched_at,
        })
    }

    pub fn search(&self, query: &WebSearchQuery) -> Result<WebSearchResults> {
        let started = Instant::now();
        let limit = query.limit.clamp(1, MAX_SEARCH_LIMIT);
        let offset = query.offset.min(10_000);
        let searcher = self.reader.searcher();
        let f = self.fields;
        let mut parser = QueryParser::for_index(&self.index, vec![f.title, f.headings, f.body]);
        parser.set_field_boost(f.title, 3.0);
        parser.set_field_boost(f.headings, 2.0);
        parser.set_field_boost(f.body, 1.0);
        let text = query.text.trim();
        let text_query: Box<dyn tantivy::query::Query> =
            if text.is_empty() { Box::new(AllQuery) } else { parser.parse_query_lenient(text).0 };
        let mut clauses: Vec<(Occur, Box<dyn tantivy::query::Query>)> = vec![(Occur::Must, text_query)];
        let mut add_filter = |field: Field, value: &Option<String>, lowercase: bool| {
            if let Some(value) = value.as_deref().map(str::trim).filter(|value| !value.is_empty()) {
                let value = if lowercase { value.to_ascii_lowercase() } else { value.to_string() };
                clauses.push((
                    Occur::Must,
                    Box::new(TermQuery::new(Term::from_field_text(field, &value), IndexRecordOption::Basic)),
                ));
            }
        };
        add_filter(f.kind, &query.kind, true);
        add_filter(f.source_id, &query.source, false);
        add_filter(f.tags, &query.tag, true);
        add_filter(f.lang, &query.lang, true);
        add_filter(f.domain, &query.domain, true);
        let combined: Box<dyn tantivy::query::Query> = if clauses.len() == 1 {
            clauses.pop().expect("one clause").1
        } else {
            Box::new(BooleanQuery::new(clauses))
        };
        let total = searcher.search(&*combined, &Count)?;
        let mut snippet_generator = SnippetGenerator::create(&searcher, &*combined, f.body)?;
        snippet_generator.set_max_num_chars(220);
        let window = (offset + limit).saturating_mul(3).clamp(limit, 50_000);
        let top = searcher.search(&*combined, &TopDocs::with_limit(window).order_by_score())?;
        let mut hits = Vec::with_capacity(limit);
        for (score, address) in top.into_iter().skip(offset).take(limit) {
            let doc: TantivyDocument = searcher.doc(address)?;
            let heading_text: Vec<String> =
                doc.get_all(f.headings).filter_map(|value| value.as_str().map(str::to_owned)).collect();
            let tags: Vec<String> = doc.get_all(f.tags).filter_map(|value| value.as_str().map(str::to_owned)).collect();
            let snippet = {
                let generated = snippet_generator.snippet_from_doc(&doc).fragment().trim().to_string();
                if generated.is_empty() {
                    doc.get_first(f.description)
                        .and_then(|value| value.as_str())
                        .unwrap_or("")
                        .chars()
                        .take(220)
                        .collect()
                } else {
                    generated
                }
            };
            let _ = heading_text;
            hits.push(WebSearchHit {
                url: text_of(&doc, f.url),
                title: text_of(&doc, f.title),
                source_id: text_of(&doc, f.source_id),
                kind: text_of(&doc, f.kind),
                tags,
                lang: opt_text(&doc, f.lang),
                domain: text_of(&doc, f.domain),
                description: opt_text(&doc, f.description),
                snippet,
                published_at: opt_text(&doc, f.published_at),
                fetched_at: doc.get_first(f.fetched_at).and_then(|value| value.as_i64()).unwrap_or(0),
                word_count: doc.get_first(f.word_count).and_then(|value| value.as_u64()).unwrap_or(0),
                score,
            });
        }
        Ok(WebSearchResults { hits, total, took_ms: started.elapsed().as_secs_f64() * 1000.0 })
    }
}

fn text_of(doc: &TantivyDocument, field: Field) -> String {
    doc.get_first(field).and_then(|value| value.as_str()).unwrap_or_default().to_owned()
}

fn opt_text(doc: &TantivyDocument, field: Field) -> Option<String> {
    doc.get_first(field).and_then(|value| value.as_str()).map(str::to_owned)
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::catalog::CATALOG_SCHEMA;

    fn page(url: &str, title: &str, text: &str, kind: &str, tags: &[&str]) -> WebPage {
        WebPage {
            url: url.to_string(),
            final_url: url.to_string(),
            source_id: "example".into(),
            title: title.to_string(),
            description: Some(format!("About {title}")),
            text: text.to_string(),
            headings: vec![title.to_string()],
            tags: tags.iter().map(|tag| tag.to_string()).collect(),
            kind: kind.into(),
            lang: Some("en".into()),
            domain: "example.org".into(),
            published_at: Some("2026-01-01".into()),
            fetched_at: 100,
            http_status: 200,
            word_count: text.split_whitespace().count(),
            content_hash: format!("hash-{url}"),
        }
    }

    #[test]
    fn round_trips_sources_queue_and_search_filters() {
        let dir = tempfile::tempdir().unwrap();
        let index = WebIndex::open(dir.path()).unwrap();
        let catalog = Catalog::parse(&format!(
            r#"{{"schema":"{CATALOG_SCHEMA}","sources":[{{"id":"example","name":"Example Forum","home":"https://example.org/","kind":"forum","tags":["rpg"]}}]}}"#
        ))
        .unwrap();
        index.sync_sources(&catalog, 10).unwrap();
        let sources = index.list_sources().unwrap();
        assert_eq!(sources.len(), 1);
        assert_eq!(sources[0].name, "Example Forum");

        assert!(index.enqueue("https://example.org/thread/1", "example", 0, 10).unwrap());
        assert!(!index.enqueue("https://example.org/thread/1", "example", 0, 10).unwrap(), "dedupe queue");
        let item = index.claim_next(10, 2).unwrap().unwrap();
        assert_eq!(item.url, "https://example.org/thread/1");
        assert_eq!(item.attempts, 1);
        assert!(index.claim_next(10, 2).unwrap().is_none(), "claimed row is in flight");
        index.mark_failed(&item.url, item.attempts, "timeout", 20, 2).unwrap();
        assert!(index.claim_next(15, 2).unwrap().is_none(), "retry is scheduled later");
        let item = index.claim_next(20, 2).unwrap().unwrap();
        assert_eq!(item.attempts, 2);
        index.mark_failed(&item.url, item.attempts, "timeout", 30, 2).unwrap();
        assert_eq!(index.queue_stats().unwrap().failed, 1);

        index
            .upsert_page(&page(
                "https://example.org/wiki/zines",
                "Zine Archive",
                "Zines are self-published small circulation works traded at shows.",
                "wiki",
                &["zines", "archive"],
            ))
            .unwrap();
        index
            .upsert_page(&page(
                "https://example.org/forum/thread/1",
                "Forum thread about maps",
                "Cartography and old maps in fan wikis.",
                "forum",
                &["maps"],
            ))
            .unwrap();
        let hits = index
            .search(&WebSearchQuery { text: "self-published zines".into(), limit: 10, ..Default::default() })
            .unwrap();
        assert_eq!(hits.total, 1);
        assert_eq!(hits.hits[0].title, "Zine Archive");
        assert!(hits.hits[0].snippet.contains("self-published") || hits.hits[0].snippet.contains("Zines"));
        let filtered = index
            .search(&WebSearchQuery {
                text: "".into(),
                kind: Some("forum".into()),
                tag: Some("maps".into()),
                limit: 10,
                ..Default::default()
            })
            .unwrap();
        assert_eq!(filtered.total, 1);
        assert_eq!(filtered.hits[0].title, "Forum thread about maps");
        let stats = index.stats().unwrap();
        assert_eq!(stats.pages, 2);
        assert_eq!(stats.sources, 1);
        assert_eq!(stats.tantivy_docs, 2);
    }

    #[test]
    fn persists_across_reopen_and_rejects_unknown_schema() {
        let dir = tempfile::tempdir().unwrap();
        {
            let index = WebIndex::open(dir.path()).unwrap();
            index
                .upsert_page(&page(
                    "https://example.org/a",
                    "Persisted",
                    "A persistent page about archives.",
                    "archive",
                    &[],
                ))
                .unwrap();
        }
        let reopened = WebIndex::open(dir.path()).unwrap();
        assert_eq!(reopened.stats().unwrap().pages, 1);
        assert_eq!(
            reopened
                .search(&WebSearchQuery { text: "persistent".into(), limit: 5, ..Default::default() })
                .unwrap()
                .total,
            1
        );
        let conn = Connection::open(dir.path().join(SQLITE_FILE)).unwrap();
        conn.execute("UPDATE web_meta SET value = '99' WHERE key = 'schema_version'", []).unwrap();
        assert!(matches!(WebIndex::open(dir.path()), Err(WebIndexError::SchemaVersion(99))));
    }
}
