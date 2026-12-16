//! The qntm-core index: a Tantivy full-text index plus a SQLite relation and
//! seen-set store.
//!
//! Phase 0 scaffold establishes the schema, forward-only SQLite migrations and
//! the spike path: DHT/BEP 9 metadata -> parser -> index -> search. Retention
//! policies and group reputation are Phase 1/2 work.

use std::path::{Path, PathBuf};
use std::sync::Mutex;
use std::time::Instant;

use qntm_parse::{ParsedRelease, parse_release};
use rusqlite::{Connection, OptionalExtension, params};
use serde::{Deserialize, Serialize};
use tantivy::collector::{Count, TopDocs};
use tantivy::directory::MmapDirectory;
use tantivy::query::{AllQuery, BooleanQuery, Occur, QueryParser, TermQuery};
use tantivy::schema::{
    FAST, Field, IndexRecordOption, STORED, STRING, Schema, TantivyDocument, TextFieldIndexing, TextOptions, Value,
};
use tantivy::tokenizer::{
    AsciiFoldingFilter, Language, LowerCaser, RemoveLongFilter, SimpleTokenizer, Stemmer, TextAnalyzer,
};
use tantivy::{Index, IndexReader, IndexWriter, ReloadPolicy, Term};

/// Version of the SQLite schema and on-disk index directory layout.
pub const SCHEMA_VERSION: u32 = 1;
pub const MAX_LIMIT: usize = 100;
pub const MAX_OFFSET: usize = 10_000;
const WRITER_HEAP_BYTES: usize = 50_000_000;
const TOKENIZER: &str = "qntm";
const TANTIVY_DIR: &str = "tantivy-v1";
const SQLITE_FILE: &str = "store.sqlite";

#[derive(Debug, thiserror::Error)]
pub enum IndexError {
    #[error("sqlite error: {0}")]
    Sqlite(#[from] rusqlite::Error),
    #[error("tantivy error: {0}")]
    Tantivy(#[from] tantivy::TantivyError),
    #[error("io error: {0}")]
    Io(#[from] std::io::Error),
    #[error("invalid info hash: {0}")]
    InvalidInfoHash(String),
    #[error("unsupported index schema version {found} (expected {expected})")]
    SchemaVersion { found: u32, expected: u32 },
    #[error("corrupt stored document: {0}")]
    Corrupt(String),
}

pub type Result<T> = std::result::Result<T, IndexError>;

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct IndexFile {
    pub path: String,
    pub size: u64,
}

/// An acquisition result ready to be indexed. `info_hash` is 40 hex chars.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct TorrentInput {
    pub info_hash: String,
    pub name: String,
    pub files: Vec<IndexFile>,
    pub total_size: u64,
    pub piece_length: Option<u64>,
    pub private: bool,
    pub peers: Option<usize>,
    /// Where this release was seen (e.g. `dht`, `torznab:indexer`, `rss:feed`).
    pub source: String,
    /// Unix seconds.
    pub seen_at: i64,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct TorrentRecord {
    pub info_hash: String,
    pub name: String,
    pub files: Vec<IndexFile>,
    pub total_size: u64,
    pub piece_length: Option<u64>,
    pub private: bool,
    pub peers: Option<usize>,
    pub first_seen: i64,
    pub last_seen: i64,
    pub sources: Vec<String>,
    pub parsed: ParsedRelease,
}

#[derive(Debug, Clone, Default, Serialize, Deserialize)]
pub struct IndexStats {
    pub schema_version: u32,
    pub torrents: u64,
    pub files: u64,
    pub total_bytes: u64,
    pub seen_hashes: u64,
    pub tantivy_docs: u64,
    pub last_updated: Option<i64>,
}

#[derive(Debug, Clone, Default, Serialize, Deserialize)]
pub struct SearchQuery {
    /// Free text over release names and file names. Empty matches everything.
    pub text: String,
    pub kind: Option<String>,
    pub resolution: Option<String>,
    pub group: Option<String>,
    pub min_seeders: Option<u64>,
    pub limit: usize,
    pub offset: usize,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct SearchHit {
    pub info_hash: String,
    pub title: String,
    pub files: Vec<IndexFile>,
    pub total_size: u64,
    pub resolution: Option<String>,
    pub source: Option<String>,
    pub codec: Option<String>,
    pub hdr: Option<String>,
    pub audio: Option<String>,
    pub group: Option<String>,
    pub languages: Vec<String>,
    pub kind: String,
    pub year: Option<u16>,
    pub season: Option<u16>,
    pub episode: Option<u16>,
    pub seeders: Option<u64>,
    pub first_seen: i64,
    pub last_seen: i64,
    pub parsed: ParsedRelease,
    pub score: f32,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct SearchResults {
    pub hits: Vec<SearchHit>,
    pub total: usize,
    pub took_ms: f64,
}

#[derive(Clone, Copy)]
struct Fields {
    info_hash: Field,
    title: Field,
    file_names: Field,
    files: Field,
    resolution: Field,
    source: Field,
    codec: Field,
    hdr: Field,
    audio: Field,
    group: Field,
    languages: Field,
    kind: Field,
    year: Field,
    season: Field,
    episode: Field,
    total_size: Field,
    seeders: Field,
    first_seen: Field,
    last_seen: Field,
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
        info_hash: b.add_text_field("info_hash", STRING | STORED),
        title: b.add_text_field("title", text(true)),
        file_names: b.add_text_field("file_names", text(false)),
        files: b.add_text_field("files", STORED),
        resolution: b.add_text_field("resolution", STRING | STORED | FAST),
        source: b.add_text_field("source", STRING | STORED | FAST),
        codec: b.add_text_field("codec", STRING | STORED | FAST),
        hdr: b.add_text_field("hdr", STRING | STORED | FAST),
        audio: b.add_text_field("audio", STRING | STORED | FAST),
        group: b.add_text_field("group", STRING | STORED | FAST),
        languages: b.add_text_field("languages", STRING | STORED),
        kind: b.add_text_field("kind", STRING | STORED | FAST),
        year: b.add_u64_field("year", STORED | FAST),
        season: b.add_u64_field("season", STORED | FAST),
        episode: b.add_u64_field("episode", STORED | FAST),
        total_size: b.add_u64_field("total_size", STORED | FAST),
        seeders: b.add_u64_field("seeders", STORED | FAST),
        first_seen: b.add_u64_field("first_seen", STORED),
        last_seen: b.add_u64_field("last_seen", STORED),
    };
    (b.build(), fields)
}

fn register_tokenizer(index: &Index) {
    let analyzer = TextAnalyzer::builder(SimpleTokenizer::default())
        .filter(RemoveLongFilter::limit(40))
        .filter(LowerCaser)
        .filter(AsciiFoldingFilter)
        .filter(Stemmer::new(Language::English))
        .build();
    index.tokenizers().register(TOKENIZER, analyzer);
}

fn normalize_hash(raw: &str) -> Result<String> {
    let hash = raw.trim().to_ascii_lowercase();
    if hash.len() != 40 || !hash.chars().all(|c| c.is_ascii_hexdigit()) {
        return Err(IndexError::InvalidInfoHash(raw.to_string()));
    }
    Ok(hash)
}

const SQLITE_SCHEMA: &str = r#"
CREATE TABLE IF NOT EXISTS torrents (
    info_hash TEXT PRIMARY KEY,
    name TEXT NOT NULL,
    total_size INTEGER NOT NULL,
    piece_length INTEGER,
    private INTEGER NOT NULL DEFAULT 0,
    peers INTEGER,
    first_seen INTEGER NOT NULL,
    last_seen INTEGER NOT NULL
);
CREATE TABLE IF NOT EXISTS files (
    info_hash TEXT NOT NULL REFERENCES torrents(info_hash) ON DELETE CASCADE,
    path TEXT NOT NULL,
    size INTEGER NOT NULL,
    PRIMARY KEY (info_hash, path)
);
CREATE TABLE IF NOT EXISTS routes (
    info_hash TEXT NOT NULL,
    source TEXT NOT NULL,
    first_seen INTEGER NOT NULL,
    last_seen INTEGER NOT NULL,
    PRIMARY KEY (info_hash, source)
);
CREATE TABLE IF NOT EXISTS seen (
    info_hash TEXT PRIMARY KEY,
    first_seen INTEGER NOT NULL,
    last_seen INTEGER NOT NULL,
    attempts INTEGER NOT NULL DEFAULT 1,
    state TEXT NOT NULL DEFAULT 'seen',
    next_retry_at INTEGER
);
CREATE INDEX IF NOT EXISTS idx_torrents_last_seen ON torrents(last_seen);
"#;

fn open_store(path: &Path) -> Result<Connection> {
    let conn = Connection::open(path)?;
    conn.pragma_update(None, "foreign_keys", "ON")?;
    conn.pragma_update(None, "journal_mode", "WAL")?;
    let version: u32 = conn.query_row("PRAGMA user_version", [], |row| row.get(0))?;
    match version {
        0 => {
            conn.execute_batch(SQLITE_SCHEMA)?;
            conn.pragma_update(None, "user_version", SCHEMA_VERSION as i64)?;
        }
        v if v == SCHEMA_VERSION => {}
        found => return Err(IndexError::SchemaVersion { found, expected: SCHEMA_VERSION }),
    }
    Ok(conn)
}

/// The on-disk qntm index. Methods take `&self`; the Tantivy writer and
/// SQLite connection are serialized behind mutexes for the operational CLI,
/// and searches use the independent Tantivy reader.
pub struct QntmIndex {
    index: Index,
    reader: IndexReader,
    writer: Mutex<IndexWriter>,
    conn: Mutex<Connection>,
    fields: Fields,
    data_dir: PathBuf,
}

impl QntmIndex {
    /// Open or create the index under `dir` (`tantivy-v1/` + `store.sqlite`).
    pub fn open(dir: &Path) -> Result<Self> {
        std::fs::create_dir_all(dir)?;
        let conn = open_store(&dir.join(SQLITE_FILE))?;
        let (schema, fields) = build_schema();
        std::fs::create_dir_all(dir.join(TANTIVY_DIR))?;
        let directory = MmapDirectory::open(dir.join(TANTIVY_DIR))
            .map_err(|error| IndexError::Corrupt(format!("opening Tantivy directory: {error}")))?;
        let index = Index::open_or_create(directory, schema.clone())?;
        if index.schema() != schema {
            return Err(IndexError::Corrupt("Tantivy schema does not match qntm-index v1".into()));
        }
        register_tokenizer(&index);
        let reader = index.reader_builder().reload_policy(ReloadPolicy::OnCommitWithDelay).try_into()?;
        let writer = index.writer_with_num_threads(1, WRITER_HEAP_BYTES)?;
        Ok(Self {
            index,
            reader,
            writer: Mutex::new(writer),
            conn: Mutex::new(conn),
            fields,
            data_dir: dir.to_path_buf(),
        })
    }

    pub fn data_dir(&self) -> &Path {
        &self.data_dir
    }

    /// Insert or replace a torrent, its files, route provenance and Tantivy
    /// document. Commits both stores before returning.
    pub fn upsert_torrent(&self, input: &TorrentInput) -> Result<()> {
        let hash = normalize_hash(&input.info_hash)?;
        let parsed = parse_release(&input.name);
        let mut conn = self.conn.lock().unwrap_or_else(|poison| poison.into_inner());
        let tx = conn.transaction()?;
        tx.execute(
            "INSERT INTO torrents (info_hash, name, total_size, piece_length, private, peers, first_seen, last_seen)
             VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7, ?8)
             ON CONFLICT(info_hash) DO UPDATE SET
                name = excluded.name,
                total_size = excluded.total_size,
                piece_length = excluded.piece_length,
                private = excluded.private,
                peers = COALESCE(excluded.peers, torrents.peers),
                last_seen = excluded.last_seen",
            params![
                hash,
                input.name,
                input.total_size as i64,
                input.piece_length.map(|v| v as i64),
                if input.private { 1 } else { 0 },
                input.peers.map(|v| v as i64),
                input.seen_at,
                input.seen_at,
            ],
        )?;
        tx.execute("DELETE FROM files WHERE info_hash = ?1", params![hash])?;
        for file in &input.files {
            tx.execute(
                "INSERT OR REPLACE INTO files (info_hash, path, size) VALUES (?1, ?2, ?3)",
                params![hash, file.path, file.size as i64],
            )?;
        }
        if !input.source.is_empty() {
            tx.execute(
                "INSERT INTO routes (info_hash, source, first_seen, last_seen) VALUES (?1, ?2, ?3, ?4)
                 ON CONFLICT(info_hash, source) DO UPDATE SET last_seen = excluded.last_seen",
                params![hash, input.source, input.seen_at, input.seen_at],
            )?;
        }
        tx.execute(
            "INSERT INTO seen (info_hash, first_seen, last_seen, attempts, state) VALUES (?1, ?2, ?3, 1, 'indexed')
             ON CONFLICT(info_hash) DO UPDATE SET last_seen = excluded.last_seen, state = 'indexed'",
            params![hash, input.seen_at, input.seen_at],
        )?;
        tx.commit()?;
        drop(conn);

        let f = self.fields;
        let mut doc = TantivyDocument::default();
        doc.add_text(f.info_hash, &hash);
        doc.add_text(f.title, &input.name);
        doc.add_text(f.title, &parsed.title);
        for file in &input.files {
            doc.add_text(f.file_names, &file.path);
        }
        doc.add_text(f.files, serde_json::to_string(&input.files).map_err(|e| IndexError::Corrupt(e.to_string()))?);
        if let Some(value) = &parsed.resolution {
            doc.add_text(f.resolution, value);
        }
        if let Some(value) = &parsed.source {
            doc.add_text(f.source, value);
        }
        if let Some(value) = &parsed.codec {
            doc.add_text(f.codec, value);
        }
        if let Some(value) = &parsed.hdr {
            doc.add_text(f.hdr, value);
        }
        if let Some(value) = &parsed.audio {
            doc.add_text(f.audio, value);
        }
        if let Some(value) = &parsed.group {
            doc.add_text(f.group, value);
        }
        for language in &parsed.languages {
            doc.add_text(f.languages, language);
        }
        doc.add_text(f.kind, parsed.kind.as_str());
        if let Some(year) = parsed.year {
            doc.add_u64(f.year, u64::from(year));
        }
        if let Some(season) = parsed.season {
            doc.add_u64(f.season, u64::from(season));
        }
        if let Some(episode) = parsed.episode {
            doc.add_u64(f.episode, u64::from(episode));
        }
        doc.add_u64(f.total_size, input.total_size);
        if let Some(peers) = input.peers {
            doc.add_u64(f.seeders, peers as u64);
        }
        doc.add_u64(f.first_seen, input.seen_at.max(0) as u64);
        doc.add_u64(f.last_seen, input.seen_at.max(0) as u64);

        let mut writer = self.writer.lock().unwrap_or_else(|poison| poison.into_inner());
        writer.delete_term(Term::from_field_text(f.info_hash, &hash));
        writer.add_document(doc)?;
        writer.commit()?;
        drop(writer);
        self.reader.reload()?;
        Ok(())
    }

    /// Fetch one torrent and its files from the SQLite store.
    pub fn get_torrent(&self, info_hash: &str) -> Result<Option<TorrentRecord>> {
        let hash = normalize_hash(info_hash)?;
        let conn = self.conn.lock().unwrap_or_else(|poison| poison.into_inner());
        let row = conn
            .query_row(
                "SELECT info_hash, name, total_size, piece_length, private, peers, first_seen, last_seen
                 FROM torrents WHERE info_hash = ?1",
                params![hash],
                |row| {
                    Ok((
                        row.get::<_, String>(0)?,
                        row.get::<_, String>(1)?,
                        row.get::<_, i64>(2)?,
                        row.get::<_, Option<i64>>(3)?,
                        row.get::<_, i64>(4)?,
                        row.get::<_, Option<i64>>(5)?,
                        row.get::<_, i64>(6)?,
                        row.get::<_, i64>(7)?,
                    ))
                },
            )
            .optional()?;
        let Some((info_hash, name, total_size, piece_length, private, peers, first_seen, last_seen)) = row else {
            return Ok(None);
        };
        let mut stmt = conn.prepare("SELECT path, size FROM files WHERE info_hash = ?1 ORDER BY path")?;
        let files = stmt
            .query_map(params![hash], |row| {
                Ok(IndexFile { path: row.get::<_, String>(0)?, size: row.get::<_, i64>(1)? as u64 })
            })?
            .collect::<std::result::Result<Vec<_>, _>>()?;
        let mut stmt = conn.prepare("SELECT source FROM routes WHERE info_hash = ?1 ORDER BY source")?;
        let sources = stmt
            .query_map(params![hash], |row| row.get::<_, String>(0))?
            .collect::<std::result::Result<Vec<_>, _>>()?;
        let parsed = parse_release(&name);
        Ok(Some(TorrentRecord {
            info_hash,
            name,
            files,
            total_size: total_size as u64,
            piece_length: piece_length.map(|v| v as u64),
            private: private != 0,
            peers: peers.map(|v| v as usize),
            first_seen,
            last_seen,
            sources,
            parsed,
        }))
    }

    pub fn stats(&self) -> Result<IndexStats> {
        let conn = self.conn.lock().unwrap_or_else(|poison| poison.into_inner());
        let (torrents, total_bytes, last_updated): (i64, i64, Option<i64>) =
            conn.query_row("SELECT COUNT(*), COALESCE(SUM(total_size), 0), MAX(last_seen) FROM torrents", [], |row| {
                Ok((row.get(0)?, row.get(1)?, row.get(2)?))
            })?;
        let files: i64 = conn.query_row("SELECT COUNT(*) FROM files", [], |row| row.get(0))?;
        let seen_hashes: i64 = conn.query_row("SELECT COUNT(*) FROM seen", [], |row| row.get(0))?;
        Ok(IndexStats {
            schema_version: SCHEMA_VERSION,
            torrents: torrents as u64,
            files: files as u64,
            total_bytes: total_bytes as u64,
            seen_hashes: seen_hashes as u64,
            tantivy_docs: self.reader.searcher().num_docs(),
            last_updated,
        })
    }

    /// Foundation for the Phase 1 seen-set: record that an info hash was
    /// discovered, without resolving it yet.
    pub fn record_seen(&self, info_hash: &str, now: i64, source: &str) -> Result<()> {
        let hash = normalize_hash(info_hash)?;
        let conn = self.conn.lock().unwrap_or_else(|poison| poison.into_inner());
        conn.execute(
            "INSERT INTO seen (info_hash, first_seen, last_seen, attempts, state) VALUES (?1, ?2, ?2, 1, 'seen')
             ON CONFLICT(info_hash) DO UPDATE SET last_seen = excluded.last_seen, attempts = seen.attempts + 1",
            params![hash, now],
        )?;
        if !source.is_empty() {
            conn.execute(
                "INSERT OR IGNORE INTO routes (info_hash, source, first_seen, last_seen) VALUES (?1, ?2, ?3, ?3)",
                params![hash, source, now],
            )?;
        }
        Ok(())
    }

    pub fn seen_contains(&self, info_hash: &str) -> Result<bool> {
        let hash = normalize_hash(info_hash)?;
        let conn = self.conn.lock().unwrap_or_else(|poison| poison.into_inner());
        let exists: Option<i64> =
            conn.query_row("SELECT 1 FROM seen WHERE info_hash = ?1", params![hash], |row| row.get(0)).optional()?;
        Ok(exists.is_some())
    }

    /// Full-text and file-level search over the committed index.
    pub fn search(&self, query: &SearchQuery) -> Result<SearchResults> {
        let started = Instant::now();
        let searcher = self.reader.searcher();
        let limit = query.limit.clamp(1, MAX_LIMIT);
        let offset = query.offset.min(MAX_OFFSET);
        let f = self.fields;
        let mut parser = QueryParser::for_index(&self.index, vec![f.title, f.file_names]);
        parser.set_field_boost(f.title, 3.0);
        parser.set_field_boost(f.file_names, 1.5);
        let text = query.text.trim();
        let text_query: Box<dyn tantivy::query::Query> =
            if text.is_empty() { Box::new(AllQuery) } else { parser.parse_query_lenient(text).0 };
        let mut clauses: Vec<(Occur, Box<dyn tantivy::query::Query>)> = vec![(Occur::Must, text_query)];
        let add_filter =
            |clauses: &mut Vec<(Occur, Box<dyn tantivy::query::Query>)>, field: Field, value: &Option<String>| {
                if let Some(value) = value.as_deref().map(str::trim).filter(|value| !value.is_empty()) {
                    clauses.push((
                        Occur::Must,
                        Box::new(TermQuery::new(Term::from_field_text(field, value), IndexRecordOption::Basic)),
                    ));
                }
            };
        add_filter(&mut clauses, f.kind, &query.kind);
        add_filter(&mut clauses, f.resolution, &query.resolution);
        add_filter(&mut clauses, f.group, &query.group);
        let combined: Box<dyn tantivy::query::Query> = if clauses.len() == 1 {
            clauses.pop().expect("one clause").1
        } else {
            Box::new(BooleanQuery::new(clauses))
        };
        let min_seeders = query.min_seeders;
        let count_needed = min_seeders.is_none();
        let total = if count_needed { searcher.search(&*combined, &Count)? } else { 0 };
        let window = (offset + limit).saturating_mul(4).clamp(limit, 100_000);
        let top = searcher.search(&*combined, &TopDocs::with_limit(window).order_by_score())?;
        let mut hits = Vec::new();
        let mut skipped = 0usize;
        let mut matched = 0usize;
        for (score, address) in top {
            let doc: TantivyDocument = searcher.doc(address)?;
            let seeders = doc.get_first(f.seeders).and_then(|value| value.as_u64());
            if let Some(min) = min_seeders
                && seeders.unwrap_or(0) < min
            {
                continue;
            }
            matched += 1;
            if skipped < offset {
                skipped += 1;
                continue;
            }
            let info_hash = text_of(&doc, f.info_hash);
            let title = text_of(&doc, f.title);
            let files: Vec<IndexFile> = doc
                .get_first(f.files)
                .and_then(|value| value.as_str())
                .and_then(|json| serde_json::from_str(json).ok())
                .ok_or_else(|| IndexError::Corrupt(format!("missing files for {info_hash}")))?;
            let languages = doc.get_all(f.languages).filter_map(|value| value.as_str().map(str::to_owned)).collect();
            let parsed = parse_release(&title);
            hits.push(SearchHit {
                info_hash,
                title,
                files,
                total_size: doc.get_first(f.total_size).and_then(|value| value.as_u64()).unwrap_or(0),
                resolution: opt_text(&doc, f.resolution),
                source: opt_text(&doc, f.source),
                codec: opt_text(&doc, f.codec),
                hdr: opt_text(&doc, f.hdr),
                audio: opt_text(&doc, f.audio),
                group: opt_text(&doc, f.group),
                languages,
                kind: text_of(&doc, f.kind),
                year: doc.get_first(f.year).and_then(|value| value.as_u64()).map(|value| value as u16),
                season: doc.get_first(f.season).and_then(|value| value.as_u64()).map(|value| value as u16),
                episode: doc.get_first(f.episode).and_then(|value| value.as_u64()).map(|value| value as u16),
                seeders,
                first_seen: doc.get_first(f.first_seen).and_then(|value| value.as_u64()).unwrap_or(0) as i64,
                last_seen: doc.get_first(f.last_seen).and_then(|value| value.as_u64()).unwrap_or(0) as i64,
                parsed,
                score,
            });
            if hits.len() == limit {
                break;
            }
        }
        Ok(SearchResults {
            hits,
            total: if count_needed { total } else { matched },
            took_ms: started.elapsed().as_secs_f64() * 1000.0,
        })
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

    fn sintel() -> TorrentInput {
        TorrentInput {
            info_hash: "08ada5a7a6183aae1e09d831df6748d566095a10".into(),
            name: "Sintel".into(),
            files: vec![
                IndexFile { path: "Sintel.mkv".into(), size: 100_000_000 },
                IndexFile { path: "Sintel.srt".into(), size: 2_000 },
            ],
            total_size: 100_002_000,
            piece_length: Some(1 << 20),
            private: false,
            peers: Some(12),
            source: "dht".into(),
            seen_at: 1_800_000_000,
        }
    }

    fn matrix() -> TorrentInput {
        TorrentInput {
            info_hash: "a".repeat(40),
            name: "The.Matrix.1999.1080p.BluRay.x264-GROUP".into(),
            files: vec![IndexFile { path: "The.Matrix.1999.1080p.BluRay.x264-GROUP.mkv".into(), size: 2_000_000_000 }],
            total_size: 2_000_000_000,
            piece_length: Some(1 << 20),
            private: false,
            peers: Some(500),
            source: "torznab:demo".into(),
            seen_at: 1_800_000_100,
        }
    }

    #[test]
    fn upsert_get_search_and_stats_round_trip() {
        let dir = tempfile::tempdir().unwrap();
        let index = QntmIndex::open(dir.path()).unwrap();
        index.upsert_torrent(&sintel()).unwrap();
        index.upsert_torrent(&matrix()).unwrap();

        let record = index.get_torrent("08ADA5A7A6183AAE1E09D831DF6748D566095A10").unwrap().unwrap();
        assert_eq!(record.name, "Sintel");
        assert_eq!(record.files.len(), 2);
        assert_eq!(record.sources, vec!["dht"]);
        assert_eq!(record.parsed.kind, qntm_parse::ReleaseKind::Movie);

        let found = index.search(&SearchQuery { text: "sintel".into(), ..Default::default() }).unwrap();
        assert_eq!(found.total, 1);
        assert_eq!(found.hits[0].info_hash, sintel().info_hash);
        assert_eq!(found.hits[0].files.len(), 2);

        let file_hit = index.search(&SearchQuery { text: "sintel srt".into(), ..Default::default() }).unwrap();
        assert_eq!(file_hit.total, 1);

        let matrix_hit = index
            .search(&SearchQuery {
                text: "matrix".into(),
                kind: Some("movie".into()),
                resolution: Some("1080p".into()),
                min_seeders: Some(100),
                ..Default::default()
            })
            .unwrap();
        assert_eq!(matrix_hit.total, 1);
        assert_eq!(matrix_hit.hits[0].year, Some(1999));
        assert_eq!(matrix_hit.hits[0].codec.as_deref(), Some("x264"));
        assert_eq!(matrix_hit.hits[0].group.as_deref(), Some("GROUP"));
        assert_eq!(matrix_hit.hits[0].seeders, Some(500));

        let series = index
            .search(&SearchQuery { text: "matrix".into(), kind: Some("series".into()), ..Default::default() })
            .unwrap();
        assert_eq!(series.total, 0);

        let stats = index.stats().unwrap();
        assert_eq!(stats.torrents, 2);
        assert_eq!(stats.files, 3);
        assert_eq!(stats.total_bytes, 2_100_002_000);
        assert_eq!(stats.tantivy_docs, 2);
    }

    #[test]
    fn upsert_replaces_existing_hash_without_duplicates() {
        let dir = tempfile::tempdir().unwrap();
        let index = QntmIndex::open(dir.path()).unwrap();
        index.upsert_torrent(&sintel()).unwrap();
        let mut updated = sintel();
        updated.peers = Some(99);
        updated.files = vec![IndexFile { path: "Sintel.mkv".into(), size: 100_000_000 }];
        index.upsert_torrent(&updated).unwrap();
        let stats = index.stats().unwrap();
        assert_eq!(stats.torrents, 1);
        assert_eq!(stats.files, 1);
        assert_eq!(stats.tantivy_docs, 1);
        let found = index.search(&SearchQuery { text: "sintel".into(), ..Default::default() }).unwrap();
        assert_eq!(found.hits.len(), 1);
        assert_eq!(found.hits[0].seeders, Some(99));
    }

    #[test]
    fn persists_across_reopen_and_tracks_seen_hashes() {
        let dir = tempfile::tempdir().unwrap();
        {
            let index = QntmIndex::open(dir.path()).unwrap();
            index.upsert_torrent(&sintel()).unwrap();
            index.record_seen(&"b".repeat(40), 1_800_000_200, "dht-sample").unwrap();
            assert!(index.seen_contains(&sintel().info_hash).unwrap());
            assert!(index.seen_contains(&"b".repeat(40)).unwrap());
            assert!(!index.seen_contains(&"c".repeat(40)).unwrap());
        }
        let reopened = QntmIndex::open(dir.path()).unwrap();
        let found = reopened.search(&SearchQuery { text: "sintel".into(), ..Default::default() }).unwrap();
        assert_eq!(found.total, 1);
        let stats = reopened.stats().unwrap();
        assert_eq!(stats.seen_hashes, 2);
    }

    #[test]
    fn rejects_invalid_hash_and_future_schema_version() {
        let dir = tempfile::tempdir().unwrap();
        let index = QntmIndex::open(dir.path()).unwrap();
        let bad = TorrentInput { info_hash: "nope".into(), ..sintel() };
        assert!(matches!(index.upsert_torrent(&bad), Err(IndexError::InvalidInfoHash(_))));
        drop(index);
        let conn = Connection::open(dir.path().join(SQLITE_FILE)).unwrap();
        conn.pragma_update(None, "user_version", 999_i64).unwrap();
        drop(conn);
        assert!(matches!(QntmIndex::open(dir.path()), Err(IndexError::SchemaVersion { found: 999, .. })));
    }
}
