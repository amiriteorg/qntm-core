//! The Undernet: a focused, polite, Tor-aware crawler framework, scraper and search layer for
//! the legitimate deep web (forums, zines, archives, fan wikis and mailing-list archives).
//!
//! The crate separates the pluggable [`fetch::Fetcher`] seam from focused crawling, HTML/feed
//! extraction, the resumable frontier and Tantivy/SQLite search so every layer is testable
//! offline and safe to run against untrusted pages.

pub mod catalog;
pub mod crawl;
pub mod extract;
pub mod fetch;
pub mod index;
pub mod robots;

pub use catalog::{CATALOG_SCHEMA, Catalog, CatalogError, Scope, Source, canonical_url};
pub use crawl::{CrawlConfig, CrawlError, CrawlPreset, CrawlReport, http_fetcher, run_crawl};
pub use extract::{ParsedPage, extract_feed_links, extract_html, plain_text_page};
pub use fetch::{FetchError, Fetched, Fetcher, HttpFetcher, HttpFetcherConfig};
pub use index::{WebIndex, WebIndexStats, WebPage, WebSearchHit, WebSearchQuery, WebSearchResults};
