//! qntm operator CLI: resolve a BEP 9 magnet into the index, search, stats,
//! harvest and serve the v0 API.

use std::path::PathBuf;
use std::sync::Arc;
use std::time::{Duration, SystemTime, UNIX_EPOCH};

use anyhow::{Context, Result, bail};
use clap::{Parser, Subcommand, ValueEnum};
use qntm_api::ApiState;
use qntm_crawl::{CrawlerConfig, apply_retention, torrent_input_from_meta};
use qntm_dht::politeness::{PolitenessBudget, PolitenessSetting};
use qntm_dht::{Dht, DhtConfig, MetadataFetcher, Sampler, format_info_hash, parse_info_hash};
use qntm_index::{QntmIndex, RetentionPolicy, SearchQuery};
use qntm_parse::parse_release;
use qntm_undernet::{Catalog, CrawlConfig, CrawlPreset, WebIndex, WebSearchQuery, http_fetcher, run_crawl};
use tracing_subscriber::EnvFilter;

#[derive(Debug, Clone, Copy, ValueEnum)]
enum PolitenessArg {
    Gentle,
    Normal,
    Aggressive,
}

impl PolitenessArg {
    fn budget(self) -> PolitenessBudget {
        match self {
            Self::Gentle => PolitenessBudget::gentle(),
            Self::Normal => PolitenessBudget::normal(),
            Self::Aggressive => PolitenessBudget::aggressive(),
        }
    }
}

#[derive(Parser)]
#[command(name = "qntm", version, about = "qntm-core operator CLI")]
struct Cli {
    /// Directory holding the index (tantivy-v1/ and store.sqlite).
    #[arg(long, global = true, default_value = "data", env = "QNTM_DATA_DIR")]
    data_dir: PathBuf,
    /// Politeness preset (ADR-0002). The public instance uses gentle.
    #[arg(long, global = true, value_enum, default_value_t = PolitenessArg::Gentle, env = "QNTM_POLITENESS")]
    politeness: PolitenessArg,
    #[command(subcommand)]
    command: Command,
}

#[derive(Subcommand)]
enum Command {
    /// Resolve one info hash via BEP 5 + BEP 9, parse it and index it.
    Resolve {
        /// 40-character hex info hash.
        info_hash: String,
        /// Overall metadata timeout in seconds.
        #[arg(long, default_value_t = 90)]
        timeout_secs: u64,
        /// Source label stored with the route.
        #[arg(long, default_value = "dht")]
        source: String,
        /// Print the full record as JSON.
        #[arg(long)]
        json: bool,
    },
    /// Search the local index.
    Search {
        query: String,
        #[arg(long, default_value_t = 20)]
        limit: usize,
        #[arg(long, default_value_t = 0)]
        offset: usize,
        #[arg(long)]
        kind: Option<String>,
        #[arg(long)]
        resolution: Option<String>,
        #[arg(long)]
        group: Option<String>,
        #[arg(long)]
        min_seeders: Option<u64>,
        #[arg(long)]
        json: bool,
    },
    /// Index and seen-set counters.
    Stats {
        #[arg(long)]
        json: bool,
    },
    /// Sample BEP 51 info hashes for a short window (Phase 1 foundation).
    Harvest {
        #[arg(long, default_value_t = 15)]
        seconds: u64,
        #[arg(long, default_value_t = 10)]
        limit: usize,
    },
    /// Run the Phase 1 crawler loop for a bounded duration (or until Ctrl-C/SIGTERM).
    Crawl {
        /// Run for this many seconds, then shut down gracefully (0 = until signalled).
        #[arg(long, default_value_t = 60)]
        seconds: u64,
        /// Override metadata fetch concurrency (still bounded by the ADR-0002 ceiling).
        #[arg(long)]
        max_in_flight: Option<usize>,
        /// Also serve the read-only HTTP API v0 (for `/stats`) on this address while crawling.
        #[arg(long)]
        listen: Option<String>,
        /// Print the JSON report instead of a short summary.
        #[arg(long)]
        json: bool,
    },
    /// Apply retention decay now (active -> cold -> forgotten).
    Retention {
        #[arg(long, default_value_t = 1)]
        min_seeders: u32,
        #[arg(long, default_value_t = 30)]
        cold_after_days: u32,
        #[arg(long, default_value_t = 90)]
        forget_after_days: u32,
        #[arg(long)]
        json: bool,
    },
    /// Serve the qntm-core HTTP API v0.
    Serve {
        #[arg(long, default_value = "127.0.0.1:7010")]
        listen: String,
    },
    /// The Undernet: focused deep-web crawler, scraper and search.
    Undernet {
        #[command(subcommand)]
        command: UndernetCommand,
    },
}

#[derive(Subcommand, Clone)]
enum UndernetCommand {
    /// Crawl a community-curated catalog (robots.txt, per-host delay, optional Tor SOCKS5h).
    Crawl {
        /// Path to a qntm-undernet-catalog/v1 JSON file.
        #[arg(long)]
        catalog: PathBuf,
        /// Stop after this many page fetches.
        #[arg(long, default_value_t = 50)]
        max_pages: usize,
        /// Optional time budget in seconds (0 = until frontier empty or max pages).
        #[arg(long, default_value_t = 0)]
        seconds: u64,
        /// Override source max crawl depth (capped at 8).
        #[arg(long)]
        max_depth: Option<u32>,
        /// SOCKS5h Tor proxy for tor:true sources and .onion hosts (defaults to QNTM_TOR_PROXY).
        #[arg(long)]
        tor_proxy: Option<String>,
        /// Allow loopback/private clearnet targets (local development only).
        #[arg(long)]
        allow_private: bool,
        #[arg(long)]
        json: bool,
    },
    /// Full-text search the Undernet web index.
    Search {
        query: String,
        #[arg(long, default_value_t = 20)]
        limit: usize,
        #[arg(long, default_value_t = 0)]
        offset: usize,
        #[arg(long)]
        kind: Option<String>,
        #[arg(long)]
        source: Option<String>,
        #[arg(long)]
        tag: Option<String>,
        #[arg(long)]
        lang: Option<String>,
        #[arg(long)]
        domain: Option<String>,
        #[arg(long)]
        json: bool,
    },
    /// Undernet index, queue and source counters.
    Stats {
        #[arg(long)]
        json: bool,
    },
    /// List curated sources from a catalog file or the indexed sources.
    Sources {
        #[arg(long)]
        catalog: Option<PathBuf>,
        #[arg(long)]
        json: bool,
    },
}

fn now_secs() -> i64 {
    SystemTime::now().duration_since(UNIX_EPOCH).map(|d| d.as_secs() as i64).unwrap_or_default()
}

#[tokio::main]
async fn main() -> Result<()> {
    tracing_subscriber::fmt()
        .with_env_filter(EnvFilter::try_from_default_env().unwrap_or_else(|_| EnvFilter::new("warn")))
        .init();
    let cli = Cli::parse();
    if let Some(0) = cli.command_timeout() {
        bail!("--timeout-secs must be greater than zero");
    }
    match &cli.command {
        Command::Resolve { info_hash, timeout_secs, source, json } => {
            resolve(&cli, info_hash, *timeout_secs, source, *json).await
        }
        Command::Search { query, limit, offset, kind, resolution, group, min_seeders, json } => {
            search(&cli, query, *limit, *offset, kind.clone(), resolution.clone(), group.clone(), *min_seeders, *json)
        }
        Command::Stats { json } => stats(&cli, *json),
        Command::Harvest { seconds, limit } => harvest(&cli, *seconds, *limit).await,
        Command::Crawl { seconds, max_in_flight, listen, json } => {
            crawl(&cli, *seconds, *max_in_flight, listen.as_deref(), *json).await
        }
        Command::Retention { min_seeders, cold_after_days, forget_after_days, json } => {
            retention(&cli, *min_seeders, *cold_after_days, *forget_after_days, *json)
        }
        Command::Serve { listen } => serve(&cli, listen).await,
        Command::Undernet { command } => undernet(&cli, command.clone()).await,
    }
}

impl Cli {
    fn command_timeout(&self) -> Option<u64> {
        match &self.command {
            Command::Resolve { timeout_secs, .. } => Some(*timeout_secs),
            _ => None,
        }
    }
}

fn dht_config(cli: &Cli, timeout_secs: u64) -> Result<DhtConfig> {
    let budget = cli.politeness.budget();
    budget.validate().context("invalid politeness budget")?;
    let mut cfg = DhtConfig::with_politeness(budget);
    cfg.metadata_timeout = Duration::from_secs(timeout_secs);
    cfg.validate_politeness().context("invalid DHT politeness configuration")?;
    Ok(cfg)
}

async fn resolve(cli: &Cli, info_hash: &str, timeout_secs: u64, source: &str, json_out: bool) -> Result<()> {
    let hash = parse_info_hash(info_hash).context("info hash")?;
    let cfg = dht_config(cli, timeout_secs)?;
    let dht = Dht::start(cfg).await.context("starting the DHT client")?;
    let meta = tokio::time::timeout(Duration::from_secs(timeout_secs), dht.fetch_metadata(hash))
        .await
        .context("metadata fetch timed out")?
        .context("BEP 9 metadata fetch failed")?;
    let index = QntmIndex::open(&cli.data_dir).context("opening the index")?;
    let input = torrent_input_from_meta(&format_info_hash(&hash), &meta, source, now_secs());
    index.upsert_torrent(&input).context("upserting into the index")?;
    let record = index.get_torrent(&input.info_hash)?.context("record missing after upsert")?;
    let parsed = parse_release(&record.name);
    let hits = index
        .search(&SearchQuery { text: parsed.title.clone(), limit: 5, ..Default::default() })
        .context("post-index search failed")?;
    if json_out {
        println!(
            "{}",
            serde_json::to_string_pretty(&serde_json::json!({ "record": record, "search_total": hits.total }))?
        );
    } else {
        println!("resolved {} — {}", record.name, parsed.title);
        println!("  info hash : {}", record.info_hash);
        println!("  kind      : {}", parsed.kind.as_str());
        println!("  peers     : {}", record.peers.unwrap_or(0));
        println!("  files     : {} ({} bytes)", record.files.len(), record.total_size);
        for file in &record.files {
            println!("    {} ({} bytes)", file.path, file.size);
        }
        println!("  searchable: {} hit(s) for \"{}\"", hits.total, parsed.title);
    }
    Ok(())
}

#[allow(clippy::too_many_arguments)]
fn search(
    cli: &Cli,
    query: &str,
    limit: usize,
    offset: usize,
    kind: Option<String>,
    resolution: Option<String>,
    group: Option<String>,
    min_seeders: Option<u64>,
    json_out: bool,
) -> Result<()> {
    let index = QntmIndex::open(&cli.data_dir).context("opening the index")?;
    let results =
        index.search(&SearchQuery { text: query.to_string(), kind, resolution, group, min_seeders, limit, offset })?;
    if json_out {
        println!("{}", serde_json::to_string_pretty(&results)?);
    } else {
        println!("{} hit(s) in {:.1} ms", results.total, results.took_ms);
        for hit in &results.hits {
            println!(
                "{}  {}  {}  {}  {}",
                hit.info_hash,
                hit.resolution.as_deref().unwrap_or("-"),
                hit.kind,
                hit.seeders.map(|s| format!("{s} peers")).unwrap_or_else(|| "-".into()),
                hit.title
            );
        }
    }
    Ok(())
}

fn stats(cli: &Cli, json_out: bool) -> Result<()> {
    let index = QntmIndex::open(&cli.data_dir).context("opening the index")?;
    let stats = index.stats()?;
    if json_out {
        println!("{}", serde_json::to_string_pretty(&stats)?);
    } else {
        let crawl = index.crawl_stats()?;
        println!(
            "torrents={} files={} total_bytes={} seen={} cold={} tantivy_docs={} schema=v{} crawl[queued={} fetching={} retry={} indexed={} failed={} attempts={}]",
            stats.torrents,
            stats.files,
            stats.total_bytes,
            stats.seen_hashes,
            stats.cold,
            stats.tantivy_docs,
            stats.schema_version,
            crawl.queued,
            crawl.fetching,
            crawl.retry,
            crawl.indexed,
            crawl.failed,
            crawl.attempts
        );
    }
    Ok(())
}

async fn harvest(cli: &Cli, seconds: u64, limit: usize) -> Result<()> {
    let cfg = DhtConfig::with_politeness(cli.politeness.budget());
    cfg.validate_politeness()?;
    let dht = Dht::start(cfg).await.context("starting the DHT client")?;
    let mut rx = dht.sample();
    let deadline = tokio::time::Instant::now() + Duration::from_secs(seconds);
    let mut seen = std::collections::HashSet::new();
    loop {
        tokio::select! {
            _ = tokio::time::sleep_until(deadline) => break,
            item = rx.recv() => match item {
                Some(hash) => {
                    seen.insert(hash);
                    if seen.len() >= limit {
                        break;
                    }
                }
                None => break,
            }
        }
    }
    println!("sampled {} distinct info hashes in {}s", seen.len(), seconds);
    for hash in seen.iter().take(limit) {
        println!("{}", format_info_hash(hash));
    }
    Ok(())
}

async fn crawl(
    cli: &Cli,
    seconds: u64,
    max_in_flight: Option<usize>,
    listen: Option<&str>,
    json_out: bool,
) -> Result<()> {
    let cfg = dht_config(cli, 60)?;
    let dht = Arc::new(Dht::start(cfg).await.context("starting the DHT client")?);
    let index = Arc::new(QntmIndex::open(&cli.data_dir).context("opening the index")?);
    if let Some(listen) = listen {
        let web = Arc::new(WebIndex::open(&cli.data_dir).context("opening the Undernet index")?);
        let state = ApiState::new(Arc::clone(&index))
            .with_politeness(cli.politeness.budget())
            .with_dht(Arc::clone(&dht))
            .with_web(web);
        let listener = tokio::net::TcpListener::bind(listen).await.with_context(|| format!("binding {listen}"))?;
        eprintln!("qntm-api v{} listening on {}", env!("CARGO_PKG_VERSION"), listener.local_addr()?);
        tokio::spawn(async move {
            if let Err(error) = qntm_api::serve(listener, state).await {
                eprintln!("qntm-api stopped: {error}");
            }
        });
    }
    let mut crawler = CrawlerConfig::for_budget(cli.politeness.budget());
    if let Some(limit) = max_in_flight {
        crawler.max_in_flight = limit;
    }
    let (shutdown_tx, shutdown_rx) = tokio::sync::watch::channel(false);
    let mut handle = tokio::spawn(qntm_crawl::run(dht.clone(), dht, Arc::clone(&index), crawler, shutdown_rx));
    let deadline = async move {
        if seconds == 0 {
            std::future::pending::<()>().await;
        } else {
            tokio::time::sleep(Duration::from_secs(seconds)).await;
        }
    };
    tokio::pin!(deadline);
    tokio::select! {
        _ = &mut deadline => {}
        _ = shutdown_signal() => {
            if !json_out {
                println!("stopping crawler");
            }
        }
        result = &mut handle => {
            let report = result.context("crawler task panicked")??;
            print_report(&report, json_out)?;
            return Ok(());
        }
    }
    let _ = shutdown_tx.send(true);
    let report = handle.await.context("crawler task panicked")??;
    print_report(&report, json_out)
}

/// Resolve on Ctrl-C or (on Unix) SIGTERM so container stops flush in-flight claims.
async fn shutdown_signal() {
    #[cfg(unix)]
    {
        use tokio::signal::unix::{SignalKind, signal};
        match signal(SignalKind::terminate()) {
            Ok(mut terminate) => {
                tokio::select! {
                    _ = tokio::signal::ctrl_c() => {}
                    _ = terminate.recv() => {}
                }
            }
            Err(_) => {
                let _ = tokio::signal::ctrl_c().await;
            }
        }
    }
    #[cfg(not(unix))]
    {
        let _ = tokio::signal::ctrl_c().await;
    }
}

fn print_report(report: &qntm_crawl::CrawlerReport, json_out: bool) -> Result<()> {
    if json_out {
        println!("{}", serde_json::to_string_pretty(report)?);
    } else {
        println!(
            "crawl: discovered={} resolved={} failed={} retries={} throttles={} recovered={} trimmed={}",
            report.discovered,
            report.resolved,
            report.failed,
            report.retries,
            report.throttles,
            report.recovered,
            report.trimmed
        );
        println!(
            "seen-set: seen={} queued={} fetching={} retry={} indexed={} failed={} attempts={}",
            report.crawl.seen,
            report.crawl.queued,
            report.crawl.fetching,
            report.crawl.retry,
            report.crawl.indexed,
            report.crawl.failed,
            report.crawl.attempts
        );
    }
    Ok(())
}

fn retention(cli: &Cli, min_seeders: u32, cold_after_days: u32, forget_after_days: u32, json_out: bool) -> Result<()> {
    let index = QntmIndex::open(&cli.data_dir).context("opening the index")?;
    let policy = RetentionPolicy { min_seeders, cold_after_days, forget_after_days };
    let report = apply_retention(&index, policy, now_secs())?;
    if json_out {
        println!("{}", serde_json::to_string_pretty(&serde_json::json!({ "policy": policy, "report": report }))?);
    } else {
        println!("retention: marked_cold={} forgotten={}", report.marked_cold, report.forgotten);
    }
    Ok(())
}

async fn serve(cli: &Cli, listen: &str) -> Result<()> {
    let budget = cli.politeness.budget();
    let setting = match budget.setting {
        PolitenessSetting::Gentle => "gentle",
        PolitenessSetting::Normal => "normal",
        PolitenessSetting::Aggressive => "aggressive",
    };
    let index = Arc::new(QntmIndex::open(&cli.data_dir).context("opening the index")?);
    let web = Arc::new(WebIndex::open(&cli.data_dir).context("opening the Undernet index")?);
    let state = ApiState::new(index).with_politeness(budget).with_web(web);
    let listener = tokio::net::TcpListener::bind(listen).await.with_context(|| format!("binding {listen}"))?;
    println!("qntm-api v{} listening on {} (politeness: {setting})", env!("CARGO_PKG_VERSION"), listener.local_addr()?);
    qntm_api::serve(listener, state).await.context("serving qntm-api")
}

async fn undernet(cli: &Cli, command: UndernetCommand) -> Result<()> {
    match command {
        UndernetCommand::Crawl { catalog, max_pages, seconds, max_depth, tor_proxy, allow_private, json } => {
            let catalog = Catalog::load(&catalog).context("loading Undernet catalog")?;
            let preset = match cli.politeness {
                PolitenessArg::Gentle => CrawlPreset::Gentle,
                PolitenessArg::Normal => CrawlPreset::Normal,
                PolitenessArg::Aggressive => CrawlPreset::Aggressive,
            };
            let mut config = CrawlConfig::for_preset(preset);
            config.max_pages = max_pages.max(1);
            if let Some(depth) = max_depth {
                config.max_depth = depth.min(8);
            }
            if let Some(proxy) = tor_proxy {
                config.tor_proxy = Some(proxy);
            }
            config.allow_private = allow_private;
            if seconds > 0 {
                config.time_budget = Some(Duration::from_secs(seconds));
            }
            let fetcher = http_fetcher(&config).context("building the Undernet fetcher")?;
            let index = Arc::new(WebIndex::open(&cli.data_dir).context("opening the Undernet index")?);
            let report =
                run_crawl(index, Arc::new(fetcher), &catalog, config).await.context("Undernet crawl failed")?;
            if json {
                println!("{}", serde_json::to_string_pretty(&report)?);
            } else {
                println!(
                    "undernet crawl: sources={} discovered={} fetched={} indexed={} skipped={} failed={} robots_blocked={} tor_requests={} pages_total={} queued={} queue_failed={} queue_skipped={} ({} ms)",
                    report.sources,
                    report.discovered,
                    report.fetched,
                    report.indexed,
                    report.skipped,
                    report.failed,
                    report.robots_blocked,
                    report.tor_requests,
                    report.pages_total,
                    report.queued,
                    report.queue_failed,
                    report.queue_skipped,
                    report.duration_ms
                );
            }
        }
        UndernetCommand::Search { query, limit, offset, kind, source, tag, lang, domain, json } => {
            let index = WebIndex::open(&cli.data_dir).context("opening the Undernet index")?;
            let results = index
                .search(&WebSearchQuery { text: query, kind, source, tag, lang, domain, limit, offset })
                .context("Undernet search failed")?;
            if json {
                println!("{}", serde_json::to_string_pretty(&results)?);
            } else {
                println!("{} hit(s) in {:.1} ms", results.total, results.took_ms);
                for hit in &results.hits {
                    println!("{}  [{}:{}]  {}", hit.url, hit.kind, hit.source_id, hit.title);
                    if !hit.snippet.is_empty() {
                        println!("    {}", hit.snippet.replace('\n', " "));
                    }
                }
            }
        }
        UndernetCommand::Stats { json } => {
            let index = WebIndex::open(&cli.data_dir).context("opening the Undernet index")?;
            let stats = index.stats().context("Undernet stats failed")?;
            if json {
                println!("{}", serde_json::to_string_pretty(&stats)?);
            } else {
                println!(
                    "undernet: pages={} sources={} queued={} fetching={} failed={} skipped={} tantivy_docs={} schema=v{}",
                    stats.pages,
                    stats.sources,
                    stats.queued,
                    stats.fetching,
                    stats.failed,
                    stats.skipped,
                    stats.tantivy_docs,
                    stats.schema_version
                );
            }
        }
        UndernetCommand::Sources { catalog, json } => {
            if let Some(path) = catalog {
                let catalog = Catalog::load(&path).context("loading Undernet catalog")?;
                if json {
                    println!("{}", serde_json::to_string_pretty(&catalog.sources)?);
                } else {
                    for source in &catalog.sources {
                        println!(
                            "{}  [{}]  {}  {}{}",
                            source.id,
                            source.kind,
                            source.home,
                            source.tags.join(","),
                            if source.tor { "  tor" } else { "" }
                        );
                    }
                }
            } else {
                let index = WebIndex::open(&cli.data_dir).context("opening the Undernet index")?;
                let sources = index.list_sources().context("listing Undernet sources failed")?;
                if json {
                    println!("{}", serde_json::to_string_pretty(&sources)?);
                } else {
                    for source in &sources {
                        println!(
                            "{}  [{}]  {}  {}{}",
                            source.id,
                            source.kind,
                            source.home,
                            source.tags.join(","),
                            if source.tor { "  tor" } else { "" }
                        );
                    }
                }
            }
        }
    }
    Ok(())
}
