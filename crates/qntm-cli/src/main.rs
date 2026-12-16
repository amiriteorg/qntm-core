//! qntm operator CLI: resolve a BEP 9 magnet into the index, search, stats,
//! harvest and serve the v0 API.

use std::path::PathBuf;
use std::sync::Arc;
use std::time::{Duration, SystemTime, UNIX_EPOCH};

use anyhow::{Context, Result, bail};
use clap::{Parser, Subcommand, ValueEnum};
use qntm_api::ApiState;
use qntm_dht::politeness::{PolitenessBudget, PolitenessSetting};
use qntm_dht::{Dht, DhtConfig, MetadataFetcher, Sampler, format_info_hash, parse_info_hash};
use qntm_index::{IndexFile, QntmIndex, SearchQuery, TorrentInput};
use qntm_parse::parse_release;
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
    /// Serve the qntm-core HTTP API v0.
    Serve {
        #[arg(long, default_value = "127.0.0.1:7010")]
        listen: String,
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
        Command::Serve { listen } => serve(&cli, listen).await,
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
    let input = TorrentInput {
        info_hash: format_info_hash(&hash),
        name: meta.name.clone(),
        files: meta.files.iter().map(|file| IndexFile { path: file.path.clone(), size: file.size }).collect(),
        total_size: meta.total_size,
        piece_length: Some(meta.piece_length),
        private: meta.private,
        peers: Some(meta.peers),
        source: source.to_string(),
        seen_at: now_secs(),
    };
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
        println!(
            "torrents={} files={} total_bytes={} seen={} tantivy_docs={} schema=v{}",
            stats.torrents, stats.files, stats.total_bytes, stats.seen_hashes, stats.tantivy_docs, stats.schema_version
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

async fn serve(cli: &Cli, listen: &str) -> Result<()> {
    let budget = cli.politeness.budget();
    let setting = match budget.setting {
        PolitenessSetting::Gentle => "gentle",
        PolitenessSetting::Normal => "normal",
        PolitenessSetting::Aggressive => "aggressive",
    };
    let index = Arc::new(QntmIndex::open(&cli.data_dir).context("opening the index")?);
    let state = ApiState::new(index).with_politeness(budget);
    let listener = tokio::net::TcpListener::bind(listen).await.with_context(|| format!("binding {listen}"))?;
    println!("qntm-api v{} listening on {} (politeness: {setting})", env!("CARGO_PKG_VERSION"), listener.local_addr()?);
    qntm_api::serve(listener, state).await.context("serving qntm-api")
}
