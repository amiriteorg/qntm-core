//! Phase 1 crawler loop: sample info hashes, keep a restart-safe seen-set and
//! priority queue in SQLite, fetch metadata over the `MetadataFetcher` seam,
//! parse/index resolved releases, watch error rates via the ADR-0002 policy,
//! and apply retention decay.

pub mod bloom;

use std::sync::Arc;
use std::time::{Duration, Instant, SystemTime, UNIX_EPOCH};

use qntm_dht::politeness::{PolitenessBudget, Throttle, TrafficWindow, WatchdogPolicy};
use qntm_dht::{DhtError, MetadataFetcher, Sampler, TorrentMeta, format_info_hash, parse_info_hash};
use qntm_index::{CrawlStats, IndexFile, QntmIndex, RetentionPolicy, RetentionReport, SeenCandidate, TorrentInput};
use serde::{Deserialize, Serialize};
use tokio::sync::{mpsc, watch};
use tokio::task::JoinSet;
use tracing::{debug, info, warn};

use crate::bloom::CountingBloomFilter;

const MAX_IN_FLIGHT_CEILING: usize = 64;

#[derive(Debug, thiserror::Error)]
pub enum CrawlerError {
    #[error("index error: {0}")]
    Index(#[from] qntm_index::IndexError),
    #[error("invalid configuration: {0}")]
    Config(String),
    #[error("invalid info hash in queue: {0}")]
    InfoHash(String),
}

#[derive(Debug, Clone)]
pub struct CrawlerConfig {
    /// Route label stored on resolved entrances and seen-set rows.
    pub source: String,
    /// Metadata fetch concurrency before watchdog reductions (<= 64).
    pub max_in_flight: usize,
    /// Attempts before a hash is marked failed.
    pub max_attempts: u32,
    /// Exponential retry backoff floor and ceiling.
    pub retry_base_secs: u64,
    pub retry_max_secs: u64,
    /// Upper bound for one metadata fetch task.
    pub fetch_timeout: Duration,
    /// Loop poll interval when work is in flight / idle.
    pub poll_interval: Duration,
    pub idle_wait: Duration,
    /// ADR-0002 watchdog thresholds and evaluation window.
    pub watchdog: WatchdogPolicy,
    pub watchdog_window: Duration,
    /// Queue aging bonus per day so old sampled hashes are not starved.
    pub aging_per_day: f64,
    /// Upper bound for unclaimed sampled hashes; excess lowest-priority rows
    /// are trimmed per second so discovery keeps fresh hashes without unbounded growth.
    pub max_queue: usize,
    /// Expected items for sizing the in-memory bloom pre-check.
    pub bloom_expected: usize,
    /// Optional retention policy applied on the maintenance cadence.
    pub retention: Option<RetentionPolicy>,
    /// Optional sampled seeder re-check interval and batch size.
    pub recheck_after_secs: Option<u64>,
    pub recheck_batch: usize,
    pub maintenance_interval: Duration,
}

impl Default for CrawlerConfig {
    fn default() -> Self {
        Self {
            source: "dht".into(),
            max_in_flight: PolitenessBudget::gentle().max_concurrent_metadata,
            max_attempts: 3,
            retry_base_secs: 60,
            retry_max_secs: 3600,
            fetch_timeout: Duration::from_secs(75),
            poll_interval: Duration::from_millis(100),
            idle_wait: Duration::from_millis(250),
            watchdog: WatchdogPolicy::default(),
            watchdog_window: Duration::from_secs(600),
            aging_per_day: 0.05,
            max_queue: 1_000_000,
            bloom_expected: 1_000_000,
            retention: Some(RetentionPolicy::default()),
            recheck_after_secs: Some(7 * 86_400),
            recheck_batch: 16,
            maintenance_interval: Duration::from_secs(3600),
        }
    }
}

impl CrawlerConfig {
    /// Configure concurrency from an ADR-0002 budget preset.
    pub fn for_budget(budget: PolitenessBudget) -> Self {
        Self { max_in_flight: budget.max_concurrent_metadata, ..Self::default() }
    }

    fn validate(&self) -> Result<(), CrawlerError> {
        if self.max_in_flight == 0 || self.max_in_flight > MAX_IN_FLIGHT_CEILING {
            return Err(CrawlerError::Config(format!("max_in_flight must be 1..={MAX_IN_FLIGHT_CEILING}")));
        }
        if self.max_attempts == 0 {
            return Err(CrawlerError::Config("max_attempts must be >= 1".into()));
        }
        if self.max_queue == 0 {
            return Err(CrawlerError::Config("max_queue must be >= 1".into()));
        }
        if self.retry_base_secs == 0 || self.retry_base_secs > self.retry_max_secs {
            return Err(CrawlerError::Config("retry backoff bounds are invalid".into()));
        }
        if self.poll_interval.is_zero() || self.watchdog_window.is_zero() || self.maintenance_interval.is_zero() {
            return Err(CrawlerError::Config("durations must be greater than zero".into()));
        }
        Ok(())
    }
}

/// Effective metadata concurrency after applying the watchdog throttle.
///
/// * `Normal` keeps the configured limit.
/// * `Gentle` drops above-gentle configurations to 8, and already-gentle ones
///   to half (at least 1).
/// * `Pause` stops claiming new metadata fetches (0).
pub fn effective_in_flight(configured: usize, throttle: Throttle) -> usize {
    let configured = configured.max(1);
    match throttle {
        Throttle::Normal => configured,
        Throttle::Gentle => {
            let gentle = PolitenessBudget::gentle().max_concurrent_metadata;
            if configured > gentle { gentle } else { (configured / 2).max(1) }
        }
        Throttle::Pause => 0,
    }
}

#[derive(Debug, Clone, Default, Serialize, Deserialize)]
pub struct CrawlerReport {
    /// New hashes added to the seen-set during this run.
    pub discovered: u64,
    /// Metadata fetches that resolved and were indexed during this run.
    pub resolved: u64,
    /// Failed metadata fetches during this run.
    pub failed: u64,
    /// Failures scheduled for retry (as opposed to exhausted/failed).
    pub retries: u64,
    /// Number of watchdog throttle transitions observed.
    pub throttles: u64,
    /// In-flight rows recovered on startup and shutdown.
    pub recovered: u64,
    /// Unclaimed sampled hashes dropped to keep the queue bounded.
    pub trimmed: u64,
    /// Final SQLite seen-set counters.
    pub crawl: CrawlStats,
}

struct FetchOutcome {
    info_hash: String,
    attempts: u32,
    result: Result<TorrentMeta, DhtError>,
}

/// Convert a resolved DHT metadata record into an indexable torrent input.
pub fn torrent_input_from_meta(info_hash: &str, meta: &TorrentMeta, source: &str, seen_at: i64) -> TorrentInput {
    TorrentInput {
        info_hash: info_hash.to_string(),
        name: meta.name.clone(),
        files: meta.files.iter().map(|file| IndexFile { path: file.path.clone(), size: file.size }).collect(),
        total_size: meta.total_size,
        piece_length: Some(meta.piece_length),
        private: meta.private,
        peers: Some(meta.peers),
        source: source.to_string(),
        seen_at,
    }
}

/// Only unexpected transport/local failures count toward the watchdog error
/// rate. Empty lookups (`NoPeers`), dead peers (`PeersFailed`), bad or oversized
/// metadata are normal outcomes of sampling random DHT hashes and must not
/// pause crawling for half of every window.
pub fn is_watchdog_failure(error: &DhtError) -> bool {
    matches!(error, DhtError::NotReady | DhtError::Timeout(_) | DhtError::Io(_))
}

fn priority_for_hash(hash: &[u8; 20]) -> f32 {
    let mut x = u64::from_le_bytes(hash[..8].try_into().expect("8 bytes"));
    x ^= x >> 33;
    x = x.wrapping_mul(0xff51_afd7_ed55_8ccd);
    x ^= x >> 33;
    (x as f64 / u64::MAX as f64) as f32
}

fn now_secs() -> i64 {
    SystemTime::now().duration_since(UNIX_EPOCH).map(|d| d.as_secs() as i64).unwrap_or_default()
}

fn backoff_secs(base: u64, max: u64, attempts: u32) -> i64 {
    let exponent = attempts.saturating_sub(1).min(20);
    base.saturating_mul(1u64 << exponent).min(max) as i64
}

/// Run the crawler until the shutdown watch becomes `true` (or its sender is
/// dropped). All state lives in the index's SQLite seen-set; on shutdown any
/// in-flight claims are reset to retry so the next run continues safely.
pub async fn run<S, F>(
    sampler: Arc<S>,
    fetcher: Arc<F>,
    index: Arc<QntmIndex>,
    config: CrawlerConfig,
    mut shutdown: watch::Receiver<bool>,
) -> Result<CrawlerReport, CrawlerError>
where
    S: Sampler + 'static,
    F: MetadataFetcher + 'static,
{
    config.validate()?;
    let mut report = CrawlerReport { recovered: index.recover_fetching(now_secs())?, ..CrawlerReport::default() };
    let mut rx = sampler.sample();
    let mut bloom = CountingBloomFilter::new(config.bloom_expected, 0.01);
    let mut pending: Vec<[u8; 20]> = Vec::new();
    let mut tasks: JoinSet<FetchOutcome> = JoinSet::new();
    let mut window = TrafficWindow::default();
    let mut window_started = Instant::now();
    let mut throttle = Throttle::Normal;
    let mut last_maintenance = Instant::now();
    let mut last_trim = Instant::now();
    let mut sampler_open = true;

    loop {
        if *shutdown.borrow() {
            break;
        }
        let now = now_secs();

        // Watchdog evaluation over the rolling window.
        let elapsed = window_started.elapsed();
        if elapsed >= config.watchdog_window {
            let assessed = config.watchdog.assess(&TrafficWindow { window_secs: elapsed.as_secs_f64(), ..window });
            if assessed != throttle {
                info!(?throttle, next = ?assessed, "crawler watchdog changed throttle");
                report.throttles += 1;
                throttle = assessed;
            }
            window = TrafficWindow::default();
            window_started = Instant::now();
        }

        // Feed sampled hashes through the bloom pre-check into SQLite.
        if sampler_open && !matches!(throttle, Throttle::Pause) {
            for _ in 0..64 {
                match rx.try_recv() {
                    Ok(hash) => {
                        if bloom.insert(&hash) {
                            pending.push(hash);
                        }
                    }
                    Err(mpsc::error::TryRecvError::Empty) => break,
                    Err(mpsc::error::TryRecvError::Disconnected) => {
                        sampler_open = false;
                        break;
                    }
                }
            }
            if !pending.is_empty() {
                let batch = std::mem::take(&mut pending);
                let candidates: Vec<SeenCandidate> = batch
                    .iter()
                    .map(|hash| SeenCandidate { info_hash: *hash, priority: priority_for_hash(hash) })
                    .collect();
                let added = index.enqueue_hashes(&candidates, now)?;
                report.discovered += added as u64;
                debug!(added, total = candidates.len(), "crawler enqueued sampled hashes");
            }
        }

        // Bound the sampled queue so sampling does not grow SQLite without limit.
        if last_trim.elapsed() >= Duration::from_secs(1) {
            let queued = index.queued_count()?;
            if queued > config.max_queue as u64 {
                let trimmed = index.trim_queued_above(config.max_queue)?;
                report.trimmed += trimmed;
                debug!(trimmed, queued, max_queue = config.max_queue, "crawler trimmed sampled queue");
            }
            last_trim = Instant::now();
        }

        // Periodic retention and sampled seeder re-checks.
        if last_maintenance.elapsed() >= config.maintenance_interval {
            if let Some(policy) = config.retention {
                let outcome = index.apply_retention(policy, now)?;
                debug!(?outcome, "crawler retention applied");
            }
            if let Some(age_secs) = config.recheck_after_secs {
                let cutoff = now - age_secs.min(i64::MAX as u64) as i64;
                let requeued = index.requeue_stale(cutoff, config.recheck_batch, now)?;
                debug!(requeued, "crawler requeued stale releases for seeder re-check");
            }
            last_maintenance = Instant::now();
        }

        // Claim due hashes up to the current watchdog-limited concurrency.
        let limit = effective_in_flight(config.max_in_flight, throttle);
        while tasks.len() < limit {
            let want = (limit - tasks.len()).min(32);
            let claimed = index.claim_candidates(want, now_secs(), config.max_attempts, config.aging_per_day)?;
            if claimed.is_empty() {
                break;
            }
            for item in claimed {
                let hash =
                    parse_info_hash(&item.info_hash).map_err(|_| CrawlerError::InfoHash(item.info_hash.clone()))?;
                let fetcher = Arc::clone(&fetcher);
                let timeout = config.fetch_timeout;
                tasks.spawn(async move {
                    let result = match tokio::time::timeout(timeout, fetcher.fetch_metadata(hash)).await {
                        Ok(result) => result,
                        Err(_) => Err(DhtError::Timeout(timeout)),
                    };
                    FetchOutcome { info_hash: item.info_hash, attempts: item.attempts, result }
                });
            }
        }

        let joined = if tasks.is_empty() {
            tokio::select! {
                changed = shutdown.changed() => {
                    if changed.is_err() || *shutdown.borrow() { break; }
                    continue;
                }
                _ = tokio::time::sleep(config.idle_wait) => continue,
            }
        } else {
            tokio::select! {
                changed = shutdown.changed() => {
                    if changed.is_err() || *shutdown.borrow() { break; }
                    continue;
                }
                // Keep sampling, trimming, watchdog evaluation and queue claims alive
                // while long metadata fetches are in flight.
                _ = tokio::time::sleep(config.poll_interval) => continue,
                joined = tasks.join_next() => joined,
            }
        };
        let Some(Ok(outcome)) = joined else {
            continue;
        };
        let now = now_secs();
        window.attempts += 1;
        let FetchOutcome { info_hash, attempts, result } = outcome;
        match result {
            Ok(meta) => {
                let input = torrent_input_from_meta(&info_hash, &meta, &config.source, now);
                match index.upsert_torrent(&input) {
                    Ok(()) => {
                        report.resolved += 1;
                    }
                    Err(error) => {
                        warn!(hash = %info_hash, %error, "crawler index upsert failed");
                        report.failed += 1;
                        window.failures += 1;
                        record_failure(&index, &info_hash, attempts, &error.to_string(), now, &config, &mut report)?;
                    }
                }
            }
            Err(error) => {
                report.failed += 1;
                if is_watchdog_failure(&error) {
                    window.failures += 1;
                }
                debug!(hash = %info_hash, %error, "crawler metadata fetch failed");
                record_failure(&index, &info_hash, attempts, &error.to_string(), now, &config, &mut report)?;
            }
        }
    }

    // Graceful shutdown: stop in-flight tasks and return their claims to retry.
    tasks.abort_all();
    while tasks.join_next().await.is_some() {}
    let recovered = index.recover_fetching(now_secs())?;
    report.recovered += recovered;
    report.crawl = index.crawl_stats()?;
    Ok(report)
}

fn record_failure(
    index: &QntmIndex,
    info_hash: &str,
    attempts: u32,
    error: &str,
    now: i64,
    config: &CrawlerConfig,
    report: &mut CrawlerReport,
) -> Result<(), CrawlerError> {
    if attempts >= config.max_attempts {
        index.mark_failed(info_hash, error, now)?;
        return Ok(());
    }
    let delay = backoff_secs(config.retry_base_secs, config.retry_max_secs, attempts);
    index.mark_retry(info_hash, now + delay, error, now)?;
    report.retries += 1;
    Ok(())
}

/// Apply retention decay with the default policy (used by CLI `retention`).
pub fn apply_retention(index: &QntmIndex, policy: RetentionPolicy, now: i64) -> Result<RetentionReport, CrawlerError> {
    Ok(index.apply_retention(policy, now)?)
}

/// Format a sampled hash as lowercase hex for logs/CLI.
pub fn hash_hex(hash: &[u8; 20]) -> String {
    format_info_hash(hash)
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::future::Future;
    use std::pin::Pin;
    use std::sync::Mutex;

    use qntm_dht::{DhtStatus, FileMeta};

    struct TestSampler {
        rx: Mutex<Option<mpsc::Receiver<[u8; 20]>>>,
    }

    impl Sampler for TestSampler {
        fn sample(&self) -> mpsc::Receiver<[u8; 20]> {
            self.rx.lock().unwrap().take().expect("sampler called once")
        }

        fn status(&self) -> DhtStatus {
            DhtStatus { nodes: 1, ready: true, queries_sent: 0, responses: 0 }
        }
    }

    struct TestFetcher {
        mode: TestMode,
    }

    #[derive(Clone, Copy)]
    enum TestMode {
        /// Resolve hashes whose first byte is even; fail odd hashes.
        EvenOnly,
        AlwaysFail,
        /// Fail with an unexpected local error (for watchdog tests).
        AlwaysError,
        /// Delay until released (for restart/shutdown tests).
        Slow,
    }

    impl MetadataFetcher for TestFetcher {
        fn fetch_metadata<'a>(
            &'a self,
            info_hash: [u8; 20],
        ) -> Pin<Box<dyn Future<Output = Result<TorrentMeta, DhtError>> + Send + 'a>> {
            Box::pin(async move {
                match self.mode {
                    TestMode::EvenOnly => {
                        if info_hash[0].is_multiple_of(2) {
                            Ok(TorrentMeta {
                                name: format!("Fixture.{}.2024.1080p.WEB-DL.x264-GRP", info_hash[0]),
                                files: vec![FileMeta { path: "film.mkv".into(), size: 1_000_000_000 }],
                                total_size: 1_000_000_000,
                                piece_length: 1 << 20,
                                private: false,
                                peers: 7,
                            })
                        } else {
                            Err(DhtError::NoPeers)
                        }
                    }
                    TestMode::AlwaysFail => Err(DhtError::NoPeers),
                    TestMode::AlwaysError => Err(DhtError::NotReady),
                    TestMode::Slow => {
                        tokio::time::sleep(Duration::from_secs(30)).await;
                        Err(DhtError::Timeout(Duration::from_secs(30)))
                    }
                }
            })
        }
    }

    fn test_config() -> CrawlerConfig {
        CrawlerConfig {
            max_in_flight: 2,
            max_attempts: 2,
            retry_base_secs: 60,
            retry_max_secs: 600,
            poll_interval: Duration::from_millis(5),
            idle_wait: Duration::from_millis(5),
            bloom_expected: 100,
            retention: None,
            recheck_after_secs: None,
            maintenance_interval: Duration::from_secs(3600),
            watchdog_window: Duration::from_secs(60),
            ..CrawlerConfig::default()
        }
    }

    fn hash(byte: u8) -> [u8; 20] {
        [byte; 20]
    }

    async fn wait_until<F: Fn() -> bool>(condition: F) {
        let deadline = Instant::now() + Duration::from_secs(5);
        while !condition() && Instant::now() < deadline {
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
        assert!(condition(), "condition was not met before timeout");
    }

    #[test]
    fn expected_dht_misses_do_not_count_as_watchdog_failures() {
        use qntm_dht::DhtError;
        assert!(!is_watchdog_failure(&DhtError::NoPeers));
        assert!(!is_watchdog_failure(&DhtError::PeersFailed { tried: 2, last: "timed out".into() }));
        assert!(!is_watchdog_failure(&DhtError::BadMetadata("bad".into())));
        assert!(!is_watchdog_failure(&DhtError::TooLarge(20 << 20)));
        assert!(is_watchdog_failure(&DhtError::NotReady));
        assert!(is_watchdog_failure(&DhtError::Timeout(Duration::from_secs(75))));
        assert!(is_watchdog_failure(&DhtError::Io(std::io::Error::other("down"))));
    }

    #[test]
    fn default_queue_cap_is_one_million() {
        assert_eq!(CrawlerConfig::default().max_queue, 1_000_000);
        assert_eq!(CrawlerConfig::for_budget(PolitenessBudget::gentle()).max_queue, 1_000_000);
    }

    #[test]
    fn throttle_reduces_concurrency_and_pauses() {
        assert_eq!(effective_in_flight(64, Throttle::Normal), 64);
        assert_eq!(effective_in_flight(64, Throttle::Gentle), 8);
        assert_eq!(effective_in_flight(8, Throttle::Gentle), 4);
        assert_eq!(effective_in_flight(1, Throttle::Gentle), 1);
        assert_eq!(effective_in_flight(64, Throttle::Pause), 0);
    }

    #[tokio::test]
    async fn crawler_resolves_indexes_and_retries_failures() {
        let dir = tempfile::tempdir().unwrap();
        let index = Arc::new(QntmIndex::open(dir.path()).unwrap());
        let (tx, rx) = mpsc::channel(16);
        let sampler = Arc::new(TestSampler { rx: Mutex::new(Some(rx)) });
        let fetcher = Arc::new(TestFetcher { mode: TestMode::EvenOnly });
        let (shutdown_tx, shutdown_rx) = watch::channel(false);
        let handle = tokio::spawn(run(sampler, fetcher, Arc::clone(&index), test_config(), shutdown_rx));
        for byte in [2u8, 4, 3, 5] {
            tx.send(hash(byte)).await.unwrap();
        }
        wait_until(|| {
            let crawl = index.crawl_stats().unwrap();
            crawl.indexed == 2 && crawl.retry == 2
        })
        .await;
        shutdown_tx.send(true).unwrap();
        let report = handle.await.unwrap().unwrap();
        assert_eq!(report.discovered, 4);
        assert_eq!(report.resolved, 2);
        assert_eq!(report.failed, 2);
        assert_eq!(report.retries, 2);
        assert_eq!(report.crawl.indexed, 2);
        assert_eq!(report.crawl.retry, 2);

        let found =
            index.search(&qntm_index::SearchQuery { text: "fixture".into(), limit: 10, ..Default::default() }).unwrap();
        assert_eq!(found.total, 2);
        assert_eq!(found.hits.len(), 2);
    }

    #[tokio::test]
    async fn crawler_marks_exhausted_failures_and_recovers_inflight_on_shutdown() {
        let dir = tempfile::tempdir().unwrap();
        let index = Arc::new(QntmIndex::open(dir.path()).unwrap());
        let (tx, rx) = mpsc::channel(8);
        let sampler = Arc::new(TestSampler { rx: Mutex::new(Some(rx)) });
        let fetcher = Arc::new(TestFetcher { mode: TestMode::AlwaysFail });
        let (shutdown_tx, shutdown_rx) = watch::channel(false);
        let mut config = test_config();
        config.max_attempts = 1;
        let handle = tokio::spawn(run(sampler, fetcher, Arc::clone(&index), config, shutdown_rx));
        tx.send(hash(7)).await.unwrap();
        wait_until(|| index.crawl_stats().unwrap().failed == 1).await;
        shutdown_tx.send(true).unwrap();
        let report = handle.await.unwrap().unwrap();
        assert_eq!((report.failed, report.retries, report.crawl.failed), (1, 0, 1));
        assert!(index.get_torrent(&format!("{:02x}", 7).repeat(20)).unwrap().is_none());

        // An in-flight fetch at shutdown becomes a retry on restart.
        let dir2 = tempfile::tempdir().unwrap();
        let index2 = Arc::new(QntmIndex::open(dir2.path()).unwrap());
        let (tx2, rx2) = mpsc::channel(8);
        let sampler2 = Arc::new(TestSampler { rx: Mutex::new(Some(rx2)) });
        let fetcher2 = Arc::new(TestFetcher { mode: TestMode::Slow });
        let (shutdown2_tx, shutdown2_rx) = watch::channel(false);
        let mut slow = test_config();
        slow.max_in_flight = 1;
        let handle2 = tokio::spawn(run(sampler2, fetcher2, Arc::clone(&index2), slow, shutdown2_rx));
        tx2.send(hash(8)).await.unwrap();
        wait_until(|| index2.crawl_stats().unwrap().fetching == 1).await;
        shutdown2_tx.send(true).unwrap();
        let report2 = handle2.await.unwrap().unwrap();
        assert_eq!(report2.crawl.fetching, 0);
        assert_eq!(report2.crawl.retry, 1);
        assert!(report2.recovered >= 1);
    }

    #[tokio::test]
    async fn crawler_trims_queue_to_bound_and_reports_it() {
        let dir = tempfile::tempdir().unwrap();
        let index = Arc::new(QntmIndex::open(dir.path()).unwrap());
        let (tx, rx) = mpsc::channel(16);
        let sampler = Arc::new(TestSampler { rx: Mutex::new(Some(rx)) });
        let fetcher = Arc::new(TestFetcher { mode: TestMode::Slow });
        let (shutdown_tx, shutdown_rx) = watch::channel(false);
        let mut config = test_config();
        config.max_in_flight = 1;
        config.max_queue = 2;
        let handle = tokio::spawn(run(sampler, fetcher, Arc::clone(&index), config, shutdown_rx));
        for byte in 1..=6u8 {
            tx.send(hash(byte)).await.unwrap();
        }
        wait_until(|| index.crawl_stats().unwrap().fetching == 1).await;
        tokio::time::sleep(Duration::from_millis(1_300)).await;
        shutdown_tx.send(true).unwrap();
        let report = handle.await.unwrap().unwrap();
        assert_eq!(report.trimmed, 3, "5 queued minus cap 2 trimmed");
        assert_eq!(report.crawl.queued, 2);
        assert!(report.crawl.seen <= 4);
    }

    #[tokio::test]
    async fn crawler_watchdog_pauses_and_recovers_on_short_windows() {
        let dir = tempfile::tempdir().unwrap();
        let index = Arc::new(QntmIndex::open(dir.path()).unwrap());
        let (tx, rx) = mpsc::channel(8);
        let sampler = Arc::new(TestSampler { rx: Mutex::new(Some(rx)) });
        let fetcher = Arc::new(TestFetcher { mode: TestMode::AlwaysError });
        let (shutdown_tx, shutdown_rx) = watch::channel(false);
        let mut config = test_config();
        config.max_attempts = 1;
        config.max_in_flight = 2;
        config.watchdog_window = Duration::from_millis(20);
        config.watchdog = qntm_dht::politeness::WatchdogPolicy {
            min_attempts: 1,
            max_error_rate: 0.30,
            pause_error_rate: 0.50,
            max_bytes_per_sec: f64::INFINITY,
        };
        let handle = tokio::spawn(run(sampler, fetcher, Arc::clone(&index), config, shutdown_rx));
        tx.send(hash(1)).await.unwrap();
        tx.send(hash(2)).await.unwrap();
        wait_until(|| index.crawl_stats().unwrap().failed == 2).await;
        tokio::time::sleep(Duration::from_millis(80)).await;
        shutdown_tx.send(true).unwrap();
        let report = handle.await.unwrap().unwrap();
        assert!(report.throttles >= 1, "watchdog must observe the failure window");
        assert_eq!(report.crawl.failed, 2);
    }
}
