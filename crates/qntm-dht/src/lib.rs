//! qntm-dht: qntm-core's acquisition seams over omnid's DHT crates.
//!
//! Per ADR-0001 qntm-core *uses* `omnid-dht` and `omnid-core` from the pinned
//! omnid git revision instead of vendoring or forking their source. This crate
//! adds:
//! - the [`Sampler`] and [`MetadataFetcher`] traits so acquisition sources are
//!   pluggable;
//! - [`politeness::PolitenessBudget`] and the compiled-in ceilings from
//!   ADR-0002, mapped onto omnid's `DhtConfig` and enforced before startup.
//!
//! The underlying client is read-only (BEP 43): it answers no queries, never
//! announces, never sends `interested`/`request` and only fetches info dicts
//! over `ut_metadata` (BEP 9).

pub mod politeness;

use std::future::Future;
use std::io;
use std::net::SocketAddr;
use std::pin::Pin;
use std::time::Duration;

use tokio::sync::mpsc;

pub use omnid_core::FileMeta;
pub use omnid_dht::{DhtError, DhtStatus, TorrentMeta, parse_info_dict};

use crate::politeness::{MAX_CONCURRENT_METADATA, MAX_PACKETS_PER_SEC, PolitenessBudget, PolitenessSetting};

#[derive(Debug, Clone)]
pub struct DhtConfig {
    /// The UDP socket. Must be IPv4.
    pub bind: SocketAddr,
    /// `host:port` of the nodes that introduce us to the DHT.
    pub bootstrap: Vec<String>,
    /// Outgoing KRPC queries per second, across lookups and harvesting.
    pub max_queries_per_sec: u32,
    /// Bounds a whole metadata call: lookup and peer exchanges.
    pub metadata_timeout: Duration,
    /// Info dicts larger than this are refused before they are downloaded.
    pub max_metadata_bytes: usize,
    /// Peers asked for the metadata at once.
    pub max_peer_connections: usize,
    /// Which ADR-0002 preset this configuration came from.
    pub setting: PolitenessSetting,
}

impl Default for DhtConfig {
    fn default() -> Self {
        Self::with_politeness(PolitenessBudget::gentle())
    }
}

impl DhtConfig {
    /// Map an ADR-0002 budget preset onto omnid's configuration fields.
    pub fn with_politeness(budget: PolitenessBudget) -> Self {
        Self {
            bind: SocketAddr::from(([0, 0, 0, 0], 0)),
            bootstrap: [
                "router.bittorrent.com:6881",
                "dht.transmissionbt.com:6881",
                "router.utorrent.com:6881",
                "dht.libtorrent.org:25401",
            ]
            .map(String::from)
            .to_vec(),
            max_queries_per_sec: budget.max_packets_per_sec,
            metadata_timeout: Duration::from_secs(60),
            max_metadata_bytes: 10 << 20,
            max_peer_connections: budget.max_concurrent_metadata,
            setting: budget.setting,
        }
    }

    pub fn with_metadata_timeout(mut self, timeout: Duration) -> Self {
        self.metadata_timeout = timeout;
        self
    }

    pub fn with_bind(mut self, bind: SocketAddr) -> Self {
        self.bind = bind;
        self
    }

    pub fn with_bootstrap(mut self, bootstrap: Vec<String>) -> Self {
        self.bootstrap = bootstrap;
        self
    }

    pub fn budget(&self) -> PolitenessBudget {
        PolitenessBudget {
            setting: self.setting,
            max_packets_per_sec: self.max_queries_per_sec,
            max_concurrent_metadata: self.max_peer_connections,
        }
    }

    /// Reject zero values and anything above the ADR-0002 compiled-in ceilings.
    pub fn validate_politeness(&self) -> Result<(), politeness::PolitenessError> {
        self.budget().validate()
    }

    fn into_upstream(self) -> omnid_dht::DhtConfig {
        omnid_dht::DhtConfig {
            bind: self.bind,
            bootstrap: self.bootstrap,
            max_queries_per_sec: self.max_queries_per_sec,
            metadata_timeout: self.metadata_timeout,
            max_metadata_bytes: self.max_metadata_bytes,
            max_peer_connections: self.max_peer_connections,
        }
    }
}

/// A handle on the upstream read-only DHT client. Clones share one socket and
/// routing table; background tasks stop when the last clone is dropped.
#[derive(Clone)]
pub struct Dht {
    inner: omnid_dht::Dht,
}

impl Dht {
    /// Binds the UDP socket and bootstraps in the background after enforcing
    /// the ADR-0002 budget ceilings. Call inside a Tokio runtime.
    pub async fn start(cfg: DhtConfig) -> io::Result<Self> {
        if cfg.max_queries_per_sec == 0 || cfg.max_queries_per_sec > MAX_PACKETS_PER_SEC {
            return Err(io::Error::new(
                io::ErrorKind::InvalidInput,
                format!("DHT packet rate must be 1..={MAX_PACKETS_PER_SEC} per second"),
            ));
        }
        if cfg.max_peer_connections == 0 || cfg.max_peer_connections > MAX_CONCURRENT_METADATA {
            return Err(io::Error::new(
                io::ErrorKind::InvalidInput,
                format!("DHT metadata concurrency must be 1..={MAX_CONCURRENT_METADATA}"),
            ));
        }
        let inner = omnid_dht::Dht::start(cfg.into_upstream()).await?;
        Ok(Self { inner })
    }

    /// Iterative get_peers lookup; deduplicated peer addresses.
    pub async fn get_peers(&self, info_hash: [u8; 20]) -> Result<Vec<SocketAddr>, DhtError> {
        self.inner.get_peers(info_hash).await
    }

    /// get_peers and BEP 9 ut_metadata: resolves a verified info dictionary.
    pub async fn metadata(&self, info_hash: [u8; 20]) -> Result<TorrentMeta, DhtError> {
        self.inner.metadata(info_hash).await
    }

    /// BEP 51: sampled info hashes until the receiver is dropped.
    pub fn harvest(&self) -> mpsc::Receiver<[u8; 20]> {
        self.inner.harvest()
    }

    pub fn status(&self) -> DhtStatus {
        self.inner.status()
    }

    /// Underlying omnid client, for callers that need its full API.
    pub fn upstream(&self) -> &omnid_dht::Dht {
        &self.inner
    }
}

/// Pluggable info-hash sampling seam (today: BEP 51 over the Mainline DHT).
pub trait Sampler: Send + Sync {
    /// Yields distinct sampled info hashes until the returned receiver is dropped.
    fn sample(&self) -> mpsc::Receiver<[u8; 20]>;
    fn status(&self) -> DhtStatus;
}

/// Pluggable BEP 9 metadata seam. Implementations must verify the info dict
/// SHA-1 against the requested info hash and never fetch pieces.
pub trait MetadataFetcher: Send + Sync {
    fn fetch_metadata<'a>(
        &'a self,
        info_hash: [u8; 20],
    ) -> Pin<Box<dyn Future<Output = Result<TorrentMeta, DhtError>> + Send + 'a>>;
}

impl Sampler for Dht {
    fn sample(&self) -> mpsc::Receiver<[u8; 20]> {
        Dht::harvest(self)
    }

    fn status(&self) -> DhtStatus {
        Dht::status(self)
    }
}

impl MetadataFetcher for Dht {
    fn fetch_metadata<'a>(
        &'a self,
        info_hash: [u8; 20],
    ) -> Pin<Box<dyn Future<Output = Result<TorrentMeta, DhtError>> + Send + 'a>> {
        Box::pin(async move { self.metadata(info_hash).await })
    }
}

/// Parses a 40-character hex info hash.
pub fn parse_info_hash(hex: &str) -> Result<[u8; 20], ParseInfoHashError> {
    let hex = hex.trim();
    if hex.len() != 40 || !hex.is_ascii() {
        return Err(ParseInfoHashError);
    }
    let mut out = [0u8; 20];
    for (i, byte) in out.iter_mut().enumerate() {
        *byte = u8::from_str_radix(&hex[2 * i..2 * i + 2], 16).map_err(|_| ParseInfoHashError)?;
    }
    Ok(out)
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, thiserror::Error)]
#[error("an info hash must be exactly 40 hexadecimal characters")]
pub struct ParseInfoHashError;

/// Lowercase hex form of an info hash.
pub fn format_info_hash(info_hash: &[u8; 20]) -> String {
    info_hash.iter().map(|b| format!("{b:02x}")).collect()
}
