//! End-to-end spike tests: MetadataFetcher -> parser -> index -> search.
//!
//! The offline test proves every seam with a deterministic fixture. The
//! ignored live test resolves Sintel (Blender Foundation, CC-BY) from the real
//! Mainline DHT over BEP 9 and stores it in the index.

use std::future::Future;
use std::pin::Pin;
use std::time::Duration;

use qntm_dht::{
    Dht, DhtConfig, DhtError, FileMeta as DhtFile, MetadataFetcher, TorrentMeta, format_info_hash, parse_info_hash,
};
use qntm_index::{IndexFile, QntmIndex, SearchQuery, TorrentInput};
use qntm_parse::{ReleaseKind, parse_release};

const SINTEL: &str = "08ada5a7a6183aae1e09d831df6748d566095a10";

struct FakeFetcher {
    meta: TorrentMeta,
}

impl MetadataFetcher for FakeFetcher {
    fn fetch_metadata<'a>(
        &'a self,
        info_hash: [u8; 20],
    ) -> Pin<Box<dyn Future<Output = Result<TorrentMeta, DhtError>> + Send + 'a>> {
        let expected = parse_info_hash(SINTEL).expect("fixture hash");
        let meta = self.meta.clone();
        Box::pin(async move { if info_hash == expected { Ok(meta) } else { Err(DhtError::NoPeers) } })
    }
}

fn sintel_meta() -> TorrentMeta {
    TorrentMeta {
        name: "Sintel".into(),
        files: vec![
            DhtFile { path: "Sintel.mkv".into(), size: 100_000_000 },
            DhtFile { path: "Sintel.srt".into(), size: 2_000 },
        ],
        total_size: 100_002_000,
        piece_length: 1 << 20,
        private: false,
        peers: 12,
    }
}

fn input_from_meta(info_hash: &str, meta: &TorrentMeta, seen_at: i64) -> TorrentInput {
    TorrentInput {
        info_hash: info_hash.to_string(),
        name: meta.name.clone(),
        files: meta.files.iter().map(|file| IndexFile { path: file.path.clone(), size: file.size }).collect(),
        total_size: meta.total_size,
        piece_length: Some(meta.piece_length),
        private: meta.private,
        peers: Some(meta.peers),
        source: "dht".into(),
        seen_at,
    }
}

#[tokio::test]
async fn fake_metadata_spike_resolves_parses_indexes_and_searches() {
    let dir = tempfile::tempdir().unwrap();
    let index = QntmIndex::open(dir.path()).unwrap();
    let hash = parse_info_hash(SINTEL).unwrap();
    let fetcher = FakeFetcher { meta: sintel_meta() };
    let meta = fetcher.fetch_metadata(hash).await.unwrap();
    assert!(fetcher.fetch_metadata([0u8; 20]).await.is_err());
    let input = input_from_meta(&format_info_hash(&hash), &meta, 1_800_000_000);
    index.upsert_torrent(&input).unwrap();

    let record = index.get_torrent(SINTEL).unwrap().unwrap();
    assert_eq!(record.name, "Sintel");
    assert_eq!(record.files.len(), 2);
    assert_eq!(record.parsed.title, "Sintel");
    assert_eq!(record.parsed.kind, ReleaseKind::Movie);

    let parsed = parse_release(&record.name);
    assert_eq!(parsed.title, "Sintel");
    let results = index.search(&SearchQuery { text: "sintel".into(), limit: 10, ..Default::default() }).unwrap();
    assert_eq!(results.total, 1);
    assert_eq!(results.hits[0].info_hash, SINTEL);
    assert_eq!(results.hits[0].seeders, Some(12));
    assert_eq!(index.stats().unwrap().torrents, 1);
}

#[tokio::test]
#[ignore = "needs the internet and UDP for the real Mainline DHT"]
async fn resolves_sintel_from_the_real_dht_into_the_index() {
    let started = std::time::Instant::now();
    let mut cfg = DhtConfig::with_politeness(qntm_dht::politeness::PolitenessBudget::gentle());
    cfg.metadata_timeout = Duration::from_secs(60);
    let dht = Dht::start(cfg).await.unwrap();
    // `ready` can be true with a tiny routing table; wait until the bootstrap
    // refresh has gathered a few nodes so the lookup has real seeds.
    let warmup = std::time::Instant::now();
    while dht.status().nodes < 8 && warmup.elapsed() < Duration::from_secs(20) {
        tokio::time::sleep(Duration::from_millis(250)).await;
    }
    let hash = parse_info_hash(SINTEL).unwrap();
    let mut last_error = None;
    let mut meta = None;
    for _ in 0..2 {
        match dht.fetch_metadata(hash).await {
            Ok(found) => {
                meta = Some(found);
                break;
            }
            Err(error) => {
                last_error = Some(error);
                tokio::time::sleep(Duration::from_secs(2)).await;
            }
        }
    }
    let meta = meta.unwrap_or_else(|| panic!("Sintel metadata over BEP 9: {:?}", last_error));
    println!(
        "resolved Sintel in {:.1?}: {} files, {} bytes, {} peers",
        started.elapsed(),
        meta.files.len(),
        meta.total_size,
        meta.peers
    );
    assert_eq!(meta.name, "Sintel");
    assert!(meta.files.len() > 1);

    let dir = tempfile::tempdir().unwrap();
    let index = QntmIndex::open(dir.path()).unwrap();
    let input = input_from_meta(SINTEL, &meta, 1_800_000_000);
    index.upsert_torrent(&input).unwrap();
    let results = index.search(&SearchQuery { text: "sintel".into(), limit: 10, ..Default::default() }).unwrap();
    assert_eq!(results.total, 1);
    assert_eq!(results.hits[0].info_hash, SINTEL);
    assert_eq!(results.hits[0].files.len(), meta.files.len());
}
