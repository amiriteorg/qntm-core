use qntm_dht::politeness::PolitenessBudget;
use qntm_dht::{Dht, DhtConfig, MetadataFetcher, Sampler};

#[test]
fn default_dht_config_is_the_gentle_budget() {
    let cfg = DhtConfig::default();
    assert_eq!(cfg.max_queries_per_sec, PolitenessBudget::gentle().max_packets_per_sec);
    assert_eq!(cfg.max_peer_connections, PolitenessBudget::gentle().max_concurrent_metadata);
    assert_eq!((cfg.max_queries_per_sec, cfg.max_peer_connections), (20, 8));
    for budget in [PolitenessBudget::gentle(), PolitenessBudget::normal(), PolitenessBudget::aggressive()] {
        let cfg = DhtConfig::with_politeness(budget);
        assert_eq!(cfg.max_queries_per_sec, budget.max_packets_per_sec);
        assert_eq!(cfg.max_peer_connections, budget.max_concurrent_metadata);
        assert!(cfg.validate_politeness().is_ok());
    }
}

#[test]
fn dht_implements_the_acquisition_seams() {
    fn check<T: Sampler + MetadataFetcher>() {}
    check::<Dht>();
}

#[tokio::test]
async fn start_rejects_configs_above_the_politeness_ceilings() {
    let mut too_fast = DhtConfig::with_politeness(PolitenessBudget::aggressive());
    too_fast.max_queries_per_sec = 201;
    let error = Dht::start(too_fast).await.err().expect("rate over ceiling must fail");
    assert_eq!(error.kind(), std::io::ErrorKind::InvalidInput);

    let mut too_many = DhtConfig::with_politeness(PolitenessBudget::aggressive());
    too_many.max_peer_connections = 65;
    let error = Dht::start(too_many).await.err().expect("concurrency over ceiling must fail");
    assert_eq!(error.kind(), std::io::ErrorKind::InvalidInput);
}
