# Operations: private soak and rollout

The rollout gates are defined in [ADR-0003](decisions/0003-rollout.md). The public instance
(`qntm.sh`) stays on quantum-stremio's live fan-out until the private soak and retention gates
pass.

## Private crawler on ultra / optimus

Image: [deploy/Dockerfile](../deploy/Dockerfile) (multi-stage Rust build, non-root runtime, bundled
SQLite). Compose: [deploy/private-compose.yml](../deploy/private-compose.yml). It runs
`qntm --politeness gentle crawl --seconds 0 --listen 0.0.0.0:7010`, stores the index and seen-set
under `/opt/qntm-core/data`, binds the read-only API to `127.0.0.1:7010` only, and restarts
unless stopped. `SIGTERM`/`Ctrl-C` trigger graceful shutdown (in-flight claims return to retry).
The API and crawler share one process, so `/stats` is live while the crawler writes. Sampling is
bounded: unclaimed `seen` rows above `max_queue` (default 1,000,000) are trimmed lowest-priority /
oldest first, and watchdog policy is assessed over a 10-minute rolling window (`Normal`, `Gentle`,
`Pause`). Compose sets `RUST_LOG=info` so watchdog throttle transitions and retention events are
recorded in `docker logs qntm-core` for the soak report.

Bootstrap on a host:

```bash
git clone https://github.com/amiriteorg/qntm-core.git /opt/qntm-core
mkdir -p /opt/qntm-core/data
chown 10001:10001 /opt/qntm-core/data
cd /opt/qntm-core
docker compose -f deploy/private-compose.yml up -d --build
```

Check status over SSH (never expose the API publicly during the private phase):

```bash
ssh root@ultra 'curl -fsS http://127.0.0.1:7010/stats'
ssh root@ultra 'docker stats --no-stream qntm-core'
ssh root@ultra 'docker logs --tail 100 qntm-core'
```

## Retention cycle on a copy

Do not point a manual retention run at the live data directory while the crawler is running. Stop
the container, copy `/opt/qntm-core/data` to a scratch directory, run retention against the copy
with the desired thresholds, verify no dangling rows, then restart the crawler with the unchanged
live data:

```bash
docker compose -f deploy/private-compose.yml stop
cp -a /opt/qntm-core/data /opt/qntm-core/retention-copy
docker run --rm -v /opt/qntm-core/retention-copy:/data qntm-core:latest \
  --data-dir /data retention --min-seeders 1 --cold-after-days 30 --forget-after-days 90 --json
docker run --rm -v /opt/qntm-core/retention-copy:/data qntm-core:latest --data-dir /data stats
docker compose -f deploy/private-compose.yml start
```

Defaults (`min_seeders = 1`, `cold_after_days = 30`, `forget_after_days = 90`) are the tested
production defaults; an accelerated copy run may use smaller windows to exercise cold/forget on
young soak data and must be recorded as such in the soak report.

## The Undernet (curated deep-web search)

Undernet data lives beside the torrent index under the same data directory:
`undernet.sqlite` (schema v1: sources, pages metadata, resumable frontier) and
`undernet-tantivy-v1/` (BM25 index with bounded extracted page text). It is off until an
operator reviews/imports a catalog and runs a crawl. The example catalog is
[`deploy/undernet/catalog.example.json`](../deploy/undernet/catalog.example.json); catalogs are
JSON files reviewed like code (check each source's robots.txt and terms).

```bash
# List sources from a catalog without touching the network:
qntm --data-dir /data undernet sources --catalog /path/catalog.json
# Bounded polite crawl; .onion or tor:true sources need a SOCKS5h proxy:
qntm --data-dir /data --politeness gentle undernet crawl   --catalog /path/catalog.json --max-pages 50 --seconds 600   --tor-proxy socks5h://127.0.0.1:9050
qntm --data-dir /data undernet search "fan zines" --kind archive --tag zines --limit 20
qntm --data-dir /data undernet stats
```

Crawling obeys host-scoped include/exclude regexes and depth caps from the catalog, robots.txt
(including `Crawl-delay`, failing closed if robots is unreachable), per-host pacing derived from
`--politeness` (gentle 2 workers / 1 s per host, normal 4 / 500 ms, aggressive 8 / 200 ms),
bounded response bytes/timeouts/retries, and page/time budgets. One crawler process should own
an index at a time; in-flight claims are returned to the queue at start-up. `.onion` hosts and
`tor: true` sources fail closed with `TorRequired` if no SOCKS5h proxy is configured. The API
serves `GET /undernet/search?q=...&kind=&source=&tag=&lang=&domain=&limit=&offset=`,
`GET /undernet/stats`, `GET /undernet/sources` and unified `GET /quantum/search?q=...` whenever
the Undernet index is open (`serve` and `crawl --listen` attach it at start-up).

Privacy/guardrails: no accounts, cookies or credentials are sent; only bounded extracted text,
titles, tags, links and snippets are indexed (no raw pages/media); results link to the origin.
Clearnet fetching rejects private/loopback/link-local/CGNAT/mapped addresses before connecting
and on redirects, but DNS rebinding remains a residual risk — run public Undernet deployments on
an isolated host/network. Live external and Tor crawls are not yet verified (see `docs/GAPS.md`).

## Backup

Back up `/opt/qntm-core/data` (contains `store.sqlite`, `tantivy-v1/`, and if Undernet is used
`undernet.sqlite` + `undernet-tantivy-v1/`) before schema changes, retention tests or cutover.
The stores hold metadata plus bounded extracted web text; no keys or user config live there.

## Public cutover (only after both gates pass)

1. Record soak and retention results in `docs/` (command, host, duration, counters, memory).
2. Open the public relay for `45.136.213.61` at gentle budget with `/stats` health and takedown
   contact, or expose the existing crawler host behind Traefik with rate limits.
3. Only then set `QNTM_CORE_URL` on quantum-stremio (see its self-hosting docs) and redeploy
   `qntm.sh`; keep the feature flag for rollback per ADR-0003.
