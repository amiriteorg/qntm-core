# GAPS — honest status of qntm-core

Updated 2026-12-21 (Phase 1 24 h memory re-soak evaluated; flat-memory gate not verified because only two samples were captured, public cutover blocked; Undernet MVP implemented and tested offline). Anything not listed as done here is not claimed in the README.

## Done and verified (Phase 0 + Phase 1 offline)

- ADR-0001 (convergence, repo layout, omnid reuse via pinned git crates), ADR-0002 (politeness
  budget + watchdog policy), ADR-0003 (private soak/retention rollout gates) and ADR-0004
  (Undernet scope, catalog, Tor, extraction, index and guardrails) in `docs/decisions/`.
- Phase 0 audit of the quantum-stremio data flow in `docs/audit.md`.
- API v0 schema in `docs/openapi.json` (including `x-mcp-tools` reference and `/stats` crawl/index
  counters) and MCP v0 tool contract in `docs/mcp-tools.json` (`search`, `best_release`,
  `resolve_streams`, `play`); axum router in `crates/qntm-api`.
- `qntm-dht`: wrapper around omnid's `omnid-dht`/`omnid-core` crates (pinned git revision
  `189bc9bb2c1389b01ac41d135d83eebeefecbf4a`, MIT, notice in `NOTICE`; no vendored/forked
  source), with `Sampler`/`MetadataFetcher` traits, gentle default budget (20 packets/s, 8
  concurrent fetches), hard ceilings enforced before startup, and pure watchdog policy.
- `qntm-index` schema v2: Tantivy release/file-name search + SQLite relations, routes, restart-safe
  seen-set with priority/aging queue (`enqueue_hashes`, `claim_candidates`, `mark_retry`,
  `mark_failed`, `recover_fetching`, `crawl_stats`), retention decay (`apply_retention`: active →
  cold at `cold_after_days` when seeders < `min_seeders` → forgotten at `forget_after_days`,
  removing Tantivy docs), stale-release re-check (`requeue_stale`), and forward-only v1→v2
  migration. Offline tests cover queue ordering/aging/retry/backoff/exhaustion/recovery,
  cold/forget search removal and v1 migration. `qntm-cli stats` and API `/stats` expose crawl and
  cold counters.
- `qntm-crawl`: Phase 1 crawler loop — counting bloom pre-check (SQLite remains authoritative),
  priority queue claims, bounded sampled queue (`max_queue = 1_000_000`, trims lowest-priority /
  oldest unclaimed rows and keeps retries/fetching), bounded concurrent BEP 9 fetches with
  per-fetch timeout, exponential retry with max attempts, watchdog policy evaluation on a 10 min
  rolling window (`Normal`/`Gentle`/`Pause`) capping metadata concurrency, periodic retention +
  sampled seeder re-check, graceful shutdown that returns in-flight claims to retry. The event
  loop ticks on `poll_interval` so sampling, trimming, watchdog evaluation and queue claims keep
  running during long fetches. Deterministic offline tests cover resolve/index/retry, exhausted
  failure, shutdown recovery, queue trimming, watchdog throttle and throttle math. CLI
  `crawl --seconds N` and `retention` wrap it.
- `qntm-undernet` (The Undernet MVP, tested offline): curated catalog schema
  `qntm-undernet-catalog/v1` with validation/canonical URLs/host-scoped include/exclude regexes
  and `.onion` + `tor: true` checks; robots.txt parser (specific/`*` groups, longest match,
  Allow ties, `Crawl-delay`, fail-closed) and per-host pacing; direct/Tor SOCKS5h `HttpFetcher`
  with bounded time/size, private/loopback/CGNAT/mapped-IP blocking, redirect checks and explicit
  `TorRequired` failures; bounded HTML/RSS/Atom/plain-text extraction (article/main/body text ≤
  120k chars, headings/tags/links caps, script/nav/footer stripping, thin-page skip); resumable
  SQLite frontier + sources/pages (`undernet.sqlite` v1) + Tantivy BM25 search
  (`undernet-tantivy-v1/`) with kind/source/tag/lang/domain facets and snippets; fake-fetcher
  crawl tests (scope, robots, depth, feeds, Tor routing, retries, thin pages) and local HTTP
  fetch/size-cap test; API `/quantum/search`, `/undernet/search|stats|sources` and CLI
  `undernet crawl|search|stats|sources`; example catalog `deploy/undernet/catalog.example.json`.
  Live external crawling and live Tor SOCKS fetching are not yet run.
- `qntm-api`: `/search`, `/stats` (index stats, crawl counters, DHT status, politeness budget),
  `/torznab?t=caps|search`, `/manifest.json`, Stremio catalog and stream routes (with
  `/{cfg}/...` variants), plus `/health`, `/quantum/search` and `/undernet/search|stats|sources`;
  tests use the real index via tower `oneshot`. Stream resolution is an explicit Phase 0 stub
  (`EmptyStreamResolver` + response header `x-qntm-stage: phase0-stub`).
- `qntm-parse`: first Rust parser (scene/P2P/anime/non-video classification, languages,
  HDR/audio/codec/group/season/episode) with 25 hand-checked corpus cases, 6 unit tests and a
  committed 2,000-name generated grammar-template corpus (`tests/fixtures/corpus-v1.tsv`,
  generator `generate_corpus.py`) checked field-for-field in `tests/corpus_v1.rs`.
- `qntm-match`: `Catalog` trait + deterministic `best_match` with evidence/confidence and tests.
- `qntm-cli`: `resolve`, `search`, `stats`, `harvest`, `crawl`, `retention`, `serve`.
- **Private live gentle soak + retention-on-copy (2026-12-17 → 2026-12-19, ultra):**
  49 h 17 m continuous at `gentle` (commit `15dce1b`, `max_queue = 1,000,000`;
  `StartedAt 2026-12-17T03:19:26.602Z`, `RestartCount 0`) indexed **8,421 releases /
  655,230 files / 69.8 TB metadata** from **1,024,411 seen hashes** (57,039 attempts, 14.7%
  attempt yield, ~161 releases/h / 12,551 files/h), queue grew 100,115 → capped at 1,000,000
  with trimming active, zero watchdog throttle/Pause transitions, 405 MB data dir (248 → 405 MB
  over 25 h), 334 MiB RSS at final. Retention on a consistent live copy passed: defaults
  1/30/90 → 0 cold/0 forgotten (young data); accelerated 1e6/0/0 pass 1 marked 8,421 cold,
  pass 2 (>3 s later) forgot 8,421, Tantivy docs 0, SQLite `foreign_key_check` empty,
  `integrity_check` ok, 0 orphan files/routes. Full numbers in
  [docs/soak-2026-12-16.md](soak-2026-12-16.md).
- **BEP 9 → index spike (live, measured 2026-12-16 on this machine):**
  `cargo run -q -p qntm-cli -- --data-dir <tmp> resolve 08ada5a7a6183aae1e09d831df6748d566095a10 --timeout-secs 60`
  resolved Sintel (Blender Foundation, CC-BY) through the real Mainline DHT: 62 peers, 11 files,
  129,302,391 bytes; parsed as movie; indexed; follow-up search returned 1 hit (`08ada5a7…`).
  The same integration test is committed as `#[ignore]` in `crates/qntm-cli/tests/spike.rs` and
  was re-run successfully after the switch to the pinned omnid wrapper (209 peers observed on
  that run; 366 on an earlier run — peer counts vary with the live DHT); the deterministic
  offline variant is part of the default test suite.

## Not done (Phase 1+ / gaps)

- **Flat-memory soak gate (blocker for public cutover):** the 49 h soak met duration, restart,
  watchdog, queue-bound, throughput, disk and retention gates, but RSS was **not flat ±10%
  after warm-up**: 125.9 MiB at `2026-12-17T07:21Z` → 228 MiB at 24.3 h (+81%) → 335.5 MiB at
  49.3 h (+166%). Growth loosely tracks index growth (1,094 → 8,421 releases, 61.6k → 655k
  files) and queue activity, but no RSS profiling or bounded-cache fix exists yet. Public
  cutover and quantum-stremio `QNTM_CORE_URL` wiring are withheld until a new 24 h soak passes.
  **Update 2026-12-19:** root cause identified as glibc per-thread malloc arenas (~30 arenas /
  272 MiB `RssAnon` across 40 threads); fix PR #4 (`8f693cb`) caps `MALLOC_ARENA_MAX=2` +
  `MALLOC_TRIM_THRESHOLD_=131072`. Fixed image smoke: 13.9 → 22.0 MiB RSS over 40 s on the 8 k
  data copy. New 24 h re-soak started `2026-12-19T04:49:19Z` (initial RSS 12.93 MiB, data
  preserved). **Update 2026-12-21 (re-soak evaluated `2026-12-20T05:30Z`):** duration 24 h 41 m,
  `RestartCount 0`, queue capped at 1,000,000, zero watchdog Pause, 12,157 releases / 900,804
  files / 115.1 TB, 496 MB data dir; RSS 12.97 → 63.48 MiB (62.58 MiB live; prior window 335.5
  MiB at 49 h). The ~30-arena pattern is gone and steady RSS is ~5x lower, but the sampler
  captured only two new-window rows (cold start and 24.7 h), so ±10% flatness after warm-up is
  **NOT VERIFIED** and the gate remains not passed. First-window retention-on-copy + SQLite FK
  check passed; not repeated on re-soak data because only container malloc env changed.
  `optimus` remains unreachable by SSH key. The crawler is not enabled on qntm.sh and
  `QNTM_CORE_URL` remains off; a fresh sampled 24 h soak is required.
- **Watchdog byte-rate accounting:** attempts/error-rate throttling is wired in `qntm-crawl` and
  counts only unexpected local/transport failures, not expected random-hash misses; metadata
  bytes received are not yet metered into the watchdog window (the `MetadataFetcher` seam does
  not expose raw metadata byte counts), so the byte-rate branch of the policy is unit-tested but
  not fed live data. Sampler packet rate is enforced by omnid's pacer; the
  crawler does not count outbound sample traffic in `/stats` beyond DHT status.
- **Priority signals:** queue priority uses a hash-derived baseline plus age and trims the
  lowest-priority/oldest unclaimed rows above `max_queue`; seeder hotness and explicit requeue
  boosts are not yet inputs to priority (seeder re-check uses staleness order).
- **Retention scheduling in production:** `retention` CLI and crawler maintenance cadence are
  tested offline; no nightly job/cron or backup rotation is deployed yet. Retention was exercised
  on a copy of the 49 h live index on 2026-12-19 (see `docs/soak-2026-12-16.md`); the live index
  itself has not yet run a scheduled production retention call. Cold releases are removed from
  Tantivy search but kept in SQLite until forgotten.
- **Parser corpus review:** the 2,000-name fixture is generated from reviewed grammar templates,
  not scraped/curated real-world names from the open web; it broadens regression coverage but
  does not replace a human-reviewed real release corpus (target still ≥ 2,000 reviewed names).
- **Parser property tests** and a broader anime/foreign/archive/ebook/music edge-case corpus are
  not added yet.
- **Soak benchmarks:** no `cargo bench` for sampler/fetcher/parse throughput or index growth.
- **Phase 2 matcher adapters:** TMDB and AniList `Catalog` implementations (HTTP, caching, rate
  limits) are not implemented; only the trait and local candidate matcher exist.
- **Phase 2 ranking/dedupe:** group reputation, junk rules-as-data, dedupe/merge across routes and
  cache-aware ranking are not yet ported; the index ranks by Tantivy score. `min_seeders` total
  count is a top-window count, not an exact total query.
- **Phase 3 Torznab conformance:** Prowlarr container conformance test in CI is not wired;
  tvsearch/movie-search currently fall back to plain `q` search; no imdbid mapping yet.
- **Phase 3 stream resolution:** `StreamResolver` is a stub returning empty streams; debrid cache
  checks/resolution remain in quantum-stremio until migration.
- **Phase 3 Stremio migration:** quantum-stremio still runs its live fan-out; it now has an
  optional supplementary own-index source (`QNTM_CORE_URL`, off by default, safe-mode filtered,
  HTTP stub tests in `tests/own-index.test.ts`), but its search path is not migrated to
  qntm-core and no `/streams` resolution is wired.
- **Phase 3 MCP server:** the v0 tool list is committed in `docs/mcp-tools.json` and referenced
  from OpenAPI, but the stdio server implementation is not started.
- **Phase 4 organizing layer:** Nostr-synced watchlist, library unification, notifications, legal
  availability layer, Trakt/Kodi import/export — not started.
- **Phase 5 verticals:** books/public domain, music, IPFS/Nostr content, live/radio — not started;
  only the DHT acquisition path exists.
- **Undernet live verification & gaps:** no live crawl of the example catalog has been run
  (review each site's robots.txt/terms and disk budget first); no live Tor SOCKS5h fetch has been
  exercised (unit tests cover `TorRequired` enforcement and proxy-scheme validation; onion routing
  needs an operator-provided Tor proxy); no scheduled/incremental recrawl or change detection yet
  (re-running `undernet crawl` refreshes pages); no cross-source duplicate detection; no
  JavaScript rendering (static HTML/RSS/Atom/plain text only); no community curation editor/UI
  or catalog signing (catalogs are reviewed JSON files); search/API routes are unauthenticated
  operator endpoints like the rest of qntm-api; the pre-flight DNS private-address guard is
  best-effort against rebinding; no large-scale crawl throughput/memory benchmark.
- **HTTP acquisition fetchers / omnid gateway reuse:** no Torznab/Newznab/tracker RSS/IPFS/IA
  fetcher crate in qntm-core yet; omnid's gateway/address parser is not wired in yet.
- **Android/desktop/Kodi frontends:** not started.

## Known risks / unverified

- Live DHT tests in `qntm-dht/tests/live.rs` and the live spike are ignored by default (need
  internet/UDP). A 49 h private soak has measured throughput/disk/queue/watchdog behavior and
  retention; its memory grew +166% from warm-up to 335.5 MiB (glibc arena root cause fixed in PR
  #4). The 24 h arena-cap re-soak reached 63.5 MiB at 24.7 h (from 12.97 MiB at start), but with
  only two sampler rows the ±10% flat-memory-after-warm-up gate is not verified and public
  cutover remains blocked pending a fresh sampled soak.
- `qntm-index` search `total` with `min_seeders` counts filtered hits in the top window rather than
  a full count query; exact total for that filter is not yet guaranteed.
- No `unsafe` is present; dependency licenses are tracked through lockfile/Cargo metadata, but a
  third-party notices script has not been added yet.
- CI workflow ran green on the Phase 0 refactor commit `d765e5c`; Phase 1 local `eng verify` evidence is recorded in `.agents/evidence/` (CI reruns on push).
