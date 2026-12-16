# GAPS — honest status of qntm-core

Updated 2026-12-16 (Phase 0 scaffold + spike, reconciled with QNTM plan rev 2). Anything not listed as done here is not claimed in
the README.

## Done and verified in this change

- ADR-0001 (convergence, repo layout, omnid reuse via pinned git crates), ADR-0002 (politeness
  budget + watchdog policy) and ADR-0003 (private soak/retention rollout gates) in
  `docs/decisions/`.
- Phase 0 audit of the quantum-stremio data flow in `docs/audit.md`.
- API v0 schema in `docs/openapi.json` (including `x-mcp-tools` reference) and MCP v0 tool
  contract in `docs/mcp-tools.json` (`search`, `best_release`, `resolve_streams`, `play`); axum
  router in `crates/qntm-api`.
- `qntm-dht`: wrapper around omnid's `omnid-dht`/`omnid-core` crates (pinned git revision
  `189bc9bb2c1389b01ac41d135d83eebeefecbf4a`, MIT, notice in `NOTICE`; no vendored/forked
  source), with `Sampler`/`MetadataFetcher` traits, gentle default budget (20 packets/s, 8
  concurrent fetches), hard ceilings enforced before startup, and pure watchdog policy.
  Wrapper politeness/seam tests pass; BEP 5/9/51 implementation and its unit suite live upstream
  in omnid.
- `qntm-index`: Tantivy release/file-name search + SQLite relations, routes, seen-set foundations
  and forward-only schema version check; tested persistence, upsert replacement, filters and
  invalid-hash handling.
- `qntm-api`: `/search`, `/stats`, `/torznab?t=caps|search`, `/manifest.json`, Stremio catalog and
  stream routes (with `/{cfg}/...` variants), plus `/health`; tests use the real index via tower
  `oneshot`. Stream resolution is an explicit Phase 0 stub (`EmptyStreamResolver` + response
  header `x-qntm-stage: phase0-stub`).
- `qntm-parse`: first Rust parser (scene/P2P/anime/non-video classification, languages, HDR/audio/
  codec/group/season/episode) with 25 hand-checked corpus cases + 6 unit tests.
- `qntm-match`: `Catalog` trait + deterministic `best_match` with evidence/confidence and tests.
- `qntm-cli`: `resolve`, `search`, `stats`, `harvest`, `serve`.
- **Phase 0 checkpoint status (plan rev 2):** ADRs 0001–0003 committed; API v0 and MCP tool
  contracts committed (awaiting independent/owner review); `/stats` skeleton returns live index
  stats, DHT status and active politeness budget in `qntm-api`; no public stats deployment or
  crawler enabled yet.
- **BEP 9 → index spike (live, measured 2026-12-16 on this machine):**
  `cargo run -q -p qntm-cli -- --data-dir <tmp> resolve 08ada5a7a6183aae1e09d831df6748d566095a10 --timeout-secs 60`
  resolved Sintel (Blender Foundation, CC-BY) through the real Mainline DHT: 62 peers, 11 files,
  129,302,391 bytes; parsed as movie; indexed; follow-up search returned 1 hit (`08ada5a7…`).
  The same integration test is committed as `#[ignore]` in `crates/qntm-cli/tests/spike.rs`
  (`resolves_sintel_from_the_real_dht_into_the_index`) and was re-run successfully after the
  switch to the pinned omnid crate wrapper (209 peers observed on that run; 366 on an earlier
  run — peer counts vary with the live DHT); the deterministic offline variant of the same
  pipeline is part of the default test suite. CLI `stats` on that spike index:
  `torrents=1 files=11 total_bytes=129302391 seen=1 tantivy_docs=1 schema=v1`.

## Not done (Phase 1+)

- **Phase 1 crawler loop:** sampler → seen-set (bloom + SQLite backing) → priority queue (hotness,
  age, random aging) → peer discovery → BEP 9 fetch → parse → index; restart-safe queue; graceful
  shutdown. The `seen` table, `record_seen`/`seen_contains`, `Sampler` and `MetadataFetcher`
  seams are in place, but no continuous worker uses them yet.
- **Watchdog wiring:** `WatchdogPolicy::assess` is pure and tested; no daemon applies it to a live
  traffic window yet.
- **Retention policy:** nightly seeder re-check, cold storage/drop thresholds (N/M) not designed or
  implemented.
- **Soak test and benchmarks:** no 24 h gentle soak, no `cargo bench` for sampler/fetcher/parse
  throughput; no `qntm-cli stats` live throughput counters beyond the spike output.
- **Phase 2 matcher adapters:** TMDB and AniList `Catalog` implementations (HTTP, caching, rate
  limits) are not implemented; only the trait and local candidate matcher exist.
- **Phase 2 parser corpus:** 25 cases committed, not the required ≥ 2,000; no property tests.
- **Phase 2 ranking/dedupe:** group reputation, junk rules-as-data, dedupe/merge across routes and
  cache-aware ranking are not yet ported; the index currently ranks by Tantivy score.
- **Phase 3 Torznab conformance:** Prowlarr container conformance test in CI is not wired;
  tvsearch/movie-search currently fall back to plain `q` search; no imdbid mapping yet.
- **Phase 3 stream resolution:** `StreamResolver` is a stub returning empty streams; debrid cache
  checks/resolution remain in quantum-stremio until migration.
- **Phase 3 Stremio migration:** quantum-stremio still searches its own sources; it does not yet
  call qntm-core (not even against a CI stub); its `docs`/CI stub test is pending.
- **Phase 3 MCP server:** the v0 tool list is committed in `docs/mcp-tools.json` and referenced
  from OpenAPI, but the stdio server implementation is not started.
- **Phase 4 organizing layer:** Nostr-synced watchlist, library unification, notifications, legal
  availability layer, Trakt/Kodi import/export — not started.
- **Phase 5 verticals:** books/public domain, music, IPFS/Nostr content, live/radio — not started;
  only the DHT acquisition path exists.
- **HTTP acquisition fetchers / omnid gateway reuse:** no Torznab/Newznab/tracker RSS/IPFS/IA
  fetcher crate in qntm-core yet; omnid's gateway/address parser is not wired into qntm-core yet in Phase 0.
- **Android/desktop/Kodi frontends:** not started.

## Known risks / unverified

- Live DHT tests in `qntm-dht/tests/live.rs` are ignored by default (need internet/UDP); only the
  Sintel live run above was measured during this change.
- `qntm-index` search `total` with `min_seeders` counts filtered hits in the top window rather than
  a full count query; exact total for that filter is not yet guaranteed.
- No `unsafe` is present; dependency licenses are tracked through lockfile/Cargo metadata, but a
  third-party notices script has not been added yet.
- CI workflow has not been executed on GitHub yet; local `eng verify` is the recorded evidence.
