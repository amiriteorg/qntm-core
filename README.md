# qntm-core

The Rust core for QNTM — one engine that finds content across torrents, Usenet, file hosts,
public-domain archives and IPFS/Nostr networks, understands it, and organizes it privately,
without accounts.

**Current status: Phase 0 complete; Phase 1 crawler loop, seen-set queue, retention decay and 2,000-name generated parser corpus in place. A 49 h private gentle soak on ultra and retention-on-copy passed duration/queue/watchdog/throughput/retention checks, but the flat-memory gate failed (RSS +166% from warm-up) due to glibc per-thread malloc arenas; PR #4 caps arenas. The 24 h memory re-soak (2026-12-19 → 2026-12-20) kept RSS at 63.5 MiB versus 335.5 MiB in the first window, but only two samples were captured, so the ±10% flat-memory-after-warm-up gate is not verified; public cutover and `QNTM_CORE_URL` remain disabled. The Undernet MVP (curated catalog, focused crawler, Tor-aware fetching, extraction, Tantivy/SQLite web index, API and CLI) is implemented and tested offline; a live external/Tor crawl has not been run yet.** This repository is the new
`amiriteorg/qntm-core` workspace agreed in [ADR-0001](docs/decisions/0001-convergence-and-repo-layout.md).
It is additive: `amiriteorg/quantum-stremio` keeps serving qntm.sh unchanged while the core is
built out. QNTM is intended for all content categories — film/TV, anime, 18+ video (strictly
opt-in and off by default everywhere), books/archives, forums/sites as content, file hosts and
later music — with metadata-only indexing and no accounts. Everything not implemented is listed
honestly in [docs/GAPS.md](docs/GAPS.md).

## What works now

| Piece | State | Evidence |
| --- | --- | --- |
| `qntm-dht` | Wrapper over `omnid-dht`/`omnid-core` (pinned git rev, no vendoring): `Sampler` + `MetadataFetcher` traits, ADR-0002 politeness budget + watchdog policy, startup ceiling checks | wrapper politeness/seam tests; live Sintel spike below; BEP 5/9/51 implementation and tests stay upstream in omnid |
| `qntm-parse` | Initial scene/P2P/anime/non-video release parser | 25 hand-checked seed cases + 2,000-name generated template corpus (`fixtures/corpus-v1.tsv`) + unit tests; human-reviewed real-world corpus still growing |
| `qntm-match` | `Catalog` trait and deterministic candidate matcher with evidence/confidence | unit tests; TMDB/AniList adapters are a gap |
| `qntm-index` | Tantivy full-text/file-name search + SQLite relations, schema v2 seen-set priority queue and retention decay (active → cold → forgotten), forward-only v1→v2 migration | round-trip, replacement, persistence, filter, queue/retry/aging, retention and migration tests |
| `qntm-crawl` | Phase 1 crawler loop: bloom pre-check + SQLite seen-set queue, bounded BEP 9 fetches, exponential retry, watchdog throttle wiring, graceful shutdown/recovery, periodic retention and seeder re-check | offline tests + 49 h private soak on ultra (8,421 releases / 655,230 files; 0 restarts, 0 watchdog pauses, queue capped at 1M); flat-memory gate open |
| `qntm-undernet` | The Undernet: curated catalog (`qntm-undernet-catalog/v1`), focused host-scoped crawler, robots.txt + per-host pacing, direct/Tor SOCKS5h fetcher, bounded HTML/RSS/Atom/plain-text extraction, resumable SQLite frontier + Tantivy web search with facets/snippets | unit + fake-fetcher crawl + local HTTP fetch + API/CLI tests; live external/Tor crawl not yet run |
| `qntm-api` | API v0: `/search`, `/streams/{type}/{id}` (explicit stub), `/torznab` caps/search, `/stats` (index + crawl counters), `/quantum/search`, `/undernet/search|stats|sources`, Stremio manifest/catalog/stream routes, `/{cfg}/...` variants | axum + tower tests against a real index; schema in [docs/openapi.json](docs/openapi.json) |
| `qntm-cli` | `resolve`, `search`, `stats`, `harvest`, `crawl`, `retention`, `serve`, `undernet crawl|search|stats|sources` | offline pipeline test + ignored live spike test; CLI catalog/stats smoke |

`unsafe` is not allowed anywhere in this workspace. Indexes store metadata only — info hashes,
names, file lists, sizes, source tags, seeders — never content, torrents or NZBs.

## Phase 0 spike (measured 2026-12-16)

Resolved Sintel (Blender Foundation, CC-BY) from the real Mainline DHT over BEP 9, parsed it,
wrote it into the qntm-index and searched it back out:

```console
$ cargo run -q -p qntm-cli -- --data-dir <tmp> resolve \
    08ada5a7a6183aae1e09d831df6748d566095a10 --timeout-secs 60
resolved Sintel — Sintel
  info hash : 08ada5a7a6183aae1e09d831df6748d566095a10
  kind      : movie
  peers     : 62
  files     : 11 (129302391 bytes)
    Sintel.de.srt (1652 bytes)
    ...
    Sintel.mp4 (129241752 bytes)
    poster.jpg (46115 bytes)
  searchable: 1 hit(s) for "Sintel"

$ cargo run -q -p qntm-cli -- --data-dir <tmp> search sintel
08ada5a7a6183aae1e09d831df6748d566095a10  -  movie  62 peers  Sintel

$ cargo run -q -p qntm-cli -- --data-dir <tmp> stats
torrents=1 files=11 total_bytes=129302391 seen=1 tantivy_docs=1 schema=v1
```

The same flow is tested offline with a deterministic `MetadataFetcher` fixture and live (ignored)
in `crates/qntm-cli/tests/spike.rs`; the live test was also re-run successfully after switching to the pinned omnid wrapper (209 peers
on that run; 366 on an earlier run — peer counts vary with the live DHT). No DHT/index benchmark suite is committed yet;
throughput and latency claims wait for the Phase 1/2 benchmarks listed in `docs/GAPS.md`.

## Phase 1 live smoke (measured 2026-12-16)

A private gentle-budget soak ran on `ultra` from `2026-12-17T03:19:26Z` to the `2026-12-19`
evaluation (**49 h 17 m**, commit `15dce1b`, `RestartCount 0`): 8,421 releases / 655,230 files /
69.8 TB metadata indexed from 1,024,411 seen hashes, queue bounded at 1,000,000, zero watchdog
Pause transitions, 405 MB data dir, and retention-on-copy passed (8,421 releases forgotten in
the accelerated pass; SQLite FK/integrity clean). **One gate failed:** RSS grew from 125.9 MiB
after warm-up to 335.5 MiB at 49 h (+166%), outside the ±10% flat-memory criterion, so public
cutover and `QNTM_CORE_URL` remain disabled. Root cause was glibc per-thread malloc arenas
(~30 arenas / 272 MiB anonymous RSS across 40 threads), fixed in PR #4 with
`MALLOC_ARENA_MAX=2` and `MALLOC_TRIM_THRESHOLD_=131072`.

The rebuilt image restarted a 24 h memory re-soak at `2026-12-19T04:49:19Z` with the data
preserved; it was evaluated at `2026-12-20T05:30Z` (**24 h 41 m**, `RestartCount 0`, zero
watchdog Pause/throttle lines, queue still capped at 1,000,000, 12,157 releases / 900,804 files,
496 MB data dir). RSS was **12.97 MiB at start → 63.48 MiB at 24.7 h** (62.58 MiB live
`docker stats`; 335.5 MiB in the first window), with 40 threads and no ~30-arena pattern. Only
two samples were recorded in the new window, so **flat ±10% after warm-up is not verified** and
the overall gate remains **NOT PASSED**; public cutover and `QNTM_CORE_URL` stay off. Full
numbers and the gate checklist are in [docs/soak-2026-12-16.md](docs/soak-2026-12-16.md);
remaining work is in `docs/GAPS.md`.

## The Undernet (curated deep-web search)

`qntm-undernet` adds a focused, polite, Tor-aware crawler and search index for legitimate
deep-web sources (forums, zines, archives, fan wikis, mailing-list archives), driven by a
community-curated catalog (`qntm-undernet-catalog/v1`). It is off until an operator points it at
a reviewed catalog; no accounts, cookies or user state exist.

```bash
# Review/import a curated catalog and crawl a bounded slice (robots.txt + per-host pacing,
# gentle default). A SOCKS5h proxy is required for .onion / tor:true sources.
cargo run -p qntm-cli -- --data-dir ./data undernet sources   --catalog deploy/undernet/catalog.example.json
cargo run -p qntm-cli -- --data-dir ./data --politeness gentle undernet crawl   --catalog deploy/undernet/catalog.example.json --max-pages 50 --tor-proxy socks5h://127.0.0.1:9050
cargo run -p qntm-cli -- --data-dir ./data undernet search "fan zines" --kind archive --tag zines
cargo run -p qntm-cli -- --data-dir ./data undernet stats
```

The crawler enforces same-host scope with optional include/exclude regexes and depth caps,
honors robots.txt (including `Crawl-delay`, failing closed on unreachable robots), bounds body
size/time/concurrency/retries and exposes only extracted text, titles, tags, links and snippets
in the web index (`undernet.sqlite` + `undernet-tantivy-v1/`). The API exposes `/quantum/search`
(torrents + web), `/undernet/search`, `/undernet/stats` and `/undernet/sources` when the index is
attached. See [ADR-0004](docs/decisions/0004-undernet.md), [docs/openapi.json](docs/openapi.json)
and [docs/operations.md](docs/operations.md). Live external crawling and live Tor fetching are
not yet verified (see [docs/GAPS.md](docs/GAPS.md)).

## Deployment

Private crawler/API image and compose live in [deploy/](deploy/); the private soak procedure,
stats checks, retention-on-copy workflow and cutover gates are in
[docs/operations.md](docs/operations.md).

## Workspace

```text
crates/
  qntm-dht/    wrapper over omnid-dht/omnid-core (pinned git rev): traits, politeness budget
  qntm-parse/  release/file-name parser
  qntm-match/  Catalog trait + confidence-scored matcher
  qntm-index/  Tantivy + SQLite release index, routes, seen-set queue, retention
  qntm-crawl/  Phase 1 crawler loop (sampler -> seen-set -> fetcher -> index)
  qntm-undernet/  curated catalog, focused crawler, Tor-aware fetcher, extractor, web index
  qntm-api/    HTTP API v0 + Stremio/Torznab/Undernet endpoints
  qntm-cli/    qntm operator CLI
docs/
  audit.md                current quantum-stremio data flow
  decisions/0001-...      convergence and repo layout
  decisions/0002-...      politeness budget and enforcement
  decisions/0003-...      rollout, soak and public cutover gates
  decisions/0004-...      Undernet scope, catalog, Tor, extraction, index and guardrails
  openapi.json            API v0 schema (with MCP tool list reference)
  mcp-tools.json          MCP v0 tool contract (search, best_release, resolve_streams, play)
  GAPS.md                 what is not implemented yet
```

Dependency direction: `qntm-dht`, `qntm-parse` and `qntm-undernet` are leaves (the latter uses
external HTTP/extraction/search dependencies only); `qntm-match` and `qntm-index` depend only on
`qntm-parse`; `qntm-crawl` depends on `qntm-dht` + `qntm-index`; `qntm-api` depends on `qntm-dht` +
`qntm-index` + `qntm-undernet`; `qntm-cli` wires everything. Any future HTTP/IA/IPFS acquisition
lands behind its own fetcher seam rather than in the index or parser.

## Quick start

```bash
cargo test --workspace                 # offline tests; live DHT tests are #[ignore]
cargo run -p qntm-cli -- stats         # opens/creates ./data
cargo run -p qntm-cli -- search matrix --limit 10
# live BEP 9 spike (needs internet + UDP):
cargo run -p qntm-cli -- --data-dir /tmp/qntm-spike resolve \
  08ada5a7a6183aae1e09d831df6748d566095a10 --timeout-secs 60
# Phase 1 crawler (bounded run; see docs/GAPS.md for soak status):
cargo run -p qntm-cli -- --politeness gentle crawl --seconds 60
cargo run -p qntm-cli -- retention --min-seeders 1 --cold-after-days 30 --forget-after-days 90
# Undernet (curated deep-web crawl/search; see section above):
cargo run -p qntm-cli -- undernet sources --catalog deploy/undernet/catalog.example.json
cargo run -p qntm-cli -- undernet search "zines" --limit 10
# API v0 (also serves /undernet/* and /quantum/search when an Undernet index exists):
cargo run -p qntm-cli -- serve --listen 127.0.0.1:7010
```

Politeness presets: `--politeness gentle` (default; 20 packets/s, 8 concurrent BEP 9 fetches),
`normal` (75/24) and `aggressive` (200/64, opt-in self-host). Values above the compiled-in
ceilings are rejected before a socket opens. `qntm-crawl` evaluates the watchdog policy over a
10-minute rolling window, reduces/pauses metadata concurrency, and caps the unclaimed queue at
1,000,000 hashes (lowest-priority/oldest trimmed; retries/fetching kept). Error-rate throttling is
wired; metadata byte-rate accounting is still a gap — see GAPS.

Engineering gate (Invincible kit):

```bash
./.agents/bin/eng verify --profile fast
./.agents/bin/eng verify --profile full
./.agents/bin/eng evidence verify
```

## Product law

- **Privacy by link, not by account:** no accounts on qntm servers; user config/tokens stay in
  links and client-side state; sync is through the user's own infrastructure (Phase 4).
- **Metadata only, host nothing:** no tracker, no `.torrent`/`.nzb` hosting; the DHT client never
  sends `interested`/`request` or downloads pieces; metadata bytes are capped and SHA-1 verified.
- **The Undernet (derived text, curated):** focused crawling only from reviewed catalogs; honours
  robots.txt, per-host pacing, bounded bodies/timeouts/retries, and Tor SOCKS5h for `.onion` or
  `tor: true` sources. The web index stores bounded extracted text/snippets and links — never raw
  pages, media or downloads, and never credentials/cookies. Hosts that disallow crawling (for
  example FileJoker) and illegal/dark-web marketplaces are out of scope. See ADR-0004.
- **18+ strictly opt-in:** adult content is off by default in every frontend, behind explicit age
  confirmation; a leak into default results is treated as a release blocker.
- **Rollout gates (ADR-0003):** crawler runs privately on `ultra`/`optimus` first; public
  `45.136.213.61` opens only after a 24 h soak and one retention cycle pass. A 49 h soak and
  retention-on-copy passed except flat memory (RSS +166% from warm-up); the 24 h arena-cap
  re-soak dropped RSS to 63.5 MiB but lacked warm-up samples to verify ±10% flatness. The crawler
  is not enabled on qntm.sh and `QNTM_CORE_URL` remains off pending that blocker.
- **Politeness is a budget:** ADR-0002 presets, ceilings and watchdog policy are enforced in code.
- **Lean Rust:** no `unsafe`; dependencies are workspace-pinned; `Cargo.lock` is committed.
- **Honesty:** every capability claim points at a test or measurement; gaps live in GAPS.md.

## License

MIT (see `LICENSE`). `crates/qntm-dht` depends on
[omnid](https://github.com/amiriteorg/omnid) crates `omnid-dht` and `omnid-core` at pinned
commit `189bc9bb2c1389b01ac41d135d83eebeefecbf4a` (MIT); see `NOTICE`. HLS.js (Apache-2.0)
remains a frontend dependency in quantum-stremio, not a qntm-core dependency.
