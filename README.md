# qntm-core

The Rust core for QNTM — one engine that finds content across torrents, Usenet, file hosts,
public-domain archives and IPFS/Nostr networks, understands it, and organizes it privately,
without accounts.

**Current status: Phase 0 scaffold + live BEP 9 spike.** This repository is the new
`amiriteorg/qntm-core` workspace agreed in [ADR-0001](docs/decisions/0001-convergence-and-repo-layout.md).
It is additive: `amiriteorg/quantum-stremio` keeps serving qntm.sh unchanged while the core is
built out. Everything not implemented is listed honestly in [docs/GAPS.md](docs/GAPS.md).

## What works now

| Piece | State | Evidence |
| --- | --- | --- |
| `qntm-dht` | Read-only Mainline DHT client (BEP 43): BEP 5 lookups, BEP 51 sampling, BEP 9 metadata, `Sampler` + `MetadataFetcher` traits, ADR-0002 politeness budget + watchdog policy | 76 adapted unit tests + politeness/seam tests; live Sintel spike below |
| `qntm-parse` | Initial scene/P2P/anime/non-video release parser | 25-case hand-checked corpus + unit tests |
| `qntm-match` | `Catalog` trait and deterministic candidate matcher with evidence/confidence | unit tests; TMDB/AniList adapters are a gap |
| `qntm-index` | Tantivy full-text/file-name search + SQLite relations/seen-set, forward-only schema version check | round-trip, replacement, persistence, filter and migration tests |
| `qntm-api` | API v0: `/search`, `/streams/{type}/{id}` (explicit stub), `/torznab` caps/search, `/stats`, Stremio manifest/catalog/stream routes, `/{cfg}/...` variants | axum + tower tests against a real index; schema in [docs/openapi.json](docs/openapi.json) |
| `qntm-cli` | `resolve`, `search`, `stats`, `harvest`, `serve` | offline pipeline test + ignored live spike test |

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
in `crates/qntm-cli/tests/spike.rs`; the live test was also re-run successfully (366 peers that
run — peer counts vary with the live DHT). No DHT/index benchmark suite is committed yet;
throughput and latency claims wait for the Phase 1/2 benchmarks listed in `docs/GAPS.md`.

## Workspace

```text
crates/
  qntm-dht/    read-only BEP 5/BEP 51/BEP 9 client, traits, politeness (adapted from omnid, MIT)
  qntm-parse/  release/file-name parser
  qntm-match/  Catalog trait + confidence-scored matcher
  qntm-index/  Tantivy + SQLite release index, routes, seen-set
  qntm-api/    HTTP API v0 + Stremio/Torznab endpoints
  qntm-cli/    qntm operator CLI
docs/
  audit.md                current quantum-stremio data flow
  decisions/0001-...      convergence and repo layout
  decisions/0002-...      politeness budget and enforcement
  openapi.json            API v0 schema
  GAPS.md                 what is not implemented yet
```

Dependency direction: `qntm-dht` and `qntm-parse` are leaves; `qntm-match` and `qntm-index`
depend only on `qntm-parse`; `qntm-api` depends on `qntm-dht` + `qntm-index`; `qntm-cli` wires
everything. Any future HTTP/IA/IPFS acquisition lands behind its own fetcher seam rather than in
the index or parser.

## Quick start

```bash
cargo test --workspace                 # offline tests; live DHT tests are #[ignore]
cargo run -p qntm-cli -- stats         # opens/creates ./data
cargo run -p qntm-cli -- search matrix --limit 10
# live BEP 9 spike (needs internet + UDP):
cargo run -p qntm-cli -- --data-dir /tmp/qntm-spike resolve \
  08ada5a7a6183aae1e09d831df6748d566095a10 --timeout-secs 60
# API v0:
cargo run -p qntm-cli -- serve --listen 127.0.0.1:7010
```

Politeness presets: `--politeness gentle` (default; 20 packets/s, 8 concurrent BEP 9 fetches),
`normal` (75/24) and `aggressive` (200/64, opt-in self-host). Values above the compiled-in
ceilings are rejected before a socket opens. The watchdog policy is unit-tested but not wired into
a long-running crawler yet (see GAPS).

Engineering gate (Invincible kit):

```bash
./.agents/bin/eng verify --profile fast
./.agents/bin/eng verify --profile full
./.agents/bin/eng evidence verify
```

## Product law

- **Privacy by link, not by account:** no accounts on qntm servers; user config/tokens stay in
  links and client-side state; sync is through the user's own infrastructure (Phase 4).
- **Metadata only, host nothing:** no tracker, no `.torrent`/`.nzb` hosting; qntm-dht never sends
  `interested`/`request` or downloads pieces; metadata bytes are capped and SHA-1 verified.
- **Politeness is a budget:** ADR-0002 presets, ceilings and watchdog policy are enforced in code.
- **Lean Rust:** no `unsafe`; dependencies are workspace-pinned; `Cargo.lock` is committed.
- **Honesty:** every capability claim points at a test or measurement; gaps live in GAPS.md.

## License

MIT (see `LICENSE`). `crates/qntm-dht` is adapted from
[omnid](https://github.com/amiriteorg/omnid) (MIT, commit
`189bc9bb2c1389b01ac41d135d83eebeefecbf4a`); see `NOTICE`. HLS.js (Apache-2.0) remains a
frontend dependency in quantum-stremio, not a qntm-core dependency.
