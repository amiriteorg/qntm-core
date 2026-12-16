# ADR-0001: Convergence and repository layout

Status / date / owner: Accepted · 2026-12-16 · owner TBD

Context and constraints:

- QNTM today is `amiriteorg/quantum-stremio` (TypeScript/Fastify Stremio addon + PWA, v1.12.0)
  and `amiriteorg/omnid` (Rust multi-network crawler/daemon with Tantivy, SQLite crawl store and
  Mainline DHT BEP 51/BEP 9 support).
- The brief (§§ 1–3, 10, 12) asks for one core engine — own torrent index, parser/matcher/rank,
  HTTP API, Torznab-out, MCP — while frontends stay in their existing languages. Privacy by link,
  metadata-only hosting, MIT licensing and politeness are non-negotiable.
- A single repository boundary between core and frontends is needed so DHT acquisition and
  indexing can iterate in Rust without pulling the TS addon build into that loop.
- Phase 0 must prove the seams without user-visible changes: API schema, DHT traits, politeness
  budget, audit and a BEP 9 → index spike.

Decision:

1. Create **`amiriteorg/qntm-core`** (MIT) as a Rust workspace (edition 2024, MSRV 1.92) with six
   crates and a strict downward dependency direction:

   | Crate | Responsibility | Depends on |
   | --- | --- | --- |
   | `qntm-dht` | Read-only BEP 5 node, BEP 51 sampler, BEP 9 metadata fetcher, `Sampler`/`MetadataFetcher` seams, politeness budget | — |
   | `qntm-parse` | Release/file-name parser and release model | — |
   | `qntm-match` | `Catalog` trait, candidate matching, confidence and evidence | `qntm-parse` |
   | `qntm-index` | Tantivy release/full-text index + SQLite relations/seen-set, forward-only migrations | `qntm-parse` |
   | `qntm-api` | HTTP API v0 (`/search`, `/streams/{type}/{id}`, `/torznab`, `/stats`, Stremio endpoints) | `qntm-dht`, `qntm-index` |
   | `qntm-cli` | Operator CLI (`resolve`, `search`, `stats`, `harvest`, `serve`) | all |

2. **Reuse vs reimplement for omnid modules:**

   - `omnid-dht`: **adapt/vendor the MIT-licensed source** into `qntm-dht` (omnid commit
     `189bc9bb2c1389b01ac41d135d83eebeefecbf4a`, attribution in `NOTICE`). Changes: drop the
     `omnid-core` dependency (local `FileMeta`), client identity `qntm`/`-QM0100-`, add the
     `Sampler`/`MetadataFetcher` traits, add `PolitenessBudget` + watchdog policy
     (ADR-0002) with default gentle settings and enforced ceilings. It is not a fork of omnid:
     omnid remains its own project; if upstream security fixes land they are ported deliberately.
   - `omnid` HTTP gateway/address parser/fetchers: not copied in Phase 0. Future HTTP
     acquisition (tracker RSS, Torznab, IA/IPFS) will reuse the address-parser/gateway concepts
     through narrow fetcher seams or a pinned git dependency when that phase starts; recorded in
     `docs/GAPS.md`.
   - `omnid-index`: reference only. `qntm-index` is release-centric (title/file names, parsed
     resolution/source/codec/languages, info hash, sizes, seeders, seen-set) and reimplemented
     with Tantivy 0.27 + bundled SQLite.
   - `omnid-crawl` frontier/robots/irc: not reused for the DHT index; its politeness concepts
     inform ADR-0002. qntm-core will add a polite HTTP fetcher only when a non-DHT source lands.
   - `quantum-stremio` TS parser/ranking/token/stream logic: reference for `qntm-parse` and the
     future Phase 2 ranker; TS code stays the production frontend until the Phase 3 migration.

3. **Core/frontend boundary:** qntm-core owns the own-index search, Torznab-out API, stats and
   (Phase 3) Stremio manifest/stream handlers and MCP. `quantum-stremio` keeps the configure/link
   UX, debrid cache checks/resolution and live Torznab/Newznab fan-out; its search path migrates
   to qntm-core where an own-index result exists, falling back to live fan-out. `quantum-stremio`
   is not modified in the Phase 0 scaffold except for the CI stub integration tracked in
   `docs/GAPS.md`.

4. **HTTP API v0** is committed as [docs/openapi.json](../openapi.json): `GET /search`,
   `GET /streams/{mediaType}/{id}`, `GET /torznab`, `GET /stats`, `/health`, plus Stremio
   `/manifest.json`, `/catalog/...`, `/stream/...` and config-prefixed equivalents. Stream
   resolution is represented by a `StreamResolver` trait whose Phase 0 implementation is an
   explicitly labelled empty stub (`x-qntm-stage: phase0-stub`); search/Torznab/stats use the real
   index.

5. **Politeness and metadata-only rules** are recorded separately in ADR-0002. The workspace
   forbids `unsafe` (the copied omnid DHT has none; the unsafe allocator memory test was not
   copied) and stores metadata only (info hash, names, file list, sizes, sources, seeders).

6. **Adrs and audits** live in `docs/decisions/`, the current TS data flow in
   [docs/audit.md](../audit.md), gaps in [docs/GAPS.md](../GAPS.md). The Invincible `.agents` kit
   (`./.agents/bin/eng verify --profile fast|full`) is the gate.

Alternatives and tradeoffs:

- **Use `omnid-dht` as a git dependency:** less vendored code to maintain, but couples every
  qntm-core build to the omnid repo and its `omnid-core` dependency, and leaves the
  `qntm-dht` crate as a thin wrapper. Kept as a future option if upstream divergence becomes
  costly; rejected for the Phase 0 seam tree.
- **Fork omnid:** rejected; the brief explicitly keeps omnid's mission separate and the shared
  surface is small.
- **Implement qntm-core inside quantum-stremio as TS:** rejected — Rust is required for a lean
  long-running DHT crawler and Tantivy/SQLite index; the separate repo also gives Torznab-out,
  CLI and MCP a natural home.
- **Wait for TMDB/AniList matching before indexing:** rejected — raw releases stay searchable by
  file name; unmatched releases are valuable corpus.

Consequences and risks:

- Vendored DHT code must be kept in sync with upstream security fixes; `NOTICE` pins the source
  commit and the adaptation is limited to names, types and seams. MIT license compatibility is
  preserved.
- qntm-core and quantum-stremio share an API contract while both evolve; v0 is frozen in
  `docs/openapi.json`, breaking changes require an ADR/version bump and a frontend fixture check.
- The Phase 0 stream endpoint returns empty streams until Phase 3; the response header and
  `docs/GAPS.md` make this explicit.
- Two crawlers can run during migration; the politeness budget (ADR-0002) and index growth
  metrics must be watched before enabling qntm.sh `gentle` crawling in production.

Verification / rollback:

- Phase 0 evidence: `cargo fmt --all --check`, `cargo clippy --workspace --all-targets -- -D
  warnings`, `cargo test --workspace` (including the offline BEP 9 → parser → index → search
  spike), `cargo doc --workspace --no-deps`, and the live Sintel DHT spike documented in
  `docs/GAPS.md` (recorded run: metadata resolved, 11 files, 129,302,391 bytes, indexed and
  searchable).
- Rollback: qntm-core is additive; quantum-stremio continues to run unchanged. A crate or the
  repo can be removed without touching production data.

References and supersedes: QNTM brief §§ 1–5, 10–12; `docs/audit.md`; ADR-0002; omnid at
`189bc9bb2c1389b01ac41d135d83eebeefecbf4a`; quantum-stremio v1.12.0 (`91356df`).
