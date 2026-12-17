# ADR-0003: Rollout and public-instance gates

Status / date / owner: Accepted · 2026-12-16 · owner TBD

Context and constraints:

- QNTM plan rev 2 (§ 3.3, § 6) makes crawl quality, politeness and silent-degradation risk launch
  blockers. The public instance runs `gentle` always; the crawler must prove itself privately first.
- Infrastructure: `ultra` (UK, 192 GB RAM, `/29`; a reserved IP `45.136.213.61` for the public
  instance) and `optimus` (PL, second crawler vantage), Tailscale mesh, healthchecks.io.
- Two DHT vantage points (ultra + optimus) give DHT-view diversity without raising per-node rates.
- The existing qntm.sh deployment builds `quantum-stremio` locally; qntm-core is additive and
  must not disturb it while the index is being tuned.

Decision:

1. **Private phase on ultra (first weeks):**
   - qntm-core crawler and index run privately on `ultra`; `qntm.sh` keeps serving the existing
     quantum-stremio experience and live fan-out.
   - A second crawler instance runs on `optimus` at the same `gentle` budget for routing-table/DHT
     view diversity. Neither node exceeds ADR-0002 limits.
   - Indexes are metadata-only and stored under a dedicated data directory with backups of the
     SQLite store/seen-set; no debrid keys or user config ever reach the crawler host.
   - The crawler starts disabled until the Phase 1 loop, watchdog wiring and retention policy are
     implemented and tested (`docs/GAPS.md`); enabling it is an explicit operator step.

2. **24-hour soak gate (required before public):**
   - Run at `gentle` for 24 continuous hours on ultra (and optimus where available).
   - Pass criteria: flat memory (±10% after warm-up), no unbounded queue growth, graceful
     shutdown/restart preserves the seen-set, no watchdog `Pause` sustained, measured yield and
     hourly throughput reported by `qntm-cli stats`/`/stats`, and no politeness-limit violations.
   - Record the command, host, duration and observed counters in `docs/` before opening public
     access.

3. **Retention cycle gate (required before public):**
   - Run at least one full retention cycle (Phase 1 nightly seeder re-check, cold storage and
     forgetting policy with documented N/M defaults and tested on a copy) before exposing the
     public instance.
   - Confirm no missing/dangling file rows, index schema migration/backup works, and
     `docs/GAPS.md` is updated with measured numbers.

4. **Public instance cutover:**
   - Only after both gates pass, open the public crawler/index instance on `45.136.213.61`
     (`ultra`) at `gentle`. Public `qntm.sh` may then read qntm-core results as a supplementary
     source next to quantum-stremio's live fan-out (Phase 1 rollout), with a feature flag for
     rollback.
   - Public instance is read-only for clients (search/stats/Torznab-out), has rates bounded by
     ADR-0002, exposes `/stats` health and has the takedown contact published. A watchdog
     `Pause` or failing stats page is a rollback trigger.

5. **Rollback:**
   - Disable the qntm-core source flag in quantum-stremio / stop the crawler container; the
     existing TS live fan-out and the file index remain authoritative.
   - Restore the previous SQLite/Tantivy index snapshot; the schema is versioned, and old
     versions fail closed rather than misread.

Alternatives and tradeoffs:

- **Launch crawler directly on public qntm.sh:** fastest to show data but violates the plan's
  soak/retention gates and risks degrading the public service; rejected.
- **Single crawler on ultra only:** simpler but gives one DHT view; optimus is cheap and improves
  diversity without raising rates.
- **Base64/link accounts for crawler controls:** rejected; operator controls are host-local
  (env/CLI), user-facing privacy remains link-based.

Consequences and risks:

- Public own-index availability is deliberately delayed until Phase 1 quality gates pass; the
  README/GAPS must state that public qntm.sh does not yet run the crawler.
- Operators must monitor disk growth and backups for the index/seen-set; the /29 reserved IP is
  not used until cutover.
- Rollback is a flag/stop, not a data migration; no user-visible state depends on the crawler.

Verification / rollback checks:

- Phase 1 status: the crawler loop, seen-set priority queue, retention decay (active → cold →
  forgotten) and CLI `crawl` command exist and are offline-tested. A private gentle-budget soak
  is running on `ultra` since `2026-12-17T00:12:40Z` (after discarded fix rounds incl. watchdog error-rate classification) with loopback-only `/stats` and `RUST_LOG=info`; a retention
  cycle was exercised on a copy of real data. The 24 h soak is not complete, `optimus` is not yet
  reachable by SSH key, and the crawler is not enabled on any public instance. The in-progress
  record is [docs/soak-2026-12-16.md](../soak-2026-12-16.md); final soak/retention results must be
  recorded there before any public cutover. See `docs/GAPS.md` for status.
