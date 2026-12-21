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

- Phase 1 soak result (evaluated `2026-12-19T04:36:56Z`): the gentle soak on `ultra` ran
  **49 h 17 m** from `2026-12-17T03:19:26Z` (`15dce1b`, `RestartCount 0`), indexed **8,421
  releases / 655,230 files** from **1,024,411 seen hashes** (14.7% attempt yield, ~161
  releases/h), held the queue at the **1,000,000** cap with trimming active (100,115 → 1,000,000),
  recorded **zero watchdog throttle/Pause transitions**, and grew the data dir to 405 MB (248 →
  405 MB over 25 h). Retention on a consistent live copy passed both defaults (1/30/90: 0
  cold/0 forgotten on 2-day-old data) and accelerated passes (1e6/0/0: pass 1 marked 8,421 cold,
  pass 2 >3 s later forgot 8,421, Tantivy docs 0); SQLite `foreign_key_check` returned no rows,
  `integrity_check` ok, 0 orphan files/routes. **The flat-memory gate FAILED:** RSS was 125.9 MiB
  after warm-up (`07:21Z` Dec 17), 228 MiB at 24.3 h (+81%) and 335.5 MiB at 49.3 h (+166%;
  `docker stats` 334 MiB). Because ADR-0003 requires flat memory ±10%, the **overall gates are
  NOT passed**: public cutover and `QNTM_CORE_URL` in quantum-stremio were not enabled. RSS must
  be profiled/bounded (or this gate explicitly revised by the operator) before retrying cutover.
  `optimus` remains unreachable by SSH key (second vantage unavailable). **Update
  2026-12-19:** root cause was glibc per-thread malloc arenas (~30 arenas / 272 MiB anonymous RSS
  across 40 threads), fixed in PR #4 (`8f693cb`: `MALLOC_ARENA_MAX=2`,
  `MALLOC_TRIM_THRESHOLD_=131072`). The rebuilt image restarted a fresh 24 h re-soak at
  `2026-12-19T04:49:19Z` with the data preserved (initial RSS 12.93 MiB); gates remain not
  passed and cutover/QNTM_CORE_URL remain disabled until that re-soak passes. **Re-soak outcome
  (evaluated `2026-12-20T05:30Z`):** 24 h 41 m, `RestartCount 0`, queue capped at 1,000,000
  (12,157 releases / 900,804 files / 115.1 TB), zero watchdog throttle/Pause lines, 496 MB data
  dir; RSS **12.97 → 63.48 MiB** (62.58 MiB live; prior window 335.5 MiB). The arena fix removed
  the ~30-arena pattern and cut RSS ~5x, but the new window has only two sample rows (cold start
  and 24.7 h), so **flat ±10% after warm-up is NOT VERIFIED**; overall gates remain **NOT
  PASSED** and public cutover plus `QNTM_CORE_URL` wiring remain withheld. A fresh sampled 24 h
  soak is required. Full record:
  [docs/soak-2026-12-16.md](../soak-2026-12-16.md); status in `docs/GAPS.md`.
