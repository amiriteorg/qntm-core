# ADR-0002: Politeness budget and enforcement

Status / date / owner: Accepted · 2026-12-16 · owner TBD

Context and constraints:

- The Mainline DHT is shared public infrastructure; BEP 9 metadata exchange is the
  politeness-critical stage. The brief (§ 5.3) fixes the policy: a compiled-in budget struct, not
  a config free-for-all; the public `qntm.sh` instance runs `gentle`; a watchdog drops rates when
  error rates or bandwidth exceed ceilings; violating politeness is a bug of the same severity as
  data loss.
- `qntm-dht` wraps omnid's read-only BEP 43 client via pinned git dependency (ADR-0001). Omnid's
  defaults were 50 queries/s and 8 metadata peers; qntm-core needs the published table and a
  tested enforcement seam before any crawl loop exists.
- Every capability claim must be backed by a test or benchmark (§ 2.5); unimplemented parts belong
  in `docs/GAPS.md`.

Decision:

1. **Compiled-in budget type** in `qntm-dht::politeness`:

   | Setting | Max packets/s | Max concurrent BEP 9 fetches |
   | --- | --- | --- |
   | `gentle` (default, public qntm.sh) | 20 | 8 |
   | `normal` (self-host opt-in) | 75 | 24 |
   | `aggressive` (opt-in self-host only) | 200 | 64 |

   `PolitenessBudget::gentle()/normal()/aggressive()` are constants. `validate()` rejects zero
   values and anything above the compiled-in ceilings `MAX_PACKETS_PER_SEC = 200` and
   `MAX_CONCURRENT_METADATA = 64`. There is no CLI/env switch for arbitrary rates; the operator
   selects a preset (`--politeness`, `QNTM_POLITENESS`, default `gentle`).

2. **Enforcement in the DHT client (implemented now):**

   - `DhtConfig::default()` is `DhtConfig::with_politeness(PolitenessBudget::gentle())`.
   - `DhtConfig::with_politeness` maps `max_packets_per_sec` to the shared KRPC pacer
     (`max_queries_per_sec`) and `max_concurrent_metadata` to `max_peer_connections`.
   - `Dht::start` rejects zero or over-ceiling numeric limits with `InvalidInput` before binding
     a socket; `validate_politeness()` exposes the same check.
   - The client is read-only (BEP 43; never responds/announces), never sends `interested` or
     `request`, caps metadata size (10 MiB default) and peer attempts (3× ceiling incl. slow
     peers), contacts only public IPv4 addresses learned from the network, and shares one global
     query pacer across lookups and sampling.

3. **Watchdog policy (implemented as a pure seam; wiring pending the long-running daemon):**
   `WatchdogPolicy::default()` (`min_attempts = 100`, `max_error_rate = 0.30`,
   `pause_error_rate = 0.50`, `max_bytes_per_sec = 128 KiB/s ≈ 1 Mbit/s`) assesses a
   `TrafficWindow { attempts, failures, bytes_received, window_secs }`:
   - below `min_attempts` → `Normal`;
   - error rate ≥ 0.50 or bandwidth above `max_bytes_per_sec` → `Pause`;
   - error rate ≥ 0.30 or bandwidth above 75% of the ceiling → `Gentle`;
   - otherwise `Normal`.
   `qntm-crawl` evaluates this on a 10-minute rolling window (the default `watchdog_window`,
   matching `min_attempts = 100` at gentle fetch rates) and caps metadata concurrency (`Normal`,
   `Gentle`, `Pause`). The error rate counts unexpected local/transport failures (`NotReady`,
   overall `Timeout`, `Io`); expected per-hash outcomes (`NoPeers`, `PeersFailed`, `BadMetadata`,
   `TooLarge`) are normal random-sampling misses (target yield is ~1-in-11) and do not pause the
   crawler. Attempts/error-rate throttling is wired and offline-tested; metadata byte-rate
   accounting is still a gap (the fetcher seam does not yet emit raw metadata byte counts — see
   `docs/GAPS.md`).

4. **Other acquisition sources:** any future HTTP crawler in qntm-core (tracker RSS, Torznab,
   IA/IPFS) follows the same posture: explicit timeout, bounded concurrency, robots.txt courtesy,
   user-agent identification, content-length/streaming byte caps, and no content download beyond
   metadata. The budget struct is the source of truth for DHT limits; HTTP fetchers add their own
   per-host rate caps and share the same watchdog classification.

5. **Retries and backoff:** metadata fetch retries are bounded by the per-call timeout and peer
   ceiling; a discovered hash that fails is retried later with backoff when the Phase 1 priority
   queue/seen-set loop lands. No infinite retry loops are permitted.

Alternatives and tradeoffs:

- **Free-form rate config:** rejected; operators could overload the DHT accidentally and tests
  could not pin the contract.
- **Hard-code only gentle and drop presets:** too restrictive for self-hosters on dedicated
  bandwidth; the table keeps aggressive explicitly opt-in and capped by constant ceilings.
- **Enforce only at the OS/network layer:** invisible to tests and portable code; the pacer and
  semaphore caps are inside the client.

Consequences and risks:

- Default behavior is slower than omnid's previous 50 packets/s; tests and live spikes use polite
  rates and must not assume high throughput.
- The watchdog policy is now connected to `qntm-crawl`'s rolling window; byte-rate accounting is
  still unwired and listed in `docs/GAPS.md`. Continuous crawling on `qntm.sh` remains gated on
  ADR-0003 soak/retention approval.
- Budget changes require updating this ADR, the constant table, and the tests in
  `crates/qntm-dht/src/politeness.rs` + `tests/seams.rs`.

Verification / rollback:

- Tests: presets match the table, ceilings reject 0/>200 and 0/>64, watchdog classification for
  calm/error/pause/bandwidth/small-sample windows, `DhtConfig::default()` is gentle (20/8),
  `Dht::start` rejects over-ceiling configs, and `Dht` implements `Sampler` + `MetadataFetcher`.
- The upstream omnid-dht crate carries its own unit/loopback tests under `cargo test --manifest-path ...`; qntm-core tests cover the wrapper default (gentle 20/8), ceiling rejection and trait implementation, and the live Sintel spike runs at gentle.
- Rollback: revert the crate-level policy to omnid's previous defaults or disable the crawler;
  no persisted data depends on the budget. Live spike command is documented in `docs/GAPS.md`.

References and supersedes: QNTM brief § 5.3, § 10; ADR-0001; omnid's `omnid-dht` README/docs at
commit `189bc9bb2c1389b01ac41d135d83eebeefecbf4a`.
