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

## Backup

Back up `/opt/qntm-core/data` (contains `store.sqlite` and `tantivy-v1/`) before schema changes,
retention tests or cutover. The store is metadata-only; no keys or user config live there.

## Public cutover (only after both gates pass)

1. Record soak and retention results in `docs/` (command, host, duration, counters, memory).
2. Open the public relay for `45.136.213.61` at gentle budget with `/stats` health and takedown
   contact, or expose the existing crawler host behind Traefik with rate limits.
3. Only then set `QNTM_CORE_URL` on quantum-stremio (see its self-hosting docs) and redeploy
   `qntm.sh`; keep the feature flag for rollback per ADR-0003.
