# quantum-stremio data-flow audit (Phase 0)

Baseline: `amiriteorg/quantum-stremio` v1.12.0, commit `91356df` (2026-12-16). This document maps
what exists today so the convergence to qntm-core is a series of explicit seams rather than a
rewrite from assumptions. Authoritative code references are in
`/Users/galahad/.invincible-app/projects/quantum-stremio/` at that commit.

## 1. Request and configuration path

- Every addon route has an optional `:cfg` segment. It is base64url JSON (`v: 1`) or a sealed
  `q1.` AES-256-GCM segment; `p_<id>` segments resolve to sealed saved profiles (`profileSealed`).
  `decodeConfig` → `normalizeConfig` → `effectiveConfig(user, publicConfig)`.
- `publicConfig` is the operator env config stripped of credentials unless `SHARE_SERVER_KEYS=true`.
  Server env keys fill gaps unless `useServerKeys: false`. Play tokens are cleaned with
  `removeServerCredentials` before use.
- Identity/privacy model: no accounts, no server watch history, no analytics; configuration travels
  in the link (or an opt-in sealed profile); play tokens are self-contained AES-256-GCM payloads
  (`{ c: config, k: candidate, q: query, m: "s"|"d"|"c" }`).
- Companion PWA endpoints (`/api/app/bootstrap`, `/api/app/home`, `/api/app/search`) read the same
  config resolution and return capability summaries/sealed tokens, never credentials.

## 2. Search fan-out (`src/pipeline/search.ts`, `src/sources/*`)

Stremio catalog/stream handlers call `runSearch` → `collectCandidates`:

1. `buildSources(config)` constructs enabled sources in parallel.
2. Each source gets `SearchQuery` (`title`, `type`, optional `year/season/episode/imdbId/anime/
   adult/performers/site/extraTerms`) and a per-source limit from `filters.maxPerSource` (default
   40; `0` → `UNBOUNDED_SOURCE_LIMIT = 500`).
3. Results are `Candidate` objects: protocol `torrent|nzb|web`, source id/label, `infoHash`/`magnet`
   or `nzbUrl`/headers or `webUrl`/`hoster`/`webExtractor`, optional size/seeders/peers/pubDate,
   metadata tags/poster, and parsed fields.
4. The companion `/api/app/search` turns on `collectCandidates(..., { allTypes: true })` so a
   source is called once with the media type it supports (instead of calling universal trackers
   twice for films and series); 18+ searches run a mainstream and an adult collection and merge.
5. Adult-only sources run only when `query.adult === true`; tube scenes race a hard deadline
   (10 s in `collectCandidates`, 9 s in the adult catalog path).
6. Live file sources (`PornDD`, SMG, RSS feeds, WebDAV) are also inside `buildSources`.

### Source matrix (as implemented)

| Source | Protocol | Transport / format | Notes |
| --- | --- | --- | --- |
| The Pirate Bay (`apibay`) | torrent | GET `apibay.org/q.php?q=…&cat=0`, JSON array | category 2xx video, 5xx adult; adult filtered in safe queries |
| Knaben | torrent | POST `api.knaben.org/v1`, JSON `hits[]` with hash/magnet/seeders | pages up to 20×150; `hide_xxx` in safe mode |
| BitSearch | torrent | GET `bitsearch.eu/api/v1/search?q=…&page=…&sort=seeders`, JSON | 25 pages; category 10 = adult |
| YTS | torrent | GET `movies-api.accel.li` (fallback `yts.pw`) `/api/v2/list_movies.json` | movies only |
| EZTV | torrent | GET `eztvx.to` (fallback `eztv.re`) API JSON | series only |
| Torrents-CSV | torrent | GET `torrents-csv.com/service/search`, JSON `torrents[]` | infohash/seeders/leechers |
| Nyaa | torrent | GET `nyaa.si/?page=rss&q=…`, RSS XML | anime/series; `fast-xml-parser` |
| Internet Archive | web | GET `archive.org/advancedsearch.php` JSON + `/metadata/{id}` + `/download/...` | direct public-domain film stream |
| Torznab | torrent | GET indexer URL `t=search` XML RSS | `offset` paging |
| Newznab | nzb | GET indexer URL `t=search|tvsearch` XML or JSON, `offset` paging | needs Usenet-capable debrid (TorBox/Offcloud) |
| Prowlarr | torrent/nzb | GET `api/v1/search` JSON, `offset` paging | indexer ids optional |
| Easynews | web | GET `members.easynews.com/2.0/search/solr-search/advanced` JSON | Basic auth; streams via server proxy |
| Adult metadata | web | TPDB / StashDB / FansDB GraphQL adapters | optional API keys; metadata/seed only |
| Adult tube sites | web | yt-dlp JSON search (PornHub, XVideos, RedTube, …; RedTube JSON fast path) | `yt-dlp` subprocess; no Eporner |
| PornDD | web | GET search HTML / RSS | adult-only file/tube source |
| Social Media Girls (`smg`) | web | XenForo search HTML with cookie / forum RSS | adult-only forum links |
| RSS feeds | web | configured feeds XML/Atom | operator/user feeds, optional adult flag |
| WebDAV | web | PROPFIND XML on user's own cloud folder | Basic auth server-side; direct video |
| Local hoster index | web | server-wide JSON file, linear scored search in memory | see §4 |

All HTTP goes through `createHttp` with timeouts, retries where configured and `publicOnly`
private-address guard when `PRIVATE_URLS=block`. Each source failure degrades to empty.

## 3. Cache checks, ranking, dedupe (`src/debrid/*`, `src/core/scoring.ts`)

- **Cache checks:** `checkCachedForCandidates` collects torrent info hashes and asks each
  configured provider that supports non-mutating cache checks in parallel, bounded by
  `filters.cacheCheckTimeoutMs` (default 3,000 ms). Hits set `candidate.cachedBy`.
  - Real-Debrid: `/torrents/instantAvailability/{hash}/{hash}…` batches of 40 (retired endpoint is
    tolerated: failures fall back to on-demand resolve).
  - AllDebrid batches 20; Offcloud uses form-encoded POST `/api/cache` with `hashes[]`; TorBox,
    Debrid-Link and Premiumize use their cache endpoints; results merge per provider.
  - NZB and web candidates are not cache-checked.
- **Playability:** `candidateLooksPlayable` drops candidates with no infoHash/magnet, no `nzbUrl`
  or no webUrl.
- **Hard filters:** minSeeders (torrents), minSizeMB/maxSizeGB (except own WebDAV), CAM/TS unless
  disabled, 3D unless disabled, `excludeHdr`, `languagesOnly`, `requireCached` (keeps web links).
- **Match score (`scoreCandidate`):** whole-word token hits (exact 1.0, prefix ≤2 extra chars
  0.92, one-edit typo ≥5 chars 0.85; no substring matches), extra terms (performers/site) weighted
  12%, exact-phrase bonus, year agreement bonus/mismatch rejection, series episode checks,
  source trust small bonuses, seeders log bonus, adult threshold 0.62–0.66 vs 0.5–0.62 otherwise.
- **Dedupe and merge:** by info hash (merging `cachedBy`, max seeders, poster/metadata id and
  combined source labels), then by normalized title + size for NZB/web (merging `cachedBy` and
  source labels). Protocol tier puts torrents and NZBs ahead of web/file/tube links.
- **Ordering inside a tier:**
  `score*100 + cached*16 - qualityRank*2.2 + log10(seeders+1)*1.4 + languageBonus + formatBonus`
  (HDR DV/HDR10+/HDR10/HDR, Atmos/TrueHD/DTS-HD, REMUX capped below a resolution step), then size.
- **Caps:** `filters.maxResults` (default 50; `0` = unlimited in companion), `maxPerResolution`
  (0 = unlimited), `maxPerSource` (0 = unbounded, capped at 500 per source).
- **Adult safety:** safe queries exclude adult sources/categories and use `isSafeCandidate` /
  `isSafeIndexEntry`; 18+ mode is explicit and age-confirmed in the browser (file search cookie or
  PWA localStorage + `nsfw=1`).

## 4. File index (`src/sources/files/*`, `src/sources/hosters/*`)

- Server-wide JSON file (`FILE_INDEX_FILE`, default `.quantum-file-index.json`, `/data` in
  production), `v: 1`, `{ entries: FileIndexEntry[], updatedAt }`, saved atomically via temp rename.
- Built by `refreshFileIndex` from configured feeds/pages/dorks/presets (`FILE_INDEX_*` env). It
  respects `robots.txt`; FileJoker itself is never crawled (`robots.txt: Disallow: /`).
- Entry: `{ url (normalized http/https), title, hoster, source labels, addedAt, image? }`; blocked
  content dropped on read; archives hidden from search/browse; cap 100,000 with 30% reserved safe
  share; safe mode strict (`isSafeIndexEntry`: no adult markers and a mainstream release shape).
- Search: in-memory token scoring (`searchFileIndex`) with prefix/one-edit fallback, exact phrase
  and quality bonus, optional hoster/quality/kind/language filters, 200-entry result cap, cached
  result map; browse newest-first `browseFileIndex`. Hot path avoids full release parse.
- Hoster pairing: `debrid-hosts.ts` refreshes public host lists from Real-Debrid, TorBox, AllDebrid,
  Debrid-Link, Premiumize every 6 h (Offcloud fallback list); `hosterUnlockers` filters configured
  providers; host logins (FileJoker cookie/login, K2S, TezFiles) and keyless hosts are handled by
  `hosterPlayable` / `resolveHoster`.
- Resolution path in `/l/:token` or `/p/:token` uses `resolveHoster` (debrid unlockers, host API
  login, scraping, gofile/pixeldrain, turbo/bunkr, yt-dlp fallback); failures return a reason page
  or fall back to the host page.
- Streaming: `/p/:token` and `/d/:token` decrypt the PlayToken, `resolveCandidate` tries cached
  providers first then config order with `playback.resolveTimeoutMs`; web links and downloads go
  through `/x/:token` (Range forwarding, HLS rewrite, media-type allowlist, private-target guard,
  attachment disposition).

## 5. Companion PWA API (added in v1.12.0)

- `GET /api/app/search` runs the unified fan-out above plus a parallel local-index search, merges
  live ranked candidates with index hits (deduped by URL), applies query filters/facets/paging,
  and mints `/p`, `/d`, `/c` tokens only for the returned page. `indexOnly=1` skips live sources
  for instant typeahead/file-tab results; responses cached 30–60 s keyed by config hash + query.
- `GET /api/app/bootstrap` returns capability summaries, links, index stats/hosts and languages.
- `GET /api/app/home` returns cached rows (Cinemeta discover, AniList when enabled, debrid library
  when enabled, safe recent index files, adult index files in 18+ mode).
- Client filters facets (source/quality/HDR/codec/audio/language/host/cached/site/tag/performer/
  size/seeders) over loaded results; adult preview blur, local watchlist/continue/recent, player
  with native video + lazy `hls.js` (Apache-2.0), service worker shell under `/app`.

## 6. Observations for convergence

1. **Duplication of parsing/scoring:** TS `parseReleaseName`/`scoreCandidate`/merge logic and the
   new Rust parser/matcher/index will coexist while quantum-stremio migrates; keep API responses
   versioned and compare rankings with fixtures before switching search.
2. **Two different stores:** the file-host index is a linear-scan JSON capped at 100k; release
   metadata needs a growth-oriented Tantivy + SQLite store with seen-set/retention (qntm-index).
   They can be queried side by side until hoster results also enter qntm-core.
3. **Search fan-out is spread across dozens of ad-hoc adapters** with per-source formats; qntm-core
   should own the Torznab/Newznab/RSS interfaces and own-index first, with quantum-stremio keeping
   live fan-out as fallback.
4. **Ranking/dedupe is the product's strongest asset** (protocol tier, cached-first, merge by hash
   and title+size, format bonuses). The Phase 2 Rust port must keep these behaviors test-covered
   before qntm-core becomes the primary stream source.
5. **Debrid cache checks and resolution stay in the frontend for now:** qntm-core v0 exposes the
   `StreamResolver` seam and an explicit Phase 0 empty stub; no debrid keys ever enter qntm-core
   index data.
6. **Politeness:** existing HTTP crawlers are bounded by timeouts and live deadlines, but DHT
   acquisition is new; qntm-dht owns the ADR-0002 budget (gentle 20 pkt/s, 8 concurrent BEP 9
   fetches) and a read-only BEP 43 node.
