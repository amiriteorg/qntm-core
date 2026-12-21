# ADR-0004: The Undernet — focused, curated, Tor-aware deep-web search

Status / date / owner: Accepted · 2026-12-21 · owner TBD

Context and constraints:

- The qntm-core mission covers legitimate deep-web sources — forums, zines, fan wikis, public
  archives and mailing lists — next to DHT/torrent acquisition, with link-based privacy (no
  accounts/server-side user state), no `unsafe`, hostile-input bounds and polite bounded crawling
  (ADR-0002 presets, ceilings and watchdog policy).
- This is not dark-web marketplace/illegal-content search. Crawling must stay focused on
  community-curated sources, respect `robots.txt` and site terms, and never crawl hosts that
  disallow it (for example FileJoker's `robots.txt: Disallow: /`).
- Web search needs derived page text for BM25 relevance and snippets, which extends the original
  "metadata-only" phrase used for torrent metadata. That extension is deliberately bounded: no
  raw HTML pages, media, downloads or mirroring — only extracted text/metadata in a search index.
- Some curated sources are `.onion` services or should be fetched over Tor; clearnet crawling
  needs direct HTTPS without leaking traffic through Tor.

Decision:

1. **New crate `qntm-undernet`** owns the Undernet domain: curated catalog, focused scope, robots,
   Tor-aware fetching seam, bounded extraction, resumable frontier and SQLite + Tantivy search.
   `qntm-api` and `qntm-cli` depend on it; no UI/transport code lives in the crate.
2. **Community-curated catalog (`qntm-undernet-catalog/v1`)**: JSON sources with `id`, `name`,
   `home`, `kind` (`forum`, `wiki`, `zine`, `archive`, `mailing-list`, `blog`, `other`), tags,
   optional `lang`, `include`/`exclude` regexes, extra `seeds`, `max_depth` (default 2, cap 8),
   `max_pages`, `tor: true` and notes. Validation rejects duplicate/invalid ids, unknown kinds,
   non-http(s) URLs, URLs with embedded credentials, `.onion` sources without `tor: true`,
   depth > 8 and invalid regexes. Canonical URLs lowercase hosts, drop fragments, tracking query
   parameters and default ports, and trim trailing slashes.
3. **Focused scope**: a source only crawls its own host (leading `www.` normalised) and obeys its
   include/exclude regexes; non-http(s) links and off-host links are never enqueued. Page depth is
   capped per source.
4. **Politeness**: `CrawlPreset` `gentle`/`normal`/`aggressive` maps to bounded concurrency
   (2/4/8), per-host delay (1,000/500/200 ms), body cap (2/4/8 MiB), timeout (15 s), retry count
   (2) and retry delay (60 s), plus global page and optional time budgets. The robots parser
   matches product-specific or `*` groups, longest matching path (Allow wins ties), honors
   `Crawl-delay`, and fails closed on unreachable robots (5xx/network). Per-host pacing is applied
   even without a rule; 4xx responses become skips, 429/5xx retry with backoff. The frontier is
   persisted in SQLite and recovered on restart; one crawler process owns an index at a time.
5. **Tor-aware fetching seamed behind `Fetcher`**: `HttpFetcher` builds a direct rustls client and
   an optional SOCKS5/SOCKS5h client (`--tor-proxy` or `QNTM_TOR_PROXY`). `.onion` URLs and
   sources with `tor: true` require the Tor client; if no proxy is configured the fetch fails
   with `TorRequired` instead of falling back to clearnet. Redirects are capped at 5 and checked
   for private/`.onion` targets. HTTP/HTTPS only, no embedded credentials, no cookies/auth
   headers, bounded request time and response bytes. Direct clearnet requests reject
   loopback/private/link-local/CGNAT/documentation/multicast/unspecified addresses (including
   IPv4-mapped IPv6) and resolve the host to reject private answers; this is best-effort against
   DNS rebinding and is documented as a residual risk.
6. **Bounded extraction**: HTML extraction reads meta/title/h1 fallback, description, canonical,
   language, published date, up to 40 headings, 20 tags, 500 links and at most 120,000 characters
   of readable text, skipping scripts/styles/nav/footer/forms and picking `article`, `main` or
   `body`. RSS/Atom feeds are used for link discovery (not indexed as pages); plain text is
   supported for mailing-list archives and zines. Non-HTML/text types and thin pages (< 12 words)
   are skipped. All limits are enforced on untrusted input without panics.
7. **Index and search**: `undernet.sqlite` schema v1 (`web_meta`, `web_sources`, `web_pages`,
   `web_queue`) plus Tantivy `undernet-tantivy-v1/`. Unknown/future SQLite schema versions and
   mismatched Tantivy schemas fail closed. Search uses BM25 with title (3x) and headings (2x)
   boosts, exact facet filters (`kind`, `source`, `tag`, `lang`, `domain`), snippets (falling back
   to description), clamped limits/offsets and millisecond timing. Extracted body text lives in
   the Tantivy index for snippets; raw pages/media are never stored or served.
8. **Interfaces**: `qntm-api` adds `/quantum/search` (torrents + web in one response),
   `/undernet/search`, `/undernet/stats`, `/undernet/sources`; `serve` and `crawl --listen`
   attach the index created at startup under the data directory. `qntm-cli` adds
   `undernet crawl|search|stats|sources`. The example catalog is
   [`deploy/undernet/catalog.example.json`](../../deploy/undernet/catalog.example.json).
   The API schema lives in [`docs/openapi.json`](../openapi.json).
9. **Privacy and legal guardrails**: catalogs are operator/community curated and reviewable in
   version control; no user accounts, cookies, credentials or per-user state; no crawling of
   disallowing hosts; search results link out to the origin rather than hosting content. Undernet
   is off unless an operator explicitly imports a catalog and runs `undernet crawl` or attaches
   an existing index.

Alternatives and tradeoffs:

- **Scrape from the TS frontend / Stremio addon:** no shared politeness, robots, frontier
  persistence or Tantivy search; rejected.
- **Stand up Elasticsearch/Meilisearch:** extra service/ops footprint; SQLite + Tantivy
  are already workspace dependencies and give BM25 + facets locally; rejected.
- **Store raw HTML for offline re-parsing:** turns qntm-core into a content host, grows storage
  without bound and increases legal exposure; rejected. Only bounded extracted text/metadata is
  indexed; re-crawl refreshes pages.
- **No Tor proxy fallback:** allowing `.onion`/`tor: true` over direct HTTP would leak or fail
  silently; rejected — the fetcher errors closed.
- **Global concurrency only:** per-host pacing is required to be polite to small community
  sites; rejected.

Consequences:

- Derived extracted page text is an explicit, bounded exemption from the torrent "metadata-only"
  rule. README product law and GAPS record this; raw pages/media are never stored or served.
- New dependencies (all permissive, no `unsafe` in workspace code): `reqwest 0.13.5`
  (MIT OR Apache-2.0, rustls + socks + decompression), `scraper 0.29.0` (ISC),
  `quick-xml 0.43.0` (MIT), `url 2.5.9` (MIT OR Apache-2.0), `ego-tree 0.11.1` (ISC).
- A public Undernet deployment must run on an isolated host/network with its own disk budget and
  review source catalogs/terms; Tor onion crawling requires an operator-provided SOCKS5h proxy.
- DNS rebinding after the pre-flight resolution check remains a residual risk for clearnet
  fetching; the catalog is operator-controlled and the deployment should isolate egress.

Verification / rollback checks:

- Offline tests cover catalog validation/canonicalization/scoping, robots parsing/matching,
  HTML/RSS/Atom extraction, private-address/Tor-required guards, local HTTP fetch with size cap,
  SQLite/Tantivy round-trip/persistence/fail-closed schema, fake-fetcher crawl honoring
  scope/robots/depth/feeds/Tor/retries/thin pages, API routes and CLI catalog/stats.
- Rollback: remove the catalog/CLI invocation and the Undernet index directory; the torrent
  index and existing API routes are independent. `/quantum/search` still returns torrents when
  no web index is attached.
- Not yet verified in this change: live crawl of real external catalog sites, live Tor SOCKS5
  fetching, large-scale crawl throughput/memory, and production deployment (see `docs/GAPS.md`).
