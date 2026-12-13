# Distributed Search Engine: Design and Decision Record

This document describes the backend being built in this repository. It is
written for readers who are new to search engines and distributed systems. It
explains what each part does, why this design was selected, what alternatives
were considered, and where a reasonable reader might disagree.

The implementation is intentionally a backend-only foundation. It does not
include a frontend, Docker configuration, a production deployment, or a claim
that a single developer machine can reproduce the throughput numbers described
by the reference projects.

## 1. Goals, boundaries, and vocabulary

### Goals

- Accept documents directly and collect documents from seed web pages.
- Run a coordinator, multiple search shards, and crawler workers as separate
  processes that talk over HTTP.
- Search all shards and return a globally ranked, paginated result set.
- Keep indexed documents on disk so a shard can rebuild its search structures
  after a restart.
- Make the request and data flows visible through small JSON APIs.
- Keep the first installation and development loop manageable without Docker
  or mandatory Redis, Kafka, PostgreSQL, or etcd services.
- Explain the trade-offs in terms that can be challenged and revisited.

### Not goals for this first backend

- A browser UI, Docker files, Kubernetes, cloud deployment, or an admin
  dashboard.
- Web-wide crawling at unrestricted scale. Crawling has to be bounded and
  polite, and a user must have permission to crawl the sites they submit.
- A production-grade distributed consensus system or zero-downtime shard
  rebalancing.
- Neural embeddings, semantic search, or an LLM. They add a model dependency
  and operational cost; the initial search path is lexical BM25.
- Guaranteed exactly-once crawling. A worker can crash after fetching a page
  but before telling the coordinator, so leases and idempotent writes provide
  at-least-once delivery instead.
- Encrypted inter-service traffic. The local development endpoints use plain
  HTTP; a real multi-host deployment must add TLS and network access controls.

### Vocabulary

- **Document**: one searchable item, normally a web page with an ID, URL, title,
  and extracted text.
- **Index**: data structures that let a shard find matching documents without
  reading every document from disk for every query.
- **Inverted index**: a map from a word to the documents containing that word,
  plus the word's frequency in each document.
- **Shard**: one independently running process that owns a subset of documents
  and answers search requests for that subset.
- **Coordinator**: the API process that routes writes, asks shards to search,
  and merges their results.
- **BM25**: a statistical ranking formula that favors query words appearing
  often in a document, while discounting very common words and very long
  documents.
- **Crawler worker**: a process that claims a URL from the coordinator, fetches
  it, extracts its text and links, then reports the result.

## 2. High-level architecture

```text
                  Client / command line
                           |
                           | HTTP JSON API
                           v
                +----------------------+
                |     Coordinator      |
                | routing, merge, cache|
                | crawl task queue     |
                +--+-------+--------+--+
                   |       |        ^
            HTTP   |       | HTTP   | claim task / report page
                   v       v        |
              +--------+ +--------+ +-------------------+
              | Shard 0| | Shard 1| | Crawler workers   |
              | index  | | index  | | fetch + extract   |
              +--------+ +--------+ +-------------------+
```

The coordinator and shards are separate processes, not goroutines pretending
to be a cluster. A developer can run several shard processes on different
ports and configure the coordinator with their URLs. A crawler worker is also
a separate process and can be started more than once.

There are three deliberately simple forms of coordination:

1. Shard membership is configured as a list of HTTP URLs.
2. The coordinator assigns a document to one shard using a stable hash.
3. Crawler workers claim leased tasks from the coordinator's durable queue.

These are real network boundaries, but they are not a substitute for an
orchestrator or consensus system. The coordinator is a single point of
availability in this version.

## 3. Chosen implementation language and dependencies

### Decision: Go

The repository is currently an empty starter, so it has no language choice to
preserve. Go is selected because the second reference project uses Go for its
coordinator and shards, Go has straightforward HTTP servers and concurrency
primitives in its standard library, and the same executable can run each
service role.

**Why not Python/FastAPI?** The first reference uses Python and FastAPI, which
are excellent choices for a quick API and for experimenting with text
processing. Go makes it easier to distribute a single compiled executable and
to run many concurrent shard requests without adding an async runtime. A Python
implementation would also be reasonable if rapid algorithm iteration or the
Python NLP ecosystem became the main priority.

**Why not use a search server immediately?** Elasticsearch would provide a
mature inverted index, analyzers, and operational features. It would also add
another service to install and configure before a beginner could run a test.
This project implements a small BM25 index so the ranking and distribution
mechanics stay inspectable. If index size or query latency outgrows this
implementation, replacing the shard internals with Bleve or Elasticsearch is
a sensible next step; the coordinator-to-shard HTTP boundary limits how much
of the system that change would affect.

### Decision: keep runtime dependencies small

HTTP, JSON, logging, hashing, files, synchronization, HTML entity decoding,
and the crawler's bounded HTML tag scanner use Go's standard library. The
scanner recognizes tags with quoted attributes, comments, raw-text elements,
and common visible text/link extraction needs without requiring a second
runtime or network-fetched package.

**Why not BeautifulSoup or a full HTML5 parser?** They handle a broader set of
malformed pages and entity/encoding corner cases. The standard-library scanner
is intentionally narrower; it is easier to audit and runs without an external
module download. If corpus tests show it misses real page structures, replacing
it with a dedicated HTML5 parser is preferable to continually extending the
scanner.

**Why not parse HTML with regular expressions?** Tag boundaries can occur
inside quoted attributes, comments can contain angle brackets, and script
content can look like markup. A small stateful scanner can handle these cases
without pretending to be a complete standards-compliant parser.

## 4. Search data and indexing

### Document shape

A document has a stable ID, URL, title, body text, and crawl/update metadata.
For a crawled page, the canonical URL is the identity: removing the URL
fragment and normalizing the host avoids treating
`https://example.test/page#part-a` and `https://example.test/page#part-b` as
different pages. A SHA-256 digest of the canonical URL can be used as its
deterministic ID. For directly ingested documents, callers may supply an ID.

**Why use an ID instead of the URL as the only key?** IDs are compact and make
the storage and hash-partitioning rules explicit. Keeping the URL as a field
still lets the API return a useful result link.

### Tokenization

Text is lowercased and split into runs of Unicode letters and digits. The
initial implementation does not stem words or remove stop words.

**Why not stem words?** Stemming can make related forms match, but it can also
produce surprising matches and requires a language-specific policy. A small,
predictable tokenizer is easier to inspect and test.

**Why not remove stop words?** Common words do receive low inverse-document
frequency in BM25. Removing them can change phrase-like user expectations and
can make later language-specific behavior harder to explain. Stop-word lists
can be added after measuring whether they improve this corpus.

This tokenizer is not a complete language analyzer: it does not normalize
Unicode accents, understand CJK segmentation, or handle synonyms. Those are
known extension points rather than hidden promises.

### Inverted index and BM25

Each shard keeps documents and postings in memory. A posting records how often
a token occurs in the title and body. Title occurrences have a larger weight
than body occurrences; document length is adjusted by the same field weight.
This makes a title match more influential without requiring two separate
search systems.

The core BM25 form is:

```text
score(term, document) =
  IDF(term) *
  (tf * (k1 + 1)) /
  (tf + k1 * (1 - b + b * documentLength / averageDocumentLength))

IDF(term) = ln(1 + (N - df + 0.5) / (df + 0.5))
```

`tf` is the weighted term frequency in this document, `df` is the number of
documents containing the term, `N` is the corpus document count, and
`averageDocumentLength` is the corpus-wide mean length. `k1` and `b` are
standard BM25 tuning parameters; their values are constants initially, not
user-facing knobs.

Query terms use OR-style matching: a document can match one or more query
tokens, and matching term scores are added. This is more forgiving than
requiring every token to appear. Phrase search, boolean operators, and field
filters are not part of the initial query syntax.

### Decision: global statistics for comparable shard scores

BM25's `N`, `df`, and average length depend on the whole collection. If every
shard used only its own statistics, its scores would be on a different scale
from scores produced by other shards. The coordinator therefore performs a
two-stage query:

1. Ask every shard for its corpus size, total document length, per-query-term
   document frequencies, and index generation.
2. Combine those counts and send the resulting global BM25 statistics to every
   shard's search endpoint.
3. Ask each shard for its top `page * size` candidates, then merge and sort
   those candidates at the coordinator.

Because each shard uses the same global statistics and formula, scores are
comparable. Requesting the top `page * size` from every shard is sufficient for
global pagination: a document outside that many results on its own shard
cannot be among the global first `page * size`, assuming the same deterministic
tie-break on every shard.

Each statistics response includes an index generation. If a shard changes
between the statistics and search requests, the search request can be rejected
as stale and the coordinator can retry the query. This avoids silently
combining statistics from one index version with results from another.

There is no transaction spanning all shards. Each shard's statistics are
internally consistent at the instant that shard handles its request, but a
write can happen on a different shard while the coordinator is collecting the
rest. The search path is therefore a consistent per-shard read with retry on
detected local changes, not a globally atomic snapshot. A global snapshot
protocol would require coordinating writes or keeping multiple index versions,
which is a much larger consistency guarantee than this first backend needs.

**Why not one search request per shard?** A single request is simpler, but
would require local BM25 scores that are not comparable. A two-stage request
costs an additional network round trip; correctness of distributed ranking is
worth that latency for this educational implementation.

### Persistence

Each shard writes accepted document upserts to an append-only JSON Lines file.
At startup it replays that log to restore its documents and rebuild the
inverted index.

**Why an append-only log?** It is easy to inspect, portable, and avoids adding
a database server. It also makes the durable source of truth distinct from the
rebuildable in-memory index.

**What is the cost?** Startup time grows with the log, repeated updates occupy
space, and a crash during a partial final line requires recovery logic. This is
not the storage format for a large search corpus. Compaction, checksums,
snapshots, or a database should be considered when restart time or disk usage
becomes measurable.

## 5. Sharding and coordinator

### Decision: partition by deterministic document hash

The coordinator computes a stable FNV-1a hash of a document ID and assigns it
to one configured shard using modulo the number of configured shards.

**Why hash the ID?** It spreads unrelated documents across shards without
needing a central placement table. The same ID maps to the same shard as long
as the shard list and ordering do not change.

**Why not the reference project's MD5 partitioning?** MD5 is unnecessary for
distribution when the IDs are not security-sensitive. A standard-library
non-cryptographic hash is sufficient and avoids implying a security property
that partitioning does not need.

**Important limitation:** changing the number or order of shards remaps many
documents. This first version does not automatically rebalance old data.
Consistent hashing or an explicit migration tool is preferable once shard
membership must change without rebuilding the collection.

### Decision: static shard configuration, not etcd

The coordinator receives an ordered list of shard URLs through configuration.
It can query all configured shards for health and search, but it does not
discover new shards dynamically.

**Why not etcd?** etcd solves service discovery and distributed configuration
well, but it adds a consensus cluster and another operational concept. Static
configuration makes the first cluster understandable and runnable. If shard
membership changes frequently or coordinator failover is introduced, etcd or
another registry becomes worth operating.

### Search fan-out, failures, and ranking

Search requests go to all configured shards concurrently. A failed shard is
reported rather than silently treated as an empty result set; returning a
success-shaped but incomplete answer would mislead callers. Health responses
also distinguish a healthy coordinator from unavailable shards.

The coordinator sorts by descending global BM25 score, then by document ID for
stable ties, and applies pagination after merging. Direct document writes go
only to the shard responsible for that ID.

The coordinator is a single point of availability and a write/search routing
bottleneck. Replicating coordinator state and introducing consensus are
intentionally outside the initial system.

## 6. API surface

The API is JSON over HTTP. The exact response fields are defined alongside the
handlers and should be treated as a versioned public contract.

### Coordinator routes

| Route | Purpose |
|---|---|
| `GET /health` | Report coordinator and shard availability. |
| `GET /shards` | List configured shards and their observed health. |
| `GET /stats` | Report aggregate document/shard/crawl/cache counters. |
| `GET /search?q=...&page=1&size=10` | Search all shards and return globally ranked results. |
| `POST /documents` | Validate and route one or more documents to their owning shards. |
| `POST /crawl` | Add seed URLs to the crawl queue. |
| `POST /internal/crawl/claim` | Authenticated crawler-worker task claim. |
| `POST /internal/crawl/complete` | Authenticated report of a fetched page, links, or failure. |

### Shard routes

| Route | Purpose |
|---|---|
| `GET /health` | Confirm the shard process can serve requests. |
| `GET /stats` | Report local document and index statistics. |
| `POST /documents` | Idempotently upsert documents owned by this shard. |
| `GET /query-stats?q=...` | Return query term frequencies and index generation. |
| `POST /search` | Search with coordinator-provided global BM25 statistics. |

The shard search response includes both the requested top hits and `total_hits`,
the count of all matching documents on that shard before the result limit is
applied. The coordinator can sum this value across shards while still merging
only the top candidates needed for the requested page.

Search uses bounded `page` and `size` values: page is 1-1000, size is 1-100,
and no request can ask the cluster to merge more than 1000 results. This keeps
one API request from making every shard serialize an unbounded page of
documents. Inputs are validated and malformed requests receive explicit 4xx responses. Service failures receive 5xx responses
with a useful error body, but internal stack traces and credentials are not
returned to API clients.

Autocomplete, domain/date filters, and phrase queries are plausible additions.
They are excluded until the core contract and index behavior are stable.

## 7. Query cache

The coordinator caches successful search responses using a key derived from
the normalized query and pagination parameters. Entries have a time-to-live and
the cache has a hard capacity with least-recently-used eviction. A successful
document write invalidates cached search results.

Concurrent identical misses are coalesced inside one coordinator process:
only one request performs the shard fan-out while the other callers wait for
its result. Cache entries also carry an index-version counter. The coordinator
checks this counter before filling the cache, so a write racing with a search
cannot make that search's old result look current on the next request.

**Why an in-memory cache?** It is enough to demonstrate the repeated-query
optimization without requiring Redis or Docker. Cache misses remain correct;
the cache is never the source of truth.

**Why not Redis?** Redis gives a cache shared by multiple coordinators and can
provide stronger operational controls. It also introduces another required
service and invalidation/serialization concerns. Add it when measurements show
the in-process cache or multiple coordinators are insufficient.

Cache loss on restart is expected. The cache is bounded so arbitrary query
traffic cannot grow process memory forever. Cache hits, misses, capacity
evictions, write invalidations, and current entries are visible in stats. A
cache entry's reported duration is
the current request duration, not a replay of the original request's latency.

## 8. Crawling and ingestion

### Work distribution

The coordinator owns a durable queue of canonical URLs. Crawler workers poll
for a task, receive a lease, fetch and parse the page, then report success,
links, or failure. The coordinator stores the page by routing it through the
same document-ingestion path and enqueues newly discovered links within the
configured crawl limits.

The queue tracks queued, leased, completed, and retryable-failed work. A lease
expires if a worker disappears; the URL can then be attempted again. Duplicate
URLs are coalesced, and document upserts are idempotent, so retries do not
create duplicate search documents.

**Why polling and leases instead of Kafka?** Kafka offers durable high-volume
messaging and consumer groups, but it requires a broker cluster and adds
partition/offset concepts. A small durable coordinator queue is easier to run
and inspect. It is a bottleneck and should be replaced by a message broker if
queue throughput or independent broker availability becomes a requirement.

### Crawl politeness and safety

Crawler requests have a configurable user agent, request timeout, response-size
limit, allowed schemes, per-host delay, and crawl-depth/page limits. The
crawler reads `robots.txt` before fetching pages (refreshing its local copy
after a configurable TTL) and follows only allowed links. It extracts title,
visible text, and normalized HTTP(S) links using a bounded standard-library
HTML scanner. The scanner handles quoted attributes, comments, raw-text
elements, and entities, but is not a full HTML5 tree builder.

Because the crawl API accepts URLs, the worker must treat them as untrusted.
It rejects non-HTTP(S) URLs and loopback, private, link-local, and other
non-public destination addresses; redirects are checked too. DNS results must
be checked at connection time to reduce DNS-rebinding/SSRF risk. This is
defense-in-depth, not a guarantee that every network topology or proxy is
safe. Deployments should also restrict crawler egress at the network layer.

Per-host delays are local to each worker process; multiple independent workers
can still fetch the same host close together. The coordinator's URL dedupe
helps with duplicate pages but does not implement a global per-domain rate
limiter. If strict domain-wide politeness is required, rate-limit leases must
be coordinated centrally.

### Failure and retry policy

Transient network errors and selected server errors can be retried a bounded
number of times with delay. Permanent input errors, unsupported content types,
robots disallow rules, and size-limit violations should be recorded as
non-retryable or terminal outcomes. A worker must always report completion or
allow its lease to expire.

The crawler does not execute JavaScript. Pages whose content is rendered only
in a browser are outside this crawler's first scope; adding a headless browser
would significantly increase resource use and security exposure. Queue events
are durable append-only JSONL records; the log and in-memory task history need
compaction or archival as a long-running crawl grows.

## 9. Observability and operations

The services use structured logs and expose small JSON health/statistics
responses. The goal is to answer beginner-operational questions:

- Is the coordinator listening?
- Which shards are reachable?
- How many documents does each shard contain?
- How many searches were served, and how often did the cache help?
- How much crawl work is queued, leased, complete, or failed?

These counters are process-local and reset on restart unless stored with the
underlying data. They are not a substitute for Prometheus, tracing, log
aggregation, or alerting. Those systems are appropriate when the project is
deployed for real users.

Configuration is through explicit flags and/or environment variables, with
safe bounds and startup errors for invalid settings. The coordinator and shard
processes should fail clearly if required files or configured dependencies
cannot be opened; they should not pretend to be healthy with an empty index.

## 10. Security and trust boundaries

- Treat submitted document fields, search queries, crawl URLs, HTML, and
  discovered links as untrusted.
- Enforce request-body and crawler-response size limits.
- Restrict crawler URLs and re-check redirect targets and resolved IPs.
- Keep crawler-internal claim/complete routes behind a shared secret and avoid
  logging that secret.
- Treat shard-to-coordinator and coordinator-to-shard HTTP as trusted-network
  traffic. The worker bearer token is not safe to send over an untrusted
  network without TLS. Bind services to loopback/private interfaces or put
  them behind a TLS-terminating trusted proxy, firewall direct shard routes,
  and do not expose the shard API publicly.
- Do not expose a crawler worker directly to an untrusted public network.
- Do not add authentication for public search until the intended user model is
  known; this is a public-read prototype API.
- Run with least privilege and apply outbound network restrictions in any
  deployment.

## 11. Alternatives and reasons not selected yet

| Alternative | Benefit | Cost / reason to defer |
|---|---|---|
| Elasticsearch | Mature analyzers, rich queries, scalable indexing | Requires a search cluster and hides the core ranking/indexing mechanics. |
| Bleve | Embedded Go full-text engine, supports production-like indexing | Adds a larger dependency and abstracts away the simple BM25 implementation. |
| Kafka | Durable distributed crawl stream and consumer groups | Broker operations and delivery semantics are unnecessary for a first small cluster. |
| PostgreSQL | Strong document metadata persistence and queryability | A database service is extra setup; JSONL is sufficient for this initial rebuildable index. |
| Redis | Shared cache, mature eviction and atomic operations | One more service; local bounded cache is adequate for one coordinator. |
| etcd | Dynamic discovery and consistent configuration | A consensus cluster is more complexity than a static shard list needs. |
| PageRank | Captures link authority, complements text relevance | Requires a graph, iterative computation, and a stable crawl corpus; defer until lexical search works. |
| Vector search | Finds semantically related wording | Requires embeddings, model lifecycle, vector storage, and a tested fusion policy. |
| Consistent hashing | Less data movement when shard count changes | More placement complexity; the first version requires a rebuild/repartition on membership change. |
| Browser-based crawling | Can index JavaScript-rendered pages | Heavy runtime, greater attack surface, and larger resource requirements. |

These are trade-offs, not claims that the alternatives are bad. The two
reference repositories demonstrate many of them: the Python project combines
Kafka crawling, PostgreSQL, Elasticsearch, Redis, TF-IDF, and PageRank; the Go
project demonstrates BM25 shards, routing, Redis, etcd, and a vector-search
experiment. This implementation keeps the useful boundaries and algorithms
while deferring infrastructure that is not necessary to understand or verify
the first backend.

## 12. Testing strategy

Tests should verify observable behavior, not just internal constants:

- Tokenization and BM25 ordering, including title boosts and deterministic ties.
- Index upserts, persisted reloads, and malformed/incomplete log recovery.
- Shard request validation, statistics, generation checks, and search results.
- Coordinator partitioning, parallel fan-out, global statistics, pagination,
  cache expiry/invalidation, and explicit partial-failure behavior.
- Crawl URL canonicalization, deduplication, leases, retries, and persistence.
- HTML title/text/link extraction and robots decisions.
- Rejection of private-address crawl targets and unsafe redirects.
- End-to-end coordinator-to-shard behavior with local test HTTP servers.

Network-dependent crawling should use local test servers and injected clients;
tests must not depend on third-party websites.

## 13. Known limits and revisit triggers

Revisit the design when one of these becomes true:

- **Index rebuilds take too long or JSONL logs grow too large:** add snapshots,
  compaction, or a real storage/index engine.
- **Crawl queue event history grows without bound:** add safe log compaction,
  archival, and a retention policy for completed tasks.
- **Shard membership changes often:** use consistent hashing and a rebalancing
  protocol; static modulo hashing is not enough.
- **Coordinator availability matters:** replicate coordinator state and choose
  a consensus/leader or stateless coordination design.
- **Services must communicate over an untrusted network:** add TLS, certificate
  verification, service identity, and a deployment-specific authentication
  policy for shard and coordinator calls.
- **Crawl queue throughput becomes a bottleneck:** move to Kafka or another
  durable broker.
- **Multiple coordinators are needed:** move cache and queue state out of one
  process, or use a shared database/service.
- **Search relevance is poor:** evaluate analyzers, stemming, phrase support,
  field-specific scoring, click feedback, and PageRank on a labeled query set.
- **Users expect semantic matches:** add an embedding provider and hybrid
  ranking only after measuring a representative corpus.
- **Crawled sites require strict rate controls:** coordinate per-host permits
  across worker processes and add an operator-visible crawl policy.

The intention is to keep each future change tied to evidence rather than
adopting every component from the references at once.
