# Distributed Search

A backend-only distributed search engine written in Go. It is an educational,
locally runnable system inspired by the search and distribution ideas in
[Pandiaraj-1/Distributed-Search-Engine](https://github.com/Pandiaraj-1/Distributed-Search-Engine)
and [Devanshusharma2005/distributed-search](https://github.com/Devanshusharma2005/distributed-search).

It currently includes:

- Multiple independently running search shards with persistent document logs.
- A coordinator that partitions writes, fans searches out concurrently, and
  merges BM25-ranked results using corpus-wide statistics.
- Bounded pagination, cache expiry/eviction, cache invalidation, and
  same-query miss coalescing.
- A durable crawler task queue with leases, retries, and duplicate URL
  suppression.
- Authenticated crawler workers with robots rules, per-host delays, response
  limits, redirect checks, and private-network/SSRF protections.
- JSON APIs for search, ingestion, health, shard status, statistics, and
  crawl task submission.
- Optional semantic search using locally hosted Ollama embeddings, cosine
  vector retrieval, and hybrid keyword/semantic ranking.

The design and its alternatives are explained in detail in
[docs/design.md](docs/design.md). A frontend, Docker implementation, external
database, message broker, and cloud deployment are intentionally not included
yet.

## Requirements

- Go 1.24 or newer.
- Optional semantic search: [Ollama](https://ollama.com/) and an embedding
  model such as `all-minilm`.
- For crawling: network access to the public websites you are authorized to
  crawl. No external service is needed to run search and indexing.

## Run a local multi-shard cluster

Open separate PowerShell terminals from the repository root.

### 1. Start two search shards

Terminal 1:

```powershell
go run ./cmd/shard -listen 127.0.0.1:8081 -data data\shard-0.jsonl
```

Terminal 2:

```powershell
go run ./cmd/shard -listen 127.0.0.1:8082 -data data\shard-1.jsonl
```

The append-only JSONL files are the shards' durable source of truth. They are
created on first run and replayed when a shard restarts.

### 2. Start the coordinator

The crawler API is enabled only when a worker token is configured. Generate a
private random token and use the same value for the coordinator and every
worker. The example below is a placeholder, not a production secret.

Terminal 3:

```powershell
$env:CRAWL_WORKER_TOKEN = "replace-with-a-private-token-of-at-least-16-characters"
go run ./cmd/coordinator -listen 127.0.0.1:8080 -shards http://127.0.0.1:8081,http://127.0.0.1:8082
```

The coordinator writes crawl queue events to `data\crawl-queue.jsonl` by
default. Pass `-crawl-queue ""` to disable the queue, or set `-crawl-max-depth`
and `-crawl-max-tasks` to change the crawl bounds.

### Optional: enable semantic and hybrid search

Install and start Ollama, then pull the configured embedding model:

```powershell
ollama pull all-minilm
```

Start the coordinator with Ollama enabled (use these options in place of the
coordinator command above):

```powershell
go run ./cmd/coordinator -listen 127.0.0.1:8080 `
  -shards http://127.0.0.1:8081,http://127.0.0.1:8082 `
  -ollama-url http://127.0.0.1:11434 `
  -embedding-model all-minilm
```

With an embedder configured, the coordinator generates and stores an embedding
when a document is ingested without one. It embeds each semantic or hybrid
query as well. This adds an Ollama call to ingestion and semantic queries;
ordinary `/search` remains keyword-only. Without Ollama configured, keyword
search and caller-supplied vector search continue to work.

Semantic search embeds a text query:

```powershell
curl.exe "http://127.0.0.1:8080/semantic?q=meaning%20based%20search&page=1&size=10"
```

Hybrid search combines keyword and vector result rankings:

```powershell
curl.exe "http://127.0.0.1:8080/hybrid?q=meaning%20based%20search&alpha=0.7"
```

`alpha` is the keyword share (0 to 1); the default is 0.7. Set it to `1` for
keyword-only fusion or `0` for vector-only fusion. Reciprocal-rank fusion
combines the ranked lists without comparing BM25 and cosine scores as if they
shared a scale.

Clients that already have embeddings can bypass Ollama and send a vector:

```powershell
curl.exe -X POST http://127.0.0.1:8080/vector-search `
  -H "Content-Type: application/json" `
  -d '{"vector":[0.12,0.34,0.56],"page":1,"size":10}'
```

Embeddings must have 1-2048 finite, non-zero values. All embedded documents in
a shard, and across the cluster for a query, must use the same dimension. Do
not mix models or model versions unless their vector spaces are compatible;
changing models requires re-embedding the corpus.

### 3. Add documents and search

Add a document through the coordinator; its stable ID determines which shard
stores it:

```powershell
curl.exe -X POST http://127.0.0.1:8080/documents `
  -H "Content-Type: application/json" `
  -d '{"documents":[{"id":"go-search","url":"https://go.dev/","title":"Go","content":"Go is an open source programming language"}]}'
```

Search all configured shards:

```powershell
curl.exe "http://127.0.0.1:8080/search?q=programming%20language&page=1&size=10"
```

The response contains the normalized query, total matching documents, page,
page size, BM25 score, title, URL, and a bounded content snippet. Use
the JSON response field `cache` to distinguish a cache hit.

### 4. Start a crawler worker (optional)

Set the same token in another terminal and start a worker:

```powershell
$env:CRAWL_WORKER_TOKEN = "replace-with-a-private-token-of-at-least-16-characters"
go run ./cmd/crawler-worker -coordinator http://127.0.0.1:8080
```

Submit one or more seed URLs:

```powershell
curl.exe -X POST http://127.0.0.1:8080/crawl `
  -H "Content-Type: application/json" `
  -d '{"urls":["https://example.org/"],"depth":0}'
```

Workers claim leased tasks, fetch permitted pages, extract the title, visible
text, and links, then report the result. The coordinator stores the page and
queues discovered links up to `-crawl-max-depth`.

The crawler is deliberately conservative: only HTTP(S) pages are considered,
robots rules are followed, pages are size-limited, redirects are checked, and
destinations resolving to private or special-purpose IP ranges are refused.
It does not execute JavaScript. Run workers only in a network environment with
appropriate outbound restrictions.

The local APIs use plain HTTP and shards do not authenticate each other.
Defaults bind to loopback. Do not expose coordinator, shard, or worker
endpoints on an untrusted network; use TLS and firewall/service access controls
before running across hosts.

## API reference

### Coordinator

| Method and route | Description |
|---|---|
| `GET /health` | Coordinator health plus configured shard status. Returns 503 if any shard is unavailable. |
| `GET /shards` | Configured shard URLs and current reachability. |
| `GET /stats` | Aggregate document count, cache/search/write counters, and crawl queue counts. |
| `GET /search?q=...&page=1&size=10` | Fan-out search and globally ranked, paginated results. Page size is 1-100; at most 1000 results can be requested in one query. |
| `GET /semantic?q=...&page=1&size=10` | Embed the text query with configured Ollama and return cosine-similarity results. |
| `GET /hybrid?q=...&alpha=0.7&page=1&size=10` | Combine BM25 and vector rankings with reciprocal-rank fusion. |
| `POST /vector-search` | Search with a supplied vector: `{"vector":[0.12,0.34],"page":1,"size":10}`. |
| `POST /documents` | Upsert 1-1000 documents: `{"documents":[{"id":"...","url":"...","title":"...","content":"..."}]}`. |
| `POST /crawl` | Add 1-100 seed URLs: `{"urls":["https://example.org/"],"depth":0}`. |
| `POST /internal/crawl/claim` | Worker-only lease claim. Requires `Authorization: Bearer <token>`. |
| `POST /internal/crawl/complete` | Worker-only page/failure report. Requires the same bearer token. |

### Shard

| Method and route | Description |
|---|---|
| `GET /health` | Shard process health. |
| `GET /stats` | Local document count, weighted token length, and index generation. |
| `GET /vector-stats` | Embedded document count, vector dimensions, and index generation. |
| `GET /query-stats?q=...` | Local document frequencies and generation for the query terms. |
| `POST /documents` | Shard-local document upsert. Normally use the coordinator instead. |
| `POST /search` | Internal BM25 search using the coordinator's corpus-wide statistics. |
| `POST /semantic-search` | Internal exact cosine-similarity search using a supplied vector. |

Malformed input receives a 4xx response. A shard/coordinator dependency failure
is reported explicitly rather than being presented as an empty successful
search response.

## Configuration highlights

```text
cmd/shard:
  -listen        HTTP address (default 127.0.0.1:8081)
  -data          append-only shard log (default data/shard-0.jsonl)

cmd/coordinator:
  -listen          HTTP address (default 127.0.0.1:8080)
  -shards          ordered, comma-separated shard URLs
  -cache-entries   maximum in-memory query cache entries
  -cache-ttl       cache time-to-live
  -request-timeout shard request timeout
  -ollama-url      optional Ollama base URL (empty disables text embedding)
  -embedding-model Ollama embedding model (default all-minilm)
  -embedding-timeout embedding request timeout
  -crawl-queue     durable crawl event log
  -crawl-max-depth maximum discovered-link depth
  -crawl-max-tasks maximum outstanding crawl tasks
  -worker-token    shared worker secret; prefer CRAWL_WORKER_TOKEN env var

cmd/crawler-worker:
  -coordinator   coordinator base URL
  -token         worker secret; prefer CRAWL_WORKER_TOKEN env var
  -user-agent    HTTP User-Agent sent by the crawler
  -host-delay    minimum interval between same-host requests
  -robots-ttl    time to cache robots.txt decisions
  -fetch-timeout per-page request timeout
  -max-bytes     maximum HTML response size
  -poll-interval delay when the task queue is empty
```

Shard ordering and count are part of document placement. Changing either
requires repartitioning/reindexing; this version does not rebalance old data
automatically.

## Development checks

```powershell
go test ./...
go test -race ./...
go vet ./...
```

Tests use local HTTP test servers and temporary files. They do not crawl
third-party websites or require Docker.
