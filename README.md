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
- A non-root Docker image, persistent Docker Compose stack, and Kubernetes
  manifests for two stateful shards, one coordinator, and one crawler worker.

The design and its alternatives are explained in detail in
[docs/design.md](docs/design.md). A frontend, external database, message
broker, and production cloud deployment remain future work.

## Requirements

- Go 1.24 or newer.
- Optional container deployment: Docker with the Compose plugin.
- Optional Kubernetes deployment: `kubectl` and a cluster with a default
  dynamic `StorageClass` (or manually provisioned persistent volumes).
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

## Run with Docker Compose

The Compose stack builds one small, non-root image and runs two persistent
shards, the coordinator, and one crawler worker. Only the coordinator is
published to the host, bound to loopback; shard ports remain internal to the
Compose network. Create a private worker token in PowerShell, then start the
stack:

```powershell
$tokenBytes = New-Object byte[] 32
$rng = [Security.Cryptography.RandomNumberGenerator]::Create()
$rng.GetBytes($tokenBytes)
$rng.Dispose()
$env:CRAWL_WORKER_TOKEN = [BitConverter]::ToString($tokenBytes).Replace("-", "").ToLowerInvariant()
docker compose up --build -d
docker compose ps
curl.exe "http://127.0.0.1:8080/health"
```

Container data is kept in named volumes across restarts. `docker compose down`
stops and removes containers but keeps the volumes. Only use
`docker compose down -v` when you intentionally want to delete indexed data,
the crawl queue, and any local Ollama model data.
Compose starts dependent containers in order but does not wait for shard
readiness, so `/health` can briefly return unavailable while the shards start.

Semantic search can use an Ollama container in the optional `semantic` profile.
Set the endpoint/model before starting that profile, then download the model:

```powershell
$env:OLLAMA_URL = "http://ollama:11434"
$env:EMBEDDING_MODEL = "all-minilm"
docker compose --profile semantic up --build -d
docker compose --profile semantic exec ollama ollama pull all-minilm
```

The model download must finish before embedding-based ingestion or semantic
queries will work. Without the profile and `OLLAMA_URL`, BM25 and caller-
supplied vector search remain available.

## Deploy to Kubernetes

The [k8s/](k8s/) Kustomize base deploys a two-replica shard `StatefulSet` with
one persistent volume per shard, a single coordinator with a persistent crawl
queue, and one crawler worker. It uses a headless service for stable shard
addresses and cluster-internal `ClusterIP` services; it does not create an
Ingress, TLS configuration, or public shard endpoint.

Build the image and make it available to your cluster. For Docker Desktop, build
it locally; for `kind` or `minikube`, load the image into that cluster:

```powershell
docker build -t distributed-search:local .
kind load docker-image distributed-search:local
# Or, instead: minikube image load distributed-search:local
```

For a remote cluster, push the image to a registry the cluster can access and
replace `distributed-search:local` in the Kubernetes manifests with that
registry image and tag.

Create the namespace and worker credential before applying the workloads:

```powershell
kubectl apply -f k8s/namespace.yaml
$tokenBytes = New-Object byte[] 32
$rng = [Security.Cryptography.RandomNumberGenerator]::Create()
$rng.GetBytes($tokenBytes)
$rng.Dispose()
$env:CRAWL_WORKER_TOKEN = [BitConverter]::ToString($tokenBytes).Replace("-", "").ToLowerInvariant()
kubectl create secret generic crawl-worker-auth `
  --namespace distributed-search `
  --from-literal="token=$env:CRAWL_WORKER_TOKEN"
kubectl apply -k k8s
kubectl get pods,services,pvc --namespace distributed-search
```

The token is not stored in the repository. Kubernetes Secrets are base64-
encoded, not automatically encrypted; configure encryption at rest and limit
RBAC access in a real cluster. The manifests expect a default StorageClass for
the shard and coordinator PVCs. If your cluster has no default, set
`storageClassName` in the PVC templates to a class available in your cluster.

Access the coordinator locally using port-forwarding:

```powershell
kubectl port-forward --namespace distributed-search service/coordinator 8080:8080
```

Then send requests to `http://127.0.0.1:8080`. To use an external or separately
deployed Ollama service, set `OLLAMA_URL` in the `coordinator-config`
ConfigMap, verify `EMBEDDING_MODEL`, and restart the coordinator deployment.

The shard count and order in the coordinator arguments must match the StatefulSet
ordinals. Do not scale or rename the StatefulSet without reindexing: this
prototype uses fixed hash partitioning and does not rebalance documents.
Keep the coordinator at one replica because its cache and crawl queue are not
shared between replicas. Keep the crawler at one replica unless you account
for the fact that per-host crawl delays are local to each worker process.
Resource requests and limits in these manifests are starting values; size them
for your corpus and query load.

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
