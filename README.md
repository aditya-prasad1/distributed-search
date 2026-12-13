# Distributed Search

A backend distributed search engine written in Go. It combines lexical and
semantic retrieval with a small coordinator, persistent search shards, and
optional web crawling.

## Features and implementation

- **Distributed BM25 search:** the coordinator routes documents to shards,
  fans out queries, and merges results using corpus-wide ranking statistics.
- **Semantic and vector search:** optional Ollama embeddings, cosine-similarity
  retrieval, and hybrid ranking with reciprocal-rank fusion.
- **Web crawling:** durable queued tasks, leases and retries, robots rules,
  request limits, redirect checks, and private-network protections.
- **Persistent indexing:** append-only JSONL shard data and a durable crawl
  queue; indexes are rebuilt when services restart.
- **Operations:** bounded result pagination, query caching, health and
  statistics APIs, and authenticated crawler workers.
- **Deployments:** non-root Docker image, Docker Compose stack, and Kubernetes
  manifests with persistent shard and coordinator storage.

For design decisions and trade-offs, see [docs/design.md](docs/design.md).

## Quick start: Docker Compose

Requires Docker with the Compose plugin. From the repository root, generate a
private worker token and start the two-shard stack:

```powershell
$env:CRAWL_WORKER_TOKEN = [guid]::NewGuid().ToString("N")
docker compose up --build -d
```

Add a document and search:

```powershell
curl.exe -X POST http://127.0.0.1:8080/documents `
  -H "Content-Type: application/json" `
  -d '{"documents":[{"id":"go-search","title":"Go","content":"Go is a programming language"}]}'

curl.exe "http://127.0.0.1:8080/search?q=programming%20language&page=1&size=10"
```

Compose publishes only the coordinator on `127.0.0.1:8080`; shard APIs stay on
the private container network. Named volumes preserve indexed data and the
crawl queue. `docker compose down` keeps them; `docker compose down -v`
deletes them.

## Semantic search (optional)

The Compose stack can run Ollama in its `semantic` profile. Set its endpoint
and model before starting the profile, then pull the model:

```powershell
$env:OLLAMA_URL = "http://ollama:11434"
$env:EMBEDDING_MODEL = "all-minilm"
docker compose --profile semantic up --build -d
docker compose --profile semantic exec ollama ollama pull all-minilm
```

With Ollama enabled, ingestion generates embeddings for documents without a
supplied vector. Use `GET /semantic?q=...` for semantic text search,
`POST /vector-search` for a caller-supplied vector, or `GET /hybrid?q=...` for
combined ranking. Hybrid `alpha` is the keyword weight (0-1; default `0.7`).
Without Ollama, BM25 and caller-supplied vectors remain available.

Vectors must contain 1-2048 finite, non-zero values. All vectors in a shard
and across queried shards must have compatible dimensions. Changing embedding
models requires re-embedding the corpus.

## Kubernetes

Requires `kubectl`, a cluster, and a default dynamic `StorageClass`. The
[k8s/](k8s/) Kustomize base deploys two persistent shard replicas, one
coordinator, and one crawler worker. For a local cluster, build and load the
image first:

```powershell
docker build -t distributed-search:local .
kind load docker-image distributed-search:local
# Alternatively: minikube image load distributed-search:local
```

Create the namespace and worker secret, then apply the manifests:

```powershell
kubectl apply -f k8s/namespace.yaml
$env:CRAWL_WORKER_TOKEN = [guid]::NewGuid().ToString("N")
kubectl create secret generic crawl-worker-auth `
  --namespace distributed-search `
  --from-literal="token=$env:CRAWL_WORKER_TOKEN"
kubectl apply -k k8s
kubectl get pods,services,pvc --namespace distributed-search
kubectl port-forward --namespace distributed-search service/coordinator 8080:8080
```

The coordinator is available at `http://127.0.0.1:8080`. For a remote
cluster, publish the image to a registry and update the image references in
the Kubernetes manifests. The manifests do not configure Ingress or TLS;
do not expose the plain-HTTP APIs to untrusted networks.

Shard count and ordering are fixed by the coordinator configuration. Do not
scale or rename shards without reindexing. Keep the coordinator and crawler
worker at one replica: queue/cache state is local, and crawl delays are not
shared between workers. Kubernetes Secrets are base64-encoded; configure
encryption at rest and restrict RBAC access for production.

## API overview

| Route | Purpose |
|---|---|
| `GET /search?q=...` | Distributed BM25 search |
| `GET /semantic?q=...` | Text-to-vector semantic search (Ollama required) |
| `POST /vector-search` | Search with a supplied vector |
| `GET /hybrid?q=...&alpha=0.7` | Keyword and semantic rank fusion |
| `POST /documents` | Add or update documents |
| `POST /crawl` | Queue seed URLs |
| `GET /health`, `GET /stats` | Service health and statistics |

## Development

Requires Go 1.24 or newer:

```powershell
go test ./...
go test -race ./...
go vet ./...
```

## Credits

The project’s design and feature exploration were informed by these
distributed-search references:

- [Pandiaraj-1/Distributed-Search-Engine](https://github.com/Pandiaraj-1/Distributed-Search-Engine)
- [Devanshusharma2005/distributed-search](https://github.com/Devanshusharma2005/distributed-search)

This repository is an independent Go implementation.
