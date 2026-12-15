# Deployment

## Supported: one machine, three processes
API, processor and indexer share one SQLite database in WAL mode. This is what every benchmark in this repository used.
Start them as in `docs/setup.md`, behind a reverse proxy that terminates TLS if the API is reachable from outside.

## Docker (untested)
`Dockerfile` and `compose.yaml` package the same three processes with a shared volume. They were written without access
to Docker and have not been built or run. Expect to fix small problems. SQLite over a shared volume works on a single
host only.

## Limits to know before relying on it
- One node. SQLite allows one writer, so ingest and indexing throughput is bounded by it.
- Running several API processes works, but the query cache and the rate limiter are per process.
- Vector search scores every vector of a tenant in memory (about 150 MB per 100,000 documents at 384 dimensions).
- Model inference is CPU only.
- `/metrics` and `/dashboard` are unauthenticated.

## Scaling path
The storage layers are switchable: PostgreSQL, a Kafka-compatible broker, OpenSearch and Redis are implemented behind
the same API. See [alternative-stack.md](alternative-stack.md) and `deploy/alt-stack/compose.yaml`.
