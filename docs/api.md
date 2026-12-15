# API

Base path `/api/v1`. Every endpoint except `/health`, `/metrics` and `/dashboard` needs `Authorization: Bearer <key>`.
Roles rank viewer < editor < admin < owner; an endpoint needs at least the role shown.

| Method | Path | Role | Purpose |
|---|---|---|---|
| GET | /health | none | Liveness |
| GET | /metrics | none | Prometheus metrics (counters only; do not expose publicly) |
| GET | /dashboard | page open, data needs admin | Latency, cache, lag |
| POST | /sources | editor | Register a source |
| GET | /sources | viewer | List own tenant's sources |
| POST | /ingest/events | editor | Submit events; tenant comes from the key |
| GET | /ingest/status | admin | Topic counts, lag, searchable count (tenant scoped) |
| GET | /ingest/jobs/{offset} | admin | Processing outcome of one event |
| POST | /search | viewer | Hybrid, keyword or semantic search |
| POST | /search/keyword, /search/semantic | viewer | Same, mode forced |
| GET | /documents/{id} | viewer | One authorised document; 404 for missing or forbidden |
| GET | /documents/{id}/permissions | admin | ACL rows |
| POST | /permissions | admin | Grant `tenant:`, `user:` or `group:` access |
| DELETE | /permissions/{id} | admin | Revoke; deleting the tenant-wide row restricts the document |
| POST | /users | admin | Create a member and an API key (owners only create owners) |
| POST | /groups/{name}/members | admin | Add a user to a group |
| DELETE | /keys/{id} | admin | Revoke a key |
| GET | /audit | admin | Recent audit events |
| GET | /ops/summary | admin | Latency percentiles, cache, indexing latency |

Not implemented from the original spec: PATCH and DELETE on sources, the GitHub webhook receiver, document version
history, `/ready`.

## Search request
```json
{"query": "connection pool exhaustion", "retrieval_mode": "hybrid", "top_k": 10,
 "filters": {"source": ["github"], "date_from": "2026-12-01", "date_to": null},
 "rerank": false, "recency_weight": 0.0}
```
`top_k` 1 to 50, `recency_weight` 0 to 0.5.

## Search response
```json
{"query": "...", "retrieval_mode": "hybrid",
 "results": [{"document_id": "...", "title": "...", "source": "github", "url": "...", "snippet": "...",
              "score": 0.92, "source_updated_at": "...", "signals": {"rrf": 0.03, "rerank": null, "recency": 0.8}}],
 "metadata": {"total_candidates": 48, "returned_results": 10, "retrieval_latency_ms": 97.1, "cache_hit": false,
              "timings_ms": {"bm25": 10, "vector": 30, "embed": 8, "fuse": 5, "total": 60},
              "reranking_enabled": false, "degraded": []}}
```
`signals` appears in hybrid mode. `degraded` lists fallbacks that were used; degraded responses are never cached.

## Python SDK
```python
from streamsearch.sdk import StreamSearch
client = StreamSearch(api_key="ss_...", base_url="http://localhost:8000")
for result in client.search("connection pool exhaustion", rerank=True, top_k=5):
    print(result.title, result.url)
```

## MCP tools
`search_documents`, `get_document`, `get_source_status`, `search_latest_updates`. Each calls the REST API through the SDK
with the configured key (`STREAMSEARCH_API_KEY`, `STREAMSEARCH_URL`), so permissions apply unchanged.
Run `python -m streamsearch.mcp_server`, or see `scripts/mcp_demo.py` for a client.
