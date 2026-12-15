# Demo video script (about 8 to 10 minutes)

Layout: one window with four terminals (API, processor, indexer, work) plus a browser tab on `/dashboard`.
Record with your OS screen recorder (GNOME: Ctrl+Alt+Shift+R). Before recording: stack running, real data ingested,
`python scripts/search.py "warm up" --rerank > /dev/null` run once so models are loaded.
Start the API as `RERANK_POOL=10 RERANK_MAX_CHARS=400 RATE_LIMIT_PER_MIN=0 CACHE_TTL_SECONDS=0 uvicorn ...` for demos 1 to 6.

| # | Time | Show | Command | Say |
|---|---|---|---|---|
| 0 | 0:30 | Architecture | open `docs/architecture.md` (diagram) | "Events in, two workers, one index, one permission model, four ways to query it." |
| 1 | 1:30 | Live ingestion | `python scripts/ingest_sources.py --key $REAL_KEY --github pgbouncer/pgbouncer --max-pages 1`, then the indexer and processor terminals scrolling, then `curl -s -H "Authorization: Bearer $REAL_KEY" localhost:8000/api/v1/ingest/status` | "Real issues arrive, get processed and indexed asynchronously; lag returns to zero." |
| 2 | 1:30 | Retrieval quality | `cat benchmarks/results/eval_real_v1.md`, then `python scripts/search.py "why do my connections never come back?" --mode keyword`, `--mode semantic`, default hybrid, `--rerank` | "BM25 misses paraphrases, vectors miss exact terms, hybrid gets both, reranking improves the order at a latency cost." |
| 3 | 1:00 | Real-time updates | `python scripts/measure_freshness.py --key $REAL_KEY --n 5` | "Version 2 replaces version 1, and the old text disappears. This is event-to-searchable latency." |
| 4 | 1:30 | Permissions | `python scripts/demo_permissions.py` | "Two tenants cannot see each other. Restricting a document removes access on the very next request." |
| 5 | 1:30 | Fault tolerance | `python scripts/demo_recovery.py --key $DEMO_KEY` (stop and start the indexer when asked); then `pytest tests/test_faults.py -q` | "Stop the worker, keep ingesting, restart: nothing lost, nothing duplicated, replay changes nothing." |
| 6 | 1:00 | AI integration | `python scripts/mcp_demo.py "connection pool"`, then `GROQ_API_KEY=... python scripts/ask.py "What are the latest PostgreSQL connection pooling problems?"` | "The same permission-checked search serves an MCP client and a tool-calling agent. The LLM cannot reach the index directly." |
| 7 | 1:30 | Performance | restart API with `RATE_LIMIT_PER_MIN=0` (cache on); `bash benchmarks/run_load.sh 100 1m demo100`; show the dashboard and `curl localhost:8000/metrics \| grep ss_search` | "100 users, no failures. With the cache off the server saturates; I found and fixed a connection-pool bug this way." |

Close (0:30): `docs/benchmarking.md` scoreboard, including the targets that were not met and why.

Tips: keep the real API keys off screen (use `$REAL_KEY` variables, never `cat` the key), trim waits in the editor,
and say what is simulated: the data in demos 4 and 5 is synthetic, the data in demos 1 to 3 is real.
