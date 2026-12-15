# Week 7 runbook

Terminals: **T1** API, **T2** processor, **T3** indexer, **T4** work. Every terminal starts with
`cd ~/Music/streamsearch && source .venv/bin/activate`.

## 0. Install (T4, once)
```bash
cd ~/Music/week7                                  # extracted folder that contains src/, scripts/, tests/, docs/
cp -r src scripts tests docs pyproject.toml README.md ~/Music/streamsearch/
cd ~/Music/streamsearch && source .venv/bin/activate
uv pip install -e ".[dev,ml,agent,obs,bench,connectors]"
pytest                                            # expect 116 passed
```

## 1. Start the stack
```bash
# T2
python -m streamsearch.workers.processor
# T3
python -m streamsearch.workers.indexer
# T1  (cache off so evaluation latency is honest)
ulimit -n 4096
RATE_LIMIT_PER_MIN=0 CACHE_TTL_SECONDS=0 uvicorn streamsearch.api.main:create_app --factory 2>&1 | tee api.log
```

## 2. Real data in its own tenant (T4)
```bash
python -m streamsearch.admin create-tenant realdata "Real Data" real@example.com     # prints an API key, copy it
export REAL_KEY=ss_...paste...
# optional if GitHub rate-limits you (create a token with no scopes at github.com/settings/tokens):
read -s GITHUB_TOKEN; export GITHUB_TOKEN
python scripts/ingest_sources.py --key $REAL_KEY --max-pages 3 \
  --github brettwooldridge/HikariCP pgbouncer/pgbouncer sqlalchemy/sqlalchemy psycopg/psycopg encode/httpx \
  --rss "https://hnrss.org/newest?q=postgresql" "https://github.blog/feed/"
```
Wait for the workers to finish embedding (exits by itself and prints READY):
```bash
until curl -s -H "Authorization: Bearer $REAL_KEY" localhost:8000/api/v1/ingest/status | python -c "import sys,json; d=json.load(sys.stdin); l=d['consumer_lag']; print(l, d['searchable_documents'], 'searchable'); sys.exit(0 if l['indexer']==0 and l['processor']==0 else 1)"; do sleep 20; done; echo READY
```

## 3. Golden queries (T4)
```bash
read -s GROQ_API_KEY; export GROQ_API_KEY
export GROQ_MODEL=openai/gpt-oss-20b
python scripts/build_golden.py --n 60 --per-doc 2          # about 3 minutes (free-tier pacing)
head -c 1500 benchmarks/golden_queries.json                 # read some; delete queries that are bad or ambiguous
```

## 4. Evaluate retrieval (T4)
```bash
python scripts/search.py "warm up" --rerank > /dev/null     # loads models first
python scripts/run_eval.py --key $REAL_KEY --label real_v1
```
Saves `benchmarks/results/eval_real_v1.md` and `.json`.

## 5. Fault-injection tests (T4)
```bash
pytest tests/test_faults.py -v
```

## 6. Recovery demo (T4, against the older tenant_001 so the eval corpus stays clean)
```bash
python scripts/demo_recovery.py --key ss_YOUR_TENANT_001_KEY
```
It pauses twice: stop the indexer in T3 (Ctrl+C), then start it again; for the replay step stop it and run
`python -m streamsearch.workers.indexer --replay-from 0`, then restart it normally.

## 7. Keep the evidence
```bash
git add benchmarks/results docs && git commit -m "week 7 evaluation and recovery results"
```

## 8. Week 8 additions (T4)
```bash
python scripts/collect_env.py                                  # hardware + versions -> benchmarks/results/environment.md
python scripts/measure_freshness.py --key $REAL_KEY --n 20     # event-to-searchable latency -> benchmarks/results/freshness.md
python scripts/demo_permissions.py                             # tenant isolation + revocation, 8 checks
python scripts/mcp_demo.py "connection pool"                   # MCP client talking to the MCP server (needs STREAMSEARCH_API_KEY)
GROQ_API_KEY=... python scripts/ask.py "latest PostgreSQL pooling problems?"
```
