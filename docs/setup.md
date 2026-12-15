# Setup

No Docker, database server or admin rights needed. Python 3.12 and `uv` (or pip) are enough.

```bash
uv venv --python 3.12 && source .venv/bin/activate
uv pip install torch --index-url https://download.pytorch.org/whl/cpu
uv pip install -e ".[dev,ml,agent,obs,bench,connectors]"
pytest                                   # 116 tests, offline
```
Run everything from the project folder: `DATABASE_URL` defaults to a relative SQLite file.

## Run
```bash
python -m streamsearch.admin create-tenant demo "Demo" you@example.com     # prints an API key once
uvicorn streamsearch.api.main:create_app --factory                           # terminal 1
python -m streamsearch.workers.processor                                     # terminal 2
python -m streamsearch.workers.indexer                                       # terminal 3 (first run downloads the model)
export STREAMSEARCH_API_KEY=ss_...
python scripts/generate_events.py 200 $STREAMSEARCH_API_KEY                  # synthetic events
python scripts/search.py "connection pool" --rerank
```
Offline mode without model downloads: `EMBEDDER=hash RERANKER=overlap`, set on both the API and the indexer.

## Real data, evaluation, demos
See `docs/RUNBOOK.md` and `docs/demo-script.md`.

## Common problems
| Symptom | Cause |
|---|---|
| `401 invalid credentials` | Key mistyped or still a placeholder; check with `echo ${KEY:0:12}` |
| Many 500s under load | Old code without the connection pool fix; check `grep -c pool_size=64 src/streamsearch/db.py` |
| `ConnectionRefused` during a load test | API stopped; raise `ulimit -n 4096` and log with `tee api.log` |
| Search empty right after ingest | Workers not running or lag above 0; check `/api/v1/ingest/status` |
| Semantic results look random | API and indexer use different `EMBEDDER` values |
| `uvicorn: command not found` | Virtual environment not activated in that terminal |
