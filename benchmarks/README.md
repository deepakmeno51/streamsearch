# Benchmarks

- `locustfile.py`, `run_load.sh`: load profile (see `docs/benchmarking.md`).
- `golden_queries.json`: 120 LLM-drafted queries over real GitHub and RSS documents, one labelled answer each.
- `results/`: raw Locust CSVs, evaluation tables (`eval_*.md/json`), `environment.md`, `freshness.md`.
- `corpus.jsonl` (not committed, third-party text): rebuild with `scripts/ingest_sources.py`.
