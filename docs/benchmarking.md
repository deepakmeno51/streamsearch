# Benchmarks

All numbers come from one development laptop with no GPU. Locust, the API, both workers and the models shared its
four logical cores, so absolute latencies are pessimistic for a server deployment.

| item | value |
|---|---|
| CPU | Intel Core i5-7200U @ 2.50 GHz (2 cores, 4 threads) |
| RAM | 15.5 GB |
| GPU | none (CPU inference) |
| OS | Linux 7.0 (x86_64), glibc 2.43 |
| Python / SQLite | 3.12.16 / 3.54.1 |
| torch / sentence-transformers | 2.15.0 (CPU) / 6.3.0 |
| fastapi / uvicorn / locust | 0.167.0 / 0.56.0 / 2.48.0 |
| Real evaluation corpus | 1,527 documents (GitHub issues and PRs, RSS items) |

Regenerate with `python scripts/collect_env.py` (saved to `benchmarks/results/environment.md`).

## Method
- **Load test:** Locust, 1 to 3 s think time, mix of 60% hybrid, 20% hybrid with rerank, 10% keyword, 10% semantic.
  Queries are drawn from a fixed list of 30 with a Zipf-like weighting (`benchmarks/locustfile.py`, seed 7).
- **Data:** about 21,000 synthetic documents (`scripts/seed_data.py`), a different tenant from the evaluation corpus.
- **Retrieval quality:** 120 LLM-drafted queries over real GitHub issues and RSS items, one labelled document per query
  (known-item evaluation). Other relevant documents are unlabelled, so Precision@10 cannot exceed 0.1 and is not
  informative. Differences under about 0.02 are within noise.
- **Reproduce:** `docs/RUNBOOK.md` and `benchmarks/run_load.sh`. Raw Locust CSVs and evaluation JSON are in `benchmarks/results/`.

## Load test (cache sweep)
| Users | Cache | Requests | Failures | req/s | p50 ms | p95 ms | p99 ms |
|---:|---|---:|---:|---:|---:|---:|---:|
| 10 | off | 246 | 0 | 4.1 | 230 | 1300 | 1800 |
| 10 | on | 283 | 0 | 4.8 | 39 | 590 | 1100 |
| 100 | off | 1832 | 0 | 15.2 | 4100 | 7000 | 10000 |
| 100 | on | 5687 | 0 | 47.4 | 29 | 280 | 1300 |

These runs used the reranker as it was before tuning (30 candidates, full text). At 100 users with the cache on,
per-mode p95/p99 were: hybrid 260/430 ms, keyword 220/360, semantic 260/400, hybrid with rerank 1300/3100.
Without the cache the server saturates near 15 requests per second, so latency is queueing delay.
The cache-on rows benefit from the load test's 30 repeated queries; the cache hit rate was not recorded, so treat them
as a best case and the cache-off rows as the cost of a cold search.

### What the load test found
The first 100-user run failed half its requests (86 of 172) with a 33 s median. Cause: SQLAlchemy's default pool
(5 + 10 connections) was smaller than the API's 40 worker threads, so requests waited 30 s for a connection and failed.
Fixes: a 64-connection pool, SQLite WAL mode with a busy timeout, and a cap of two concurrent cross-encoder runs with a
2 s wait before falling back to RRF order. The same test then completed with zero failures. The fixes are in `db.py` and `hybrid.py`.

## Retrieval quality
| config | Recall@10 | MRR | nDCG@10 | p50 ms | p95 ms |
|---|---:|---:|---:|---:|---:|
| BM25 | 0.908 | 0.729 | 0.774 | 26 | 64 |
| vector | 0.933 | 0.717 | 0.769 | 34 | 73 |
| hybrid (RRF) | 0.950 | 0.804 | 0.840 | 97 | 142 |
| hybrid + recency 0.2 | 0.950 | 0.795 | 0.834 | 114 | 185 |

Hybrid beats either method alone. Recency did not help on these queries, which carry no freshness intent, so it stays off by default.

### Reranker trade-off
| candidates, characters each | Recall@10 | MRR | nDCG@10 | p50 ms | p95 ms |
|---|---:|---:|---:|---:|---:|
| none (hybrid) | 0.950 | 0.804 | 0.840 | 97 | 142 |
| 10, 200 | 0.950 | 0.808 | 0.842 | 381 | 574 |
| **10, 400 (default)** | 0.950 | 0.878 | 0.896 | 519 | 841 |
| 20, 1000 | 0.975 | 0.916 | 0.930 | 2418 | 3769 |
| 20, full text | 0.983 | 0.909 | 0.928 | 3055 | 4388 |

Cross-encoder cost scales with the tokens it reads. The default keeps about two thirds of the best MRR gain at about a fifth of the latency, and reranking stays opt-in per request.

## Reliability checks
| Check | Result |
|---|---|
| Event-to-searchable latency, 20 sequential documents | p50 0.59 s, p95 1.10 s |
| Recovery demo (indexer stopped, duplicates sent, restart, replay from offset 0) | 13 of 13 pass |
| Fault-injection tests | 8 of 8 pass |
| Full test suite | 116 pass (SQLite and PostgreSQL) |
| Tenant isolation and revocation demo (`scripts/demo_permissions.py`) | 8 of 8 pass |

## Against the original targets
| Target | Result |
|---|---|
| Search p95 under 500 ms | Met for hybrid without rerank (142 ms sequential; 280 ms at 100 users with cache). Not met with cache off at 100 users (7 s) or with rerank (841 ms) |
| Search p99 under 1 s | Met per mode for hybrid, keyword and semantic with cache (at most 430 ms). Not met overall (1.3 s) because of rerank requests |
| Event-to-searchable p95 under 10 s | Met: p50 0.59 s, p95 1.10 s, max 1.10 s over 20 documents ingested one at a time (`scripts/measure_freshness.py`). The first event after an indexer start took 14.6 s while the embedding model loaded, so warm the indexer before relying on this |
| Idempotent duplicate processing | Met (tests, recovery demo) |
| Zero permission violations | None found by the security suite or the demo |
| Graceful degradation | Met where supported (see architecture) |
| Automated Recall@10, MRR, nDCG@10 | Met (`scripts/run_eval.py`) |
| Replay after consumer interruption | Met |
| 100-user load test | Run, zero failures; cache off is saturated |
| 100,000 indexed documents | Not met: about 21,000 synthetic plus the real corpus |
