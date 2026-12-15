# Alternative stack: PostgreSQL, Kafka or Redpanda, OpenSearch, Redis, Docker

The default build runs on SQLite with nothing to install. Each of the four services below is a switch, set by
environment variables, and each can be used alone or together.

## What was verified, and how
| Piece | Implemented | Verified against |
|---|---|---|
| PostgreSQL (metadata, event log, full-text search, vectors) | yes | **A real PostgreSQL server.** The complete suite (116 tests) passes on it |
| Redis (query cache, rate limiter) | yes | **A real Redis 7 server**, plus fakeredis |
| Kafka / Redpanda (event transport) | yes | An in-memory fake of the `confluent-kafka` API only. **Never run against a real broker** |
| OpenSearch (BM25 and k-NN) | yes | An in-memory fake of the `opensearch-py` calls only. **Never run against a real cluster** |
| `deploy/alt-stack/compose.yaml`, Grafana dashboard | files | Parsed as YAML and JSON. **Never started** |

The fakes check our logic and the request bodies we build. They cannot catch a mismatch with the real services, so
expect to fix small things on the first real run of Kafka, OpenSearch and the compose file.

## Switches
| Variable | Values | Effect |
|---|---|---|
| `DATABASE_URL` | `sqlite:///file.db` (default), `postgresql://user:pass@host:5432/db` | Metadata, auth, ACLs, audit, and the built-in index |
| `BROKER` | `sqlite` (default), `kafka` | Event transport. Kafka also needs `KAFKA_BOOTSTRAP`, optional `KAFKA_PREFIX`, `KAFKA_PARTITIONS` |
| `INDEX_BACKEND` | `sql` (default), `opensearch` | Where keyword and vector search run. Needs `OPENSEARCH_URL`, optional `OPENSEARCH_INDEX`, `OPENSEARCH_USER`, `OPENSEARCH_PASSWORD` |
| `CACHE_BACKEND` | `memory` (default), `redis` | Query cache and rate limiter. Needs `REDIS_URL` |

Install the clients you need: `uv pip install -e ".[postgres,kafka,opensearch,redis]"`. Set the same variables on the API,
the processor and the indexer.

## One command, everything: `deploy/alt-stack`
```bash
cd deploy/alt-stack
docker compose up --build
docker compose exec api python -m streamsearch.admin create-tenant demo "Demo" you@example.com
```
Starts PostgreSQL, Redpanda, OpenSearch, Redis, the three StreamSearch processes, Prometheus (`:9090`) and Grafana (`:3000`,
dashboard "StreamSearch overview", anonymous admin for local use only). Allow about 6 GB of RAM.

## What changes with each backend
**PostgreSQL.** Full-text search uses a stored `tsvector` with a GIN index and `ts_rank_cd`. That is not BM25: PostgreSQL
ranking ignores inverse document frequency, so keyword quality can differ from the SQLite build. Re-run
`scripts/run_eval.py` before trusting the numbers in `docs/benchmarking.md` on this backend. Vectors stay in the database as
binary columns and are searched in memory, as before. All three processes may start together: schema creation takes an
advisory lock.

**Kafka or Redpanda.** Topics are created on start (`<prefix>raw-events` and the rest), keyed by document id so one document's
events stay ordered. Delivery is at-least-once: events are produced before the database commit and offsets are committed after
it, and the consumers skip anything whose version they have already applied. Unlike the SQLite log, a Kafka offset commit is
not in the same transaction as the effects, so a crash can redeliver one message, which then changes nothing.
`--replay-from` accepts only `0`, and the group's workers must be stopped first. The status endpoint cannot report
per-tenant topic counts, so `topics` is empty, while lag still works.

**OpenSearch.** One index holds text and an HNSW vector field (lucene engine, cosine). Keyword search uses real BM25
(`multi_match` on title and content, title boosted). Hybrid fusion, reranking and authorisation stay in the application:
OpenSearch returns tenant-filtered candidates, then the database drops anything the caller may not see, widening the window
until enough remain. Searchability follows an index refresh after every indexer batch. The built-in index tables are unused
in this mode.

**Redis.** Cache entries are JSON with a TTL; keys already contain the tenant, permission scope and data generation, so
changes invalidate them without Redis involvement. The rate limiter is a sliding window in a sorted set. If Redis is down the
cache is bypassed and the limiter lets requests through (documented fail-open, unlike the database, which fails closed).

## Moving data between backends
Nothing is migrated. Start the new stack empty, run the connectors again, or replay: `python -m streamsearch.workers.indexer
--replay-from 0` rebuilds the search index from the event log.

## Running the tests against each
```bash
pytest -q                                      # SQLite, fakes for Kafka/OpenSearch, fakeredis, real Redis if installed
TEST_BACKEND=postgres pytest -q                # whole suite on PostgreSQL (uses pgserver, or TEST_PG_ADMIN_URL)
```
`uv pip install -e ".[pgtest]"` provides the embedded PostgreSQL. CI runs both.
