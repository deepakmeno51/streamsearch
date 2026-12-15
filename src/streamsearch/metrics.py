from prometheus_client import Counter, Gauge, Histogram

_LAT = (0.005, 0.01, 0.025, 0.05, 0.1, 0.25, 0.5, 1, 2.5, 5, 10, 30)

HTTP_REQUESTS = Counter("ss_http_requests_total", "HTTP requests", ["endpoint", "status"])
HTTP_SECONDS = Histogram("ss_http_request_seconds", "HTTP request latency", ["endpoint"], buckets=_LAT)
CACHE = Counter("ss_search_cache_total", "Query cache lookups", ["result"])
STAGE_SECONDS = Histogram("ss_search_stage_seconds", "Search stage latency", ["stage"], buckets=_LAT)
DEGRADED = Counter("ss_search_degraded_total", "Searches served in degraded mode", ["reason"])

EVENTS = Counter("ss_worker_events_total", "Events handled by workers", ["worker", "status"])
RETRIES = Counter("ss_worker_retries_total", "Worker retries", ["worker"])
DEAD_LETTERS = Counter("ss_dead_letters_total", "Events sent to dead-letter-events", ["worker"])
LAG = Gauge("ss_consumer_lag", "Unprocessed events per consumer group", ["group"])
EMBED_SECONDS = Histogram("ss_embedding_batch_seconds", "Embedding batch latency", buckets=_LAT)
INDEX_LATENCY = Histogram("ss_indexing_latency_seconds", "received_at to searchable",
                          buckets=(0.5, 1, 2, 5, 10, 30, 60, 120, 300))
