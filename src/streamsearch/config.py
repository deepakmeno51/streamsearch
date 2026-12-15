import os

from dotenv import load_dotenv

load_dotenv()

DATABASE_URL = os.getenv("DATABASE_URL", "sqlite:///streamsearch.db")
GROQ_API_KEY = os.getenv("GROQ_API_KEY", "")
GITHUB_TOKEN = os.getenv("GITHUB_TOKEN", "")
EMBEDDER = os.getenv("EMBEDDER", "minilm")  # minilm | hash
RERANKER = os.getenv("RERANKER", "minilm")  # minilm | overlap
RATE_LIMIT_PER_MIN = int(os.getenv("RATE_LIMIT_PER_MIN", "300"))  # per API key, 0 disables
GROQ_MODEL = os.getenv("GROQ_MODEL", "openai/gpt-oss-20b")
CACHE_TTL_SECONDS = float(os.getenv("CACHE_TTL_SECONDS", "60"))  # 0 disables the query cache
OTEL_TRACES = os.getenv("OTEL_TRACES", "")  # "console" prints spans
RERANK_CONCURRENCY = int(os.getenv("RERANK_CONCURRENCY", "2"))  # cross-encoder runs allowed at once
RERANK_WAIT_SECONDS = float(os.getenv("RERANK_WAIT_SECONDS", "2.0"))  # then skip reranking for that request
RERANK_POOL = int(os.getenv("RERANK_POOL", "10"))  # candidates sent to the cross-encoder; lower is faster
RERANK_MAX_CHARS = int(os.getenv("RERANK_MAX_CHARS", "400"))  # text per candidate sent to the cross-encoder

# Pluggable backends. Defaults need nothing but Python; see docs/alternative-stack.md for the others.
BROKER = os.getenv("BROKER", "sqlite")  # sqlite | kafka (Kafka or Redpanda)
KAFKA_BOOTSTRAP = os.getenv("KAFKA_BOOTSTRAP", "localhost:9092")
KAFKA_PREFIX = os.getenv("KAFKA_PREFIX", "streamsearch.")
KAFKA_PARTITIONS = int(os.getenv("KAFKA_PARTITIONS", "3"))
INDEX_BACKEND = os.getenv("INDEX_BACKEND", "sql")  # sql (FTS5 or PostgreSQL tsvector + vectors) | opensearch
OPENSEARCH_URL = os.getenv("OPENSEARCH_URL", "http://localhost:9200")
OPENSEARCH_INDEX = os.getenv("OPENSEARCH_INDEX", "streamsearch")
OPENSEARCH_USER = os.getenv("OPENSEARCH_USER", "")
OPENSEARCH_PASSWORD = os.getenv("OPENSEARCH_PASSWORD", "")
CACHE_BACKEND = os.getenv("CACHE_BACKEND", "memory")  # memory | redis (also used for rate limiting)
REDIS_URL = os.getenv("REDIS_URL", "redis://localhost:6379/0")
