"""STREAMSEARCH_API_KEY=ss_... python scripts/search.py "connection pool" [--mode hybrid|keyword|semantic]
[--rerank] [--recency 0.2] [--source github] [--from 2026-12-01] [--to 2026-12-31]"""
import argparse
import os

from streamsearch.sdk import StreamSearch

parser = argparse.ArgumentParser()
parser.add_argument("query")
parser.add_argument("--mode", default="hybrid")
parser.add_argument("--top-k", type=int, default=5)
parser.add_argument("--rerank", action="store_true")
parser.add_argument("--recency", type=float, default=0.0)
parser.add_argument("--source", action="append")
parser.add_argument("--from", dest="date_from")
parser.add_argument("--to", dest="date_to")
a = parser.parse_args()

client = StreamSearch(os.environ["STREAMSEARCH_API_KEY"], os.getenv("STREAMSEARCH_URL", "http://localhost:8000"))
response = client.search(a.query, a.mode, a.top_k, a.source, a.date_from, a.date_to, a.rerank, a.recency)
for r in response:
    print(f"{r.score:.3f}  {r.source:<14} {r.title}  |  {r.snippet}")
print(response.metadata)
