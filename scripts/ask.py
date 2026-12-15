"""STREAMSEARCH_API_KEY=ss_... GROQ_API_KEY=gsk_... python scripts/ask.py "latest PostgreSQL pooling problems?" """
import os
import sys

from streamsearch.agent import build_llm, research
from streamsearch.sdk import StreamSearch

client = StreamSearch(os.environ["STREAMSEARCH_API_KEY"], os.getenv("STREAMSEARCH_URL", "http://localhost:8000"))
out = research(client, build_llm(), sys.argv[1])
print(out["answer"] or "(no generated answer)", "\n")
for s in out["sources"]:
    print(f"- [{s['document_id']}] {s['title']} ({s['source']}) {s.get('url') or ''}")
if out["degraded"]:
    print("degraded:", out["degraded"], out.get("error", ""))
