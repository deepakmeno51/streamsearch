"""Draft a golden-query file from ingested real documents using Groq.
python scripts/build_golden.py --n 60 --per-doc 2
Each generated query is labelled relevant (grade 2) to the document it came from. This is known-item evaluation:
other documents that also answer the query are unlabeled, so Precision@10 reads low. Review and edit the file,
and add extra relevant urls by hand where you know them."""
import argparse
import json
import random
import time
from pathlib import Path

from streamsearch import config
from streamsearch.agent import build_llm
from streamsearch.evaluation import generate_queries

parser = argparse.ArgumentParser()
parser.add_argument("--corpus", default="benchmarks/corpus.jsonl")
parser.add_argument("--out", default="benchmarks/golden_queries.json")
parser.add_argument("--n", type=int, default=60)
parser.add_argument("--per-doc", type=int, default=2)
parser.add_argument("--seed", type=int, default=7)
args = parser.parse_args()

docs = [json.loads(line) for line in Path(args.corpus).read_text().splitlines()]
docs = [d for d in docs if len(d["snippet"]) >= 200]
random.Random(args.seed).shuffle(docs)
llm, golden = build_llm(), []
for doc in docs[: args.n]:
    try:
        for query in generate_queries(llm, config.GROQ_MODEL, doc, args.per_doc):
            golden.append({"query": query, "relevant": {doc["url"]: 2}, "generated": True, "source_title": doc["title"]})
    except Exception as exc:
        print(f"skipped {doc['url']}: {exc}")
    time.sleep(2)  # stay inside the free tier
Path(args.out).write_text(json.dumps(golden, indent=2))
print(f"wrote {len(golden)} queries from {min(args.n, len(docs))} documents to {args.out}; review before trusting the numbers")
