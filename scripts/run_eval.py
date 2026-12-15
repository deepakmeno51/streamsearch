"""python scripts/run_eval.py --key KEY --label real_v1
Compares BM25, vector, hybrid, hybrid+rerank and hybrid+recency on the golden queries.
Start the API with CACHE_TTL_SECONDS=0 for honest latency numbers."""
import argparse
import json
import os
from pathlib import Path

from streamsearch.evaluation import evaluate, markdown_table
from streamsearch.sdk import StreamSearch

parser = argparse.ArgumentParser()
parser.add_argument("--key", default=os.getenv("STREAMSEARCH_API_KEY"))
parser.add_argument("--url", default=os.getenv("STREAMSEARCH_URL", "http://localhost:8000"))
parser.add_argument("--golden", default="benchmarks/golden_queries.json")
parser.add_argument("--label", default="eval")
parser.add_argument("--only", nargs="*", help="run just these configs, e.g. --only \"hybrid + rerank\"")
args = parser.parse_args()

client = StreamSearch(args.key, args.url)
golden = json.loads(Path(args.golden).read_text())


def run(**options):
    return lambda query: [r.url for r in client.search(query, top_k=10, **options) if r.url]


configs = {
    "bm25": run(retrieval_mode="keyword"),
    "vector": run(retrieval_mode="semantic"),
    "hybrid (RRF)": run(),
    "hybrid + rerank": run(rerank=True),
    "hybrid + recency 0.2": run(recency_weight=0.2),
}
if args.only:
    configs = {name: fn for name, fn in configs.items() if name in args.only}
report = evaluate(configs, golden)
table = markdown_table(report)
print(f"\n{len(golden)} queries\n\n{table}\n")
out = Path("benchmarks/results")
out.mkdir(parents=True, exist_ok=True)
(out / f"eval_{args.label}.json").write_text(json.dumps(report, indent=2))
(out / f"eval_{args.label}.md").write_text(table + "\n")
