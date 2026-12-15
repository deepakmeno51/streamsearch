"""Pull real data into a tenant.
python scripts/ingest_sources.py --key KEY --github pgbouncer/pgbouncer sqlalchemy/sqlalchemy \
    --rss "https://hnrss.org/newest?q=postgresql" --max-pages 3
Checkpoints live in .checkpoints.json; ingested documents are listed in benchmarks/corpus.jsonl for the eval tools."""
import argparse
import json
import os
from pathlib import Path

from streamsearch import config
from streamsearch.connectors import rss
from streamsearch.connectors.checkpoints import Checkpoints
from streamsearch.connectors.github import GitHubConnector, RateLimited
from streamsearch.sdk import StreamSearch, StreamSearchError

parser = argparse.ArgumentParser()
parser.add_argument("--key", default=os.getenv("STREAMSEARCH_API_KEY"))
parser.add_argument("--url", default=os.getenv("STREAMSEARCH_URL", "http://localhost:8000"))
parser.add_argument("--github", nargs="*", default=[])
parser.add_argument("--rss", nargs="*", default=[])
parser.add_argument("--max-pages", type=int, default=3)
args = parser.parse_args()

client = StreamSearch(args.key, args.url)
checkpoints = Checkpoints()
corpus = Path("benchmarks/corpus.jsonl")
corpus.parent.mkdir(exist_ok=True)
seen = {json.loads(line)["url"] for line in corpus.read_text().splitlines()} if corpus.exists() else set()
known_sources = {s["source_name"] for s in client.list_sources()}


def send(events: list[dict], source_type: str, name: str) -> int:
    if name not in known_sources:
        client.register_source(source_type, name)
        known_sources.add(name)
    accepted = 0
    for i in range(0, len(events), 100):
        accepted += sum(r["status"] == "accepted" for r in client.ingest_events(events[i : i + 100]))
    with corpus.open("a") as f:
        for e in events:
            if e["payload"]["url"] not in seen:
                seen.add(e["payload"]["url"])
                f.write(json.dumps({"url": e["payload"]["url"], "title": e["payload"]["title"], "source": e["source"],
                                    "snippet": e["payload"]["content"][:1500]}) + "\n")
    return accepted


github = GitHubConnector(config.GITHUB_TOKEN, max_pages=args.max_pages)
for repo in args.github:
    try:
        events = github.fetch(repo, checkpoints.get(f"github:{repo}"))
        print(f"github {repo}: {len(events)} fetched, {send(events, 'github', repo)} new or updated")
        if events:
            checkpoints.set(f"github:{repo}", max(e["occurred_at"] for e in events))
    except RateLimited as exc:
        print(f"github {repo}: {exc}. Set GITHUB_TOKEN or retry later; checkpoint kept.")
    except (StreamSearchError, Exception) as exc:
        print(f"github {repo}: failed: {exc}")

for url in args.rss:
    try:
        events = rss.fetch(url)
        print(f"rss {url}: {len(events)} fetched, {send(events, 'rss', url)} new or updated")
    except Exception as exc:
        print(f"rss {url}: failed: {exc}")
