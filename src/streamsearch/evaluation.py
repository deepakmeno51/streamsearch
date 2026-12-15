"""Retrieval metrics and golden-query tooling. Relevance judgments map a document url to a grade (0 to 2)."""
import json
import math
import re
import statistics
import time


def _dedupe(ranked: list[str]) -> list[str]:
    return list(dict.fromkeys(ranked))


def recall_at_k(ranked: list[str], rel: dict[str, int], k: int = 10) -> float:
    relevant = {u for u, g in rel.items() if g > 0}
    return len(relevant & set(_dedupe(ranked)[:k])) / len(relevant) if relevant else 0.0


def precision_at_k(ranked: list[str], rel: dict[str, int], k: int = 10) -> float:
    return sum(rel.get(u, 0) > 0 for u in _dedupe(ranked)[:k]) / k


def mrr(ranked: list[str], rel: dict[str, int], k: int = 10) -> float:
    for rank, url in enumerate(_dedupe(ranked)[:k], start=1):
        if rel.get(url, 0) > 0:
            return 1.0 / rank
    return 0.0


def ndcg_at_k(ranked: list[str], rel: dict[str, int], k: int = 10) -> float:
    dcg = sum((2 ** rel.get(u, 0) - 1) / math.log2(i + 2) for i, u in enumerate(_dedupe(ranked)[:k]))
    ideal = sorted(rel.values(), reverse=True)[:k]
    idcg = sum((2**g - 1) / math.log2(i + 2) for i, g in enumerate(ideal))
    return dcg / idcg if idcg else 0.0


def evaluate(configs: dict, golden: list[dict], k: int = 10) -> dict:
    """configs: name -> function(query) returning ranked urls. Returns per-config averages and latency."""
    report = {}
    for name, run in configs.items():
        scores = {"recall@10": [], "precision@10": [], "mrr": [], "ndcg@10": []}
        latencies = []
        for item in golden:
            started = time.perf_counter()
            ranked = run(item["query"])
            latencies.append((time.perf_counter() - started) * 1000)
            rel = item["relevant"]
            scores["recall@10"].append(recall_at_k(ranked, rel, k))
            scores["precision@10"].append(precision_at_k(ranked, rel, k))
            scores["mrr"].append(mrr(ranked, rel, k))
            scores["ndcg@10"].append(ndcg_at_k(ranked, rel, k))
        latencies.sort()
        report[name] = {m: round(statistics.mean(v), 4) for m, v in scores.items()}
        report[name]["latency_p50_ms"] = round(latencies[len(latencies) // 2], 1)
        report[name]["latency_p95_ms"] = round(latencies[min(len(latencies) - 1, int(len(latencies) * 0.95))], 1)
        report[name]["queries"] = len(golden)
    return report


def markdown_table(report: dict) -> str:
    rows = ["| config | Recall@10 | Precision@10 | MRR | nDCG@10 | p50 ms | p95 ms |", "|---|---:|---:|---:|---:|---:|---:|"]
    for name, r in report.items():
        rows.append(f"| {name} | {r['recall@10']:.3f} | {r['precision@10']:.3f} | {r['mrr']:.3f} | {r['ndcg@10']:.3f} | "
                    f"{r['latency_p50_ms']} | {r['latency_p95_ms']} |")
    return "\n".join(rows)


PROMPT = ("Below is a technical document (an issue, post or article). Write {k} different search queries a developer "
          "might type to find it. Query 1: 3 to 6 keywords, as typed into a search box. Query 2: a natural-language "
          "question or description that does NOT reuse the title's exact words. Reply with a JSON array of {k} strings "
          "and nothing else.\n\nTitle: {title}\n\n{snippet}")


def generate_queries(llm, model: str, doc: dict, k: int = 2) -> list[str]:
    reply = llm.chat.completions.create(
        model=model, messages=[{"role": "user", "content": PROMPT.format(k=k, title=doc["title"], snippet=doc["snippet"][:1200])}]
    ).choices[0].message.content or ""
    match = re.search(r"\[.*\]", reply, re.S)
    queries = json.loads(match.group(0)) if match else []
    return [q.strip() for q in queries if isinstance(q, str) and 3 <= len(q.strip()) <= 200][:k]
