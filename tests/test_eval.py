import json
from types import SimpleNamespace as NS

import pytest

from streamsearch.evaluation import (
    evaluate,
    generate_queries,
    markdown_table,
    mrr,
    ndcg_at_k,
    precision_at_k,
    recall_at_k,
)

REL = {"b": 2, "d": 1}


def test_metrics_known_values():
    ranked = ["a", "b", "c"]
    assert recall_at_k(ranked, REL) == 0.5
    assert precision_at_k(ranked, REL) == pytest.approx(0.1)
    assert mrr(ranked, REL) == 0.5
    assert ndcg_at_k(ranked, REL) == pytest.approx(3 / 1.58496 / (3 + 1 / 1.58496), rel=1e-3)


def test_perfect_and_empty_rankings():
    assert ndcg_at_k(["b", "d"], REL) == pytest.approx(1.0)
    assert ndcg_at_k(["x"], REL) == 0.0 and mrr(["x"], REL) == 0.0 and recall_at_k([], REL) == 0.0


def test_duplicates_do_not_inflate_scores():
    assert precision_at_k(["b", "b", "b"], REL) == pytest.approx(0.1)
    assert mrr(["x", "b", "b"], REL) == 0.5


def test_evaluate_compares_configs_and_renders_table():
    golden = [{"query": "q1", "relevant": {"u1": 2}}, {"query": "q2", "relevant": {"u2": 2}}]
    configs = {"good": lambda q: {"q1": ["u1"], "q2": ["u2"]}[q], "bad": lambda q: ["zzz"]}
    report = evaluate(configs, golden)
    assert report["good"]["mrr"] == 1.0 and report["bad"]["recall@10"] == 0.0 and report["good"]["queries"] == 2
    table = markdown_table(report)
    assert "| good | 1.000 |" in table and table.count("\n") == 3


def fake_llm(reply):
    return NS(chat=NS(completions=NS(create=lambda **kw: NS(choices=[NS(message=NS(content=reply))]))))


DOC = {"title": "Pool leak", "snippet": "connections never returned to the pool"}


def test_generate_queries_parses_fenced_and_chatty_replies():
    reply = 'Sure!\n```json\n["pool leak keywords", "why do my connections never come back?"]\n```'
    assert generate_queries(fake_llm(reply), "m", DOC) == ["pool leak keywords", "why do my connections never come back?"]


def test_generate_queries_drops_junk():
    assert generate_queries(fake_llm("no json here"), "m", DOC) == []
    assert generate_queries(fake_llm(json.dumps(["ok query", "", 5, "x"])), "m", DOC) == ["ok query"]
