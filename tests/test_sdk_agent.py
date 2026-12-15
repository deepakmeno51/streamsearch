import asyncio
import json
from types import SimpleNamespace as NS

import pytest
from fastapi.testclient import TestClient
from helpers import pipeline, provision

from streamsearch.agent import research
from streamsearch.api.main import create_app
from streamsearch.embeddings import HashEmbedder
from streamsearch.sdk import AuthError, StreamSearch
from streamsearch.tools import TOOLS, run_tool


@pytest.fixture
def stack(tmp_path):
    url = f"sqlite:///{tmp_path}/sdk.db"
    app = create_app(url, embedder=HashEmbedder(), rate_limit_per_min=0)
    key = provision(url, "t1")[1]
    http = TestClient(app)
    client = StreamSearch(key, http_client=http, base_url="http://testserver")
    client.ingest_events([{"event_id": "a", "event_type": "document.updated", "source": "github",
                           "source_record_id": "issue_1", "occurred_at": "2026-12-11T10:00:00Z", "version": 1,
                           "payload": {"title": "PostgreSQL connection pool exhaustion",
                                       "content": "pool runs dry under load", "url": "https://x/1"}}])
    pipeline(url)
    return NS(client=client, http=http, app=app, url=url)


def test_sdk_search_is_typed_and_iterable(stack):
    response = stack.client.search("connection pool", top_k=3)
    assert [r.title for r in response] == ["PostgreSQL connection pool exhaustion"]
    assert response.results[0].source == "github" and response.metadata["returned_results"] == 1
    assert stack.client.get_document(response.results[0].document_id)["content"].startswith("pool runs dry")


def test_sdk_bad_key_raises_auth_error(stack):
    bad = StreamSearch("ss_deadbeef_nope", http_client=stack.http, base_url="http://testserver")
    with pytest.raises(AuthError):
        bad.search("pool")


def test_sdk_register_source(stack):
    stack.client.register_source("rss", "hn")
    assert [s["source_name"] for s in stack.client.list_sources()] == ["hn"]


def test_run_tool_trims_and_handles_errors(stack):
    out = run_tool(stack.client, "search_documents", {"query": "pool", "top_k": 99})
    assert set(out["results"][0]) == {"document_id", "title", "source", "url", "snippet", "updated"}
    assert "error" in run_tool(stack.client, "get_document", {"document_id": "nope"})
    assert "error" in run_tool(stack.client, "search_documents", {})
    assert "error" in run_tool(stack.client, "drop_tables", {})


class FakeLLM:
    def __init__(self, *steps):
        self.steps, self.calls = list(steps), []
        self.chat = NS(completions=NS(create=self._create))

    def _create(self, **kwargs):
        self.calls.append(kwargs)
        step = self.steps.pop(0)
        if isinstance(step, Exception):
            raise step
        return step


def tool_call(name, args):
    call = NS(id="c1", function=NS(name=name, arguments=json.dumps(args)))
    return NS(choices=[NS(message=NS(content=None, tool_calls=[call]))])


def final(text):
    return NS(choices=[NS(message=NS(content=text, tool_calls=None))])


def test_agent_searches_then_answers_with_sources(stack):
    llm = FakeLLM(tool_call("search_documents", {"query": "connection pool"}), final("Pool exhaustion reported [doc]."))
    out = research(stack.client, llm, "latest pooling problems?")
    assert out["answer"].startswith("Pool exhaustion") and out["degraded"] == []
    assert out["sources"][0]["title"] == "PostgreSQL connection pool exhaustion"
    tool_message = [m for m in llm.calls[1]["messages"] if m["role"] == "tool"][0]
    assert "connection pool" in tool_message["content"]
    assert [t["function"]["name"] for t in llm.calls[0]["tools"]] == [t["name"] for t in TOOLS]


def test_agent_falls_back_to_retrieval_when_llm_down(stack):
    out = research(stack.client, FakeLLM(ConnectionError("groq down")), "connection pool")
    assert out["answer"] is None and out["degraded"] == ["llm_unavailable"]
    assert out["sources"][0]["title"].startswith("PostgreSQL")


def test_agent_cannot_exceed_caller_permissions(stack):
    other = StreamSearch(provision(stack.url, "t2")[1], http_client=stack.http, base_url="http://testserver")
    llm = FakeLLM(tool_call("search_documents", {"query": "pool"}), final("nothing found"))
    out = research(other, llm, "pool?")
    assert out["sources"] == []


def test_agent_ignores_malformed_tool_arguments(stack):
    bad = NS(choices=[NS(message=NS(content=None, tool_calls=[NS(id="c1", function=NS(name="search_documents", arguments="{oops"))]))])
    out = research(stack.client, FakeLLM(bad, final("ok")), "q")
    assert out["answer"] == "ok"


def test_mcp_server_exposes_four_tools(stack):
    pytest.importorskip("mcp")
    from streamsearch.mcp_server import build_server

    server = build_server(stack.client)
    names = {t.name for t in asyncio.run(server.list_tools())}
    assert names == {"search_documents", "get_document", "get_source_status", "search_latest_updates"}
