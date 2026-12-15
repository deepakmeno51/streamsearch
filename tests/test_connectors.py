import httpx

from streamsearch.connectors import rss
from streamsearch.connectors.checkpoints import Checkpoints
from streamsearch.connectors.github import GitHubConnector, RateLimited, to_event


def issue(n, updated="2026-12-01T10:00:00Z", pr=False, labels=("bug",)):
    item = {"number": n, "title": f"Pool leak {n}", "state": "open", "body": "connections never returned",
            "updated_at": updated, "html_url": f"https://github.com/o/r/issues/{n}",
            "labels": [{"name": name} for name in labels]}
    if pr:
        item["pull_request"] = {}
    return item


def connector(handler, **kw):
    return GitHubConnector(client=httpx.Client(transport=httpx.MockTransport(handler)), **kw)


def test_event_mapping_is_stable_and_versioned():
    event = to_event("o/r", issue(7))
    assert event["source_record_id"] == "o/r#7" and event["source"] == "github"
    assert event["version"] == to_event("o/r", issue(7))["version"]
    assert to_event("o/r", issue(7, "2026-12-02T10:00:00Z"))["version"] > event["version"]
    assert "Labels: bug" in event["payload"]["content"] and "PR" in to_event("o/r", issue(8, pr=True))["payload"]["content"]


def test_github_paginates_and_passes_since():
    seen = []

    def handler(request):
        seen.append(dict(request.url.params))
        page = int(request.url.params["page"])
        return httpx.Response(200, json=[issue(1), issue(2)] if page == 1 else [issue(3)])

    events = connector(handler, per_page=2, max_pages=5).fetch("o/r", since="2026-11-01T00:00:00Z")
    assert [e["source_record_id"] for e in events] == ["o/r#1", "o/r#2", "o/r#3"]
    assert seen[0]["since"] == "2026-11-01T00:00:00Z" and seen[0]["direction"] == "asc"


def test_github_rate_limit_is_reported_not_swallowed():
    handler = lambda request: httpx.Response(403, headers={"x-ratelimit-remaining": "0", "x-ratelimit-reset": "123"})
    try:
        connector(handler).fetch("o/r")
    except RateLimited as exc:
        assert exc.reset_at == 123
    else:
        raise AssertionError("expected RateLimited")


FEED = """<?xml version="1.0"?><rss version="2.0"><channel><title>t</title>
<item><title>Postgres 17 pooling</title><link>https://ex.com/a</link><guid>a1</guid>
<pubDate>Mon, 01 Dec 2026 10:00:00 GMT</pubDate><description>&lt;p&gt;Pooling notes&lt;/p&gt;</description></item>
<item><title>No link here</title><description>skipped</description></item></channel></rss>"""


def test_rss_events_skip_entries_without_links():
    events = rss.to_events("https://ex.com/feed", FEED)
    assert len(events) == 1 and events[0]["payload"]["url"] == "https://ex.com/a"
    assert events[0]["version"] > 0 and events[0]["source"] == "rss"
    assert events == rss.to_events("https://ex.com/feed", FEED)  # deterministic ids: re-ingest is idempotent


def test_rss_fetch_uses_http_client():
    client = httpx.Client(transport=httpx.MockTransport(lambda r: httpx.Response(200, text=FEED)))
    assert len(rss.fetch("https://ex.com/feed", client)) == 1


def test_checkpoints_survive_restart(tmp_path):
    path = str(tmp_path / "cp.json")
    Checkpoints(path).set("github:o/r", "2026-12-01T00:00:00Z")
    assert Checkpoints(path).get("github:o/r") == "2026-12-01T00:00:00Z"
    assert Checkpoints(path).get("missing") is None
