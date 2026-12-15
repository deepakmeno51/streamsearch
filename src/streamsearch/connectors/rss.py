"""RSS and Atom feeds -> StreamSearch events."""
import calendar
import hashlib
from datetime import datetime, timezone

import feedparser
import httpx


def _entry_time(entry) -> datetime | None:
    parsed = entry.get("updated_parsed") or entry.get("published_parsed")
    return datetime.fromtimestamp(calendar.timegm(parsed), tz=timezone.utc) if parsed else None


def to_events(feed_url: str, text: str) -> list[dict]:
    events = []
    for entry in feedparser.parse(text).entries:
        link = entry.get("link")
        if not link or not entry.get("title"):
            continue
        when = _entry_time(entry) or datetime.now(timezone.utc)
        record = entry.get("id") or link
        body = entry["content"][0]["value"] if entry.get("content") else entry.get("summary", "")
        version = int(when.timestamp())
        events.append({
            "event_id": f"rss_{hashlib.sha1(record.encode()).hexdigest()[:16]}_{version}",
            "event_type": "document.updated", "source": "rss",
            "source_record_id": hashlib.sha1(f"{feed_url}|{record}".encode()).hexdigest()[:24],
            "occurred_at": when.isoformat(), "version": version,
            "payload": {"title": entry["title"], "content": body[:4000], "url": link},
        })
    return events


def fetch(feed_url: str, client: httpx.Client | None = None) -> list[dict]:
    client = client or httpx.Client(timeout=30, follow_redirects=True, headers={"User-Agent": "streamsearch-connector"})
    resp = client.get(feed_url)
    resp.raise_for_status()
    return to_events(feed_url, resp.text)
