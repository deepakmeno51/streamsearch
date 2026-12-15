"""GitHub issues and pull requests -> StreamSearch events. Public repos work without a token (60 requests/hour);
set GITHUB_TOKEN for 5000/hour."""
import time
from datetime import datetime

import httpx


class RateLimited(Exception):
    def __init__(self, reset_at: int | None):
        super().__init__(f"GitHub rate limit reached (resets at {reset_at})")
        self.reset_at = reset_at


def _epoch(iso: str) -> int:
    return int(datetime.fromisoformat(iso.replace("Z", "+00:00")).timestamp())


def to_event(repo: str, item: dict) -> dict:
    version = _epoch(item["updated_at"])  # monotonic per record, so stale updates are rejected downstream
    labels = ", ".join(label["name"] for label in item.get("labels", []))
    kind = "PR" if "pull_request" in item else "issue"
    body = (item.get("body") or "")[:4000]
    return {
        "event_id": f"gh_{repo}_{item['number']}_{version}",
        "event_type": "document.updated",
        "source": "github",
        "source_record_id": f"{repo}#{item['number']}",
        "occurred_at": item["updated_at"],
        "version": version,
        "payload": {
            "title": item["title"],
            "content": f"{kind} {item['state']} in {repo}. Labels: {labels or 'none'}.\n{body}",
            "url": item["html_url"],
        },
    }


class GitHubConnector:
    def __init__(self, token: str = "", client: httpx.Client | None = None, per_page: int = 100, max_pages: int = 3):
        headers = {"Accept": "application/vnd.github+json", "User-Agent": "streamsearch-connector"}
        if token:
            headers["Authorization"] = f"Bearer {token}"
        self.client = client or httpx.Client(timeout=30, headers=headers)
        self.per_page, self.max_pages = per_page, max_pages

    def _get(self, url: str, params: dict) -> httpx.Response:
        for attempt in range(4):
            resp = self.client.get(url, params=params)
            if resp.status_code in (403, 429) and resp.headers.get("x-ratelimit-remaining") == "0":
                reset = resp.headers.get("x-ratelimit-reset")
                raise RateLimited(int(reset) if reset else None)
            if resp.status_code >= 500:
                time.sleep(2**attempt)
                continue
            resp.raise_for_status()
            return resp
        resp.raise_for_status()
        return resp

    def fetch(self, repo: str, since: str | None = None) -> list[dict]:
        """Oldest-updated first, so the newest `updated_at` seen is a safe checkpoint."""
        events = []
        for page in range(1, self.max_pages + 1):
            params = {"state": "all", "sort": "updated", "direction": "asc", "per_page": self.per_page, "page": page}
            if since:
                params["since"] = since
            items = self._get(f"https://api.github.com/repos/{repo}/issues", params).json()
            events += [to_event(repo, item) for item in items]
            if len(items) < self.per_page:
                break
        return events
