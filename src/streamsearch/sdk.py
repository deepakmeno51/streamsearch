"""Lightweight client. Example: StreamSearch(api_key="ss_...").search("pool exhaustion")"""
from datetime import date

import httpx
from pydantic import BaseModel


class StreamSearchError(Exception):
    def __init__(self, status: int, detail: str):
        super().__init__(f"{status}: {detail}")
        self.status, self.detail = status, detail


class AuthError(StreamSearchError):
    pass


class SearchResult(BaseModel):
    document_id: str
    title: str
    source: str
    url: str | None = None
    snippet: str = ""
    score: float
    source_updated_at: str | None = None


class SearchResponse(BaseModel):
    query: str
    retrieval_mode: str
    results: list[SearchResult]
    metadata: dict

    def __iter__(self):
        return iter(self.results)

    def __len__(self):
        return len(self.results)


class StreamSearch:
    def __init__(self, api_key: str, base_url: str = "http://localhost:8000",
                 http_client: httpx.Client | None = None, timeout: float = 120):
        self._key, self._base = api_key, base_url.rstrip("/")
        self._http = http_client or httpx.Client(timeout=timeout)

    def _request(self, method: str, path: str, **kwargs):
        resp = self._http.request(method, f"{self._base}/api/v1{path}",
                                  headers={"Authorization": f"Bearer {self._key}"}, **kwargs)
        if resp.status_code >= 400:
            detail = resp.json().get("detail", resp.text) if resp.headers.get("content-type", "").startswith("application/json") else resp.text
            raise (AuthError if resp.status_code in (401, 403) else StreamSearchError)(resp.status_code, str(detail))
        return resp.json()

    def search(self, query: str, retrieval_mode: str = "hybrid", top_k: int = 10, source: list[str] | None = None,
               date_from: date | str | None = None, date_to: date | str | None = None,
               rerank: bool = False, recency_weight: float = 0.0) -> SearchResponse:
        body = {"query": query, "retrieval_mode": retrieval_mode, "top_k": top_k, "rerank": rerank,
                "recency_weight": recency_weight,
                "filters": {"source": source, "date_from": str(date_from) if date_from else None,
                            "date_to": str(date_to) if date_to else None}}
        return SearchResponse.model_validate(self._request("POST", "/search", json=body))

    def get_document(self, document_id: str) -> dict:
        return self._request("GET", f"/documents/{document_id}")

    def register_source(self, source_type: str, source_name: str, configuration: dict | None = None) -> dict:
        return self._request("POST", "/sources", json={"source_type": source_type, "source_name": source_name,
                                                       "configuration": configuration or {}})

    def list_sources(self) -> list[dict]:
        return self._request("GET", "/sources")

    def ingest_events(self, events: list[dict]) -> list[dict]:
        return self._request("POST", "/ingest/events", json=events)["results"]
