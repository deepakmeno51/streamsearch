"""OpenSearch backend for keyword (real BM25) and vector (k-NN, HNSW) retrieval.

OpenSearch finds candidates for one tenant; the relational database still decides who may see them
(status, ACL, filters), exactly as with the built-in index. Not run against a real cluster by its author:
tested against an in-memory fake of the client, so check the first run against the OpenSearch 2.x docs.
"""
from datetime import datetime, time

from streamsearch import config
from streamsearch.schemas import SearchFilters

MAX_WINDOW = 10_000  # OpenSearch's default index.max_result_window


def mapping(dimension: int) -> dict:
    return {
        "settings": {"index": {"knn": True}},
        "mappings": {"properties": {
            "document_id": {"type": "keyword"}, "tenant_id": {"type": "keyword"}, "source": {"type": "keyword"},
            "url": {"type": "keyword", "index": False},
            "title": {"type": "text", "analyzer": "english"}, "content": {"type": "text", "analyzer": "english"},
            "source_updated_at": {"type": "date"}, "version": {"type": "integer"},
            "embedding": {"type": "knn_vector", "dimension": dimension, "method": {
                "name": "hnsw", "space_type": "cosinesimil", "engine": "lucene",
                "parameters": {"ef_construction": 128, "m": 16}}},
        }},
    }


def filter_clauses(tenant_id: str, filters: SearchFilters) -> list[dict]:
    clauses: list[dict] = [{"term": {"tenant_id": tenant_id}}]
    if filters.source:
        clauses.append({"terms": {"source": [s.lower() for s in filters.source]}})
    bounds = {}
    if filters.date_from:
        bounds["gte"] = datetime.combine(filters.date_from, time.min).isoformat()
    if filters.date_to:
        bounds["lte"] = datetime.combine(filters.date_to, time.max).isoformat()
    if bounds:
        clauses.append({"range": {"source_updated_at": bounds}})
    return clauses


class OpenSearchIndex:
    def __init__(self, client, index: str):
        self.client, self.index, self._ready = client, index, False

    def _not_found(self):
        from opensearchpy.exceptions import NotFoundError

        return NotFoundError

    def ensure(self, dimension: int) -> None:
        if self._ready:
            return
        if not self.client.indices.exists(index=self.index):
            self.client.indices.create(index=self.index, body=mapping(dimension))
        self._ready = True

    def write(self, doc_id: str, body: dict) -> None:
        self.ensure(len(body["embedding"]))
        self.client.index(index=self.index, id=doc_id, body=body)

    def delete(self, doc_id: str) -> None:
        try:
            self.client.delete(index=self.index, id=doc_id)
        except self._not_found():
            pass

    def refresh(self) -> None:
        try:
            self.client.indices.refresh(index=self.index)
        except self._not_found():
            pass

    def _search(self, body: dict) -> list[dict]:
        try:
            return self.client.search(index=self.index, body=body)["hits"]["hits"]
        except self._not_found():
            return []

    @staticmethod
    def _hit(h: dict, score: float) -> dict:
        s = h["_source"]
        snippet = " ".join(h.get("highlight", {}).get("content", []))
        return {"document_id": h["_id"], "title": s["title"], "source": s["source"], "url": s.get("url"),
                "snippet": snippet, "score": score}

    def keyword(self, tenant_id: str, query: str, size: int, filters: SearchFilters) -> list[dict]:
        body = {
            "size": size, "_source": ["title", "source", "url"],
            "query": {"bool": {
                "must": [{"multi_match": {"query": query, "fields": ["title^2", "content"], "operator": "or"}}],
                "filter": filter_clauses(tenant_id, filters)}},
            "highlight": {"pre_tags": ["["], "post_tags": ["]"], "fields": {
                "content": {"fragment_size": 150, "number_of_fragments": 1, "no_match_size": 150}}},
        }
        return [self._hit(h, h["_score"]) for h in self._search(body)]

    def knn(self, tenant_id: str, vector: list[float], size: int, filters: SearchFilters) -> list[dict]:
        body = {
            "size": size, "_source": ["title", "source", "url", "content"],
            "query": {"knn": {"embedding": {"vector": vector, "k": size,
                                            "filter": {"bool": {"filter": filter_clauses(tenant_id, filters)}}}}},
        }
        out = []
        for h in self._search(body):
            # the lucene engine reports (1 + cosine) / 2; convert back so scores match the built-in vector search
            hit = self._hit(h, 2 * h["_score"] - 1)
            hit["snippet"] = (h["_source"].get("content") or "")[:200]
            out.append(hit)
        return out

    def mget(self, ids: list[str]) -> dict[str, dict]:
        if not ids:
            return {}
        try:
            docs = self.client.mget(index=self.index, body={"ids": ids})["docs"]
        except self._not_found():
            return {}
        return {d["_id"]: d["_source"] for d in docs if d.get("found")}

    def count(self, tenant_id: str) -> int:
        try:
            return self.client.count(index=self.index, body={"query": {"term": {"tenant_id": tenant_id}}})["count"]
        except self._not_found():
            return 0


_index: OpenSearchIndex | None = None


def get_index() -> OpenSearchIndex:
    global _index
    if _index is None:
        from opensearchpy import OpenSearch

        auth = (config.OPENSEARCH_USER, config.OPENSEARCH_PASSWORD) if config.OPENSEARCH_USER else None
        _index = OpenSearchIndex(OpenSearch(hosts=[config.OPENSEARCH_URL], http_auth=auth, http_compress=True,
                                            timeout=10), config.OPENSEARCH_INDEX)
    return _index


def set_index(index: OpenSearchIndex | None) -> None:
    global _index
    _index = index
