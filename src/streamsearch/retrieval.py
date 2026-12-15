import re
import threading
from datetime import datetime, time

import numpy as np
from sqlalchemy import DateTime, bindparam, select, text

from streamsearch import config
from streamsearch.cache import get_generation
from streamsearch.db import Document, DocVector, dialect
from streamsearch.opensearch_index import MAX_WINDOW, get_index
from streamsearch.schemas import SearchFilters
from streamsearch.security import Caller
from streamsearch.telemetry import stage


def _match_expr(query: str) -> str:
    return " OR ".join(f'"{t}"' for t in re.findall(r"\w+", query.lower()))


def _opensearch(session, caller: Caller, kind: str, query: str, top_k: int, filters: SearchFilters, embedder=None) -> list[dict]:
    """Ask OpenSearch for tenant candidates, keep those the database lets this caller see, widen until top_k are found."""
    index = get_index()
    vector = None
    if kind == "semantic":
        with stage("embed"):
            vector = embedder.embed([query])[0]
    size = min(max(top_k * 8, 50), MAX_WINDOW)
    while True:
        hits = (index.keyword(caller.tenant_id, query, size, filters) if kind == "keyword"
                else index.knn(caller.tenant_id, vector, size, filters))
        allowed = _authorised_ids(session, caller, [h["document_id"] for h in hits], filters)
        kept = [h for h in hits if h["document_id"] in allowed]
        if len(kept) >= top_k or len(hits) < size or size >= MAX_WINDOW:
            return kept[:top_k]
        size = min(size * 4, MAX_WINDOW)


def keyword_search(session, caller: Caller, query: str, top_k: int = 10, filters: SearchFilters | None = None) -> list[dict]:
    if config.INDEX_BACKEND == "opensearch":
        return _opensearch(session, caller, "keyword", query, top_k, filters or SearchFilters())
    if dialect(session) == "postgresql":
        return _keyword_postgres(session, caller, query, top_k, filters or SearchFilters())
    match = _match_expr(query)
    if not match:
        return []
    filters = filters or SearchFilters()
    sql = ("SELECT fts_documents.document_id AS document_id, fts_documents.title AS title, "
           "fts_documents.source AS source, fts_documents.url AS url, "
           "snippet(fts_documents, 1, '[', ']', '...', 24) AS snippet, bm25(fts_documents) AS score "
           "FROM fts_documents JOIN documents d ON d.id = fts_documents.document_id "
           "WHERE fts_documents MATCH :m AND fts_documents.tenant_id = :t AND d.status = 'active' "
           "AND EXISTS (SELECT 1 FROM document_acl a WHERE a.document_id = d.id AND a.principal IN :pr) ")
    params: dict = {"m": match, "t": caller.tenant_id, "k": top_k, "pr": list(caller.principals)}
    expanding = ["pr"]
    if filters.source:
        sql += "AND fts_documents.source IN :s "
        params["s"] = [s.lower() for s in filters.source]
        expanding.append("s")
    if filters.date_from:
        sql += "AND d.source_updated_at >= :df "
        params["df"] = f"{filters.date_from.isoformat()} 00:00:00"
    if filters.date_to:
        sql += "AND d.source_updated_at <= :dt "
        params["dt"] = f"{filters.date_to.isoformat()} 23:59:59.999999"
    stmt = text(sql + "ORDER BY score LIMIT :k")
    if expanding:
        stmt = stmt.bindparams(*[bindparam(n, expanding=True) for n in expanding])
    return [
        {"document_id": r.document_id, "title": r.title, "source": r.source, "url": r.url,
         "snippet": r.snippet, "score": -r.score}  # bm25() is lower-is-better; flip so higher wins
        for r in session.execute(stmt, params)
    ]


def _bounds(filters: SearchFilters) -> tuple[datetime | None, datetime | None]:
    low = datetime.combine(filters.date_from, time.min) if filters.date_from else None
    high = datetime.combine(filters.date_to, time.max) if filters.date_to else None
    return low, high


def _keyword_postgres(session, caller: Caller, query: str, top_k: int, filters: SearchFilters) -> list[dict]:
    """Full-text search with ts_rank_cd. Not BM25: PostgreSQL ranks without inverse document frequency."""
    tokens = re.findall(r"[^\W_]+", query.lower())
    if not tokens:
        return []
    sql = ("SELECT f.document_id AS document_id, f.title AS title, f.source AS source, f.url AS url, "
           "ts_headline('english', f.content, q.query, 'StartSel=[, StopSel=], MaxWords=24, MinWords=8') AS snippet, "
           "ts_rank_cd(f.tsv, q.query) AS score "
           "FROM fts_documents f JOIN documents d ON d.id = f.document_id "
           "CROSS JOIN (SELECT to_tsquery('english', :tsq) AS query) q "
           "WHERE f.tsv @@ q.query AND f.tenant_id = :t AND d.status = 'active' "
           "AND EXISTS (SELECT 1 FROM document_acl a WHERE a.document_id = d.id AND a.principal IN :pr) ")
    params: dict = {"tsq": " | ".join(tokens), "t": caller.tenant_id, "pr": list(caller.principals), "k": top_k}
    binds = [bindparam("pr", expanding=True)]
    if filters.source:
        sql += "AND f.source IN :s "
        params["s"] = [x.lower() for x in filters.source]
        binds.append(bindparam("s", expanding=True))
    low, high = _bounds(filters)
    if low:
        sql += "AND d.source_updated_at >= :df "
        params["df"] = low
        binds.append(bindparam("df", type_=DateTime))
    if high:
        sql += "AND d.source_updated_at <= :dt "
        params["dt"] = high
        binds.append(bindparam("dt", type_=DateTime))
    stmt = text(sql + "ORDER BY score DESC, f.document_id LIMIT :k").bindparams(*binds)
    return [
        {"document_id": r.document_id, "title": r.title, "source": r.source, "url": r.url,
         "snippet": r.snippet, "score": float(r.score)}
        for r in session.execute(stmt, params)
    ]


_VECTORS: dict = {}
_VECTOR_LOCK = threading.Lock()


def _vector_matrix(session, tenant_id: str):
    """Per-tenant (ids, matrix), rebuilt only when the tenant's generation changes."""
    generation = get_generation(session, tenant_id)
    key = (str(session.get_bind().url), tenant_id)
    with _VECTOR_LOCK:
        cached = _VECTORS.get(key)
    if cached and cached[0] == generation:
        return cached[1], cached[2]
    rows = session.execute(select(DocVector.document_id, DocVector.embedding)
                           .where(DocVector.tenant_id == tenant_id)).all()
    ids = [r[0] for r in rows]
    matrix = np.vstack([np.frombuffer(r[1], dtype=np.float32) for r in rows]) if rows else np.empty((0, 0), np.float32)
    with _VECTOR_LOCK:
        _VECTORS[key] = (generation, ids, matrix)
    return ids, matrix


def _authorised_ids(session, caller: Caller, ids: list[str], filters: SearchFilters) -> set[str]:
    """The database decides what a caller may see: status, tenant, ACL, source and date filters."""
    sql = ("SELECT d.id FROM documents d WHERE d.id IN :ids AND d.tenant_id = :t AND d.status = 'active' "
           "AND EXISTS (SELECT 1 FROM document_acl a WHERE a.document_id = d.id AND a.principal IN :pr) ")
    params: dict = {"t": caller.tenant_id, "pr": list(caller.principals)}
    binds = [bindparam("ids", expanding=True), bindparam("pr", expanding=True)]
    if filters.source:
        sql += "AND lower(d.source) IN :s "
        params["s"] = [s.lower() for s in filters.source]
        binds.append(bindparam("s", expanding=True))
    low, high = _bounds(filters)
    if low:
        sql += "AND d.source_updated_at >= :df "
        params["df"] = low
        binds.append(bindparam("df", type_=DateTime))
    if high:
        sql += "AND d.source_updated_at <= :dt "
        params["dt"] = high
        binds.append(bindparam("dt", type_=DateTime))
    stmt = text(sql).bindparams(*binds)
    allowed: set[str] = set()
    for start in range(0, len(ids), 500):
        allowed.update(r[0] for r in session.execute(stmt, {**params, "ids": ids[start:start + 500]}))
    return allowed


def semantic_search(session, embedder, caller: Caller, query: str, top_k: int = 10,
                    filters: SearchFilters | None = None, min_scan: int = 200) -> list[dict]:
    """Score every vector, then check only the best candidates against the database,
    widening the window until top_k authorised results are found."""
    filters = filters or SearchFilters()
    if config.INDEX_BACKEND == "opensearch":
        return _opensearch(session, caller, "semantic", query, top_k, filters, embedder)
    ids, matrix = _vector_matrix(session, caller.tenant_id)
    if not ids:
        return []
    with stage("embed"):
        query_vector = np.asarray(embedder.embed([query])[0], dtype=np.float32)
    sims = matrix @ query_vector  # unit vectors: dot = cosine
    order = np.argsort(-sims)
    kept: list[int] = []
    start, scan = 0, max(min_scan, top_k * 8)
    while True:
        window = [int(i) for i in order[start:scan]]
        ok = _authorised_ids(session, caller, [ids[i] for i in window], filters)
        kept += [i for i in window if ids[i] in ok]
        if len(kept) >= top_k or scan >= len(order):
            break
        start, scan = scan, scan * 4
    best = kept[:top_k]
    meta = load_documents(session, [ids[i] for i in best])
    return [
        {"document_id": ids[i], "title": meta[ids[i]]["title"], "source": meta[ids[i]]["source"],
         "url": meta[ids[i]]["url"], "snippet": meta[ids[i]]["content"][:200], "score": float(sims[i])}
        for i in best if ids[i] in meta
    ]


def load_documents(session, ids: list[str]) -> dict[str, dict]:
    if not ids:
        return {}
    if config.INDEX_BACKEND == "opensearch":
        found = get_index().mget(ids)
        updated = dict(session.execute(select(Document.id, Document.source_updated_at).where(Document.id.in_(ids))).all())
        return {i: {"title": d["title"], "source": d["source"], "url": d.get("url"), "content": d.get("content") or "",
                    "updated": updated.get(i)} for i, d in found.items()}
    stmt = text("SELECT f.document_id AS id, f.title AS title, f.source AS source, f.url AS url, "
                "f.content AS content, d.source_updated_at AS updated "
                "FROM fts_documents f JOIN documents d ON d.id = f.document_id "
                "WHERE f.document_id IN :ids").bindparams(bindparam("ids", expanding=True))
    return {
        r.id: {"title": r.title, "source": r.source, "url": r.url, "content": r.content,
               "updated": r.updated if isinstance(r.updated, datetime) or r.updated is None else datetime.fromisoformat(r.updated)}
        for r in session.execute(stmt, {"ids": ids})
    }
