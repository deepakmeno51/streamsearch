import hashlib
import time
from collections import deque

import numpy as np
from fastapi import Depends, FastAPI, HTTPException, Request, Response
from fastapi.responses import HTMLResponse, JSONResponse
from prometheus_client import CONTENT_TYPE_LATEST, generate_latest
from sqlalchemy import func, select
from sqlalchemy.exc import OperationalError

from streamsearch import broker, config, metrics
from streamsearch.backends import build_cache, build_limiter
from streamsearch.cache import bump_generation, get_generation
from streamsearch.db import (
    ApiKey,
    AuditEvent,
    DataSource,
    Document,
    DocumentACL,
    DocVector,
    GroupMember,
    Membership,
    ProcessingJob,
    make_session_factory,
)
from streamsearch.embeddings import CachedQueryEmbedder, build_embedder
from streamsearch.hybrid import hybrid_search
from streamsearch.ingestion.service import ingest_event
from streamsearch.opensearch_index import get_index
from streamsearch.rerank import build_reranker
from streamsearch.retrieval import keyword_search, load_documents, semantic_search
from streamsearch.schemas import GroupMemberAdd, PermissionCreate, SearchRequest, SourceCreate, UserCreate
from streamsearch.security import (
    ROLE_RANK,
    AuthError,
    Caller,
    RateLimited,
    audit,
    authenticate,
    create_member,
)
from streamsearch.telemetry import request_timings, setup_tracing, stage

DASHBOARD_HTML = """<!doctype html><meta charset=utf-8><title>StreamSearch</title>
<style>body{font:14px system-ui;margin:2rem;max-width:760px}input{width:26rem}td,th{padding:.3rem .8rem;text-align:left}
h2{margin-top:1.6rem}.big{font-size:1.6rem}</style>
<h1>StreamSearch</h1>
<p>Admin API key: <input id=k type=password placeholder=ss_...> <button onclick=go()>Connect</button> <span id=err></span></p>
<div id=out></div>
<script>
let t;
async function load(){
  const r=await fetch('/api/v1/ops/summary',{headers:{Authorization:'Bearer '+document.getElementById('k').value}});
  if(!r.ok){document.getElementById('err').textContent='HTTP '+r.status;return}
  document.getElementById('err').textContent='';
  const d=await r.json(), o=document.getElementById('out');
  const row=(n,p)=>'<tr><td>'+n+'</td><td>'+p.p50+'</td><td>'+p.p95+'</td><td>'+p.p99+'</td><td>'+p.samples+'</td></tr>';
  const l=d.search_latency_ms;
  o.innerHTML='<h2>Search latency (ms)</h2><table><tr><th></th><th>p50</th><th>p95</th><th>p99</th><th>n</th></tr>'
   +row('all',l.all)+row('cache hit',l.cache_hit)+row('cache miss',l.cache_miss)+'</table>'
   +'<h2>Cache</h2><p class=big>hit rate '+d.cache.hit_rate+'</p><p>'+d.cache.entries+' entries, '+d.cache.hits+' hits, '+d.cache.misses+' misses</p>'
   +'<h2>Indexing latency (s, received to searchable)</h2><table><tr><th>p50</th><th>p95</th><th>p99</th><th>n</th></tr>'
   +'<tr><td>'+d.indexing_latency_s.p50+'</td><td>'+d.indexing_latency_s.p95+'</td><td>'+d.indexing_latency_s.p99+'</td><td>'+d.indexing_latency_s.samples+'</td></tr></table>'
   +'<h2>Consumer lag</h2><p>processor '+d.consumer_lag.processor+' | indexer '+d.consumer_lag.indexer+'</p>'
   +'<h2>Documents</h2><p>'+JSON.stringify(d.documents)+'</p>';
}
function go(){clearInterval(t);load();t=setInterval(load,3000)}
</script>"""


def create_app(database_url: str | None = None, embedder=None, reranker=None,
               rate_limit_per_min: int | None = None, cache_ttl: float | None = None, cache=None, limiter=None) -> FastAPI:
    setup_tracing()
    app = FastAPI(title="StreamSearch")
    factory = make_session_factory(database_url or config.DATABASE_URL)
    limiter = limiter or build_limiter(config.RATE_LIMIT_PER_MIN if rate_limit_per_min is None else rate_limit_per_min)
    state = {"embedder": CachedQueryEmbedder(embedder) if embedder is not None else None, "reranker": reranker}
    cache = cache or build_cache(config.CACHE_TTL_SECONDS if cache_ttl is None else cache_ttl)
    latencies: deque = deque(maxlen=2000)  # (tenant_id, ms, cache_hit)

    def get_embedder():
        if state["embedder"] is None:
            state["embedder"] = CachedQueryEmbedder(build_embedder(config.EMBEDDER))
        return state["embedder"]

    def get_reranker():
        if state["reranker"] is None:
            state["reranker"] = build_reranker(config.RERANKER)
        return state["reranker"]

    def get_session():
        with factory() as session:
            yield session

    def get_caller(request: Request, session=Depends(get_session)) -> Caller:
        try:
            return authenticate(session, request.headers.get("authorization"), limiter)
        except AuthError:
            raise HTTPException(401, "invalid credentials", headers={"WWW-Authenticate": "Bearer"})
        except RateLimited:
            raise HTTPException(429, "rate limit exceeded")

    def require(role: str):
        def dependency(caller: Caller = Depends(get_caller)) -> Caller:
            if ROLE_RANK[caller.role] < ROLE_RANK[role]:
                raise HTTPException(403, "insufficient role")
            return caller

        return dependency

    def tenant_document(session, caller: Caller, document_id: str) -> Document:
        doc = session.get(Document, document_id)
        if doc is None or doc.tenant_id != caller.tenant_id:
            raise HTTPException(404, "document not found")
        return doc

    @app.exception_handler(OperationalError)
    async def database_down(_request: Request, _exc: OperationalError):
        # Fail closed: without the database we cannot check permissions, so nothing is served.
        return JSONResponse({"detail": "database unavailable"}, status_code=503)

    @app.middleware("http")
    async def observe(request: Request, call_next):
        started = time.perf_counter()
        response = await call_next(request)
        route = request.scope.get("route")
        endpoint = route.path if route else "unmatched"
        metrics.HTTP_SECONDS.labels(endpoint).observe(time.perf_counter() - started)
        metrics.HTTP_REQUESTS.labels(endpoint, str(response.status_code)).inc()
        return response

    @app.get("/health")
    def health():
        return {"status": "ok"}

    @app.get("/metrics")
    def prometheus_metrics():
        """Prometheus scrape target. Counters only, no tenant content. Do not expose publicly."""
        return Response(generate_latest(), media_type=CONTENT_TYPE_LATEST)

    @app.get("/dashboard", response_class=HTMLResponse)
    def dashboard():
        return DASHBOARD_HTML

    # ---- sources
    @app.post("/api/v1/sources", status_code=201)
    def create_source(body: SourceCreate, caller=Depends(require("editor")), session=Depends(get_session)):
        source = DataSource(tenant_id=caller.tenant_id, **body.model_dump())
        session.add(source)
        audit(session, caller, "source.create", meta={"type": body.source_type})
        session.commit()
        return {"id": source.id, "tenant_id": caller.tenant_id, **body.model_dump()}

    @app.get("/api/v1/sources")
    def list_sources(caller=Depends(require("viewer")), session=Depends(get_session)):
        rows = session.scalars(select(DataSource).where(DataSource.tenant_id == caller.tenant_id)).all()
        return [{"id": r.id, "source_type": r.source_type, "source_name": r.source_name, "status": r.status}
                for r in rows]

    # ---- ingestion
    @app.post("/api/v1/ingest/events")
    def ingest_events(events: list[dict], caller=Depends(require("editor")), session=Depends(get_session)):
        results = []
        for raw in events:
            if raw.get("tenant_id") not in (None, caller.tenant_id):
                results.append({"event_id": raw.get("event_id"), "status": "rejected", "reason": "tenant_mismatch"})
                continue
            results.append(ingest_event(session, {**raw, "tenant_id": caller.tenant_id}))
        audit(session, caller, "ingest.events", meta={"count": len(events)})
        session.commit()
        return {"results": results}

    @app.get("/api/v1/ingest/status")
    def ingest_status(caller=Depends(require("admin")), session=Depends(get_session)):
        topics = broker.topic_counts(session, caller.tenant_id) or {}
        docs = dict(session.execute(select(Document.status, func.count()).where(
            Document.tenant_id == caller.tenant_id).group_by(Document.status)).all())
        return {
            "topics": topics,
            "documents": docs,
            "consumer_lag": {  # queue depth, shared across tenants
                "processor": broker.lag(session, "processor", "raw-events"),
                "indexer": broker.lag(session, "indexer", "normalised-events"),
            },
            "searchable_documents": (
                get_index().count(caller.tenant_id) if config.INDEX_BACKEND == "opensearch" else
                session.scalar(select(func.count()).select_from(DocVector).where(DocVector.tenant_id == caller.tenant_id))),
        }

    @app.get("/api/v1/ingest/jobs/{event_offset}")
    def job_status(event_offset: int, caller=Depends(require("admin")), session=Depends(get_session)):
        jobs = session.scalars(
            select(ProcessingJob).join(Document, Document.id == ProcessingJob.document_id)
            .where(ProcessingJob.event_offset == event_offset, Document.tenant_id == caller.tenant_id)).all()
        if not jobs:
            raise HTTPException(404, "no processing job for this offset")
        return [{"stage": j.stage, "status": j.status, "attempts": j.attempts, "error": j.error_message}
                for j in jobs]

    # ---- search
    def compute_search(body: SearchRequest, caller: Caller, session) -> dict:
        mode, degraded, total = body.retrieval_mode, [], None
        if mode == "keyword":
            with stage("bm25"):
                results = keyword_search(session, caller, body.query, body.top_k, body.filters)
        elif mode == "semantic":
            with stage("vector"):
                results = semantic_search(session, get_embedder(), caller, body.query, body.top_k, body.filters)
        else:
            out = hybrid_search(session, get_embedder(), caller, body.query, body.top_k, body.filters,
                                reranker=get_reranker() if body.rerank else None,
                                recency_weight=body.recency_weight, rerank_pool=config.RERANK_POOL)
            results, degraded, total = out["results"], out["degraded"], out["total_candidates"]
        for reason in degraded:
            metrics.DEGRADED.labels(reason).inc()
        return {"results": results, "degraded": degraded, "total": total if total is not None else len(results)}

    def run_search(body: SearchRequest, caller: Caller, session) -> dict:
        started = time.perf_counter()
        generation = get_generation(session, caller.tenant_id)
        key = (caller.tenant_id, hashlib.sha1("|".join(sorted(caller.principals)).encode()).hexdigest(),
               " ".join(body.query.lower().split()), body.retrieval_mode, body.top_k,
               body.filters.model_dump_json(), body.rerank, body.recency_weight, generation)
        with request_timings() as timings:
            with stage("total"):
                try:
                    payload = cache.get(key)
                except Exception:
                    payload = None  # a broken cache must never break search
                hit = payload is not None
                metrics.CACHE.labels("hit" if hit else "miss").inc()
                if not hit:
                    payload = compute_search(body, caller, session)
                    if not payload["degraded"]:
                        try:
                            cache.put(key, payload)
                        except Exception:
                            pass
        audit(session, caller, "search", meta={"query_sha": hashlib.sha256(body.query.encode()).hexdigest()[:12],
                                               "mode": body.retrieval_mode, "results": len(payload["results"])})
        session.commit()
        latency_ms = (time.perf_counter() - started) * 1000
        latencies.append((caller.tenant_id, latency_ms, hit))
        return {
            "query": body.query,
            "retrieval_mode": body.retrieval_mode,
            "results": payload["results"],
            "metadata": {
                "total_candidates": payload["total"],
                "returned_results": len(payload["results"]),
                "retrieval_latency_ms": round(latency_ms, 1),
                "cache_hit": hit,
                "timings_ms": {k: round(v, 1) for k, v in timings.items()},
                "reranking_enabled": (body.rerank and body.retrieval_mode == "hybrid"
                                      and not {"rerank_unavailable", "rerank_busy"} & set(payload["degraded"])),
                "degraded": payload["degraded"],
            },
        }

    @app.post("/api/v1/search")
    def search(body: SearchRequest, caller=Depends(require("viewer")), session=Depends(get_session)):
        return run_search(body, caller, session)

    @app.post("/api/v1/search/keyword")
    def search_keyword(body: SearchRequest, caller=Depends(require("viewer")), session=Depends(get_session)):
        return run_search(body.model_copy(update={"retrieval_mode": "keyword"}), caller, session)

    @app.post("/api/v1/search/semantic")
    def search_semantic(body: SearchRequest, caller=Depends(require("viewer")), session=Depends(get_session)):
        return run_search(body.model_copy(update={"retrieval_mode": "semantic"}), caller, session)

    # ---- documents and permissions
    @app.get("/api/v1/documents/{document_id}")
    def get_document(document_id: str, caller=Depends(require("viewer")), session=Depends(get_session)):
        allowed = select(DocumentACL.document_id).where(DocumentACL.principal.in_(caller.principals))
        doc = session.scalars(select(Document).where(
            Document.id == document_id, Document.tenant_id == caller.tenant_id,
            Document.status == "active", Document.id.in_(allowed))).first()
        loaded = load_documents(session, [document_id]) if doc else {}
        if doc is None or document_id not in loaded:
            raise HTTPException(404, "document not found")  # same answer for missing and forbidden
        audit(session, caller, "document.read", resource_id=document_id)
        session.commit()
        d = loaded[document_id]
        return {"document_id": document_id, "title": d["title"], "source": d["source"], "url": d["url"],
                "content": d["content"], "version": doc.version,
                "source_updated_at": d["updated"].isoformat() if d["updated"] else None}

    @app.get("/api/v1/documents/{document_id}/permissions")
    def list_permissions(document_id: str, caller=Depends(require("admin")), session=Depends(get_session)):
        tenant_document(session, caller, document_id)
        rows = session.scalars(select(DocumentACL).where(DocumentACL.document_id == document_id)).all()
        return [{"id": r.id, "principal": r.principal, "permission": r.permission} for r in rows]

    @app.post("/api/v1/permissions", status_code=201)
    def grant_permission(body: PermissionCreate, caller=Depends(require("admin")), session=Depends(get_session)):
        tenant_document(session, caller, body.document_id)
        kind, _, value = body.principal.partition(":")
        valid = ((kind == "tenant" and value == caller.tenant_id)
                 or (kind == "user" and session.get(Membership, (caller.tenant_id, value)) is not None)
                 or (kind == "group" and bool(value)))
        if not valid:
            raise HTTPException(400, "invalid principal")
        row = session.scalars(select(DocumentACL).where(
            DocumentACL.document_id == body.document_id, DocumentACL.principal == body.principal)).first()
        if row is None:
            row = DocumentACL(document_id=body.document_id, principal=body.principal)
            session.add(row)
            session.flush()
        bump_generation(session, caller.tenant_id)
        audit(session, caller, "permission.grant", resource_id=body.document_id, meta={"principal": body.principal})
        session.commit()
        return {"id": row.id, "document_id": row.document_id, "principal": row.principal}

    @app.delete("/api/v1/permissions/{permission_id}")
    def revoke_permission(permission_id: int, caller=Depends(require("admin")), session=Depends(get_session)):
        row = session.get(DocumentACL, permission_id)
        if row is None:
            raise HTTPException(404, "permission not found")
        tenant_document(session, caller, row.document_id)
        session.delete(row)
        bump_generation(session, caller.tenant_id)
        audit(session, caller, "permission.revoke", resource_id=row.document_id, meta={"principal": row.principal})
        session.commit()
        return {"status": "revoked"}

    # ---- users, groups, keys, audit
    @app.post("/api/v1/users", status_code=201)
    def create_user(body: UserCreate, caller=Depends(require("admin")), session=Depends(get_session)):
        if body.role == "owner" and caller.role != "owner":
            raise HTTPException(403, "only an owner can create owners")
        user_id, key, key_id = create_member(session, caller.tenant_id, body.email, body.role, body.display_name)
        audit(session, caller, "user.create", resource_id=user_id, meta={"role": body.role})
        session.commit()
        return {"user_id": user_id, "role": body.role, "api_key": key, "api_key_id": key_id}

    @app.post("/api/v1/groups/{group_name}/members", status_code=201)
    def add_group_member(group_name: str, body: GroupMemberAdd, caller=Depends(require("admin")),
                         session=Depends(get_session)):
        if session.get(Membership, (caller.tenant_id, body.user_id)) is None:
            raise HTTPException(404, "user not in tenant")
        if session.get(GroupMember, (caller.tenant_id, group_name, body.user_id)) is None:
            session.add(GroupMember(tenant_id=caller.tenant_id, group_name=group_name, user_id=body.user_id))
        bump_generation(session, caller.tenant_id)
        audit(session, caller, "group.add_member", resource_id=group_name, meta={"user_id": body.user_id})
        session.commit()
        return {"group": group_name, "user_id": body.user_id}

    @app.delete("/api/v1/keys/{key_id}")
    def revoke_key(key_id: int, caller=Depends(require("admin")), session=Depends(get_session)):
        row = session.get(ApiKey, key_id)
        if row is None or row.tenant_id != caller.tenant_id:
            raise HTTPException(404, "key not found")
        row.revoked = True
        audit(session, caller, "key.revoke", resource_id=str(key_id))
        session.commit()
        return {"status": "revoked"}

    def percentiles(values: list[float]) -> dict:
        if not values:
            return {"p50": None, "p95": None, "p99": None, "samples": 0}
        p50, p95, p99 = np.percentile(values, [50, 95, 99])
        return {"p50": round(float(p50), 1), "p95": round(float(p95), 1), "p99": round(float(p99), 1),
                "samples": len(values)}

    @app.get("/api/v1/ops/summary")
    def ops_summary(caller=Depends(require("admin")), session=Depends(get_session)):
        mine = [(ms, hit) for tenant, ms, hit in latencies if tenant == caller.tenant_id]
        rows = session.execute(select(Document.received_at, Document.indexed_at).where(
            Document.tenant_id == caller.tenant_id, Document.indexed_at.is_not(None),
            Document.received_at.is_not(None)).order_by(Document.indexed_at.desc()).limit(500)).all()
        return {
            "search_latency_ms": {"all": percentiles([ms for ms, _ in mine]),
                                  "cache_hit": percentiles([ms for ms, h in mine if h]),
                                  "cache_miss": percentiles([ms for ms, h in mine if not h])},
            "cache": cache.stats(),
            "indexing_latency_s": percentiles([max(0.0, (i - r).total_seconds()) for r, i in rows]),
            "consumer_lag": {"processor": broker.lag(session, "processor", "raw-events"),
                             "indexer": broker.lag(session, "indexer", "normalised-events")},
            "documents": dict(session.execute(select(Document.status, func.count()).where(
                Document.tenant_id == caller.tenant_id).group_by(Document.status)).all()),
        }

    @app.get("/api/v1/audit")
    def audit_log(limit: int = 50, caller=Depends(require("admin")), session=Depends(get_session)):
        rows = session.scalars(select(AuditEvent).where(AuditEvent.tenant_id == caller.tenant_id)
                               .order_by(AuditEvent.id.desc()).limit(min(limit, 200))).all()
        return [{"id": r.id, "actor_id": r.actor_id, "action": r.action, "resource_id": r.resource_id,
                 "meta": r.meta, "created_at": r.created_at.isoformat()} for r in rows]

    return app
