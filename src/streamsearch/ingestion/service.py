import hashlib
import json

from pydantic import ValidationError
from sqlalchemy.orm import Session

from streamsearch import broker
from streamsearch.cache import bump_generation
from streamsearch.db import Document, DocumentACL
from streamsearch.schemas import Event


def document_id(tenant_id: str, source: str, source_record_id: str) -> str:
    return hashlib.sha256(f"{tenant_id}|{source}|{source_record_id}".encode()).hexdigest()[:32]


def ingest_event(session: Session, raw: dict) -> dict:
    try:
        event = Event.model_validate(raw)
    except ValidationError as exc:
        broker.publish(session, "failed-events", str(raw.get("event_id", "unknown")),
                       {"raw": raw, "errors": json.loads(exc.json())})
        broker.flush()
        session.commit()
        return {"event_id": raw.get("event_id"), "status": "rejected"}

    doc_id = document_id(event.tenant_id, event.source, event.source_record_id)
    doc = session.get(Document, doc_id)

    if doc is not None and event.version <= doc.version:
        return {"event_id": event.event_id, "status": "ignored", "reason": "stale_or_duplicate"}

    if doc is None:
        doc = Document(
            id=doc_id,
            tenant_id=event.tenant_id,
            source=event.source,
            source_record_id=event.source_record_id,
        )
        session.add(doc)
        session.add(DocumentACL(document_id=doc_id, principal=f"tenant:{event.tenant_id}"))

    doc.version = event.version
    doc.source_updated_at = event.occurred_at.replace(tzinfo=None)
    doc.received_at = event.received_at.replace(tzinfo=None)
    if event.event_type == "document.deleted":
        doc.status = "deleted"
        bump_generation(session, event.tenant_id)  # cached results must stop showing it
    else:
        doc.status = "active"
        doc.title = event.payload.title
        doc.content_hash = hashlib.sha256(event.payload.content.encode()).hexdigest()

    broker.publish(session, "raw-events", doc_id, event.model_dump(mode="json"))
    broker.flush()  # produce before the commit: a crash in between only causes a harmless duplicate
    session.commit()
    return {"event_id": event.event_id, "status": "accepted", "document_id": doc_id}
