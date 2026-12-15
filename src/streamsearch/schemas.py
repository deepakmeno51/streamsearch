from datetime import date, datetime, timezone
from typing import Literal

from pydantic import BaseModel, Field, model_validator

EventType = Literal["document.created", "document.updated", "document.deleted"]


class Payload(BaseModel):
    title: str = Field(min_length=1, max_length=500)
    content: str = ""
    url: str | None = None


class Event(BaseModel):
    event_id: str
    event_type: EventType
    source: str
    source_record_id: str
    tenant_id: str
    occurred_at: datetime
    received_at: datetime = Field(default_factory=lambda: datetime.now(timezone.utc))
    version: int = Field(ge=1)
    payload: Payload | None = None

    @model_validator(mode="after")
    def payload_required(self):
        if self.event_type != "document.deleted" and self.payload is None:
            raise ValueError("payload is required unless event_type is document.deleted")
        return self


class SourceCreate(BaseModel):
    source_type: str
    source_name: str
    configuration: dict = {}


class SearchFilters(BaseModel):
    source: list[str] | None = None
    date_from: date | None = None  # inclusive, by source_updated_at
    date_to: date | None = None  # inclusive


class SearchRequest(BaseModel):
    query: str = Field(min_length=1, max_length=500)
    retrieval_mode: Literal["hybrid", "keyword", "semantic"] = "hybrid"
    top_k: int = Field(default=10, ge=1, le=50)
    filters: SearchFilters = SearchFilters()
    rerank: bool = False
    recency_weight: float = Field(default=0.0, ge=0.0, le=0.5)


class PermissionCreate(BaseModel):
    document_id: str
    principal: str  # tenant:<id> | user:<id> | group:<name>


class UserCreate(BaseModel):
    email: str
    role: Literal["viewer", "editor", "admin", "owner"] = "viewer"
    display_name: str | None = None


class GroupMemberAdd(BaseModel):
    user_id: str
