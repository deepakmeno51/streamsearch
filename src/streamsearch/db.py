from datetime import datetime, timezone

from sqlalchemy import (
    JSON,
    Boolean,
    DateTime,
    Integer,
    LargeBinary,
    String,
    Text,
    UniqueConstraint,
    create_engine,
    event,
    text,
)
from sqlalchemy.orm import DeclarativeBase, Mapped, mapped_column, sessionmaker


def utcnow() -> datetime:
    return datetime.now(timezone.utc).replace(tzinfo=None)  # naive UTC, so SQLite and PostgreSQL store identical values


class Base(DeclarativeBase):
    pass


class DataSource(Base):
    __tablename__ = "data_sources"
    id: Mapped[int] = mapped_column(Integer, primary_key=True, autoincrement=True)
    tenant_id: Mapped[str] = mapped_column(String(64), index=True)
    source_type: Mapped[str] = mapped_column(String(100))
    source_name: Mapped[str] = mapped_column(String(255))
    configuration: Mapped[dict] = mapped_column(JSON, default=dict)
    status: Mapped[str] = mapped_column(String(30), default="active")
    created_at: Mapped[datetime] = mapped_column(DateTime, default=utcnow)


class Document(Base):
    __tablename__ = "documents"
    id: Mapped[str] = mapped_column(String(32), primary_key=True)  # sha256(tenant|source|record)[:32]
    tenant_id: Mapped[str] = mapped_column(String(64), index=True)
    source: Mapped[str] = mapped_column(String(100))
    source_record_id: Mapped[str] = mapped_column(String(255))
    title: Mapped[str | None] = mapped_column(Text)
    content_hash: Mapped[str | None] = mapped_column(String(64))
    version: Mapped[int] = mapped_column(Integer, default=1)
    status: Mapped[str] = mapped_column(String(30), default="active")
    source_updated_at: Mapped[datetime | None] = mapped_column(DateTime)
    received_at: Mapped[datetime | None] = mapped_column(DateTime)
    processed_version: Mapped[int] = mapped_column(Integer, default=0)
    indexed_version: Mapped[int] = mapped_column(Integer, default=0)
    indexed_at: Mapped[datetime | None] = mapped_column(DateTime)


class EventLog(Base):
    """SQLite stand-in for a Kafka topic: append-only, ordered by offset."""

    __tablename__ = "event_log"
    offset: Mapped[int] = mapped_column(Integer, primary_key=True, autoincrement=True)
    topic: Mapped[str] = mapped_column(String(64), index=True)
    key: Mapped[str] = mapped_column(String(255))
    payload: Mapped[dict] = mapped_column(JSON)
    created_at: Mapped[datetime] = mapped_column(DateTime, default=utcnow)


class ConsumerOffset(Base):
    """Last event_log offset a consumer group has finished, per topic."""

    __tablename__ = "consumer_offsets"
    group: Mapped[str] = mapped_column(String(64), primary_key=True)
    topic: Mapped[str] = mapped_column(String(64), primary_key=True)
    offset: Mapped[int] = mapped_column(Integer, default=0)


class ProcessingJob(Base):
    __tablename__ = "processing_jobs"
    id: Mapped[int] = mapped_column(Integer, primary_key=True, autoincrement=True)
    event_offset: Mapped[int] = mapped_column(Integer, index=True)
    document_id: Mapped[str] = mapped_column(String(32), index=True)
    stage: Mapped[str] = mapped_column(String(100), default="normalise")
    status: Mapped[str] = mapped_column(String(30))  # done | skipped | dead_lettered
    attempts: Mapped[int] = mapped_column(Integer, default=1)
    error_message: Mapped[str | None] = mapped_column(Text)
    completed_at: Mapped[datetime] = mapped_column(DateTime, default=utcnow)


class Tenant(Base):
    __tablename__ = "tenants"
    id: Mapped[str] = mapped_column(String(64), primary_key=True)
    name: Mapped[str] = mapped_column(String(255))
    status: Mapped[str] = mapped_column(String(30), default="active")
    created_at: Mapped[datetime] = mapped_column(DateTime, default=utcnow)


class User(Base):
    __tablename__ = "users"
    id: Mapped[str] = mapped_column(String(32), primary_key=True)
    email: Mapped[str] = mapped_column(String(255), unique=True)
    display_name: Mapped[str | None] = mapped_column(String(255))
    created_at: Mapped[datetime] = mapped_column(DateTime, default=utcnow)


class Membership(Base):
    __tablename__ = "tenant_memberships"
    tenant_id: Mapped[str] = mapped_column(String(64), primary_key=True)
    user_id: Mapped[str] = mapped_column(String(32), primary_key=True)
    role: Mapped[str] = mapped_column(String(30))  # owner | admin | editor | viewer


class GroupMember(Base):
    __tablename__ = "group_members"
    tenant_id: Mapped[str] = mapped_column(String(64), primary_key=True)
    group_name: Mapped[str] = mapped_column(String(100), primary_key=True)
    user_id: Mapped[str] = mapped_column(String(32), primary_key=True)


class ApiKey(Base):
    __tablename__ = "api_keys"
    id: Mapped[int] = mapped_column(Integer, primary_key=True, autoincrement=True)
    key_prefix: Mapped[str] = mapped_column(String(16), index=True)
    key_hash: Mapped[str] = mapped_column(String(64))  # sha256 of the full key; the key itself is never stored
    tenant_id: Mapped[str] = mapped_column(String(64), index=True)
    user_id: Mapped[str] = mapped_column(String(32))
    name: Mapped[str] = mapped_column(String(100), default="default")
    revoked: Mapped[bool] = mapped_column(Boolean, default=False)
    created_at: Mapped[datetime] = mapped_column(DateTime, default=utcnow)


class DocumentACL(Base):
    """One row per principal allowed to read a document. Every document starts with its tenant-wide row."""

    __tablename__ = "document_acl"
    __table_args__ = (UniqueConstraint("document_id", "principal"),)
    id: Mapped[int] = mapped_column(Integer, primary_key=True, autoincrement=True)
    document_id: Mapped[str] = mapped_column(String(32), index=True)
    principal: Mapped[str] = mapped_column(String(128))  # tenant:<id> | user:<id> | group:<name>
    permission: Mapped[str] = mapped_column(String(30), default="read")
    created_at: Mapped[datetime] = mapped_column(DateTime, default=utcnow)


class AuditEvent(Base):
    __tablename__ = "audit_events"
    id: Mapped[int] = mapped_column(Integer, primary_key=True, autoincrement=True)
    tenant_id: Mapped[str] = mapped_column(String(64), index=True)
    actor_id: Mapped[str | None] = mapped_column(String(32))
    action: Mapped[str] = mapped_column(String(100))
    resource_id: Mapped[str | None] = mapped_column(String(255))
    meta: Mapped[dict] = mapped_column(JSON, default=dict)
    created_at: Mapped[datetime] = mapped_column(DateTime, default=utcnow)


class TenantGeneration(Base):
    """Bumped whenever a tenant's searchable data or permissions change. Part of every cache key."""

    __tablename__ = "tenant_generations"
    tenant_id: Mapped[str] = mapped_column(String(64), primary_key=True)
    value: Mapped[int] = mapped_column(Integer, default=0)


class DocVector(Base):
    __tablename__ = "doc_vectors"
    document_id: Mapped[str] = mapped_column(String(32), primary_key=True)
    tenant_id: Mapped[str] = mapped_column(String(64), index=True)
    source: Mapped[str] = mapped_column(String(100))
    version: Mapped[int] = mapped_column(Integer)
    embedding: Mapped[bytes] = mapped_column(LargeBinary)


FTS_DDL = (
    "CREATE VIRTUAL TABLE IF NOT EXISTS fts_documents USING fts5("
    "title, content, document_id UNINDEXED, tenant_id UNINDEXED, source UNINDEXED, url UNINDEXED, "
    "tokenize='porter unicode61')"
)

# PostgreSQL has no BM25 function: full-text search ranks with ts_rank_cd over a stored tsvector instead.
FTS_PG_DDL = (
    """CREATE TABLE IF NOT EXISTS fts_documents (
        document_id VARCHAR(32) PRIMARY KEY, tenant_id VARCHAR(64) NOT NULL, source VARCHAR(100), url TEXT,
        title TEXT, content TEXT,
        tsv tsvector GENERATED ALWAYS AS (
            setweight(to_tsvector('english', coalesce(title, '')), 'A') || to_tsvector('english', coalesce(content, ''))
        ) STORED)""",
    "CREATE INDEX IF NOT EXISTS fts_documents_tsv ON fts_documents USING GIN (tsv)",
    "CREATE INDEX IF NOT EXISTS fts_documents_tenant ON fts_documents (tenant_id)",
)
PG_DDL_LOCK = 727274  # API, processor and indexer all start at once; serialise their schema creation


def make_session_factory(database_url: str) -> sessionmaker:
    if database_url.startswith("postgresql://"):
        database_url = "postgresql+psycopg://" + database_url[len("postgresql://"):]
    if database_url.startswith("sqlite"):
        # SQLAlchemy's default pool (5 + 10) is smaller than the API's 40 worker threads: requests queued for
        # a connection and failed after 30 s under load. SQLite connections are cheap, so size the pool to match.
        engine = create_engine(database_url, connect_args={"check_same_thread": False, "timeout": 30},
                               pool_size=64, max_overflow=64)

        @event.listens_for(engine, "connect")
        def _pragmas(dbapi_conn, _record):
            cursor = dbapi_conn.cursor()
            cursor.execute("PRAGMA journal_mode=WAL")  # readers no longer block the writer, or each other
            cursor.execute("PRAGMA synchronous=NORMAL")
            cursor.execute("PRAGMA busy_timeout=30000")
            cursor.close()

        Base.metadata.create_all(engine)
        with engine.begin() as conn:
            conn.exec_driver_sql(FTS_DDL)
    else:
        engine = create_engine(database_url, pool_size=20, max_overflow=20, pool_pre_ping=True)
        with engine.begin() as conn:
            conn.execute(text("SELECT pg_advisory_xact_lock(:k)"), {"k": PG_DDL_LOCK})
            Base.metadata.create_all(conn)
            for statement in FTS_PG_DDL:
                conn.exec_driver_sql(statement)
    return sessionmaker(engine, expire_on_commit=False)


def dialect(session) -> str:
    return session.get_bind().dialect.name
