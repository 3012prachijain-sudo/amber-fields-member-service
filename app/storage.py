import json
import os
import sqlite3
import uuid
from contextlib import contextmanager
from datetime import date, datetime, timezone
from pathlib import Path


SCHEMA = """
PRAGMA foreign_keys = ON;
CREATE TABLE IF NOT EXISTS members (
    tenant_id TEXT NOT NULL,
    record_id TEXT NOT NULL,
    source TEXT NOT NULL,
    source_member_id TEXT NOT NULL,
    first_name TEXT NOT NULL,
    last_name TEXT NOT NULL,
    sex TEXT,
    birth_year INTEGER,
    preferred_language TEXT,
    phone TEXT,
    care_manager TEXT,
    risk_tier INTEGER,
    open_gaps TEXT NOT NULL,
    last_contact_at TEXT,
    last_contact_outcome TEXT,
    opted_out INTEGER,
    enrollment_status TEXT,
    hard_deleted INTEGER NOT NULL DEFAULT 0,
    source_event_at TEXT,
    source_snapshot_date TEXT,
    source_payload TEXT NOT NULL,
    created_at TEXT NOT NULL,
    updated_at TEXT NOT NULL,
    PRIMARY KEY (tenant_id, record_id),
    UNIQUE (tenant_id, source, source_member_id)
);
CREATE INDEX IF NOT EXISTS idx_members_manager
    ON members (tenant_id, care_manager, risk_tier);
CREATE INDEX IF NOT EXISTS idx_members_contact
    ON members (tenant_id, opted_out, enrollment_status);
CREATE TABLE IF NOT EXISTS contact_outcomes (
    tenant_id TEXT NOT NULL,
    outcome_id TEXT NOT NULL,
    record_id TEXT NOT NULL,
    idempotency_key TEXT NOT NULL,
    actor_id TEXT NOT NULL,
    outcome TEXT NOT NULL,
    created_at TEXT NOT NULL,
    PRIMARY KEY (tenant_id, outcome_id),
    UNIQUE (tenant_id, idempotency_key),
    FOREIGN KEY (tenant_id, record_id) REFERENCES members (tenant_id, record_id)
);
CREATE TABLE IF NOT EXISTS ingest_runs (
    tenant_id TEXT NOT NULL,
    run_id TEXT NOT NULL,
    started_at TEXT NOT NULL,
    completed_at TEXT,
    status TEXT NOT NULL,
    received INTEGER NOT NULL DEFAULT 0,
    inserted INTEGER NOT NULL DEFAULT 0,
    updated INTEGER NOT NULL DEFAULT 0,
    unchanged INTEGER NOT NULL DEFAULT 0,
    rejected INTEGER NOT NULL DEFAULT 0,
    PRIMARY KEY (tenant_id, run_id)
);
CREATE TABLE IF NOT EXISTS rejected_records (
    tenant_id TEXT NOT NULL,
    rejection_id TEXT NOT NULL,
    run_id TEXT NOT NULL,
    reason TEXT NOT NULL,
    rejected_at TEXT NOT NULL,
    PRIMARY KEY (tenant_id, rejection_id),
    FOREIGN KEY (tenant_id, run_id) REFERENCES ingest_runs (tenant_id, run_id)
);
CREATE TABLE IF NOT EXISTS audit_events (
    tenant_id TEXT NOT NULL,
    event_id TEXT NOT NULL,
    actor_id TEXT NOT NULL,
    action TEXT NOT NULL,
    resource_type TEXT NOT NULL,
    resource_ref_hash TEXT,
    occurred_at TEXT NOT NULL,
    PRIMARY KEY (tenant_id, event_id)
);
CREATE TABLE IF NOT EXISTS app_sessions (
    session_hash TEXT PRIMARY KEY,
    tenant_id TEXT NOT NULL,
    actor_id TEXT NOT NULL,
    created_at INTEGER NOT NULL,
    last_seen_at INTEGER NOT NULL
);
CREATE TABLE IF NOT EXISTS claims (
    tenant_id TEXT NOT NULL,
    claim_id TEXT NOT NULL,
    source_member_id TEXT NOT NULL,
    code TEXT NOT NULL,
    service_date TEXT NOT NULL,
    received_date TEXT NOT NULL,
    note TEXT,
    PRIMARY KEY (tenant_id, claim_id)
);
"""


def utc_now() -> str:
    return datetime.now(timezone.utc).isoformat(timespec="seconds").replace("+00:00", "Z")


def connect() -> sqlite3.Connection:
    db_path = Path(os.getenv("DATABASE_PATH", "/tmp/amber-fields.sqlite3"))
    db_path.parent.mkdir(parents=True, exist_ok=True)
    conn = sqlite3.connect(db_path, timeout=15, isolation_level=None)
    conn.row_factory = sqlite3.Row
    conn.execute("PRAGMA foreign_keys = ON")
    conn.execute("PRAGMA busy_timeout = 15000")
    conn.execute("PRAGMA journal_mode = WAL")
    return conn


def initialize() -> None:
    with connect() as conn:
        conn.executescript(SCHEMA)
        columns = {row["name"] for row in conn.execute("PRAGMA table_info(members)")}
        if "hard_deleted" not in columns:
            conn.execute("ALTER TABLE members ADD COLUMN hard_deleted INTEGER NOT NULL DEFAULT 0")


@contextmanager
def transaction():
    conn = connect()
    try:
        conn.execute("BEGIN IMMEDIATE")
        yield conn
        conn.commit()
    except Exception:
        conn.rollback()
        raise
    finally:
        conn.close()


def parse_event_time(record: dict, snapshot_date: str | None) -> str | None:
    raw = record.get("event_time") or record.get("event_at") or record.get("updated_at")
    if raw:
        try:
            parsed = datetime.fromisoformat(str(raw).replace("Z", "+00:00"))
            if parsed.tzinfo is None:
                parsed = parsed.replace(tzinfo=timezone.utc)
            return parsed.astimezone(timezone.utc).isoformat(timespec="seconds").replace("+00:00", "Z")
        except ValueError:
            raise ValueError("invalid_event_time") from None
    if snapshot_date:
        try:
            return date.fromisoformat(snapshot_date).isoformat() + "T00:00:00Z"
        except ValueError:
            raise ValueError("invalid_snapshot_date") from None
    return None


def canonical_json(record: dict) -> str:
    return json.dumps(record, sort_keys=True, separators=(",", ":"), ensure_ascii=True)


def new_record_id() -> str:
    return str(uuid.uuid4())
