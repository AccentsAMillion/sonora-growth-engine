"""
sonora/data_store.py — Sonora Dell UDS Data Layer
==================================================
SQLite-backed persistence for:
  • support_tickets      — ingested support cases from any channel
  • onboarding_sessions  — enterprise customer onboarding state
  • pipeline_jobs        — Data Lakehouse / Iceberg pipeline run records
  • annotation_queues    — Dataloop annotation task tracking
  • conversations        — Sonora session message history

All DB interactions go through this module — no raw SQL in app code.
Thread-safe via WAL mode + thread-local connection pool.
"""

import json
import sqlite3
import threading
from datetime import datetime, timezone
from typing import Any, Optional

import config

# ─────────────────────────────────────────────
# Enumerations (stored as plain strings)
# ─────────────────────────────────────────────

# Ticket severity / priority
SEVERITIES = ("P1", "P2", "P3", "P4")

# Ticket status lifecycle
TICKET_STATUSES = (
    "new", "triaged", "assigned", "in_progress",
    "pending_customer", "resolved", "closed", "escalated",
)

# Source channels Sonora ingests from
TICKET_SOURCES = ("email", "voice", "chat", "servicenow_webhook", "manual", "api")

# Dell UDS products
PRODUCTS = ("PowerScale", "Data Lakehouse", "Dataloop", "ObjectScale", "ECS", "Other")

# Onboarding session states
ONBOARDING_STATES = (
    "GREETING", "QUALIFICATION", "REQUIREMENTS", "SCHEDULING", "CONFIRMED", "ACTIVE", "COMPLETE",
)

# Pipeline job statuses
PIPELINE_STATUSES = (
    "queued", "running", "succeeded", "failed", "retrying", "cancelled", "skipped",
)

# Annotation queue statuses
ANNOTATION_STATUSES = (
    "pending", "in_progress", "review", "complete", "blocked", "on_hold",
)

# Workflow / escalation task types
WORKFLOW_TYPES = (
    "ticket_escalation", "onboarding_followup",
    "annotation_alert", "pipeline_alert", "sla_breach_warning",
)


# ─────────────────────────────────────────────
# Thread-local Connection Pool
# ─────────────────────────────────────────────

_local = threading.local()


def _get_conn() -> sqlite3.Connection:
    """Return a thread-local SQLite connection with WAL mode enabled."""
    if not hasattr(_local, "conn") or _local.conn is None:
        _local.conn = sqlite3.connect(
            config.DATABASE_PATH,
            check_same_thread=False,
            detect_types=sqlite3.PARSE_DECLTYPES | sqlite3.PARSE_COLNAMES,
        )
        _local.conn.row_factory = sqlite3.Row
        _local.conn.execute("PRAGMA journal_mode=WAL")
        _local.conn.execute("PRAGMA foreign_keys=ON")
    return _local.conn


def get_db() -> sqlite3.Connection:
    """Public accessor used by Flask routes."""
    return _get_conn()


# ─────────────────────────────────────────────
# Schema
# ─────────────────────────────────────────────

SCHEMA_SQL = """
-- ── Support Tickets ──────────────────────────────────────────────────────────
CREATE TABLE IF NOT EXISTS support_tickets (
    id              INTEGER  PRIMARY KEY AUTOINCREMENT,
    ticket_number   TEXT     UNIQUE,                    -- e.g. UDS-2024-04813
    sn_ticket_id    TEXT,                               -- ServiceNow sys_id
    source          TEXT     NOT NULL DEFAULT 'chat',   -- email|voice|chat|...
    product         TEXT,                               -- PowerScale|Data Lakehouse|...
    severity        TEXT     NOT NULL DEFAULT 'P3',     -- P1|P2|P3|P4
    status          TEXT     NOT NULL DEFAULT 'new',
    title           TEXT     NOT NULL,
    description     TEXT,                               -- raw unstructured input
    customer_name   TEXT,
    customer_email  TEXT,
    customer_company TEXT,
    assigned_queue  TEXT,                               -- routing destination
    assigned_to     TEXT,                               -- individual SE/tech
    tags            TEXT     DEFAULT '[]',              -- JSON array of extracted tags
    extracted_meta  TEXT     DEFAULT '{}',              -- JSON: structured fields extracted by Sonora
    resolution_notes TEXT,
    sla_deadline    TEXT,                               -- ISO datetime
    first_response_at TEXT,
    resolved_at     TEXT,
    created_at      TEXT     NOT NULL DEFAULT (datetime('now')),
    updated_at      TEXT     NOT NULL DEFAULT (datetime('now'))
);

-- ── Onboarding Sessions ───────────────────────────────────────────────────────
CREATE TABLE IF NOT EXISTS onboarding_sessions (
    id              INTEGER  PRIMARY KEY AUTOINCREMENT,
    session_token   TEXT     UNIQUE NOT NULL,
    state           TEXT     NOT NULL DEFAULT 'GREETING',
    customer_name   TEXT,
    customer_email  TEXT,
    customer_company TEXT,
    product         TEXT,                               -- product being onboarded
    use_case        TEXT,                               -- customer's stated use case
    data_volume_tb  REAL,                               -- estimated data volume
    current_stack   TEXT,                               -- existing data infrastructure
    requirements    TEXT     DEFAULT '{}',              -- JSON: captured requirements
    scheduled_call  TEXT,                               -- ISO datetime for tech call
    assigned_se     TEXT,                               -- Sales Engineer assigned
    notes           TEXT,
    status          TEXT     NOT NULL DEFAULT 'active', -- active|complete|abandoned
    created_at      TEXT     NOT NULL DEFAULT (datetime('now')),
    updated_at      TEXT     NOT NULL DEFAULT (datetime('now'))
);

-- ── Pipeline Jobs ─────────────────────────────────────────────────────────────
CREATE TABLE IF NOT EXISTS pipeline_jobs (
    id              INTEGER  PRIMARY KEY AUTOINCREMENT,
    job_id          TEXT     UNIQUE NOT NULL,           -- e.g. job_iceberg_20240413_001
    pipeline_name   TEXT     NOT NULL,
    pipeline_type   TEXT,                               -- iceberg_compaction|ingestion|etl|export|backup
    product         TEXT     DEFAULT 'Data Lakehouse',
    status          TEXT     NOT NULL DEFAULT 'queued',
    records_in      INTEGER  DEFAULT 0,
    records_out     INTEGER  DEFAULT 0,
    records_failed  INTEGER  DEFAULT 0,
    tables_updated  INTEGER  DEFAULT 0,
    bytes_processed INTEGER  DEFAULT 0,
    duration_seconds INTEGER,
    error_message   TEXT,
    cluster_node    TEXT,
    started_at      TEXT,
    completed_at    TEXT,
    created_at      TEXT     NOT NULL DEFAULT (datetime('now'))
);

-- ── Annotation Queues ────────────────────────────────────────────────────────
CREATE TABLE IF NOT EXISTS annotation_queues (
    id              INTEGER  PRIMARY KEY AUTOINCREMENT,
    queue_id        TEXT     UNIQUE NOT NULL,           -- matches Dataloop project/dataset
    queue_name      TEXT     NOT NULL,
    data_type       TEXT,                               -- audio|image|text|video|lidar
    product         TEXT     DEFAULT 'Dataloop',
    total_items     INTEGER  DEFAULT 0,
    completed_items INTEGER  DEFAULT 0,
    in_progress_items INTEGER DEFAULT 0,
    failed_items    INTEGER  DEFAULT 0,
    status          TEXT     NOT NULL DEFAULT 'pending',
    priority        TEXT     DEFAULT 'P3',
    assigned_team   TEXT,
    bottleneck_notes TEXT,
    due_date        TEXT,
    created_at      TEXT     NOT NULL DEFAULT (datetime('now')),
    updated_at      TEXT     NOT NULL DEFAULT (datetime('now'))
);

-- ── Conversations ────────────────────────────────────────────────────────────
CREATE TABLE IF NOT EXISTS conversations (
    id              INTEGER  PRIMARY KEY AUTOINCREMENT,
    session_id      TEXT     UNIQUE NOT NULL,
    agent_mode      TEXT     NOT NULL DEFAULT 'triage', -- triage|pipeline|onboarding|annotation|intelligence
    linked_ticket_id INTEGER  REFERENCES support_tickets(id),
    linked_session_id INTEGER REFERENCES onboarding_sessions(id),
    messages        TEXT     NOT NULL DEFAULT '[]',     -- JSON array [{role, content, ts}]
    state           TEXT     NOT NULL DEFAULT 'ACTIVE',
    metadata        TEXT     DEFAULT '{}',              -- JSON: extracted entities, intent, etc.
    created_at      TEXT     NOT NULL DEFAULT (datetime('now')),
    updated_at      TEXT     NOT NULL DEFAULT (datetime('now'))
);

-- ── Workflow Queue ────────────────────────────────────────────────────────────
CREATE TABLE IF NOT EXISTS workflow_queue (
    id              INTEGER  PRIMARY KEY AUTOINCREMENT,
    workflow_type   TEXT     NOT NULL,
    linked_id       INTEGER,                            -- ticket_id, onboarding_id, etc.
    linked_table    TEXT,                               -- which table linked_id refers to
    scheduled_for   TEXT     NOT NULL,
    executed_at     TEXT,                               -- NULL = pending
    result          TEXT,                               -- JSON outcome
    priority        TEXT     DEFAULT 'P3',
    created_at      TEXT     NOT NULL DEFAULT (datetime('now'))
);

-- ── Indexes ───────────────────────────────────────────────────────────────────
CREATE INDEX IF NOT EXISTS idx_tickets_status   ON support_tickets(status, severity);
CREATE INDEX IF NOT EXISTS idx_tickets_product  ON support_tickets(product);
CREATE INDEX IF NOT EXISTS idx_tickets_customer ON support_tickets(customer_email);
CREATE INDEX IF NOT EXISTS idx_tickets_number   ON support_tickets(ticket_number);
CREATE INDEX IF NOT EXISTS idx_pipeline_status  ON pipeline_jobs(status, pipeline_type);
CREATE INDEX IF NOT EXISTS idx_pipeline_date    ON pipeline_jobs(created_at);
CREATE INDEX IF NOT EXISTS idx_annotation_status ON annotation_queues(status, priority);
CREATE INDEX IF NOT EXISTS idx_conv_session     ON conversations(session_id);
CREATE INDEX IF NOT EXISTS idx_workflow_due     ON workflow_queue(scheduled_for) WHERE executed_at IS NULL;
"""


def init_db() -> None:
    """Create all tables and indexes. Safe to call on every startup."""
    conn = get_db()
    conn.executescript(SCHEMA_SQL)
    conn.commit()


# ─────────────────────────────────────────────
# Helpers
# ─────────────────────────────────────────────

def _row_to_dict(row: Optional[sqlite3.Row]) -> Optional[dict]:
    return dict(row) if row else None


def _rows_to_list(rows) -> list[dict]:
    return [dict(r) for r in rows]


def _now_iso() -> str:
    return datetime.now(timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ")


def _sla_deadline(severity: str) -> str:
    """Compute SLA deadline ISO timestamp from severity."""
    from datetime import timedelta
    hours = config.SLA_HOURS.get(severity, 24)
    dt = datetime.now(timezone.utc) + timedelta(hours=hours)
    return dt.strftime("%Y-%m-%dT%H:%M:%SZ")


def _ticket_number() -> str:
    """Generate a human-readable ticket number."""
    import random
    return f"UDS-{datetime.now(timezone.utc).strftime('%Y%m%d')}-{random.randint(10000, 99999)}"


# ─────────────────────────────────────────────
# Support Tickets
# ─────────────────────────────────────────────

def create_ticket(
    title: str,
    *,
    source: str = "chat",
    product: str = "",
    severity: str = "P3",
    description: str = "",
    customer_name: str = "",
    customer_email: str = "",
    customer_company: str = "",
    assigned_queue: str = "",
    tags: list | None = None,
    extracted_meta: dict | None = None,
    sn_ticket_id: str = "",
) -> dict:
    """Create a new support ticket and return the full record."""
    conn = get_db()
    now = _now_iso()
    ticket_num = _ticket_number()
    sla = _sla_deadline(severity)
    # Auto-route if no queue provided
    if not assigned_queue:
        key = (product or "").lower()
        assigned_queue = config.ROUTING_MAP.get(key, config.ROUTING_MAP["general"])

    cur = conn.execute(
        """
        INSERT INTO support_tickets
            (ticket_number, sn_ticket_id, source, product, severity, status, title, description,
             customer_name, customer_email, customer_company, assigned_queue,
             tags, extracted_meta, sla_deadline, created_at, updated_at)
        VALUES (?, ?, ?, ?, ?, 'new', ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
        """,
        (
            ticket_num, sn_ticket_id, source, product, severity, title, description,
            customer_name, customer_email, customer_company, assigned_queue,
            json.dumps(tags or []), json.dumps(extracted_meta or {}),
            sla, now, now,
        ),
    )
    conn.commit()
    return get_ticket(cur.lastrowid)


def get_ticket(ticket_id: int) -> Optional[dict]:
    conn = get_db()
    row = conn.execute("SELECT * FROM support_tickets WHERE id = ?", (ticket_id,)).fetchone()
    return _row_to_dict(row)


def get_ticket_by_number(number: str) -> Optional[dict]:
    conn = get_db()
    row = conn.execute(
        "SELECT * FROM support_tickets WHERE ticket_number = ?", (number,)
    ).fetchone()
    return _row_to_dict(row)


def get_tickets(
    *,
    status: Optional[str] = None,
    severity: Optional[str] = None,
    product: Optional[str] = None,
    limit: int = 100,
) -> list[dict]:
    conn = get_db()
    clauses, params = [], []
    if status:
        clauses.append("status = ?"); params.append(status)
    if severity:
        clauses.append("severity = ?"); params.append(severity)
    if product:
        clauses.append("product LIKE ?"); params.append(f"%{product}%")
    where = ("WHERE " + " AND ".join(clauses)) if clauses else ""
    rows = conn.execute(
        f"SELECT * FROM support_tickets {where} ORDER BY created_at DESC LIMIT ?",
        params + [limit],
    ).fetchall()
    return _rows_to_list(rows)


def update_ticket(ticket_id: int, **fields: Any) -> Optional[dict]:
    """Update arbitrary ticket fields. Always bumps updated_at."""
    if not fields:
        return get_ticket(ticket_id)
    # JSON-encode any dict/list values
    for k, v in fields.items():
        if isinstance(v, (dict, list)):
            fields[k] = json.dumps(v)
    fields["updated_at"] = _now_iso()
    set_clause = ", ".join(f"{k} = ?" for k in fields)
    conn = get_db()
    conn.execute(
        f"UPDATE support_tickets SET {set_clause} WHERE id = ?",
        list(fields.values()) + [ticket_id],
    )
    conn.commit()
    return get_ticket(ticket_id)


def get_ticket_dashboard() -> dict:
    """Aggregate ticket stats for the dashboard."""
    conn = get_db()

    # Counts by status
    status_rows = conn.execute(
        "SELECT status, COUNT(*) AS cnt FROM support_tickets GROUP BY status"
    ).fetchall()
    by_status = {r["status"]: r["cnt"] for r in status_rows}

    # Counts by severity
    sev_rows = conn.execute(
        "SELECT severity, COUNT(*) AS cnt FROM support_tickets GROUP BY severity"
    ).fetchall()
    by_severity = {r["severity"]: r["cnt"] for r in sev_rows}

    # Counts by product
    prod_rows = conn.execute(
        "SELECT product, COUNT(*) AS cnt FROM support_tickets WHERE product IS NOT NULL GROUP BY product"
    ).fetchall()
    by_product = {r["product"]: r["cnt"] for r in prod_rows}

    # SLA at-risk (not resolved and past deadline)
    sla_breach = conn.execute(
        """SELECT COUNT(*) AS cnt FROM support_tickets
           WHERE status NOT IN ('resolved','closed')
             AND sla_deadline IS NOT NULL
             AND sla_deadline < datetime('now')"""
    ).fetchone()["cnt"]

    # Open P1/P2 tickets
    critical_open = conn.execute(
        "SELECT COUNT(*) AS cnt FROM support_tickets WHERE severity IN ('P1','P2') AND status NOT IN ('resolved','closed')"
    ).fetchone()["cnt"]

    # Recent tickets
    recent = conn.execute(
        "SELECT * FROM support_tickets ORDER BY created_at DESC LIMIT 5"
    ).fetchall()

    return {
        "by_status": by_status,
        "by_severity": by_severity,
        "by_product": by_product,
        "sla_breached": sla_breach,
        "critical_open": critical_open,
        "total": sum(by_status.values()),
        "recent": _rows_to_list(recent),
    }


# ─────────────────────────────────────────────
# Onboarding Sessions
# ─────────────────────────────────────────────

def create_onboarding_session(
    session_token: str,
    *,
    customer_name: str = "",
    customer_email: str = "",
    customer_company: str = "",
    product: str = "",
) -> dict:
    """Create a new onboarding session."""
    conn = get_db()
    now = _now_iso()
    conn.execute(
        """
        INSERT INTO onboarding_sessions
            (session_token, state, customer_name, customer_email, customer_company, product,
             requirements, created_at, updated_at)
        VALUES (?, 'GREETING', ?, ?, ?, ?, '{}', ?, ?)
        """,
        (session_token, customer_name, customer_email, customer_company, product, now, now),
    )
    conn.commit()
    return get_onboarding_session(session_token)


def get_onboarding_session(session_token: str) -> Optional[dict]:
    conn = get_db()
    row = conn.execute(
        "SELECT * FROM onboarding_sessions WHERE session_token = ?", (session_token,)
    ).fetchone()
    return _row_to_dict(row)


def get_onboarding_sessions(status: Optional[str] = None) -> list[dict]:
    conn = get_db()
    if status:
        rows = conn.execute(
            "SELECT * FROM onboarding_sessions WHERE status = ? ORDER BY created_at DESC",
            (status,),
        ).fetchall()
    else:
        rows = conn.execute(
            "SELECT * FROM onboarding_sessions ORDER BY created_at DESC"
        ).fetchall()
    return _rows_to_list(rows)


def update_onboarding_session(session_token: str, **fields: Any) -> Optional[dict]:
    if not fields:
        return get_onboarding_session(session_token)
    for k, v in fields.items():
        if isinstance(v, (dict, list)):
            fields[k] = json.dumps(v)
    fields["updated_at"] = _now_iso()
    set_clause = ", ".join(f"{k} = ?" for k in fields)
    conn = get_db()
    conn.execute(
        f"UPDATE onboarding_sessions SET {set_clause} WHERE session_token = ?",
        list(fields.values()) + [session_token],
    )
    conn.commit()
    return get_onboarding_session(session_token)


# ─────────────────────────────────────────────
# Pipeline Jobs
# ─────────────────────────────────────────────

def create_pipeline_job(
    job_id: str,
    pipeline_name: str,
    *,
    pipeline_type: str = "ingestion",
    product: str = "Data Lakehouse",
    status: str = "queued",
    cluster_node: str = "",
    started_at: str = "",
) -> dict:
    """Record a new pipeline job."""
    conn = get_db()
    now = _now_iso()
    conn.execute(
        """
        INSERT INTO pipeline_jobs
            (job_id, pipeline_name, pipeline_type, product, status, cluster_node, started_at, created_at)
        VALUES (?, ?, ?, ?, ?, ?, ?, ?)
        """,
        (job_id, pipeline_name, pipeline_type, product, status, cluster_node, started_at or now, now),
    )
    conn.commit()
    return get_pipeline_job(job_id)


def get_pipeline_job(job_id: str) -> Optional[dict]:
    conn = get_db()
    row = conn.execute(
        "SELECT * FROM pipeline_jobs WHERE job_id = ?", (job_id,)
    ).fetchone()
    return _row_to_dict(row)


def get_pipeline_jobs(
    *,
    status: Optional[str] = None,
    pipeline_type: Optional[str] = None,
    product: Optional[str] = None,
    limit: int = 100,
) -> list[dict]:
    conn = get_db()
    clauses, params = [], []
    if status:
        clauses.append("status = ?"); params.append(status)
    if pipeline_type:
        clauses.append("pipeline_type LIKE ?"); params.append(f"%{pipeline_type}%")
    if product:
        clauses.append("product LIKE ?"); params.append(f"%{product}%")
    where = ("WHERE " + " AND ".join(clauses)) if clauses else ""
    rows = conn.execute(
        f"SELECT * FROM pipeline_jobs {where} ORDER BY created_at DESC LIMIT ?",
        params + [limit],
    ).fetchall()
    return _rows_to_list(rows)


def update_pipeline_job(job_id: str, **fields: Any) -> Optional[dict]:
    if not fields:
        return get_pipeline_job(job_id)
    set_clause = ", ".join(f"{k} = ?" for k in fields)
    conn = get_db()
    conn.execute(
        f"UPDATE pipeline_jobs SET {set_clause} WHERE job_id = ?",
        list(fields.values()) + [job_id],
    )
    conn.commit()
    return get_pipeline_job(job_id)


def get_pipeline_summary() -> dict:
    """Aggregated pipeline stats for dashboard / natural-language queries."""
    conn = get_db()
    today = datetime.now(timezone.utc).strftime("%Y-%m-%d")

    # Jobs today
    today_rows = conn.execute(
        "SELECT status, COUNT(*) AS cnt FROM pipeline_jobs WHERE created_at LIKE ? GROUP BY status",
        (f"{today}%",),
    ).fetchall()
    today_by_status = {r["status"]: r["cnt"] for r in today_rows}

    # Iceberg tables updated today
    iceberg_updated = conn.execute(
        """SELECT COALESCE(SUM(tables_updated),0) AS total FROM pipeline_jobs
           WHERE pipeline_type LIKE '%iceberg%' AND created_at LIKE ? AND status = 'succeeded'""",
        (f"{today}%",),
    ).fetchone()["total"]

    # Failed jobs
    failed = conn.execute(
        "SELECT COUNT(*) AS cnt FROM pipeline_jobs WHERE status = 'failed' AND created_at LIKE ?",
        (f"{today}%",),
    ).fetchone()["cnt"]

    # Backlog (queued + running)
    backlog = conn.execute(
        "SELECT COUNT(*) AS cnt FROM pipeline_jobs WHERE status IN ('queued','running')"
    ).fetchone()["cnt"]

    # Bytes processed today
    bytes_today = conn.execute(
        "SELECT COALESCE(SUM(bytes_processed),0) AS total FROM pipeline_jobs WHERE created_at LIKE ? AND status = 'succeeded'",
        (f"{today}%",),
    ).fetchone()["total"]

    # Recent failures
    recent_failures = conn.execute(
        """SELECT job_id, pipeline_name, error_message, created_at
           FROM pipeline_jobs WHERE status = 'failed'
           ORDER BY created_at DESC LIMIT 5"""
    ).fetchall()

    return {
        "today_by_status": today_by_status,
        "iceberg_tables_updated_today": iceberg_updated,
        "failed_jobs_today": failed,
        "backlog_count": backlog,
        "bytes_processed_today_gb": round(bytes_today / (1024**3), 2),
        "recent_failures": _rows_to_list(recent_failures),
    }


# ─────────────────────────────────────────────
# Annotation Queues
# ─────────────────────────────────────────────

def create_annotation_queue(
    queue_id: str,
    queue_name: str,
    *,
    data_type: str = "image",
    total_items: int = 0,
    priority: str = "P3",
    assigned_team: str = "",
    due_date: str = "",
) -> dict:
    """Register an annotation queue."""
    conn = get_db()
    now = _now_iso()
    conn.execute(
        """
        INSERT INTO annotation_queues
            (queue_id, queue_name, data_type, total_items, priority, assigned_team, due_date,
             created_at, updated_at)
        VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?)
        """,
        (queue_id, queue_name, data_type, total_items, priority, assigned_team, due_date, now, now),
    )
    conn.commit()
    return get_annotation_queue(queue_id)


def get_annotation_queue(queue_id: str) -> Optional[dict]:
    conn = get_db()
    row = conn.execute(
        "SELECT * FROM annotation_queues WHERE queue_id = ?", (queue_id,)
    ).fetchone()
    return _row_to_dict(row)


def get_annotation_queues(
    status: Optional[str] = None,
    priority: Optional[str] = None,
) -> list[dict]:
    conn = get_db()
    clauses, params = [], []
    if status:
        clauses.append("status = ?"); params.append(status)
    if priority:
        clauses.append("priority = ?"); params.append(priority)
    where = ("WHERE " + " AND ".join(clauses)) if clauses else ""
    rows = conn.execute(
        f"SELECT * FROM annotation_queues {where} ORDER BY priority, due_date",
        params,
    ).fetchall()
    return _rows_to_list(rows)


def update_annotation_queue(queue_id: str, **fields: Any) -> Optional[dict]:
    if not fields:
        return get_annotation_queue(queue_id)
    fields["updated_at"] = _now_iso()
    set_clause = ", ".join(f"{k} = ?" for k in fields)
    conn = get_db()
    conn.execute(
        f"UPDATE annotation_queues SET {set_clause} WHERE queue_id = ?",
        list(fields.values()) + [queue_id],
    )
    conn.commit()
    return get_annotation_queue(queue_id)


def get_annotation_summary() -> dict:
    """Aggregated annotation stats for the dashboard."""
    conn = get_db()

    queues = conn.execute("SELECT * FROM annotation_queues").fetchall()
    queues_list = _rows_to_list(queues)

    total_items = sum(q["total_items"] for q in queues_list)
    completed_items = sum(q["completed_items"] for q in queues_list)
    in_progress_items = sum(q["in_progress_items"] for q in queues_list)

    overall_pct = round((completed_items / total_items * 100) if total_items else 0, 1)

    # Bottlenecks: queues below threshold and still open
    threshold = config.ANNOTATION_ALERT_THRESHOLD_PCT
    bottlenecks = [
        q for q in queues_list
        if q["total_items"] > 0
        and q["status"] not in ("complete", "on_hold")
        and (q["completed_items"] / q["total_items"] * 100) < threshold
    ]

    return {
        "total_queues": len(queues_list),
        "total_items": total_items,
        "completed_items": completed_items,
        "in_progress_items": in_progress_items,
        "overall_completion_pct": overall_pct,
        "bottleneck_queues": bottlenecks,
        "queues": queues_list,
    }


# ─────────────────────────────────────────────
# Conversations
# ─────────────────────────────────────────────

def get_or_create_conversation(
    session_id: str,
    agent_mode: str = "triage",
) -> dict:
    """Return existing conversation or create a fresh one."""
    conn = get_db()
    row = conn.execute(
        "SELECT * FROM conversations WHERE session_id = ?", (session_id,)
    ).fetchone()
    if row:
        return _row_to_dict(row)
    now = _now_iso()
    conn.execute(
        """
        INSERT INTO conversations
            (session_id, agent_mode, messages, state, metadata, created_at, updated_at)
        VALUES (?, ?, '[]', 'ACTIVE', '{}', ?, ?)
        """,
        (session_id, agent_mode, now, now),
    )
    conn.commit()
    return _row_to_dict(
        conn.execute("SELECT * FROM conversations WHERE session_id = ?", (session_id,)).fetchone()
    )


def append_message(session_id: str, role: str, content: str) -> None:
    """Append a message dict to the conversation JSON log."""
    conn = get_db()
    row = conn.execute(
        "SELECT messages FROM conversations WHERE session_id = ?", (session_id,)
    ).fetchone()
    if not row:
        return
    messages = json.loads(row["messages"])
    messages.append({"role": role, "content": content, "ts": _now_iso()})
    conn.execute(
        "UPDATE conversations SET messages = ?, updated_at = ? WHERE session_id = ?",
        (json.dumps(messages), _now_iso(), session_id),
    )
    conn.commit()


def update_conversation(session_id: str, **fields: Any) -> None:
    if not fields:
        return
    for k, v in fields.items():
        if isinstance(v, (dict, list)):
            fields[k] = json.dumps(v)
    fields["updated_at"] = _now_iso()
    set_clause = ", ".join(f"{k} = ?" for k in fields)
    conn = get_db()
    conn.execute(
        f"UPDATE conversations SET {set_clause} WHERE session_id = ?",
        list(fields.values()) + [session_id],
    )
    conn.commit()


def get_conversation(session_id: str) -> Optional[dict]:
    conn = get_db()
    row = conn.execute(
        "SELECT * FROM conversations WHERE session_id = ?", (session_id,)
    ).fetchone()
    return _row_to_dict(row)


# ─────────────────────────────────────────────
# Workflow Queue
# ─────────────────────────────────────────────

def enqueue_workflow(
    workflow_type: str,
    scheduled_for: str,
    *,
    linked_id: Optional[int] = None,
    linked_table: str = "",
    priority: str = "P3",
) -> dict:
    """Add a task to the workflow queue."""
    conn = get_db()
    now = _now_iso()
    cur = conn.execute(
        """
        INSERT INTO workflow_queue
            (workflow_type, linked_id, linked_table, scheduled_for, priority, created_at)
        VALUES (?, ?, ?, ?, ?, ?)
        """,
        (workflow_type, linked_id, linked_table, scheduled_for, priority, now),
    )
    conn.commit()
    row = conn.execute(
        "SELECT * FROM workflow_queue WHERE id = ?", (cur.lastrowid,)
    ).fetchone()
    return _row_to_dict(row)


def get_due_workflows() -> list[dict]:
    """Return all pending workflow tasks whose scheduled_for <= now."""
    conn = get_db()
    now = _now_iso()
    rows = conn.execute(
        """SELECT * FROM workflow_queue
           WHERE executed_at IS NULL AND scheduled_for <= ?
           ORDER BY priority, scheduled_for""",
        (now,),
    ).fetchall()
    return _rows_to_list(rows)


def mark_workflow_executed(workflow_id: int, result: dict) -> None:
    conn = get_db()
    conn.execute(
        "UPDATE workflow_queue SET executed_at = ?, result = ? WHERE id = ?",
        (_now_iso(), json.dumps(result), workflow_id),
    )
    conn.commit()


# ─────────────────────────────────────────────
# Global Dashboard
# ─────────────────────────────────────────────

def get_dashboard_stats() -> dict:
    """Top-level dashboard: tickets + pipelines + annotations + onboarding."""
    return {
        "tickets": get_ticket_dashboard(),
        "pipelines": get_pipeline_summary(),
        "annotations": get_annotation_summary(),
        "onboarding": {
            "active": len(get_onboarding_sessions(status="active")),
            "complete": len(get_onboarding_sessions(status="complete")),
        },
    }
