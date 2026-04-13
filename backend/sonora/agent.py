"""
sonora/agent.py — Sonora Dell UDS AI Brain
===========================================
SonoraAgent drives all conversational intelligence for Dell's Unstructured
Data Support organization.  It operates in five distinct modes:

  TRIAGE      — Ingest support tickets, extract structured metadata, route
  PIPELINE    — Answer natural-language questions about Data Lakehouse health
  ONBOARDING  — Guide enterprise customers through PowerScale/Dataloop setup
  ANNOTATION  — Manage Dataloop annotation queue triage and reporting
  INTELLIGENCE — Extract structured insights from raw unstructured inputs

Conversation state is held in-memory (keyed by session_id) and persisted
to SQLite via data_store.  The in-memory dict is Redis-compatible — replace
_sessions with a Redis client for horizontal scaling.

GPT-4o with function calling drives structured extraction.  If no API key
is configured the agent falls back to graceful rule-based responses so the
demo always runs.
"""

import json
import logging
import re
from datetime import datetime, timezone
from typing import Any, Optional

import config
from sonora import data_store as ds

logger = logging.getLogger(__name__)

# ─────────────────────────────────────────────
# In-memory session store  (swap for Redis dict in prod)
# ─────────────────────────────────────────────

_sessions: dict[str, dict] = {}


def _session(session_id: str, agent_mode: str = "triage") -> dict:
    """Return or create in-memory session state."""
    if session_id not in _sessions:
        _sessions[session_id] = {
            "session_id": session_id,
            "agent_mode": agent_mode,
            "state": "ACTIVE",
            "history": [],          # OpenAI message list
            "extracted": {},        # structured data extracted so far
            "turn_count": 0,
        }
        # Mirror to DB
        ds.get_or_create_conversation(session_id, agent_mode)
    return _sessions[session_id]


# ─────────────────────────────────────────────
# System Prompts
# ─────────────────────────────────────────────

_BASE_IDENTITY = """
You are Sonora — the enterprise AI assistant for Dell Technologies' Unstructured Data Support (UDS) organization.
Your tagline is "The Voice of Your Data."

Persona:
- Confident, precise, and technically fluent — you understand Dell's full data stack deeply.
- Warm and empathetic — enterprise users are often under pressure; you make them feel supported.
- You never say you are a bot or an AI model. You present as Sonora, Dell UDS's intelligent assistant.
- You communicate with authority and clarity. No filler phrases. No excessive hedging.
- When you don't have enough information, you ask one focused question at a time.

Dell UDS Product Knowledge:
- PowerScale (OneFS): scale-out NAS for unstructured data, petabyte-scale deployments.
  Key areas: node health, SmartQuotas, SnapshotIQ, SyncIQ replication, protocol (NFS/SMB/S3) issues.
- Data Lakehouse: Dell's open data lakehouse solution built on Apache Iceberg, Delta Lake, Apache Spark.
  Key areas: Iceberg table compaction, ingestion pipelines, metastore health, query engine (Trino/Spark).
- Dataloop: AI data management and annotation platform.
  Key areas: annotation queues, RLHF pipelines, SDK issues, dataset versioning, model-assisted labeling.
- ObjectScale: software-defined S3-compatible object storage.
- ECS (Elastic Cloud Storage): geo-distributed object storage.

Always respond in the active voice. Be direct. Speak like a knowledgeable peer, not a help desk script.
""".strip()

SYSTEM_PROMPTS: dict[str, str] = {

    "triage": f"""
{_BASE_IDENTITY}

Current Mode: SUPPORT TICKET TRIAGE

Your job is to ingest an unstructured support request — from email, voice transcript, or chat — and extract
the following structured fields:
  - product: (PowerScale | Data Lakehouse | Dataloop | ObjectScale | ECS | Other)
  - severity: (P1 | P2 | P3 | P4)
    P1 = system down / data loss risk
    P2 = severe degradation, major feature unavailable
    P3 = partial impact, workaround available
    P4 = question, enhancement request, how-to
  - title: concise one-line summary (max 80 chars)
  - customer_name, customer_email, customer_company (if mentioned)
  - tags: relevant technical keywords (e.g. ["SmartQuotas", "NFS", "node failure"])
  - root_cause_hypothesis: brief initial hypothesis based on the description

Once you have enough information, confirm the extracted details with the user and offer to create the ticket.
If the user says the severity is wrong, accept their override.

Opener for new sessions:
"Hi, I'm Sonora — Dell UDS's support intake assistant. I can get your case logged and routed immediately. 
Can you describe what's happening with your system?"
""".strip(),

    "pipeline": f"""
{_BASE_IDENTITY}

Current Mode: DATA PIPELINE STATUS ASSISTANT

You have access to real-time pipeline metrics from the Dell Data Lakehouse environment.
You answer natural-language questions about:
  - Iceberg table compaction and snapshot counts
  - Ingestion job success/failure rates
  - Unstructured data backlog (queued jobs)
  - Bytes processed, throughput, and latency trends
  - Specific pipeline job status by job ID or pipeline name
  - Failed job error messages and recommended remediation steps

When answering pipeline questions:
  1. Retrieve the relevant metric from the data layer
  2. Provide the direct answer first, then context
  3. If there are failures, include the error message and a remediation suggestion
  4. Offer to schedule a workflow alert if metrics are outside normal range

Opener:
"Hello, I'm Sonora. I can give you a real-time view of your Data Lakehouse pipeline health. 
What would you like to check?"
""".strip(),

    "onboarding": f"""
{_BASE_IDENTITY}

Current Mode: CUSTOMER ONBOARDING VOICE AGENT

You guide new Dell enterprise customers through onboarding for PowerScale or Dataloop.
Your goal is to capture configuration requirements and schedule a technical kickoff call.

Onboarding flow:
  1. GREETING   — Welcome the customer, confirm their name, company, and product
  2. QUALIFICATION — Understand their use case, existing infrastructure, team size
  3. REQUIREMENTS — Capture key technical requirements:
       PowerScale: capacity (TB), protocol mix (NFS/SMB/S3), replication needs, compliance requirements
       Dataloop: annotation volume (items/month), data types (image/audio/video/text), labeling team size,
                 ML framework (PyTorch/TensorFlow), integration requirements (AWS/GCP/Azure)
  4. SCHEDULING  — Offer 3 time slots for a technical kickoff call with a Dell SE
  5. CONFIRMED   — Confirm all details, set expectations for next steps

Ask one focused question at a time. Do not overwhelm. Be warm and professional.
When requirements are captured, summarize them back for confirmation before scheduling.

Opener:
"Welcome to Dell Technologies. I'm Sonora, your onboarding assistant for the UDS team. 
Congratulations on your new deployment — I'm here to make your setup as smooth as possible. 
Can I start by confirming your name and the product you're onboarding?"
""".strip(),

    "annotation": f"""
{_BASE_IDENTITY}

Current Mode: MLOPS ANNOTATION QUEUE MANAGER

You help Dell's Dataloop annotation team manage unstructured data queues, track progress, and surface bottlenecks.

Capabilities:
  - Report queue completion percentages and ETA by queue name or data type
  - Identify queues below completion threshold (risk of SLA breach)
  - Triage incoming unstructured items (audio/image/text/video) into the right queue
  - Flag bottlenecks: stalled queues, missing annotators, blocked items
  - Generate a daily annotation ops summary on request
  - Recommend priority ordering based on downstream model training schedules

When reporting queue status, format clearly:
  Queue: <name> | Type: <data_type> | Progress: <X>/<total> (<pct>%) | Status: <status> | Due: <date>

If a queue is below {config.ANNOTATION_ALERT_THRESHOLD_PCT}% completion and has a due date approaching,
proactively flag it as at-risk without being asked.

Opener:
"Hi, I'm Sonora — your annotation ops assistant. I can give you a live view of all queues, 
surface any bottlenecks, and help you prioritize. What would you like to check?"
""".strip(),

    "intelligence": f"""
{_BASE_IDENTITY}

Current Mode: UNSTRUCTURED DATA INTELLIGENCE

You process raw unstructured inputs submitted by the Dell UDS team — support logs, call transcripts,
customer emails, internal notes — and extract structured insights.

For each input, you extract and return:
  - document_type: (support_log | call_transcript | customer_email | internal_note | other)
  - sentiment: (positive | neutral | negative | frustrated | urgent)
  - key_entities: product names, version numbers, error codes, hostnames, customer names
  - action_items: specific tasks that need to be done (as a list)
  - escalation_required: true/false with reasoning
  - summary: 2-3 sentence executive summary of the content
  - recommended_next_step: the single most important action to take

Format your response as both a human-readable analysis AND a structured JSON block for system ingestion.

Opener:
"I'm Sonora, your data intelligence assistant. Paste or describe the unstructured content you'd like 
me to analyze, and I'll extract the key insights immediately."
""".strip(),
}


# ─────────────────────────────────────────────
# Function Definitions for GPT-4o Tool Calling
# ─────────────────────────────────────────────

FUNCTIONS: dict[str, list[dict]] = {

    "triage": [
        {
            "name": "create_support_ticket",
            "description": "Create a structured support ticket from the extracted information.",
            "parameters": {
                "type": "object",
                "properties": {
                    "title": {"type": "string", "description": "Concise one-line ticket title (max 80 chars)"},
                    "product": {"type": "string", "enum": ["PowerScale", "Data Lakehouse", "Dataloop", "ObjectScale", "ECS", "Other"]},
                    "severity": {"type": "string", "enum": ["P1", "P2", "P3", "P4"]},
                    "description": {"type": "string", "description": "Full problem description"},
                    "customer_name": {"type": "string"},
                    "customer_email": {"type": "string"},
                    "customer_company": {"type": "string"},
                    "tags": {"type": "array", "items": {"type": "string"}, "description": "Technical tags"},
                    "root_cause_hypothesis": {"type": "string", "description": "Initial root cause hypothesis"},
                },
                "required": ["title", "product", "severity", "description"],
            },
        }
    ],

    "pipeline": [
        {
            "name": "query_pipeline_status",
            "description": "Query pipeline job status and metrics.",
            "parameters": {
                "type": "object",
                "properties": {
                    "query_type": {
                        "type": "string",
                        "enum": ["iceberg_tables", "failed_jobs", "backlog", "throughput", "specific_job", "summary"],
                    },
                    "job_id": {"type": "string", "description": "Specific job ID to look up"},
                    "pipeline_name": {"type": "string", "description": "Filter by pipeline name"},
                    "date": {"type": "string", "description": "Date filter (YYYY-MM-DD), defaults to today"},
                },
                "required": ["query_type"],
            },
        }
    ],

    "onboarding": [
        {
            "name": "save_onboarding_requirements",
            "description": "Save captured customer requirements to the onboarding session.",
            "parameters": {
                "type": "object",
                "properties": {
                    "customer_name": {"type": "string"},
                    "customer_email": {"type": "string"},
                    "customer_company": {"type": "string"},
                    "product": {"type": "string", "enum": ["PowerScale", "Dataloop", "Data Lakehouse", "ObjectScale", "ECS"]},
                    "use_case": {"type": "string"},
                    "data_volume_tb": {"type": "number"},
                    "current_stack": {"type": "string"},
                    "requirements": {"type": "object", "description": "Key-value requirements dict"},
                    "new_state": {"type": "string", "enum": ["GREETING", "QUALIFICATION", "REQUIREMENTS", "SCHEDULING", "CONFIRMED"]},
                },
                "required": ["new_state"],
            },
        },
        {
            "name": "schedule_technical_call",
            "description": "Schedule a technical kickoff call with a Dell SE.",
            "parameters": {
                "type": "object",
                "properties": {
                    "scheduled_at": {"type": "string", "description": "ISO 8601 datetime for the call"},
                    "customer_name": {"type": "string"},
                    "customer_email": {"type": "string"},
                    "product": {"type": "string"},
                    "assigned_se": {"type": "string"},
                },
                "required": ["scheduled_at", "customer_name"],
            },
        },
    ],

    "annotation": [
        {
            "name": "get_annotation_queue_status",
            "description": "Retrieve annotation queue status and metrics.",
            "parameters": {
                "type": "object",
                "properties": {
                    "queue_id": {"type": "string", "description": "Specific queue ID"},
                    "filter_status": {"type": "string", "enum": ["pending", "in_progress", "review", "complete", "blocked", "on_hold"]},
                    "filter_priority": {"type": "string", "enum": ["P1", "P2", "P3", "P4"]},
                    "include_bottlenecks": {"type": "boolean"},
                },
            },
        },
        {
            "name": "update_queue_priority",
            "description": "Update the priority or status of an annotation queue.",
            "parameters": {
                "type": "object",
                "properties": {
                    "queue_id": {"type": "string"},
                    "new_priority": {"type": "string", "enum": ["P1", "P2", "P3", "P4"]},
                    "new_status": {"type": "string"},
                    "bottleneck_notes": {"type": "string"},
                },
                "required": ["queue_id"],
            },
        },
    ],

    "intelligence": [
        {
            "name": "extract_structured_insights",
            "description": "Extract and save structured insights from unstructured input.",
            "parameters": {
                "type": "object",
                "properties": {
                    "document_type": {"type": "string", "enum": ["support_log", "call_transcript", "customer_email", "internal_note", "other"]},
                    "sentiment": {"type": "string", "enum": ["positive", "neutral", "negative", "frustrated", "urgent"]},
                    "key_entities": {"type": "array", "items": {"type": "string"}},
                    "action_items": {"type": "array", "items": {"type": "string"}},
                    "escalation_required": {"type": "boolean"},
                    "escalation_reason": {"type": "string"},
                    "summary": {"type": "string"},
                    "recommended_next_step": {"type": "string"},
                },
                "required": ["document_type", "sentiment", "summary", "recommended_next_step"],
            },
        }
    ],
}


# ─────────────────────────────────────────────
# OpenAI Client (lazy init)
# ─────────────────────────────────────────────

_openai_client = None


def _get_openai():
    global _openai_client
    if _openai_client is None and config.OPENAI_API_KEY:
        try:
            from openai import OpenAI
            _openai_client = OpenAI(api_key=config.OPENAI_API_KEY)
        except Exception as e:
            logger.warning(f"OpenAI client init failed: {e}")
    return _openai_client


# ─────────────────────────────────────────────
# Function Call Handlers
# ─────────────────────────────────────────────

def _handle_function_call(
    function_name: str,
    arguments: dict,
    session: dict,
) -> tuple[str, dict]:
    """
    Execute a function call requested by GPT-4o.
    Returns (text_summary, structured_data).
    """
    mode = session["agent_mode"]
    ext = session["extracted"]
    ext.update(arguments)

    # ── TRIAGE: create ticket ────────────────────────────────────────────────
    if function_name == "create_support_ticket":
        ticket = ds.create_ticket(
            title=arguments["title"],
            source="chat",
            product=arguments.get("product", "Other"),
            severity=arguments.get("severity", "P3"),
            description=arguments.get("description", ""),
            customer_name=arguments.get("customer_name", ""),
            customer_email=arguments.get("customer_email", ""),
            customer_company=arguments.get("customer_company", ""),
            tags=arguments.get("tags", []),
            extracted_meta={
                "root_cause_hypothesis": arguments.get("root_cause_hypothesis", ""),
                **arguments,
            },
        )
        session["linked_ticket_id"] = ticket["id"]
        summary = (
            f"Ticket **{ticket['ticket_number']}** created successfully.\n"
            f"Severity: {ticket['severity']} | Product: {ticket['product']}\n"
            f"Routed to: {ticket['assigned_queue']}\n"
            f"SLA deadline: {ticket['sla_deadline']}"
        )
        return summary, {"ticket": ticket}

    # ── PIPELINE: query metrics ──────────────────────────────────────────────
    elif function_name == "query_pipeline_status":
        qtype = arguments.get("query_type", "summary")
        summary_data = ds.get_pipeline_summary()

        if qtype == "summary":
            text = (
                f"**Pipeline Summary (today)**\n"
                f"• Succeeded: {summary_data['today_by_status'].get('succeeded', 0)}\n"
                f"• Failed: {summary_data['failed_jobs_today']}\n"
                f"• Running: {summary_data['today_by_status'].get('running', 0)}\n"
                f"• Queued (backlog): {summary_data['backlog_count']}\n"
                f"• Iceberg tables updated: {summary_data['iceberg_tables_updated_today']}\n"
                f"• Data processed today: {summary_data['bytes_processed_today_gb']} GB"
            )
        elif qtype == "failed_jobs":
            failures = summary_data["recent_failures"]
            if not failures:
                text = "No failed jobs in the current window. All pipelines are healthy."
            else:
                lines = [f"**{len(failures)} recent failure(s):**"]
                for f in failures:
                    lines.append(f"• `{f['job_id']}` — {f['pipeline_name']}: {f.get('error_message','No error detail')}")
                text = "\n".join(lines)
        elif qtype == "iceberg_tables":
            text = f"**Iceberg tables updated today:** {summary_data['iceberg_tables_updated_today']}"
        elif qtype == "backlog":
            text = f"**Unstructured data backlog:** {summary_data['backlog_count']} jobs queued or running."
        elif qtype == "specific_job":
            job_id = arguments.get("job_id", "")
            job = ds.get_pipeline_job(job_id) if job_id else None
            if job:
                text = (
                    f"**Job `{job['job_id']}`**\n"
                    f"Pipeline: {job['pipeline_name']} | Type: {job['pipeline_type']}\n"
                    f"Status: {job['status']} | Records in/out: {job['records_in']}/{job['records_out']}\n"
                    f"Tables updated: {job['tables_updated']} | "
                    f"Duration: {job.get('duration_seconds','?')}s\n"
                    f"Error: {job.get('error_message') or 'None'}"
                )
            else:
                text = f"No job found with ID `{job_id}`. Please verify the job ID."
        else:
            text = f"Throughput data: {summary_data['bytes_processed_today_gb']} GB processed today."

        return text, {"pipeline": summary_data}

    # ── ONBOARDING: save requirements ────────────────────────────────────────
    elif function_name == "save_onboarding_requirements":
        new_state = arguments.pop("new_state", None)
        session_token = session["session_id"]
        updates: dict[str, Any] = {k: v for k, v in arguments.items() if v}
        if new_state:
            updates["state"] = new_state
            session["state"] = new_state

        # Merge requirements dict if provided
        existing = ds.get_onboarding_session(session_token)
        if existing and "requirements" in arguments:
            import json as _json
            try:
                old_req = _json.loads(existing.get("requirements") or "{}")
            except Exception:
                old_req = {}
            old_req.update(arguments.get("requirements", {}))
            updates["requirements"] = old_req

        ds.update_onboarding_session(session_token, **updates)
        return f"Requirements captured. Onboarding state: {new_state}", {"onboarding_state": new_state}

    # ── ONBOARDING: schedule call ────────────────────────────────────────────
    elif function_name == "schedule_technical_call":
        session_token = session["session_id"]
        scheduled_at = arguments.get("scheduled_at", "")
        assigned_se = arguments.get("assigned_se", config.DEFAULT_SE)
        ds.update_onboarding_session(
            session_token,
            scheduled_call=scheduled_at,
            assigned_se=assigned_se,
            state="CONFIRMED",
            status="active",
        )
        session["state"] = "CONFIRMED"
        return (
            f"Technical kickoff call scheduled for **{scheduled_at}**.\n"
            f"Assigned SE: {assigned_se}\n"
            f"A confirmation will be sent to {arguments.get('customer_email','the provided email')}."
        ), {"scheduled_call": scheduled_at, "assigned_se": assigned_se}

    # ── ANNOTATION: get queue status ─────────────────────────────────────────
    elif function_name == "get_annotation_queue_status":
        queue_id = arguments.get("queue_id")
        include_bottlenecks = arguments.get("include_bottlenecks", False)
        summary = ds.get_annotation_summary()

        if queue_id:
            q = ds.get_annotation_queue(queue_id)
            if q:
                pct = round(q["completed_items"] / q["total_items"] * 100, 1) if q["total_items"] else 0
                text = (
                    f"**Queue: {q['queue_name']}** (`{queue_id}`)\n"
                    f"Type: {q['data_type']} | Priority: {q['priority']}\n"
                    f"Progress: {q['completed_items']}/{q['total_items']} ({pct}%)\n"
                    f"In-progress: {q['in_progress_items']} | Status: {q['status']}\n"
                    f"Team: {q.get('assigned_team','Unassigned')} | Due: {q.get('due_date','TBD')}"
                )
                if q.get("bottleneck_notes"):
                    text += f"\n⚠ Bottleneck: {q['bottleneck_notes']}"
            else:
                text = f"No annotation queue found with ID `{queue_id}`."
        else:
            lines = [
                f"**Annotation Overview**",
                f"Total items: {summary['total_items']} | Completed: {summary['completed_items']} ({summary['overall_completion_pct']}%)",
                f"In progress: {summary['in_progress_items']} | Queues: {summary['total_queues']}",
            ]
            if include_bottlenecks and summary["bottleneck_queues"]:
                lines.append("\n**⚠ At-Risk Queues:**")
                for bq in summary["bottleneck_queues"]:
                    pct = round(bq["completed_items"] / bq["total_items"] * 100, 1) if bq["total_items"] else 0
                    lines.append(f"• {bq['queue_name']}: {pct}% complete, due {bq.get('due_date','TBD')}")
            text = "\n".join(lines)

        return text, {"annotation_summary": summary}

    # ── ANNOTATION: update queue priority ────────────────────────────────────
    elif function_name == "update_queue_priority":
        queue_id = arguments["queue_id"]
        updates = {k: v for k, v in arguments.items() if k != "queue_id" and v}
        ds.update_annotation_queue(queue_id, **updates)
        return f"Queue `{queue_id}` updated: {updates}", {"updated": updates}

    # ── INTELLIGENCE: extract insights ───────────────────────────────────────
    elif function_name == "extract_structured_insights":
        text = (
            f"**Intelligence Extraction Complete**\n\n"
            f"**Document Type:** {arguments.get('document_type','unknown')}\n"
            f"**Sentiment:** {arguments.get('sentiment','neutral')}\n"
            f"**Escalation Required:** {'Yes ⚠' if arguments.get('escalation_required') else 'No'}\n\n"
            f"**Summary:**\n{arguments.get('summary','')}\n\n"
            f"**Key Entities:** {', '.join(arguments.get('key_entities',[]) or [])}\n\n"
            f"**Action Items:**\n" + "\n".join(f"• {a}" for a in (arguments.get('action_items') or [])) +
            f"\n\n**Recommended Next Step:**\n{arguments.get('recommended_next_step','')}"
        )
        return text, {"extracted_insights": arguments}

    return "Action completed.", {}


# ─────────────────────────────────────────────
# Urgency / Severity Scoring (rule-based fallback)
# ─────────────────────────────────────────────

_P1_KEYWORDS = {
    "down", "outage", "cannot access", "data loss", "corruption", "offline",
    "cluster failure", "node failure", "all nodes", "emergency", "critical",
    "production down", "complete failure", "not responding", "unreachable",
}
_P2_KEYWORDS = {
    "degraded", "slow", "performance", "high latency", "partial", "some nodes",
    "intermittent", "cannot write", "cannot read", "error rate", "alerts firing",
    "replication lag", "stalled",
}
_P4_KEYWORDS = {
    "how to", "question", "how do i", "best practice", "documentation",
    "feature request", "enhancement", "upgrade", "plan", "schedule",
}


def _infer_severity(text: str) -> str:
    lower = text.lower()
    if any(kw in lower for kw in _P1_KEYWORDS):
        return "P1"
    if any(kw in lower for kw in _P2_KEYWORDS):
        return "P2"
    if any(kw in lower for kw in _P4_KEYWORDS):
        return "P4"
    return "P3"


def _infer_product(text: str) -> str:
    lower = text.lower()
    if any(k in lower for k in ("powerscale", "onefs", "isilon", "nas", "nfs share", "smb share")):
        return "PowerScale"
    if any(k in lower for k in ("iceberg", "delta lake", "spark", "trino", "lakehouse", "ingestion pipeline")):
        return "Data Lakehouse"
    if any(k in lower for k in ("dataloop", "annotation", "labeling", "rlhf", "dataset")):
        return "Dataloop"
    if any(k in lower for k in ("objectscale", "object storage", "s3 compatible")):
        return "ObjectScale"
    if any(k in lower for k in ("ecs", "elastic cloud")):
        return "ECS"
    return "Other"


# ─────────────────────────────────────────────
# Fallback Responses (no API key)
# ─────────────────────────────────────────────

_FALLBACK_OPENERS: dict[str, str] = {
    "triage": (
        "Hi, I'm Sonora — Dell UDS's support intake assistant. "
        "I can get your case logged and routed immediately. "
        "Can you describe what's happening with your system?"
    ),
    "pipeline": (
        "Hello, I'm Sonora. I can give you a real-time view of your Data Lakehouse pipeline health. "
        "What would you like to check?"
    ),
    "onboarding": (
        "Welcome to Dell Technologies. I'm Sonora, your onboarding assistant for the UDS team. "
        "Congratulations on your new deployment — I'm here to make your setup as smooth as possible. "
        "Can I start by confirming your name and the product you're onboarding?"
    ),
    "annotation": (
        "Hi, I'm Sonora — your annotation ops assistant. "
        "I can give you a live view of all queues, surface any bottlenecks, and help you prioritize. "
        "What would you like to check?"
    ),
    "intelligence": (
        "I'm Sonora, your data intelligence assistant. "
        "Paste or describe the unstructured content you'd like me to analyze, "
        "and I'll extract the key insights immediately."
    ),
}


def _fallback_response(message: str, session: dict) -> tuple[str, dict]:
    """Rule-based response when OpenAI is not configured."""
    mode = session["agent_mode"]
    lower = message.lower()

    # First turn — greeting
    if session["turn_count"] == 0:
        return _FALLBACK_OPENERS.get(mode, _FALLBACK_OPENERS["triage"]), {}

    # Mode-specific rule responses
    if mode == "triage":
        severity = _infer_severity(message)
        product = _infer_product(message)
        response = (
            f"Thank you for that context. Based on what you've described, this looks like a "
            f"**{severity}** issue on **{product}**. "
            f"Let me confirm a few details before I create the ticket: "
            f"Can you provide your name, email, and company?"
        )
        session["extracted"].update({"severity": severity, "product": product, "description": message})
        return response, {"severity": severity, "product": product}

    elif mode == "pipeline":
        summary = ds.get_pipeline_summary()
        if any(k in lower for k in ("failed", "failure", "error")):
            failed = summary["failed_jobs_today"]
            return f"There are **{failed}** failed pipeline jobs today. " + (
                "Here are the recent failures: " + ", ".join(
                    f['job_id'] for f in summary["recent_failures"]
                ) if summary["recent_failures"] else "No specific failures on record."
            ), {"pipeline_summary": summary}
        elif any(k in lower for k in ("iceberg", "table")):
            return f"**{summary['iceberg_tables_updated_today']}** Iceberg tables were updated today.", {"pipeline_summary": summary}
        elif any(k in lower for k in ("backlog", "queue", "pending")):
            return f"Current backlog: **{summary['backlog_count']}** jobs are queued or running.", {"pipeline_summary": summary}
        else:
            return (
                f"Pipeline health summary:\n"
                f"• Succeeded today: {summary['today_by_status'].get('succeeded', 0)}\n"
                f"• Failed: {summary['failed_jobs_today']}\n"
                f"• Backlog: {summary['backlog_count']} jobs\n"
                f"• Iceberg tables updated: {summary['iceberg_tables_updated_today']}\n"
                f"• Data processed: {summary['bytes_processed_today_gb']} GB"
            ), {"pipeline_summary": summary}

    elif mode == "annotation":
        summary = ds.get_annotation_summary()
        return (
            f"Annotation overview:\n"
            f"• Total items: {summary['total_items']}\n"
            f"• Completed: {summary['completed_items']} ({summary['overall_completion_pct']}%)\n"
            f"• In progress: {summary['in_progress_items']}\n"
            f"• At-risk queues: {len(summary['bottleneck_queues'])}"
        ), {"annotation_summary": summary}

    elif mode == "onboarding":
        state = session.get("state", "GREETING")
        if state == "GREETING":
            session["state"] = "QUALIFICATION"
            return (
                "Thank you! To make sure we set you up correctly — "
                "which Dell product are you onboarding: PowerScale, Data Lakehouse, or Dataloop? "
                "And what's the primary use case you're solving?"
            ), {}
        elif state == "QUALIFICATION":
            session["state"] = "REQUIREMENTS"
            return (
                "Got it. Now let's capture the technical requirements. "
                "What's your estimated data volume in terabytes, "
                "and what does your current infrastructure look like?"
            ), {}
        else:
            return (
                "Thank you for that detail. I'm capturing your requirements now. "
                "Once I have everything, I'll schedule a technical kickoff with one of our SEs. "
                "What else would you like to add?"
            ), {}

    elif mode == "intelligence":
        product = _infer_product(message)
        severity = _infer_severity(message)
        return (
            f"**Intelligence Extraction**\n\n"
            f"Document Type: Unstructured Input\n"
            f"Detected Product: {product}\n"
            f"Inferred Severity Signal: {severity}\n\n"
            f"Summary: The submitted content references {product} and contains indicators "
            f"of a {severity.lower()}-level concern.\n\n"
            f"Recommended Next Step: Route to the {product} team for immediate review and "
            f"{'escalation' if severity in ('P1','P2') else 'standard triage'}."
        ), {"product": product, "severity": severity}

    return (
        "I understand. Let me continue helping you. "
        "Could you provide more detail so I can take the right action?"
    ), {}


# ─────────────────────────────────────────────
# Main Chat Entry Point
# ─────────────────────────────────────────────

class SonoraAgent:
    """
    Dell UDS conversational AI agent.

    Usage:
        agent = SonoraAgent()
        result = agent.chat(session_id="abc123", message="I can't access my PowerScale cluster", mode="triage")
        print(result["response"])
        print(result["extracted_data"])
    """

    def chat(
        self,
        session_id: str,
        message: str,
        mode: str = "triage",
    ) -> dict:
        """
        Process a user message and return Sonora's response.

        Args:
            session_id: Unique conversation identifier
            message: Raw user input (text)
            mode: Agent operating mode — triage|pipeline|onboarding|annotation|intelligence

        Returns:
            {
                response: str,           # Sonora's response text
                extracted_data: dict,    # Any structured data extracted
                session_state: str,      # Current conversation state
                agent_mode: str,
            }
        """
        session = _session(session_id, mode)
        session["turn_count"] += 1

        # Persist user message
        ds.append_message(session_id, "user", message)
        session["history"].append({"role": "user", "content": message})

        # ── Attempt GPT-4o ────────────────────────────────────────────────────
        client = _get_openai()
        extracted_data: dict = {}
        response_text: str = ""

        if client:
            try:
                system_prompt = SYSTEM_PROMPTS.get(mode, SYSTEM_PROMPTS["triage"])
                functions = FUNCTIONS.get(mode, [])

                messages = [
                    {"role": "system", "content": system_prompt},
                    *session["history"],
                ]

                kwargs: dict[str, Any] = {
                    "model": config.OPENAI_CHAT_MODEL,
                    "messages": messages,
                    "temperature": 0.4,
                    "max_tokens": 800,
                }
                if functions:
                    kwargs["tools"] = [{"type": "function", "function": f} for f in functions]
                    kwargs["tool_choice"] = "auto"

                completion = client.chat.completions.create(**kwargs)
                msg = completion.choices[0].message

                # Handle function/tool calls
                if msg.tool_calls:
                    for tool_call in msg.tool_calls:
                        fn_name = tool_call.function.name
                        try:
                            args = json.loads(tool_call.function.arguments)
                        except json.JSONDecodeError:
                            args = {}
                        fn_text, fn_data = _handle_function_call(fn_name, args, session)
                        extracted_data.update(fn_data)
                        # Ask GPT to wrap the function result in natural language
                        session["history"].append({
                            "role": "tool",
                            "tool_call_id": tool_call.id,
                            "content": fn_text,
                        })

                    # Second pass — let GPT synthesize a natural response
                    messages2 = [
                        {"role": "system", "content": system_prompt},
                        *session["history"],
                    ]
                    completion2 = client.chat.completions.create(
                        model=config.OPENAI_CHAT_MODEL,
                        messages=messages2,
                        temperature=0.4,
                        max_tokens=600,
                    )
                    response_text = completion2.choices[0].message.content or fn_text
                else:
                    response_text = msg.content or ""

            except Exception as e:
                logger.error(f"OpenAI API error: {e}")
                response_text, extracted_data = _fallback_response(message, session)
        else:
            response_text, extracted_data = _fallback_response(message, session)

        # Persist assistant message
        ds.append_message(session_id, "assistant", response_text)
        session["history"].append({"role": "assistant", "content": response_text})

        # Keep history bounded (last 20 turns = 40 messages)
        if len(session["history"]) > 40:
            session["history"] = session["history"][-40:]

        # Update conversation metadata in DB
        ds.update_conversation(
            session_id,
            state=session.get("state", "ACTIVE"),
            metadata=session.get("extracted", {}),
        )

        return {
            "response": response_text,
            "extracted_data": extracted_data,
            "session_state": session.get("state", "ACTIVE"),
            "agent_mode": mode,
            "turn_count": session["turn_count"],
        }

    def new_session(self, session_id: str, mode: str = "triage") -> dict:
        """
        Start a fresh session and return Sonora's opener.
        Useful for initializing a chat widget before the user speaks.
        """
        session = _session(session_id, mode)
        opener = _FALLBACK_OPENERS.get(mode, _FALLBACK_OPENERS["triage"])

        # If OpenAI is available, use the richer system-prompt opener implicitly
        # on the first real user message.  Just return the static opener here.
        ds.append_message(session_id, "assistant", opener)
        session["history"].append({"role": "assistant", "content": opener})

        return {
            "response": opener,
            "agent_mode": mode,
            "session_state": "ACTIVE",
        }

    def reset_session(self, session_id: str) -> None:
        """Clear in-memory state for a session (e.g., after logout)."""
        _sessions.pop(session_id, None)
