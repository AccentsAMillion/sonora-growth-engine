"""
app.py — Sonora Dell UDS Flask Application
===========================================
Main entry point. Run with:
    python app.py

Or via gunicorn for production:
    gunicorn -w 4 -b 0.0.0.0:5000 app:app

Endpoints:
  Chat & Voice
    POST /api/chat                  — Text conversation with Sonora
    POST /api/voice                 — Voice input (audio → transcript → Sonora → TTS)
    POST /api/tts                   — Text → audio stream

  Support Tickets
    GET  /api/tickets               — List tickets (filterable)
    POST /api/tickets               — Ingest new ticket (text/email/voice transcript)
    GET  /api/tickets/<id>          — Ticket detail
    PUT  /api/tickets/<id>          — Update ticket status / assignment
    POST /api/tickets/<id>/escalate — Manually escalate a ticket
    GET  /api/tickets/dashboard     — Ticket stats

  Pipelines
    GET  /api/pipelines             — List pipeline jobs (filterable)
    GET  /api/pipelines/summary     — Aggregated pipeline health
    POST /api/pipelines             — Register a pipeline job

  Onboarding
    GET  /api/onboarding            — List onboarding sessions
    POST /api/onboarding            — Start a new onboarding session
    GET  /api/onboarding/<token>    — Session detail
    PUT  /api/onboarding/<token>    — Update session state

  Annotation Queues
    GET  /api/annotation/queues     — List annotation queues
    POST /api/annotation/queues     — Create queue
    GET  /api/annotation/queues/<id>— Queue detail
    PUT  /api/annotation/queues/<id>— Update queue
    GET  /api/annotation/summary    — Aggregated annotation stats

  Dashboard
    GET  /api/dashboard             — Global dashboard stats
    GET  /api/dashboard/infrastructure — PowerScale + Dataloop live status

  SMS
    POST /api/sms/send              — Send SMS alert

  Webhooks
    POST /api/webhook/servicenow    — Inbound ServiceNow webhook

  Workflows (admin/debug)
    POST /api/workflows/run         — Trigger workflow engine manually
    GET  /api/workflows/summary     — Daily summary text
"""

import logging
import os
import uuid
from datetime import datetime, timezone
from functools import wraps

from flask import Flask, Response, jsonify, request, send_file, stream_with_context
from flask_cors import CORS

import config
from config import print_config_summary
from sonora import data_store as ds
from sonora.agent import SonoraAgent
from sonora.integrations import dataloop as dl_client
from sonora.integrations import get_full_infrastructure_status
from sonora.integrations import powerscale as ps_client
from sonora.integrations import servicenow as sn_client
from sonora.voice import SonoraVoice
from sonora.workflows import WorkflowEngine, schedule_ticket_escalation_check

# ─────────────────────────────────────────────
# App Initialization
# ─────────────────────────────────────────────

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s [%(levelname)s] %(name)s — %(message)s",
)
logger = logging.getLogger(__name__)

app = Flask(__name__)
app.secret_key = config.FLASK_SECRET_KEY

# CORS — allow all origins for API (restrict in production via env)
CORS(app, resources={r"/api/*": {"origins": "*"}})

# Singletons
agent = SonoraAgent()
voice = SonoraVoice()
engine = WorkflowEngine()

# ─────────────────────────────────────────────
# Database + Scheduler Lifecycle
# ─────────────────────────────────────────────

with app.app_context():
    ds.init_db()
    logger.info("Database initialized")


def _start_scheduler():
    """Start APScheduler for background workflow processing."""
    try:
        from apscheduler.schedulers.background import BackgroundScheduler
        scheduler = BackgroundScheduler()
        scheduler.add_job(
            engine.process_queue,
            "interval",
            seconds=config.WORKFLOW_INTERVAL_SECONDS,
            id="workflow_engine",
            replace_existing=True,
            max_instances=1,
        )
        scheduler.start()
        logger.info(f"Workflow scheduler started (interval: {config.WORKFLOW_INTERVAL_SECONDS}s)")
        return scheduler
    except Exception as e:
        logger.warning(f"Could not start scheduler: {e}")
        return None


_scheduler = _start_scheduler()


# ─────────────────────────────────────────────
# Response Helpers
# ─────────────────────────────────────────────

def ok(data: dict | list, status: int = 200) -> Response:
    return jsonify({"success": True, "data": data}), status


def err(message: str, status: int = 400, details: dict = None) -> Response:
    body = {"success": False, "error": message}
    if details:
        body["details"] = details
    return jsonify(body), status


def _now_iso() -> str:
    return datetime.now(timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ")


# ─────────────────────────────────────────────
# Request validation decorator
# ─────────────────────────────────────────────

def require_json(*required_fields):
    """Decorator: ensure request has JSON body with required fields."""
    def decorator(f):
        @wraps(f)
        def wrapper(*args, **kwargs):
            if not request.is_json:
                return err("Request must be JSON", 415)
            data = request.get_json(silent=True) or {}
            missing = [field for field in required_fields if not data.get(field)]
            if missing:
                return err(f"Missing required fields: {', '.join(missing)}", 422)
            return f(*args, **kwargs)
        return wrapper
    return decorator


# ─────────────────────────────────────────────
# ── CHAT & VOICE ─────────────────────────────
# ─────────────────────────────────────────────

@app.route("/api/chat", methods=["POST"])
def chat():
    """
    POST /api/chat
    Body: { message, session_id?, mode? }
    Returns: { response, audio_url?, extracted_data, session_state, agent_mode }

    mode options: triage | pipeline | onboarding | annotation | intelligence
    """
    body = request.get_json(silent=True) or {}
    message = (body.get("message") or "").strip()
    if not message:
        return err("'message' is required", 422)

    session_id = body.get("session_id") or str(uuid.uuid4())
    mode = body.get("mode", "triage")
    if mode not in ("triage", "pipeline", "onboarding", "annotation", "intelligence"):
        mode = "triage"

    result = agent.chat(session_id=session_id, message=message, mode=mode)

    # Optional TTS — attach audio URL if voice is available
    audio_url = None
    if body.get("include_audio") and voice.is_available():
        audio_bytes = voice.synthesize(result["response"])
        if audio_bytes:
            audio_key = str(uuid.uuid4())
            _audio_cache[audio_key] = audio_bytes
            audio_url = f"/api/audio/{audio_key}"

    return ok({
        "session_id": session_id,
        "response": result["response"],
        "audio_url": audio_url,
        "extracted_data": result.get("extracted_data", {}),
        "session_state": result.get("session_state"),
        "agent_mode": result.get("agent_mode"),
        "turn_count": result.get("turn_count"),
    })


@app.route("/api/chat/start", methods=["POST"])
def chat_start():
    """
    POST /api/chat/start
    Body: { mode?, session_id? }
    Returns Sonora's opening message for the given mode.
    """
    body = request.get_json(silent=True) or {}
    session_id = body.get("session_id") or str(uuid.uuid4())
    mode = body.get("mode", "triage")

    result = agent.new_session(session_id=session_id, mode=mode)
    return ok({
        "session_id": session_id,
        "response": result["response"],
        "agent_mode": mode,
    })


# In-memory audio cache (keyed by UUID, cleared periodically)
_audio_cache: dict[str, bytes] = {}


@app.route("/api/audio/<audio_key>")
def serve_audio(audio_key: str):
    """Serve a cached TTS audio file."""
    audio_bytes = _audio_cache.get(audio_key)
    if not audio_bytes:
        return err("Audio not found or expired", 404)
    return Response(audio_bytes, mimetype="audio/mpeg")


@app.route("/api/voice", methods=["POST"])
def voice_endpoint():
    """
    POST /api/voice
    Accepts: multipart/form-data with 'audio' file + optional 'mode', 'session_id'
    OR:       JSON with { transcript, session_id, mode }  (pre-transcribed)
    Returns: { response, audio_url?, transcript, extracted_data }

    Full voice pipeline: audio → Whisper → Sonora agent → TTS → audio bytes
    """
    # ── JSON path (pre-transcribed) ────────────────────────────────────────
    if request.is_json:
        body = request.get_json(silent=True) or {}
        transcript = (body.get("transcript") or "").strip()
        if not transcript:
            return err("'transcript' is required in JSON mode", 422)
        session_id = body.get("session_id") or str(uuid.uuid4())
        mode = body.get("mode", "triage")

        result = agent.chat(session_id=session_id, message=transcript, mode=mode)
        audio_bytes = voice.synthesize(result["response"])
        audio_url = None
        if audio_bytes:
            audio_key = str(uuid.uuid4())
            _audio_cache[audio_key] = audio_bytes
            audio_url = f"/api/audio/{audio_key}"

        return ok({
            "session_id": session_id,
            "transcript": transcript,
            "response": result["response"],
            "audio_url": audio_url,
            "extracted_data": result.get("extracted_data", {}),
            "agent_mode": mode,
        })

    # ── Audio upload path ──────────────────────────────────────────────────
    audio_file = request.files.get("audio")
    if not audio_file:
        return err("No 'audio' file in request", 422)

    session_id = request.form.get("session_id") or str(uuid.uuid4())
    mode = request.form.get("mode", "triage")
    media_type = audio_file.content_type or "audio/mpeg"

    audio_bytes = audio_file.read()
    transcript = voice.transcribe(audio_bytes, media_type=media_type)

    if not transcript:
        return err(
            "Audio transcription failed. No transcription backend available — "
            "please use the JSON mode with a pre-transcribed message.",
            422,
        )

    result = agent.chat(session_id=session_id, message=transcript, mode=mode)
    response_audio = voice.synthesize(result["response"])
    audio_url = None
    if response_audio:
        audio_key = str(uuid.uuid4())
        _audio_cache[audio_key] = response_audio
        audio_url = f"/api/audio/{audio_key}"

    return ok({
        "session_id": session_id,
        "transcript": transcript,
        "response": result["response"],
        "audio_url": audio_url,
        "extracted_data": result.get("extracted_data", {}),
        "agent_mode": mode,
    })


@app.route("/api/tts", methods=["POST"])
def tts():
    """
    POST /api/tts
    Body: { text }
    Returns: audio/mpeg stream
    """
    body = request.get_json(silent=True) or {}
    text = (body.get("text") or "").strip()
    if not text:
        return err("'text' is required", 422)

    audio_bytes = voice.synthesize(text)
    if not audio_bytes:
        return err("TTS not available — configure OPENAI_API_KEY", 503)

    return Response(audio_bytes, mimetype="audio/mpeg")


# ─────────────────────────────────────────────
# ── SUPPORT TICKETS ───────────────────────────
# ─────────────────────────────────────────────

@app.route("/api/tickets", methods=["GET"])
def list_tickets():
    """
    GET /api/tickets
    Query params: status, severity, product, limit (default 100)
    """
    status = request.args.get("status")
    severity = request.args.get("severity")
    product = request.args.get("product")
    limit = min(int(request.args.get("limit", 100)), 500)

    tickets = ds.get_tickets(
        status=status,
        severity=severity,
        product=product,
        limit=limit,
    )
    return ok(tickets)


@app.route("/api/tickets", methods=["POST"])
def create_ticket():
    """
    POST /api/tickets
    Body: { title, description?, source?, product?, severity?,
            customer_name?, customer_email?, customer_company?,
            use_sonora_triage? }

    If use_sonora_triage=true, Sonora's AI brain will analyze the description
    and fill in product, severity, tags, and root_cause_hypothesis.
    """
    body = request.get_json(silent=True) or {}
    title = (body.get("title") or "").strip()
    description = (body.get("description") or "").strip()

    if not title and not description:
        return err("At least 'title' or 'description' is required", 422)

    # Auto-generate title from description if only description provided
    if not title and description:
        title = description[:80] + ("..." if len(description) > 80 else "")

    # Optionally let Sonora triage the ticket
    triage_result: dict = {}
    if body.get("use_sonora_triage") and description:
        triage_session = f"triage_{uuid.uuid4().hex[:8]}"
        triage_result = agent.chat(
            session_id=triage_session,
            message=f"Please triage this support request:\n\n{description}",
            mode="triage",
        )
        triage_data = triage_result.get("extracted_data", {})
        # Fill in fields from triage if not provided in body
        if "ticket" in triage_data:
            t = triage_data["ticket"]
            body.setdefault("product", t.get("product"))
            body.setdefault("severity", t.get("severity"))
            body.setdefault("tags", t.get("tags", []))

    ticket = ds.create_ticket(
        title=title,
        source=body.get("source", "api"),
        product=body.get("product", ""),
        severity=body.get("severity", "P3"),
        description=description,
        customer_name=body.get("customer_name", ""),
        customer_email=body.get("customer_email", ""),
        customer_company=body.get("customer_company", ""),
        tags=body.get("tags", []),
        extracted_meta=body.get("extracted_meta", {}),
    )

    # Sync to ServiceNow (async-friendly — fire and log)
    try:
        sn_result = sn_client.create_incident(ticket)
        if sn_result.get("success") and sn_result.get("sn_ticket_id"):
            ds.update_ticket(ticket["id"], sn_ticket_id=sn_result["sn_ticket_id"])
    except Exception as e:
        logger.warning(f"ServiceNow sync failed for ticket {ticket['id']}: {e}")

    # Schedule escalation check for P1/P2
    if ticket["severity"] in ("P1", "P2"):
        schedule_ticket_escalation_check(ticket["id"], ticket["severity"])

    return ok(ticket, 201)


@app.route("/api/tickets/dashboard", methods=["GET"])
def ticket_dashboard():
    """GET /api/tickets/dashboard — Ticket aggregate stats."""
    return ok(ds.get_ticket_dashboard())


@app.route("/api/tickets/<int:ticket_id>", methods=["GET"])
def get_ticket(ticket_id: int):
    """GET /api/tickets/<id>"""
    ticket = ds.get_ticket(ticket_id)
    if not ticket:
        return err("Ticket not found", 404)
    return ok(ticket)


@app.route("/api/tickets/<int:ticket_id>", methods=["PUT"])
def update_ticket(ticket_id: int):
    """
    PUT /api/tickets/<id>
    Body: any ticket fields to update (status, severity, assigned_to, resolution_notes, etc.)
    """
    body = request.get_json(silent=True) or {}
    allowed_fields = {
        "status", "severity", "assigned_to", "assigned_queue",
        "resolution_notes", "notes", "tags", "extracted_meta",
        "first_response_at", "resolved_at",
    }
    updates = {k: v for k, v in body.items() if k in allowed_fields}
    if not updates:
        return err("No valid fields to update", 422)

    ticket = ds.update_ticket(ticket_id, **updates)
    if not ticket:
        return err("Ticket not found", 404)

    # Sync status change to ServiceNow
    if "status" in updates and ticket.get("sn_ticket_id"):
        try:
            sn_client.update_incident(ticket["sn_ticket_id"], updates)
        except Exception as e:
            logger.warning(f"ServiceNow sync update failed: {e}")

    return ok(ticket)


@app.route("/api/tickets/<int:ticket_id>/escalate", methods=["POST"])
def escalate_ticket(ticket_id: int):
    """POST /api/tickets/<id>/escalate — Manually escalate a ticket."""
    ticket = ds.get_ticket(ticket_id)
    if not ticket:
        return err("Ticket not found", 404)

    if ticket["status"] in ("resolved", "closed"):
        return err("Cannot escalate a resolved or closed ticket", 422)

    body = request.get_json(silent=True) or {}
    reason = body.get("reason", "Manual escalation via Sonora API")

    ds.update_ticket(
        ticket_id,
        status="escalated",
        notes=(ticket.get("notes") or "") + f"\n[Escalated at {_now_iso()}: {reason}]",
    )
    ticket = ds.get_ticket(ticket_id)
    return ok({"ticket": ticket, "escalation_reason": reason})


# ─────────────────────────────────────────────
# ── PIPELINES ────────────────────────────────
# ─────────────────────────────────────────────

@app.route("/api/pipelines", methods=["GET"])
def list_pipelines():
    """
    GET /api/pipelines
    Query params: status, pipeline_type, product, limit
    """
    jobs = ds.get_pipeline_jobs(
        status=request.args.get("status"),
        pipeline_type=request.args.get("pipeline_type"),
        product=request.args.get("product"),
        limit=min(int(request.args.get("limit", 100)), 500),
    )
    return ok(jobs)


@app.route("/api/pipelines/summary", methods=["GET"])
def pipeline_summary():
    """GET /api/pipelines/summary — Aggregated pipeline health."""
    return ok(ds.get_pipeline_summary())


@app.route("/api/pipelines", methods=["POST"])
def create_pipeline_job():
    """
    POST /api/pipelines
    Body: { job_id, pipeline_name, pipeline_type?, product?, status?, cluster_node? }
    Register a new pipeline job (called by pipeline orchestration layer).
    """
    body = request.get_json(silent=True) or {}
    job_id = body.get("job_id") or f"job_{uuid.uuid4().hex[:12]}"
    pipeline_name = (body.get("pipeline_name") or "").strip()

    if not pipeline_name:
        return err("'pipeline_name' is required", 422)

    job = ds.create_pipeline_job(
        job_id=job_id,
        pipeline_name=pipeline_name,
        pipeline_type=body.get("pipeline_type", "ingestion"),
        product=body.get("product", "Data Lakehouse"),
        status=body.get("status", "queued"),
        cluster_node=body.get("cluster_node", ""),
        started_at=body.get("started_at", ""),
    )
    return ok(job, 201)


@app.route("/api/pipelines/<job_id>", methods=["GET"])
def get_pipeline_job(job_id: str):
    """GET /api/pipelines/<job_id>"""
    job = ds.get_pipeline_job(job_id)
    if not job:
        return err("Pipeline job not found", 404)
    return ok(job)


@app.route("/api/pipelines/<job_id>", methods=["PUT"])
def update_pipeline_job(job_id: str):
    """PUT /api/pipelines/<job_id> — Update job status/metrics."""
    body = request.get_json(silent=True) or {}
    allowed = {
        "status", "records_in", "records_out", "records_failed",
        "tables_updated", "bytes_processed", "duration_seconds",
        "error_message", "completed_at",
    }
    updates = {k: v for k, v in body.items() if k in allowed}
    if not updates:
        return err("No valid fields to update", 422)

    job = ds.update_pipeline_job(job_id, **updates)
    if not job:
        return err("Pipeline job not found", 404)

    # Auto-trigger pipeline alert if failure detected
    if updates.get("status") == "failed":
        try:
            from sonora.workflows import schedule_pipeline_check
            schedule_pipeline_check()
        except Exception:
            pass

    return ok(job)


# ─────────────────────────────────────────────
# ── ONBOARDING ───────────────────────────────
# ─────────────────────────────────────────────

@app.route("/api/onboarding", methods=["GET"])
def list_onboarding():
    """GET /api/onboarding — List onboarding sessions."""
    status = request.args.get("status")
    sessions = ds.get_onboarding_sessions(status=status)
    return ok(sessions)


@app.route("/api/onboarding", methods=["POST"])
def create_onboarding():
    """
    POST /api/onboarding
    Body: { customer_name?, customer_email?, customer_company?, product? }
    Creates a new onboarding session and returns Sonora's opener.
    """
    body = request.get_json(silent=True) or {}
    session_token = str(uuid.uuid4())

    session = ds.create_onboarding_session(
        session_token=session_token,
        customer_name=body.get("customer_name", ""),
        customer_email=body.get("customer_email", ""),
        customer_company=body.get("customer_company", ""),
        product=body.get("product", ""),
    )

    # Start conversation
    opener = agent.new_session(session_id=session_token, mode="onboarding")
    session["opener"] = opener["response"]

    return ok(session, 201)


@app.route("/api/onboarding/<session_token>", methods=["GET"])
def get_onboarding(session_token: str):
    """GET /api/onboarding/<token>"""
    session = ds.get_onboarding_session(session_token)
    if not session:
        return err("Onboarding session not found", 404)
    return ok(session)


@app.route("/api/onboarding/<session_token>", methods=["PUT"])
def update_onboarding(session_token: str):
    """PUT /api/onboarding/<token> — Update session fields."""
    body = request.get_json(silent=True) or {}
    allowed = {
        "state", "customer_name", "customer_email", "customer_company",
        "product", "use_case", "data_volume_tb", "current_stack",
        "requirements", "scheduled_call", "assigned_se", "notes", "status",
    }
    updates = {k: v for k, v in body.items() if k in allowed}
    session = ds.update_onboarding_session(session_token, **updates)
    if not session:
        return err("Onboarding session not found", 404)
    return ok(session)


# ─────────────────────────────────────────────
# ── ANNOTATION QUEUES ─────────────────────────
# ─────────────────────────────────────────────

@app.route("/api/annotation/queues", methods=["GET"])
def list_annotation_queues():
    """GET /api/annotation/queues — List queues (filterable by status, priority)."""
    queues = ds.get_annotation_queues(
        status=request.args.get("status"),
        priority=request.args.get("priority"),
    )
    return ok(queues)


@app.route("/api/annotation/summary", methods=["GET"])
def annotation_summary():
    """GET /api/annotation/summary — Aggregated annotation stats."""
    return ok(ds.get_annotation_summary())


@app.route("/api/annotation/queues", methods=["POST"])
def create_annotation_queue():
    """
    POST /api/annotation/queues
    Body: { queue_id?, queue_name, data_type?, total_items?, priority?, assigned_team?, due_date? }
    """
    body = request.get_json(silent=True) or {}
    queue_name = (body.get("queue_name") or "").strip()
    if not queue_name:
        return err("'queue_name' is required", 422)

    queue_id = body.get("queue_id") or f"q_{uuid.uuid4().hex[:10]}"
    queue = ds.create_annotation_queue(
        queue_id=queue_id,
        queue_name=queue_name,
        data_type=body.get("data_type", "image"),
        total_items=int(body.get("total_items", 0)),
        priority=body.get("priority", "P3"),
        assigned_team=body.get("assigned_team", ""),
        due_date=body.get("due_date", ""),
    )

    # Optionally sync to Dataloop
    if body.get("sync_to_dataloop") and body.get("dataloop_dataset_id"):
        try:
            dl_client.create_task(
                queue_name=queue_name,
                dataset_id=body["dataloop_dataset_id"],
                item_ids=body.get("item_ids", []),
            )
        except Exception as e:
            logger.warning(f"Dataloop task sync failed: {e}")

    return ok(queue, 201)


@app.route("/api/annotation/queues/<queue_id>", methods=["GET"])
def get_annotation_queue(queue_id: str):
    """GET /api/annotation/queues/<queue_id>"""
    queue = ds.get_annotation_queue(queue_id)
    if not queue:
        return err("Annotation queue not found", 404)
    return ok(queue)


@app.route("/api/annotation/queues/<queue_id>", methods=["PUT"])
def update_annotation_queue(queue_id: str):
    """PUT /api/annotation/queues/<queue_id>"""
    body = request.get_json(silent=True) or {}
    allowed = {
        "queue_name", "status", "priority", "assigned_team",
        "completed_items", "in_progress_items", "failed_items",
        "total_items", "bottleneck_notes", "due_date",
    }
    updates = {k: v for k, v in body.items() if k in allowed}
    queue = ds.update_annotation_queue(queue_id, **updates)
    if not queue:
        return err("Annotation queue not found", 404)
    return ok(queue)


# ─────────────────────────────────────────────
# ── DASHBOARD ────────────────────────────────
# ─────────────────────────────────────────────

@app.route("/api/dashboard", methods=["GET"])
def dashboard():
    """GET /api/dashboard — Global Sonora UDS dashboard stats."""
    stats = ds.get_dashboard_stats()
    return ok(stats)


@app.route("/api/dashboard/infrastructure", methods=["GET"])
def infrastructure():
    """GET /api/dashboard/infrastructure — Live PowerScale + Dataloop status."""
    infra = get_full_infrastructure_status()
    return ok(infra)


# ─────────────────────────────────────────────
# ── SMS ──────────────────────────────────────
# ─────────────────────────────────────────────

@app.route("/api/sms/send", methods=["POST"])
def send_sms():
    """
    POST /api/sms/send
    Body: { message, to? }
    Send an SMS alert. Requires Twilio credentials in config.
    """
    body = request.get_json(silent=True) or {}
    message = (body.get("message") or "").strip()
    if not message:
        return err("'message' is required", 422)

    if not config.TWILIO_ENABLED:
        return ok({
            "sent": False,
            "mode": "disabled",
            "message": message,
            "note": "Twilio not configured — add TWILIO_* credentials to .env",
        })

    try:
        from twilio.rest import Client
        twilio = Client(config.TWILIO_ACCOUNT_SID, config.TWILIO_AUTH_TOKEN)
        to = body.get("to") or getattr(config, "BUSINESS_PHONE", None)
        if not to:
            return err("'to' number required when BUSINESS_PHONE is not configured", 422)
        sms = twilio.messages.create(
            body=message,
            from_=config.TWILIO_PHONE_NUMBER,
            to=to,
        )
        return ok({"sent": True, "sid": sms.sid, "to": to})
    except Exception as e:
        logger.error(f"SMS send error: {e}")
        return err(f"SMS send failed: {str(e)}", 500)


# ─────────────────────────────────────────────
# ── WEBHOOKS ─────────────────────────────────
# ─────────────────────────────────────────────

@app.route("/api/webhook/servicenow", methods=["POST"])
def webhook_servicenow():
    """
    POST /api/webhook/servicenow
    Receives inbound ServiceNow webhook events (e.g., status changes,
    new incident assignments). Updates local ticket state accordingly.
    """
    payload = request.get_json(silent=True) or {}
    logger.info(f"ServiceNow webhook received: {list(payload.keys())}")

    parsed = sn_client.receive_webhook(payload)
    if "error" in parsed:
        return err(f"Webhook parse error: {parsed['error']}", 422)

    sn_ticket_id = parsed.get("sn_ticket_id")
    if not sn_ticket_id:
        return ok({"message": "No ticket ID in payload — acknowledged but no action taken"})

    # Look up local ticket by SN ID
    conn = ds.get_db()
    row = conn.execute(
        "SELECT * FROM support_tickets WHERE sn_ticket_id = ?", (sn_ticket_id,)
    ).fetchone()

    if row:
        updates = {}
        if parsed.get("status"):
            updates["status"] = parsed["status"]
        if parsed.get("assigned_to"):
            updates["assigned_to"] = parsed["assigned_to"]
        if parsed.get("resolution_notes"):
            updates["resolution_notes"] = parsed["resolution_notes"]
        if updates:
            ds.update_ticket(row["id"], **updates)
        return ok({"message": "Ticket updated", "ticket_id": row["id"], "updates": updates})

    return ok({"message": "Ticket not found locally — SN event acknowledged", "sn_ticket_id": sn_ticket_id})


# ─────────────────────────────────────────────
# ── WORKFLOWS (Admin) ─────────────────────────
# ─────────────────────────────────────────────

@app.route("/api/workflows/run", methods=["POST"])
def run_workflows():
    """
    POST /api/workflows/run
    Body: { type? }  — 'type' can be escalations|annotations|pipelines|sla|all
    Manually trigger workflow execution (for testing / admin use).
    """
    body = request.get_json(silent=True) or {}
    wf_type = body.get("type", "all")

    if wf_type == "escalations":
        result = engine.run_escalations()
    elif wf_type == "annotations":
        result = engine.run_annotation_alerts()
    elif wf_type == "pipelines":
        result = engine.run_pipeline_alerts()
    elif wf_type == "sla":
        result = engine.run_sla_warnings()
    else:
        result = engine.process_queue()

    return ok(result)


@app.route("/api/workflows/summary", methods=["GET"])
def workflow_summary():
    """GET /api/workflows/summary — Daily text summary from Sonora."""
    summary_text = engine.generate_daily_summary()
    return ok({"summary": summary_text, "generated_at": _now_iso()})


# ─────────────────────────────────────────────
# ── HEALTH & META ─────────────────────────────
# ─────────────────────────────────────────────

@app.route("/api/health", methods=["GET"])
def health():
    """GET /api/health — Liveness check."""
    return ok({
        "status": "ok",
        "service": "Sonora Dell UDS",
        "version": "2.0.0",
        "timestamp": _now_iso(),
        "integrations": {
            "openai": bool(config.OPENAI_API_KEY),
            "servicenow": config.SERVICENOW_ENABLED,
            "dataloop": config.DATALOOP_ENABLED,
            "powerscale": config.POWERSCALE_ENABLED,
            "twilio": config.TWILIO_ENABLED,
        },
        "voice_available": voice.is_available(),
    })


@app.route("/api/config", methods=["GET"])
def get_config():
    """GET /api/config — Non-sensitive config summary."""
    return ok({
        "org_name": config.ORG_NAME,
        "team_name": config.TEAM_NAME,
        "tagline": config.SONORA_TAGLINE,
        "supported_products": config.SUPPORTED_PRODUCTS,
        "agent_modes": ["triage", "pipeline", "onboarding", "annotation", "intelligence"],
        "sla_hours": config.SLA_HOURS,
    })


# ─────────────────────────────────────────────
# Error Handlers
# ─────────────────────────────────────────────

@app.errorhandler(404)
def not_found(e):
    return err("Endpoint not found", 404)


@app.errorhandler(405)
def method_not_allowed(e):
    return err("Method not allowed", 405)


@app.errorhandler(500)
def internal_error(e):
    logger.error(f"Unhandled exception: {e}", exc_info=True)
    return err("Internal server error", 500)


# ─────────────────────────────────────────────
# Entry Point
# ─────────────────────────────────────────────

if __name__ == "__main__":
    print_config_summary()
    app.run(
        host="0.0.0.0",
        port=config.FLASK_PORT,
        debug=config.FLASK_DEBUG,
        use_reloader=False,  # Prevents double-scheduler-start in debug mode
    )
