"""
sonora/workflows.py — Sonora Dell UDS Workflow Engine
======================================================
Automated background workflows triggered on a schedule:

  1. ticket_escalation    — Escalate P1/P2 tickets past SLA thresholds
  2. onboarding_followup  — Send follow-up nudges to stalled onboarding sessions
  3. annotation_alert     — Alert ops team when annotation queues fall behind
  4. pipeline_alert       — Alert team when pipeline failures exceed threshold
  5. sla_breach_warning   — Warn before SLA breach (30 min before deadline)

WorkflowEngine.process_queue() is called by APScheduler every
WORKFLOW_INTERVAL_SECONDS seconds.

All alerts are logged + sent via SMS if Twilio is configured.
Message generation uses Sonora's voice: confident, precise, action-oriented.
"""

import json
import logging
from datetime import datetime, timedelta, timezone
from typing import Optional

import config
from sonora import data_store as ds

logger = logging.getLogger(__name__)


# ─────────────────────────────────────────────
# Message Templates
# Sonora's voice: direct, enterprise-grade, urgent-but-calm
# ─────────────────────────────────────────────

def _ticket_escalation_msg(ticket: dict) -> str:
    return (
        f"[Sonora Alert] Ticket {ticket['ticket_number']} ({ticket['severity']}) "
        f"on {ticket['product']} has exceeded its SLA window and requires immediate attention. "
        f"Customer: {ticket.get('customer_company', 'Unknown')} — "
        f"{ticket.get('title', '')}. "
        f"Queue: {ticket.get('assigned_queue', 'Unassigned')}. "
        f"Escalating to senior support now."
    )


def _onboarding_followup_msg(session: dict) -> str:
    product = session.get("product") or "your Dell product"
    name = session.get("customer_name") or "there"
    return (
        f"Hi {name}, this is Sonora from Dell Technologies UDS. "
        f"I wanted to follow up on your {product} onboarding — "
        f"we're here to help you complete your setup. "
        f"Can we schedule a few minutes to continue? "
        f"Your dedicated SE is ready when you are."
    )


def _annotation_alert_msg(queue: dict) -> str:
    total = queue["total_items"]
    done = queue["completed_items"]
    pct = round(done / total * 100, 1) if total else 0
    return (
        f"[Sonora Alert] Annotation queue '{queue['queue_name']}' "
        f"is at {pct}% completion ({done}/{total} items). "
        f"Priority: {queue['priority']} | Due: {queue.get('due_date','TBD')}. "
        f"Bottleneck: {queue.get('bottleneck_notes','Not specified')}. "
        f"Immediate attention required to avoid SLA breach."
    )


def _pipeline_alert_msg(failures: list) -> str:
    count = len(failures)
    job_ids = ", ".join(f['job_id'] for f in failures[:3])
    return (
        f"[Sonora Alert] {count} pipeline job(s) have failed in the current window. "
        f"Affected jobs: {job_ids}{'...' if count > 3 else ''}. "
        f"Data Lakehouse ingestion may be impacted. "
        f"Review error logs and consider triggering a retry or fallback pipeline."
    )


def _sla_breach_warning_msg(ticket: dict, minutes_remaining: int) -> str:
    return (
        f"[Sonora Warning] Ticket {ticket['ticket_number']} ({ticket['severity']}) "
        f"is approaching its SLA deadline — {minutes_remaining} minutes remaining. "
        f"Product: {ticket['product']} | Customer: {ticket.get('customer_company','Unknown')}. "
        f"Immediate action required."
    )


# ─────────────────────────────────────────────
# SMS Sender (Twilio with graceful fallback)
# ─────────────────────────────────────────────

def _send_sms(message: str, to_number: Optional[str] = None) -> bool:
    """
    Send an SMS alert via Twilio.
    Returns True on success, False if Twilio is not configured or fails.
    """
    if not config.TWILIO_ENABLED:
        logger.info(f"[Twilio disabled] Would send SMS: {message[:80]}...")
        return False

    recipient = to_number or config.BUSINESS_PHONE if hasattr(config, "BUSINESS_PHONE") else None
    if not recipient:
        logger.warning("No SMS recipient configured")
        return False

    try:
        from twilio.rest import Client
        client = Client(config.TWILIO_ACCOUNT_SID, config.TWILIO_AUTH_TOKEN)
        client.messages.create(
            body=message,
            from_=config.TWILIO_PHONE_NUMBER,
            to=recipient,
        )
        logger.info(f"SMS sent to {recipient}: {message[:60]}...")
        return True
    except Exception as e:
        logger.error(f"Twilio SMS send failed: {e}")
        return False


# ─────────────────────────────────────────────
# Individual Workflow Handlers
# ─────────────────────────────────────────────

def _run_ticket_escalation(task: dict) -> dict:
    """
    Escalate a ticket that is:
      - P1 and unresolved past P1_ESCALATION_MINUTES
      - P2 and unresolved past P2_ESCALATION_MINUTES
    """
    ticket_id = task.get("linked_id")
    if not ticket_id:
        return {"status": "skipped", "reason": "no linked ticket"}

    ticket = ds.get_ticket(ticket_id)
    if not ticket:
        return {"status": "skipped", "reason": "ticket not found"}

    if ticket["status"] in ("resolved", "closed", "escalated"):
        return {"status": "skipped", "reason": f"ticket already {ticket['status']}"}

    # Check if still within SLA
    if ticket.get("sla_deadline"):
        try:
            deadline = datetime.fromisoformat(ticket["sla_deadline"].replace("Z", "+00:00"))
            now = datetime.now(timezone.utc)
            if now < deadline:
                return {"status": "skipped", "reason": "SLA not yet breached"}
        except ValueError:
            pass

    # Escalate
    ds.update_ticket(
        ticket_id,
        status="escalated",
        notes=(
            (ticket.get("notes") or "") +
            f"\n[Auto-escalated by Sonora at {datetime.now(timezone.utc).isoformat()}]"
        ),
    )

    msg = _ticket_escalation_msg(ticket)
    _send_sms(msg)
    logger.warning(f"[Escalation] Ticket {ticket['ticket_number']} escalated: {ticket['severity']}")

    return {
        "status": "escalated",
        "ticket_number": ticket["ticket_number"],
        "severity": ticket["severity"],
        "message": msg,
    }


def _run_onboarding_followup(task: dict) -> dict:
    """
    Send a follow-up nudge to a stalled onboarding session.
    """
    session_id = task.get("linked_id")
    if not session_id:
        # Try by token from metadata
        return {"status": "skipped", "reason": "no linked session"}

    # Get all active sessions not updated in ONBOARDING_FOLLOWUP_DAYS days
    sessions = ds.get_onboarding_sessions(status="active")
    cutoff = datetime.now(timezone.utc) - timedelta(days=config.ONBOARDING_FOLLOWUP_DAYS)
    stalled = []
    for s in sessions:
        try:
            updated = datetime.fromisoformat(s["updated_at"].replace("Z", "+00:00"))
            if updated < cutoff and s["state"] not in ("CONFIRMED", "COMPLETE"):
                stalled.append(s)
        except (ValueError, TypeError):
            pass

    results = []
    for s in stalled:
        msg = _onboarding_followup_msg(s)
        sent = _send_sms(msg)
        logger.info(f"[Onboarding follow-up] {s['session_token']}: {msg[:80]}...")
        results.append({
            "session_token": s["session_token"],
            "customer": s.get("customer_name"),
            "message": msg,
            "sms_sent": sent,
        })

    return {"status": "completed", "followups_sent": len(results), "details": results}


def _run_annotation_alert(task: dict) -> dict:
    """
    Alert on annotation queues below completion threshold with approaching deadlines.
    """
    summary = ds.get_annotation_summary()
    bottlenecks = summary.get("bottleneck_queues", [])

    if not bottlenecks:
        return {"status": "ok", "message": "All annotation queues are on track"}

    results = []
    for queue in bottlenecks:
        msg = _annotation_alert_msg(queue)
        _send_sms(msg)
        logger.warning(f"[Annotation Alert] {queue['queue_name']}: {msg[:80]}...")
        results.append({
            "queue_id": queue["queue_id"],
            "queue_name": queue["queue_name"],
            "message": msg,
        })

    return {
        "status": "alerts_sent",
        "bottleneck_count": len(bottlenecks),
        "details": results,
    }


def _run_pipeline_alert(task: dict) -> dict:
    """
    Alert when pipeline failures exceed acceptable threshold.
    """
    summary = ds.get_pipeline_summary()
    failures = summary.get("recent_failures", [])
    failed_count = summary.get("failed_jobs_today", 0)

    # Only alert if failures are significant (more than 2)
    if failed_count < 2:
        return {"status": "ok", "failed_today": failed_count}

    msg = _pipeline_alert_msg(failures)
    _send_sms(msg)
    logger.error(f"[Pipeline Alert] {failed_count} failures: {msg[:80]}...")

    return {
        "status": "alert_sent",
        "failed_count": failed_count,
        "message": msg,
    }


def _run_sla_breach_warning(task: dict) -> dict:
    """
    Send a warning when a ticket is within 30 minutes of SLA breach.
    """
    WARNING_MINUTES = 30
    now = datetime.now(timezone.utc)
    warning_window = now + timedelta(minutes=WARNING_MINUTES)

    # Get all open tickets with SLA deadlines
    open_tickets = ds.get_tickets(status="new") + ds.get_tickets(status="triaged") + \
                   ds.get_tickets(status="assigned") + ds.get_tickets(status="in_progress")

    warnings = []
    for ticket in open_tickets:
        if not ticket.get("sla_deadline"):
            continue
        try:
            deadline = datetime.fromisoformat(ticket["sla_deadline"].replace("Z", "+00:00"))
            if now < deadline <= warning_window:
                minutes_remaining = int((deadline - now).total_seconds() / 60)
                msg = _sla_breach_warning_msg(ticket, minutes_remaining)
                _send_sms(msg)
                logger.warning(f"[SLA Warning] {ticket['ticket_number']}: {minutes_remaining}min remaining")
                warnings.append({
                    "ticket_number": ticket["ticket_number"],
                    "severity": ticket["severity"],
                    "minutes_remaining": minutes_remaining,
                    "message": msg,
                })
        except (ValueError, TypeError):
            continue

    return {
        "status": "completed",
        "warnings_sent": len(warnings),
        "details": warnings,
    }


# ─────────────────────────────────────────────
# Workflow Scheduler Hooks
# (called externally to seed the queue)
# ─────────────────────────────────────────────

def schedule_ticket_escalation_check(ticket_id: int, severity: str) -> None:
    """
    Enqueue an escalation check for a ticket based on its SLA tier.
    Called when a new high-severity ticket is created.
    """
    if severity not in ("P1", "P2"):
        return

    delay_minutes = (
        config.P1_ESCALATION_MINUTES if severity == "P1"
        else config.P2_ESCALATION_MINUTES
    )
    from datetime import timedelta
    scheduled_for = (
        datetime.now(timezone.utc) + timedelta(minutes=delay_minutes)
    ).strftime("%Y-%m-%dT%H:%M:%SZ")

    ds.enqueue_workflow(
        "ticket_escalation",
        scheduled_for,
        linked_id=ticket_id,
        linked_table="support_tickets",
        priority=severity,
    )
    logger.info(f"Escalation check scheduled for ticket {ticket_id} at {scheduled_for}")


def schedule_onboarding_followup() -> None:
    """Enqueue an onboarding follow-up sweep (runs immediately)."""
    now = datetime.now(timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ")
    ds.enqueue_workflow(
        "onboarding_followup",
        now,
        linked_table="onboarding_sessions",
        priority="P3",
    )


def schedule_annotation_check() -> None:
    """Enqueue an annotation queue health check (runs immediately)."""
    now = datetime.now(timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ")
    ds.enqueue_workflow(
        "annotation_alert",
        now,
        linked_table="annotation_queues",
        priority="P3",
    )


def schedule_pipeline_check() -> None:
    """Enqueue a pipeline failure check (runs immediately)."""
    now = datetime.now(timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ")
    ds.enqueue_workflow(
        "pipeline_alert",
        now,
        linked_table="pipeline_jobs",
        priority="P2",
    )


# ─────────────────────────────────────────────
# WorkflowEngine — Main Entry Point
# ─────────────────────────────────────────────

class WorkflowEngine:
    """
    Polls the workflow_queue table and executes any due tasks.
    Invoked by APScheduler every WORKFLOW_INTERVAL_SECONDS.

    Can also be used to manually trigger specific workflows for testing:
        engine = WorkflowEngine()
        engine.run_escalations()
        engine.run_annotation_alerts()
    """

    _HANDLERS = {
        "ticket_escalation": _run_ticket_escalation,
        "onboarding_followup": _run_onboarding_followup,
        "annotation_alert": _run_annotation_alert,
        "pipeline_alert": _run_pipeline_alert,
        "sla_breach_warning": _run_sla_breach_warning,
    }

    def process_queue(self) -> dict:
        """
        Process all due workflow tasks.
        Returns a summary of what ran.
        """
        due = ds.get_due_workflows()
        if not due:
            logger.debug("Workflow queue: nothing due")
            return {"processed": 0}

        results = []
        for task in due:
            workflow_type = task.get("workflow_type", "")
            handler = self._HANDLERS.get(workflow_type)

            if not handler:
                logger.warning(f"Unknown workflow type: {workflow_type}")
                ds.mark_workflow_executed(task["id"], {"status": "unknown_type"})
                continue

            try:
                logger.info(f"Running workflow: {workflow_type} (id={task['id']})")
                result = handler(task)
                ds.mark_workflow_executed(task["id"], result)
                results.append({"type": workflow_type, "result": result})
            except Exception as e:
                logger.error(f"Workflow {workflow_type} failed: {e}", exc_info=True)
                ds.mark_workflow_executed(task["id"], {"status": "error", "error": str(e)})
                results.append({"type": workflow_type, "error": str(e)})

        logger.info(f"Workflow engine processed {len(results)} task(s)")
        return {"processed": len(results), "results": results}

    def run_escalations(self) -> dict:
        """Manually trigger all pending escalation checks."""
        tasks = [t for t in ds.get_due_workflows() if t["workflow_type"] == "ticket_escalation"]
        results = []
        for task in tasks:
            result = _run_ticket_escalation(task)
            ds.mark_workflow_executed(task["id"], result)
            results.append(result)
        return {"escalations_checked": len(results), "results": results}

    def run_annotation_alerts(self) -> dict:
        """Manually trigger annotation queue health check."""
        return _run_annotation_alert({})

    def run_pipeline_alerts(self) -> dict:
        """Manually trigger pipeline failure check."""
        return _run_pipeline_alert({})

    def run_sla_warnings(self) -> dict:
        """Manually trigger SLA breach warning sweep."""
        return _run_sla_breach_warning({})

    def generate_daily_summary(self) -> str:
        """
        Generate a natural-language daily operations summary in Sonora's voice.
        Suitable for sending to the UDS team lead as a morning briefing.
        """
        stats = ds.get_dashboard_stats()
        tickets = stats["tickets"]
        pipelines = stats["pipelines"]
        annotations = stats["annotations"]

        lines = [
            "Good morning. Here is your Sonora UDS Daily Summary:",
            "",
            f"SUPPORT TICKETS",
            f"  Open:          {tickets['by_status'].get('new', 0) + tickets['by_status'].get('triaged', 0) + tickets['by_status'].get('assigned', 0)}",
            f"  P1/P2 Open:    {tickets['critical_open']}",
            f"  SLA Breached:  {tickets['sla_breached']}",
            f"  Total:         {tickets['total']}",
            "",
            f"DATA PIPELINES (today)",
            f"  Succeeded:     {pipelines['today_by_status'].get('succeeded', 0)}",
            f"  Failed:        {pipelines['failed_jobs_today']}",
            f"  Backlog:       {pipelines['backlog_count']} jobs",
            f"  Iceberg Tables Updated: {pipelines['iceberg_tables_updated_today']}",
            f"  Data Processed: {pipelines['bytes_processed_today_gb']} GB",
            "",
            f"ANNOTATION QUEUES",
            f"  Overall Progress: {annotations['overall_completion_pct']}%",
            f"  Items Complete: {annotations['completed_items']} / {annotations['total_items']}",
            f"  At-Risk Queues: {len(annotations['bottleneck_queues'])}",
            "",
            f"ONBOARDING",
            f"  Active Sessions: {stats['onboarding']['active']}",
            f"  Completed:       {stats['onboarding']['complete']}",
        ]

        if tickets["sla_breached"] > 0:
            lines.append(f"\n⚠ ACTION REQUIRED: {tickets['sla_breached']} ticket(s) have breached SLA.")
        if pipelines["failed_jobs_today"] >= 3:
            lines.append(f"\n⚠ ACTION REQUIRED: {pipelines['failed_jobs_today']} pipeline failures today.")
        if annotations["bottleneck_queues"]:
            lines.append(f"\n⚠ ACTION REQUIRED: {len(annotations['bottleneck_queues'])} annotation queue(s) at risk.")

        lines.append("\n— Sonora, The Voice of Your Data")
        return "\n".join(lines)
