"""
seed_data.py — Sonora Dell UDS Demo Data Seeder
================================================
Populates the database with realistic Dell UDS operational data for demos,
development, and testing.  Idempotent — safe to run multiple times.

Run with:
    python seed_data.py

Seeds:
  • 12 realistic HVAC support tickets across all products and severities
  • 8 pipeline jobs (mix of succeeded, failed, running)
  • 6 annotation queues across different data types
  • 3 onboarding sessions at different stages
  • Sample conversations tied to triage and onboarding sessions
  • Workflow queue entries for escalation/alert demos
"""

import json
import sys
import os
from datetime import datetime, timedelta, timezone

# Add project root to path
sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))

import config
from sonora import data_store as ds


def _ago(hours: int = 0, days: int = 0, minutes: int = 0) -> str:
    dt = datetime.now(timezone.utc) - timedelta(hours=hours, days=days, minutes=minutes)
    return dt.strftime("%Y-%m-%dT%H:%M:%SZ")


def _from_now(hours: int = 0, days: int = 0, minutes: int = 0) -> str:
    dt = datetime.now(timezone.utc) + timedelta(hours=hours, days=days, minutes=minutes)
    return dt.strftime("%Y-%m-%dT%H:%M:%SZ")


def seed_tickets():
    """Seed 12 support tickets spanning all products, severities, and statuses."""
    print("Seeding support tickets...")

    tickets_data = [
        # ── P1 — Critical ────────────────────────────────────────────────────
        {
            "title": "PowerScale cluster nodes 5 and 6 unreachable — production NFS mounts failing",
            "description": (
                "Our primary PowerScale cluster (ps-cluster-prod-01) has lost contact with nodes 5 and 6. "
                "All NFS mounts to /ifs/data/analytics are failing with 'Connection refused'. "
                "This is blocking 40+ data science workloads. Estimated 800TB of data inaccessible. "
                "We are running OneFS 9.4.0. Last reboot was 3 months ago. "
                "No hardware changes in the past week. Need immediate assistance."
            ),
            "source": "email",
            "product": "PowerScale",
            "severity": "P1",
            "status": "assigned",
            "customer_name": "Priya Sharma",
            "customer_email": "priya.sharma@globalfinance.com",
            "customer_company": "Global Finance Corp",
            "assigned_queue": "UDS-PowerScale",
            "assigned_to": "Marcus Webb",
            "tags": json.dumps(["NFS", "node failure", "OneFS 9.4", "production outage"]),
            "extracted_meta": json.dumps({
                "onefs_version": "9.4.0",
                "affected_nodes": [5, 6],
                "protocol": "NFS",
                "data_at_risk_tb": 800,
                "root_cause_hypothesis": "Node disk or network interface failure; possible journal corruption",
            }),
            "sla_deadline": _from_now(minutes=15),  # Nearly breached P1 SLA
            "first_response_at": _ago(minutes=45),
        },
        {
            "title": "Dataloop annotation pipeline completely halted — RLHF training blocked",
            "description": (
                "Our Dataloop annotation pipeline for the RLHF training project has completely stopped. "
                "The SDK throws: 'DatalooException: Dataset locked for write — concurrent modification error'. "
                "We have 3 annotators blocked and a model training run scheduled in 6 hours. "
                "Dataset ID: ds_rlhf_prod_v4. Project: LLM-Safety-Q2."
            ),
            "source": "chat",
            "product": "Dataloop",
            "severity": "P1",
            "status": "in_progress",
            "customer_name": "Jordan Okafor",
            "customer_email": "j.okafor@airesearchlab.io",
            "customer_company": "AI Research Lab",
            "assigned_queue": "UDS-Dataloop",
            "assigned_to": "Elena Vasquez",
            "tags": json.dumps(["RLHF", "SDK", "concurrent modification", "dataset lock", "training blocked"]),
            "extracted_meta": json.dumps({
                "dataset_id": "ds_rlhf_prod_v4",
                "project": "LLM-Safety-Q2",
                "annotators_blocked": 3,
                "training_deadline_hours": 6,
                "error_code": "concurrent_modification",
                "root_cause_hypothesis": "Dataset version conflict from concurrent SDK writes; lock not released properly",
            }),
            "sla_deadline": _from_now(hours=1),
            "first_response_at": _ago(minutes=20),
        },

        # ── P2 — High ────────────────────────────────────────────────────────
        {
            "title": "Data Lakehouse Iceberg compaction job failing — table fragmentation growing",
            "description": (
                "Our daily Iceberg compaction job (job_iceberg_analytics_main) has been failing for 2 days. "
                "Error: 'CompactionFailure: Unable to acquire catalog lock — metastore timeout after 30s'. "
                "Table fragmentation for analytics.events_partitioned is now at 94,000 files. "
                "Query latency has increased 3x. Trino queries now timing out for the analytics team."
            ),
            "source": "email",
            "product": "Data Lakehouse",
            "severity": "P2",
            "status": "triaged",
            "customer_name": "Sarah Chen",
            "customer_email": "schen@datascienceco.com",
            "customer_company": "DataScience Co",
            "assigned_queue": "UDS-Lakehouse",
            "tags": json.dumps(["Iceberg", "compaction", "metastore", "fragmentation", "Trino", "latency"]),
            "extracted_meta": json.dumps({
                "job_name": "job_iceberg_analytics_main",
                "table": "analytics.events_partitioned",
                "file_count": 94000,
                "latency_increase_factor": 3,
                "error": "metastore timeout",
                "root_cause_hypothesis": "Metastore lock contention from competing compaction processes or stale lock from crashed job",
            }),
            "sla_deadline": _from_now(hours=2),
            "first_response_at": _ago(hours=1),
        },
        {
            "title": "PowerScale SmartQuota on /ifs/data/ml exceeded — write failures",
            "description": (
                "The SmartQuota on /ifs/data/ml has been exceeded. "
                "Hard limit: 50TB. Current usage: 52.3TB. "
                "All write operations to this directory are failing with EDQUOT. "
                "Our ML training data pipelines are backing up. "
                "We need either a temporary quota increase or guidance on cleaning up stale datasets."
            ),
            "source": "email",
            "product": "PowerScale",
            "severity": "P2",
            "status": "pending_customer",
            "customer_name": "Dmitri Volkov",
            "customer_email": "d.volkov@mlplatform.de",
            "customer_company": "ML Platform GmbH",
            "assigned_queue": "UDS-PowerScale",
            "assigned_to": "Marcus Webb",
            "tags": json.dumps(["SmartQuota", "EDQUOT", "write failure", "capacity"]),
            "extracted_meta": json.dumps({
                "quota_path": "/ifs/data/ml",
                "hard_limit_tb": 50,
                "current_usage_tb": 52.3,
                "error": "EDQUOT",
                "root_cause_hypothesis": "Quota enforcement blocking writes; review dataset retention policy",
            }),
            "sla_deadline": _from_now(hours=3),
            "first_response_at": _ago(hours=2),
        },
        {
            "title": "ObjectScale S3 multipart upload failures — objects > 5GB not completing",
            "description": (
                "We are seeing consistent failures for S3 multipart uploads larger than 5GB on our ObjectScale cluster. "
                "Error: 'EntityTooLarge: Object too large for current configuration'. "
                "This worked correctly last week. No config changes on our end. "
                "Affecting our backup and archival pipeline."
            ),
            "source": "voice",
            "product": "ObjectScale",
            "severity": "P2",
            "status": "assigned",
            "customer_name": "Amara Nwosu",
            "customer_email": "anwosu@cloudarchive.net",
            "customer_company": "CloudArchive Inc",
            "assigned_queue": "UDS-ObjectScale",
            "tags": json.dumps(["S3", "multipart upload", "ObjectScale", "EntityTooLarge", "backup"]),
            "extracted_meta": json.dumps({
                "error_code": "EntityTooLarge",
                "threshold_gb": 5,
                "root_cause_hypothesis": "ObjectScale part size configuration or max object size setting changed in recent update",
            }),
            "sla_deadline": _from_now(hours=4),
        },

        # ── P3 — Medium ───────────────────────────────────────────────────────
        {
            "title": "Dataloop model-assisted labeling accuracy dropped below threshold",
            "description": (
                "Since last week's SDK update to v1.78.2, our model-assisted labeling (MAL) predictions "
                "for the pedestrian detection dataset have dropped from 91% confidence to 74%. "
                "We're seeing significantly more items requiring manual review. "
                "The model hasn't changed — only the SDK was updated."
            ),
            "source": "chat",
            "product": "Dataloop",
            "severity": "P3",
            "status": "new",
            "customer_name": "Fatima Al-Hassan",
            "customer_email": "f.alhassan@autodriving.com",
            "customer_company": "AutoDriving Systems",
            "assigned_queue": "UDS-Dataloop",
            "tags": json.dumps(["MAL", "model-assisted labeling", "SDK v1.78.2", "accuracy regression"]),
            "extracted_meta": json.dumps({
                "sdk_version": "v1.78.2",
                "confidence_before": 0.91,
                "confidence_after": 0.74,
                "dataset": "pedestrian_detection_prod",
                "root_cause_hypothesis": "SDK v1.78.2 changed MAL threshold defaults or inference preprocessing",
            }),
            "sla_deadline": _from_now(hours=24),
        },
        {
            "title": "Data Lakehouse — Spark shuffle write performance degraded on large joins",
            "description": (
                "We're experiencing slow shuffle write performance on Spark jobs involving joins "
                "between tables larger than 2TB. Jobs that used to complete in 45 minutes now take 3+ hours. "
                "Running Spark 3.4.1 on Dell Data Lakehouse v2.2. "
                "The executor logs show high GC pressure and spill to disk."
            ),
            "source": "email",
            "product": "Data Lakehouse",
            "severity": "P3",
            "status": "triaged",
            "customer_name": "Kwame Asante",
            "customer_email": "k.asante@bigdatacorp.gh",
            "customer_company": "BigData Corp",
            "assigned_queue": "UDS-Lakehouse",
            "tags": json.dumps(["Spark", "shuffle", "join", "performance", "GC pressure", "spill"]),
            "extracted_meta": json.dumps({
                "spark_version": "3.4.1",
                "table_size_tb": 2,
                "original_runtime_min": 45,
                "current_runtime_min": 180,
                "root_cause_hypothesis": "Executor memory insufficient for large join; consider increasing spark.executor.memory or enabling AQE",
            }),
            "sla_deadline": _from_now(hours=20),
        },
        {
            "title": "PowerScale SyncIQ replication lag increasing — DR site 4 hours behind",
            "description": (
                "Our SyncIQ DR replication policy (dr-sync-prod-to-dr) is showing a 4-hour lag. "
                "Normal lag is under 30 minutes. The replication job is running but processing data "
                "at 20% of normal throughput. Source: ps-cluster-prod-01, target: ps-cluster-dr-01."
            ),
            "source": "servicenow_webhook",
            "product": "PowerScale",
            "severity": "P3",
            "status": "in_progress",
            "customer_name": "Ingrid Lindqvist",
            "customer_email": "i.lindqvist@nordic-enterprise.se",
            "customer_company": "Nordic Enterprise AB",
            "assigned_queue": "UDS-PowerScale",
            "assigned_to": "Marcus Webb",
            "tags": json.dumps(["SyncIQ", "replication", "DR", "lag", "throughput"]),
            "extracted_meta": json.dumps({
                "policy": "dr-sync-prod-to-dr",
                "lag_hours": 4,
                "normal_lag_min": 30,
                "throughput_reduction_pct": 80,
                "root_cause_hypothesis": "Network bandwidth saturation on the replication link or source cluster resource contention",
            }),
            "sla_deadline": _from_now(hours=18),
        },

        # ── P4 — Low / Questions ──────────────────────────────────────────────
        {
            "title": "Best practice for Iceberg table partitioning on event time for 100B+ row tables",
            "description": (
                "We're designing our event analytics table schema in the Dell Data Lakehouse. "
                "The table will have 100B+ rows and is partitioned by event_date. "
                "We're seeing skew in certain date partitions (Black Friday events). "
                "What partitioning strategy does Dell recommend for highly skewed event-time data?"
            ),
            "source": "chat",
            "product": "Data Lakehouse",
            "severity": "P4",
            "status": "new",
            "customer_name": "Tobias Müller",
            "customer_email": "t.muller@ecommerce-giant.de",
            "customer_company": "ECommerce Giant GmbH",
            "assigned_queue": "UDS-Lakehouse",
            "tags": json.dumps(["Iceberg", "partitioning", "skew", "best practice", "event time"]),
            "extracted_meta": json.dumps({
                "table_rows": "100B+",
                "current_partition": "event_date",
                "issue": "partition skew",
                "root_cause_hypothesis": "N/A — best practice question",
            }),
            "sla_deadline": _from_now(hours=72),
        },
        {
            "title": "How to configure Dataloop auto-annotation with custom YOLO model",
            "description": (
                "We have a fine-tuned YOLOv8 model for surgical instrument detection. "
                "We want to set it up as an auto-annotation engine in Dataloop. "
                "Can you point us to the correct documentation and any gotchas with custom model endpoints?"
            ),
            "source": "chat",
            "product": "Dataloop",
            "severity": "P4",
            "status": "resolved",
            "customer_name": "Dr. Leila Ahmadi",
            "customer_email": "lahmadi@medtech-ai.com",
            "customer_company": "MedTech AI",
            "assigned_queue": "UDS-Dataloop",
            "assigned_to": "Elena Vasquez",
            "resolution_notes": (
                "Provided documentation link for FaaS model deployment in Dataloop. "
                "Shared example code for YOLOv8 integration. "
                "Confirmed custom model endpoint requires Dataloop FaaS package v1.2+"
            ),
            "tags": json.dumps(["YOLOv8", "auto-annotation", "custom model", "FaaS"]),
            "extracted_meta": json.dumps({"model": "YOLOv8", "use_case": "surgical instrument detection"}),
            "sla_deadline": _from_now(hours=72),
            "resolved_at": _ago(hours=3),
        },
        {
            "title": "Planning PowerScale upgrade from OneFS 9.4 to 9.5 — upgrade path question",
            "description": (
                "We are planning our annual OneFS upgrade. Current version: 9.4.0.2. "
                "Target: 9.5.0. Cluster has 8 nodes, mixed H700/H600 hardware. "
                "Can Dell confirm the supported upgrade path and any known issues we should watch for? "
                "We have a maintenance window in 3 weeks."
            ),
            "source": "email",
            "product": "PowerScale",
            "severity": "P4",
            "status": "triaged",
            "customer_name": "Robert Fitzpatrick",
            "customer_email": "rfitzpatrick@legalenterprise.com",
            "customer_company": "Legal Enterprise LLC",
            "assigned_queue": "UDS-PowerScale",
            "tags": json.dumps(["OneFS", "upgrade", "9.4", "9.5", "H700", "H600", "maintenance"]),
            "extracted_meta": json.dumps({
                "current_version": "9.4.0.2",
                "target_version": "9.5.0",
                "hardware": ["H700", "H600"],
                "node_count": 8,
                "maintenance_window": "3 weeks",
            }),
            "sla_deadline": _from_now(days=3),
        },
        {
            "title": "ECS geo-distribution replication configuration for compliance requirements",
            "description": (
                "We need to configure our ECS cluster for GDPR data residency compliance. "
                "We have nodes in Frankfurt and Dublin. "
                "Data tagged with EU-PII must not replicate outside of EU regions. "
                "How do we configure geofencing rules in ECS?"
            ),
            "source": "email",
            "product": "ECS",
            "severity": "P4",
            "status": "new",
            "customer_name": "Sophie Beaumont",
            "customer_email": "s.beaumont@fintech-eu.fr",
            "customer_company": "FinTech EU SA",
            "assigned_queue": "UDS-ECS",
            "tags": json.dumps(["ECS", "GDPR", "geo-distribution", "compliance", "data residency"]),
            "extracted_meta": json.dumps({
                "nodes": ["Frankfurt", "Dublin"],
                "compliance": "GDPR",
                "requirement": "EU data residency for PII-tagged objects",
            }),
            "sla_deadline": _from_now(days=3),
        },
    ]

    created = 0
    conn = ds.get_db()
    for t in tickets_data:
        # Check if already exists by title to avoid duplicate seeds
        existing = conn.execute(
            "SELECT id FROM support_tickets WHERE title = ?", (t["title"],)
        ).fetchone()
        if existing:
            continue

        # Map status to intermediate for update after create
        target_status = t.pop("status", "new")
        assigned_to = t.pop("assigned_to", None)
        first_response_at = t.pop("first_response_at", None)
        resolved_at = t.pop("resolved_at", None)
        sla_deadline = t.pop("sla_deadline")
        tags = t.pop("tags")
        extracted_meta = t.pop("extracted_meta")

        import json as _json
        ticket = ds.create_ticket(
            title=t["title"],
            source=t.get("source", "manual"),
            product=t.get("product", ""),
            severity=t.get("severity", "P3"),
            description=t.get("description", ""),
            customer_name=t.get("customer_name", ""),
            customer_email=t.get("customer_email", ""),
            customer_company=t.get("customer_company", ""),
            tags=_json.loads(tags),
            extracted_meta=_json.loads(extracted_meta),
        )

        # Update with additional fields
        updates = {"status": target_status, "sla_deadline": sla_deadline}
        if assigned_to:
            updates["assigned_to"] = assigned_to
        if first_response_at:
            updates["first_response_at"] = first_response_at
        if resolved_at:
            updates["resolved_at"] = resolved_at
        if t.get("assigned_queue"):
            updates["assigned_queue"] = t["assigned_queue"]
        if t.get("resolution_notes"):
            updates["resolution_notes"] = t["resolution_notes"]
        ds.update_ticket(ticket["id"], **updates)
        created += 1

    print(f"  ✓ {created} tickets seeded")


def seed_pipeline_jobs():
    """Seed 8 pipeline jobs covering all statuses and pipeline types."""
    print("Seeding pipeline jobs...")

    jobs = [
        {
            "job_id": "job_iceberg_events_20260413_001",
            "pipeline_name": "Iceberg Daily Compaction — analytics.events",
            "pipeline_type": "iceberg_compaction",
            "status": "succeeded",
            "records_in": 485000000,
            "records_out": 482300000,
            "records_failed": 2700000,
            "tables_updated": 12,
            "bytes_processed": 94 * 1024**3,  # 94 GB
            "duration_seconds": 2847,
            "cluster_node": "lakehouse-worker-01",
            "started_at": _ago(hours=6),
            "completed_at": _ago(hours=5, minutes=13),
        },
        {
            "job_id": "job_ingest_clickstream_20260413_002",
            "pipeline_name": "Clickstream Ingestion — raw to bronze",
            "pipeline_type": "ingestion",
            "status": "running",
            "records_in": 12800000,
            "records_out": 12200000,
            "records_failed": 0,
            "tables_updated": 3,
            "bytes_processed": 18 * 1024**3,
            "duration_seconds": None,
            "cluster_node": "lakehouse-worker-02",
            "started_at": _ago(hours=1),
        },
        {
            "job_id": "job_iceberg_analytics_main_fail_001",
            "pipeline_name": "Iceberg Compaction — analytics.events_partitioned",
            "pipeline_type": "iceberg_compaction",
            "status": "failed",
            "records_in": 0,
            "records_out": 0,
            "records_failed": 0,
            "tables_updated": 0,
            "bytes_processed": 0,
            "duration_seconds": 32,
            "error_message": "CompactionFailure: Unable to acquire catalog lock — metastore timeout after 30s",
            "cluster_node": "lakehouse-worker-03",
            "started_at": _ago(hours=8),
            "completed_at": _ago(hours=8),
        },
        {
            "job_id": "job_etl_crm_to_lakehouse_20260413",
            "pipeline_name": "CRM ETL — Salesforce to Data Lakehouse",
            "pipeline_type": "etl",
            "status": "succeeded",
            "records_in": 2850000,
            "records_out": 2849100,
            "records_failed": 900,
            "tables_updated": 8,
            "bytes_processed": int(4.2 * 1024**3),
            "duration_seconds": 1240,
            "cluster_node": "lakehouse-worker-01",
            "started_at": _ago(hours=4),
            "completed_at": _ago(hours=3, minutes=40),
        },
        {
            "job_id": "job_backup_powerscale_daily",
            "pipeline_name": "PowerScale Daily Snapshot Export",
            "pipeline_type": "backup",
            "product": "PowerScale",
            "status": "succeeded",
            "records_in": 0,
            "records_out": 0,
            "records_failed": 0,
            "tables_updated": 0,
            "bytes_processed": 380 * 1024**3,
            "duration_seconds": 5400,
            "cluster_node": "ps-node-01",
            "started_at": _ago(hours=10),
            "completed_at": _ago(hours=8, minutes=30),
        },
        {
            "job_id": "job_iceberg_ml_features_20260413",
            "pipeline_name": "ML Feature Store Refresh — Iceberg",
            "pipeline_type": "iceberg_compaction",
            "status": "failed",
            "records_in": 145000000,
            "records_out": 0,
            "records_failed": 145000000,
            "tables_updated": 0,
            "bytes_processed": 0,
            "duration_seconds": 128,
            "error_message": "SparkException: Job aborted due to stage failure — executor OOM during shuffle write",
            "cluster_node": "lakehouse-worker-04",
            "started_at": _ago(hours=3),
            "completed_at": _ago(hours=2, minutes=52),
        },
        {
            "job_id": "job_export_reporting_20260413",
            "pipeline_name": "Executive Reporting Export — Parquet to S3",
            "pipeline_type": "export",
            "status": "queued",
            "records_in": 0,
            "records_out": 0,
            "records_failed": 0,
            "tables_updated": 0,
            "bytes_processed": 0,
            "cluster_node": "lakehouse-worker-02",
            "started_at": _from_now(minutes=30),
        },
        {
            "job_id": "job_objectscale_archive_cold",
            "pipeline_name": "Cold Archive Tiering — ObjectScale",
            "pipeline_type": "backup",
            "product": "ObjectScale",
            "status": "retrying",
            "records_in": 0,
            "records_out": 0,
            "records_failed": 0,
            "tables_updated": 0,
            "bytes_processed": 0,
            "error_message": "ConnectionError: ObjectScale API timeout (attempt 2/5)",
            "cluster_node": "objectscale-node-01",
            "started_at": _ago(minutes=45),
        },
    ]

    created = 0
    for j in jobs:
        existing = ds.get_pipeline_job(j["job_id"])
        if existing:
            continue
        job = ds.create_pipeline_job(
            job_id=j["job_id"],
            pipeline_name=j["pipeline_name"],
            pipeline_type=j.get("pipeline_type", "ingestion"),
            product=j.get("product", "Data Lakehouse"),
            status=j.get("status", "queued"),
            cluster_node=j.get("cluster_node", ""),
            started_at=j.get("started_at", ""),
        )
        # Update with metrics
        updates = {k: v for k, v in j.items()
                   if k in ("status", "records_in", "records_out", "records_failed",
                            "tables_updated", "bytes_processed", "duration_seconds",
                            "error_message", "completed_at") and v is not None}
        if updates:
            ds.update_pipeline_job(j["job_id"], **updates)
        created += 1

    print(f"  ✓ {created} pipeline jobs seeded")


def seed_annotation_queues():
    """Seed 6 annotation queues across data types and priorities."""
    print("Seeding annotation queues...")

    queues = [
        {
            "queue_id": "q_lidar_autonomy_001",
            "queue_name": "LiDAR Point Cloud — Autonomy Training Q2",
            "data_type": "lidar",
            "total_items": 15000,
            "completed_items": 1800,   # 12% — well below threshold, BOTTLENECK
            "in_progress_items": 400,
            "failed_items": 23,
            "status": "in_progress",
            "priority": "P1",
            "assigned_team": "Annotation Team Alpha",
            "bottleneck_notes": "Only 4 qualified LiDAR annotators available; need 8 to meet deadline",
            "due_date": _from_now(days=5),
        },
        {
            "queue_id": "q_audio_voice_002",
            "queue_name": "Voice Command Classification — Edge AI v3",
            "data_type": "audio",
            "total_items": 8500,
            "completed_items": 7310,   # 86% — on track
            "in_progress_items": 620,
            "failed_items": 12,
            "status": "in_progress",
            "priority": "P2",
            "assigned_team": "Annotation Team Beta",
            "due_date": _from_now(days=8),
        },
        {
            "queue_id": "q_image_powerscale_003",
            "queue_name": "PowerScale Node Defect Detection — Training Data",
            "data_type": "image",
            "total_items": 22000,
            "completed_items": 11000,  # 50% — on track
            "in_progress_items": 2200,
            "failed_items": 88,
            "status": "in_progress",
            "priority": "P2",
            "assigned_team": "Annotation Team Gamma",
            "due_date": _from_now(days=14),
        },
        {
            "queue_id": "q_text_support_004",
            "queue_name": "Support Ticket Intent Classification — NLP Fine-Tuning",
            "data_type": "text",
            "total_items": 45000,
            "completed_items": 32400,  # 72% — on track
            "in_progress_items": 4500,
            "failed_items": 210,
            "status": "in_progress",
            "priority": "P3",
            "assigned_team": "Annotation Team Delta",
            "due_date": _from_now(days=20),
        },
        {
            "queue_id": "q_video_datacenter_005",
            "queue_name": "Data Center Thermal Anomaly Detection — Video",
            "data_type": "video",
            "total_items": 3200,
            "completed_items": 480,    # 15% — BOTTLENECK
            "in_progress_items": 120,
            "failed_items": 45,
            "status": "blocked",
            "priority": "P2",
            "assigned_team": "Annotation Team Alpha",
            "bottleneck_notes": "Video annotation tooling bug — export format mismatch; engineering fix in review",
            "due_date": _from_now(days=6),
        },
        {
            "queue_id": "q_rlhf_safety_006",
            "queue_name": "RLHF Safety Labeling — LLM Alignment Q2",
            "data_type": "text",
            "total_items": 12000,
            "completed_items": 12000,  # 100% — COMPLETE
            "in_progress_items": 0,
            "failed_items": 0,
            "status": "complete",
            "priority": "P1",
            "assigned_team": "Annotation Team Beta",
            "due_date": _ago(days=2),
        },
    ]

    created = 0
    for q in queues:
        existing = ds.get_annotation_queue(q["queue_id"])
        if existing:
            continue
        queue = ds.create_annotation_queue(
            queue_id=q["queue_id"],
            queue_name=q["queue_name"],
            data_type=q.get("data_type", "image"),
            total_items=q.get("total_items", 0),
            priority=q.get("priority", "P3"),
            assigned_team=q.get("assigned_team", ""),
            due_date=q.get("due_date", ""),
        )
        # Update with progress fields
        updates = {k: v for k, v in q.items()
                   if k in ("completed_items", "in_progress_items", "failed_items",
                            "status", "bottleneck_notes") and v is not None}
        if updates:
            ds.update_annotation_queue(q["queue_id"], **updates)
        created += 1

    print(f"  ✓ {created} annotation queues seeded")


def seed_onboarding_sessions():
    """Seed 3 onboarding sessions at different stages."""
    print("Seeding onboarding sessions...")

    sessions = [
        {
            "session_token": "onboard_a1b2c3d4",
            "state": "REQUIREMENTS",
            "customer_name": "Yuki Nakamura",
            "customer_email": "y.nakamura@tokyofintech.jp",
            "customer_company": "Tokyo FinTech Corp",
            "product": "PowerScale",
            "use_case": "High-performance shared storage for quantitative trading model training and backtesting",
            "data_volume_tb": 180.0,
            "current_stack": "NetApp FAS9000, on-premise Kubernetes cluster, 25GbE network",
            "requirements": json.dumps({
                "protocol": "NFS v4.1",
                "node_count_requested": 6,
                "compliance": "FSA / financial data retention",
                "replication": "synchronous DR required",
                "performance_target_iops": 500000,
            }),
            "assigned_se": "Kenji Watanabe",
            "status": "active",
        },
        {
            "session_token": "onboard_e5f6g7h8",
            "state": "CONFIRMED",
            "customer_name": "Amelia Thornton",
            "customer_email": "a.thornton@biotech-research.co.uk",
            "customer_company": "BioTech Research Ltd",
            "product": "Dataloop",
            "use_case": "Medical imaging annotation for radiology AI model — CT scan segmentation",
            "data_volume_tb": 12.0,
            "current_stack": "AWS S3 for storage, in-house DICOM viewer, PyTorch training pipeline",
            "requirements": json.dumps({
                "data_type": "image (DICOM)",
                "annotation_volume_per_month": 5000,
                "compliance": "HIPAA, GDPR",
                "integration": "AWS S3, PyTorch",
                "annotation_types": ["segmentation", "bounding box", "classification"],
            }),
            "scheduled_call": _from_now(days=2),
            "assigned_se": "Sarah Mitchell",
            "status": "active",
        },
        {
            "session_token": "onboard_i9j0k1l2",
            "state": "COMPLETE",
            "customer_name": "Carlos Mendoza",
            "customer_email": "c.mendoza@latam-cloud.mx",
            "customer_company": "LATAM Cloud Services",
            "product": "Data Lakehouse",
            "use_case": "Centralized data lake for 15 regional business units — analytics and BI",
            "data_volume_tb": 850.0,
            "current_stack": "Legacy Hadoop HDFS, Apache Hive, Tableau",
            "requirements": json.dumps({
                "migration_source": "Hadoop HDFS",
                "query_engines": ["Trino", "Spark SQL"],
                "governance": "Apache Atlas",
                "table_format": "Apache Iceberg",
                "target_query_latency_sec": 5,
            }),
            "scheduled_call": _ago(days=14),
            "assigned_se": "Maria Santos",
            "status": "complete",
        },
    ]

    created = 0
    conn = ds.get_db()
    for s in sessions:
        existing = ds.get_onboarding_session(s["session_token"])
        if existing:
            continue
        ds.create_onboarding_session(
            session_token=s["session_token"],
            customer_name=s.get("customer_name", ""),
            customer_email=s.get("customer_email", ""),
            customer_company=s.get("customer_company", ""),
            product=s.get("product", ""),
        )
        updates = {k: v for k, v in s.items()
                   if k not in ("session_token", "customer_name", "customer_email",
                                "customer_company", "product") and v is not None}
        if updates:
            ds.update_onboarding_session(s["session_token"], **updates)
        created += 1

    print(f"  ✓ {created} onboarding sessions seeded")


def seed_conversations():
    """Seed sample conversation histories for two sessions."""
    print("Seeding sample conversations...")

    conversations = [
        {
            "session_id": "demo_triage_session_001",
            "agent_mode": "triage",
            "messages": [
                {
                    "role": "assistant",
                    "content": "Hi, I'm Sonora — Dell UDS's support intake assistant. I can get your case logged and routed immediately. Can you describe what's happening with your system?",
                    "ts": _ago(hours=2, minutes=30),
                },
                {
                    "role": "user",
                    "content": "Our PowerScale cluster went down about 20 minutes ago. Nodes 5 and 6 are unreachable and all our NFS mounts are failing. This is production.",
                    "ts": _ago(hours=2, minutes=28),
                },
                {
                    "role": "assistant",
                    "content": "I understand — this is a critical production outage. Based on what you've described, I'm classifying this as P1 severity on PowerScale, routing to UDS-PowerScale immediately.\n\nBefore I create the ticket, can I confirm your name, email, and company? Also — which OneFS version are you running?",
                    "ts": _ago(hours=2, minutes=27),
                },
                {
                    "role": "user",
                    "content": "Priya Sharma, priya.sharma@globalfinance.com, Global Finance Corp. We're on OneFS 9.4.0.",
                    "ts": _ago(hours=2, minutes=26),
                },
                {
                    "role": "assistant",
                    "content": "Thank you, Priya. Ticket **UDS-20260413-48123** has been created — P1, PowerScale, assigned to UDS-PowerScale queue. SLA: 1 hour. Your assigned engineer will contact you within the next 15 minutes.\n\nWhile we wait, can you check if both nodes are physically powered on and whether you see any hardware alerts in the IDRAC console?",
                    "ts": _ago(hours=2, minutes=25),
                },
            ],
        },
        {
            "session_id": "demo_pipeline_session_001",
            "agent_mode": "pipeline",
            "messages": [
                {
                    "role": "assistant",
                    "content": "Hello, I'm Sonora. I can give you a real-time view of your Data Lakehouse pipeline health. What would you like to check?",
                    "ts": _ago(hours=1),
                },
                {
                    "role": "user",
                    "content": "How many Iceberg tables were updated today?",
                    "ts": _ago(minutes=58),
                },
                {
                    "role": "assistant",
                    "content": "**12 Iceberg tables** were updated today via the `Iceberg Daily Compaction — analytics.events` job, which completed successfully at 10:47 AM UTC. The compaction processed 94 GB and reduced file fragmentation from 18,400 files to 892 files.\n\nWant me to check on the failed compaction job for `analytics.events_partitioned`?",
                    "ts": _ago(minutes=57),
                },
                {
                    "role": "user",
                    "content": "Yes, what's the status on that?",
                    "ts": _ago(minutes=55),
                },
                {
                    "role": "assistant",
                    "content": "The `analytics.events_partitioned` compaction job has been **failing for 2 consecutive runs** today. Error: `CompactionFailure: Unable to acquire catalog lock — metastore timeout after 30s`.\n\n**Root cause:** Metastore lock contention — likely a stale lock from a previously crashed compaction job.\n\n**Recommended fix:**\n1. Check the Hive Metastore for orphaned locks: `SHOW LOCKS analytics.events_partitioned;`\n2. Release any stale locks: `UNLOCK TABLE analytics.events_partitioned;`\n3. Restart the compaction job with `--conf spark.sql.catalog.spark_catalog.lock-check-max-wait-time=60s`\n\nThis table currently has ~94,000 files. Query latency will continue to degrade until compaction runs successfully.",
                    "ts": _ago(minutes=54),
                },
            ],
        },
    ]

    created = 0
    for c in conversations:
        session_id = c["session_id"]
        existing = ds.get_conversation(session_id)
        if existing:
            continue
        ds.get_or_create_conversation(session_id, agent_mode=c["agent_mode"])
        conn = ds.get_db()
        conn.execute(
            "UPDATE conversations SET messages = ? WHERE session_id = ?",
            (json.dumps(c["messages"]), session_id),
        )
        conn.commit()
        created += 1

    print(f"  ✓ {created} conversations seeded")


def seed_workflow_queue():
    """Seed a few pending workflow tasks for demo."""
    print("Seeding workflow queue...")

    # Get a P1 ticket id for escalation demo
    conn = ds.get_db()
    p1_ticket = conn.execute(
        "SELECT id FROM support_tickets WHERE severity = 'P1' AND status NOT IN ('resolved','closed') LIMIT 1"
    ).fetchone()

    created = 0
    if p1_ticket:
        # Schedule an escalation check 5 minutes from now (demo will trigger it)
        ds.enqueue_workflow(
            "ticket_escalation",
            _from_now(minutes=5),
            linked_id=p1_ticket["id"],
            linked_table="support_tickets",
            priority="P1",
        )
        created += 1

    # SLA breach warning for near-deadline tickets
    ds.enqueue_workflow(
        "sla_breach_warning",
        _from_now(minutes=2),
        linked_table="support_tickets",
        priority="P2",
    )
    created += 1

    # Annotation alert
    ds.enqueue_workflow(
        "annotation_alert",
        _from_now(minutes=10),
        linked_table="annotation_queues",
        priority="P2",
    )
    created += 1

    print(f"  ✓ {created} workflow tasks queued")


def main():
    """Run all seeders."""
    print("\n" + "=" * 56)
    print("  Sonora Dell UDS — Seeding Demo Data")
    print("=" * 56 + "\n")

    ds.init_db()
    seed_tickets()
    seed_pipeline_jobs()
    seed_annotation_queues()
    seed_onboarding_sessions()
    seed_conversations()
    seed_workflow_queue()

    # Print summary
    conn = ds.get_db()
    ticket_count = conn.execute("SELECT COUNT(*) FROM support_tickets").fetchone()[0]
    job_count = conn.execute("SELECT COUNT(*) FROM pipeline_jobs").fetchone()[0]
    queue_count = conn.execute("SELECT COUNT(*) FROM annotation_queues").fetchone()[0]
    session_count = conn.execute("SELECT COUNT(*) FROM onboarding_sessions").fetchone()[0]
    conv_count = conn.execute("SELECT COUNT(*) FROM conversations").fetchone()[0]

    print("\n" + "=" * 56)
    print("  Seed complete. Database state:")
    print(f"  Support tickets    : {ticket_count}")
    print(f"  Pipeline jobs      : {job_count}")
    print(f"  Annotation queues  : {queue_count}")
    print(f"  Onboarding sessions: {session_count}")
    print(f"  Conversations      : {conv_count}")
    print("=" * 56)
    print("\n  Start the app with: python app.py")
    print(f"  Dashboard:          http://localhost:{config.FLASK_PORT}/api/dashboard")
    print(f"  Health:             http://localhost:{config.FLASK_PORT}/api/health\n")


if __name__ == "__main__":
    main()
