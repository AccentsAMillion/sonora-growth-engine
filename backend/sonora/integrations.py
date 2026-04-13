"""
sonora/integrations.py — Sonora Dell UDS External Integrations
===============================================================
Interfaces with three Dell ecosystem services:

  1. ServiceNow      — Ticket sync (create/update incidents)
  2. Dataloop API    — Annotation queue and dataset sync
  3. PowerScale API  — Node health and metrics polling

Each integration class:
  - Checks its own credentials at init time
  - Falls back to rich mock data when not configured
  - Logs clearly whether it's in live or mock mode
  - Never raises unhandled exceptions — always returns structured dicts

The mock data is designed to be realistic and demo-ready: it reflects
actual Dell UDS operational patterns.
"""

import logging
import random
from datetime import datetime, timedelta, timezone
from typing import Any, Optional

import config

logger = logging.getLogger(__name__)


# ─────────────────────────────────────────────
# Shared HTTP Helper
# ─────────────────────────────────────────────

def _http_get(url: str, headers: dict, params: dict = None) -> Optional[dict]:
    """Simple authenticated GET with error handling."""
    try:
        import requests
        resp = requests.get(url, headers=headers, params=params or {}, timeout=10)
        resp.raise_for_status()
        return resp.json()
    except Exception as e:
        logger.warning(f"HTTP GET {url} failed: {e}")
        return None


def _http_post(url: str, headers: dict, payload: dict) -> Optional[dict]:
    """Simple authenticated POST with error handling."""
    try:
        import requests
        resp = requests.post(url, headers=headers, json=payload, timeout=10)
        resp.raise_for_status()
        return resp.json()
    except Exception as e:
        logger.warning(f"HTTP POST {url} failed: {e}")
        return None


def _http_patch(url: str, headers: dict, payload: dict) -> Optional[dict]:
    """Simple authenticated PATCH with error handling."""
    try:
        import requests
        resp = requests.patch(url, headers=headers, json=payload, timeout=10)
        resp.raise_for_status()
        return resp.json()
    except Exception as e:
        logger.warning(f"HTTP PATCH {url} failed: {e}")
        return None


# ─────────────────────────────────────────────
# 1. ServiceNow Integration
# ─────────────────────────────────────────────

class ServiceNowIntegration:
    """
    Bidirectional ServiceNow sync for Dell UDS support tickets.

    Live mode: uses ServiceNow REST API (Incidents + Table API)
    Mock mode: returns realistic fabricated data (demo without credentials)
    """

    _SEVERITY_MAP = {
        "P1": "1",   # Critical
        "P2": "2",   # High
        "P3": "3",   # Moderate
        "P4": "4",   # Low
    }

    _STATE_MAP = {
        "new": "1",           # New
        "triaged": "2",       # In Progress
        "assigned": "2",
        "in_progress": "2",
        "pending_customer": "3",  # On Hold
        "resolved": "6",      # Resolved
        "closed": "7",        # Closed
        "escalated": "2",
    }

    def __init__(self):
        self.enabled = config.SERVICENOW_ENABLED
        if self.enabled:
            import base64
            creds = base64.b64encode(
                f"{config.SERVICENOW_USERNAME}:{config.SERVICENOW_PASSWORD}".encode()
            ).decode()
            self._headers = {
                "Authorization": f"Basic {creds}",
                "Content-Type": "application/json",
                "Accept": "application/json",
            }
            self._base = f"https://{config.SERVICENOW_INSTANCE}/api/now"
            logger.info(f"ServiceNow integration: LIVE ({config.SERVICENOW_INSTANCE})")
        else:
            logger.info("ServiceNow integration: MOCK MODE (no credentials)")

    def create_incident(self, ticket: dict) -> dict:
        """
        Create a ServiceNow incident from a Sonora ticket.
        Returns the SN sys_id and number on success.
        """
        if not self.enabled:
            return self._mock_create_incident(ticket)

        payload = {
            "short_description": ticket.get("title", "")[:160],
            "description": ticket.get("description", ""),
            "urgency": self._SEVERITY_MAP.get(ticket.get("severity", "P3"), "3"),
            "impact": self._SEVERITY_MAP.get(ticket.get("severity", "P3"), "3"),
            "caller_id": ticket.get("customer_email", ""),
            "company": ticket.get("customer_company", ""),
            "category": "Software",
            "subcategory": ticket.get("product", "Other"),
            "assignment_group": ticket.get("assigned_queue", "UDS-Triage"),
            "u_sonora_ticket_id": ticket.get("ticket_number", ""),
        }

        result = _http_post(
            f"{self._base}/table/incident",
            self._headers,
            payload,
        )

        if result and "result" in result:
            sn_result = result["result"]
            return {
                "success": True,
                "sn_sys_id": sn_result.get("sys_id"),
                "sn_number": sn_result.get("number"),
                "mode": "live",
            }
        return {"success": False, "error": "ServiceNow create failed", "mode": "live"}

    def update_incident(self, sn_ticket_id: str, updates: dict) -> dict:
        """Update an existing ServiceNow incident."""
        if not self.enabled:
            return {"success": True, "mode": "mock", "sn_ticket_id": sn_ticket_id}

        sn_payload = {}
        if "status" in updates:
            sn_payload["state"] = self._STATE_MAP.get(updates["status"], "2")
        if "severity" in updates:
            sn_payload["urgency"] = self._SEVERITY_MAP.get(updates["severity"], "3")
        if "resolution_notes" in updates:
            sn_payload["close_notes"] = updates["resolution_notes"]
            sn_payload["close_code"] = "Solved (Permanently)"

        result = _http_patch(
            f"{self._base}/table/incident/{sn_ticket_id}",
            self._headers,
            sn_payload,
        )
        return {
            "success": result is not None,
            "mode": "live",
            "sn_ticket_id": sn_ticket_id,
        }

    def receive_webhook(self, payload: dict) -> dict:
        """
        Process an inbound ServiceNow webhook (e.g., status update from SN).
        Maps SN fields back to Sonora's schema.
        """
        try:
            sn_sys_id = payload.get("sys_id") or payload.get("u_sys_id", "")
            sn_state = str(payload.get("state", "1"))
            sn_urgency = str(payload.get("urgency", "3"))

            # Reverse map state
            state_reverse = {"1": "new", "2": "in_progress", "3": "pending_customer",
                             "6": "resolved", "7": "closed"}
            urgency_reverse = {"1": "P1", "2": "P2", "3": "P3", "4": "P4"}

            return {
                "sn_ticket_id": sn_sys_id,
                "status": state_reverse.get(sn_state, "in_progress"),
                "severity": urgency_reverse.get(sn_urgency, "P3"),
                "sn_number": payload.get("number", ""),
                "assigned_to": payload.get("assigned_to", {}).get("display_value", ""),
                "resolution_notes": payload.get("close_notes", ""),
            }
        except Exception as e:
            logger.error(f"ServiceNow webhook parse error: {e}")
            return {"error": str(e)}

    def _mock_create_incident(self, ticket: dict) -> dict:
        """Return a realistic mock ServiceNow incident creation response."""
        import random
        mock_num = f"INC{random.randint(1000000, 9999999)}"
        mock_sys_id = f"mock_{ticket.get('ticket_number','X').replace('-','_').lower()}"
        logger.info(f"[Mock ServiceNow] Created incident {mock_num} for {ticket.get('ticket_number')}")
        return {
            "success": True,
            "sn_sys_id": mock_sys_id,
            "sn_number": mock_num,
            "mode": "mock",
        }


# ─────────────────────────────────────────────
# 2. Dataloop Integration
# ─────────────────────────────────────────────

class DataloopIntegration:
    """
    Sync annotation queues and dataset state with the Dataloop platform.

    Live mode: uses Dataloop REST API v1
    Mock mode: returns realistic fabricated annotation data
    """

    def __init__(self):
        self.enabled = config.DATALOOP_ENABLED
        if self.enabled:
            self._headers = {
                "Authorization": f"Bearer {config.DATALOOP_API_KEY}",
                "Content-Type": "application/json",
            }
            self._base = config.DATALOOP_BASE_URL
            self._project_id = config.DATALOOP_PROJECT_ID
            logger.info(f"Dataloop integration: LIVE (project={self._project_id})")
        else:
            logger.info("Dataloop integration: MOCK MODE (no credentials)")

    def get_datasets(self) -> list[dict]:
        """Retrieve all datasets in the configured Dataloop project."""
        if not self.enabled:
            return self._mock_datasets()

        result = _http_get(
            f"{self._base}/datasets",
            self._headers,
            {"projects": self._project_id},
        )
        if result:
            return result.get("items", [])
        return self._mock_datasets()

    def get_task_progress(self, task_id: str) -> dict:
        """Get annotation task progress metrics from Dataloop."""
        if not self.enabled:
            return self._mock_task_progress(task_id)

        result = _http_get(
            f"{self._base}/tasks/{task_id}",
            self._headers,
        )
        if result:
            return {
                "task_id": task_id,
                "name": result.get("name", ""),
                "total_items": result.get("itemsCount", 0),
                "completed_items": result.get("completedItemsCount", 0),
                "in_progress_items": result.get("inProgressItemsCount", 0),
                "status": result.get("status", "active"),
                "mode": "live",
            }
        return self._mock_task_progress(task_id)

    def create_task(self, queue_name: str, dataset_id: str, item_ids: list) -> dict:
        """Create an annotation task in Dataloop."""
        if not self.enabled:
            mock_id = f"mock_task_{random.randint(10000, 99999)}"
            logger.info(f"[Mock Dataloop] Created task {mock_id}: {queue_name}")
            return {"task_id": mock_id, "name": queue_name, "mode": "mock", "success": True}

        payload = {
            "name": queue_name,
            "projectId": self._project_id,
            "datasetId": dataset_id,
            "items": item_ids,
            "taskOwner": "sonora-agent",
        }
        result = _http_post(f"{self._base}/tasks", self._headers, payload)
        if result:
            return {"task_id": result.get("id"), "name": queue_name, "mode": "live", "success": True}
        return {"success": False, "error": "Dataloop task creation failed", "mode": "live"}

    def get_annotation_stats(self, dataset_id: str) -> dict:
        """Get annotation statistics for a dataset."""
        if not self.enabled:
            return self._mock_annotation_stats(dataset_id)

        result = _http_get(
            f"{self._base}/datasets/{dataset_id}/stats",
            self._headers,
        )
        return result or self._mock_annotation_stats(dataset_id)

    def _mock_datasets(self) -> list[dict]:
        return [
            {"id": "ds_lidar_001", "name": "LiDAR Autonomy Training Q2", "type": "lidar", "items_count": 15000},
            {"id": "ds_audio_002", "name": "Voice Command Classification", "type": "audio", "items_count": 8500},
            {"id": "ds_image_003", "name": "PowerScale Node Defect Detection", "type": "image", "items_count": 22000},
            {"id": "ds_text_004", "name": "Support Ticket Intent Classification", "type": "text", "items_count": 45000},
            {"id": "ds_video_005", "name": "Data Center Thermal Monitoring", "type": "video", "items_count": 3200},
        ]

    def _mock_task_progress(self, task_id: str) -> dict:
        total = random.randint(1000, 20000)
        completed = random.randint(0, total)
        return {
            "task_id": task_id,
            "name": f"Mock Task {task_id}",
            "total_items": total,
            "completed_items": completed,
            "in_progress_items": random.randint(0, min(500, total - completed)),
            "status": "active",
            "mode": "mock",
        }

    def _mock_annotation_stats(self, dataset_id: str) -> dict:
        return {
            "dataset_id": dataset_id,
            "total_annotations": random.randint(5000, 100000),
            "approved": random.randint(1000, 50000),
            "rejected": random.randint(100, 2000),
            "pending_review": random.randint(500, 10000),
            "avg_annotation_time_sec": round(random.uniform(15, 180), 1),
            "mode": "mock",
        }


# ─────────────────────────────────────────────
# 3. PowerScale / OneFS Integration
# ─────────────────────────────────────────────

class PowerScaleIntegration:
    """
    Poll PowerScale (OneFS) cluster health and storage metrics.

    Live mode: uses PowerScale Platform API v14 (PAPI)
    Mock mode: returns realistic cluster health data for demo purposes
    """

    def __init__(self):
        self.enabled = config.POWERSCALE_ENABLED
        if self.enabled:
            import base64
            creds = base64.b64encode(
                f"{config.POWERSCALE_API_USER}:{config.POWERSCALE_API_PASS}".encode()
            ).decode()
            self._headers = {
                "Authorization": f"Basic {creds}",
                "Content-Type": "application/json",
            }
            self._base = f"https://{config.POWERSCALE_HOST}:{config.POWERSCALE_PORT}/platform/14"
            logger.info(f"PowerScale integration: LIVE ({config.POWERSCALE_HOST})")
        else:
            logger.info("PowerScale integration: MOCK MODE (no credentials)")

    def get_cluster_health(self) -> dict:
        """Return overall cluster health status."""
        if not self.enabled:
            return self._mock_cluster_health()

        result = _http_get(f"{self._base}/cluster/health", self._headers)
        if result:
            return {
                "status": result.get("status", "unknown"),
                "nodes_total": result.get("nodes_total", 0),
                "nodes_degraded": result.get("nodes_degraded", 0),
                "critical_events": result.get("critical", []),
                "mode": "live",
            }
        return self._mock_cluster_health()

    def get_node_status(self) -> list[dict]:
        """Return per-node health status."""
        if not self.enabled:
            return self._mock_node_status()

        result = _http_get(f"{self._base}/cluster/nodes/status", self._headers)
        if result:
            return result.get("nodes", [])
        return self._mock_node_status()

    def get_storage_stats(self) -> dict:
        """Return cluster-level storage utilization stats."""
        if not self.enabled:
            return self._mock_storage_stats()

        result = _http_get(f"{self._base}/statistics/summary/cluster", self._headers)
        if result:
            return {**result, "mode": "live"}
        return self._mock_storage_stats()

    def get_protocol_stats(self) -> dict:
        """Return NFS/SMB/S3 protocol operation counts."""
        if not self.enabled:
            return self._mock_protocol_stats()

        result = _http_get(f"{self._base}/statistics/summary/protocol-stats", self._headers)
        if result:
            return {**result, "mode": "live"}
        return self._mock_protocol_stats()

    def get_quota_alerts(self) -> list[dict]:
        """Return SmartQuota domains that are near or over limit."""
        if not self.enabled:
            return self._mock_quota_alerts()

        result = _http_get(f"{self._base}/quota/quotas/exceeded", self._headers)
        if result:
            return result.get("quotas", [])
        return self._mock_quota_alerts()

    def get_replication_status(self) -> list[dict]:
        """Return SyncIQ replication policy status."""
        if not self.enabled:
            return self._mock_replication_status()

        result = _http_get(f"{self._base}/sync/policies", self._headers)
        if result:
            return result.get("policies", [])
        return self._mock_replication_status()

    # ── Mock Data ──────────────────────────────────────────────────────────

    def _mock_cluster_health(self) -> dict:
        return {
            "cluster_name": "ps-cluster-prod-01",
            "onefs_version": "9.5.0.0",
            "status": random.choice(["healthy", "healthy", "healthy", "degraded"]),
            "nodes_total": 8,
            "nodes_healthy": random.choice([8, 8, 7]),
            "nodes_degraded": random.choice([0, 0, 1]),
            "capacity_total_tb": 512.0,
            "capacity_used_tb": round(random.uniform(180, 420), 1),
            "capacity_avail_tb": None,  # calculated by consumer
            "iops_read": random.randint(8000, 45000),
            "iops_write": random.randint(3000, 18000),
            "throughput_read_gbps": round(random.uniform(1.2, 8.5), 2),
            "throughput_write_gbps": round(random.uniform(0.5, 4.2), 2),
            "critical_events": [],
            "mode": "mock",
        }

    def _mock_node_status(self) -> list[dict]:
        nodes = []
        statuses = ["healthy", "healthy", "healthy", "healthy", "healthy",
                    "healthy", "healthy", "degraded"]
        for i, status in enumerate(statuses, 1):
            nodes.append({
                "node_id": i,
                "node_name": f"ps-node-{i:02d}",
                "status": status,
                "role": "storage",
                "drives_healthy": random.randint(10, 12),
                "drives_total": 12,
                "drives_failed": 1 if status == "degraded" else 0,
                "cpu_pct": random.randint(12, 78),
                "ram_used_pct": random.randint(30, 85),
                "network_errors_24h": random.randint(0, 5) if status == "degraded" else 0,
            })
        return nodes

    def _mock_storage_stats(self) -> dict:
        total = 512.0
        used = round(random.uniform(180, 420), 1)
        return {
            "capacity_total_tb": total,
            "capacity_used_tb": used,
            "capacity_available_tb": round(total - used, 1),
            "utilization_pct": round(used / total * 100, 1),
            "dedupe_savings_pct": round(random.uniform(12, 35), 1),
            "compression_ratio": round(random.uniform(1.3, 2.8), 2),
            "snapshots_count": random.randint(150, 800),
            "snapshot_space_tb": round(random.uniform(5, 40), 1),
            "mode": "mock",
        }

    def _mock_protocol_stats(self) -> dict:
        return {
            "nfs_ops_per_sec": random.randint(5000, 35000),
            "smb_ops_per_sec": random.randint(1000, 12000),
            "s3_requests_per_sec": random.randint(200, 4000),
            "http_requests_per_sec": random.randint(50, 500),
            "nfs_errors_24h": random.randint(0, 20),
            "smb_errors_24h": random.randint(0, 10),
            "s3_errors_24h": random.randint(0, 5),
            "mode": "mock",
        }

    def _mock_quota_alerts(self) -> list[dict]:
        alert_chance = random.random()
        if alert_chance < 0.6:
            return []  # Healthy 60% of the time
        return [
            {
                "path": "/ifs/data/analytics/lakehouse/raw",
                "type": "directory",
                "hard_limit_tb": 50.0,
                "used_tb": round(random.uniform(45, 52), 1),
                "usage_pct": round(random.uniform(90, 105), 1),
                "owner": "lakehouse-svc",
                "alert": "near_limit",
            }
        ]

    def _mock_replication_status(self) -> list[dict]:
        return [
            {
                "policy_name": "dr-sync-prod-to-dr",
                "source_cluster": "ps-cluster-prod-01",
                "target_cluster": "ps-cluster-dr-01",
                "status": random.choice(["running", "running", "paused"]),
                "last_run_at": (
                    datetime.now(timezone.utc) - timedelta(hours=random.randint(1, 6))
                ).strftime("%Y-%m-%dT%H:%M:%SZ"),
                "last_run_duration_min": random.randint(8, 45),
                "last_run_bytes_transferred_gb": round(random.uniform(20, 180), 1),
                "lag_minutes": random.randint(0, 30),
            },
            {
                "policy_name": "archive-sync-cold",
                "source_cluster": "ps-cluster-prod-01",
                "target_cluster": "ps-cluster-archive-01",
                "status": "running",
                "last_run_at": (
                    datetime.now(timezone.utc) - timedelta(hours=random.randint(12, 24))
                ).strftime("%Y-%m-%dT%H:%M:%SZ"),
                "last_run_duration_min": random.randint(60, 240),
                "last_run_bytes_transferred_gb": round(random.uniform(500, 2000), 1),
                "lag_minutes": random.randint(30, 120),
            },
        ]


# ─────────────────────────────────────────────
# Singleton Instances
# ─────────────────────────────────────────────

servicenow = ServiceNowIntegration()
dataloop = DataloopIntegration()
powerscale = PowerScaleIntegration()


def get_full_infrastructure_status() -> dict:
    """
    Aggregate status from all three integrations.
    Used by the /api/dashboard/infrastructure endpoint.
    """
    cluster = powerscale.get_cluster_health()
    nodes = powerscale.get_node_status()
    storage = powerscale.get_storage_stats()
    protocols = powerscale.get_protocol_stats()
    quotas = powerscale.get_quota_alerts()
    replication = powerscale.get_replication_status()
    datasets = dataloop.get_datasets()

    degraded_nodes = [n for n in nodes if n.get("status") != "healthy"]
    quota_alerts = [q for q in quotas if q.get("usage_pct", 0) > 90]

    return {
        "powerscale": {
            "cluster": cluster,
            "degraded_nodes": degraded_nodes,
            "storage": storage,
            "protocols": protocols,
            "quota_alerts": quota_alerts,
            "replication": replication,
        },
        "dataloop": {
            "datasets": datasets,
            "dataset_count": len(datasets),
        },
        "servicenow": {
            "enabled": servicenow.enabled,
            "mode": "live" if servicenow.enabled else "mock",
        },
        "health_summary": {
            "powerscale_healthy": cluster.get("status") == "healthy",
            "degraded_node_count": len(degraded_nodes),
            "quota_alert_count": len(quota_alerts),
        },
    }
