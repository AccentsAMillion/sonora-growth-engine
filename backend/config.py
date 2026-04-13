"""
config.py — Sonora Dell UDS Configuration
==========================================
All settings sourced from environment variables with sensible defaults.
Sonora runs with only OPENAI_API_KEY set; all third-party integrations
(ServiceNow, Dataloop, PowerScale) degrade gracefully when credentials
are absent, returning mock/simulated responses instead.
"""

import os
from dotenv import load_dotenv

# Load .env file if present (development convenience)
load_dotenv()


# ─────────────────────────────────────────────
# AI / Core
# ─────────────────────────────────────────────
OPENAI_API_KEY: str = os.getenv("OPENAI_API_KEY", "")

# Model used for Sonora's conversational brain
OPENAI_CHAT_MODEL: str = os.getenv("OPENAI_CHAT_MODEL", "gpt-4o")

# TTS — "nova" voice: warm, precise, professional; best match for Sonora's enterprise character
OPENAI_TTS_MODEL: str = os.getenv("OPENAI_TTS_MODEL", "tts-1")
OPENAI_TTS_VOICE: str = os.getenv("OPENAI_TTS_VOICE", "nova")

# Whisper transcription model
OPENAI_WHISPER_MODEL: str = os.getenv("OPENAI_WHISPER_MODEL", "whisper-1")


# ─────────────────────────────────────────────
# Dell / Org Identity
# ─────────────────────────────────────────────
ORG_NAME: str = os.getenv("ORG_NAME", "Dell Technologies")
TEAM_NAME: str = os.getenv("TEAM_NAME", "Unstructured Data Support")
SONORA_TAGLINE: str = "The Voice of Your Data"

# The UDS product lines Sonora understands
SUPPORTED_PRODUCTS: list[str] = [
    "PowerScale",
    "Data Lakehouse",
    "Dataloop",
    "ObjectScale",
    "ECS",
]

# SLA thresholds (hours) by severity — used by ticket triage and escalation engine
SLA_HOURS: dict[str, int] = {
    "P1": int(os.getenv("SLA_P1_HOURS", "1")),    # Critical — system down
    "P2": int(os.getenv("SLA_P2_HOURS", "4")),    # High — severe degradation
    "P3": int(os.getenv("SLA_P3_HOURS", "24")),   # Medium — partial impact
    "P4": int(os.getenv("SLA_P4_HOURS", "72")),   # Low — question / enhancement
}

# Team routing map: product → owning team queue
ROUTING_MAP: dict[str, str] = {
    "powerscale": os.getenv("QUEUE_POWERSCALE", "UDS-PowerScale"),
    "data lakehouse": os.getenv("QUEUE_LAKEHOUSE", "UDS-Lakehouse"),
    "dataloop": os.getenv("QUEUE_DATALOOP", "UDS-Dataloop"),
    "objectscale": os.getenv("QUEUE_OBJECTSCALE", "UDS-ObjectScale"),
    "ecs": os.getenv("QUEUE_ECS", "UDS-ECS"),
    "general": os.getenv("QUEUE_GENERAL", "UDS-Triage"),
}


# ─────────────────────────────────────────────
# ServiceNow Integration
# ─────────────────────────────────────────────
SERVICENOW_INSTANCE: str = os.getenv("SERVICENOW_INSTANCE", "")   # e.g. dell.service-now.com
SERVICENOW_USERNAME: str = os.getenv("SERVICENOW_USERNAME", "")
SERVICENOW_PASSWORD: str = os.getenv("SERVICENOW_PASSWORD", "")
SERVICENOW_CLIENT_ID: str = os.getenv("SERVICENOW_CLIENT_ID", "")
SERVICENOW_CLIENT_SECRET: str = os.getenv("SERVICENOW_CLIENT_SECRET", "")

SERVICENOW_ENABLED: bool = bool(SERVICENOW_INSTANCE and SERVICENOW_USERNAME)


# ─────────────────────────────────────────────
# Dataloop Integration
# ─────────────────────────────────────────────
DATALOOP_API_KEY: str = os.getenv("DATALOOP_API_KEY", "")
DATALOOP_BASE_URL: str = os.getenv("DATALOOP_BASE_URL", "https://gate.dataloop.ai/api/v1")
DATALOOP_PROJECT_ID: str = os.getenv("DATALOOP_PROJECT_ID", "")

DATALOOP_ENABLED: bool = bool(DATALOOP_API_KEY and DATALOOP_PROJECT_ID)


# ─────────────────────────────────────────────
# PowerScale / OneFS Metrics Integration
# ─────────────────────────────────────────────
POWERSCALE_HOST: str = os.getenv("POWERSCALE_HOST", "")
POWERSCALE_API_USER: str = os.getenv("POWERSCALE_API_USER", "")
POWERSCALE_API_PASS: str = os.getenv("POWERSCALE_API_PASS", "")
POWERSCALE_PORT: int = int(os.getenv("POWERSCALE_PORT", "8080"))

POWERSCALE_ENABLED: bool = bool(POWERSCALE_HOST and POWERSCALE_API_USER)


# ─────────────────────────────────────────────
# Pipeline / Lakehouse Metrics
# ─────────────────────────────────────────────
LAKEHOUSE_METRICS_URL: str = os.getenv("LAKEHOUSE_METRICS_URL", "")
LAKEHOUSE_API_KEY: str = os.getenv("LAKEHOUSE_API_KEY", "")

LAKEHOUSE_ENABLED: bool = bool(LAKEHOUSE_METRICS_URL and LAKEHOUSE_API_KEY)


# ─────────────────────────────────────────────
# Twilio (SMS notifications to ops team)
# ─────────────────────────────────────────────
TWILIO_ACCOUNT_SID: str = os.getenv("TWILIO_ACCOUNT_SID", "")
TWILIO_AUTH_TOKEN: str = os.getenv("TWILIO_AUTH_TOKEN", "")
TWILIO_PHONE_NUMBER: str = os.getenv("TWILIO_PHONE_NUMBER", "")

TWILIO_ENABLED: bool = bool(
    TWILIO_ACCOUNT_SID and TWILIO_AUTH_TOKEN and TWILIO_PHONE_NUMBER
)


# ─────────────────────────────────────────────
# Database
# ─────────────────────────────────────────────
DATABASE_PATH: str = os.getenv("DATABASE_PATH", "sonora_dell.db")


# ─────────────────────────────────────────────
# Audio Storage
# ─────────────────────────────────────────────
AUDIO_TEMP_DIR: str = os.getenv("AUDIO_TEMP_DIR", "/tmp/sonora_audio")
AUDIO_MAX_AGE_SECONDS: int = int(os.getenv("AUDIO_MAX_AGE_SECONDS", "3600"))


# ─────────────────────────────────────────────
# Flask
# ─────────────────────────────────────────────
FLASK_SECRET_KEY: str = os.getenv(
    "FLASK_SECRET_KEY", "sonora-dell-uds-dev-secret-change-in-production"
)
FLASK_DEBUG: bool = os.getenv("FLASK_DEBUG", "false").lower() == "true"
FLASK_PORT: int = int(os.getenv("PORT", "5000"))


# ─────────────────────────────────────────────
# Scheduler (workflow engine)
# ─────────────────────────────────────────────
# How often the workflow engine polls for due tasks (seconds)
WORKFLOW_INTERVAL_SECONDS: int = int(os.getenv("WORKFLOW_INTERVAL_SECONDS", "120"))

# Escalation: if a P1 ticket is unassigned beyond this many minutes, auto-escalate
P1_ESCALATION_MINUTES: int = int(os.getenv("P1_ESCALATION_MINUTES", "15"))
P2_ESCALATION_MINUTES: int = int(os.getenv("P2_ESCALATION_MINUTES", "60"))

# Annotation queue alert threshold (% complete triggers alert if BELOW this)
ANNOTATION_ALERT_THRESHOLD_PCT: int = int(
    os.getenv("ANNOTATION_ALERT_THRESHOLD_PCT", "20")
)


# ─────────────────────────────────────────────
# Onboarding
# ─────────────────────────────────────────────
# Number of days after first contact before sending onboarding follow-up
ONBOARDING_FOLLOWUP_DAYS: int = int(os.getenv("ONBOARDING_FOLLOWUP_DAYS", "2"))

# Default SE (Sales Engineer) for new onboarding sessions
DEFAULT_SE: str = os.getenv("DEFAULT_SE", "Next available SE")


def print_config_summary() -> None:
    """Print a startup summary of which integrations are active."""
    lines = [
        "=" * 56,
        "  Sonora — Dell UDS Enterprise AI Assistant",
        "=" * 56,
        f"  Org/Team    : {ORG_NAME} / {TEAM_NAME}",
        f"  OpenAI      : {'✓ configured' if OPENAI_API_KEY else '✗ missing — text mode only'}",
        f"  ServiceNow  : {'✓ configured' if SERVICENOW_ENABLED else '✗ not configured — mock mode'}",
        f"  Dataloop    : {'✓ configured' if DATALOOP_ENABLED else '✗ not configured — mock mode'}",
        f"  PowerScale  : {'✓ configured' if POWERSCALE_ENABLED else '✗ not configured — mock mode'}",
        f"  Lakehouse   : {'✓ configured' if LAKEHOUSE_ENABLED else '✗ not configured — mock mode'}",
        f"  Twilio SMS  : {'✓ configured' if TWILIO_ENABLED else '✗ not configured — disabled'}",
        f"  Database    : {DATABASE_PATH}",
        "=" * 56,
    ]
    print("\n".join(lines))
