# Sonora — The Voice of Your Data

> An enterprise AI voice and chat agent for Dell's Unstructured Data Support (UDS) organization, built to demonstrate real-world MLOps, unstructured data pipelines, and conversational AI applied directly to the Dell Data Lakehouse and Dataloop platform mission.

---

## What Sonora Does

Sonora is a production-grade AI agent with five operating modes — each aligned to Dell UDS's core work:

| Mode | What It Does | Dell Alignment |
|------|-------------|----------------|
| **Ticket Triage** | Ingests unstructured support tickets, classifies by severity (P1–P4), product (PowerScale/Dataloop/Data Lakehouse), and routes to the right team | UDS support operations |
| **Pipeline Intelligence** | Answers natural-language questions about Iceberg table health, ingestion job status, and unstructured data backlog | Data Lakehouse / Starburst |
| **Customer Onboarding** | Guides enterprise customers through PowerScale or Dataloop setup via conversational AI, capturing configuration requirements and scheduling SE calls | UDS onboarding workflow |
| **Annotation Queue Manager** | Triages unstructured data (audio, images, text, LiDAR) into Dataloop annotation queues, tracks progress, surfaces bottlenecks | Dataloop platform |
| **Unstructured Intelligence** | Processes raw inputs (support logs, call transcripts, emails) and extracts structured insights — sentiment, action items, escalation flags | AI readiness / MLOps |

---

## Architecture

```
┌─────────────────────────────────────────────────────┐
│                   SONORA FRONTEND                    │
│  index.html (demo)    dashboard.html (ops center)   │
│  sonora-widget.js (embeddable chat widget)          │
└──────────────────────┬──────────────────────────────┘
                       │ REST API
┌──────────────────────▼──────────────────────────────┐
│                  FLASK BACKEND (app.py)              │
│  22 API endpoints — chat, voice, tickets,           │
│  pipeline, onboarding, annotations, dashboard       │
└──────┬──────────┬──────────┬───────────┬────────────┘
       │          │          │           │
┌──────▼──┐ ┌────▼────┐ ┌───▼───┐ ┌────▼──────────┐
│ agent.py│ │voice.py │ │data   │ │integrations.py│
│GPT-4o + │ │OpenAI   │ │store  │ │ServiceNow     │
│function │ │TTS/nova │ │SQLite │ │Dataloop API   │
│calling  │ │Whisper  │ │5 tabs │ │PowerScale     │
└─────────┘ └─────────┘ └───────┘ └───────────────┘
```

---

## Quick Start

### Prerequisites
- Python 3.9+
- An OpenAI API key (everything else runs in mock mode without credentials)

### Setup

```bash
git clone https://github.com/AccentsAMillion/sonora-growth-engine
cd sonora-growth-engine/backend

pip install -r requirements.txt

cp .env.example .env
# Add your OPENAI_API_KEY to .env

python seed_data.py   # Seeds demo data
python app.py         # Starts the backend on port 5000
```

Then open `frontend/index.html` in your browser for the demo, or `frontend/dashboard.html` for the ops dashboard.

---

## Demo Conversations

**Ticket Triage:**
> "We have a PowerScale cluster at a federal agency — nodes are throwing SyncIQ errors and one node is showing degraded status."
> → Sonora classifies as P1, tags PowerScale + SyncIQ, creates ticket, notifies federal support team

**Pipeline Intelligence:**
> "How many Iceberg ingestion jobs failed in the last 24 hours?"
> → Sonora queries the pipeline data store and returns structured results with job IDs and error codes

**Customer Onboarding:**
> "We're a new Dataloop customer, not sure where to start with our annotation pipeline."
> → Sonora walks through qualification, captures dataset type, team size, use case, schedules SE call

---

## Tech Stack

| Layer | Technology |
|-------|-----------|
| AI Brain | OpenAI GPT-4o with function calling |
| Voice | OpenAI TTS (nova voice) + Whisper transcription |
| Backend | Python / Flask |
| Database | SQLite (PostgreSQL-ready) |
| Integrations | ServiceNow, Dataloop API, PowerScale metrics (mock + live) |
| Scheduler | APScheduler — escalation engine, SLA warnings |
| Frontend | HTML/CSS/JS + Chart.js |

---

## API Endpoints

| Method | Endpoint | Description |
|--------|----------|-------------|
| POST | `/api/chat` | Send message to Sonora, get AI response |
| POST | `/api/voice` | Voice input → Sonora response + TTS audio |
| GET | `/api/tickets` | All support tickets |
| POST | `/api/tickets` | Create new ticket (or let Sonora triage) |
| GET | `/api/pipeline` | Pipeline job status |
| GET | `/api/annotations` | Annotation queue status |
| GET | `/api/onboarding` | Active onboarding sessions |
| GET | `/api/dashboard` | Full ops dashboard stats |
| POST | `/api/tts` | Text → Sonora's voice (audio stream) |
| POST | `/api/webhook/servicenow` | ServiceNow webhook receiver |

---

## Replacing the Voice

Sonora currently uses OpenAI's `nova` voice. To swap in a cloned voice:
1. Clone the voice in ElevenLabs
2. Set `ELEVENLABS_API_KEY` and `ELEVENLABS_VOICE_ID` in `.env`
3. Update `sonora/voice.py` to route to ElevenLabs TTS

---

## Project Context

Built as a personal project to demonstrate hands-on expertise with:
- Conversational AI agent design and MLOps pipelines
- Unstructured data processing (the core of Dell's UDS mission)
- Dataloop-compatible annotation workflows
- Enterprise AI infrastructure patterns aligned to Dell's Data Lakehouse platform

**Related projects:**
- [iceberg-trino-lab](https://github.com/AccentsAMillion/iceberg-trino-lab) — Apache Iceberg + Trino Data Lakehouse lab
- [unstructured-ingestion-pipeline](https://github.com/AccentsAMillion/unstructured-ingestion-pipeline) — Unstructured data ETL pipeline
- [audio-to-structured-workflow](https://github.com/AccentsAMillion/audio-to-structured-workflow) — Audio → annotation pipeline
