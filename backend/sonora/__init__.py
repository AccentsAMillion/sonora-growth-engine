"""
sonora/ — Sonora Dell UDS AI Engine Package
=============================================
Exports the primary classes for use in app.py and other consumers.

Quick start:
    from sonora.agent import SonoraAgent
    from sonora.voice import SonoraVoice
    from sonora import data_store as ds
    from sonora.workflows import WorkflowEngine
    from sonora.integrations import servicenow, dataloop, powerscale

Package structure:
    agent.py        — Conversational AI brain (GPT-4o, 5 modes)
    voice.py        — TTS (OpenAI nova / platform) + Whisper transcription
    data_store.py   — SQLite persistence (tickets, pipelines, annotation, onboarding)
    workflows.py    — Background automation (escalation, alerts, follow-ups)
    integrations.py — ServiceNow, Dataloop, PowerScale connectors (live + mock)
"""

__version__ = "2.0.0"
__author__ = "Sonora Dell UDS Team"
