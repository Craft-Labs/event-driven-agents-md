"""Read-model projection: the system's health is a pure fold over the event log."""
from __future__ import annotations

from collections.abc import Iterable
from typing import Any

from .events import Event

_STATUS_BY_ACTION = {"rollback": "rollback-suggested", "investigate": "investigating"}


def project(events: Iterable[Event]) -> dict[str, Any]:
    services: dict[str, dict[str, Any]] = {}
    incidents: dict[str, dict[str, Any]] = {}
    sagas: dict[str, dict[str, Any]] = {}
    tickets: dict[str, dict[str, Any]] = {}
    teams: list[dict[str, str]] = []
    dashboard: dict[str, str] = {}
    commands: dict[str, dict[str, Any]] = {}  # command event id -> payload, to enrich their results

    for e in events:
        p = e.payload
        svc = None
        if "service" in p:
            svc = services.setdefault(p["service"], {"version": None, "status": "healthy", "errors": 0})
        saga = sagas.get(p.get("saga_id", ""))
        if saga is not None and e.type != "saga.started":
            saga["trail"].append(e.type)

        match e.type:
            case "deployment.finished":
                svc["version"] = p["version"]
            case "deployment.failed" if p.get("partial"):
                svc["version"] = f"{p['previous_version']}+{p['version']} (mixed)"
            case "deployment.rolled_back":
                svc["version"] = p["previous_version"]
            case "log.error":
                svc["errors"] += 1
            case "triage.decision_made":
                incidents[p["incident_key"]] = {
                    "action": p["action"],
                    "confidence": p["confidence"],
                    "rationale": p["rationale"],
                    "by": p.get("reasoner", "rules"),
                    "at": e.ts.isoformat(),
                }
                svc["status"] = _STATUS_BY_ACTION[p["action"]]
            case "saga.started":
                sagas[p["saga_id"]] = {"status": "running", "trail": []}
            case "saga.completed" | "saga.compensated" | "saga.resolved" | "saga.escalated":
                sagas[p["saga_id"]]["status"] = e.type.split(".")[1]
            case "incident.resolved":
                svc["status"] = "healthy"
                if p["incident_key"] in incidents:
                    incidents[p["incident_key"]]["resolved"] = p["how"]
            case "incident.reopened":
                svc["status"] = "needs-human"
                if p["incident_key"] in incidents:
                    incidents[p["incident_key"]].pop("resolved", None)
                    incidents[p["incident_key"]]["reopened"] = p["reason"]
            case "ticket.closed":
                tickets[p["ticket_id"]]["status"] = "closed"
            case "ticket.reopened":
                tickets[p["ticket_id"]]["status"] = "needs-human"
                tickets[p["ticket_id"]]["note"] = p.get("reason")
            case "ticket.create" | "notification.send":
                commands[e.id] = p
            case "ticket.created":
                title = commands.get(e.causation_id or "", {}).get("title", p["saga_id"])
                tickets.setdefault(p["ticket_id"], {"saga_id": p["saga_id"], "title": title, "status": "open", "note": None,
                                                    "url": p.get("url", "")})
            case "ticket.flagged":
                tickets[p["ticket_id"]]["status"] = "flagged"
                tickets[p["ticket_id"]]["note"] = p.get("reason")
            case "notification.sent":
                text = commands.get(e.causation_id or "", {}).get("text", "")
                teams.append({"channel": p["channel"], "text": text})
            case "dashboard.updated" | "dashboard.reverted":
                dashboard[p["service"]] = p["status"]

    return {
        "services": services,
        "incidents": incidents,
        "sagas": sagas,
        "tickets": tickets,
        "teams": teams,
        "dashboard": dashboard,
    }
