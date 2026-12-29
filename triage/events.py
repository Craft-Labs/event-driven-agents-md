"""Event envelope and deterministic event identity."""
from __future__ import annotations

import uuid
from dataclasses import dataclass, field
from datetime import datetime
from typing import Any

_NAMESPACE = uuid.UUID("5d0c8a52-3c1e-4b7a-9a43-6f7e2b1d9c10")


@dataclass(frozen=True)
class Event:
    id: str
    type: str
    ts: datetime  # event time (when it happened), never processing time
    source: str
    payload: dict[str, Any] = field(default_factory=dict)
    correlation_id: str | None = None  # groups every event of one incident / saga
    causation_id: str | None = None  # the event that directly caused this one

    def to_dict(self) -> dict[str, Any]:
        return {
            "id": self.id,
            "type": self.type,
            "ts": self.ts.isoformat(),
            "source": self.source,
            "payload": self.payload,
            "correlation_id": self.correlation_id,
            "causation_id": self.causation_id,
        }

    @classmethod
    def from_dict(cls, d: dict[str, Any]) -> Event:
        return cls(
            id=d["id"],
            type=d["type"],
            ts=datetime.fromisoformat(d["ts"]),
            source=d["source"],
            payload=d.get("payload") or {},
            correlation_id=d.get("correlation_id"),
            causation_id=d.get("causation_id"),
        )


def derive(
    cause: Event,
    type: str,
    source: str,
    payload: dict[str, Any],
    *,
    key: str = "",
    correlation_id: str | None = None,
) -> Event:
    """Build an output event whose id is a pure function of its cause.

    Re-processing the same input yields the same output ids, which the append-only
    store dedupes - so a crash-and-retry can never double-emit.
    """
    event_id = str(uuid.uuid5(_NAMESPACE, f"{cause.id}|{source}|{type}|{key}"))
    return Event(
        id=event_id,
        type=type,
        ts=cause.ts,
        source=source,
        payload=payload,
        correlation_id=correlation_id or cause.correlation_id,
        causation_id=cause.id,
    )
