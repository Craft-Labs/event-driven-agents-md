"""Simulated production event stream (alerts, error logs, deployments, metrics)."""
from __future__ import annotations

import itertools
from datetime import datetime, timedelta, timezone
from typing import Any

from .events import Event

DAY = "2026-12-22"


def at(clock: str) -> datetime:
    return datetime.fromisoformat(f"{DAY}T{clock}").replace(tzinfo=timezone.utc)


class _Builder:
    def __init__(self) -> None:
        self._seq = itertools.count(1)
        self.events: list[Event] = []

    def event(self, type: str, clock: str | datetime, source: str, **payload: Any) -> Event:
        ts = at(clock) if isinstance(clock, str) else clock
        e = Event(id=f"evt-{next(self._seq):04d}", type=type, ts=ts, source=source, payload=payload)
        self.events.append(e)
        return e

    def deploy(self, service: str, version: str, previous: str, start: str, end: str) -> None:
        deploy_id = f"dep-{service.split('-')[0]}-{version}"
        common = {"service": service, "deploy_id": deploy_id, "version": version, "previous_version": previous}
        self.event("deployment.started", start, "ci/cd", **common)
        self.event("deployment.finished", end, "ci/cd", **common)

    def errors(self, service: str, start: str, count: int, every_s: int, message: str) -> None:
        t0 = at(start)
        for i in range(count):
            self.event("log.error", t0 + timedelta(seconds=i * every_s), "log-shipper", service=service, message=message)


def build_stream() -> list[Event]:
    """Return events in *arrival* order - which deliberately differs from event-time order."""
    b = _Builder()

    # 1. checkout: bad deploy -> spike 1 min later -> rollback; ticket + Teams page succeed.
    b.errors("checkout-service", "09:58:30", 1, 0, "Connection reset by peer")
    b.deploy("checkout-service", "v2.4.0", "v2.3.7", "10:00:00", "10:01:00")
    b.errors("checkout-service", "10:02:00", 8, 8, "HTTP 500 TypeError: cannot read 'currency' of undefined")
    alert = b.event(
        "alert.fired", "10:02:20", "alertmanager",
        alert_id="ALRT-1001", service="checkout-service", severity="critical", title="checkout 5xx rate > 5%",
    )
    breach = b.event(
        "metric.threshold_breached", "10:02:50", "prometheus",
        service="checkout-service", metric="error_rate", value=0.12, threshold=0.05,
    )
    b.event(
        "alert.fired", "10:03:30", "alertmanager",
        alert_id="ALRT-1001", service="checkout-service", severity="critical", title="checkout 5xx rate > 5% (re-fire)",
    )

    # 2. search: deployed long ago, spikes at 10:20 -> investigate, no rollback.
    b.deploy("search-service", "v7.1.0", "v7.0.3", "10:04:00", "10:05:00")
    b.errors("search-service", "10:20:00", 8, 6, "TimeoutError: elasticsearch query exceeded 2s")

    # 3. payments: bad deploy -> rollback; Teams is down -> saga compensates by flagging the ticket.
    b.deploy("payments-service", "v3.8.0", "v3.7.4", "10:09:00", "10:10:00")
    b.errors("payments-service", "10:11:00", 10, 5, "NullPointerException in RefundService.process")

    # 4. catalog: healthy deploy, a single stray error -> nothing happens.
    b.deploy("catalog-service", "v1.12.0", "v1.11.2", "10:15:00", "10:16:00")
    b.errors("catalog-service", "10:17:10", 1, 0, "WARN-as-ERROR: slow cache warmup")

    # 5. inventory: errors already elevated BEFORE the deploy -> deploy is not blamed.
    b.errors("inventory-service", "10:22:00", 48, 10, "Deadlock found when trying to get lock")
    b.deploy("inventory-service", "v5.2.0", "v5.1.9", "10:25:00", "10:25:55")

    stream = sorted(b.events, key=lambda e: e.ts)

    # Late arrival: an error that happened at 10:02:04 shows up after the 10:02:50 breach.
    late = b.event("log.error", "10:02:04", "log-shipper", service="checkout-service", message="HTTP 500 (delayed shipper batch)")
    stream.insert(stream.index(breach) + 1, late)
    # Producer retry: the very same alert event (same id) is published a second time.
    stream.insert(stream.index(late) + 1, alert)
    return stream
