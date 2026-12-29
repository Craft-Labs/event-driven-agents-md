"""Wiring: one event store, one bus, a topology of agents, and fake external systems."""
from __future__ import annotations

import asyncio
from collections.abc import Iterable
from dataclasses import dataclass, field

from .agents import Agent, DashboardAgent, IncidentSaga, NotifierAgent, TicketAgent, TriageAgent
from .bus import EventBus, Tracer
from .events import Event
from .externals import FakeDashboard, FakeTeams, FakeTicketSystem
from .reasoner import Reasoner
from .store import EventStore


@dataclass
class Externals:
    tickets: FakeTicketSystem = field(default_factory=FakeTicketSystem)
    teams: FakeTeams = field(default_factory=lambda: FakeTeams(unavailable_channels={"oncall-payments"}))
    dashboard: FakeDashboard = field(default_factory=FakeDashboard)


class TriageSystem:
    def __init__(
        self,
        store: EventStore,
        externals: Externals | None = None,
        *,
        reasoner: Reasoner | None = None,
        redelivery_rate: float = 0.0,
        seed: int = 7,
        tracer: Tracer | None = None,
    ) -> None:
        self.store = store
        self.externals = externals or Externals()
        self.reasoner = reasoner
        self.bus = EventBus(store, redelivery_rate=redelivery_rate, seed=seed, tracer=tracer)
        self.agents: list[Agent] = []

    def start(self) -> int:
        """Spawn agents, rebuild their state from the log, and queue missed events.

        Returns the number of backlog events queued for catch-up.
        """
        ex = self.externals
        self.agents = [
            TriageAgent(self.bus, self.reasoner),
            IncidentSaga(self.bus),
            TicketAgent(self.bus, ex.tickets),
            NotifierAgent(self.bus, ex.teams),
            DashboardAgent(self.bus, ex.dashboard),
        ]
        backlog = 0
        for agent in self.agents:
            agent.restore()
            backlog += self.bus.subscribe(agent)
            agent.start()
        return backlog

    async def stop(self) -> None:
        for agent in self.agents:
            self.bus.unsubscribe(agent)
            await agent.stop()
        self.agents = []

    async def replay(self, events: Iterable[Event], *, speed: float = 0.0) -> None:
        """Publish a recorded stream. speed=60 plays one simulated minute per second; 0 = no pauses."""
        previous = None
        for event in events:
            if speed and previous and event.ts > previous:
                await asyncio.sleep((event.ts - previous).total_seconds() / speed)
            previous = max(previous, event.ts) if previous else event.ts
            await self.bus.publish(event)
            await self.bus.drain()
        await self.bus.drain()
