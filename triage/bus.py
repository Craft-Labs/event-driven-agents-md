"""In-process event bus with at-least-once delivery semantics."""
from __future__ import annotations

import asyncio
import random
from typing import TYPE_CHECKING, Any, Callable

from .events import Event
from .store import EventStore

if TYPE_CHECKING:
    from .agents import Agent

Tracer = Callable[..., None]


def _no_trace(kind: str, **kw: Any) -> None:
    pass


class EventBus:
    """Persist-then-fan-out bus.

    Every published event is appended to the store first (the log is the source of
    truth), then delivered to each subscribed agent's mailbox. `redelivery_rate`
    randomly delivers an event twice to simulate a broker's at-least-once guarantee.
    """

    def __init__(
        self,
        store: EventStore,
        *,
        redelivery_rate: float = 0.0,
        seed: int = 7,
        tracer: Tracer | None = None,
    ) -> None:
        self.store = store
        self.redelivery_rate = redelivery_rate
        self.hop_delay = 0.0  # seconds each agent pauses per handled event (UI slow motion)
        self.hop_skip: frozenset[str] = frozenset({"log.error"})  # high-volume types never slowed down
        self.tracer: Tracer = tracer or _no_trace
        self._rng = random.Random(seed)
        self._agents: list[Agent] = []

    def subscribe(self, agent: Agent, *, catch_up: bool = True) -> int:
        """Register an agent. With catch_up, queue every logged event it hasn't processed yet."""
        self._agents.append(agent)
        backlog = 0
        if catch_up:
            for event in self.store.events():
                if agent.wants(event) and not self.store.is_processed(agent.name, event.id):
                    agent.mailbox.put_nowait(event)
                    backlog += 1
        return backlog

    def unsubscribe(self, agent: Agent) -> None:
        self._agents.remove(agent)

    async def publish(self, event: Event) -> None:
        fresh = self.store.append(event)
        self.tracer("publish" if fresh else "republish", event=event)
        for agent in list(self._agents):
            if not agent.wants(event):
                continue
            agent.mailbox.put_nowait(event)
            if self._rng.random() < self.redelivery_rate:
                self.tracer("redeliver", agent=agent.name, event=event)
                agent.mailbox.put_nowait(event)

    async def drain(self) -> None:
        """Wait until every mailbox is empty and every agent is idle (cascades included)."""
        while True:
            await asyncio.gather(*(a.mailbox.join() for a in self._agents))
            if all(a.idle for a in self._agents):
                return
