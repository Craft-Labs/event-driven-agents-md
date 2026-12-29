"""Fake external systems the worker agents call (ticketing, chat, dashboard)."""
from __future__ import annotations

from dataclasses import dataclass, field


@dataclass
class Ticket:
    id: str
    idempotency_key: str
    title: str
    body: str
    status: str = "open"
    notes: list[str] = field(default_factory=list)
    url: str = ""


class TicketSystemError(Exception):
    pass


class FakeTicketSystem:
    """Supports an idempotency key, like most real ticketing / payment APIs."""

    def __init__(self) -> None:
        self.tickets: dict[str, Ticket] = {}
        self._by_key: dict[str, str] = {}
        self.create_calls = 0
        self.down = False

    def create(self, idempotency_key: str, title: str, body: str, meta: dict | None = None) -> Ticket:
        self.create_calls += 1
        if self.down:
            raise TicketSystemError("503 ticketing API unavailable")
        if idempotency_key in self._by_key:
            return self.tickets[self._by_key[idempotency_key]]
        ticket = Ticket(f"INC-{1001 + len(self.tickets)}", idempotency_key, title, body)
        self.tickets[ticket.id] = ticket
        self._by_key[idempotency_key] = ticket.id
        return ticket

    def flag(self, ticket_id: str, reason: str) -> Ticket:
        ticket = self.tickets[ticket_id]
        if ticket.status != "flagged":
            ticket.status = "flagged"
            ticket.notes.append(reason)
        return ticket

    def close(self, ticket_id: str, reason: str) -> Ticket:
        ticket = self.tickets[ticket_id]
        if ticket.status != "closed":
            ticket.status = "closed"
            ticket.notes.append(reason)
        return ticket

    def reopen(self, ticket_id: str, reason: str) -> Ticket:
        ticket = self.tickets[ticket_id]
        if ticket.status != "needs-human":
            ticket.status = "needs-human"
            ticket.notes.append(reason)
        return ticket


class TeamsError(Exception):
    pass


class FakeTeams:
    def __init__(self, unavailable_channels: set[str] | None = None) -> None:
        self.unavailable_channels = set(unavailable_channels or ())
        self.down = False  # global outage switch
        self.messages: list[dict[str, str]] = []
        self.attempts = 0

    def post(self, channel: str, text: str, client_msg_id: str) -> str:
        self.attempts += 1
        if self.down or channel in self.unavailable_channels:
            raise TeamsError(f"503 Teams webhook unavailable for channel {channel}")
        for msg in self.messages:
            if msg["client_msg_id"] == client_msg_id:
                return msg["ts"]
        ts = f"{len(self.messages) + 1:04d}.000100"
        self.messages.append({"channel": channel, "text": text, "client_msg_id": client_msg_id, "ts": ts})
        return ts


class DashboardError(Exception):
    pass


class FakeDashboard:
    def __init__(self) -> None:
        self.status: dict[str, str] = {}
        self.history: list[tuple[str, str]] = []
        self.down = False

    def set_status(self, service: str, status: str) -> None:
        if self.down:
            raise DashboardError("502 status page API unavailable")
        self.status[service] = status
        self.history.append((service, status))
