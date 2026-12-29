"""Append-only event store with per-consumer inbox checkpoints (JSON Lines on disk)."""
from __future__ import annotations

import json
from collections import defaultdict
from pathlib import Path

from .events import Event


class EventStore:
    """Immutable event log: events are only ever appended, never updated or deleted.

    Also records, per consumer, which events it has fully processed (the "inbox").
    That ordered list is both the dedupe set for at-least-once delivery and the
    recipe for rebuilding the consumer's state after a restart.
    """

    def __init__(self, directory: Path | None = None) -> None:
        self._events: list[Event] = []
        self._by_id: dict[str, Event] = {}
        self._by_cause: dict[str, list[Event]] = defaultdict(list)
        self._inbox: dict[str, list[str]] = defaultdict(list)
        self._inbox_set: dict[str, set[str]] = defaultdict(set)
        self._log_path: Path | None = None
        self._inbox_path: Path | None = None
        if directory is not None:
            directory.mkdir(parents=True, exist_ok=True)
            self._log_path = directory / "events.jsonl"
            self._inbox_path = directory / "inbox.jsonl"
            self._load()

    def _load(self) -> None:
        if self._log_path and self._log_path.exists():
            with self._log_path.open(encoding="utf-8") as f:
                for line in f:
                    if line.strip():
                        self._index(Event.from_dict(json.loads(line)))
        if self._inbox_path and self._inbox_path.exists():
            with self._inbox_path.open(encoding="utf-8") as f:
                for line in f:
                    if line.strip():
                        rec = json.loads(line)
                        self._record(rec["consumer"], rec["event_id"])

    def _index(self, event: Event) -> None:
        self._events.append(event)
        self._by_id[event.id] = event
        if event.causation_id:
            self._by_cause[event.causation_id].append(event)

    def _record(self, consumer: str, event_id: str) -> None:
        self._inbox[consumer].append(event_id)
        self._inbox_set[consumer].add(event_id)

    # --- log -------------------------------------------------------------
    def append(self, event: Event) -> bool:
        """Append an event. Returns False (and writes nothing) if its id is already stored."""
        if event.id in self._by_id:
            return False
        self._index(event)
        if self._log_path:
            with self._log_path.open("a", encoding="utf-8") as f:
                f.write(json.dumps(event.to_dict()) + "\n")
        return True

    def get(self, event_id: str) -> Event | None:
        return self._by_id.get(event_id)

    def caused_by(self, event_id: str) -> list[Event]:
        return list(self._by_cause.get(event_id, ()))

    def events(self) -> list[Event]:
        return list(self._events)

    def __len__(self) -> int:
        return len(self._events)

    # --- consumer inbox --------------------------------------------------
    def is_processed(self, consumer: str, event_id: str) -> bool:
        return event_id in self._inbox_set[consumer]

    def mark_processed(self, consumer: str, event_id: str) -> None:
        if event_id in self._inbox_set[consumer]:
            return
        self._record(consumer, event_id)
        if self._inbox_path:
            with self._inbox_path.open("a", encoding="utf-8") as f:
                f.write(json.dumps({"consumer": consumer, "event_id": event_id}) + "\n")

    def processed(self, consumer: str) -> list[str]:
        return list(self._inbox[consumer])
