"""Event-time windowing primitives."""
from __future__ import annotations

import bisect
from collections import defaultdict
from datetime import datetime, timedelta


class SlidingWindow:
    """Per-key sorted index of event timestamps supporting arbitrary window counts.

    Timestamps are inserted in sorted position, so late / out-of-order events land in
    the correct window: windows are defined by event time, not arrival time.
    """

    def __init__(self, retention: timedelta = timedelta(hours=1)) -> None:
        self._series: dict[str, list[datetime]] = defaultdict(list)
        self._retention = retention

    def add(self, key: str, ts: datetime) -> None:
        series = self._series[key]
        bisect.insort(series, ts)
        cutoff = series[-1] - self._retention
        if series[0] < cutoff:
            del series[: bisect.bisect_left(series, cutoff)]

    def count(self, key: str, start: datetime, end: datetime) -> int:
        """Number of events with start <= ts <= end."""
        series = self._series.get(key, [])
        return bisect.bisect_right(series, end) - bisect.bisect_left(series, start)

    def sliding_count(self, key: str, end: datetime, size: timedelta) -> int:
        return self.count(key, end - size, end)
