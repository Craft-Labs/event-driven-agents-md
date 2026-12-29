"""Plays "production" for the sample app in live mode.

After a real GitHub Actions deploy, synthetic orders are sent to the code of the
*deployed commit* (loaded with `git show <sha>:app/orders_service/pricing.py`). If that
commit has a bug, real exceptions become `log.error` events for the triage agent.
The code executed is the code of your own repository at that commit.
"""
from __future__ import annotations

import logging
import random
import subprocess
import uuid
from collections.abc import Callable
from datetime import datetime, timezone
from pathlib import Path
from typing import Any

from .events import Event
from .github import SERVICE, SHA_RE

log = logging.getLogger(__name__)

PRICING_PATH = "app/orders_service/pricing.py"
CURRENCIES = (("USD", 0.5), ("EUR", 0.3), ("GBP", 0.2))


class ProductionSimulator:
    def __init__(self, repo_dir: Path, service: str = SERVICE, rps: float = 2.0, seed: int | None = None) -> None:
        self.repo_dir = repo_dir
        self.service = service
        self.rps = rps
        self.stable: tuple[str, str] | None = None  # (commit, chaos) serving traffic
        self.canary: tuple[str, str] | None = None  # new release on part of the pods (mixed versions)
        self.canary_share = 0.0
        self.requests = 0
        self.errors = 0
        self._handlers: dict[str, Callable[[dict[str, Any]], dict[str, Any]]] = {}
        self._rng = random.Random(seed)
        self._seq = 0

    # --- follow the deploys -------------------------------------------------
    def on_event(self, event: Event) -> None:
        p = event.payload
        if p.get("service") != self.service or not p.get("sha"):
            return
        release = (p["sha"], p.get("chaos", "none"))
        match event.type:
            case "deployment.finished":
                self.stable, self.canary = release, None
            case "deployment.failed" if p.get("partial"):
                self.canary = release
                self.canary_share = (p.get("updated") or 3) / (p.get("total") or 10)
            case "deployment.rolled_back":
                if p.get("previous_sha"):
                    self.stable = (p["previous_sha"], p.get("previous_chaos", "none"))
                self.canary = None

    # --- load the code of a commit -------------------------------------------
    def _git(self, *args: str) -> str:
        return subprocess.run(["git", *args], cwd=self.repo_dir, capture_output=True, text=True, timeout=30, check=True).stdout

    def _source(self, sha: str) -> str:
        if not SHA_RE.match(sha):
            raise ValueError("invalid commit sha")
        try:
            return self._git("show", f"{sha}:{PRICING_PATH}")
        except subprocess.CalledProcessError:
            self._git("fetch", "--quiet", "origin")
            return self._git("show", f"{sha}:{PRICING_PATH}")

    def handler(self, sha: str) -> Callable[[dict[str, Any]], dict[str, Any]]:
        if sha not in self._handlers:
            try:
                namespace: dict[str, Any] = {"__name__": f"orders_service_{sha[:7]}"}
                exec(compile(self._source(sha), f"{PRICING_PATH}@{sha[:7]}", "exec"), namespace)  # noqa: S102
                self._handlers[sha] = namespace["handle_order"]
            except Exception as exc:  # a broken commit (e.g. SyntaxError) fails every request
                log.warning("could not load %s at %s: %s", PRICING_PATH, sha[:7], exc)
                error = exc

                def broken(order: dict[str, Any]) -> dict[str, Any]:
                    raise error

                self._handlers[sha] = broken
        return self._handlers[sha]

    # --- traffic ------------------------------------------------------------
    def _order(self) -> dict[str, Any]:
        self._seq += 1
        currency = self._rng.choices([c for c, _ in CURRENCIES], [w for _, w in CURRENCIES])[0]
        items = [{"price": round(self._rng.uniform(3, 60), 2), "qty": self._rng.randint(1, 3)}
                 for _ in range(self._rng.randint(1, 4))]
        return {"id": f"o-{self._seq}", "currency": currency, "items": items}

    def serve_one(self) -> str | None:
        """Handle one synthetic request. Returns an error message, or None if it succeeded."""
        if not self.stable:
            return None  # nothing deployed yet in this session
        sha, chaos = self.canary if self.canary and self._rng.random() < self.canary_share else self.stable
        order = self._order()
        self.requests += 1
        try:
            if chaos == "runtime-bug" and self._rng.random() < 0.35:
                raise TypeError("'NoneType' object is not subscriptable in apply_discounts (chaos=runtime-bug)")
            self.handler(sha)(order)
            return None
        except Exception as exc:
            self.errors += 1
            return f"{type(exc).__name__}: {exc} ({order['currency']} order on {sha[:7]})"

    def error_event(self, message: str) -> Event:
        return Event(f"prod-{uuid.uuid4().hex[:12]}", "log.error", datetime.now(timezone.utc), "production",
                     {"service": self.service, "message": message})

    def snapshot(self) -> dict[str, Any]:
        label = lambda r: (r[0][:7] if r[1] == "none" else f"{r[0][:7]}+{r[1]}") if r else None  # noqa: E731
        return {
            "stable": label(self.stable),
            "canary": label(self.canary),
            "canary_share": round(self.canary_share, 2),
            "chaos": self.stable[1] if self.stable else "none",
            "requests": self.requests,
            "errors": self.errors,
        }
