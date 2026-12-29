"""Interactive web UI for the triage simulation (stdlib only).

    python -m triage.web               # opens http://127.0.0.1:8765
    python -m triage.web --port 9000 --no-browser
"""
from __future__ import annotations

import argparse
import asyncio
import itertools
import json
import queue
import re
import secrets
import shutil
import subprocess
import sys
import tempfile
import threading
import uuid
import webbrowser
from collections import deque
from collections.abc import Awaitable, Callable
from dataclasses import dataclass, field, replace
from datetime import datetime, timedelta
from http import HTTPStatus
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from pathlib import Path
from typing import Any
from urllib.parse import parse_qs, urlsplit

from .agents import TriageAgent
from .cluster import GITOPS_CHAOS, ClusterAdapter, cluster_token
from .demo import INPUT_TYPES, describe
from .events import Event
from .externals import FakeTeams, FakeTicketSystem
from .github import (
    CHAOS_OPTIONS, DELIVERY_RE, SHA_RE, GitHubAdapter, GitHubClient, GitHubIssues, RoutingTickets, gh_token,
    verify_signature,
)
from .production import ProductionSimulator
from .projection import project
from .reasoner import HeuristicReasoner, OllamaReasoner, Reasoner
from .runtime import Externals, TriageSystem
from .simulation import at, build_stream
from .store import EventStore

STATIC_DIR = Path(__file__).parent / "webui"
ASSETS = {
    "/": ("index.html", "text/html; charset=utf-8"),
    "/index.html": ("index.html", "text/html; charset=utf-8"),
    "/app.css": ("app.css", "text/css; charset=utf-8"),
    "/app.js": ("app.js", "application/javascript; charset=utf-8"),
}
SERVICE_RE = re.compile(r"^[a-z][a-z0-9-]{1,39}$")
VERSION_RE = re.compile(r"^v(\d+)\.(\d+)\.(\d+)$")
AGENTS = ("triage-agent", "saga-orchestrator", "ticket-agent", "notifier-agent", "dashboard-agent")
MAX_BODY = 10_000
FAILURES = {
    "bad_release": "bad release: error spike after deploy",
    "preexisting": "errors already happening before the deploy",
    "alert": "monitoring alert fires",
    "duplicate_alert": "alert delivered twice (producer retry)",
    "refire_alert": "alert re-fires",
    "metric": "error-rate metric breach",
    "late_logs": "some logs arrive late",
    "teams_outage": "Teams on-call channel down",
    "ticket_outage": "ticketing system down",
    "dashboard_outage": "status dashboard down",
    "crash": "agents crash mid-incident",
}
PIPELINE_OUTCOMES = {
    "success": "GitHub Actions deploy succeeds",
    "tests_fail": "GitHub Actions: tests fail (never deployed)",
    "fail_before": "GitHub Actions: deploy fails before the traffic switch",
    "fail_partial": "GitHub Actions: deploy fails mid-rollout (mixed versions)",
    "auto_rollback": "GitHub Actions: health check fails, pipeline rolls back by itself",
}


class Conflict(Exception):
    pass


MAX_WEBHOOK_BODY = 5_000_000


@dataclass
class LiveGitHub:
    """Everything needed to plug the agents into a real GitHub repository."""

    repo: str
    client: GitHubClient
    adapter: GitHubAdapter
    issues: GitHubIssues
    production: ProductionSimulator | None
    cluster: ClusterAdapter | None = None
    secret: str = field(default_factory=lambda: secrets.token_hex(32))
    cluster_token: str = ""
    cluster_view: dict[str, Any] = field(default_factory=dict)
    forwarder: str = "not started"
    webhooks: int = 0
    proc: subprocess.Popen[str] | None = None

    @classmethod
    def connect(cls, repo: str, repo_dir: Path, gitops: bool = False) -> LiveGitHub:
        client = GitHubClient(repo, gh_token())
        adapter = GitHubAdapter(client, gitops=gitops)
        if gitops:
            cluster = ClusterAdapter(repo_dir)
            return cls(repo, client, adapter, GitHubIssues(client, cluster), None, cluster, cluster_token=cluster_token())
        return cls(repo, client, adapter, GitHubIssues(client, adapter), ProductionSimulator(repo_dir))

    @property
    def deploys(self) -> dict[str, dict[str, Any]]:
        return (self.cluster or self.adapter).deploys

    def run_forwarder(self, port: int, on_change: Callable[[], None]) -> None:
        """Relay real GitHub webhooks to this local server with `gh webhook forward` (no public URL needed)."""
        listed = subprocess.run(["gh", "extension", "list"], capture_output=True, text=True, timeout=30)
        if "webhook" not in listed.stdout:
            self.forwarder = "missing: run `gh extension install cli/gh-webhook`"
            on_change()
            return
        self.proc = subprocess.Popen(
            ["gh", "webhook", "forward", f"--repo={self.repo}", "--events=workflow_job",
             f"--url=http://localhost:{port}/webhook/github", f"--secret={self.secret}"],
            stdout=subprocess.PIPE, stderr=subprocess.STDOUT, text=True,
        )
        self.forwarder = "starting"
        on_change()
        assert self.proc.stdout is not None
        for line in self.proc.stdout:
            line = line.strip()
            if line:
                print(f"[gh webhook forward] {line}")
            if "Forwarding" in line or "forwarding" in line:
                self.forwarder = "running"
                on_change()
        self.forwarder = f"stopped (exit code {self.proc.wait()})"
        on_change()

    def stop(self) -> None:
        if self.proc and self.proc.poll() is None:
            self.proc.terminate()

    def rollback_target(self) -> tuple[str, str] | None:
        """Previous release (commit, chaos) of the latest deploy: what a human would redeploy to roll back."""
        for deploy in reversed(list(self.deploys.values())):
            if deploy.get("previous_sha"):
                return deploy["previous_sha"], deploy.get("previous_chaos", "none")
        return None

    def snapshot(self) -> dict[str, Any]:
        base = f"https://github.com/{self.repo}"
        target = self.rollback_target()
        return {
            "repo": self.repo, "url": base, "actions_url": f"{base}/actions", "issues_url": f"{base}/issues",
            "forwarder": self.forwarder, "webhooks": self.webhooks,
            "chaos_options": list(GITOPS_CHAOS if self.cluster else CHAOS_OPTIONS),
            "gitops": self.cluster is not None,
            "rollback_to": target[0] if target else None,
            "rollback_chaos": target[1] if target else None,
            "rollback_to_short": GitHubAdapter.label(*target) if target else None,
            "production": self.production.snapshot() if self.production else None,
            "cluster": self.cluster_view or None,
        }


def _category(e: Event) -> str:
    t = e.type
    if t in INPUT_TYPES:
        return "input"
    if t == "triage.decision_made":
        return f"decision-{e.payload['action']}"
    if t == "rollback.suggested":
        return "rollback"
    if t.endswith(".failed") or t.startswith(("saga.compensat", "ticket.flag")):
        return "compensation"
    if t == "saga.completed":
        return "success"
    return "output"


def _bump(version: str) -> str:
    m = VERSION_RE.match(version)
    return f"v{m[1]}.{int(m[2]) + 1}.0" if m else "v1.1.0"


def _short_model(name: str) -> str:
    """'hf.co/bartowski/Qwen2.5-7B-Instruct-GGUF:Q4_K_M' -> 'Qwen2.5-7B-Instruct'."""
    base = name.rsplit("/", 1)[-1].split(":", 1)[0]
    return base.removesuffix("-GGUF").removesuffix("-gguf") or name


def _who(by: str) -> str:
    return f"LLM \u00B7 {_short_model(by[4:])}" if by.startswith("llm:") else by


def _int(body: dict[str, Any], key: str, default: int, lo: int, hi: int) -> int:
    value = int(body.get(key, default))
    if not lo <= value <= hi:
        raise ValueError(f"{key} must be between {lo} and {hi}")
    return value


class Hub:
    """Thread-safe fan-out of UI messages to every connected SSE client."""

    def __init__(self, history: int = 4000) -> None:
        self._lock = threading.Lock()
        self._clients: set[queue.Queue[str]] = set()
        self._history: deque[str] = deque(maxlen=history)
        self._state: str | None = None

    def subscribe(self) -> tuple[queue.Queue[str], list[str]]:
        q: queue.Queue[str] = queue.Queue(maxsize=5000)
        with self._lock:
            self._clients.add(q)
            backlog = list(self._history) + ([self._state] if self._state else [])
        return q, backlog

    def unsubscribe(self, q: queue.Queue[str]) -> None:
        with self._lock:
            self._clients.discard(q)

    def publish(self, msg: dict[str, Any], *, keep: bool = True) -> None:
        data = json.dumps(msg, default=str)
        with self._lock:
            if msg.get("kind") == "state":
                self._state = data
            elif keep:
                self._history.append(data)
            clients = list(self._clients)
        for q in clients:
            try:
                q.put_nowait(data)
            except queue.Full:
                pass

    def clear(self) -> None:
        with self._lock:
            self._history.clear()
        self.publish({"kind": "reset"}, keep=False)


class Simulator:
    """Owns the asyncio loop (in a background thread) and the running TriageSystem."""

    def __init__(self, hub: Hub, ollama_model: str | None = None, github: LiveGitHub | None = None) -> None:
        self.hub = hub
        self.github = github
        self.loop = asyncio.new_event_loop()
        threading.Thread(target=self.loop.run_forever, daemon=True, name="sim-loop").start()
        self.ollama_models = self._discover_models()
        self.reasoner: Reasoner = HeuristicReasoner()
        if ollama_model is not None:
            self.reasoner = self._ollama(ollama_model or (self.ollama_models[0] if self.ollama_models else ""))
        self.speed = 20.0
        self.redelivery_rate = 0.1
        self.hop_delay = 0.5
        self.payments_outage = True
        self.system: TriageSystem | None = None
        self.data_dir: Path | None = None
        self.tasks: set[asyncio.Task[None]] = set()
        self.running: str | None = None
        self._serial = asyncio.Lock()  # one publisher at a time keeps the simulated clock coherent
        self.mute = False
        self.call(self.reset({}))
        if github:
            self.call(self._start_traffic())

    async def _start_traffic(self) -> None:
        assert self.github is not None
        loop = self._cluster_loop() if self.github.cluster else self._traffic_loop()
        self._traffic = self.loop.create_task(loop, name="live-background")

    async def _cluster_loop(self) -> None:
        """GitOps mode: refresh the read-only cluster view for the UI (decisions only use events)."""
        assert self.github is not None and self.github.cluster is not None
        while True:
            try:
                self.github.cluster_view = await asyncio.to_thread(self.github.cluster.snapshot)
            except Exception as exc:  # never let the background loop die
                self.github.cluster_view = {"error": str(exc)[:200]}
            self.push_state()
            await asyncio.sleep(3)

    async def _traffic_loop(self) -> None:
        """Live mode: keep sending synthetic orders to whatever commit is deployed."""
        assert self.github is not None
        prod = self.github.production
        tick = 0
        while True:
            await asyncio.sleep(1 / prod.rps)
            tick += 1
            try:
                error = await asyncio.to_thread(prod.serve_one)
            except Exception:  # never let the traffic loop die
                continue
            if error:
                await self.sys.bus.publish(prod.error_event(error))
                await self.sys.bus.drain()
                self.push_state()
            elif tick % 4 == 0:
                self.push_state()

    async def ingest_github(self, events: list[Event]) -> None:
        assert self.github is not None
        if self.github.webhooks == 0:
            self._notice("success", "Connected", f"Receiving real events for {self.github.repo}.")
        self.github.webhooks += 1
        for e in events:
            if self.github.production:
                self.github.production.on_event(e)
            await self.sys.bus.publish(e)
            await self.sys.bus.drain()
        self.push_state()

    async def github_dispatch(self, body: dict[str, Any]) -> None:
        if self.github is None:
            raise Conflict("Live mode is off. Start with: python -m triage.web --github OWNER/REPO")
        chaos = str(body.get("chaos", "none"))
        allowed = GITOPS_CHAOS if self.github.cluster else CHAOS_OPTIONS
        if chaos not in allowed:
            raise ValueError(f"chaos must be one of {', '.join(allowed)}")
        sha = str(body.get("sha") or "")
        if sha and not SHA_RE.match(sha):
            raise ValueError("sha must be a commit hash")
        try:
            await asyncio.to_thread(self.github.client.dispatch, chaos, sha, "main", self.github.adapter.workflow_file)
        except OSError as exc:
            raise Conflict(f"GitHub refused the workflow dispatch: {exc}") from exc
        what = f"redeploy {sha[:7]} (rollback)" if sha else f"chaos={chaos}"
        self._notice("info", f"Triggered GitHub Actions: {what}",
                     "The run appears in the Actions tab in a few seconds; its webhooks will show up here.")
        self.push_state()

    def call(self, coro: Awaitable[Any], timeout: float = 180) -> Any:
        return asyncio.run_coroutine_threadsafe(coro, self.loop).result(timeout)  # type: ignore[arg-type]

    @staticmethod
    def _discover_models() -> list[str]:
        try:
            return OllamaReasoner.list_models()
        except OSError:
            return []

    @staticmethod
    def _ollama(model: str) -> OllamaReasoner:
        if not model:
            raise Conflict("No Ollama model found. Is Ollama running? Try `ollama pull qwen2.5`.")
        reasoner = OllamaReasoner(model=model)
        threading.Thread(target=reasoner.warm_up, daemon=True, name="ollama-warmup").start()
        return reasoner

    def _reasoner_label(self) -> str:
        model = getattr(self.reasoner, "model", None)
        return f"LLM \u00B7 {_short_model(model)}" if model else "rules"

    # --- plumbing --------------------------------------------------------
    @property
    def sys(self) -> TriageSystem:
        assert self.system is not None
        return self.system

    def _boot(self) -> int:
        assert self.data_dir is not None
        self.system = TriageSystem(
            EventStore(self.data_dir), self.externals, reasoner=self.reasoner,
            redelivery_rate=self.redelivery_rate, tracer=self._trace,
        )
        backlog = self.system.start()
        self.system.bus.hop_delay = self.hop_delay
        self.agents_up = True
        return backlog

    def _notice(self, level: str, title: str, text: str = "") -> None:
        self.hub.publish({"kind": "notice", "level": level, "title": title, "text": text, "clock": f"{self.clock:%H:%M:%S}"})

    def _trace(self, kind: str, **kw: Any) -> None:
        if self.mute:
            return
        e: Event = kw["event"]
        if kind == "handle":
            self.hub.publish({"kind": "activity", "agent": kw["agent"], "type": e.type, "text": describe(e)}, keep=False)
            return
        if kind == "thinking":
            who = _who("llm:" + kw["reasoner"].split(":", 1)[1]) if ":" in kw["reasoner"] else kw["reasoner"]
            self.hub.publish({"kind": "activity", "agent": kw["agent"], "type": "thinking", "text": who}, keep=False)
            self._publish_story(e.ts, e.payload.get("service", ""), "\U0001F916", f"Triage agent asks the {who}",
                                "Sending it the window of recent events: error rate now vs before the deploy, "
                                "time since the deploy, latest error messages.", "think")
            return
        if kind in self.stats:
            self.stats[kind] += 1
        late = False
        category = kind
        if kind == "publish":
            category = _category(e)
            if e.type in INPUT_TYPES:
                late = e.ts < self.clock - timedelta(seconds=1)
                self.clock = max(self.clock, e.ts)
            text = describe(e)
        elif kind == "redeliver":
            text = f"broker delivers {e.type} {e.id[:8]} twice -> {kw['agent']}"
        elif kind == "duplicate":
            text = f"dropped duplicate {e.type} {e.id[:8]} (inbox)"
        elif kind == "republish":
            text = f"producer retry: {e.id} already in log, delivered again"
        elif kind == "refire":
            text = f"{e.payload['alert_id']} re-fired with a new event id; incident already open (business key)"
        elif kind == "wait":
            text = kw["rationale"]
        else:
            text = e.type
        self._story(kind, e, kw, late)
        self.hub.publish(
            {
                "kind": "trace",
                "trace": kind,
                "category": category,
                "clock": f"{e.ts:%H:%M:%S}",
                "actor": kw.get("agent", e.source),
                "type": e.type,
                "text": text,
                "late": late,
            }
        )

    # --- human-readable story feed ---------------------------------------
    def _publish_story(self, ts: datetime, service: str, icon: str, title: str, detail: str, tone: str,
                       by: str = "", url: str = "") -> str:
        sid = f"s{next(self._story_seq)}"
        self.hub.publish(
            {"kind": "story", "id": sid, "clock": f"{ts:%H:%M:%S}", "service": service,
             "icon": icon, "title": title, "detail": detail, "tone": tone, "by": by,
             "url": url if url.startswith("https://github.com/") else ""}
        )
        return sid

    def _error_story(self, e: Event, late: bool) -> None:
        svc, msg = e.payload["service"], e.payload["message"]
        if late:
            self._publish_story(e.ts, svc, "\U0001F422", f"A {svc} log line arrived late",
                                f"It happened at {e.ts:%H:%M:%S}. Windows use event time, so it still lands in the right place.", "info")
            return
        burst = self._bursts.get(svc)
        if burst and e.ts - burst["last"] <= timedelta(seconds=60):
            burst["last"] = e.ts
            burst["count"] += 1
            self.hub.publish({"kind": "story-update", "id": burst["id"], "detail": f"{burst['count']} errors so far: {msg}"})
            return
        sid = self._publish_story(e.ts, svc, "\U0001F4A5", f"{svc} is throwing errors", f"1 error so far: {msg}", "danger")
        self._bursts[svc] = {"id": sid, "last": e.ts, "count": 1}

    def _story(self, kind: str, e: Event, kw: dict[str, Any], late: bool) -> None:
        p, t = e.payload, e.type
        svc = p.get("service") or p.get("saga_id", "").split(":")[0]
        item: tuple[str, str, str, str] | None = None  # icon, title, detail, tone
        by = ""
        if kind == "publish":
            match t:
                case "deployment.started":
                    if p.get("deployer") == "argocd":
                        via = f"Argo CD pulled release commit {p['revision'][:7]} from git and is rolling it out (GitOps). "
                    else:
                        via = f"GitHub Actions {p['workflow']} run #{p['run_id']}. " if p.get("workflow") else ""
                    if p.get("chaos") not in (None, "none"):
                        via += f"Chaos requested: {p['chaos']}. "
                    item = ("\U0001F680", f"{svc}: deploying {p['version']}", f"{via}Replacing {p['previous_version']}.", "info")
                case "deployment.failed":
                    scope = (f"mid-rollout: {p.get('updated')}/{p.get('total')} instances already on {p['version']}"
                             if p.get("partial") else "before traffic was switched")
                    who = "Argo CD" if p.get("deployer") == "argocd" else "GitHub Actions"
                    where = (f"{p.get('job')} \u203A {p.get('step')}" if p.get("deployer") == "argocd"
                             else f"{p.get('workflow')} #{p.get('run_id')}, job {p.get('job')} \u203A {p.get('step')}")
                    item = ("\U0001F6D1", f"{who}: deploy of {svc} {p['version']} FAILED {scope}",
                            f"{where}: {p.get('error')}", "danger")
                case "release.published":
                    item = ("\U0001F4E4", f"GitHub Actions published release {p['version']} of {svc}",
                            "Tests passed, image pushed to GHCR, release committed to deploy/. Argo CD will pull it.", "info")
                case "alert.resolved":
                    item = ("\U0001F7E2", f"Prometheus alert resolved: {p['title']}", p.get("description", ""), "ok")
                case "deployment.rolled_back":
                    item = ("\U0001F501", f"GitHub Actions rolled {svc} back to {p['previous_version']} by itself",
                            p.get("reason", ""), "warn")
                case "pipeline.failed":
                    item = ("\U0001F9EA", f"GitHub Actions: {p.get('stage', 'CI')} failed for {svc} {p['version']}",
                            f"{p.get('workflow')} #{p.get('run_id')}, job {p.get('job')} \u203A {p.get('step')}: {p.get('error')}", "info")
                case "deployment.finished":
                    item = ("\U0001F4E6", f"{svc} {p['version']} is live",
                            "The triage agent now watches this service closely for the next 5 minutes.", "info")
                case "log.error":
                    return self._error_story(e, late)
                case "alert.fired":
                    src = "Prometheus alert" if e.source == "alertmanager" else "Monitoring alert"
                    item = ("\U0001F6A8", f"{src} {p['alert_id']}: {p['title']}",
                            (p.get("description", "") + ". " if p.get("description") else "")
                            + "An alert is a signal, not proof: the agent checks the error window before acting.", "warn")
                case "metric.threshold_breached":
                    item = ("\U0001F4C8", f"{svc} error rate {p['value']:.0%} (limit {p['threshold']:.0%})", "", "warn")
                case "triage.decision_made":
                    by = _who(p.get("reasoner", "rules"))
                    deploy = p["context"].get("deployment")
                    if p["action"] == "rollback" and deploy:
                        item = ("\U0001F9E0", f"Triage agent: roll back {svc} to {deploy['previous_version']} ({p['confidence']:.0%} sure)",
                                p["rationale"], "danger")
                    else:
                        item = ("\U0001F50E", f"Triage agent: investigate {svc}, do NOT roll back ({p['confidence']:.0%} sure)",
                                p["rationale"], "warn")
                case "saga.started":
                    item = ("\U0001F9ED", "Saga started", "1) open a ticket, 2) page on-call, 3) update the status dashboard", "info")
                case "ticket.created":
                    if p["ticket_id"].startswith("#"):
                        item = ("\U0001F3AB", f"GitHub Issue {p['ticket_id']} opened",
                                "Labels: incident, rollback-suggested. It links the run and the commit to roll back to.", "ok")
                    else:
                        item = ("\U0001F3AB", f"Ticket {p['ticket_id']} opened", "", "ok")
                case "notification.sent":
                    item = ("\U0001F4AC", f"On-call engineer paged in {p['channel']}", "", "ok")
                case "dashboard.updated":
                    item = ("\U0001F4CA", "Status dashboard updated", p["status"], "ok")
                case "ticket.failed" | "notification.failed" | "dashboard.failed":
                    what = {"ticket.failed": "Ticketing system", "notification.failed": f"Teams channel {p.get('channel', '')}",
                            "dashboard.failed": "Status dashboard"}[t]
                    tries = f" after {p['attempts']} attempts" if "attempts" in p else ""
                    item = ("\u274C", f"{what} failed{tries}", p.get("error", ""), "danger")
                case "saga.compensation_started":
                    steps = p["steps"]
                    item = ("\u21A9\uFE0F", "Saga compensates what was already done",
                            f"Undo: {', '.join(steps)}" if steps else "Nothing was done yet, so there is nothing to undo.", "warn")
                case "ticket.flagged":
                    item = ("\U0001F3F7\uFE0F", f"Ticket {p['ticket_id']} flagged for humans", p["reason"], "warn")
                case "saga.completed":
                    item = ("\u2705", "Incident handled end to end", "Ticket open, on-call paged, dashboard updated.", "success")
                case "saga.compensated":
                    item = ("\u26A0\uFE0F", "Saga compensated: nothing is left half-done",
                            "Humans are told exactly what is missing.", "warn")
                case "incident.resolved":
                    fixed = "fix forward" in p["how"]
                    item = ("\U0001F49A", f"{svc} recovered: " + ("the fix is live and the alert resolved" if fixed else "the suggested rollback is live"),
                            f"{p['how']} The triage agent resolves the incident and keeps watching.", "success")
                case "incident.reopened":
                    item = ("\U0001F501", f"{svc} still failing after the recovery: incident reopened", p["reason"], "danger")
                case "ticket.reopened":
                    what = "GitHub Issue" if p["ticket_id"].startswith("#") else "Ticket"
                    item = ("\U0001F64B", f"{what} {p['ticket_id']} reopened for a human", "Label: needs-human.", "warn")
                case "ticket.closed":
                    what = "GitHub Issue" if p["ticket_id"].startswith("#") else "Ticket"
                    item = ("\U0001F512", f"{what} {p['ticket_id']} closed", p.get("reason", ""), "success")
        elif kind == "wait":
            by = _who(kw.get("by", "rules"))
            item = ("\u23F3", "Triage agent waits for more evidence", kw["rationale"], "wait")
        elif kind == "note":
            item = ("\U0001F9E0", kw["title"], kw["detail"], "info")
        elif kind == "republish":
            item = ("\U0001F6E1\uFE0F", f"The producer sent the same {t} again", "Same event id: stored once in the log.", "shield")
        elif kind == "refire":
            item = ("\U0001F6E1\uFE0F", f"Alert {p['alert_id']} fired again", "It joins the open incident, so no second ticket is opened.", "shield")
        elif kind == "duplicate" and t != "log.error":
            item = ("\U0001F6E1\uFE0F", f"{kw['agent']} ignored a duplicate delivery", f"{t} was already processed (inbox check).", "shield")
        if item:
            self._publish_story(e.ts, svc, *item, by=by, url=str(p.get("url") or p.get("run_url") or ""))

    def _snapshot(self) -> dict[str, Any]:
        store = self.sys.store
        view = project(store.events())
        ex = self.externals
        return {
            "kind": "state",
            "clock": f"{self.clock:%H:%M:%S}",
            "agents_up": self.agents_up,
            "running": self.running,
            "queued": max(0, len(self.tasks) - (1 if self.running else 0)),
            "scenario_played": self.scenario_played,
            "speed": self.speed,
            "redelivery_rate": self.redelivery_rate,
            "payments_outage": self.payments_outage,
            "teams_down": ex.teams.down,
            "teams_unavailable": sorted(ex.teams.unavailable_channels),
            "tickets_down": ex.tickets.down,
            "dashboard_down": ex.dashboard.down,
            "hop_delay": self.hop_delay,
            "reasoner": "ollama" if isinstance(self.reasoner, OllamaReasoner) else "rules",
            "reasoner_label": self._reasoner_label(),
            "ollama_model": getattr(self.reasoner, "model", None),
            "ollama_models": [{"id": m, "label": _short_model(m)} for m in self.ollama_models],
            "log_size": len(store),
            "data_dir": str(self.data_dir),
            "stats": self.stats,
            "agents": {a: len(store.processed(a)) for a in AGENTS},
            "services": view["services"],
            "incidents": view["incidents"],
            "sagas": view["sagas"],
            "tickets": [
                {"id": t.id, "saga_id": t.idempotency_key, "title": t.title, "status": t.status, "notes": t.notes, "url": t.url}
                for t in ex.tickets.tickets.values()
            ],
            "teams": ex.teams.messages[-8:],
            "teams_attempts": ex.teams.attempts,
            "dashboard": ex.dashboard.status,
            "github": self.github.snapshot() if self.github else None,
        }

    def push_state(self) -> None:
        self.hub.publish(self._snapshot())

    async def state_at(self, position: int) -> dict[str, Any]:
        """World model rebuilt from scratch using only the first `position` events of the log."""
        events = self.sys.store.events()
        position = max(0, min(position, len(events)))
        view = project(events[:position])
        last = events[position - 1] if position else None
        return {
            "position": position,
            "total": len(events),
            "clock": f"{last.ts:%H:%M:%S}" if last else "--:--:--",
            "event": (
                {"type": last.type, "source": last.source, "text": describe(last), "category": _category(last)}
                if last
                else None
            ),
            "services": view["services"],
            "incidents": view["incidents"],
            "sagas": view["sagas"],
            "tickets": [
                {"id": tid, "saga_id": t["saga_id"], "title": t["title"], "status": t["status"],
                 "notes": [t["note"]] if t["note"] else [], "url": t.get("url", "")}
                for tid, t in view["tickets"].items()
            ],
            "teams": view["teams"][-8:],
            "dashboard": view["dashboard"],
        }

    def _spawn(self, job: Callable[[], Awaitable[None]], name: str) -> None:
        async def run() -> None:
            async with self._serial:
                self.running = name
                self.push_state()
                try:
                    await job()
                finally:
                    self.running = None

        task = self.loop.create_task(run(), name=name)
        self.tasks.add(task)
        task.add_done_callback(self._task_done)
        self.push_state()

    def _task_done(self, task: asyncio.Task[None]) -> None:
        self.tasks.discard(task)
        if not task.cancelled() and task.exception():
            self._notice("error", f"{task.get_name()} failed", repr(task.exception()))
        self.push_state()

    def _ev(self, type: str, ts: datetime, source: str, **payload: Any) -> Event:
        return Event(id=f"ui-{uuid.uuid4().hex[:12]}", type=type, ts=ts, source=source, payload=payload)

    async def _emit(self, events: list[Event]) -> None:
        await self._run_plan([(e.ts, e) for e in events])

    async def _run_plan(self, plan: list[tuple[datetime, Event | str]]) -> None:
        """Publish events (and 'crash' / 'restart' actions) paced by event time: `speed` sim-seconds per second."""
        previous: datetime | None = None
        for ts, item in plan:
            if previous is not None and ts > previous:
                await asyncio.sleep(min((ts - previous).total_seconds() / self.speed, 3.0))
            previous = ts if previous is None else max(previous, ts)
            if item == "crash":
                if self.agents_up:
                    await self.crash({})
            elif item == "restart":
                if not self.agents_up:
                    await self.restart({})
            elif isinstance(item, Event):
                await self.sys.bus.publish(item)
                await self.sys.bus.drain()
                self.push_state()

    # --- event factories (timestamps relative to the simulated clock) ----
    def _deploy(self, service: str, start: datetime, outcome: str = "success") -> list[Event]:
        """Events a GitHub Actions deploy workflow would emit for the given outcome."""
        current = project(self.sys.store.events())["services"].get(service, {}).get("version") or "v1.0.0"
        current = current.split("+")[0]
        version = _bump(current)
        run_id = next(self._run_seq)
        common = {
            "service": service, "deploy_id": f"dep-{service}-{version}", "version": version, "previous_version": current,
            "workflow": "deploy.yml", "run_id": run_id, "run_url": f"https://github.com/acme/{service}/actions/runs/{run_id}",
        }
        gha = "github-actions"
        if outcome == "tests_fail":
            return [self._ev("pipeline.failed", start, gha, **common, stage="tests", job="test", step="pytest",
                             error="3 failed, 412 passed: test_checkout_totals, test_refund_rounding, test_currency")]
        started = self._ev("deployment.started", start, gha, **common)
        if outcome == "fail_before":
            return [started, self._ev("deployment.failed", start + timedelta(seconds=20), gha, **common, partial=False,
                                      job="deploy-prod", step="helm upgrade --atomic",
                                      error="UPGRADE FAILED: timed out waiting for the condition")]
        if outcome == "fail_partial":
            return [started, self._ev("deployment.failed", start + timedelta(seconds=40), gha, **common, partial=True,
                                      updated=3, total=10, job="deploy-prod", step="kubectl rollout status",
                                      error="rollout deadline exceeded: readiness probe failed on 3/10 updated pods")]
        return [started, self._ev("deployment.finished", start + timedelta(seconds=30), gha, **common)]

    def _rolled_back(self, deploy: list[Event], ts: datetime) -> Event:
        p = deploy[0].payload
        return self._ev("deployment.rolled_back", ts, "github-actions",
                        **{k: p[k] for k in ("service", "deploy_id", "version", "previous_version", "workflow", "run_id", "run_url")},
                        reason="post-deploy health check failed: /healthz returned 503")

    def _errors(self, service: str, start: datetime, count: int, every: int, message: str = "") -> list[Event]:
        message = message or f"HTTP 500 Internal Server Error in {service}"
        return [
            self._ev("log.error", start + timedelta(seconds=i * every), "log-shipper", service=service, message=message)
            for i in range(count)
        ]

    def _alert(self, service: str, ts: datetime, alert_id: str | None = None) -> Event:
        alert_id = alert_id or f"ALRT-{next(self.alert_seq)}"
        return self._ev(
            "alert.fired", ts, "alertmanager",
            alert_id=alert_id, service=service, severity="critical", title=f"{service} 5xx rate > 5%",
        )

    # --- API ------------------------------------------------------------
    async def reset(self, body: dict[str, Any]) -> None:
        if "payments_outage" in body:
            self.payments_outage = bool(body["payments_outage"])
        await self._cancel_tasks()
        if self.system:
            await self.system.stop()
        if self.data_dir:
            shutil.rmtree(self.data_dir, ignore_errors=True)
        self.data_dir = Path(tempfile.mkdtemp(prefix="triage-ui-"))
        tickets = RoutingTickets(self.github.issues) if self.github else FakeTicketSystem()
        self.externals = Externals(tickets=tickets, teams=FakeTeams())
        self.clock = at("09:58:00")
        self.stats = dict.fromkeys(("redeliver", "duplicate", "republish", "refire", "wait"), 0)
        self.alert_seq = itertools.count(2001)
        self.last_alert: Event | None = None
        self.scenario_played = False
        self._bursts: dict[str, dict[str, Any]] = {}
        self._story_seq = itertools.count(1)
        self._run_seq = itertools.count(4821)
        self.hub.clear()
        self._boot()
        self._notice("info", "Clean slate", "Empty event log. Five agents are listening.")
        self.push_state()

    async def _cancel_tasks(self) -> None:
        tasks = list(self.tasks)
        for t in tasks:
            t.cancel()
        await asyncio.gather(*tasks, return_exceptions=True)

    async def play(self, body: dict[str, Any]) -> None:
        if body.get("fresh"):
            await self.reset({})
        if self.scenario_played:
            raise Conflict("The recorded scenario was already played in this session - reset first.")
        self.scenario_played = True
        if self.payments_outage:
            self.externals.teams.unavailable_channels.add("oncall-payments")
        stream = build_stream()
        self._notice("info", "Recorded scenario queued", f"{len(stream)} production events for 5 services.")

        async def job() -> None:
            # Shift the recording onto the current simulated clock if other events already ran.
            offset = max(timedelta(0), self.clock - stream[0].ts + timedelta(seconds=5))
            await self._emit([replace(e, ts=e.ts + offset) for e in stream] if offset else stream)

        self._spawn(job, "scenario")

    async def stop(self, body: dict[str, Any]) -> None:
        await self._cancel_tasks()
        self._notice("info", "Stream paused", "Pending publications cancelled.")
        self.push_state()

    async def settings(self, body: dict[str, Any]) -> None:
        if "speed" in body:
            self.speed = min(600.0, max(1.0, float(body["speed"])))
        if "redelivery_rate" in body:
            self.redelivery_rate = min(0.9, max(0.0, float(body["redelivery_rate"])))
            self.sys.bus.redelivery_rate = self.redelivery_rate
        if "hop_delay" in body:
            self.hop_delay = min(2.0, max(0.0, float(body["hop_delay"])))
            self.sys.bus.hop_delay = self.hop_delay
        if "reasoner" in body:
            mode = body["reasoner"]
            if mode == "rules":
                self.reasoner = HeuristicReasoner()
            elif mode == "ollama":
                self.ollama_models = self._discover_models()
                model = str(body.get("model") or getattr(self.reasoner, "model", "") or "")
                if model and model not in self.ollama_models:
                    raise ValueError(f"model {model!r} is not installed in Ollama")
                self.reasoner = self._ollama(model or (self.ollama_models[0] if self.ollama_models else ""))
            else:
                raise ValueError("reasoner must be 'rules' or 'ollama'")
            for agent in self.sys.agents:
                if isinstance(agent, TriageAgent):
                    agent.reasoner = self.reasoner
            self._notice("info", f"Triage decisions now made by: {self._reasoner_label()}",
                         "A local model via Ollama: no API key, nothing leaves this machine." if mode == "ollama"
                         else "Fixed, deterministic rules.")
        if "teams_down" in body:
            self.externals.teams.down = bool(body["teams_down"])
            self._notice("warn" if self.externals.teams.down else "info",
                         "Teams is DOWN" if self.externals.teams.down else "Teams is back up")
        self.push_state()

    async def crash(self, body: dict[str, Any]) -> None:
        if not self.agents_up:
            raise Conflict("Agents are already down.")
        await self.sys.stop()
        self.agents_up = False
        self._notice("error", "CRASH: every agent process died",
                     "Their memory is gone. New events still land in the log, but nobody is listening.")
        self.push_state()

    async def restart(self, body: dict[str, Any]) -> None:
        if self.agents_up:
            raise Conflict("Agents are already running.")
        backlog = self._boot()
        self._notice("success", "Agents restarted: memory rebuilt from the event log",
                     f"Replayed {len(self.sys.store)} logged events to rebuild state, then caught up on {backlog} events they missed.")
        await self.sys.bus.drain()
        self.push_state()

    async def replay(self, body: dict[str, Any]) -> None:
        if not self.agents_up:
            raise Conflict("Restart the agents first.")
        ex = self.externals
        before = (len(self.sys.store), len(ex.tickets.tickets), len(ex.teams.messages))
        self.mute = True
        self.sys.bus.hop_delay = 0.0
        try:
            await self.sys.replay(self.sys.store.events())
        finally:
            self.mute = False
            self.sys.bus.hop_delay = self.hop_delay
        after = (len(self.sys.store), len(ex.tickets.tickets), len(ex.teams.messages))
        self._notice(
            "success" if before == after else "error",
            f"Full replay: {before[0]} events redelivered to every agent",
            f"log {before[0]} -> {after[0]} | tickets {before[1]} -> {after[1]} | Teams messages {before[2]} -> {after[2]}",
        )
        self.push_state()

    async def inject(self, body: dict[str, Any]) -> None:
        action = body.get("action")
        service = str(body.get("service", ""))
        if action not in ("advance", "duplicate-alert", "refire-alert") and not SERVICE_RE.match(service):
            raise ValueError("service must match [a-z][a-z0-9-]{1,39}")
        if action in ("duplicate-alert", "refire-alert") and self.last_alert is None:
            raise Conflict("Fire an alert first.")
        count = _int(body, "count", 8, 1, 60)
        every = _int(body, "every", 6, 1, 60)
        minutes = _int(body, "minutes", 6, 1, 120)

        async def job() -> None:
            # Built when the job runs (not when queued) so timestamps follow the current clock.
            t = self.clock + timedelta(seconds=5)
            match action:
                case "deploy":
                    events = self._deploy(service, t)
                case "errors":
                    events = self._errors(service, t, count, every)
                case "alert":
                    self.last_alert = self._alert(service, t)
                    events = [self.last_alert]
                case "duplicate-alert":
                    events = [self.last_alert]
                case "refire-alert":
                    assert self.last_alert is not None
                    events = [self._alert(self.last_alert.payload["service"], t, self.last_alert.payload["alert_id"])]
                case "metric":
                    events = [self._ev("metric.threshold_breached", t, "prometheus",
                                       service=service, metric="error_rate", value=0.12, threshold=0.05)]
                case "advance":
                    self.clock += timedelta(minutes=minutes)
                    self._notice("info", f"Clock advanced {minutes} min", f"Simulated time is now {self.clock:%H:%M:%S}.")
                    return
            await self._emit(events)  # type: ignore[arg-type]

        if action not in ("deploy", "errors", "alert", "duplicate-alert", "refire-alert", "metric", "advance"):
            raise ValueError(f"unknown action {action!r}")
        self._spawn(job, f"inject:{action}")

    async def simulate_deploy(self, body: dict[str, Any]) -> None:
        """Run one deployment with a user-chosen set of failures and report what the agents did."""
        service = str(body.get("service", ""))
        if not SERVICE_RE.match(service):
            raise ValueError("service must match [a-z][a-z0-9-]{1,39}")
        f = {name: bool(body.get(name)) for name in FAILURES}
        delay = _int(body, "spike_delay", 60, 0, 900)
        rate = _int(body, "error_rate", 10, 1, 60)
        duration = _int(body, "duration", 90, 10, 600)
        pipeline = str(body.get("pipeline", "success"))
        if pipeline not in PIPELINE_OUTCOMES:
            raise ValueError(f"pipeline must be one of {', '.join(PIPELINE_OUTCOMES)}")
        if body.get("fresh"):
            await self.reset({})

        async def job() -> None:
            ex = self.externals
            channel = f"oncall-{service.removesuffix('-service')}"
            t0 = self.clock + timedelta(seconds=5)
            plan: list[tuple[datetime, Event | str]] = []

            deploy_start = t0 + timedelta(minutes=3) if f["preexisting"] else t0
            deploy = self._deploy(service, deploy_start, "success" if pipeline == "auto_rollback" else pipeline)
            finished = deploy[-1].ts
            spike = finished + timedelta(seconds=delay)
            plan += [(e.ts, e) for e in deploy]
            rollback_at = None
            if pipeline == "auto_rollback":
                rollback_at = spike + timedelta(seconds=15) if f["bad_release"] else finished + timedelta(seconds=60)
                rb = self._rolled_back(deploy, rollback_at)
                plan.append((rb.ts, rb))

            if f["preexisting"]:
                noisy_until = (spike if f["bad_release"] else finished) + timedelta(seconds=duration)
                n = int((noisy_until - t0).total_seconds() // 10)
                plan += [(e.ts, e) for e in self._errors(service, t0, n, 10, "Deadlock found when trying to get lock")]
            late: list[Event] = []
            if f["bad_release"]:
                every = max(1, 60 // rate)
                errors = self._errors(service, spike, max(1, duration // every), every, f"HTTP 500 NullReferenceException in {service}")
                if rollback_at:
                    errors = [e for e in errors if e.ts <= rollback_at]  # the old version stops the errors
                if f["late_logs"] and len(errors) > 4:
                    late = [errors.pop(1), errors.pop(2)]  # these arrive after everything else
                plan += [(e.ts, e) for e in errors]
            if f["alert"] or f["duplicate_alert"] or f["refire_alert"]:
                alert = self._alert(service, spike + timedelta(seconds=15))
                self.last_alert = alert
                plan.append((alert.ts, alert))
                if f["duplicate_alert"]:
                    plan.append((alert.ts + timedelta(seconds=30), alert))
                if f["refire_alert"]:
                    refire = self._alert(service, alert.ts + timedelta(seconds=60), alert.payload["alert_id"])
                    plan.append((refire.ts, refire))
            if f["metric"]:
                m = self._ev("metric.threshold_breached", spike + timedelta(seconds=30), "prometheus",
                             service=service, metric="error_rate", value=0.12, threshold=0.05)
                plan.append((m.ts, m))
            if f["crash"]:
                plan += [(finished + timedelta(seconds=1), "crash"), (spike + timedelta(seconds=45), "restart")]
            plan.sort(key=lambda item: item[0])
            plan += [(plan[-1][0], e) for e in late]

            injected = [FAILURES[k] for k, on in f.items() if on]
            if f["bad_release"]:
                injected[0] = f"bad release (spike {delay}s after deploy, {rate} errors/min for {duration}s)"
            if pipeline != "success":
                injected.insert(0, PIPELINE_OUTCOMES[pipeline])
            injected = injected or ["nothing - a healthy deploy"]
            self._notice("info", f"Deploying {service} {deploy[0].payload['version']}", "Injected: " + "; ".join(injected))
            before = set(project(self.sys.store.events())["incidents"])
            restore: list[Callable[[], None]] = []
            if f["teams_outage"] and channel not in ex.teams.unavailable_channels:
                ex.teams.unavailable_channels.add(channel)
                restore.append(lambda: ex.teams.unavailable_channels.discard(channel))
            if f["ticket_outage"]:
                ex.tickets.down = True
                restore.append(lambda: setattr(ex.tickets, "down", False))
            if f["dashboard_outage"]:
                ex.dashboard.down = True
                restore.append(lambda: setattr(ex.dashboard, "down", False))
            try:
                await self._run_plan(plan)
            finally:
                for undo in restore:
                    undo()
                if not self.agents_up:
                    await self.restart({})
            self._report(before, service)

        self._spawn(job, f"deploy:{service}")

    def _report(self, before: set[str], service: str | None = None) -> None:
        view = project(self.sys.store.events())
        lines = []
        for key, inc in view["incidents"].items():
            if key in before or (service and not key.startswith(service + ":")):
                continue
            lines.append(f"{inc['action'].upper()} ({inc['confidence']:.0%}): {inc['rationale']}")
            saga = view["sagas"].get(key)
            if saga:
                ticket = next((tid for tid, t in view["tickets"].items() if t["saga_id"] == key), None)
                status = view["tickets"][ticket]["status"] if ticket else "not created"
                lines.append(f"saga {saga['status']} | ticket {ticket or '-'} {status}")
        if not lines:
            lines = ["No incident: the agents saw nothing worth acting on."]
        self._notice("result", f"Result{' for ' + service if service else ''}", "  \u2022  ".join(lines))
        self.push_state()

    async def playbook(self, body: dict[str, Any]) -> None:
        name = body.get("name")
        book = PLAYBOOKS.get(name)  # type: ignore[arg-type]
        if book is None:
            raise ValueError(f"unknown playbook {name!r}")
        run = book[2]
        if body.get("fresh"):
            await self.reset({})

        async def job() -> None:
            self._notice("info", f"Scenario: {book[0]}", book[1])
            before = set(project(self.sys.store.events())["incidents"])
            await run(self)
            self._report(before)

        self._spawn(job, f"playbook:{name}")


# --- guided use cases -------------------------------------------------------

async def _pb_bad_deploy(sim: Simulator) -> None:
    svc = "orders-service"
    deploy = sim._deploy(svc, sim.clock + timedelta(seconds=5))
    await sim._emit(deploy + sim._errors(svc, deploy[-1].ts + timedelta(seconds=60), 8, 6, "HTTP 500 KeyError: 'sku'"))


async def _pb_pipeline_fails(sim: Simulator) -> None:
    start = sim.clock + timedelta(seconds=5)
    await sim._emit(sim._deploy("catalog-service", start, "tests_fail"))
    await sim._emit(sim._deploy("payments-service", start + timedelta(seconds=60), "fail_partial"))


async def _pb_duplicate_alert(sim: Simulator) -> None:
    svc = "cart-service"
    deploy = sim._deploy(svc, sim.clock + timedelta(seconds=5))
    t = deploy[-1].ts + timedelta(seconds=40)
    sim.last_alert = sim._alert(svc, t + timedelta(seconds=15))
    errors = sim._errors(svc, t, 8, 5, "HTTP 503 upstream connect error")
    refire = sim._alert(svc, t + timedelta(seconds=60), sim.last_alert.payload["alert_id"])
    await sim._emit(deploy + errors[:3] + [sim.last_alert] + errors[3:] + [sim.last_alert, refire])


async def _pb_teams_outage(sim: Simulator) -> None:
    svc = "billing-service"
    sim.externals.teams.unavailable_channels.add("oncall-billing")
    sim._notice("warn", "Teams channel oncall-billing is unavailable")
    deploy = sim._deploy(svc, sim.clock + timedelta(seconds=5))
    await sim._emit(deploy + sim._errors(svc, deploy[-1].ts + timedelta(seconds=45), 8, 5, "InvoiceRenderError"))


async def _pb_unrelated_spike(sim: Simulator) -> None:
    svc = "recommendation-service"
    await sim._emit(sim._deploy(svc, sim.clock + timedelta(seconds=5)))
    sim.clock += timedelta(minutes=7)
    sim._notice("info", "7 minutes pass quietly...", "The spike will land outside the 5-minute correlation window.")
    await sim._emit(sim._errors(svc, sim.clock + timedelta(seconds=5), 8, 6, "ModelServerTimeout"))


async def _pb_pre_existing(sim: Simulator) -> None:
    svc = "shipping-service"
    start = sim.clock + timedelta(seconds=5)
    errors = sim._errors(svc, start, 30, 10, "Deadlock found when trying to get lock")
    deploy = sim._deploy(svc, start + timedelta(minutes=3))
    await sim._emit(sorted(errors + deploy, key=lambda e: e.ts))


async def _pb_crash_recover(sim: Simulator) -> None:
    svc = "auth-service"
    if sim.agents_up:
        await sim.crash({})
    deploy = sim._deploy(svc, sim.clock + timedelta(seconds=5))
    await sim._emit(deploy + sim._errors(svc, deploy[-1].ts + timedelta(seconds=30), 8, 5, "JWT signature invalid"))
    sim._notice("warn", "Nobody reacted", "The errors are safely in the log, but no agent was alive to see them. Restarting in 3 s...")
    await asyncio.sleep(3)
    await sim.restart({})


PLAYBOOKS: dict[str, tuple[str, str, Callable[[Simulator], Awaitable[None]]]] = {
    "bad-deploy": ("A bad deploy", "orders-service ships v1.1.0; errors start about a minute later.", _pb_bad_deploy),
    "pipeline-fails": (
        "The GitHub Actions pipeline fails",
        "catalog-service fails its tests in CI; payments-service's deploy workflow dies mid-rollout.",
        _pb_pipeline_fails,
    ),
    "duplicate-alert": (
        "The same alert, three times",
        "cart-service: an early alert, a producer retry and a re-fire. Expect exactly one ticket.",
        _pb_duplicate_alert,
    ),
    "teams-outage": (
        "Teams is down",
        "billing-service ships a bad release while the Teams channel oncall-billing is unavailable.",
        _pb_teams_outage,
    ),
    "unrelated-spike": (
        "Spike long after the deploy",
        "recommendation-service starts failing 7 minutes after its deploy.",
        _pb_unrelated_spike,
    ),
    "pre-existing": (
        "It was already broken",
        "shipping-service was failing before its deploy.",
        _pb_pre_existing,
    ),
    "crash-recover": (
        "The agents crash",
        "All agents die, an incident happens unseen, then they restart from the event log.",
        _pb_crash_recover,
    ),
}


# --- HTTP layer -------------------------------------------------------------

class Handler(BaseHTTPRequestHandler):
    sim: Simulator
    hub: Hub
    allowed_hosts: set[str] = set()
    routes: dict[str, Callable[[Simulator, dict[str, Any]], Awaitable[None]]] = {
        "/api/reset": Simulator.reset,
        "/api/play": Simulator.play,
        "/api/stop": Simulator.stop,
        "/api/settings": Simulator.settings,
        "/api/crash": Simulator.crash,
        "/api/restart": Simulator.restart,
        "/api/replay": Simulator.replay,
        "/api/inject": Simulator.inject,
        "/api/playbook": Simulator.playbook,
        "/api/simulate-deploy": Simulator.simulate_deploy,
        "/api/github/dispatch": Simulator.github_dispatch,
    }

    def log_message(self, format: str, *args: Any) -> None:
        pass

    def _host_ok(self) -> bool:
        # Guards against DNS rebinding: only answer requests addressed to our loopback origin.
        return self.headers.get("Host", "") in self.allowed_hosts

    def _json(self, status: HTTPStatus, payload: dict[str, Any]) -> None:
        data = json.dumps(payload, default=str).encode()
        self.send_response(status)
        self.send_header("Content-Type", "application/json")
        self.send_header("Content-Length", str(len(data)))
        self.end_headers()
        self.wfile.write(data)

    def do_GET(self) -> None:
        if not self._host_ok():
            return self._json(HTTPStatus.FORBIDDEN, {"error": "bad host"})
        path = urlsplit(self.path)
        if path.path in ASSETS:
            name, content_type = ASSETS[path.path]
            data = (STATIC_DIR / name).read_bytes()
            self.send_response(HTTPStatus.OK)
            self.send_header("Content-Type", content_type)
            self.send_header("Content-Length", str(len(data)))
            self.send_header("Cache-Control", "no-store")
            self.send_header("Content-Security-Policy", "default-src 'self'; script-src 'self'; style-src 'self'")
            self.end_headers()
            self.wfile.write(data)
        elif path.path == "/stream":
            self._stream()
        elif path.path == "/api/state-at":
            try:
                position = int(parse_qs(path.query).get("position", ["0"])[0])
            except ValueError:
                return self._json(HTTPStatus.BAD_REQUEST, {"error": "position must be an integer"})
            self._json(HTTPStatus.OK, self.sim.call(self.sim.state_at(position)))
        else:
            self._json(HTTPStatus.NOT_FOUND, {"error": "not found"})

    def do_POST(self) -> None:
        if self.path in ("/webhook/argocd", "/webhook/alertmanager", "/webhook/logs"):
            return self._cluster_webhook(self.path.rsplit("/", 1)[1])
        if not self._host_ok():
            return self._json(HTTPStatus.FORBIDDEN, {"error": "bad host"})
        if self.path == "/webhook/github":
            return self._github_webhook()
        # Requiring JSON forces a CORS preflight, which we never grant: blocks cross-site POSTs.
        if not self.headers.get("Content-Type", "").startswith("application/json"):
            return self._json(HTTPStatus.UNSUPPORTED_MEDIA_TYPE, {"error": "application/json required"})
        route = self.routes.get(self.path)
        if route is None:
            return self._json(HTTPStatus.NOT_FOUND, {"error": "not found"})
        length = int(self.headers.get("Content-Length") or 0)
        if length > MAX_BODY:
            return self._json(HTTPStatus.REQUEST_ENTITY_TOO_LARGE, {"error": "body too large"})
        try:
            body = json.loads(self.rfile.read(length) or b"{}") if length else {}
            if not isinstance(body, dict):
                raise ValueError("JSON object expected")
            self.sim.call(route(self.sim, body))
        except Conflict as exc:
            return self._json(HTTPStatus.CONFLICT, {"error": str(exc)})
        except (ValueError, TypeError, KeyError) as exc:
            return self._json(HTTPStatus.BAD_REQUEST, {"error": str(exc)})
        self._json(HTTPStatus.OK, {"ok": True})

    def _github_webhook(self) -> None:
        gh = self.sim.github
        if gh is None:
            return self._json(HTTPStatus.NOT_FOUND, {"error": "live mode is off"})
        length = int(self.headers.get("Content-Length") or 0)
        if length > MAX_WEBHOOK_BODY:
            return self._json(HTTPStatus.REQUEST_ENTITY_TOO_LARGE, {"error": "body too large"})
        body = self.rfile.read(length)
        # Only deliveries signed with our per-session secret are accepted.
        if not verify_signature(gh.secret, body, self.headers.get("X-Hub-Signature-256")):
            return self._json(HTTPStatus.UNAUTHORIZED, {"error": "bad signature"})
        event_name = self.headers.get("X-GitHub-Event", "")
        delivery = self.headers.get("X-GitHub-Delivery", "")
        if not DELIVERY_RE.match(delivery):
            return self._json(HTTPStatus.BAD_REQUEST, {"error": "bad delivery id"})
        if event_name == "ping":
            return self._json(HTTPStatus.OK, {"ok": True})
        try:
            payload = json.loads(body)
            events = gh.adapter.translate(event_name, delivery, payload)
        except (ValueError, KeyError, TypeError) as exc:
            return self._json(HTTPStatus.BAD_REQUEST, {"error": f"unexpected payload: {exc}"})
        job = payload.get("workflow_job") or {}
        print(f"[webhook] {event_name} {payload.get('action')} job={job.get('name')!r} "
              f"workflow={job.get('workflow_name')!r} -> {[e.type for e in events] or 'ignored'}")
        self.sim.call(self.sim.ingest_github(events))
        self._json(HTTPStatus.ACCEPTED, {"events": [e.type for e in events]})

    def _cluster_webhook(self, source: str) -> None:
        """Argo CD, Alertmanager and Fluent Bit call in from the cluster via host.docker.internal."""
        gh = self.sim.github
        if gh is None or gh.cluster is None:
            return self._json(HTTPStatus.NOT_FOUND, {"error": "gitops mode is off"})
        host = self.headers.get("Host", "").split(":")[0]
        if host not in ("host.docker.internal", "127.0.0.1", "localhost"):
            return self._json(HTTPStatus.FORBIDDEN, {"error": "bad host"})
        auth = self.headers.get("Authorization", "")
        if not secrets.compare_digest(auth.encode(), f"Bearer {gh.cluster_token}".encode()):
            return self._json(HTTPStatus.UNAUTHORIZED, {"error": "bad token"})
        length = int(self.headers.get("Content-Length") or 0)
        if length > MAX_WEBHOOK_BODY:
            return self._json(HTTPStatus.REQUEST_ENTITY_TOO_LARGE, {"error": "body too large"})
        try:
            payload = json.loads(self.rfile.read(length) or b"{}")
            if source == "argocd":
                events = gh.cluster.from_argocd(payload)
            elif source == "alertmanager":
                events = gh.cluster.from_alertmanager(payload)
            else:
                events = gh.cluster.from_logs(payload if isinstance(payload, list) else [payload])
        except (ValueError, KeyError, TypeError, OSError, subprocess.SubprocessError) as exc:
            return self._json(HTTPStatus.BAD_REQUEST, {"error": f"unexpected payload: {exc}"})
        if source != "logs":
            print(f"[{source}] {payload.get('event') or payload.get('status', '')} -> {[e.type for e in events] or 'ignored'}")
        self.sim.call(self.sim.ingest_github(events))
        self._json(HTTPStatus.ACCEPTED, {"events": len(events)})

    def _stream(self) -> None:
        self.send_response(HTTPStatus.OK)
        self.send_header("Content-Type", "text/event-stream")
        self.send_header("Cache-Control", "no-cache")
        self.send_header("Connection", "keep-alive")
        self.end_headers()
        q, backlog = self.hub.subscribe()
        try:
            for data in backlog:
                self.wfile.write(f"data: {data}\n\n".encode())
            self.wfile.flush()
            while True:
                try:
                    data = q.get(timeout=15)
                    self.wfile.write(f"data: {data}\n\n".encode())
                except queue.Empty:
                    self.wfile.write(b": keep-alive\n\n")
                self.wfile.flush()
        except (BrokenPipeError, ConnectionResetError, ConnectionAbortedError):
            pass
        finally:
            self.hub.unsubscribe(q)


class QuietServer(ThreadingHTTPServer):
    def handle_error(self, request: Any, client_address: Any) -> None:
        # Browsers drop keep-alive / SSE sockets all the time; that is not an error worth a traceback.
        if isinstance(sys.exc_info()[1], (ConnectionAbortedError, ConnectionResetError, BrokenPipeError)):
            return
        super().handle_error(request, client_address)


def main(argv: list[str] | None = None) -> None:
    ap = argparse.ArgumentParser(prog="python -m triage.web")
    ap.add_argument("--port", type=int, default=8765)
    ap.add_argument("--no-browser", action="store_true")
    ap.add_argument("--ollama", nargs="?", const="", default=None, metavar="MODEL",
                    help="start with a local Ollama model as the triage reasoner (default: first installed model)")
    ap.add_argument("--github", metavar="OWNER/REPO", default=None,
                    help="live mode: receive this repo's GitHub Actions webhooks and open real GitHub Issues")
    ap.add_argument("--gitops", action="store_true",
                    help="with --github: deploys come from Argo CD in the local cluster (see `python -m triage.cluster up`)")
    args = ap.parse_args(argv)
    if args.gitops and not args.github:
        ap.error("--gitops needs --github OWNER/REPO")

    live = None
    if args.github:
        try:
            live = LiveGitHub.connect(args.github, Path(__file__).resolve().parents[1], gitops=args.gitops)
        except (subprocess.SubprocessError, OSError, ValueError) as exc:
            sys.exit(f"Live mode needs the GitHub CLI logged in (`gh auth login`): {exc}")

    hub = Hub()
    Handler.hub = hub
    try:
        Handler.sim = Simulator(hub, ollama_model=args.ollama, github=live)
    except Conflict as exc:
        sys.exit(str(exc))
    Handler.allowed_hosts = {f"127.0.0.1:{args.port}", f"localhost:{args.port}"}
    try:
        server = QuietServer(("127.0.0.1", args.port), Handler)
    except OSError:
        sys.exit(f"Port {args.port} is already in use (an older simulator still running?). "
                 f"Close it or run: python -m triage.web --port {args.port + 1}")
    server.daemon_threads = True
    url = f"http://127.0.0.1:{args.port}"
    print(f"Incident-triage simulator running at {url}  (Ctrl+C to stop)")
    if live:
        sim = Handler.sim
        threading.Thread(target=live.run_forwarder, args=(args.port, lambda: sim.loop.call_soon_threadsafe(sim.push_state)),
                         daemon=True, name="gh-webhook-forward").start()
        print(f"Live mode: {live.repo} -> webhooks via `gh webhook forward`, incidents -> GitHub Issues")
    if not args.no_browser:
        webbrowser.open(url)
    try:
        server.serve_forever()
    except KeyboardInterrupt:
        pass
    finally:
        if live:
            live.stop()
        server.server_close()


if __name__ == "__main__":
    main()
