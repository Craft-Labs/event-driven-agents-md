"""Reactive agents: each is an actor with a mailbox, subscribed to event types on the bus."""
from __future__ import annotations

import asyncio
import contextlib
import inspect
import logging
from collections import defaultdict, deque
from collections.abc import Awaitable
from dataclasses import dataclass, field, replace
from datetime import datetime, timedelta
from fnmatch import fnmatchcase
from typing import Any

from .bus import EventBus
from .events import Event, derive
from .externals import DashboardError, FakeDashboard, FakeTeams, FakeTicketSystem, TeamsError, TicketSystemError
from .reasoner import HeuristicReasoner, Reasoner
from .windowing import SlidingWindow

log = logging.getLogger(__name__)


class Agent:
    """Base actor implementing the reactive loop.

    1. event arrives from the stream          (mailbox.get)
    2. classify it and update the world model (apply)
    3. decide whether to act or wait          (decide)
    4. emit zero or more output events        (bus.publish)
    5. persist progress, return to listening  (store.mark_processed)
    """

    name = "agent"
    subscriptions: tuple[str, ...] = ()

    def __init__(self, bus: EventBus) -> None:
        self.bus = bus
        self.store = bus.store
        self.mailbox: asyncio.Queue[Event] = asyncio.Queue()
        self._task: asyncio.Task[None] | None = None
        self._busy = False

    @property
    def idle(self) -> bool:
        # A message already taken from the mailbox is not "empty" work: it may still emit events.
        return self.mailbox.empty() and not self._busy

    def wants(self, event: Event) -> bool:
        return any(fnmatchcase(event.type, pattern) for pattern in self.subscriptions)

    def restore(self) -> None:
        """Rebuild state by re-folding the log in the exact order this agent processed it.

        Only `apply` runs - never `decide` - so no side effects or LLM calls are repeated:
        past decisions are read back from the agent's own output events.
        """
        for event_id in self.store.processed(self.name):
            event = self.store.get(event_id)
            if event is None:
                continue
            self.apply(event)
            for out in self.store.caused_by(event_id):
                if out.source == self.name:
                    self.apply(out)

    def start(self) -> Agent:
        self._task = asyncio.create_task(self._loop(), name=self.name)
        return self

    async def stop(self) -> None:
        if self._task:
            self._task.cancel()
            with contextlib.suppress(asyncio.CancelledError):
                await self._task

    async def _loop(self) -> None:
        while True:
            event = await self.mailbox.get()
            self._busy = True
            try:
                await self._process(event)
            except Exception:
                # Left unacknowledged: a real broker would redeliver it.
                log.exception("%s failed on %s", self.name, event.id)
            finally:
                self._busy = False
                self.mailbox.task_done()

    async def _process(self, event: Event) -> None:
        if self.store.is_processed(self.name, event.id):
            self.bus.tracer("duplicate", agent=self.name, event=event)
            return
        self.bus.tracer("handle", agent=self.name, event=event)
        if self.bus.hop_delay and event.type not in self.bus.hop_skip:
            await asyncio.sleep(self.bus.hop_delay)
        self.apply(event)
        outputs = self.decide(event)
        if inspect.isawaitable(outputs):
            outputs = await outputs
        for out in outputs:
            self.apply(out)
            await self.bus.publish(out)
        # Checkpoint last: a crash before this line means reprocessing, which is safe because
        # output ids are deterministic and side effects use idempotency keys.
        self.store.mark_processed(self.name, event.id)

    def apply(self, event: Event) -> None:
        """Pure state transition. Must not perform side effects."""

    def decide(self, event: Event) -> list[Event] | Awaitable[list[Event]]:
        """May return a coroutine when the decision needs I/O (e.g. an LLM call)."""
        return []


# ---------------------------------------------------------------------------
# Triage agent: windowing + temporal correlation + (LLM) reasoning
# ---------------------------------------------------------------------------

SPIKE_WINDOW = timedelta(seconds=60)
SPIKE_THRESHOLD = 5  # errors within SPIKE_WINDOW
CORRELATION_WINDOW = timedelta(minutes=5)  # "spike within 5 minutes of deploy"
BASELINE_WINDOW = timedelta(minutes=5)
INVESTIGATION_SESSION = timedelta(minutes=15)  # session window for spikes not tied to a deploy
RECOVERY_GRACE = timedelta(seconds=30)  # in-flight requests and log shipping lag after a recovery deploy
_EPSILON = timedelta(microseconds=1)


@dataclass
class Deployment:
    id: str
    service: str
    version: str
    previous_version: str
    started_at: datetime
    finished_at: datetime


class TriageAgent(Agent):
    name = "triage-agent"
    subscriptions = ("deployment.*", "pipeline.*", "log.error", "metric.threshold_breached", "alert.fired", "alert.resolved")

    def __init__(self, bus: EventBus, reasoner: Reasoner | None = None) -> None:
        super().__init__(bus)
        self.reasoner = reasoner or HeuristicReasoner()
        self.errors = SlidingWindow()
        self.recent_messages: dict[str, deque[str]] = defaultdict(lambda: deque(maxlen=5))
        self.deploy_starts: dict[str, datetime] = {}
        self.deploys: dict[str, list[Deployment]] = defaultdict(list)
        self.first_alert_event: dict[str, str] = {}  # alert_id -> first event id carrying it
        self.decided: dict[str, str] = {}  # incident_key -> action
        self.open_investigations: dict[str, datetime] = {}  # service -> when its no-deploy incident opened
        self._waited_at: dict[str, int] = {}  # incident_key -> errors_since_deploy when we last chose "wait"
        self._gated: set[str] = set()  # incident keys already told "not enough evidence for the LLM yet"
        self.rolled_back: set[str] = set()  # deploy ids the pipeline already reverted on its own
        # service -> open incident: {key, bad, target, fix}; fix = a newer release that may have fixed it forward
        self.open_incidents: dict[str, dict[str, Any]] = {}
        # service -> last resolved incident, still verified: {key, deploy_id, version, at, reopened}
        self.recoveries: dict[str, dict[str, Any]] = {}
        self.bad_versions: set[str] = set()  # releases that caused an incident: never a rollback target

    def apply(self, event: Event) -> None:
        p = event.payload
        match event.type:
            case "deployment.started":
                self.deploy_starts[p["deploy_id"]] = event.ts
                if p.get("deployer") == "argocd":
                    # Kubernetes rolling updates serve new pods before the rollout reports done.
                    self._track_deploy(p, event.ts)
            case "deployment.finished":
                self._track_deploy(p, event.ts)
                inc = self.open_incidents.get(p["service"])
                if inc and p["version"] not in (inc["bad"], inc["target"]):
                    inc["fix"] = {"version": p["version"], "deploy_id": p["deploy_id"], "at": event.ts}
            case "deployment.failed" if p.get("partial"):
                # Some instances already run the new version, so errors from now on can be blamed on it.
                self._track_deploy(p, event.ts)
            case "deployment.rolled_back":
                self.rolled_back.add(p["deploy_id"])
            case "log.error":
                self.errors.add(p["service"], event.ts)
                self.recent_messages[p["service"]].append(p["message"])
            case "alert.fired":
                self.first_alert_event.setdefault(p["alert_id"], event.id)
            case "triage.decision_made":
                self.decided[p["incident_key"]] = p["action"]
                if p["context"]["deployment"] is None:
                    self.open_investigations[p["service"]] = event.ts
            case "rollback.suggested":
                self.bad_versions.add(p["from_version"])
                self.open_incidents[p["service"]] = {"key": p["incident_key"], "bad": p["from_version"],
                                                     "target": p["to_version"], "fix": None}
            case "incident.resolved":
                self.open_incidents.pop(p["service"], None)
                self.recoveries[p["service"]] = {"key": p["incident_key"], "deploy_id": p.get("deploy_id"),
                                                 "version": p["version"], "at": event.ts, "reopened": False}
            case "incident.reopened":
                if p["service"] in self.recoveries:
                    self.recoveries[p["service"]]["reopened"] = True

    async def decide(self, event: Event) -> list[Event]:
        if event.type == "deployment.finished":
            return self._check_recovery(event)
        if event.type == "alert.resolved":
            return self._check_fix_forward(event)
        if event.type in ("deployment.failed", "deployment.rolled_back", "pipeline.failed"):
            return self._on_pipeline_event(event)
        if not self._is_spike_signal(event):
            return []
        service = event.payload["service"]
        deploy = self._recent_deploy(service, event.ts)
        recovery = self.recoveries.get(service)
        if deploy and recovery and recovery["deploy_id"] == deploy.id:
            # Never suggest rolling back a recovery: check whether it actually worked instead.
            return self._verify_recovery(event, recovery)
        inc = self.open_incidents.get(service)
        if deploy and inc and deploy.version != inc["bad"]:
            return []  # a recovery is rolling out: the old pods' errors belong to the open incident
        if deploy:
            key = f"{service}:{deploy.id}"
        else:
            reverted = self._recent_deploy(service, event.ts, include_rolled_back=True)
            if reverted and reverted.id in self.rolled_back:
                if f"absorbed:{reverted.id}" not in self._gated:
                    self._gated.add(f"absorbed:{reverted.id}")
                    self.bus.tracer("note", agent=self.name, event=event,
                                    title=f"Triage agent links this signal to {reverted.version}, already rolled back",
                                    detail="These are the last symptoms of the release the pipeline reverted. No new incident.")
                return []
            opened = self.open_investigations.get(service)
            if opened and timedelta(0) <= event.ts - opened <= INVESTIGATION_SESSION:
                return []  # same session: this spike belongs to the investigation already open
            key = f"{service}:{event.ts:%H:%M:%S}"
        if key in self.decided:
            # Business-level idempotency: re-fired alerts and further errors join the open incident.
            return []
        context = self._context(service, event.ts, deploy)
        if self.reasoner.remote:
            if deploy and context["errors_since_deploy"] < SPIKE_THRESHOLD:
                # The window decides WHEN there is enough evidence; the LLM only decides WHAT it means.
                if key not in self._gated:
                    self._gated.add(key)
                    self.bus.tracer("wait", agent=self.name, event=event, by="rules (evidence gate)",
                                    rationale=f"Only {context['errors_since_deploy']} errors since {deploy.version}; "
                                    f"the LLM is asked once there are {SPIKE_THRESHOLD}.")
                return []
            waited = self._waited_at.get(key)
            if waited is not None and context["errors_since_deploy"] < waited + 2:
                return []  # don't re-ask a slow model until there is new evidence
            self.bus.tracer("thinking", agent=self.name, event=event, reasoner=f"{self.reasoner.name}:{getattr(self.reasoner, 'model', '')}")
            decision = await asyncio.to_thread(self.reasoner.decide, context)
        else:
            decision = self.reasoner.decide(context)
        if decision.action == "wait":
            self._waited_at[key] = context["errors_since_deploy"]
            self.bus.tracer("wait", agent=self.name, event=event, rationale=decision.rationale, by=decision.by)
            return []
        if decision.action == "rollback" and deploy and deploy.previous_version in self.bad_versions | {"unknown"}:
            decision = replace(decision, action="investigate",
                               rationale=decision.rationale + f" The previous release ({deploy.previous_version}) is not known to be "
                               "healthy, so there is nothing safe to roll back to: fix forward.")
        outputs = [
            derive(
                event,
                "triage.decision_made",
                self.name,
                {
                    "incident_key": key,
                    "service": service,
                    "action": decision.action,
                    "confidence": decision.confidence,
                    "rationale": decision.rationale,
                    "reasoner": decision.by,
                    "context": context,
                },
                correlation_id=key,
            )
        ]
        if decision.action == "rollback" and deploy:
            outputs.append(
                derive(
                    event,
                    "rollback.suggested",
                    self.name,
                    {
                        "incident_key": key,
                        "service": service,
                        "deploy_id": deploy.id,
                        "from_version": deploy.version,
                        "to_version": deploy.previous_version,
                        "confidence": decision.confidence,
                        "reason": decision.rationale,
                    },
                    correlation_id=key,
                )
            )
        return outputs

    def _track_deploy(self, p: dict[str, Any], ts: datetime) -> None:
        history = self.deploys[p["service"]]
        if history and history[-1].id == p["deploy_id"]:
            return  # already tracked (e.g. from deployment.started)
        history.append(Deployment(p["deploy_id"], p["service"], p["version"], p["previous_version"],
                                  self.deploy_starts.get(p["deploy_id"], ts), ts))

    def _check_recovery(self, event: Event) -> list[Event]:
        """A deploy of exactly the version we suggested rolling back to resolves the incident."""
        p = event.payload
        inc = self.open_incidents.get(p["service"])
        if not inc or p["version"] != inc["target"]:
            return []
        return [self._resolved(event, inc["key"], p["service"], inc["target"], p["deploy_id"],
                               f"{inc['target']} was redeployed (rollback). Deploy: {p.get('run_url') or p['deploy_id']}")]

    def _check_fix_forward(self, event: Event) -> list[Event]:
        """A newer release is only a fix once monitoring confirms it: the alert must resolve after it went live."""
        p = event.payload
        inc = self.open_incidents.get(p["service"])
        fix = inc and inc["fix"]
        if not fix or event.ts < fix["at"]:
            return []
        return [self._resolved(event, inc["key"], p["service"], fix["version"], fix["deploy_id"],
                               f"{fix['version']} was deployed (fix forward) and the alert '{p.get('title', p['alert_id'])}' resolved.")]

    def _resolved(self, event: Event, key: str, service: str, version: str, deploy_id: str, how: str) -> Event:
        return derive(event, "incident.resolved", self.name, {
            "incident_key": key, "saga_id": key, "service": service, "version": version,
            "deploy_id": deploy_id, "how": how,
        }, correlation_id=key)

    def _verify_recovery(self, event: Event, recovery: dict[str, Any]) -> list[Event]:
        """Errors that keep coming once the recovery is fully live mean the release was not the cause."""
        if recovery["reopened"]:
            return []
        service = event.payload["service"]
        since = recovery["at"] + RECOVERY_GRACE
        errors = self.errors.count(service, since, event.ts) if event.ts > since else 0
        if errors < SPIKE_THRESHOLD:
            return []  # last symptoms of the bad release while the recovery rolled out
        key = recovery["key"]
        return [derive(event, "incident.reopened", self.name, {
            "incident_key": key, "saga_id": key, "service": service, "version": recovery["version"],
            "errors": errors,
            "reason": (f"Errors continue after {recovery['version']} went live ({errors} errors since then): "
                       "the release was not the cause. A human must investigate (dependencies, data, infrastructure)."),
        }, correlation_id=key)]

    def _on_pipeline_event(self, event: Event) -> list[Event]:
        """CI/CD failures are unambiguous facts, so fixed rules decide here, not the LLM."""
        p = event.payload
        where = f"{p.get('workflow', 'pipeline')} run #{p.get('run_id', '?')}, job '{p.get('job', '?')}', step '{p.get('step', '?')}'"
        if event.type == "pipeline.failed":
            self.bus.tracer("note", agent=self.name, event=event,
                            title=f"Triage agent ignores the {p.get('stage', 'CI')} failure of {p['service']}",
                            detail="Nothing reached production, so there is no incident to triage. The pipeline owner fixes it.")
            return []
        if event.type == "deployment.rolled_back":
            self.bus.tracer("note", agent=self.name, event=event,
                            title=f"Triage agent stands down for {p['service']} {p['version']}",
                            detail="The pipeline already reverted this release, so the agent won't suggest a second rollback.")
            return []

        key = f"{p['service']}:{p['deploy_id']}"
        if key in self.decided:
            return []
        inc = self.open_incidents.get(p["service"])
        if inc and p["version"] == inc["target"]:
            self.bus.tracer("note", agent=self.name, event=event,
                            title=f"Triage agent keeps waiting for the recovery to {p['version']}",
                            detail=f"The rollback is not healthy yet ({p.get('error')}). It stays part of the open incident: "
                                   "the agent never suggests rolling back a recovery.")
            return []
        safe_previous = p.get("previous_version", "unknown") not in self.bad_versions | {"unknown"}
        if p.get("partial") and safe_previous:
            action, confidence = "rollback", 0.95
            rationale = (f"GitHub Actions deploy failed mid-rollout at {where}: {p.get('error')}. "
                         f"Production now runs mixed versions ({p.get('updated', '?')}/{p.get('total', '?')} instances on "
                         f"{p['version']}); roll back to {p['previous_version']} without waiting for errors.")
        elif p.get("partial"):
            action, confidence = "investigate", 0.8
            rationale = (f"Deploy of {p['version']} failed mid-rollout at {where}: {p.get('error')}. "
                         f"The previous release ({p.get('previous_version', 'unknown')}) is not known to be healthy: fix forward.")
        else:
            action, confidence = "investigate", 0.9
            rationale = (f"GitHub Actions deploy failed before traffic switched, at {where}: {p.get('error')}. "
                         f"Production is still on {p['previous_version']}: no rollback needed, the pipeline needs fixing.")
        context = {
            "service": p["service"],
            "at": event.ts.isoformat(),
            "pipeline": {k: p.get(k) for k in ("workflow", "run_id", "run_url", "job", "step", "error", "partial")},
            "deployment": {"id": p["deploy_id"], "version": p["version"], "previous_version": p["previous_version"]}
            if p.get("partial") else None,
        }
        outputs = [
            derive(event, "triage.decision_made", self.name, {
                "incident_key": key, "service": p["service"], "action": action, "confidence": confidence,
                "rationale": rationale, "reasoner": "rules (pipeline failure)", "context": context,
            }, correlation_id=key)
        ]
        if action == "rollback":
            outputs.append(derive(event, "rollback.suggested", self.name, {
                "incident_key": key, "service": p["service"], "deploy_id": p["deploy_id"],
                "from_version": p["version"], "to_version": p["previous_version"],
                "confidence": confidence, "reason": rationale + (f" Run: {p['run_url']}" if p.get("run_url") else ""),
            }, correlation_id=key))
        return outputs

    def _is_spike_signal(self, event: Event) -> bool:
        p = event.payload
        match event.type:
            case "log.error":
                return self.errors.sliding_count(p["service"], event.ts, SPIKE_WINDOW) >= SPIKE_THRESHOLD
            case "metric.threshold_breached":
                return p.get("metric") == "error_rate"
            case "alert.fired":
                is_refire = self.first_alert_event.get(p["alert_id"]) != event.id
                if is_refire:
                    self.bus.tracer("refire", agent=self.name, event=event)
                return not is_refire and p.get("severity") in ("critical", "high")
        return False

    def _recent_deploy(self, service: str, ts: datetime, include_rolled_back: bool = False) -> Deployment | None:
        for deploy in reversed(self.deploys.get(service, [])):
            if deploy.id in self.rolled_back and not include_rolled_back:
                continue
            if timedelta(0) <= ts - deploy.finished_at <= CORRELATION_WINDOW:
                return deploy
        return None

    def _context(self, service: str, ts: datetime, deploy: Deployment | None) -> dict[str, Any]:
        """Structured context window handed to the reasoner (heuristic or LLM)."""
        baseline_end = deploy.started_at if deploy else ts - SPIKE_WINDOW
        baseline = self.errors.count(service, baseline_end - BASELINE_WINDOW, baseline_end - _EPSILON)
        baseline_per_min = round(baseline / (BASELINE_WINDOW.total_seconds() / 60), 2)
        now_per_min = self.errors.sliding_count(service, ts, SPIKE_WINDOW)
        ctx: dict[str, Any] = {
            "service": service,
            "at": ts.isoformat(),
            "errors_per_min_now": now_per_min,
            "baseline_errors_per_min": baseline_per_min,
            "ratio_vs_baseline": round(now_per_min / max(baseline_per_min, 0.5), 1),
            "recent_error_messages": list(self.recent_messages[service]),
            "spike_threshold": SPIKE_THRESHOLD,
            "correlation_window_min": int(CORRELATION_WINDOW.total_seconds() // 60),
            "deployment": None,
            "errors_since_deploy": 0,
        }
        if deploy:
            ctx["deployment"] = {
                "id": deploy.id,
                "version": deploy.version,
                "previous_version": deploy.previous_version,
                "finished_at": deploy.finished_at.isoformat(),
                "minutes_since_finished": round((ts - deploy.finished_at).total_seconds() / 60, 1),
            }
            ctx["errors_since_deploy"] = self.errors.count(service, deploy.finished_at, ts)
        return ctx


# ---------------------------------------------------------------------------
# Saga orchestrator: ticket -> notify on-call -> dashboard, with compensation
# ---------------------------------------------------------------------------

STEPS = ("ticket", "notify", "dashboard")
COMMAND = {"ticket": "ticket.create", "notify": "notification.send", "dashboard": "dashboard.update"}
DONE = {"ticket.created": "ticket", "notification.sent": "notify", "dashboard.updated": "dashboard"}
FAILED = {"ticket.failed": "ticket", "notification.failed": "notify", "dashboard.failed": "dashboard"}
COMPENSATE = {"ticket": "ticket.flag", "dashboard": "dashboard.revert"}  # a sent message can't be unsent
COMPENSATED = {"ticket.flagged": "ticket", "dashboard.reverted": "dashboard"}


@dataclass
class SagaState:
    saga_id: str
    incident: dict[str, Any]
    status: str = "running"  # running | completed | compensating | compensated
    completed: list[str] = field(default_factory=list)
    ticket_id: str | None = None
    previous_dashboard_status: str | None = None
    pending_compensations: set[str] = field(default_factory=set)
    failure: str | None = None


class IncidentSaga(Agent):
    name = "saga-orchestrator"
    subscriptions = ("rollback.suggested", "incident.resolved", "incident.reopened", "ticket.closed", "ticket.reopened",
                     *DONE, *FAILED, *COMPENSATED)

    def __init__(self, bus: EventBus) -> None:
        super().__init__(bus)
        self.sagas: dict[str, SagaState] = {}

    def apply(self, event: Event) -> None:
        p = event.payload
        if event.type == "saga.started":
            self.sagas.setdefault(p["saga_id"], SagaState(p["saga_id"], p["incident"]))
            return
        saga = self.sagas.get(p.get("saga_id", ""))
        if saga is None:
            return
        if event.type in DONE:
            saga.completed.append(DONE[event.type])
            saga.ticket_id = p.get("ticket_id", saga.ticket_id)
            saga.previous_dashboard_status = p.get("previous_status", saga.previous_dashboard_status)
        elif event.type in FAILED:
            saga.status = "compensating"
            saga.failure = f"{FAILED[event.type]}: {p.get('error')}"
        elif event.type == "saga.compensation_started":
            saga.pending_compensations = set(p["steps"])
        elif event.type in COMPENSATED:
            saga.pending_compensations.discard(COMPENSATED[event.type])
        elif event.type == "saga.completed":
            saga.status = "completed"
        elif event.type == "saga.compensated":
            saga.status = "compensated"
        elif event.type == "saga.resolved":
            saga.status = "resolved"
        elif event.type == "saga.escalated":
            saga.status = "escalated"

    def decide(self, event: Event) -> list[Event]:
        p = event.payload
        if event.type == "rollback.suggested":
            saga_id = p["incident_key"]
            if saga_id in self.sagas:
                return []
            started = derive(event, "saga.started", self.name, {"saga_id": saga_id, "incident": p})
            return [started, self._command(started, "ticket", SagaState(saga_id, p))]

        saga = self.sagas.get(p.get("saga_id", ""))
        if saga is None:
            return []
        if event.type == "incident.resolved":
            if not saga.ticket_id or saga.status == "resolved":
                return []
            return [derive(event, "ticket.close", self.name, {
                "saga_id": saga.saga_id, "service": saga.incident["service"], "ticket_id": saga.ticket_id,
                "reason": f"Resolved: {p['how']} Production is healthy again.",
            })]
        if event.type == "ticket.closed":
            return [derive(event, "saga.resolved", self.name, {"saga_id": saga.saga_id})]
        if event.type == "incident.reopened":
            if not saga.ticket_id or saga.status == "escalated":
                return []
            return [derive(event, "ticket.reopen", self.name, {
                "saga_id": saga.saga_id, "service": saga.incident["service"], "ticket_id": saga.ticket_id,
                "reason": p["reason"],
            })]
        if event.type == "ticket.reopened":
            return [derive(event, "saga.escalated", self.name, {"saga_id": saga.saga_id})]
        if event.type in DONE and saga.status == "running":
            idx = STEPS.index(DONE[event.type])
            if idx + 1 < len(STEPS):
                return [self._command(event, STEPS[idx + 1], saga)]
            return [derive(event, "saga.completed", self.name, {"saga_id": saga.saga_id})]
        if event.type in FAILED:
            to_undo = [step for step in reversed(saga.completed) if step in COMPENSATE]
            outputs = [
                derive(
                    event,
                    "saga.compensation_started",
                    self.name,
                    {"saga_id": saga.saga_id, "failed_step": FAILED[event.type], "error": p.get("error"), "steps": to_undo},
                )
            ]
            outputs += [self._compensation(event, step, saga) for step in to_undo]
            if not to_undo:
                outputs.append(derive(event, "saga.compensated", self.name, {"saga_id": saga.saga_id}))
            return outputs
        if event.type in COMPENSATED and saga.status == "compensating" and not saga.pending_compensations:
            return [derive(event, "saga.compensated", self.name, {"saga_id": saga.saga_id})]
        return []

    def _command(self, cause: Event, step: str, saga: SagaState) -> Event:
        inc = saga.incident
        service = inc["service"]
        payload: dict[str, Any] = {"saga_id": saga.saga_id, "service": service}
        if step == "ticket":
            payload |= {
                "idempotency_key": saga.saga_id,
                "title": f"[{service}] incident after release {inc['from_version']}: rollback to {inc['to_version']} suggested",
                "body": f"{inc['reason']} Suggested: roll back to {inc['to_version']} (confidence {inc['confidence']}).",
                "meta": {k: inc.get(k) for k in ("deploy_id", "from_version", "to_version")},
            }
        elif step == "notify":
            payload |= {
                "channel": f"oncall-{service.removesuffix('-service')}",
                "text": f"\U0001F6A8 {saga.ticket_id}: {service} spiking after {inc['from_version']}. "
                f"Suggest rollback to {inc['to_version']}.",
            }
        elif step == "dashboard":
            payload |= {"status": f"incident {saga.ticket_id}: rollback suggested"}
        return derive(cause, COMMAND[step], self.name, payload)

    def _compensation(self, cause: Event, step: str, saga: SagaState) -> Event:
        payload: dict[str, Any] = {"saga_id": saga.saga_id, "service": saga.incident["service"]}
        if step == "ticket":
            impact = (
                "Status dashboard NOT updated - update it manually."
                if "notify" in saga.completed
                else "On-call NOT notified - page manually."
            )
            payload |= {
                "ticket_id": saga.ticket_id,
                "reason": f"Saga failed at {saga.failure}. {impact}",
            }
        elif step == "dashboard":
            payload |= {"status": saga.previous_dashboard_status or "unknown"}
        return derive(cause, COMPENSATE[step], self.name, payload, key=step)


# ---------------------------------------------------------------------------
# Worker agents: perform side effects against external systems
# ---------------------------------------------------------------------------


class TicketAgent(Agent):
    name = "ticket-agent"
    subscriptions = ("ticket.create", "ticket.flag", "ticket.close", "ticket.reopen")

    def __init__(self, bus: EventBus, tickets: FakeTicketSystem, max_attempts: int = 3, retry_delay: float = 1.0) -> None:
        super().__init__(bus)
        self.tickets = tickets
        self.max_attempts = max_attempts
        self.retry_delay = retry_delay

    async def _create(self, p: dict[str, Any]) -> tuple[Any, str]:
        """Safe to retry: the idempotency key makes a second create return the first ticket."""
        error = ""
        for attempt in range(self.max_attempts):
            if attempt:
                await asyncio.sleep(self.retry_delay * attempt)
            try:
                return await asyncio.to_thread(self.tickets.create, p["idempotency_key"], p["title"], p["body"], p.get("meta")), ""
            except TicketSystemError as exc:
                error = str(exc)
        return None, f"{error} (after {self.max_attempts} attempts)"

    async def decide(self, event: Event) -> list[Event]:
        p = event.payload
        if event.type == "ticket.create":
            ticket, error = await self._create(p)
            if ticket is None:
                return [derive(event, "ticket.failed", self.name, {"saga_id": p["saga_id"], "service": p["service"], "error": error})]
            return [derive(event, "ticket.created", self.name, {"saga_id": p["saga_id"], "service": p["service"], "ticket_id": ticket.id, "url": ticket.url})]
        if event.type == "ticket.close":
            ticket = self.tickets.close(p["ticket_id"], p["reason"])
            return [derive(event, "ticket.closed", self.name, {"saga_id": p["saga_id"], "service": p["service"], "ticket_id": ticket.id, "url": ticket.url, "reason": p["reason"]})]
        if event.type == "ticket.reopen":
            ticket = self.tickets.reopen(p["ticket_id"], p["reason"])
            return [derive(event, "ticket.reopened", self.name, {"saga_id": p["saga_id"], "service": p["service"], "ticket_id": ticket.id, "url": ticket.url, "reason": p["reason"]})]
        ticket = self.tickets.flag(p["ticket_id"], p["reason"])
        return [derive(event, "ticket.flagged", self.name, {"saga_id": p["saga_id"], "service": p["service"], "ticket_id": ticket.id, "reason": p["reason"]})]


class NotifierAgent(Agent):
    name = "notifier-agent"
    subscriptions = ("notification.send",)

    def __init__(self, bus: EventBus, teams: FakeTeams, max_attempts: int = 3) -> None:
        super().__init__(bus)
        self.teams = teams
        self.max_attempts = max_attempts

    def decide(self, event: Event) -> list[Event]:
        p = event.payload
        error = ""
        for _ in range(self.max_attempts):
            try:
                ts = self.teams.post(p["channel"], p["text"], client_msg_id=event.id)
                return [derive(event, "notification.sent", self.name, {"saga_id": p["saga_id"], "service": p["service"], "channel": p["channel"], "message_ts": ts})]
            except TeamsError as exc:
                error = str(exc)
        return [
            derive(
                event,
                "notification.failed",
                self.name,
                {"saga_id": p["saga_id"], "service": p["service"], "channel": p["channel"], "error": error, "attempts": self.max_attempts},
            )
        ]


class DashboardAgent(Agent):
    name = "dashboard-agent"
    subscriptions = ("dashboard.update", "dashboard.revert")

    def __init__(self, bus: EventBus, dashboard: FakeDashboard) -> None:
        super().__init__(bus)
        self.dashboard = dashboard

    def decide(self, event: Event) -> list[Event]:
        p = event.payload
        previous = self.dashboard.status.get(p["service"], "healthy")
        try:
            self.dashboard.set_status(p["service"], p["status"])
        except DashboardError as exc:
            if event.type != "dashboard.update":
                raise
            return [derive(event, "dashboard.failed", self.name, {"saga_id": p["saga_id"], "service": p["service"], "error": str(exc)})]
        out_type = "dashboard.updated" if event.type == "dashboard.update" else "dashboard.reverted"
        return [derive(event, out_type, self.name, {"saga_id": p["saga_id"], "service": p["service"], "status": p["status"], "previous_status": previous})]
