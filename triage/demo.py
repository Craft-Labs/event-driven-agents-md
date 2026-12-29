"""Demo: replay a simulated production stream through the reactive triage agents.

    python -m triage                 # full demo
    python -m triage --verbose       # also print every log.error event
    python -m triage --speed 120     # pace replay at 2 simulated minutes per second
    python -m triage --llm           # use an OpenAI-compatible LLM (OPENAI_API_KEY) for decisions
    python -m triage --ollama        # use a local Ollama model (no API key) for decisions
"""
from __future__ import annotations

import argparse
import asyncio
import json
import sys
import tempfile
from datetime import datetime, timezone
from pathlib import Path
from typing import Any

from .events import Event
from .projection import project
from .reasoner import LLMReasoner, OllamaReasoner
from .runtime import Externals, TriageSystem
from .simulation import at, build_stream
from .store import EventStore

INPUT_TYPES = {
    "deployment.started", "deployment.finished", "deployment.failed", "deployment.rolled_back", "pipeline.failed",
    "release.published", "log.error", "alert.fired", "alert.resolved", "metric.threshold_breached",
}


def describe(e: Event) -> str:
    p = e.payload
    match e.type:
        case "deployment.started":
            return f"{p['service']} {p['previous_version']} -> {p['version']} rolling out"
        case "deployment.finished":
            return f"{p['service']} now running {p['version']}"
        case "deployment.failed":
            scope = "mid-rollout" if p.get("partial") else "before traffic switch"
            return f"{p['service']} {p['version']} deploy FAILED {scope}: {p.get('error', '')}"
        case "deployment.rolled_back":
            return f"{p['service']} rolled back to {p['previous_version']} by the pipeline"
        case "pipeline.failed":
            return f"{p['service']} {p.get('stage', 'CI')} failed: {p.get('error', '')}"
        case "log.error":
            return f"{p['service']}: {p['message']}"
        case "alert.fired":
            return f"{p['alert_id']} [{p['severity']}] {p['title']}"
        case "metric.threshold_breached":
            return f"{p['service']} {p['metric']}={p['value']} > {p['threshold']}"
        case "triage.decision_made":
            return f"{p['action'].upper()} ({p['confidence']:.0%}) {p['incident_key']} - {p['rationale']}"
        case "rollback.suggested":
            return f"{p['service']}: roll back {p['from_version']} -> {p['to_version']}"
        case "ticket.create":
            return p["title"]
        case "ticket.created" | "ticket.flagged":
            return p["ticket_id"] + (f" - {p['reason']}" if "reason" in p else "")
        case "notification.send":
            return f"{p['channel']}: {p['text']}"
        case "notification.sent":
            return f"{p['channel']} message {p['message_ts']}"
        case "notification.failed":
            return f"{p['channel']} failed after {p['attempts']} attempts ({p['error']})"
        case "dashboard.update" | "dashboard.updated" | "dashboard.revert" | "dashboard.reverted":
            return f"{p['service']}: {p['status']}"
        case "ticket.flag":
            return f"{p['ticket_id']} (compensating action)"
        case "saga.started" | "saga.completed" | "saga.compensated":
            return p["saga_id"]
        case "saga.compensation_started":
            return f"{p['saga_id']} failed at '{p['failed_step']}', undoing {p['steps']}"
    keep = {k: v for k, v in p.items() if k not in ("incident", "context")}
    return json.dumps(keep)[:110]


class Printer:
    def __init__(self, verbose: bool) -> None:
        self.verbose = verbose
        self.enabled = True
        self.hidden = 0
        self.watermark = datetime.min.replace(tzinfo=timezone.utc)

    def __call__(self, kind: str, **kw: Any) -> None:
        if not self.enabled:
            return
        e: Event = kw["event"]
        clock = e.ts.strftime("%H:%M:%S")
        if kind == "publish":
            late = e.type in INPUT_TYPES and e.ts < self.watermark
            if e.type in INPUT_TYPES:
                self.watermark = max(self.watermark, e.ts)
            if e.type == "log.error" and not (self.verbose or late):
                self.hidden += 1
                return
            arrow = "  " if e.type in INPUT_TYPES else "->"
            late = f"  (LATE: arrived after {self.watermark:%H:%M:%S})" if late else ""
            print(f"{clock} {arrow} {e.source:<17} {e.type:<26} {describe(e)}{late}")
        elif kind == "republish":
            print(f"{clock}    {'[at-least-once]':<17} {'producer retry':<26} {e.id} already in log; delivered again")
        elif kind == "redeliver":
            if self.verbose or e.type not in ("log.error",):
                print(f"{clock}    {'[at-least-once]':<17} {'broker redelivery':<26} {e.type} {e.id[:8]} -> {kw['agent']}")
        elif kind == "duplicate":
            if self.verbose or e.type not in ("log.error",):
                print(f"{clock}    {kw['agent']:<17} {'dedupe (inbox)':<26} dropped duplicate {e.type} {e.id[:8]}")
        elif kind == "refire":
            print(f"{clock}    {kw['agent']:<17} {'dedupe (business key)':<26} {e.payload['alert_id']} re-fired; incident already open")
        elif kind == "wait":
            print(f"{clock}    {kw['agent']:<17} {'WAIT':<26} {kw['rationale']}")


def outcome(system: TriageSystem) -> dict[str, Any]:
    ex = system.externals
    view = project(system.store.events())
    # Compare what was decided and done, not how an LLM happened to word its rationale.
    view["incidents"] = {k: v["action"] for k, v in view["incidents"].items()}
    return {
        "projection": view,
        "event_ids": sorted(e.id for e in system.store.events()),
        "tickets": {t.id: t.status for t in ex.tickets.tickets.values()},
        "teams_messages": len(ex.teams.messages),
        "dashboard": dict(ex.dashboard.status),
    }


def banner(title: str) -> None:
    print(f"\n{'=' * 100}\n{title}\n{'=' * 100}")


async def main(argv: list[str] | None = None) -> int:
    ap = argparse.ArgumentParser(prog="python -m triage", description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    ap.add_argument("--verbose", action="store_true")
    ap.add_argument("--speed", type=float, default=0.0)
    ap.add_argument("--llm", action="store_true")
    ap.add_argument("--ollama", nargs="?", const="", default=None, metavar="MODEL",
                    help="use a local Ollama model for triage decisions (default: first installed)")
    ap.add_argument("--redelivery-rate", type=float, default=0.3)
    ap.add_argument("--data-dir", type=Path, default=None)
    args = ap.parse_args(argv)

    reasoner = None
    if args.ollama is not None:
        reasoner = OllamaReasoner.from_env(args.ollama or None)
        if reasoner is None:
            print("--ollama: no Ollama model found. Is Ollama running (`ollama list`)?", file=sys.stderr)
            return 2
        print(f"Triage decisions by local LLM: {reasoner.model}")
    if args.llm:
        reasoner = LLMReasoner.from_env()
        if reasoner is None:
            print("--llm requires OPENAI_API_KEY (optionally OPENAI_BASE_URL, TRIAGE_LLM_MODEL).", file=sys.stderr)
            return 2

    data_dir = args.data_dir or Path(tempfile.mkdtemp(prefix="triage-demo-"))
    stream = build_stream()
    printer = Printer(args.verbose)

    # ---------------------------------------------------------------- 1
    banner(f"1. LIVE RUN - replaying {len(stream)} events, broker redelivery rate {args.redelivery_rate:.0%}")
    live = TriageSystem(EventStore(data_dir / "live"), reasoner=reasoner, redelivery_rate=args.redelivery_rate, tracer=printer)
    live.start()
    await live.replay(stream, speed=args.speed)
    if printer.hidden:
        print(f"({printer.hidden} log.error events hidden; use --verbose)")

    res = outcome(live)
    banner("World model (projection over the event log)")
    for name, svc in res["projection"]["services"].items():
        print(f"  {name:<18} {svc['version'] or '-':<9} {svc['status']:<19} errors={svc['errors']}")
    print("\n  Sagas:")
    for sid, saga in res["projection"]["sagas"].items():
        print(f"  {sid:<38} {saga['status']:<12} {' > '.join(saga['trail'])}")
    print("\n  External side effects:")
    for t in live.externals.tickets.tickets.values():
        print(f"  ticket {t.id} [{t.status}] {t.title}" + (f"\n         note: {t.notes[0]}" if t.notes else ""))
    print(f"  ticket create calls: {live.externals.tickets.create_calls}, tickets: {len(live.externals.tickets.tickets)}")
    print(f"  teams messages delivered: {len(live.externals.teams.messages)} (post attempts: {live.externals.teams.attempts})")
    print(f"  event log: {len(live.store)} events at {data_dir / 'live' / 'events.jsonl'}")

    # ---------------------------------------------------------------- 2
    crash_at, resume_at = at("10:11:10"), at("10:21:00")
    banner(f"2. CRASH & RECOVER - agents die at {crash_at:%H:%M:%S}, stream keeps flowing, restart at {resume_at:%H:%M:%S}")
    printer.enabled = False
    store_b = EventStore(data_dir / "crash")
    crashy = TriageSystem(store_b, reasoner=reasoner, redelivery_rate=args.redelivery_rate, seed=99, tracer=printer)
    crashy.start()
    before = [e for e in stream if e.ts < crash_at]
    during = [e for e in stream[len(before):] if e.ts < resume_at]
    after = stream[len(before) + len(during):]
    await crashy.replay(before)
    await crashy.stop()
    print(f"  processed {len(before)} events, then all agents were killed (in-memory state discarded)")
    await crashy.replay(during)
    print(f"  {len(during)} events appended to the log while no agent was running")

    # A brand new process: re-open the log from disk, rebuild every agent, catch up.
    recovered = TriageSystem(EventStore(data_dir / "crash"), crashy.externals, reasoner=reasoner, redelivery_rate=args.redelivery_rate, seed=99)
    backlog = recovered.start()
    print(f"  restarted: agent state rebuilt from {len(recovered.store)} logged events, {backlog} missed events queued for catch-up")
    await recovered.bus.drain()
    await recovered.replay(after)
    same = outcome(recovered) == res
    print(f"  outcome identical to the uninterrupted run: {same}")

    # ---------------------------------------------------------------- 3
    banner("3. REBUILD - project the world model from the on-disk log alone")
    rebuilt = project(EventStore(data_dir / "live").events())
    rebuilt_ok = rebuilt == project(live.store.events())
    print(f"  projection rebuilt from events.jsonl equals live projection: {rebuilt_ok}")

    # ---------------------------------------------------------------- 4
    banner("4. FULL REPLAY - re-deliver the entire log to the running agents (e.g. consumer offset reset)")
    n_before, tickets_before, teams_before = len(live.store), len(live.externals.tickets.tickets), len(live.externals.teams.messages)
    await live.replay(live.store.events())
    print(f"  events in log: {n_before} -> {len(live.store)}")
    print(f"  tickets:       {tickets_before} -> {len(live.externals.tickets.tickets)}")
    print(f"  teams msgs:    {teams_before} -> {len(live.externals.teams.messages)}")

    await live.stop()
    await recovered.stop()
    ok = same and rebuilt_ok and len(live.store) == n_before
    print(f"\nAll invariants hold: {ok}")
    return 0 if ok else 1


def run() -> None:
    # Windows consoles default to cp1252, which can't print the emoji used in notifications.
    if hasattr(sys.stdout, "reconfigure"):
        sys.stdout.reconfigure(encoding="utf-8", errors="replace")
    sys.exit(asyncio.run(main()))
