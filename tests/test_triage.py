import asyncio
import tempfile
import unittest
from datetime import timedelta
from pathlib import Path

from triage.events import Event, derive
from triage.externals import FakeTeams
from triage.projection import project
from triage.reasoner import OllamaReasoner
from triage.runtime import Externals, TriageSystem
from triage.simulation import at, build_stream
from triage.store import EventStore
from triage.windowing import SlidingWindow


def run(coro):
    return asyncio.run(coro)


class WindowingTests(unittest.TestCase):
    def test_out_of_order_events_land_in_event_time_window(self):
        w = SlidingWindow()
        for clock in ("10:00:10", "10:00:50", "10:00:20"):  # 10:00:20 arrives late
            w.add("svc", at(clock))
        self.assertEqual(w.count("svc", at("10:00:00"), at("10:00:30")), 2)
        self.assertEqual(w.sliding_count("svc", at("10:01:00"), timedelta(seconds=60)), 3)


class StoreTests(unittest.TestCase):
    def test_append_is_idempotent_and_persists(self):
        with tempfile.TemporaryDirectory() as d:
            store = EventStore(Path(d))
            e = Event("e1", "log.error", at("10:00:00"), "test", {"service": "a"})
            self.assertTrue(store.append(e))
            self.assertFalse(store.append(e))
            store.mark_processed("agent", "e1")
            reloaded = EventStore(Path(d))
            self.assertEqual(len(reloaded), 1)
            self.assertTrue(reloaded.is_processed("agent", "e1"))

    def test_derived_ids_are_deterministic(self):
        cause = Event("c1", "x", at("10:00:00"), "test")
        self.assertEqual(derive(cause, "y", "agent", {}).id, derive(cause, "y", "agent", {"other": 1}).id)


async def _live(store, redelivery_rate=0.5, seed=3):
    system = TriageSystem(store, redelivery_rate=redelivery_rate, seed=seed)
    system.start()
    await system.replay(build_stream())
    return system


class ScenarioTests(unittest.TestCase):
    def test_triage_outcomes(self):
        async def scenario():
            system = await _live(EventStore())
            await system.stop()
            return system

        system = run(scenario())
        view = project(system.store.events())
        actions = {k: v["action"] for k, v in view["incidents"].items()}
        by_service = lambda svc: [a for k, a in actions.items() if k.startswith(svc + ":")]  # noqa: E731
        self.assertEqual(actions["checkout-service:dep-checkout-v2.4.0"], "rollback")
        self.assertEqual(actions["payments-service:dep-payments-v3.8.0"], "rollback")
        self.assertEqual(actions["inventory-service:dep-inventory-v5.2.0"], "investigate")
        self.assertEqual(by_service("search-service"), ["investigate"])
        self.assertEqual(by_service("inventory-service").count("investigate"), 2)
        self.assertEqual(by_service("catalog-service"), [])

        tickets = system.externals.tickets.tickets
        self.assertEqual(len(tickets), 2, "duplicate / re-fired alerts must not open extra tickets")
        self.assertEqual(sorted(t.status for t in tickets.values()), ["flagged", "open"])
        self.assertEqual(len(system.externals.teams.messages), 1)
        self.assertEqual(view["sagas"]["checkout-service:dep-checkout-v2.4.0"]["status"], "completed")
        self.assertEqual(view["sagas"]["payments-service:dep-payments-v3.8.0"]["status"], "compensated")

    def test_saga_completes_when_teams_is_healthy(self):
        async def scenario():
            system = TriageSystem(EventStore(), Externals(teams=FakeTeams()))
            system.start()
            await system.replay(build_stream())
            await system.stop()
            return system

        system = run(scenario())
        self.assertTrue(all(t.status == "open" for t in system.externals.tickets.tickets.values()))

    def test_projection_of_a_log_prefix_is_the_past_state(self):
        async def scenario():
            system = await _live(EventStore())
            await system.stop()
            return system.store.events()

        events = run(scenario())
        done = next(i for i, e in enumerate(events) if e.type == "saga.completed")
        saga_id = events[done].payload["saga_id"]
        self.assertEqual(project(events[:done])["sagas"][saga_id]["status"], "running")
        self.assertEqual(project(events[: done + 1])["sagas"][saga_id]["status"], "completed")
        self.assertEqual(project(events[:0])["services"], {})

    def test_full_replay_has_no_new_side_effects(self):
        async def scenario():
            system = await _live(EventStore())
            n, msgs = len(system.store), len(system.externals.teams.messages)
            await system.replay(system.store.events())
            await system.stop()
            return system, n, msgs

        system, n, msgs = run(scenario())
        self.assertEqual(len(system.store), n)
        self.assertEqual(len(system.externals.teams.messages), msgs)
        self.assertEqual(system.externals.tickets.create_calls, 2)

    def test_crash_recovery_matches_uninterrupted_run(self):
        async def scenario(d: Path):
            reference = await _live(EventStore())
            await reference.stop()

            stream = build_stream()
            split = next(i for i, e in enumerate(stream) if e.ts >= at("10:11:10"))
            first = TriageSystem(EventStore(d), redelivery_rate=0.5, seed=11)
            first.start()
            await first.replay(stream[:split])
            await first.stop()
            await first.replay(stream[split : split + 10])  # stream continues while agents are down

            recovered = TriageSystem(EventStore(d), first.externals, redelivery_rate=0.5, seed=11)
            self.assertEqual(recovered.start(), 10)
            await recovered.bus.drain()
            await recovered.replay(stream[split + 10 :])
            await recovered.stop()
            return reference, recovered

        with tempfile.TemporaryDirectory() as d:
            reference, recovered = run(scenario(Path(d)))
        self.assertEqual(project(recovered.store.events()), project(reference.store.events()))
        self.assertEqual(
            {e.id for e in recovered.store.events()}, {e.id for e in reference.store.events()}
        )


class PipelineTests(unittest.TestCase):
    """GitHub Actions events: only failures that touched production become incidents."""

    def _run(self, events):
        async def scenario():
            system = TriageSystem(EventStore())
            system.start()
            await system.replay(events)
            await system.stop()
            return system

        return run(scenario())

    def _deploy_event(self, type, clock, **extra):
        payload = {"service": "pay", "deploy_id": "d1", "version": "v2", "previous_version": "v1",
                   "workflow": "deploy.yml", "run_id": 1, "job": "deploy-prod", "step": "rollout", "error": "boom", **extra}
        return Event(f"{type}-{clock}", type, at(clock), "github-actions", payload)

    def _errors(self, start, n):
        return [Event(f"err-{i}", "log.error", at(start) + timedelta(seconds=5 * i), "log-shipper",
                      {"service": "pay", "message": "500"}) for i in range(n)]

    def test_partial_rollout_failure_rolls_back_without_waiting_for_errors(self):
        system = self._run([
            self._deploy_event("deployment.started", "10:00:00"),
            self._deploy_event("deployment.failed", "10:00:40", partial=True, updated=3, total=10),
        ])
        view = project(system.store.events())
        self.assertEqual(view["incidents"]["pay:d1"]["action"], "rollback")
        self.assertEqual(view["sagas"]["pay:d1"]["status"], "completed")
        self.assertEqual(len(system.externals.tickets.tickets), 1)

    def test_failure_before_traffic_switch_is_investigated_not_rolled_back(self):
        system = self._run([
            self._deploy_event("deployment.started", "10:00:00"),
            self._deploy_event("deployment.failed", "10:00:20", partial=False),
        ])
        view = project(system.store.events())
        self.assertEqual(view["incidents"]["pay:d1"]["action"], "investigate")
        self.assertEqual(view["sagas"], {})

    def test_test_failure_is_ignored(self):
        system = self._run([self._deploy_event("pipeline.failed", "10:00:00", stage="tests")])
        self.assertEqual(project(system.store.events())["incidents"], {})

    def test_no_second_rollback_after_pipeline_rolled_back(self):
        system = self._run([
            self._deploy_event("deployment.started", "10:00:00"),
            self._deploy_event("deployment.finished", "10:00:30"),
            self._deploy_event("deployment.rolled_back", "10:01:00"),
            *self._errors("10:01:10", 6),
        ])
        actions = [i["action"] for i in project(system.store.events())["incidents"].values()]
        self.assertEqual(actions, [], "symptoms of a reverted release must not open a new incident")


    def test_first_release_failing_mid_rollout_has_nothing_to_roll_back_to(self):
        system = self._run([
            self._deploy_event("deployment.started", "10:00:00", previous_version="unknown"),
            self._deploy_event("deployment.failed", "10:00:40", partial=True, previous_version="unknown"),
        ])
        view = project(system.store.events())
        self.assertEqual(view["incidents"]["pay:d1"]["action"], "investigate")
        self.assertEqual(view["sagas"], {})

    def test_deploying_the_suggested_rollback_resolves_the_incident(self):
        system = self._run([
            self._deploy_event("deployment.started", "10:00:00"),
            self._deploy_event("deployment.failed", "10:00:40", partial=True, updated=3, total=10),
            Event("rb-start", "deployment.started", at("10:03:00"), "github-actions",
                  {"service": "pay", "deploy_id": "d2", "version": "v1", "previous_version": "v2"}),
            Event("rb-done", "deployment.finished", at("10:03:30"), "github-actions",
                  {"service": "pay", "deploy_id": "d2", "version": "v1", "previous_version": "v2"}),
        ])
        view = project(system.store.events())
        self.assertEqual(view["sagas"]["pay:d1"]["status"], "resolved")
        self.assertEqual([t.status for t in system.externals.tickets.tickets.values()], ["closed"])
        self.assertIn("resolved", view["incidents"]["pay:d1"])

    def _release(self, deploy_id, version, previous, start, done):
        p = {"service": "pay", "deploy_id": deploy_id, "version": version, "previous_version": previous}
        return [Event(f"{deploy_id}-start", "deployment.started", at(start), "argocd", p),
                Event(f"{deploy_id}-done", "deployment.finished", at(done), "argocd", p)]

    def _alert_resolved(self, clock):
        return Event(f"am-resolved-{clock}", "alert.resolved", at(clock), "alertmanager",
                     {"service": "pay", "alert_id": "OrdersHighErrorRate-1", "title": "High error rate"})

    def _errors_from(self, prefix, start, n):
        return [Event(f"{prefix}-{e.id}", e.type, e.ts, e.source, e.payload) for e in self._errors(start, n)]

    def test_fix_forward_resolves_once_the_alert_clears(self):
        system = self._run([
            *self._release("d1", "v2", "v1", "10:00:00", "10:00:30"),
            *self._errors("10:00:40", 6),
            *self._release("d3", "v3", "v2", "10:03:00", "10:03:30"),
        ])
        self.assertNotIn("resolved", project(system.store.events())["incidents"]["pay:d1"],
                         "a new release is not a fix until monitoring confirms it")
        run(self._replay_more(system, [self._alert_resolved("10:04:30")]))
        view = project(system.store.events())
        self.assertIn("fix forward", view["incidents"]["pay:d1"]["resolved"])
        self.assertEqual(view["sagas"]["pay:d1"]["status"], "resolved")

    def test_rollback_that_does_not_stop_the_errors_reopens_for_a_human(self):
        system = self._run([
            *self._release("d1", "v2", "v1", "10:00:00", "10:00:30"),
            *self._errors("10:00:40", 6),
            *self._release("d2", "v1", "v2", "10:03:00", "10:03:30"),
            *self._errors_from("rollout", "10:03:31", 4),  # old pods draining: within the grace period
        ])
        view = project(system.store.events())
        self.assertEqual(view["sagas"]["pay:d1"]["status"], "resolved")
        self.assertEqual(list(view["incidents"]), ["pay:d1"], "never suggest rolling back the recovery")
        run(self._replay_more(system, self._errors_from("after", "10:04:30", 6)))
        view = project(system.store.events())
        self.assertIn("reopened", view["incidents"]["pay:d1"])
        self.assertEqual(view["sagas"]["pay:d1"]["status"], "escalated")
        self.assertEqual([t.status for t in system.externals.tickets.tickets.values()], ["needs-human"])
        self.assertEqual(list(view["incidents"]), ["pay:d1"])

    def test_slow_recovery_is_part_of_the_open_incident(self):
        # What happened live: bad release degraded -> rollback suggested -> the rollback is slow to become healthy.
        bad = {"service": "pay", "deploy_id": "d2", "version": "v2", "previous_version": "v1", "deployer": "argocd"}
        rb = {"service": "pay", "deploy_id": "d3", "version": "v1", "previous_version": "v2", "deployer": "argocd"}
        system = self._run([
            Event("d2-start", "deployment.started", at("10:00:00"), "argocd", bad),
            Event("d2-fail", "deployment.failed", at("10:01:00"), "argocd", {**bad, "partial": True, "error": "ErrImagePull"}),
            Event("d3-start", "deployment.started", at("10:02:00"), "argocd", rb),
            Event("d3-fail", "deployment.failed", at("10:03:00"), "argocd", {**rb, "partial": True, "error": "progress deadline"}),
            Event("d3-done", "deployment.finished", at("10:04:00"), "argocd", rb),
        ])
        view = project(system.store.events())
        self.assertEqual(list(view["incidents"]), ["pay:d2"], "a slow rollback must not open a second incident")
        self.assertIn("resolved", view["incidents"]["pay:d2"])

    def test_never_suggest_rolling_back_to_a_release_that_caused_an_incident(self):
        system = self._run([
            *self._release("d1", "v2", "v1", "10:00:00", "10:00:30"),
            *self._errors("10:00:40", 6),
            *self._release("d2", "v1", "v2", "10:03:00", "10:03:30"),
            *self._release("d3", "v3", "v2", "10:20:00", "10:20:30"),  # previous_version reported as the bad v2
            *self._errors_from("v3", "10:20:40", 6),
        ])
        view = project(system.store.events())
        self.assertEqual(view["incidents"]["pay:d3"]["action"], "investigate")

    @staticmethod
    async def _replay_more(system, events):
        system.start()
        await system.replay(events)
        await system.stop()


class _StubLLM(OllamaReasoner):
    def __init__(self, reply: str) -> None:
        super().__init__(model="stub")
        self.reply = reply

    def _chat(self, system: str, user: str) -> str:
        if isinstance(self.reply, Exception):
            raise self.reply
        return self.reply


class ReasonerTests(unittest.TestCase):
    CONTEXT = {
        "errors_per_min_now": 5, "baseline_errors_per_min": 0.0, "errors_since_deploy": 5, "spike_threshold": 5,
        "correlation_window_min": 5, "recent_error_messages": [],
        "deployment": {"version": "v2", "minutes_since_finished": 1.0},
    }

    def test_valid_llm_answer_is_used(self):
        d = _StubLLM('{"action": "Rollback", "confidence": 1.7, "rationale": "spike after deploy"}').decide(self.CONTEXT)
        self.assertEqual((d.action, d.confidence, d.by), ("rollback", 1.0, "llm:stub"))

    def test_untrusted_or_failed_llm_output_falls_back_to_rules(self):
        for reply in ('{"action": "delete prod"}', "not json", OSError("connection refused")):
            d = _StubLLM(reply).decide(self.CONTEXT)
            self.assertEqual(d.action, "rollback")
            self.assertTrue(d.by.startswith("rules (LLM unavailable"))

    def test_base_url_must_be_http(self):
        with self.assertRaises(ValueError):
            OllamaReasoner(model="x", base_url="file:///etc/passwd")


if __name__ == "__main__":
    unittest.main()
