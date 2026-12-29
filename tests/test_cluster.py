import unittest
from pathlib import Path

from deploy.release import render
from triage.cluster import ClusterAdapter, parse_release

MANIFEST = (Path(__file__).resolve().parents[1] / "deploy" / "apps" / "orders-service" / "orders-service.yaml").read_text()
SHA = "c" * 40


class ReleaseManifestTests(unittest.TestCase):
    def test_render_rewrites_only_release_lines(self):
        out = render(MANIFEST, SHA, "crashloop", f"ghcr.io/x/y:{SHA}", "https://github.com/x/y/actions/runs/1")
        info = parse_release(out)
        self.assertEqual(info, {"label": f"{SHA[:7]}+crashloop", "sha": SHA, "chaos": "crashloop",
                                "run_url": "https://github.com/x/y/actions/runs/1"})
        self.assertIn('{name: CHAOS, value: "crashloop"} # release: env-chaos', out)
        self.assertEqual(out.count(f"image: ghcr.io/x/y:{SHA} # release: image"), 2)
        changed = [a for a, b in zip(MANIFEST.splitlines(), out.splitlines()) if a != b]
        self.assertTrue(all("# release:" in line for line in changed))


class FakeClusterAdapter(ClusterAdapter):
    def __init__(self, releases):
        super().__init__()
        self._fake = releases

    def release_at(self, revision):
        return self._fake[revision]

    def _previous_release(self, revision, current):
        return self.deployed if self.deployed and self.deployed["label"] != current["label"] else None

    def _pods_problem(self):
        return "orders-service-abc: CrashLoopBackOff (restarts=4)", 1, 4


class ClusterAdapterTests(unittest.TestCase):
    REV1, REV2, REV4 = "1" * 40, "2" * 40, "4" * 40

    def adapter(self):
        return FakeClusterAdapter({
            self.REV1: {"label": "aaaaaaa", "sha": "a" * 40, "chaos": "none", "run_url": "", "commit": self.REV1},
            self.REV2: {"label": "aaaaaaa+crashloop", "sha": "a" * 40, "chaos": "crashloop", "run_url": "https://github.com/r",
                        "commit": self.REV2},
            self.REV4: {"label": "aaaaaaa", "sha": "a" * 40, "chaos": "none", "run_url": "", "commit": self.REV4},
        })

    def test_redeploying_an_old_release_is_a_new_deploy(self):
        a = self.adapter()
        [first] = a.from_argocd({"event": "deployed", "revision": self.REV1})
        a.from_argocd({"event": "deployed", "revision": self.REV2})
        [rollback] = a.from_argocd({"event": "deployed", "revision": self.REV4})
        self.assertNotEqual(first.id, rollback.id)
        self.assertEqual((rollback.payload["version"], rollback.payload["previous_version"]), ("aaaaaaa", "aaaaaaa+crashloop"))

    def test_argo_lifecycle_and_degraded_rollout(self):
        a = self.adapter()
        [started] = a.from_argocd({"event": "sync-running", "revision": self.REV1})
        [done] = a.from_argocd({"event": "deployed", "revision": self.REV1})
        self.assertEqual((started.type, done.type), ("deployment.started", "deployment.finished"))
        [failed] = a.from_argocd({"event": "health-degraded", "revision": self.REV2})
        p = failed.payload
        self.assertEqual((failed.type, p["partial"], p["previous_version"], p["previous_chaos"]),
                         ("deployment.failed", True, "aaaaaaa", "none"))
        self.assertIn("CrashLoopBackOff", p["error"])
        self.assertEqual(a.from_argocd({"event": "deployed", "revision": "not-a-sha"}), [])

    def test_unrelated_repo_commits_are_not_new_deploys(self):
        a = self.adapter()
        a._fake["3" * 40] = a._fake[self.REV1]  # a code commit to main: same release in the manifest
        a.from_argocd({"event": "deployed", "revision": self.REV1})
        self.assertEqual(a.from_argocd({"event": "sync-running", "revision": "3" * 40}), [])
        self.assertEqual(a.from_argocd({"event": "deployed", "revision": "3" * 40}), [])
        [d1] = self.adapter().from_argocd({"event": "health-degraded", "revision": self.REV1})
        [d2] = self.adapter().from_argocd({"event": "health-degraded", "revision": self.REV1})
        self.assertEqual(d1.payload["deploy_id"], d2.payload["deploy_id"])

    def test_alertmanager_firing_and_resolved(self):
        alert = {"status": "firing", "fingerprint": "f00d", "startsAt": "2026-12-29T10:00:00Z",
                 "labels": {"alertname": "OrdersHighErrorRate", "service": "orders-service", "severity": "critical"},
                 "annotations": {"summary": "orders-service 5xx rate above 5%"}}
        [fired] = self.adapter().from_alertmanager({"alerts": [alert]})
        [again] = self.adapter().from_alertmanager({"alerts": [alert]})
        self.assertEqual(fired.type, "alert.fired")
        self.assertEqual(fired.id, again.id, "Alertmanager repeats must dedupe in the store")
        [resolved] = self.adapter().from_alertmanager({"alerts": [{**alert, "status": "resolved"}]})
        self.assertEqual(resolved.type, "alert.resolved")

    def test_fluent_bit_records_become_log_errors(self):
        records = [
            {"level": "error", "service": "orders-service", "release": "aaaaaaa", "currency": "GBP",
             "exception": "KeyError: 'GBP'", "ts": "2026-12-29T10:00:01Z"},
            {"level": "info", "msg": "started"},
        ]
        [e] = self.adapter().from_logs(records)
        self.assertEqual((e.type, e.payload["service"]), ("log.error", "orders-service"))
        self.assertIn("KeyError", e.payload["message"])


if __name__ == "__main__":
    unittest.main()
