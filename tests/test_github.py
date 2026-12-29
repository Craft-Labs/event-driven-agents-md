import hashlib
import hmac
import tempfile
import unittest
import urllib.error
from pathlib import Path

from triage.github import GitHubAdapter, GitHubIssues, RoutingTickets, verify_signature
from triage.production import ProductionSimulator

SHA_NEW = "b" * 40
SHA_OLD = "a" * 40


class FakeClient:
    repo = "acme/shop"

    def __init__(self, annotation="", title=f"Deploy orders-service · chaos=none · sha={SHA_NEW}"):
        self.annotation = annotation
        self.title = title
        self.posts: list[tuple[str, dict]] = []
        self.issues: list[dict] = []

    def run(self, run_id):
        return {"display_title": self.title}

    def failure_message(self, job_id):
        return self.annotation

    def successful_deploy_titles(self, workflow_file="deploy.yml"):
        return [f"Deploy orders-service · chaos=none · sha={SHA_OLD}"]

    def request(self, method, path, body=None):
        if method == "GET" and path.startswith("/issues"):
            return self.issues
        self.posts.append((path, body))
        if path == "/labels":
            raise urllib.error.HTTPError(path, 422, "exists", {}, None)
        if path == "/issues":
            issue = {"number": len(self.issues) + 1, "html_url": f"https://github.com/acme/shop/issues/{len(self.issues) + 1}", **body}
            self.issues.append(issue)
            return issue
        return {}


def job(name, action, conclusion=None, steps=(), run_name="Deploy orders-service"):
    return {"action": action, "workflow_job": {
        "id": 99, "run_id": 7, "run_attempt": 1, "name": name, "workflow_name": run_name,
        "head_sha": SHA_NEW, "html_url": "https://github.com/acme/shop/actions/runs/7/job/99",
        "conclusion": conclusion, "started_at": "2026-12-29T10:00:00Z", "completed_at": "2026-12-29T10:01:00Z",
        "steps": [{"name": n, "conclusion": c} for n, c in steps],
    }}


class SignatureTests(unittest.TestCase):
    def test_only_correctly_signed_bodies_pass(self):
        body = b'{"a": 1}'
        good = "sha256=" + hmac.new(b"s3cret", body, hashlib.sha256).hexdigest()
        self.assertTrue(verify_signature("s3cret", body, good))
        self.assertFalse(verify_signature("other", body, good))
        self.assertFalse(verify_signature("s3cret", body, None))


class AdapterTests(unittest.TestCase):
    def translate(self, payload, client=None):
        return GitHubAdapter(client or FakeClient()).translate("workflow_job", "d-1234567890", payload)

    def test_deploy_lifecycle(self):
        adapter = GitHubAdapter(FakeClient())
        [started] = adapter.translate("workflow_job", "d-0000000001", job("deploy", "in_progress"))
        self.assertEqual((started.type, started.payload["version"], started.payload["previous_sha"]),
                         ("deployment.started", SHA_NEW[:7], SHA_OLD))
        [finished] = adapter.translate("workflow_job", "d-0000000002", job("deploy", "completed", "success"))
        self.assertEqual(finished.type, "deployment.finished")
        self.assertEqual(adapter.deployed_sha, SHA_NEW)
        self.assertEqual(finished.id, "gh-d-0000000002-0", "the delivery id makes redeliveries idempotent")

    def test_mid_rollout_failure_is_partial(self):
        [e] = self.translate(job("deploy", "completed", "failure", [("Upload release", "success"), ("Roll out to pods", "failure")]),
                             FakeClient(annotation="readiness probe failed on 3/10 updated pods"))
        self.assertEqual((e.type, e.payload["partial"], e.payload["updated"], e.payload["total"]), ("deployment.failed", True, 3, 10))

    def test_failure_before_rollout_is_not_partial(self):
        [e] = self.translate(job("deploy", "completed", "failure", [("Upload release", "failure")]))
        self.assertFalse(e.payload["partial"])

    def test_successful_automatic_rollback(self):
        events = self.translate(job("deploy", "completed", "failure",
                                    [("Health check", "failure"), ("Automatic rollback", "success")]))
        self.assertEqual([e.type for e in events], ["deployment.finished", "deployment.rolled_back"])

    def test_test_failure_and_foreign_workflows(self):
        [e] = self.translate(job("test", "completed", "failure", [("Unit tests", "failure")]))
        self.assertEqual((e.type, e.payload["stage"]), ("pipeline.failed", "tests"))
        other = job("deploy", "completed", "success")
        other["workflow_job"]["workflow_name"] = "Something else"
        self.assertEqual(self.translate(other), [])

    def test_rollback_run_deploys_the_sha_from_the_run_name(self):
        client = FakeClient(title=f"Deploy orders-service · chaos=none · sha={SHA_OLD}")
        [e] = GitHubAdapter(client).translate("workflow_job", "d-0000000003", job("deploy", "in_progress"))
        self.assertEqual(e.payload["sha"], SHA_OLD)

    def test_run_name_in_the_payload_is_used_directly(self):
        payload = job("deploy", "in_progress", run_name=f"Deploy orders-service · chaos=runtime-bug · sha={SHA_NEW}")
        [e] = GitHubAdapter(FakeClient(title="unused")).translate("workflow_job", "d-0000000005", payload)
        self.assertEqual((e.payload["chaos"], e.payload["version"]), ("runtime-bug", SHA_NEW[:7] + "+runtime-bug"))

    def test_same_commit_redeployed_with_chaos_rolls_back_to_the_healthy_release(self):
        adapter = GitHubAdapter(FakeClient(title=f"Deploy orders-service · chaos=none · sha={SHA_NEW}"))
        adapter.translate("workflow_job", "d-0000000006", job("deploy", "completed", "success"))
        payload = job("deploy", "in_progress", run_name=f"Deploy orders-service · chaos=runtime-bug · sha={SHA_NEW}")
        payload["workflow_job"]["run_id"] = 8
        [e] = adapter.translate("workflow_job", "d-0000000007", payload)
        self.assertEqual((e.payload["previous_sha"], e.payload["previous_chaos"]), (SHA_NEW, "none"))


class IssuesTests(unittest.TestCase):
    def test_create_is_idempotent_and_defangs_mentions(self):
        client = FakeClient()
        adapter = GitHubAdapter(client)
        adapter.translate("workflow_job", "d-0000000004", job("deploy", "in_progress"))
        issues = GitHubIssues(client, adapter)
        meta = {"deploy_id": "gh-run-7-1"}
        first = issues.create("orders:gh-run-7-1", "title", "ping @everyone", meta)
        again = GitHubIssues(client, adapter).create("orders:gh-run-7-1", "title", "body", meta)  # fresh cache
        self.assertEqual(first.id, again.id)
        self.assertEqual(len(client.issues), 1)
        body = client.issues[0]["body"]
        self.assertNotIn("@everyone", body)
        self.assertIn(f"-f sha={SHA_OLD}", body)

    def test_routing_keeps_simulated_incidents_off_github(self):
        client = FakeClient()
        router = RoutingTickets(GitHubIssues(client))
        router.create("sim:dep-1", "t", "b", {"deploy_id": "dep-orders-v1.1.0"})
        self.assertEqual(client.issues, [])
        router.create("real:gh-run-7-1", "t", "b", {"deploy_id": "gh-run-7-1"})
        self.assertEqual(len(client.issues), 1)


class ProductionTests(unittest.TestCase):
    def test_runs_the_code_of_the_deployed_commit(self):
        sim = ProductionSimulator(Path(tempfile.gettempdir()), seed=1)
        sim._source = lambda sha: (
            "def handle_order(order):\n"
            "    if order['currency'] == 'GBP':\n"
            "        raise KeyError('GBP')\n"
            "    return {}\n"
        )
        from triage.events import Event
        from triage.simulation import at

        sim.on_event(Event("e", "deployment.finished", at("10:00:00"), "github-actions",
                           {"service": "orders-service", "sha": SHA_NEW, "chaos": "none"}))
        errors = [sim.serve_one() for _ in range(200)]
        failed = [e for e in errors if e]
        self.assertTrue(20 < len(failed) < 80, "only GBP orders (about 20%) should fail")
        self.assertTrue(all("KeyError" in e for e in failed))


if __name__ == "__main__":
    unittest.main()
