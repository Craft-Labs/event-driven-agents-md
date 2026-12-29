"""Live mode: real GitHub Actions webhooks in, real GitHub Issues out.

- `GitHubAdapter` is an anti-corruption layer: it turns `workflow_job` webhook payloads
  into the domain events the agents already understand (deployment.*, pipeline.failed).
- `GitHubIssues` is a ticket system backed by GitHub Issues (idempotent via a hidden marker).
- `RoutingTickets` sends incidents from real GitHub deploys to Issues and keeps the
  simulated scenarios on the fake ticket system, so demos never spam the repo.
"""
from __future__ import annotations

import hashlib
import hmac
import json
import logging
import re
import subprocess
import threading
import urllib.error
import urllib.request
from datetime import datetime, timedelta, timezone
from typing import Any

from .events import Event
from .externals import FakeTicketSystem, Ticket, TicketSystemError

log = logging.getLogger(__name__)

API = "https://api.github.com"
REPO_RE = re.compile(r"^[A-Za-z0-9_.-]+/[A-Za-z0-9_.-]+$")
SHA_RE = re.compile(r"^[0-9a-f]{7,40}$")
DELIVERY_RE = re.compile(r"^[0-9a-fA-F-]{8,64}$")

# Contract with .github/workflows/deploy.yml
WORKFLOW_FILE = "deploy.yml"
WORKFLOW_NAME = "Deploy orders-service"
TEST_JOB, DEPLOY_JOB = "test", "deploy"
PARTIAL_STEPS = {"Roll out to pods", "Verify rollout", "Health check"}  # pods already run the new code
ROLLBACK_STEP = "Automatic rollback"
CHAOS_OPTIONS = ("none", "fail-tests", "fail-before-rollout", "fail-mid-rollout", "failed-health-check", "runtime-bug")
SERVICE = "orders-service"


def gh_token() -> str:
    """Token of the active `gh` account. Never logged or sent anywhere but api.github.com."""
    out = subprocess.run(["gh", "auth", "token"], capture_output=True, text=True, timeout=15, check=True)
    return out.stdout.strip()


def verify_signature(secret: str, body: bytes, header: str | None) -> bool:
    if not header or not header.startswith("sha256="):
        return False
    expected = "sha256=" + hmac.new(secret.encode(), body, hashlib.sha256).hexdigest()
    return hmac.compare_digest(expected, header)


def _ts(value: str | None) -> datetime:
    if value:
        return datetime.fromisoformat(value.replace("Z", "+00:00"))
    return datetime.now(timezone.utc)


def _defang(text: str) -> str:
    """Model/agent text goes into a public issue: don't let it @mention people or teams."""
    return text.replace("@", "@\u200b")


class GitHubClient:
    def __init__(self, repo: str, token: str, timeout: float = 15.0) -> None:
        if not REPO_RE.match(repo):
            raise ValueError("repo must look like owner/name")
        self.repo = repo
        self._token = token
        self.timeout = timeout

    def request(self, method: str, path: str, body: dict[str, Any] | None = None) -> Any:
        data = json.dumps(body).encode() if body is not None else None
        headers = {
            "Authorization": f"Bearer {self._token}",
            "Accept": "application/vnd.github+json",
            "X-GitHub-Api-Version": "2022-11-28",
            "User-Agent": "reactive-incident-triage",
        }
        if data is not None:
            headers["Content-Type"] = "application/json"
        req = urllib.request.Request(f"{API}/repos/{self.repo}{path}", data=data, method=method, headers=headers)
        with urllib.request.urlopen(req, timeout=self.timeout) as resp:
            raw = resp.read()
        return json.loads(raw) if raw else None

    def run(self, run_id: int) -> dict[str, Any]:
        return self.request("GET", f"/actions/runs/{int(run_id)}")

    def failure_message(self, job_id: int) -> str:
        """The `::error::` annotation the failing step printed, if any."""
        try:
            annotations = self.request("GET", f"/check-runs/{int(job_id)}/annotations") or []
        except (OSError, ValueError) as exc:
            log.warning("could not read annotations for job %s: %s", job_id, exc)
            return ""
        for a in annotations:
            msg = a.get("message", "")
            if a.get("annotation_level") == "failure" and not msg.startswith("Process completed with exit code"):
                return msg
        return ""

    def successful_deploy_titles(self, workflow_file: str = WORKFLOW_FILE) -> list[str]:
        data = self.request("GET", f"/actions/workflows/{workflow_file}/runs?status=success&per_page=20")
        return [r.get("display_title", "") for r in data.get("workflow_runs", [])]

    def dispatch(self, chaos: str, sha: str = "", ref: str = "main", workflow_file: str = WORKFLOW_FILE) -> None:
        self.request("POST", f"/actions/workflows/{workflow_file}/dispatches",
                     {"ref": ref, "inputs": {"chaos": chaos, "sha": sha}})


class GitHubAdapter:
    """Translates GitHub webhook payloads into domain events. Also remembers which commit
    is deployed, so incidents can name the exact commit to roll back to.

    In GitOps mode GitHub Actions only *publishes* releases (Argo CD deploys them), so the
    release job becomes `release.published` instead of deployment.* events."""

    def __init__(self, client: GitHubClient, service: str = SERVICE, gitops: bool = False) -> None:
        self.client = client
        self.service = service
        self.gitops = gitops
        self.workflow_name = "Release orders-service" if gitops else WORKFLOW_NAME
        self.workflow_file = "release.yml" if gitops else WORKFLOW_FILE
        self.deploy_job = "release" if gitops else DEPLOY_JOB
        self.deployed: tuple[str, str] | None = None  # (commit, chaos) currently serving
        self.deploys: dict[str, dict[str, Any]] = {}  # deploy_id -> run_url, sha, previous_sha, previous_chaos, chaos
        self._runs: dict[int, dict[str, str]] = {}
        self._lock = threading.Lock()

    @property
    def deployed_sha(self) -> str | None:
        return self.deployed[0] if self.deployed else None

    def run_info(self, run_id: int, head_sha: str) -> dict[str, str]:
        with self._lock:
            if run_id in self._runs:
                return self._runs[run_id]
        try:
            title = self.client.run(run_id).get("display_title", "")
        except (OSError, ValueError) as exc:
            log.warning("could not read run %s: %s", run_id, exc)
            title = ""
        info = self._parse_title(title, head_sha)
        with self._lock:
            self._runs[run_id] = info
        return info

    @staticmethod
    def _parse_title(title: str, head_sha: str) -> dict[str, str]:
        chaos = re.search(r"chaos=([a-z-]+)", title)
        sha = re.search(r"sha=([0-9a-f]{7,40})", title)
        return {"chaos": chaos.group(1) if chaos else "none", "sha": sha.group(1) if sha else head_sha}

    @staticmethod
    def label(sha: str, chaos: str) -> str:
        """Release label: the commit, plus the chaos flag when one was injected."""
        return sha[:7] if chaos == "none" else f"{sha[:7]}+{chaos}"

    def _previous(self, sha: str, chaos: str) -> tuple[str, str] | None:
        """The release that served before this one: a (commit, chaos) pair, so redeploying
        the same commit with chaos still has something healthy to roll back to."""
        if self.deployed and self.deployed != (sha, chaos):
            return self.deployed
        try:
            for title in self.client.successful_deploy_titles(self.workflow_file):
                found = self._parse_title(title, "")
                if found["sha"] and (found["sha"], found["chaos"]) != (sha, chaos):
                    return found["sha"], found["chaos"]
        except (OSError, ValueError) as exc:
            log.warning("could not list previous deploys: %s", exc)
        return None

    def translate(self, event_name: str, delivery: str, payload: dict[str, Any]) -> list[Event]:
        if event_name != "workflow_job":
            return []
        job = payload.get("workflow_job") or {}
        action = payload.get("action")
        # GitHub puts the run-name here ("Deploy orders-service · chaos=… · sha=…"), not the bare workflow name.
        run_name = job.get("workflow_name") or ""
        if not run_name.startswith(self.workflow_name) or job.get("name") not in (TEST_JOB, self.deploy_job):
            return []
        if action not in ("in_progress", "completed"):
            return []

        run_id = int(job["run_id"])
        if "chaos=" in run_name:
            info = self._parse_title(run_name, job.get("head_sha", ""))
        else:
            info = self.run_info(run_id, job.get("head_sha", ""))
        sha, chaos = info["sha"], info["chaos"]
        deploy_id = f"gh-run-{run_id}-{job.get('run_attempt', 1)}"
        known = self.deploys.get(deploy_id)
        previous = (known["previous_sha"], known["previous_chaos"]) if known and known["previous_sha"] else self._previous(sha, chaos)
        previous_sha, previous_chaos = previous if previous else (None, "none")
        self.deploys[deploy_id] = {"run_url": job.get("html_url", ""), "sha": sha, "chaos": chaos,
                                   "previous_sha": previous_sha, "previous_chaos": previous_chaos}
        common = {
            "service": self.service, "deploy_id": deploy_id,
            "version": self.label(sha, chaos),
            "previous_version": self.label(previous_sha, previous_chaos) if previous_sha else "unknown",
            "sha": sha, "previous_sha": previous_sha, "previous_chaos": previous_chaos, "chaos": chaos,
            "workflow": self.workflow_file, "run_id": run_id, "run_url": job.get("html_url", ""),
        }

        def event(i: int, type: str, ts: datetime, **extra: Any) -> Event:
            # The delivery GUID is stable across webhook redeliveries: free idempotency.
            return Event(f"gh-{delivery}-{i}", type, ts, "github-actions", {**common, **extra})

        steps = job.get("steps") or []
        failed_step = next((s["name"] for s in steps if s.get("conclusion") == "failure"), "")
        if job["name"] == TEST_JOB:
            if action == "completed" and job.get("conclusion") == "failure":
                error = self.client.failure_message(job["id"]) or f"step '{failed_step}' failed"
                return [event(0, "pipeline.failed", _ts(job.get("completed_at")), stage="tests", job=TEST_JOB,
                              step=failed_step or "Unit tests", error=error)]
            return []

        if self.gitops:
            if action != "completed":
                return []
            ended = _ts(job.get("completed_at"))
            if job.get("conclusion") == "success":
                return [event(0, "release.published", ended)]
            if job.get("conclusion") == "failure":
                error = self.client.failure_message(job["id"]) or f"step '{failed_step}' failed"
                return [event(0, "pipeline.failed", ended, stage="release", job=self.deploy_job, step=failed_step, error=error)]
            return []

        if action == "in_progress":
            return [event(0, "deployment.started", _ts(job.get("started_at")))]
        conclusion = job.get("conclusion")
        ended = _ts(job.get("completed_at"))
        if conclusion == "success":
            self.deployed = (sha, chaos)
            return [event(0, "deployment.finished", ended)]
        if conclusion != "failure":
            return []  # cancelled / skipped: nothing reached production
        error = self.client.failure_message(job["id"]) or f"step '{failed_step}' failed"
        if any(s["name"] == ROLLBACK_STEP and s.get("conclusion") == "success" for s in steps):
            return [
                event(0, "deployment.finished", ended - timedelta(seconds=1)),
                event(1, "deployment.rolled_back", ended, reason=error),
            ]
        partial = failed_step in PARTIAL_STEPS
        updated = re.search(r"(\d+)/(\d+)", error)
        return [event(0, "deployment.failed", ended, partial=partial, job=DEPLOY_JOB, step=failed_step, error=error,
                      updated=int(updated.group(1)) if updated else 0, total=int(updated.group(2)) if updated else 10)]


class GitHubIssues:
    """Ticket system backed by GitHub Issues."""

    LABELS = {
        "incident": ("d73a4a", "Opened by the reactive triage agent"),
        "rollback-suggested": ("fbca04", "The agent suggests rolling back the release"),
        "needs-human": ("b60205", "Automation could not finish: a person must act"),
    }

    def __init__(self, client: GitHubClient, adapter: Any = None) -> None:
        self.client = client
        self.adapter = adapter
        self.tickets: dict[str, Ticket] = {}
        self._by_key: dict[str, str] = {}
        self.create_calls = 0
        self.down = False
        self._labels_ready = False

    def _ensure_labels(self) -> None:
        if self._labels_ready:
            return
        for name, (color, description) in self.LABELS.items():
            try:
                self.client.request("POST", "/labels", {"name": name, "color": color, "description": description})
            except urllib.error.HTTPError as exc:
                if exc.code != 422:  # 422 = already exists
                    raise
        self._labels_ready = True

    def _find(self, marker: str) -> dict[str, Any] | None:
        for issue in self.client.request("GET", "/issues?labels=incident&state=all&per_page=50") or []:
            if marker in (issue.get("body") or ""):
                return issue
        return None

    def _body(self, body: str, meta: dict[str, Any]) -> str:
        lines = ["## Incident opened by the reactive triage agent", "", "> " + _defang(body)]
        deploy = self.adapter.deploys.get(meta.get("deploy_id", "")) if self.adapter else None
        if deploy:
            lines += ["", f"- **Pipeline run:** {deploy['run_url']}", f"- **Deployed commit:** `{deploy['sha']}`"]
            lines += self._change_lines(deploy["sha"])
            if deploy.get("previous_sha"):
                chaos = deploy.get("previous_chaos", "none")
                cmd = f"gh workflow run {getattr(self.adapter, 'workflow_file', WORKFLOW_FILE)} -R {self.client.repo} -f sha={deploy['previous_sha']}"
                if chaos != "none":
                    cmd += f" -f chaos={chaos}"
                lines += [
                    "", "### Suggested rollback",
                    "Redeploy the previous release (the agent only suggests; a human decides):", "",
                    "```sh", cmd, "```",
                ]
        return "\n".join(lines)

    def _change_lines(self, sha: str) -> list[str]:
        """The pull request that brought this commit to main, so on-call knows which change to look at."""
        if not SHA_RE.match(sha or ""):
            return []
        try:
            pulls = self.client.request("GET", f"/commits/{sha}/pulls") or []
            merged = [p for p in pulls if p.get("merged_at")]
            if not merged:
                return []
            pr = merged[0]
            files = self.client.request("GET", f"/pulls/{int(pr['number'])}/files?per_page=20") or []
        except (OSError, ValueError) as exc:
            log.warning("could not find the pull request of %s: %s", sha, exc)
            return []
        author = (pr.get("user") or {}).get("login", "?")
        lines = [f"- **Introduced by:** #{int(pr['number'])} {_defang(pr.get('title', ''))} (author: {_defang(author)})"]
        if files:
            lines.append("- **Changed files:** " + ", ".join(f"`{f['filename']}`" for f in files[:10]))
        return lines

    def create(self, idempotency_key: str, title: str, body: str, meta: dict[str, Any] | None = None) -> Ticket:
        self.create_calls += 1
        if self.down:
            raise TicketSystemError("503 GitHub Issues unavailable (simulated outage)")
        if idempotency_key in self._by_key:
            return self.tickets[self._by_key[idempotency_key]]
        marker = f"<!-- incident-key: {idempotency_key} -->"
        try:
            self._ensure_labels()
            issue = self._find(marker) or self.client.request("POST", "/issues", {
                "title": _defang(title),
                "body": self._body(body, meta or {}) + "\n\n" + marker,
                "labels": ["incident", "rollback-suggested"],
            })
        except (OSError, ValueError) as exc:
            raise TicketSystemError(f"GitHub Issues API error: {exc}") from exc
        ticket = Ticket(f"#{issue['number']}", idempotency_key, title, body, url=issue.get("html_url", ""))
        self.tickets[ticket.id] = ticket
        self._by_key[idempotency_key] = ticket.id
        return ticket

    def flag(self, ticket_id: str, reason: str) -> Ticket:
        ticket = self.tickets[ticket_id]
        if ticket.status != "flagged":
            number = int(ticket_id.lstrip("#"))
            try:
                self.client.request("POST", f"/issues/{number}/comments",
                                    {"body": f"\u26A0\uFE0F **Needs a human.** {_defang(reason)}"})
                self.client.request("POST", f"/issues/{number}/labels", {"labels": ["needs-human"]})
            except (OSError, ValueError) as exc:
                log.warning("could not flag issue %s on GitHub: %s", ticket_id, exc)
            ticket.status = "flagged"
            ticket.notes.append(reason)
        return ticket

    def close(self, ticket_id: str, reason: str) -> Ticket:
        ticket = self.tickets[ticket_id]
        if ticket.status != "closed":
            number = int(ticket_id.lstrip("#"))
            try:
                self.client.request("POST", f"/issues/{number}/comments", {"body": f"\u2705 {_defang(reason)}"})
                self.client.request("PATCH", f"/issues/{number}", {"state": "closed", "state_reason": "completed"})
            except (OSError, ValueError) as exc:
                log.warning("could not close issue %s on GitHub: %s", ticket_id, exc)
            ticket.status = "closed"
            ticket.notes.append(reason)
        return ticket

    def reopen(self, ticket_id: str, reason: str) -> Ticket:
        ticket = self.tickets[ticket_id]
        if ticket.status != "needs-human":
            number = int(ticket_id.lstrip("#"))
            try:
                self.client.request("PATCH", f"/issues/{number}", {"state": "open"})
                self.client.request("POST", f"/issues/{number}/comments",
                                    {"body": f"\U0001F501 **Reopened: the recovery did not fix it.** {_defang(reason)}"})
                self.client.request("POST", f"/issues/{number}/labels", {"labels": ["needs-human"]})
            except (OSError, ValueError) as exc:
                log.warning("could not reopen issue %s on GitHub: %s", ticket_id, exc)
            ticket.status = "needs-human"
            ticket.notes.append(reason)
        return ticket


class RoutingTickets:
    """Real GitHub deploys -> GitHub Issues; simulated scenarios -> the fake ticket system."""

    def __init__(self, github: GitHubIssues, fake: FakeTicketSystem | None = None) -> None:
        self.github = github
        self.fake = fake or FakeTicketSystem()

    @property
    def tickets(self) -> dict[str, Ticket]:
        return {**self.fake.tickets, **self.github.tickets}

    @property
    def create_calls(self) -> int:
        return self.fake.create_calls + self.github.create_calls

    @property
    def down(self) -> bool:
        return self.fake.down

    @down.setter
    def down(self, value: bool) -> None:
        self.fake.down = self.github.down = value

    def _real(self, meta: dict[str, Any] | None) -> bool:
        return bool(meta and str(meta.get("deploy_id", "")).startswith(("gh-run-", "argo-")))

    def create(self, idempotency_key: str, title: str, body: str, meta: dict[str, Any] | None = None) -> Ticket:
        target = self.github if self._real(meta) else self.fake
        return target.create(idempotency_key, title, body, meta)

    def flag(self, ticket_id: str, reason: str) -> Ticket:
        return (self.github if ticket_id.startswith("#") else self.fake).flag(ticket_id, reason)

    def close(self, ticket_id: str, reason: str) -> Ticket:
        return (self.github if ticket_id.startswith("#") else self.fake).close(ticket_id, reason)

    def reopen(self, ticket_id: str, reason: str) -> Ticket:
        return (self.github if ticket_id.startswith("#") else self.fake).reopen(ticket_id, reason)
