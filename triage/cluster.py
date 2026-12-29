"""GitOps mode: a real local Kubernetes cluster feeds the agents.

    python -m triage.cluster up        # install Argo CD, Prometheus, Alertmanager, Fluent Bit and the app
    python -m triage.cluster status
    python -m triage.cluster down      # remove everything this created

`ClusterAdapter` is the anti-corruption layer for the cluster: Argo CD notifications,
Alertmanager alerts and Fluent Bit log records become the same domain events the agents
already use (deployment.*, alert.fired, log.error).
"""
from __future__ import annotations

import argparse
import base64
import hashlib
import json
import logging
import os
import re
import secrets
import shutil
import subprocess
import sys
import threading
import time
from datetime import datetime, timezone
from pathlib import Path
from typing import Any

from .events import Event
from .github import SERVICE, SHA_RE

log = logging.getLogger(__name__)

ROOT = Path(__file__).resolve().parents[1]
MANIFEST = "deploy/apps/orders-service/orders-service.yaml"
CLUSTER_DIR = ROOT / "deploy" / "cluster"
TOKEN_FILE = ROOT / "var" / "cluster-token"
ARGOCD_VERSION = "v2.13.3"
ARGOCD_INSTALL = f"https://raw.githubusercontent.com/argoproj/argo-cd/{ARGOCD_VERSION}/manifests/install.yaml"
RELEASE_WORKFLOW = "release.yml"
GITOPS_CHAOS = ("none", "fail-tests", "runtime-bug", "crashloop")
APP_NS = "orders"


def _ts(value: str | None) -> datetime:
    try:
        return datetime.fromisoformat(str(value).replace("Z", "+00:00")) if value else datetime.now(timezone.utc)
    except ValueError:
        return datetime.now(timezone.utc)


def kubectl(*args: str, stdin: str | None = None, check: bool = True, timeout: float = 120) -> str:
    result = subprocess.run(["kubectl", *args], input=stdin, capture_output=True, text=True, timeout=timeout)
    if check and result.returncode != 0:
        raise RuntimeError(f"kubectl {' '.join(args[:3])}... failed: {result.stderr.strip()}")
    return result.stdout


def cluster_token() -> str:
    """Shared secret the cluster uses to authenticate its webhooks to the agents."""
    if TOKEN_FILE.exists():
        return TOKEN_FILE.read_text(encoding="utf-8").strip()
    TOKEN_FILE.parent.mkdir(parents=True, exist_ok=True)
    token = secrets.token_urlsafe(32)
    TOKEN_FILE.write_text(token, encoding="utf-8")
    return token


# --- release metadata, read from the GitOps manifest at a given commit ---------------

def parse_release(manifest_text: str) -> dict[str, str]:
    def field(name: str) -> str:
        m = re.search(rf'triage/{name}:\s*"([^"]*)"', manifest_text)
        return m.group(1) if m else ""
    return {"label": field("release") or "unknown", "sha": field("sha"), "chaos": field("chaos") or "none",
            "run_url": field("run-url")}


class ClusterAdapter:
    """Argo CD / Alertmanager / Fluent Bit payloads -> domain events."""

    workflow_file = RELEASE_WORKFLOW

    def __init__(self, repo_dir: Path = ROOT, service: str = SERVICE) -> None:
        self.repo_dir = repo_dir
        self.service = service
        self.deployed: dict[str, str] | None = None
        self.deploys: dict[str, dict[str, Any]] = {}  # deploy_id -> run_url, sha, previous_sha, previous_chaos
        self._releases: dict[str, dict[str, str]] = {}
        self._lock = threading.Lock()

    def _git(self, *args: str) -> str:
        return subprocess.run(["git", *args], cwd=self.repo_dir, capture_output=True, text=True, timeout=60, check=True).stdout

    def release_at(self, revision: str) -> dict[str, str]:
        if not SHA_RE.match(revision):
            raise ValueError("invalid revision")
        with self._lock:
            if revision in self._releases:
                return self._releases[revision]
        try:
            text = self._git("show", f"{revision}:{MANIFEST}")
        except subprocess.CalledProcessError:
            self._git("fetch", "--quiet", "origin")
            text = self._git("show", f"{revision}:{MANIFEST}")
        info = parse_release(text)
        # The commit that last wrote the manifest: one per release, even when an old release is redeployed.
        info["commit"] = self._git("log", "-1", "--format=%H", revision, "--", MANIFEST).strip() or revision
        with self._lock:
            self._releases[revision] = info
        return info

    def _previous_release(self, revision: str, current: dict[str, str]) -> dict[str, str] | None:
        if self.deployed and self.deployed["label"] != current["label"]:
            return self.deployed
        try:
            for rev in self._git("log", "-n", "10", "--format=%H", revision, "--", MANIFEST).split()[1:]:
                info = self.release_at(rev)
                if info["sha"] and info["label"] != current["label"]:
                    return info
        except subprocess.CalledProcessError as exc:
            log.warning("could not read release history: %s", exc)
        return None

    def _pods_problem(self) -> tuple[str, int, int]:
        """Why the rollout is unhealthy, and how many pods run the new spec, from the live cluster."""
        try:
            pods = json.loads(kubectl("get", "pods", "-n", APP_NS, "-l", f"app={self.service}", "-o", "json", timeout=20))["items"]
        except (RuntimeError, ValueError, subprocess.SubprocessError):
            return "rollout did not become healthy before the progress deadline", 0, 0
        reasons = []
        for pod in pods:
            for cs in pod.get("status", {}).get("containerStatuses", []):
                waiting = (cs.get("state") or {}).get("waiting") or {}
                if waiting.get("reason"):
                    reasons.append(f"{pod['metadata']['name']}: {waiting['reason']} (restarts={cs.get('restartCount', 0)})")
        ready = sum(1 for p in pods if all(cs.get("ready") for cs in p.get("status", {}).get("containerStatuses", [])))
        return "; ".join(reasons) or "rollout did not become healthy before the progress deadline", len(pods) - ready, len(pods)

    def from_argocd(self, payload: dict[str, Any]) -> list[Event]:
        kind = payload.get("event")
        revision = str(payload.get("revision", ""))
        if kind not in ("sync-running", "deployed", "sync-failed", "health-degraded") or not SHA_RE.match(revision):
            return []
        info = self.release_at(revision)
        if not info["sha"]:
            return []  # bootstrap manifest: nothing has been released yet
        # A deploy is a *release commit*, not any git commit: unrelated commits to main also make Argo CD sync,
        # while redeploying an older release (a rollback) writes a new release commit.
        commit = info.get("commit", revision)
        if kind in ("sync-running", "deployed") and self.deployed and self.deployed.get("commit", "") == commit:
            return []
        release_key = re.sub(r"[^a-z0-9]+", "-", info["label"].lower()) + f"-{commit[:7]}"
        deploy_id = f"argo-{release_key}"
        known = self.deploys.get(deploy_id)
        previous = known["previous"] if known else self._previous_release(revision, info)
        self.deploys[deploy_id] = {
            "run_url": info["run_url"], "sha": info["sha"], "previous": previous,
            "previous_sha": previous["sha"] if previous else None,
            "previous_chaos": previous["chaos"] if previous else "none",
        }
        common = {
            "service": self.service, "deploy_id": deploy_id, "version": info["label"],
            "previous_version": previous["label"] if previous else "unknown",
            "sha": info["sha"], "chaos": info["chaos"], "revision": revision,
            "previous_sha": previous["sha"] if previous else None,
            "previous_chaos": previous["chaos"] if previous else "none",
            "workflow": RELEASE_WORKFLOW, "run_url": info["run_url"], "deployer": "argocd",
        }
        now = datetime.now(timezone.utc)
        eid = f"argo-{kind}-{release_key}"  # Argo may re-send: same release commit, stored once
        if kind == "sync-running":
            return [Event(eid, "deployment.started", now, "argocd", common)]
        if kind == "deployed":
            self.deployed = info
            return [Event(eid, "deployment.finished", now, "argocd", common)]
        if kind == "sync-failed":
            return [Event(eid, "deployment.failed", now, "argocd", {**common, "partial": False, "job": "argocd sync",
                                                                     "step": "apply manifests", "error": "Argo CD could not apply the manifests"})]
        problem, bad, total = self._pods_problem()
        return [Event(eid, "deployment.failed", now, "argocd", {**common, "partial": True, "job": "argocd sync",
                                                                 "step": "rollout health", "error": problem,
                                                                 "updated": bad, "total": total or 3})]

    def from_alertmanager(self, payload: dict[str, Any]) -> list[Event]:
        events = []
        for alert in payload.get("alerts", []):
            labels, annotations = alert.get("labels", {}), alert.get("annotations", {})
            fingerprint = str(alert.get("fingerprint", ""))[:32]
            started = str(alert.get("startsAt", ""))
            base = {"alert_id": f"{labels.get('alertname', 'alert')}-{fingerprint[:8]}",
                    "service": labels.get("service", self.service), "severity": labels.get("severity", "warning"),
                    "title": annotations.get("summary") or labels.get("alertname", "alert"),
                    "description": annotations.get("description", "")}
            # Alertmanager re-sends firing alerts every repeat_interval: same id, stored once.
            if alert.get("status") == "firing":
                events.append(Event(f"am-{fingerprint}-{started}", "alert.fired", _ts(started), "alertmanager", base))
            else:
                events.append(Event(f"am-{fingerprint}-{started}-resolved", "alert.resolved", _ts(alert.get("endsAt")),
                                    "alertmanager", base))
        return events

    def from_logs(self, records: list[dict[str, Any]]) -> list[Event]:
        events = []
        for rec in records:
            if rec.get("level") != "error":
                continue
            digest = hashlib.sha1(json.dumps(rec, sort_keys=True, default=str).encode()).hexdigest()[:16]
            message = rec.get("exception") or rec.get("msg", "error")
            if rec.get("currency"):
                message = f"{message} ({rec['currency']} order on {rec.get('release', '?')})"
            else:
                message = f"{message} (release {rec.get('release', '?')})"
            events.append(Event(f"log-{digest}", "log.error", _ts(rec.get("ts")), "fluent-bit",
                                {"service": rec.get("service", self.service), "message": str(message)[:300],
                                 "release": rec.get("release", "")}))
        return events

    def snapshot(self) -> dict[str, Any]:
        """Live view of the cluster for the UI (not used for decisions)."""
        out: dict[str, Any] = {"argo": None, "pods": []}
        try:
            app = json.loads(kubectl("get", "application", "-n", "argocd", self.service, "-o", "json", timeout=10))
            status = app.get("status", {})
            out["argo"] = {"sync": status.get("sync", {}).get("status"), "health": status.get("health", {}).get("status"),
                           "revision": (status.get("sync", {}).get("revision") or "")[:7],
                           "phase": (status.get("operationState") or {}).get("phase")}
            pods = json.loads(kubectl("get", "pods", "-n", APP_NS, "-l", f"app={self.service}", "-o", "json", timeout=10))
            for pod in pods["items"]:
                env = {e["name"]: e.get("value") for c in pod["spec"]["containers"] for e in c.get("env", [])}
                cs = (pod.get("status", {}).get("containerStatuses") or [{}])[0]
                state = next(iter((cs.get("state") or {"pending": {}}).items()))
                out["pods"].append({"name": pod["metadata"]["name"], "release": env.get("RELEASE", "?"),
                                    "ready": bool(cs.get("ready")), "restarts": cs.get("restartCount", 0),
                                    "state": state[1].get("reason") or state[0]})
        except (RuntimeError, ValueError, KeyError, StopIteration, subprocess.SubprocessError) as exc:
            out["error"] = str(exc)[:200]
        return out


# --- setup CLI ------------------------------------------------------------------------

def _render(path: Path, **values: str) -> str:
    text = path.read_text(encoding="utf-8")
    for key, value in values.items():
        text = text.replace(f"__{key}__", value)
    return text


def _secret(name: str, namespace: str, data: dict[str, str]) -> str:
    return json.dumps({"apiVersion": "v1", "kind": "Secret", "metadata": {"name": name, "namespace": namespace},
                       "type": "Opaque", "stringData": data})


PUBLIC_GITHUB_ISSUERS = ("Sectigo", "DigiCert", "USERTrust")
_CHAIN_PS = r"""
$tcp = [Net.Sockets.TcpClient]::new('github.com', 443)
$ssl = [Net.Security.SslStream]::new($tcp.GetStream(), $false, { $true })
$ssl.AuthenticateAsClient('github.com')
$leaf = [Security.Cryptography.X509Certificates.X509Certificate2]::new($ssl.RemoteCertificate)
$chain = [Security.Cryptography.X509Certificates.X509Chain]::new()
[void]$chain.Build($leaf)
$certs = @($chain.ChainElements | ForEach-Object { $_.Certificate })
if ($certs.Count -lt 2) {
  # Windows PowerShell 5.1 may only return the leaf: walk the issuers through the OS trust store instead.
  $store = Get-ChildItem Cert:\LocalMachine\Root, Cert:\LocalMachine\CA, Cert:\CurrentUser\Root, Cert:\CurrentUser\CA
  $issuer = $leaf.Issuer
  $certs = @($leaf)
  for ($i = 0; $i -lt 6; $i++) {
    $ca = $store | Where-Object { $_.Subject -eq $issuer } | Select-Object -First 1
    if (-not $ca) { break }
    $certs += $ca
    if ($ca.Issuer -eq $ca.Subject) { break }
    $issuer = $ca.Issuer
  }
}
$certs | ForEach-Object { $_.Issuer + '|' + [Convert]::ToBase64String($_.RawData) }
"""


def corporate_ca_bundle() -> tuple[str, str] | None:
    """If a corporate proxy re-signs github.com (TLS inspection), return (issuer, PEM chain) from the OS
    trust store so Argo CD can reach GitHub. Windows only; returns None when GitHub's real CA is seen."""
    if os.name != "nt":
        return None
    shell = shutil.which("pwsh") or "powershell"
    try:
        out = subprocess.run([shell, "-NoProfile", "-Command", _CHAIN_PS], capture_output=True,
                             text=True, timeout=30, check=True).stdout
    except (subprocess.SubprocessError, OSError):
        return None
    elements = [line.split("|", 1) for line in out.splitlines() if "|" in line]
    if not elements or any(name in elements[0][0] for name in PUBLIC_GITHUB_ISSUERS):
        return None
    pems = []
    for _, b64 in elements[1:]:  # skip the leaf: trust the CAs, not the intercepted certificate
        body = "\n".join(b64[i:i + 64] for i in range(0, len(b64), 64))
        base64.b64decode(b64)  # validate before shipping it to the cluster
        pems.append(f"-----BEGIN CERTIFICATE-----\n{body}\n-----END CERTIFICATE-----")
    return elements[0][0], "\n".join(pems)


def up(repo: str, port: int) -> None:
    token = cluster_token()
    agent_host = "host.docker.internal"
    agent_url = f"http://{agent_host}:{port}"
    step = lambda msg: print(f"\u2192 {msg}", flush=True)  # noqa: E731

    step(f"Kubernetes context: {kubectl('config', 'current-context').strip()}")
    for ns in ("argocd", "monitoring", APP_NS):
        kubectl("create", "namespace", ns, check=False)
    step(f"Installing Argo CD {ARGOCD_VERSION} (server-side apply)")
    kubectl("apply", "--server-side", "--force-conflicts", "-n", "argocd", "-f", ARGOCD_INSTALL, timeout=300)
    kubectl("-n", "argocd", "scale", "deployment", "argocd-dex-server", "--replicas=0")  # no SSO needed locally
    kubectl("wait", "--for=condition=established", "crd/applications.argoproj.io", "--timeout=120s")

    corporate = corporate_ca_bundle()
    if corporate:
        issuer, bundle = corporate
        step(f"TLS inspection detected (github.com issued by '{issuer.split(',')[0]}'): "
             "trusting that CA in Argo CD for github.com only (local cluster, never in git)")
        kubectl("apply", "-f", "-", stdin=json.dumps({
            "apiVersion": "v1", "kind": "ConfigMap",
            "metadata": {"name": "argocd-tls-certs-cm", "namespace": "argocd",
                         "labels": {"app.kubernetes.io/name": "argocd-tls-certs-cm", "app.kubernetes.io/part-of": "argocd"}},
            "data": {"github.com": bundle},
        }))
        kubectl("-n", "argocd", "rollout", "restart", "deployment", "argocd-repo-server")

    step("Storing the webhook token as Kubernetes secrets (never in git)")
    kubectl("apply", "-f", "-", stdin=_secret("triage-token", "monitoring", {"token": token}))
    kubectl("-n", "argocd", "patch", "secret", "argocd-notifications-secret", "--type", "merge",
            "-p", json.dumps({"stringData": {"triage-token": token}}))

    step("Installing Prometheus, Alertmanager and Fluent Bit")
    kubectl("apply", "--server-side", "--force-conflicts", "-f", "-",
            stdin=_render(CLUSTER_DIR / "monitoring.yaml", AGENT_URL=agent_url, AGENT_HOST=agent_host, AGENT_PORT=str(port)))
    step(f"Configuring Argo CD to deploy {repo} (GitOps pull) and notify the agents")
    kubectl("apply", "--server-side", "--force-conflicts", "-f", "-",
            stdin=_render(CLUSTER_DIR / "argocd.yaml", REPO_URL=f"https://github.com/{repo}.git", AGENT_URL=agent_url))
    kubectl("-n", "argocd", "rollout", "restart", "deployment", "argocd-notifications-controller")

    step("Waiting for the platform to be ready")
    for ns, kind, name in (("argocd", "statefulset", "argocd-application-controller"), ("argocd", "deployment", "argocd-repo-server"),
                           ("monitoring", "deployment", "prometheus"), ("monitoring", "deployment", "alertmanager")):
        kubectl("-n", ns, "rollout", "status", f"{kind}/{name}", "--timeout=300s", timeout=320)
    print("\n\u2713 Cluster ready. Start the agents with:\n"
          f"  python -m triage.web --github {repo} --gitops --port {port}\n"
          "Prometheus: kubectl -n monitoring port-forward svc/prometheus 9090\n"
          "Argo CD UI: kubectl -n argocd port-forward svc/argocd-server 8443:443  (user admin, password:\n"
          "  kubectl -n argocd get secret argocd-initial-admin-secret -o jsonpath='{.data.password}' | base64 -d)")


def registry_login(username: str) -> None:
    """Let the cluster pull private GHCR images with a read-only token typed at a hidden prompt.
    The token only lives in a Kubernetes Secret in the app namespace: never in git or on disk."""
    import getpass

    print("Create a classic token with ONLY the 'read:packages' scope (and an expiry):\n"
          "  https://github.com/settings/tokens/new?scopes=read:packages&description=triage-ghcr-pull")
    token = getpass.getpass(f"Paste the token for {username} (input hidden): ").strip()
    if not re.fullmatch(r"gh[pousr]_[A-Za-z0-9]{20,}", token):
        raise RuntimeError("that does not look like a GitHub token")
    auth = base64.b64encode(f"{username}:{token}".encode()).decode()
    docker_config = json.dumps({"auths": {"ghcr.io": {"username": username, "auth": auth}}})
    kubectl("create", "namespace", APP_NS, check=False)
    kubectl("apply", "-f", "-", stdin=json.dumps({
        "apiVersion": "v1", "kind": "Secret", "type": "kubernetes.io/dockerconfigjson",
        "metadata": {"name": "ghcr-pull", "namespace": APP_NS},
        "data": {".dockerconfigjson": base64.b64encode(docker_config.encode()).decode()},
    }))
    # The default service account is not part of the GitOps manifests, so Argo CD leaves this patch alone.
    kubectl("-n", APP_NS, "patch", "serviceaccount", "default", "-p", json.dumps({"imagePullSecrets": [{"name": "ghcr-pull"}]}))
    kubectl("-n", APP_NS, "delete", "pods", "--all", "--wait=false", check=False)  # new pods pick up the secret
    print(f"\u2713 Pull secret stored in namespace '{APP_NS}'. Pods are being recreated.")


def down() -> None:
    kubectl("delete", "application", "-n", "argocd", SERVICE, "--ignore-not-found", check=False)
    for ns in (APP_NS, "monitoring", "argocd"):
        print(f"\u2192 deleting namespace {ns}")
        kubectl("delete", "namespace", ns, "--ignore-not-found", "--wait=false", check=False)
    kubectl("delete", "clusterrole,clusterrolebinding", "triage-prometheus", "--ignore-not-found", check=False)


def status() -> None:
    snap = ClusterAdapter().snapshot()
    print(json.dumps(snap, indent=2))


def main(argv: list[str] | None = None) -> None:
    if hasattr(sys.stdout, "reconfigure"):
        sys.stdout.reconfigure(encoding="utf-8", errors="replace")  # cp1252 consoles can't print the arrows
    ap = argparse.ArgumentParser(prog="python -m triage.cluster")
    sub = ap.add_subparsers(dest="cmd", required=True)
    p_up = sub.add_parser("up", help="install the local GitOps platform")
    p_up.add_argument("--repo", default="Craft-Labs/event-driven-agents-md")
    p_up.add_argument("--port", type=int, default=8765, help="port the agents (triage.web) listen on")
    sub.add_parser("down", help="remove everything `up` created")
    sub.add_parser("status", help="Argo CD + pods summary")
    p_login = sub.add_parser("registry-login", help="let the cluster pull private GHCR images (read-only token)")
    p_login.add_argument("--user", default="martindiego92", help="GitHub username that owns the token")
    args = ap.parse_args(argv)
    try:
        if args.cmd == "up":
            up(args.repo, args.port)
        elif args.cmd == "down":
            down()
        elif args.cmd == "registry-login":
            registry_login(args.user)
        else:
            status()
    except (RuntimeError, subprocess.SubprocessError) as exc:
        sys.exit(f"\u2717 {exc}")


if __name__ == "__main__":
    main()
