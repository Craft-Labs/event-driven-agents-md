"""Decision makers for the triage agent: deterministic heuristics or an LLM.

Both receive the same structured context built from the agent's event-sourced
world model - the model reasons over a window of recent events, not a user query.
"""
from __future__ import annotations

import json
import logging
import os
import urllib.request
from dataclasses import dataclass, replace
from typing import Any, Protocol

log = logging.getLogger(__name__)

ACTIONS = ("rollback", "investigate", "wait")


@dataclass(frozen=True)
class Decision:
    action: str  # one of ACTIONS
    confidence: float
    rationale: str
    by: str = "rules"  # who actually decided, e.g. "rules" or "llm:qwen2.5"


class Reasoner(Protocol):
    name: str
    remote: bool  # True if decide() does network I/O and should run off the event loop

    def decide(self, context: dict[str, Any]) -> Decision: ...


class HeuristicReasoner:
    """Temporal rules: compare the post-deploy spike with the pre-deploy baseline."""

    name = "heuristic"
    remote = False

    def __init__(self, ratio_threshold: float = 3.0, min_baseline_per_min: float = 0.5) -> None:
        self.ratio_threshold = ratio_threshold
        self.min_baseline = min_baseline_per_min

    def decide(self, context: dict[str, Any]) -> Decision:
        rate = context["errors_per_min_now"]
        baseline = context["baseline_errors_per_min"]
        deploy = context["deployment"]
        if deploy is None:
            return Decision(
                "investigate",
                0.6,
                f"Spike of {rate}/min with no deployment in the last "
                f"{context['correlation_window_min']} min; not deploy-related.",
            )
        ratio = rate / max(baseline, self.min_baseline)
        if ratio < self.ratio_threshold:
            return Decision(
                "investigate",
                0.7,
                f"Errors were already elevated before {deploy['version']} "
                f"({baseline:.1f}/min baseline vs {rate}/min now); deploy is unlikely root cause.",
            )
        if context["errors_since_deploy"] < context["spike_threshold"]:
            return Decision(
                "wait",
                0.4,
                f"Only {context['errors_since_deploy']} errors since deploy; waiting for more evidence.",
            )
        return Decision(
            "rollback",
            round(min(0.95, 0.5 + 0.04 * ratio), 2),
            f"{rate} errors/min ({ratio:.0f}x baseline) {deploy['minutes_since_finished']} min "
            f"after {deploy['version']} finished deploying.",
        )


class _ChatReasoner:
    """Shared logic for LLM reasoners. The model's output is untrusted: it is parsed, validated
    against an allow-list and clamped. Any failure falls back to the heuristics so the stream never stalls."""

    remote = True
    SYSTEM_PROMPT = (
        "You are the decision step of an SRE incident-triage agent in an event-driven pipeline. "
        "You get a JSON snapshot for ONE service, built from sliding windows over recent events:\n"
        "- errors_per_min_now: errors in the last 60 s\n"
        "- baseline_errors_per_min: error rate in the 5 minutes BEFORE the deployment started "
        "(or before the spike when there is no deployment)\n"
        "- ratio_vs_baseline: errors_per_min_now / baseline (baseline floored at 0.5). "
        "Below 3 means the error rate did NOT really change.\n"
        "- deployment: the deployment that finished within the last correlation_window_min minutes, or null\n"
        "- errors_since_deploy: errors since that deployment finished\n"
        "- recent_error_messages: the latest log lines\n\n"
        "Choose exactly one action:\n"
        '- "rollback": a deployment exists AND ratio_vs_baseline is 3 or more AND there are at least '
        "spike_threshold errors since the deploy. Error messages that point at new code make this stronger.\n"
        '- "investigate": the spike is real but the deployment is not the likely cause: no deployment, '
        "or ratio_vs_baseline below 3 (it was already failing before). Never roll back a release "
        "that did not change the error rate.\n"
        '- "wait": a deployment exists but there is not enough evidence yet '
        "(fewer than spike_threshold errors since the deploy). More events will arrive.\n\n"
        'Reply with JSON only: {"action": "rollback|investigate|wait", "confidence": 0.0-1.0, '
        '"rationale": "one or two short sentences that cite the numbers"}'
    )

    def __init__(self, model: str, base_url: str, timeout: float, fallback: Reasoner | None) -> None:
        if not base_url.startswith(("http://", "https://")):
            raise ValueError("base_url must be an http(s) URL")
        self.model = model
        self.base_url = base_url.rstrip("/")
        self.timeout = timeout
        self.fallback = fallback or HeuristicReasoner()

    def _post(self, path: str, body: dict[str, Any], headers: dict[str, str] | None = None) -> Any:
        request = urllib.request.Request(
            f"{self.base_url}{path}",
            data=json.dumps(body).encode(),
            headers={"Content-Type": "application/json", **(headers or {})},
            method="POST",
        )
        with urllib.request.urlopen(request, timeout=self.timeout) as resp:
            return json.load(resp)

    def _chat(self, system: str, user: str) -> str:
        raise NotImplementedError

    def decide(self, context: dict[str, Any]) -> Decision:
        try:
            raw = json.loads(self._chat(self.SYSTEM_PROMPT, json.dumps(context)))
            action = str(raw.get("action", "")).strip().lower()
            if action not in ACTIONS:
                raise ValueError(f"unexpected action {action!r}")
            confidence = min(1.0, max(0.0, float(raw.get("confidence", 0.5))))
            rationale = str(raw.get("rationale", "")).strip()[:500] or "(no rationale given)"
            return Decision(action, round(confidence, 2), rationale, by=f"llm:{self.model}")
        except (OSError, KeyError, IndexError, TypeError, ValueError, AttributeError) as exc:
            log.warning("%s reasoner failed (%s); falling back to heuristics", self.name, exc)
            d = self.fallback.decide(context)
            return replace(d, by=f"rules (LLM unavailable: {type(exc).__name__})")


class LLMReasoner(_ChatReasoner):
    """Any OpenAI-compatible chat-completions API (OpenAI, Azure OpenAI proxies, vLLM...)."""

    name = "llm"

    def __init__(
        self,
        api_key: str,
        model: str,
        base_url: str = "https://api.openai.com/v1",
        timeout: float = 20.0,
        fallback: Reasoner | None = None,
    ) -> None:
        super().__init__(model, base_url, timeout, fallback)
        self._api_key = api_key

    @classmethod
    def from_env(cls) -> LLMReasoner | None:
        key = os.environ.get("OPENAI_API_KEY")
        if not key:
            return None
        return cls(
            api_key=key,
            model=os.environ.get("TRIAGE_LLM_MODEL", "gpt-4o-mini"),
            base_url=os.environ.get("OPENAI_BASE_URL", "https://api.openai.com/v1"),
        )

    def _chat(self, system: str, user: str) -> str:
        body = {
            "model": self.model,
            "temperature": 0,
            "response_format": {"type": "json_object"},
            "messages": [{"role": "system", "content": system}, {"role": "user", "content": user}],
        }
        data = self._post("/chat/completions", body, {"Authorization": f"Bearer {self._api_key}"})
        return data["choices"][0]["message"]["content"]


class OllamaReasoner(_ChatReasoner):
    """A local model served by Ollama: no API key, nothing leaves the machine."""

    name = "ollama"
    DEFAULT_URL = "http://localhost:11434"

    def __init__(
        self,
        model: str,
        base_url: str = DEFAULT_URL,
        timeout: float = 120.0,  # the first call also loads the model into memory
        fallback: Reasoner | None = None,
    ) -> None:
        super().__init__(model, base_url, timeout, fallback)

    @staticmethod
    def list_models(base_url: str = DEFAULT_URL, timeout: float = 3.0) -> list[str]:
        """Chat-capable models installed in Ollama (embedding models are skipped)."""
        with urllib.request.urlopen(f"{base_url.rstrip('/')}/api/tags", timeout=timeout) as resp:
            names = [m["name"] for m in json.load(resp).get("models", [])]
        return [n for n in names if "embed" not in n.lower()]

    @classmethod
    def from_env(cls, model: str | None = None) -> OllamaReasoner | None:
        base_url = os.environ.get("OLLAMA_HOST", cls.DEFAULT_URL)
        if not base_url.startswith(("http://", "https://")):
            base_url = f"http://{base_url}"
        model = model or os.environ.get("TRIAGE_OLLAMA_MODEL")
        if not model:
            try:
                models = cls.list_models(base_url)
            except OSError:
                return None
            if not models:
                return None
            model = models[0]
        return cls(model=model, base_url=base_url)

    def _chat(self, system: str, user: str) -> str:
        body = {
            "model": self.model,
            "stream": False,
            "format": "json",
            "keep_alive": "30m",
            "options": {"temperature": 0},
            "messages": [{"role": "system", "content": system}, {"role": "user", "content": user}],
        }
        return self._post("/api/chat", body)["message"]["content"]

    def warm_up(self) -> None:
        """Load the model into memory now, so the first real decision isn't slowed by it."""
        try:
            self._post("/api/generate", {"model": self.model, "prompt": "", "keep_alive": "30m"})
        except OSError as exc:
            log.warning("Ollama warm-up failed: %s", exc)
