# Reactive Incident-Triage Agent (Event-Driven POC)

A proof of concept for an **event-driven, reactive agent** that triages production incidents. It is a long-running set of actors that subscribe to a stream of deployments, error logs, alerts and metric breaches. They correlate error spikes with recent deploys, suggest rollbacks, and run a ticket → page on-call → dashboard **saga** with compensation.

It uses only the Python 3.11+ standard library. The LLM is optional: the triage decision can be made by deterministic rules or by a **local model served by [Ollama](https://ollama.com)**, with no API key and no data leaving the machine.

```powershell
python -m triage.web             # interactive demo UI at http://127.0.0.1:8765
python -m triage.web --ollama    # same, with the local LLM as the triage brain
python -m triage                 # replay the simulated stream (4-phase CLI demo)
python -m triage --ollama        # CLI demo with the local LLM deciding
python -m triage --verbose       # include every log.error event in the timeline
python -m triage --llm           # OpenAI-compatible API instead (needs OPENAI_API_KEY)
python -m unittest discover -v   # tests
```

### Using the local LLM (Ollama)

- **Setup:** install Ollama and pull any instruct model, for example `ollama pull qwen2.5`. The first installed chat model is used, or you can pick one in the UI (**🧠 Triage brain**, top right) or with `--ollama MODEL`.
- **Division of labour:**
  - The **time windows decide *when*** there is enough evidence: at least 5 errors since the deploy.
  - The **LLM decides *what it means***: `rollback`, `investigate` or `wait`, with a rationale. It receives a structured context: error rate now vs the 5-minute baseline, the ratio between them, time since the deploy and the latest error messages.
- **Safety:**
  - Model output is untrusted: it is parsed, checked against an allow-list and clamped. On any failure the rules decide instead, marked `rules (LLM unavailable)`.
  - The decision is stored as an event, so replay and crash recovery never call the model again.
  - The LLM only *suggests* a rollback.
- **In the UI:** every decision shows who made it, for example **decided by LLM · Qwen2.5-7B-Instruct** or **decided by rules**.

The technical article is in [ARTICLE.md](ARTICLE.md).

## Interactive demo (`python -m triage.web`)

A local web UI built for presenting. It uses only the standard library: `http.server`, Server-Sent Events and asyncio. The files are in [triage/webui](triage/webui).

**To present:** open the UI and run the **Demo scenarios** on the left in order. Each one starts from a clean slate and teaches one idea. When it finishes, a **"What you just saw"** card explains the concept and offers a **Next →** button.

| # | Scenario | Concept |
|---|---|---|
| 1 | A bad deploy | Reactive agent + 5-minute window → rollback, ticket, page, dashboard |
| 2 | The GitHub Actions pipeline fails | CI/CD events are signals too: test failure ignored, mid-rollout failure → immediate rollback |
| 3 | The same alert, three times | Idempotency + the agent *waits* for evidence |
| 4 | Teams is down | Saga + compensation (ticket flagged) |
| 5 | Spike long after the deploy | Temporal reasoning → investigate, no rollback |
| 6 | It was already broken | Baseline window: the deploy is not blamed |
| 7 | The agents crash | Event sourcing: rebuild from the log, catch up |
| 8 | Rewind time | Time machine: rebuild any past state from the first N events |

**GitHub Actions events** handled by the triage agent. These are decided by fixed rules because they are unambiguous facts:

| Event | Meaning | Agent reaction |
|---|---|---|
| `pipeline.failed` (tests/build) | Never reached production | Ignored, no incident |
| `deployment.failed` (`partial: false`) | Failed before the traffic switch | **Investigate** the pipeline, no rollback |
| `deployment.failed` (`partial: true`) | Died mid-rollout, so versions are mixed | **Rollback immediately**, without waiting for errors. The ticket links the run. |
| `deployment.rolled_back` | The pipeline reverted by itself | Stands down. Later symptoms of that release don't open a new incident. |

In **Build your own**, the *Pipeline result* selector produces any of these outcomes, and you can combine it with bad code, alerts or outages.

The screen has three parts:

- **Centre:** the **agent pipeline**. Nodes light up blue (handling), green (emitting), orange (failing or compensating), yellow (duplicate ignored) or purple (waiting). Below it is a plain-language **"What's happening"** feed. The **Raw events** tab is there for engineers.
- **Right:** one card per **incident**: the decision, the saga steps and the ticket. Below them, the health of each service.
- **Build your own** (left tab): pick a service, tick what goes wrong (bad code, pre-existing errors, alerts, late logs, Jira, Teams or dashboard outage, agent crash) and press **Deploy**.
- **⚙ Advanced** (drawer):
  - Playback: speed, slow motion, duplicate delivery rate
  - Chaos: Teams down, crash and restart, replay the whole log
  - The time machine
  - Single-event injection
  - The full recorded 5-service stream

The server binds to `127.0.0.1` only. It checks the `Host` header, sends a strict CSP, requires a JSON `Content-Type` on POSTs, and validates every input.

## Live mode: a real app, a real pipeline, real GitHub Issues

The repo contains a small **sample service** ([app/orders_service/pricing.py](app/orders_service/pricing.py)) and a **GitHub Actions pipeline** ([.github/workflows/deploy.yml](.github/workflows/deploy.yml)) that you can break on purpose. In live mode the agents react to the *real* workflow runs and open *real* GitHub Issues.

```mermaid
flowchart LR
  U[You: Run workflow<br/>chaos=...] --> GHA[GitHub Actions<br/>deploy.yml]
  GHA -->|workflow_job webhooks| FWD[gh webhook forward<br/>no public URL needed]
  FWD -->|POST /webhook/github<br/>HMAC-signed| AG[Triage agents<br/>local]
  AG -->|deploy finished| PROD[Production simulator<br/>runs the deployed commit's code]
  PROD -->|real exceptions → log.error| AG
  AG -->|incident| ISS[GitHub Issues<br/>labels, run link, rollback command]
```

**Setup (once):**

```powershell
gh auth login                                  # an account with admin rights on the repo
gh extension install cli/gh-webhook            # forwards real webhooks to localhost
```

**Run:**

```powershell
python -m triage.web --github Craft-Labs/event-driven-agents-md   # add --ollama for the local LLM
```

Open the **🔴 Live** tab, pick what should go wrong and press **Run on GitHub Actions**. You can also use the *Run workflow* button in the Actions tab.

| `chaos` input | What the pipeline does | What the agents do |
|---|---|---|
| `none` | Tests, upload, rollout, health check: all green | Production serves the new commit; nothing to do |
| `fail-tests` | Unit tests fail | Ignore it: nothing reached production |
| `fail-before-rollout` | Registry push fails | Investigate the pipeline, no rollback |
| `fail-mid-rollout` | Rollout dies with 3/10 pods updated | Immediate rollback suggestion and a **GitHub Issue** |
| `failed-health-check` | Health check fails, pipeline rolls back by itself | Stand down: no second rollback |
| `runtime-bug` | Pipeline green, but the new code throws in production | Error spike linked to the deploy → **GitHub Issue** |

You can also push a real bug, for example break the `GBP` branch in `pricing.py`. The tests don't cover GBP, so CI stays green and only production fails, exactly like the real world.

**How it works**

- **Webhooks in:** `gh webhook forward` creates a temporary repo webhook and relays `workflow_job` deliveries to `POST /webhook/github`. Each delivery is verified with an HMAC secret generated per session.
- **Anti-corruption layer:** [triage/github.py](triage/github.py) translates the GitHub payloads into the same domain events used everywhere else (`deployment.started/finished/failed/rolled_back`, `pipeline.failed`). The GitHub delivery id becomes the event id, so webhook redeliveries are idempotent for free.
- **Production:** [triage/production.py](triage/production.py) sends synthetic orders to the code of the *deployed commit*, loaded with `git show <sha>:app/orders_service/pricing.py`. Real exceptions become `log.error` events.
- **Issues out:** incidents from real deploys become GitHub Issues with the labels `incident`, `rollback-suggested` and, after a compensation, `needs-human`. Each issue includes the run link, the deployed commit and the exact rollback command. Simulated scenarios keep using the fake ticket system, so demos never spam the repo.
- **Human in the loop:** the agent only suggests. **Roll back** in the Live tab, or the command in the issue, redeploys the previous release (`workflow_dispatch` with `sha=`).
- **Closed loop:** when the release the agent suggested is deployed again, the triage agent emits `incident.resolved`. The saga then closes the GitHub Issue with a comment linking the rollback run.

A typical live demo takes about 3 minutes:

1. Choose **runtime-bug** and press **Run on GitHub Actions**. The pipeline goes green.
2. Production starts failing. The agent links the spike to the deploy and opens **GitHub Issue #N**.
3. Press **Roll back** and watch it redeploy. The agent sees the healthy release and **closes the issue** itself.

## GitOps mode: local Kubernetes, Argo CD and Prometheus

The most realistic setup. GitHub Actions only *publishes* releases; a local cluster pulls and runs them, and the agents read real monitoring signals. No self-hosted runner is needed, because GitHub never has to reach the cluster.

```mermaid
flowchart LR
  PR[Pull request] -->|merge| GHA[GitHub Actions<br/>test, build, push to GHCR]
  GHA -->|release commit to deploy/| GIT[(main)]
  GIT -->|poll| ARGO[Argo CD]
  ARGO -->|rolling update| APP[orders-service pods]
  APP --> PROM[Prometheus] --> ALERT[Alertmanager]
  APP --> FB[Fluent Bit]
  ARGO -->|webhook| AG[Triage agents]
  ALERT -->|webhook| AG
  FB -->|error logs| AG
  GHA -->|workflow_job| AG
  AG -->|open / close / reopen| ISS[GitHub Issues]
```

Requirements: Docker Desktop with Kubernetes enabled, `kubectl`, `gh` (with the `cli/gh-webhook` extension).

```powershell
python -m triage.cluster up                                # Argo CD, Prometheus, Alertmanager, Fluent Bit, the app
python -m triage.cluster registry-login --user <github-user> # only if the GHCR image is private
python -m triage.web --port 8765 --github Craft-Labs/event-driven-agents-md --gitops
```

The cluster calls the agents at `host.docker.internal:8765` with a bearer token stored in `var/cluster-token`. Behind a TLS-inspecting proxy, `up` also installs the corporate root CA in Argo CD so it can clone from GitHub.

| What happens | Signal | What the agents do |
|---|---|---|
| A merged PR breaks production (tests stay green) | Argo CD `deployed`, then error logs and `OrdersHighErrorRate` | Link the spike to the release, open an Issue naming the PR and the changed files, suggest a rollback |
| Pods never become ready (`crashloop`) | Argo CD `health-degraded` | Suggest a rollback right away: old pods still serve (`maxUnavailable: 0`) |
| A rollback is deployed | Argo CD `deployed` with the suggested release | Resolve the incident and close the Issue |
| A fix is merged instead (fix forward) | A new release, then Alertmanager `resolved` | Resolve only once monitoring confirms the fix |
| Errors continue after the recovery | Error logs > 30 s after the recovery went live | Reopen the Issue with `needs-human`: the release was not the cause |
| GitHub API hiccups (502) | Ticket creation fails | Retry (idempotent), then compensate the saga |

A deploy is identified by its **release commit** (the commit that wrote the manifest), not by the git revision: unrelated commits to `main` don't look like deploys, and redeploying an old release is a new deploy.

## Architecture

```mermaid
flowchart LR
  subgraph Sources
    CI[ci/cd] --- LS[log-shipper] --- AM[alertmanager] --- PR[prometheus]
  end
  Sources -->|publish| BUS[(Event bus<br/>persist-then-fan-out<br/>at-least-once)]
  BUS <--> LOG[(Append-only event log<br/>events.jsonl + inbox.jsonl)]
  BUS --> TRI[triage-agent<br/>windows + correlation + reasoner]
  TRI -->|triage.decision_made<br/>rollback.suggested| BUS
  BUS --> SAGA[saga-orchestrator]
  SAGA -->|ticket.create / notification.send /<br/>dashboard.update / ticket.flag| BUS
  BUS --> TK[ticket-agent] --> J[(Ticketing)]
  BUS --> NT[notifier-agent] --> S[(Microsoft Teams)]
  BUS --> DB[dashboard-agent] --> D[(Dashboard)]
  TK & NT & DB -->|*.created / *.sent / *.failed| BUS
```

| Technique | Where |
|---|---|
| Reactive agent loop (actor + mailbox, 5 steps) | `Agent._process` in [triage/agents.py](triage/agents.py) |
| Event sourcing: state = fold over the log, rebuild on restart | [triage/store.py](triage/store.py), `Agent.restore`, [triage/projection.py](triage/projection.py) |
| Sliding windows by event time, late events | [triage/windowing.py](triage/windowing.py), `TriageAgent` |
| "Spike within 5 min of deploy" + baseline comparison | `TriageAgent._recent_deploy` / `_context`, [triage/reasoner.py](triage/reasoner.py) |
| Idempotency (4 layers) | inbox dedupe, deterministic output ids (`derive`), business key (`incident_key`), external idempotency keys |
| Saga with compensation | `IncidentSaga` (ticket → notify → dashboard; failure → `ticket.flag`) |
| Agent topology over a bus | [triage/runtime.py](triage/runtime.py) |

## Simulated stream

| Service | What happens | Agent outcome |
|---|---|---|
| checkout | deploy v2.4.0, then a 500 spike 1 min later. The alert fires early, is published twice and later re-fires. One error log arrives late. | Waits, then **rollback**. Saga completes. Exactly 1 ticket. |
| payments | deploy v3.8.0, then an NPE spike. **Teams is down.** | **Rollback**. Notification fails after 3 attempts, so the saga **compensates** by flagging the ticket "page manually". |
| search | spike 15 min after its deploy | **Investigate**. Outside the 5-minute window, so no rollback. |
| catalog | healthy deploy, one stray error | Nothing |
| inventory | errors already elevated *before* the deploy | **Investigate** both times. The deploy is not blamed because the baseline was already high. |

### Demo phases and their invariants

1. **Live run** with 30% broker redelivery: duplicates are dropped and side effects are not doubled.
2. **Crash and recover**: agents are killed mid-stream and events keep landing in the log. A new process rebuilds state from disk and catches up. The outcome is **identical** to the uninterrupted run.
3. **Rebuild**: the world model is reprojected from `events.jsonl` alone and equals the live one.
4. **Full replay**: the whole log is redelivered (offset reset). There are 0 new events, 0 new tickets and 0 new Teams messages.

## Scope and limitations

- The bus is in-process (asyncio queues), not Kafka/NATS, and the log is a JSONL file. The interfaces mirror the real thing: append, subscribe with catch-up, and per-consumer offsets/inbox.
- Teams and the dashboard are fakes. Ticketing is fake in the simulated scenarios and real GitHub Issues in live mode.
- "Production" in live mode is a local simulator that executes the deployed commit's code. Nothing is deployed to real infrastructure.
- The LLM call is synchronous inside the agent. In production, run it off the event loop (a worker pool) and record its decision as an event. That recording is already in place: `triage.decision_made` is replayed on restart and never recomputed.
