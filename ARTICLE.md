# Agents That Listen: Event-Driven, Reactive Agent Architecture

*A Craftlabs practical challenge. We built a production incident-triage agent that is driven by a stream of events instead of user requests.*

---

## The agent nobody asked a question

Most agent systems teams build today share one shape. A user sends a request, the agent thinks, calls some tools, returns an answer and goes idle. This is **request-response**, and for chat, copilots and Q&A it is the right shape.

Production systems don't work that way. They emit a continuous stream of deployments, error logs, alerts, metric breaches, database changes and webhooks. Nobody asks "is checkout broken because of the deploy two minutes ago?" Someone has to *notice*. A request-response agent can only notice by polling: a cron job asks the agent every minute to look at the last N minutes of logs. That is wasteful and slow, and it forgets context between calls.

An **event-driven agent** reverses this. It is a long-running process that subscribes to streams. It reacts to the events that matter, keeps state across them, and emits its own events for other agents and systems to consume. Architecturally it is closer to Kafka Streams or Flink than to a chatbot.

To make this concrete, we built a proof of concept of an **SRE incident-triage agent**:

> When error rates spike within 5 minutes of a `deployment.finished` event, correlate the two, emit `rollback.suggested`, open a ticket and page the on-call engineer. If paging fails, don't leave a ticket behind that suggests someone is already handling it.

The code is about 1,100 lines of standard-library Python, including the demo. This article covers the ideas behind it and what changes when an agent listens instead of answering.

## Request-response vs. event-driven at a glance

| | Request-response agent | Event-driven agent |
|---|---|---|
| **Trigger** | A user request | Any event on a subscribed stream |
| **Lifetime** | One call, then idle | Long-running and always listening |
| **Input** | A prompt plus retrieved context | A window of recent events, folded into a world model |
| **State** | Conversation history, usually ephemeral | An event-sourced, append-only log that can be replayed |
| **Time** | Mostly irrelevant | Essential: windows, ordering, lateness |
| **Output** | A reply to the caller | Events for whoever subscribes, with no caller waiting |
| **Failure model** | Retry the request | At-least-once delivery, idempotency, sagas |
| **Multi-agent** | Orchestrator calls workers (RPC) | Agents decoupled through a bus |
| **Key question** | "What is the answer?" | "Should I act *now*, or wait for more evidence?" |

The last row matters most. A request-response agent is always expected to answer. A reactive agent often decides that the right action is **nothing yet**.

## The reactive loop

Each agent in the POC is an **actor**: it has a private mailbox (an `asyncio.Queue`) and a loop that processes one message at a time. Because no two handlers in the same agent run concurrently, its state needs no locks.

```python
async def _process(self, event):
    if self.store.is_processed(self.name, event.id):   # idempotent consumer
        return
    self.apply(event)                    # 1-2. classify + update world model
    outputs = self.decide(event)         # 3.   act or wait?
    for out in outputs:
        self.apply(out)
        await self.bus.publish(out)      # 4.   emit
    self.store.mark_processed(self.name, event.id)   # 5. persist, listen again
```

There are two methods to implement, and the split between them matters:

- `apply(event)` is a **pure state transition** with no side effects.
- `decide(event)` performs side effects and returns output events.

That split is what lets the agent's state be rebuilt from history, as the next section shows.

The topology has five agents on one bus. There is no central controller calling them:

- **triage-agent** subscribes to deployments, logs, alerts and metrics. It emits `triage.decision_made` and `rollback.suggested`.
- **saga-orchestrator** turns a rollback suggestion into a multi-step workflow.
- **ticket-agent**, **notifier-agent** and **dashboard-agent** are workers that perform side effects against external systems and report back with events.

Adding a sixth agent, for example one that auto-creates a revert PR, means subscribing to `rollback.suggested`. None of the existing agents need to change.

## Event sourcing: the log is the agent's memory

The agent does not store "the current health of checkout-service" anywhere. It stores the **sequence of events** that led there, in an append-only log, and treats every piece of state as a *projection* over that log:

```python
def project(events):
    for e in events:
        match e.type:
            case "deployment.finished":  services[svc]["version"] = p["version"]
            case "triage.decision_made": services[svc]["status"] = "rollback-suggested"
            case "ticket.flagged":       tickets[p["ticket_id"]]["status"] = "flagged"
            ...
```

This gives us three properties that request-response agents rarely have.

**1. A complete audit trail.** Every decision is an event with a `causation_id` pointing to the event that triggered it and a `correlation_id` linking the whole incident. "Why did the agent page someone at 10:02?" is answered by following those links back through the log.

**2. Crash recovery.** Each agent records which events it has finished (its *inbox*). On restart it refolds those events through `apply`, never through `decide`, so it rebuilds exactly the state it had and repeats no side effects. It then catches up on whatever arrived while it was down. The demo kills every agent mid-incident, keeps the stream flowing for ten simulated minutes, starts a fresh process from the files on disk, and checks the result:

```
processed 22 events, then all agents were killed (in-memory state discarded)
19 events appended to the log while no agent was running
restarted: agent state rebuilt from 50 logged events, 19 missed events queued for catch-up
outcome identical to the uninterrupted run: True
```

**3. LLM decisions become facts.** This point is easy to miss. LLMs are non-deterministic, so if recovery meant "re-run the agent", the rebuilt state could differ from the original. Here the reasoner's output is recorded as an event (`triage.decision_made`, which includes the context it saw). Replay *reads* the decision and never asks the model again. The log holds what the agent decided, and the model is consulted at most once per decision.

## Temporal reasoning: windows, baselines and "wait"

The business rule sounds simple: *error spike within 5 minutes after a deploy → suggest rollback*. Implementing it exposes most of what makes streams hard.

**Event time vs. arrival time.** Log shippers batch and networks delay. In our stream, an error that happened at 10:02:04 arrives after a metric breach stamped 10:02:50. Windows must be computed over the time the event *happened*. `SlidingWindow` keeps timestamps in sorted order with `bisect.insort`, so a late event lands in the correct window:

```
10:02:50    prometheus   metric.threshold_breached  checkout-service error_rate=0.12 > 0.05
10:02:04    log-shipper  log.error                  checkout-service: HTTP 500 (delayed shipper batch)  (LATE: arrived after 10:02:50)
```

**Two windows, not one.** A spike after a deploy is not proof that the deploy caused it. The inventory service in our stream had been deadlocking for three minutes *before* its deploy. A naive correlator would blame the deploy and roll back a healthy release. The agent instead compares a **sliding 60-second window** after the deploy with a **5-minute baseline window** before the deploy started:

```
10:26:00 -> triage-agent  triage.decision_made  INVESTIGATE (70%) inventory-service:dep-inventory-v5.2.0
            - Errors were already elevated before v5.2.0 (3.6/min baseline vs 7/min now); deploy is unlikely root cause.
```

**Waiting is a decision.** The checkout alert fires at 10:02:20, when only three errors have arrived since the deploy. The agent decides to wait. Twelve seconds and two more errors later, it has enough evidence:

```
10:02:20    triage-agent  WAIT                   Only 3 errors since deploy; waiting for more evidence.
10:02:32 -> triage-agent  triage.decision_made   ROLLBACK (90%) ... 5 errors/min (10x baseline) 1.5 min after v2.4.0 finished deploying.
```

A request-response agent has no way to express "ask me again in 12 seconds". A reactive agent doesn't need to, because the next event will arrive and wake it.

**Where the LLM fits.** The reasoner gets a *structured context window* built from the projection: current error rate, baseline rate and the ratio between them, deploy metadata, minutes since the deploy, and recent error messages. It does not get raw log lines. It returns `rollback | investigate | wait` with a confidence and a rationale.

The POC ships three reasoners behind the same interface:
- deterministic rules;
- a **local model served by Ollama** (we used Qwen2.5-7B-Instruct, which needs no API key and sends no data off the machine);
- any OpenAI-compatible API.

The LLM's output is treated as **untrusted input**: it is checked against an allow-list of actions, the confidence is clamped, and any error falls back to the rules so the stream never stalls. The LLM also only *suggests* a rollback. Executing it is a separate, deliberately absent subscriber.

**Windows decide *when*, the model decides *what*.** Our first LLM run surfaced a real design flaw. When an early alert arrived with only three errors, the model answered "investigate". That closed the incident before the evidence arrived. The fix was to split responsibilities: the deterministic window says *when* there is enough evidence (five errors since the deploy), and only then is the model asked *what* it means. This rule generalises: keep the stream-processing rules (thresholds, windows, deduplication) deterministic, and use the model for judgement over a well-formed context.

The cheap windowing logic runs on every event. The expensive model runs only when a window crosses a threshold. That ordering keeps cost and latency proportional to *incidents* rather than to *events*.

## Idempotency: assume every event arrives twice

Real brokers such as Kafka, SQS and Pub/Sub guarantee **at-least-once** delivery. Our bus simulates this by redelivering 30% of events. The requirement is that *the same alert delivered twice must not open two tickets*. One dedupe check is not enough to meet it reliably, so the POC uses four layers:

| Layer | Problem it solves | Mechanism |
|---|---|---|
| **Inbox dedupe** | Broker redelivers the same message | Per-agent set of processed event ids, persisted with the log |
| **Deterministic output ids** | Agent crashes after emitting but before checkpointing, then reprocesses | `id = uuid5(cause.id, source, type)`. The store ignores an id it already has. |
| **Business key** | The alerting system *re-fires* the same alert under a new event id | Incidents are keyed by `service:deploy_id`. A second signal joins the open incident. |
| **External idempotency keys** | A retry reaches the ticketing API twice | `create(idempotency_key=saga_id)`. Teams receives a `client_msg_id`. |

All four appear in the demo output:

```
10:02:20    [at-least-once]   producer retry          evt-0012 already in log; delivered again
10:02:20    triage-agent      dedupe (inbox)          dropped duplicate alert.fired evt-0012
10:03:30    triage-agent      dedupe (business key)   ALRT-1001 re-fired; incident already open
```

The final check replays the **entire log** into the running agents, as happens after a consumer-group offset reset:

```
events in log: 114 -> 114
tickets:       2 -> 2
teams msgs:    1 -> 1
```

The ordering in `_process` is deliberate: **side effects first, checkpoint last**. Checkpointing first would give at-most-once semantics, where a crash in between loses the event. Checkpointing last gives at-least-once, and the layers above make the possible reprocessing harmless.

## Sagas: distributed transactions without locks

Once the agent decides to act, it has three steps: open a ticket, page on-call, update the status dashboard. Each step calls a different external system, and each can fail independently. There is no database transaction that spans Jira and Microsoft Teams, and a two-phase commit across SaaS APIs is not an option.

The **saga pattern** replaces the transaction with a sequence of local steps, each paired with a **compensating action**:

| Step | Command | Success event | Compensation |
|---|---|---|---|
| ticket | `ticket.create` | `ticket.created` | `ticket.flag` |
| notify | `notification.send` | `notification.sent` | none (a sent page can't be unsent) |
| dashboard | `dashboard.update` | `dashboard.updated` | `dashboard.revert` |

The orchestrator is itself an event-sourced agent. Its saga state is a fold over saga events, so a saga that is halfway through survives a crash. In the payments incident, Teams returns 503 three times:

```
10:11:20 -> ticket-agent      ticket.created             INC-1002
10:11:20 -> notifier-agent    notification.failed        oncall-payments failed after 3 attempts (503 Teams webhook unavailable ...)
10:11:20 -> saga-orchestrator saga.compensation_started  payments-service:dep-payments-v3.8.0 failed at 'notify', undoing ['ticket']
10:11:20 -> ticket-agent      ticket.flagged             INC-1002 - Saga failed at notify ... On-call NOT notified - page manually.
10:11:20 -> saga-orchestrator saga.compensated           payments-service:dep-payments-v3.8.0
```

Note that the compensation **flags** the ticket rather than deleting it. Compensation is a *semantic* undo, not a rollback to the earlier state. The incident is real, and silently closing the ticket would hide it. What has to be undone is the *false impression* that someone has been paged. Picking the right compensation is a domain decision, and it is where an engineer's judgement matters more than the framework's.

## What changes for teams used to request-response agents

**1. Design events first, then prompts.** The event schema (`deployment.finished`, `rollback.suggested`, `ticket.flagged`) is the API between agents. Make it explicit, version it, and give every event `id`, `ts`, `correlation_id` and `causation_id`.

**2. Separate deciding from doing.** `apply` is pure and `decide` has effects. This one rule makes replay, recovery, testing and auditing possible. Most request-response agent code mixes the two inside a single tool-calling loop.

**3. Record non-determinism.** Anything non-deterministic, such as LLM outputs, clock reads or random choices, should become an event. Replay should read history and never regenerate it.

**4. Use time as an input.** Windows, baselines, lateness and "wait" are first-class concepts. The context window given to the LLM is a summary of a *time window*, not of a conversation.

**5. Assume duplicates and partial failure.** At-least-once delivery and multi-system side effects are the normal case. Idempotency keys and sagas are basic requirements here, not optional hardening.

**6. Let topology emerge from subscriptions.** New capabilities come from new subscribers, not from editing an orchestrator's routing table.

## When *not* to do this

Event-driven agents cost more to build than request-response ones. You need a durable log, schema discipline, observability across asynchronous hops, and people comfortable debugging "why didn't this fire?" If the job really is "a human asks, the agent answers", request-response is simpler and better. The event-driven pattern pays off when the trigger is the **world changing**, not a person asking: operations, fraud, supply chain, IoT, compliance monitoring, and any domain where the right question is *when* something happened relative to something else.

## From POC to production

The POC keeps the shapes of a production system while swapping out the infrastructure:

| POC | Production |
|---|---|
| `EventStore` (JSONL) | Kafka with compaction, EventStoreDB, or Postgres with an outbox table |
| `EventBus` (asyncio queues) | Kafka consumer groups, NATS JetStream, Azure Event Hubs |
| `SlidingWindow` | Flink, Kafka Streams, or Materialize windowed aggregations with watermarks |
| `IncidentSaga` | Temporal or Azure Durable Functions, or keep it as an event-sourced actor |
| Inbox set | Consumer offsets plus a processed-message table (transactional outbox/inbox) |
| Fake Teams / Jira | Real APIs with idempotency keys |

The concepts carry over unchanged: an immutable log, pure projections, deterministic ids, event-time windows, recorded decisions and compensating actions.

## Try it

```powershell
python -m triage.web        # interactive simulator: guided use cases, chaos buttons, live event stream
python -m triage            # 4-phase demo: live, crash & recover, rebuild, full replay
python -m triage --ollama   # same stream, decisions by a local LLM via Ollama (no API key)
python -m unittest discover -v
```

The demo ends by checking its own invariants:

```
All invariants hold: True
```

A request-response agent is done once it has answered. An event-driven agent keeps running, and its correctness depends on what it does with the next event, including duplicates, late arrivals and repeats of things it has already handled.
