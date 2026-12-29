"use strict";

// ---------------------------------------------------------------- helpers
const $ = (s) => document.querySelector(s);
const $$ = (s) => document.querySelectorAll(s);
function el(tag, cls, text) {
  const e = document.createElement(tag);
  if (cls) e.className = cls;
  if (text !== undefined && text !== null) e.textContent = String(text);
  return e;
}
function badge(text, color) { return el("span", "badge b-" + color, text); }
function ghLink(url, text) {
  // Only ever link to github.com: URLs come from webhook payloads.
  if (!url || !url.startsWith("https://github.com/")) return el("span", null, text);
  const a = el("a", null, text);
  a.href = url;
  a.target = "_blank";
  a.rel = "noopener noreferrer";
  return a;
}
function shortModel(name) {
  const base = name.split("/").pop().split(":")[0].replace(/-gguf$/i, "");
  return base || name;
}
function byLabel(by) { return by && by.startsWith("llm:") ? "LLM \u00B7 " + shortModel(by.slice(4)) : by || "rules"; }
function byChip(by) {
  const label = by.startsWith("LLM") || by.startsWith("llm:") ? byLabel(by) : by;
  return el("span", "by" + (label.startsWith("LLM") ? " llm" : ""), "decided by " + label);
}
function toast(msg) {
  const t = $("#toast");
  t.textContent = msg;
  t.style.display = "block";
  clearTimeout(toast.h);
  toast.h = setTimeout(() => (t.style.display = "none"), 3500);
}
async function api(path, body = {}) {
  try {
    const r = await fetch(path, { method: "POST", headers: { "Content-Type": "application/json" }, body: JSON.stringify(body) });
    if (!r.ok) {
      const j = await r.json().catch(() => ({}));
      toast(j.error || r.statusText);
      return false;
    }
    return true;
  } catch (e) {
    toast(String(e));
    return false;
  }
}

// ---------------------------------------------------------------- scenarios
const SCENARIOS = [
  {
    id: "bad-deploy", title: "A bad deploy", concept: "Reactive agent + time window",
    what: "orders-service ships v1.1.0. A minute later it starts failing.",
    watch: ["Errors pile up", "Triage links the spike to the deploy (within 5 min)", "Saga: ticket, page on-call, dashboard"],
    takeaway: "Nobody asked the agent anything. It was listening to the stream, saw that the errors began right after the deploy (sliding window + 5-minute rule), and acted on its own: rollback suggested, ticket opened, on-call paged, dashboard updated. All in seconds.",
  },
  {
    id: "pipeline-fails", title: "The GitHub Actions pipeline fails", concept: "CI/CD events are signals too",
    what: "catalog-service fails its tests in CI. Then payments-service's deploy workflow dies mid-rollout with 3 of 10 pods on the new version.",
    watch: ["\uD83E\uDDEA Test failure: ignored, it never reached production", "\uD83D\uDED1 Deploy failed mid-rollout: mixed versions", "\uD83E\uDDE0 Rollback right away, without waiting for errors"],
    takeaway: "The agent doesn't only learn about problems from production errors: the GitHub Actions events are part of the same stream. A failed test run is noise for incident triage, because nothing reached users. A deploy that dies halfway leaves production running two versions, so the agent acts at once, before a single error appears, and the ticket links to the failing run.",
  },
  {
    id: "duplicate-alert", title: "The same alert, three times", concept: "Idempotency + knowing when to wait",
    what: "An alert fires before there is enough evidence. The producer then sends it twice, and later it fires again.",
    watch: ["\u23F3 The agent WAITS on the first alert", "\uD83D\uDEE1 The duplicates are ignored", "Exactly one ticket"],
    takeaway: "Event systems deliver messages at least once, so duplicates are normal. The agent remembers what it already processed (by event id) and groups signals into one incident per deploy. The same alert can never open two tickets. It also knows when NOT to act yet.",
  },
  {
    id: "teams-outage", title: "Teams is down", concept: "Saga + compensation",
    what: "billing-service has a bad deploy while its on-call Teams channel is unavailable.",
    watch: ["\u274C Teams fails after 3 attempts", "\u21A9 The saga compensates the ticket already opened", "\uD83C\uDFF7 Ticket flagged: page manually"],
    takeaway: "There is no transaction that spans Jira and Teams. Each step is done on its own; when one fails, the saga compensates the earlier ones. The ticket is flagged, not deleted: the incident is real, but nobody was paged, and humans are told exactly that.",
  },
  {
    id: "unrelated-spike", title: "Spike long after the deploy", concept: "Temporal reasoning",
    what: "recommendation-service deploys, 7 quiet minutes pass, then it starts failing.",
    watch: ["\uD83D\uDD0E INVESTIGATE, not rollback"],
    takeaway: "The rule is a spike within 5 minutes of the deploy. Outside that window the deploy is not blamed. Time is an input to the decision, which a request-response agent does not have.",
  },
  {
    id: "pre-existing", title: "It was already broken", concept: "Before vs after (baseline window)",
    what: "shipping-service was already failing before its deploy.",
    watch: ["Triage compares errors before vs after the deploy", "\uD83D\uDD0E No rollback of a healthy release"],
    takeaway: "The agent looks at two windows: errors after the deploy and a 5-minute baseline before it. The rate didn't really change, so rolling back would be wrong, and it doesn't.",
  },
  {
    id: "crash-recover", title: "The agents crash", concept: "Event sourcing",
    what: "All agents die. An incident happens while nobody is listening. Then they restart.",
    watch: ["\uD83D\uDD34 Pipeline goes red: nothing reacts", "\u267B Restart: memory rebuilt from the log", "The missed incident still gets handled"],
    takeaway: "The agents keep no state of their own, only the event log. On restart they replay it to rebuild their memory, catch up on what they missed, and act. Nothing is lost and nothing is done twice.",
  },
  {
    id: "rewind", title: "Rewind time", concept: "Event sourcing: replay",
    what: "Open the time machine and drag back through the incident you just ran.",
    watch: ["The right panel rebuilds the past from the first N events"],
    takeaway: "We never stored the state, only events. Any past moment can be rebuilt by replaying the log up to that point. It is the same mechanism the agents used to recover from the crash.",
    action: "rewind",
  },
];
let activeScenario = null;
let sawRunning = false;
const done = new Set();

function renderScenarios() {
  const list = $("#scenarioList");
  list.replaceChildren();
  const nextId = activeScenario || SCENARIOS.find((s) => !done.has(s.id))?.id;
  SCENARIOS.forEach((sc, i) => {
    const expanded = sc.id === nextId;
    const c = el("div", "scn" + (activeScenario === sc.id ? " active" : "") + (done.has(sc.id) ? " done" : "") + (expanded ? " next" : ""));
    const head = el("div", "scn-head");
    const titleBox = el("div");
    titleBox.append(el("div", "scn-title", sc.title), el("span", "tag", sc.concept));
    head.append(el("div", "num", done.has(sc.id) ? "\u2713" : i + 1), titleBox);
    c.append(head, el("div", "scn-what", sc.what));
    if (expanded) {
      const ul = el("ul", "scn-watch");
      sc.watch.forEach((w) => ul.append(el("li", null, w)));
      c.append(el("div", "hint", "Watch for:"), ul);
    }
    const btn = el("button", expanded ? "primary" : "", sc.action === "rewind" ? "\u23EA Open the time machine" : activeScenario === sc.id ? "Running\u2026" : "\u25B6 Run");
    btn.disabled = activeScenario !== null && sc.action !== "rewind";
    btn.onclick = () => runScenario(sc);
    c.append(btn);
    list.append(c);
  });
}

async function runScenario(sc) {
  if (sc.action === "rewind") {
    if (!live || live.log_size === 0) return toast("Run a scenario first, then rewind it.");
    openDrawer();
    const tm = $("#timeMachine");
    tm.classList.remove("flash"); void tm.offsetWidth; tm.classList.add("flash");
    tm.scrollIntoView({ behavior: "smooth" });
    travelTo(Math.floor(Number($("#tt").max) / 2));
    showExplain(sc);
    done.add(sc.id);
    renderScenarios();
    return;
  }
  hideExplain();
  activeScenario = sc.id;
  sawRunning = false;
  renderScenarios();
  if (!(await api("/api/playbook", { name: sc.id, fresh: true }))) { activeScenario = null; renderScenarios(); }
}

function scenarioFinished() {
  const sc = SCENARIOS.find((s) => s.id === activeScenario);
  activeScenario = null;
  if (sc) { done.add(sc.id); showExplain(sc); }
  renderScenarios();
}

function showExplain(sc) {
  const box = $("#explain");
  const idx = SCENARIOS.indexOf(sc);
  const next = SCENARIOS[idx + 1];
  box.replaceChildren(el("div", "kicker", "What you just saw: " + sc.concept), el("h3", null, sc.title), el("p", null, sc.takeaway));
  if (next) {
    const b = el("button", "primary", "Next: " + (idx + 2) + ". " + next.title + " \u2192");
    b.onclick = () => runScenario(next);
    box.append(b);
  }
  box.classList.remove("hidden");
  $("#rightPanel").scrollTop = 0;
}
function hideExplain() { $("#explain").classList.add("hidden"); }

// ---------------------------------------------------------------- tabs, builder, header
$$(".tab").forEach((t) => (t.onclick = () => {
  $$(".tab").forEach((x) => x.classList.toggle("active", x === t));
  $$(".tabpane").forEach((p) => p.classList.toggle("hidden", p.id !== "tab-" + t.dataset.tab));
}));

const badBox = document.querySelector('[data-f="bad_release"]');
function syncBuilder() {
  $("#badParams").classList.toggle("off", !badBox.checked);
  const d = Number($("#dDelay").value);
  $("#delayHint").textContent = d > 300
    ? "More than 5 min after the deploy: expect INVESTIGATE, not rollback."
    : "Within 5 min of the deploy: the agent will link it to the release.";
}
badBox.onchange = syncBuilder;
$("#dDelay").oninput = syncBuilder;
const PIPELINE_HINT = {
  success: "The pipeline is green. Any problem has to show up in production.",
  tests_fail: "Nothing reaches production: the agent should ignore it.",
  fail_before: "Production stays on the old version: investigate the pipeline, no rollback.",
  fail_partial: "Production runs two versions: the agent rolls back right away.",
  auto_rollback: "The pipeline fixes itself: the agent should stand down.",
};
$("#dPipeline").onchange = () => ($("#pipelineHint").textContent = PIPELINE_HINT[$("#dPipeline").value]);
$("#dPipeline").onchange();
syncBuilder();
$("#dRun").onclick = () => {
  hideExplain();
  activeScenario = null;
  const body = {
    service: $("#dService").value.trim(), fresh: $("#dFresh").checked, pipeline: $("#dPipeline").value,
    spike_delay: Number($("#dDelay").value), error_rate: Number($("#dRate").value), duration: Number($("#dDuration").value),
  };
  $$("[data-f]").forEach((c) => (body[c.dataset.f] = c.checked));
  api("/api/simulate-deploy", body);
};

$("#resetBtn").onclick = () => { activeScenario = null; done.clear(); hideExplain(); renderScenarios(); api("/api/reset"); };
function openDrawer() { $("#drawer").classList.remove("hidden"); }
$("#advBtn").onclick = () => $("#drawer").classList.toggle("hidden");
$("#drawerClose").onclick = () => $("#drawer").classList.add("hidden");

// ---------------------------------------------------------------- advanced drawer
$("#speed").onchange = (e) => api("/api/settings", { speed: Number(e.target.value) });
$("#hop").onchange = (e) => api("/api/settings", { hop_delay: Number(e.target.value) });
$("#redelivery").oninput = (e) => ($("#redeliveryV").textContent = Math.round(e.target.value * 100) + "%");
$("#redelivery").onchange = (e) => api("/api/settings", { redelivery_rate: Number(e.target.value) });
$("#teamsDown").onchange = (e) => api("/api/settings", { teams_down: e.target.checked });
$("#stopBtn").onclick = () => { activeScenario = null; renderScenarios(); api("/api/stop"); };
$("#crashBtn").onclick = () => api("/api/crash");
$("#restartBtn").onclick = () => api("/api/restart");
$("#replayBtn").onclick = () => api("/api/replay");
$("#playRecorded").onclick = () => { hideExplain(); activeScenario = null; api("/api/play", { fresh: true }); };
$$("[data-inject]").forEach((b) => (b.onclick = () => api("/api/inject", {
  action: b.dataset.inject, service: $("#service").value.trim(), count: 8, every: 6, minutes: 6,
})));

// ---------------------------------------------------------------- feeds
$$(".segbtn").forEach((b) => (b.onclick = () => {
  $$(".segbtn").forEach((x) => x.classList.toggle("active", x === b));
  $("#story").classList.toggle("hidden", b.dataset.feed !== "story");
  $("#raw").classList.toggle("hidden", b.dataset.feed !== "raw");
}));
$("#showShield").onchange = (e) => $("#story").classList.toggle("hide-shield", !e.target.checked);

const MAX_ROWS = 1500;
function appendTo(feed, node) {
  const stick = feed.scrollHeight - feed.scrollTop - feed.clientHeight < 120;
  feed.append(node);
  while (feed.childElementCount > MAX_ROWS) feed.firstElementChild.remove();
  if (stick) feed.scrollTop = feed.scrollHeight;
}
function clearFeeds() {
  $("#story").replaceChildren();
  $("#raw").replaceChildren();
  $$(".pipeline .node").forEach((n) => (n.querySelector(".nl").textContent = n.id === "n-sources" ? "idle" : "listening"));
}
function addStory(m) {
  $("#storyEmpty")?.remove();
  const row = el("div", "story tone-" + m.tone);
  row.dataset.id = m.id;
  const body = el("div");
  const title = el("div", "tt", m.title);
  if (m.by) title.append(byChip(m.by));
  body.append(title);
  if (m.detail) body.append(el("div", "dd", m.detail));
  const meta = el("div", "meta", m.clock);
  if (m.service) meta.append(el("span", "svcname", m.service));
  if (m.url) meta.append(ghLink(m.url, "open \u2197"));
  row.append(el("div", "ic", m.icon), body, meta);
  appendTo($("#story"), row);
}
function updateStory(m) {
  const row = $("#story").querySelector(`[data-id="${m.id}"]`);
  if (!row) return;
  let dd = row.querySelector(".dd");
  if (!dd) { dd = el("div", "dd"); row.children[1].append(dd); }
  dd.textContent = m.detail;
}
function addNotice(m) {
  $("#storyEmpty")?.remove();
  const n = el("div", "notice " + m.level);
  n.append(el("div", "tt", m.title));
  if (m.text) n.append(el("div", "dd", m.text));
  appendTo($("#story"), n);
  const r = el("div", "ev");
  r.append(el("span", "t", m.clock), el("span", "a", "simulator"), el("span", "ty", m.title), el("span", "x", m.text));
  appendTo($("#raw"), r);
}
const RAW_LABEL = { redeliver: "broker redelivery", duplicate: "dedupe (inbox)", republish: "producer retry", refire: "dedupe (business key)", wait: "WAIT", note: "note" };
function addRaw(m) {
  const noise = ["redeliver", "duplicate", "republish", "refire"].includes(m.trace);
  const row = el("div", "ev " + m.category + (noise ? " noise" : ""));
  row.append(el("span", "t", m.clock), el("span", "a", m.actor), el("span", "ty", m.trace === "publish" ? m.type : RAW_LABEL[m.trace] || m.trace),
    el("span", "x", m.text + (m.late ? "  (LATE ARRIVAL)" : "")));
  appendTo($("#raw"), row);
}

// ---------------------------------------------------------------- pipeline
const AGENT_IDS = ["triage-agent", "saga-orchestrator", "ticket-agent", "notifier-agent", "dashboard-agent"];
function flash(name, cls, text, ms = 1200) {
  const n = document.getElementById("n-" + name);
  if (!n) return;
  n.classList.remove("busy", "emit", "fail", "dup", "wait");
  void n.offsetWidth;
  n.classList.add(cls);
  if (text) n.querySelector(".nl").textContent = text;
  clearTimeout(n._t);
  n._t = setTimeout(() => n.classList.remove(cls), ms);
}
function pipelineTrace(m) {
  if (m.trace === "publish") {
    if (m.category === "input") flash("sources", "emit", m.type + "  " + m.text);
    else if (AGENT_IDS.includes(m.actor)) flash(m.actor, m.category === "compensation" ? "fail" : "emit", "\u2192 " + m.type);
  } else if (m.trace === "duplicate" || m.trace === "refire") {
    flash(m.actor, "dup", "\uD83D\uDEE1 " + (m.trace === "refire" ? "re-fire absorbed" : "duplicate ignored"));
  } else if (m.trace === "wait") {
    flash(m.actor, "wait", "\u23F3 waiting for more evidence");
  } else if (m.trace === "note") {
    flash(m.actor, "dup", "\uD83D\uDE48 " + (m.type === "pipeline.failed" ? "CI failure ignored" : "pipeline already rolled back"));
  }
}
function renderPipeline(s) {
  for (const a of AGENT_IDS) {
    const n = document.getElementById("n-" + a);
    n.classList.toggle("down", !s.agents_up);
    if (!s.agents_up) n.querySelector(".nl").textContent = "process crashed";
  }
  const ext = (id, down) => { const e = $(id); e.textContent = down ? "DOWN" : "up"; e.className = "ext " + (down ? "down" : "up"); };
  ext("#x-ticket", s.tickets_down);
  ext("#x-teams", s.teams_down || s.teams_unavailable.length > 0);
  ext("#x-dash", s.dashboard_down);
  $("#x-teams").title = s.teams_down ? "all channels down" : s.teams_unavailable.join(", ") || "all channels up";
}

// ---------------------------------------------------------------- right panel (live or historical)
function stepState(trail, ok, failed, comp) {
  if (comp && trail.includes(comp)) return "comp";
  if (trail.includes(failed)) return "failed";
  if (trail.includes(ok)) return "done";
  return "";
}
function fill(sel, nodes, emptyText) {
  $(sel).replaceChildren(...(nodes.length ? nodes : [el("div", "empty-small", emptyText)]));
}
function renderWorld(s) {
  fill("#incidents", Object.entries(s.incidents).reverse().map(([key, inc]) => {
    const card = el("div", "inc");
    const head = el("div", "inc-head");
    const rollback = inc.action === "rollback";
    head.append(el("span", "inc-svc", key.split(":")[0]),
      badge((rollback ? "ROLLBACK " : "INVESTIGATE ") + Math.round(inc.confidence * 100) + "%", rollback ? "red" : "amber"));
    card.append(head, el("div", "inc-why", inc.rationale));
    if (inc.by) card.append(byChip(inc.by));
    const saga = s.sagas[key];
    if (saga) {
      const steps = el("div", "steps");
      const t = saga.trail;
      [["\uD83C\uDFAB Ticket", stepState(t, "ticket.created", "ticket.failed", "ticket.flagged")],
       ["\uD83D\uDCAC Page on-call", stepState(t, "notification.sent", "notification.failed")],
       ["\uD83D\uDCCA Dashboard", stepState(t, "dashboard.updated", "dashboard.failed", "dashboard.reverted")]].forEach(([name, st]) => {
        const mark = { done: " \u2713", failed: " \u2717", comp: " \u21A9" }[st] || "";
        steps.append(el("span", "step " + (st || (saga.status === "running" ? "pending" : "")), name + mark));
      });
      card.append(steps);
      const ticket = s.tickets.find((tk) => tk.saga_id === key);
      if (ticket) {
        const tl = el("div", "inc-ticket");
        tl.append(ghLink(ticket.url, ticket.id), document.createTextNode(" "),
          badge(ticket.status, { open: "blue", closed: "green" }[ticket.status] || "orange"));
        card.append(tl);
        ticket.notes.forEach((n) => card.append(el("div", "inc-note", (ticket.status === "closed" ? "\u2705 " : "\u26A0 ") + n)));
      }
      const outcome = {
        completed: "\u2705 Handled end to end",
        compensated: "\u26A0 Compensated: humans told what is missing",
        resolved: "\uD83D\uDC9A Resolved: rollback deployed, issue closed",
        running: "\u2026 in progress",
      }[saga.status];
      card.append(el("div", "inc-outcome", outcome || saga.status));
    } else {
      card.append(el("div", "inc-outcome", "No automatic action. A human should look into it."));
    }
    return card;
  }), "No incidents yet.");

  const names = Object.keys(s.services);
  if (!s.historical) $("#serviceNames").replaceChildren(...names.map((n) => { const o = el("option"); o.value = n; return o; }));
  const LABEL = { healthy: "healthy", investigating: "investigating", "rollback-suggested": "rollback suggested" };
  fill("#services", names.map((n) => {
    const v = s.services[n];
    const c = el("div", "svc " + v.status);
    c.append(el("div", "n", n), el("div", "m", (v.version || "-") + " \u00B7 " + LABEL[v.status] + " \u00B7 " + v.errors + " errors"));
    return c;
  }), "No services yet.");
}

// ---------------------------------------------------------------- triage brain (rules vs local LLM)
let brainSig = "";
function renderBrain(s) {
  const sel = $("#brain");
  const sig = JSON.stringify(s.ollama_models);
  if (sig !== brainSig) {
    brainSig = sig;
    const opts = [el("option", null, "Rules (deterministic)")];
    opts[0].value = "rules";
    for (const m of s.ollama_models) {
      const o = el("option", null, "LLM \u00B7 " + m.label + " (Ollama)");
      o.value = "ollama:" + m.id;
      opts.push(o);
    }
    if (!s.ollama_models.length) {
      const o = el("option", null, "LLM (Ollama not found)");
      o.value = "ollama:";
      o.disabled = true;
      opts.push(o);
    }
    sel.replaceChildren(...opts);
  }
  if (document.activeElement !== sel) sel.value = s.reasoner === "ollama" ? "ollama:" + s.ollama_model : "rules";
  sel.closest(".brain").classList.toggle("llm", s.reasoner === "ollama");
}
$("#brain").onchange = async (e) => {
  const v = e.target.value;
  const body = v === "rules" ? { reasoner: "rules" } : { reasoner: "ollama", model: v.slice("ollama:".length) };
  if (!(await api("/api/settings", body)) && live) renderBrain(live);
};

// ---------------------------------------------------------------- live GitHub mode
const CHAOS_HINT = {
  none: "A healthy deploy. Production keeps serving without errors.",
  "fail-tests": "Unit tests fail. Nothing reaches production, so the agent ignores it.",
  "fail-before-rollout": "The registry push fails before any pod changes: investigate the pipeline, no rollback.",
  "fail-mid-rollout": "3/10 pods updated, then the rollout dies: mixed versions, immediate rollback suggestion and a GitHub Issue.",
  "failed-health-check": "The health check fails and the pipeline rolls back by itself: the agent stands down.",
  "runtime-bug": "The pipeline is green, but the new code throws errors in production: the agent links the spike to the deploy and opens a GitHub Issue.",
  crashloop: "The new pods crash on start. Kubernetes keeps the old pods serving, Argo CD reports Degraded: rollback suggestion and a GitHub Issue.",
};
let chaosSig = "";
function setLink(sel, url, text) {
  const a = $(sel);
  a.textContent = text;
  if (url && url.startsWith("https://github.com/")) a.href = url;
}
function renderLive(s) {
  const g = s.github;
  $("#liveOff").classList.toggle("hidden", !!g);
  $("#liveOn").classList.toggle("hidden", !g);
  $("#livePill").classList.toggle("hidden", !g);
  if (!g) return;
  $("#livePill").textContent = "\uD83D\uDD34 LIVE \u00B7 " + g.repo + (g.gitops ? " \u00B7 GitOps" : "");
  setLink("#liveRepo", g.url, g.repo);
  setLink("#liveActions", g.actions_url, "Actions \u2197");
  setLink("#liveIssues", g.issues_url, "Issues \u2197");
  const fw = $("#liveForwarder");
  fw.textContent = g.forwarder;
  fw.className = "pill small " + (g.forwarder === "running" ? "ok" : g.forwarder.startsWith("missing") || g.forwarder.startsWith("stopped") ? "bad" : "");
  $("#liveWebhooks").textContent = g.webhooks + " webhook deliveries received (gh webhook forward, HMAC-signed)";
  const sig = g.chaos_options.join();
  if (sig !== chaosSig) {
    chaosSig = sig;
    $("#liveChaos").replaceChildren(...g.chaos_options.map((c) => { const o = el("option", null, c); o.value = c; return o; }));
    $("#liveChaos").onchange();
  }
  const p = g.production;
  let rows;
  if (g.gitops) {
    const c = g.cluster || {};
    const argo = c.argo || {};
    rows = [
      ["Argo CD", argo.sync ? argo.sync + " \u00B7 " + argo.health + " @ " + argo.revision : (c.error || "waiting for cluster…")],
      ...(c.pods || []).map((pod) => [pod.name.replace(/^orders-service-/, "pod "),
        pod.release + " \u00B7 " + (pod.ready ? "ready" : pod.state) + (pod.restarts ? " \u00B7 " + pod.restarts + " restarts" : "")]),
    ];
  } else {
    rows = [
      ["Serving", p.stable || "nothing deployed yet"],
      ["Canary", p.canary ? p.canary + " (" + Math.round(p.canary_share * 100) + "% of pods)" : "-"],
      ["Chaos", p.chaos],
      ["Requests", p.requests],
      ["Errors", p.errors + (p.requests ? " (" + Math.round((100 * p.errors) / p.requests) + "%)" : "")],
    ];
  }
  $("#liveProd").replaceChildren(...rows.flatMap(([k, v]) => [el("span", "k", k), el("span", null, v)]));
  const rb = $("#liveRollback");
  rb.disabled = !g.rollback_to;
  rb.textContent = g.rollback_to ? "\u21A9 Roll back: redeploy " + g.rollback_to_short : "\u21A9 Roll back (no previous release yet)";
}
$("#liveChaos").onchange = () => ($("#liveChaosHint").textContent = CHAOS_HINT[$("#liveChaos").value] || "");
$("#liveRun").onclick = () => { hideExplain(); activeScenario = null; api("/api/github/dispatch", { chaos: $("#liveChaos").value }); };
$("#liveRollback").onclick = () => {
  if (live && live.github && live.github.rollback_to) {
    api("/api/github/dispatch", { chaos: live.github.rollback_chaos || "none", sha: live.github.rollback_to });
  }
};

// ---------------------------------------------------------------- live state
let live = null;
let travel = null;
function render(s) {
  live = s;
  $("#clock").textContent = s.clock;
  $("#agentsPill").classList.toggle("down", !s.agents_up);
  $("#agentsState").textContent = s.agents_up ? "agents listening" : "agents DOWN";
  const run = s.running ? s.running.replace(/^(playbook|deploy|inject):/, "") : null;
  $("#runPill").textContent = run ? "\u25B6 running: " + run + (s.queued ? " (+" + s.queued + " queued)" : "") : "idle";
  $("#runPill").classList.toggle("busy", !!run);
  $("#crashBtn").disabled = !s.agents_up;
  $("#restartBtn").disabled = s.agents_up;
  $("#replayBtn").disabled = !s.agents_up;
  const keep = (id, v) => { if (document.activeElement !== $(id)) $(id).value = String(v); };
  keep("#speed", s.speed);
  keep("#hop", s.hop_delay);
  keep("#redelivery", s.redelivery_rate);
  $("#redeliveryV").textContent = Math.round(s.redelivery_rate * 100) + "%";
  $("#teamsDown").checked = s.teams_down;
  renderBrain(s);
  renderLive(s);
  renderPipeline(s);

  $("#tt").max = s.log_size;
  $("#ttTotal").textContent = s.log_size;
  if (travel === null) {
    $("#tt").value = s.log_size;
    $("#ttPos").textContent = s.log_size;
    renderWorld(s);
  }

  if (activeScenario) {
    if (s.running) sawRunning = true;
    else if (sawRunning && s.queued === 0) scenarioFinished();
  }
}

// ---------------------------------------------------------------- time machine
let ttRequest = 0;
async function travelTo(pos) {
  const max = Number($("#tt").max);
  pos = Math.max(0, Math.min(max, pos));
  if (pos >= max) return goLive();
  travel = pos;
  $("#tt").value = pos;
  $("#ttPos").textContent = pos;
  $("#rightPanel").classList.add("history");
  $("#ttLive").disabled = false;
  const req = ++ttRequest;
  try {
    const h = await (await fetch("/api/state-at?position=" + pos)).json();
    if (req !== ttRequest || travel === null) return;
    h.historical = true;
    renderWorld(h);
    const ev = h.event;
    $("#ttEvent").textContent = ev ? `#${h.position} at ${h.clock}: ${ev.source} \u2192 ${ev.type}  ${ev.text}` : "Before the first event: an empty world.";
    $("#historyBanner").replaceChildren(
      el("b", null, `\u23EA The past: event ${h.position} of ${h.total} (${h.clock})`),
      el("div", "hint", "Rebuilt from scratch by replaying only the first " + h.position + " events of the log."),
    );
  } catch (e) { toast(String(e)); }
}
function goLive() {
  travel = null;
  ttRequest++;
  $("#rightPanel").classList.remove("history");
  $("#ttLive").disabled = true;
  $("#ttEvent").textContent = "Drag the slider to go back in time.";
  if (live) render(live);
}
$("#tt").oninput = (e) => travelTo(Number(e.target.value));
$("#ttBack").onclick = () => travelTo((travel ?? Number($("#tt").max)) - 1);
$("#ttFwd").onclick = () => { if (travel !== null) travelTo(travel + 1); };
$("#ttLive").onclick = goLive;

// ---------------------------------------------------------------- live stream (SSE)
renderScenarios();
const es = new EventSource("/stream");
es.onopen = clearFeeds;  // the server replays its history on every (re)connect
es.onmessage = (ev) => {
  const m = JSON.parse(ev.data);
  switch (m.kind) {
    case "story": addStory(m); break;
    case "story-update": updateStory(m); break;
    case "trace": addRaw(m); pipelineTrace(m); break;
    case "activity":
      if (m.type === "thinking") flash(m.agent, "wait", "\uD83E\uDD16 asking " + m.text + "\u2026", 60000);
      else flash(m.agent, "busy", "handling " + m.type);
      break;
    case "notice": addNotice(m); break;
    case "state": render(m); break;
    case "reset": clearFeeds(); if (travel !== null) goLive(); break;
  }
};
es.onerror = () => toast("Lost connection to the simulator. Is `python -m triage.web` running?");
