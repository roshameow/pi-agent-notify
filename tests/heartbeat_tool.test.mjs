import assert from "node:assert/strict";
import fs from "node:fs";
import os from "node:os";
import path from "node:path";
import { pathToFileURL } from "node:url";

const bundle = process.argv[2];
if (!bundle) throw new Error("bundle path argument is required");

async function waitUntil(predicate, label, timeout = 2500) {
  const deadline = Date.now() + timeout;
  while (!predicate()) {
    if (Date.now() > deadline) throw new Error(`timeout: ${label}`);
    await new Promise((resolve) => setTimeout(resolve, 15));
  }
}

// 1. Main session: start -> periodic ticks -> busy skip -> warm reload restore -> stop
{
  const root = fs.mkdtempSync(path.join(os.tmpdir(), "pi-notify-hb-main-"));
  const cwd = path.join(root, "project");
  fs.mkdirSync(cwd, { recursive: true });
  const inbox = path.join(root, "inbox");
  const state = path.join(root, "state");
  const sessionId = "hb-main-session";
  const sessionFile = path.join(root, `${sessionId}.jsonl`);
  fs.writeFileSync(sessionFile, JSON.stringify({ type: "session", version: 3, id: sessionId, cwd }) + "\n");

  process.env.PI_AGENT_NOTIFY_DIR = inbox;
  process.env.PI_AGENT_NOTIFY_STATE_DIR = state;
  process.env.PI_AGENT_NOTIFY_MIN_HEARTBEAT_SECONDS = "0.05";
  process.env.PI_AGENT_NOTIFY_SCAN_MS = "500";
  delete process.env.PI_SUBAGENT_TASK_ID;

  const { default: activate } = await import(`${pathToFileURL(bundle).href}?hb-main=${Date.now()}`);
  const handlers = new Map();
  const tools = new Map();
  const sent = [];
  let idle = true;
  let hasPendingMessages = false;
  const ctx = {
    cwd,
    hasUI: false,
    isIdle: () => idle,
    hasPendingMessages: () => hasPendingMessages,
    shutdown: () => {},
    sessionManager: {
      getSessionId: () => sessionId,
      getSessionFile: () => sessionFile,
      getEntries: () => [],
    },
  };
  const pi = {
    on(name, fn) {
      if (!handlers.has(name)) handlers.set(name, []);
      handlers.get(name).push(fn);
    },
    registerTool(tool) {
      tools.set(tool.name, tool);
    },
    sendUserMessage(text, options) {
      sent.push({ text, options, at: Date.now() });
    },
    appendEntry() {},
  };
  const emit = async (name, event = {}) => {
    for (const fn of handlers.get(name) || []) await fn(event, ctx);
  };

  activate(pi);
  const hbTool = tools.get("notify_heartbeat");
  assert.ok(hbTool, "main session must register notify_heartbeat");

  try {
    await emit("session_start", { reason: "startup" });

    const initialStatus = await hbTool.execute("st-0", { action: "status" }, undefined, undefined, ctx);
    assert.equal(initialStatus.details.active, false);

    // Omitting intervalSeconds defaults to 1800s (30 minutes).
    const defaultStart = await hbTool.execute("start-default", { action: "start" }, undefined, undefined, ctx);
    assert.equal(defaultStart.details.intervalMs, 1800 * 1000);
    await hbTool.execute("stop-default", { action: "stop" }, undefined, undefined, ctx);

    const startRes = await hbTool.execute("start-1", {
      action: "start",
      intervalSeconds: 0.08,
      message: "Check main progress",
      itemKey: "mission:heartbeat-main",
    }, undefined, undefined, ctx);
    assert.equal(startRes.details.active, true);
    assert.equal(startRes.details.itemKey, "mission:heartbeat-main");
    const hbFiles = fs.readdirSync(path.join(state, "heartbeats")).filter((n) => n.endsWith(".json"));
    assert.equal(hbFiles.length, 1, "heartbeat schedule must persist to disk");

    await waitUntil(() => sent.length >= 1, "first main heartbeat tick");
    assert.match(sent[0].text, /^\[agent-notify\]\n⏱️ \[self-heartbeat\] \[mission:heartbeat-main\] \[tick #1 \| every /);
    assert.match(sent[0].text, /Check main progress$/);
    assert.equal(sent[0].options, undefined, "idle main tick dispatches user message directly");

    // Busy suppression: no pileup while running a turn.
    idle = false;
    await emit("agent_start");
    const beforeBusy = sent.length;
    await new Promise((resolve) => setTimeout(resolve, 180));
    assert.equal(sent.length, beforeBusy, "busy session must suppress heartbeat pileup");
    idle = true;
    await emit("agent_end");

    await waitUntil(() => sent.length >= beforeBusy + 1, "resumed tick after turn completes");

    // Pending host messages also count as session activity -> skip without sending.
    hasPendingMessages = true;
    const beforePending = sent.length;
    await new Promise((resolve) => setTimeout(resolve, 160));
    assert.equal(sent.length, beforePending, "session with pending messages must not emit heartbeat");
    hasPendingMessages = false;

    // Warm reload preserves persisted heartbeat schedule.
    await emit("session_shutdown", { reason: "reload" });
    assert.equal(fs.readdirSync(path.join(state, "heartbeats")).length, 1, "reload keeps persisted heartbeat");
    await emit("session_start", { reason: "reload" });

    const countBeforeReloadWait = sent.length;
    await waitUntil(() => sent.length >= countBeforeReloadWait + 1, "tick resumed after reload");

    const activeStatus = await hbTool.execute("st-1", { action: "status" }, undefined, undefined, ctx);
    assert.equal(activeStatus.details.active, true);
    assert.ok(activeStatus.details.tickCount >= 3);

    const stopRes = await hbTool.execute("stop-1", { action: "stop" }, undefined, undefined, ctx);
    assert.equal(stopRes.details.active, false);
    assert.equal(stopRes.details.stopped, true);
    assert.equal(fs.readdirSync(path.join(state, "heartbeats")).length, 0, "stop deletes schedule file");

    const afterStop = sent.length;
    await new Promise((resolve) => setTimeout(resolve, 140));
    assert.equal(sent.length, afterStop, "no ticks after explicit stop");

    await emit("session_shutdown", { reason: "quit" });
    console.log("PASS main session heartbeat start/busy-skip/reload/stop");
  } finally {
    fs.rmSync(root, { recursive: true, force: true });
  }
}

// 2. Worker session: holds agent_end open without external producer, wakes via followUp, auto-stops on maxTicks
{
  const root = fs.mkdtempSync(path.join(os.tmpdir(), "pi-notify-hb-worker-"));
  const cwd = path.join(root, "workspace");
  const taskId = "task-hb-worker";
  fs.mkdirSync(path.join(root, taskId), { recursive: true });
  fs.mkdirSync(cwd, { recursive: true });
  const state = path.join(root, "state");

  process.env.PI_AGENT_NOTIFY_DIR = root;
  process.env.PI_AGENT_NOTIFY_STATE_DIR = state;
  process.env.PI_SUBAGENT_TASK_ID = taskId;
  process.env.PI_AGENT_NOTIFY_MIN_HEARTBEAT_SECONDS = "0.05";
  process.env.PI_AGENT_NOTIFY_SCAN_MS = "500";

  const { default: activate } = await import(`${pathToFileURL(bundle).href}?hb-worker=${Date.now()}`);
  const handlers = new Map();
  const tools = new Map();
  const sent = [];
  const ctx = {
    cwd,
    hasUI: false,
    isIdle: () => false,
    hasPendingMessages: () => false,
    sessionManager: { getSessionId: () => "hb-worker-session" },
  };
  const pi = {
    on(name, fn) {
      if (!handlers.has(name)) handlers.set(name, []);
      handlers.get(name).push(fn);
    },
    registerTool(tool) {
      tools.set(tool.name, tool);
    },
    sendUserMessage(text, options) {
      sent.push({ text, options });
    },
    appendEntry() {},
  };
  const emit = async (name, event = {}) => {
    for (const fn of handlers.get(name) || []) await fn(event, ctx);
  };

  activate(pi);
  const hbTool = tools.get("notify_heartbeat");
  assert.ok(hbTool, "worker session must register notify_heartbeat");
  assert.ok(tools.has("arm_notification_wait"), "worker session still registers arm_notification_wait");

  try {
    await emit("session_start", { reason: "startup" });
    await emit("agent_start");
    const started = await hbTool.execute("w-start", {
      action: "start",
      intervalSeconds: 0.06,
      maxTicks: 2,
      message: "Check worker sub-task",
    }, undefined, undefined, ctx);
    assert.equal(started.details.active, true);
    assert.equal(started.details.itemKey, `worker:${taskId}`);
    assert.equal(started.details.maxTicks, 2);

    // First agent_end must hold until tick #1 fires
    let ended1 = false;
    const end1 = emit("agent_end").then(() => { ended1 = true; });
    await new Promise((resolve) => setTimeout(resolve, 25));
    assert.equal(ended1, false, "worker agent_end must stay alive while heartbeat active");
    await waitUntil(() => ended1, "tick #1 releases worker hold");
    await end1;
    assert.equal(sent.length, 1);
    assert.equal(sent[0].options?.deliverAs, "followUp");
    assert.match(sent[0].text, /tick #1\/2/);

    // Error/aborted turns must NOT hold agent_end while heartbeat is active,
    // preserving activeHeartbeat so the recovered turn holds for tick #2.
    await emit("agent_start");
    await emit("agent_end", { type: "agent_end", messages: [{ role: "assistant", stopReason: "error", errorMessage: "Streaming response failed: [502]" }] });
    assert.equal(sent.length, 1, "error turn must return from agent_end before tick #2 fires");
    await emit("agent_end", { type: "agent_end", messages: [{ role: "assistant", stopReason: "aborted" }] });
    assert.equal(sent.length, 1, "aborted turn must return from agent_end before tick #2 fires");

    // Recovered normal turn reaches agent_end again; holds until tick #2 fires & auto-stops
    await emit("agent_start");
    let ended2 = false;
    const end2 = emit("agent_end", { type: "agent_end", messages: [{ role: "assistant", stopReason: "stop" }] }).then(() => { ended2 = true; });
    await new Promise((resolve) => setTimeout(resolve, 25));
    assert.equal(ended2, false, "worker agent_end must hold for tick #2");
    await waitUntil(() => ended2, "tick #2 releases worker hold and auto-stops");
    await end2;
    assert.equal(sent.length, 2);
    assert.match(sent[1].text, /tick #2\/2 \| final tick reached; heartbeat automatically stopped/);

    // Turn 3 reaches agent_end with no active heartbeat -> exits immediately
    await emit("agent_start");
    await emit("agent_end");
    const statusAfterMax = await hbTool.execute("w-st", { action: "status" }, undefined, undefined, ctx);
    assert.equal(statusAfterMax.details.active, false);

    await emit("session_shutdown", { reason: "quit" });
    console.log("PASS worker session heartbeat agent_end hold, followUp wakeup, and maxTicks auto-stop");
  } finally {
    delete process.env.PI_SUBAGENT_TASK_ID;
    fs.rmSync(root, { recursive: true, force: true });
  }
}
