import assert from "node:assert/strict";
import fs from "node:fs";
import os from "node:os";
import path from "node:path";
import { spawnSync } from "node:child_process";
import { fileURLToPath, pathToFileURL } from "node:url";

const bundle = process.argv[2];
if (!bundle) throw new Error("bundle path argument is required");
const root = fs.mkdtempSync(path.join(os.tmpdir(), "pi-agent-notify-test-"));
const stateRoot = path.join(root, "state");
const taskId = "task-notification-wait-test";
const itemKey = "mission:hkg_super_v13";
const legacyItemId = "168373";
const cwd = path.join(root, "workspace");
fs.mkdirSync(path.join(root, taskId), { recursive: true });
fs.mkdirSync(cwd, { recursive: true });
const leasePath = path.join(root, taskId, ".notification-wait-lease");
const marker = path.join(cwd, "watcher.launch.json");
fs.writeFileSync(marker, JSON.stringify({ pid: process.pid, itemKey, notifyTo: taskId }));
fs.writeFileSync(leasePath, JSON.stringify({ version: 2, taskId, itemKey, runId: "run-stale", nonce: "0123456789abcdef", producerPid: 1, producerMarkerPath: marker, cwd, expiresAt: 2 }));
fs.writeFileSync(path.join(root, ".active-workers.json"), JSON.stringify({ version: 2, workers: { [taskId]: { taskId, ownerPid: process.pid, ownerToken: "token", cwd, itemKeys: [itemKey, legacyItemId], itemIds: [legacyItemId], startedAt: new Date().toISOString(), heartbeatAt: new Date().toISOString() } } }));
const staleRegistryTmp = path.join(root, ".active-workers.json.123.tmp");
fs.writeFileSync(staleRegistryTmp, "stale");
fs.utimesSync(staleRegistryTmp, new Date(Date.now() - 600000), new Date(Date.now() - 600000));
process.env.PI_AGENT_NOTIFY_DIR = root;
process.env.PI_AGENT_NOTIFY_STATE_DIR = stateRoot;
process.env.PI_SUBAGENT_TASK_ID = taskId;
process.env.PI_AGENT_NOTIFY_SCAN_MS = "30";
process.env.PI_AGENT_NOTIFY_BATCH_MS = "5";

const { default: activate, producerIdentitySha256 } = await import(`${pathToFileURL(bundle).href}?test=${Date.now()}`);
const handlers = new Map(); let registeredTool; const sent = [];
const pi = { on(name, fn) { if (!handlers.has(name)) handlers.set(name, []); handlers.get(name).push(fn); }, registerTool(tool) { registeredTool = tool; }, sendUserMessage(text, options) { sent.push({ text, options }); }, appendEntry() {} };
let pendingMessages = false;
const ctx = { cwd, hasUI: false, isIdle: () => false, hasPendingMessages: () => pendingMessages, sessionManager: { getSessionId: () => "test-session" } };
async function emit(name, event = {}) { for (const fn of handlers.get(name) || []) await fn(event, ctx); }
async function waitUntil(predicate, timeout = 2500) { const start = Date.now(); while (!predicate()) { if (Date.now() - start > timeout) throw new Error("condition timed out"); await new Promise(r => setTimeout(r, 10)); } }
function event(lease, overrides = {}) { return { version: 2, eventId: `evt-${Math.random().toString(16).slice(2)}`, runId: lease.runId, itemKey, targetKind: "worker", targetId: taskId, state: "quantnight.mission.terminal", sequence: 1, occurredAt: new Date().toISOString(), nonce: lease.nonce, level: "yellow", source: "quantnight-watcher", message: "mission terminal; re-read MongoDB", actionable: true, terminal: true, expiresAt: new Date(Date.now() + 60000).toISOString(), ...overrides }; }

activate(pi);
assert.equal(registeredTool.name, "arm_notification_wait");

try {
  await emit("session_start");
  assert.equal(fs.existsSync(leasePath), false, "expired/dead-producer lease must be removed");
  assert.equal(fs.existsSync(staleRegistryTmp), false, "stale registry temp files must be collected");

  const refused = await registeredTool.execute("bad-item", { itemKey: "mission:other", reason: "bad", wakeCondition: "bad", producerPid: process.pid, producerMarkerPath: marker }, undefined, undefined, ctx);
  assert.equal(refused.details.armed, false);

  const arm = await registeredTool.execute("arm", { itemKey, reason: "wait for terminal", wakeCondition: "terminal/stalled", leaseSeconds: 60, checkpointPath: "checkpoint.json", producerPid: process.pid, producerMarkerPath: marker }, undefined, undefined, ctx);
  assert.equal(arm.details.armed, true);
  assert.match(arm.details.producerIdentitySha256, /^[0-9a-f]{64}$/);
  assert.equal(arm.details.producerIdentitySha256, producerIdentitySha256(process.pid));
  const duplicateArm = await registeredTool.execute("arm2", { itemKey, reason: "same", wakeCondition: "same", leaseSeconds: 60, producerPid: process.pid, producerMarkerPath: marker }, undefined, undefined, ctx);
  assert.equal(duplicateArm.details.alreadyArmed, true);

  // Wrong nonce is fail-closed and must not release agent_end.
  fs.writeFileSync(path.join(root, taskId, "evt-wrong.json"), JSON.stringify(event(arm.details, { eventId: "evt-wrong", nonce: "fedcba9876543210" })));
  await new Promise(r => setTimeout(r, 100));
  assert.equal(sent.length, 0);

  let ended = false; const endPromise = emit("agent_end").then(() => { ended = true; });
  await new Promise(r => setTimeout(r, 80)); assert.equal(ended, false);
  const rawEvent = path.join(cwd, "quantnight-event.json");
  // Empty raw message uses the existing sender's payload-JSON path, not a new envelope field.
  const resultPayload = { terminal: true, resultsComplete: true, results: [{ alphaId: "alpha-fixture", sharpe: 2.1, fitness: 1.4, turnover: 0.12, margin: 0.0015, checks: [{ name: "LOW_SHARPE", result: "PASS", value: 2.1, limit: 1.58 }] }] };
  fs.writeFileSync(rawEvent, JSON.stringify({ schemaVersion: 1, eventId: "evt-valid", producer: "quantnight-watcher", occurredAt: new Date().toISOString(), expiresAt: new Date(Date.now() + 60000).toISOString(), itemKey, target: { taskId }, eventType: "quantnight.mission.terminal", delivery: "result", carriesResults: true, message: "", payload: resultPayload }));
  const sender = path.resolve(path.dirname(fileURLToPath(import.meta.url)), "../scripts/notify_agent.py");
  const sentResult = spawnSync("python3", [sender, "send", "--event-file", rawEvent, "--lease-wait-seconds", "0"], { env: process.env, encoding: "utf8" });
  assert.equal(sentResult.status, 0, sentResult.stderr);
  await waitUntil(() => ended); await endPromise;
  assert.equal(sent.length, 1); assert.match(sent[0].text, /quantnight\.mission\.terminal/); assert.equal(sent[0].options.deliverAs, "followUp");
  const resultPrefix = "quantnight.mission.terminal: ";
  const resultLine = sent[0].text.split("\n").find(line => line.includes(resultPrefix));
  assert.deepEqual(JSON.parse(resultLine.slice(resultLine.indexOf(resultPrefix) + resultPrefix.length)), resultPayload, "notification body must preserve the complete result JSON and metrics");
  assert.ok(sent[0].text.includes(JSON.parse(sentResult.stdout).event.message), "sender message must reach Pi unchanged");
  assert.match(sent[0].text, /^\[agent-notify\]\n/);
  assert.equal(sent[0].text.split("\n").length, 2, "one event must not append a repeated policy footer");
  assert.equal(sent[0].text.split("\n").at(-1), resultLine, "the complete original event is the final line");
  assert.doesNotMatch(sent[0].text, /External directed events were validated|Complete, unexpired result payloads|Delivery is at-least-once/);
  assert.doesNotMatch(sent[0].text, /Re-read the authoritative state\/checkpoint before acting/);
  assert.equal(fs.existsSync(leasePath), false);

  // A completed terminal wake ends implicit waiting. A normal final response
  // must settle instead of restoring the consumed lease merely because its PID
  // number is still visible or has been reused.
  await emit("agent_start");
  let terminalEnded = false;
  const terminalEndPromise = emit("agent_end", { type: "agent_end", messages: [{ role: "assistant", stopReason: "stop" }] }).then(() => { terminalEnded = true; });
  await new Promise(r => setTimeout(r, 40));
  assert.equal(terminalEnded, true, "terminal event must not auto-rearm its consumed lease");
  await terminalEndPromise;
  assert.equal(fs.existsSync(leasePath), false);

  // A failed/aborted turn (e.g. 502/timeout error awaiting Pi auto_retry) must
  // not hold agent_end or auto-rearm a released terminal lease.
  await emit("agent_start");
  let errorEnded = false;
  const errorEndPromise = emit("agent_end", { type: "agent_end", messages: [{ role: "assistant", stopReason: "error", errorMessage: "Streaming response failed: [502]" }] }).then(() => { errorEnded = true; });
  await new Promise(r => setTimeout(r, 40));
  assert.equal(errorEnded, true, "error agent_end must resolve immediately without holding or auto-rearming");
  await errorEndPromise;
  assert.equal(fs.existsSync(leasePath), false, "error turn must not auto-rearm a released wait lease");

  // Preserve the one-time safety net for a non-terminal progress wake. The
  // original OS process incarnation, not PID existence alone, authorizes it.
  const progressArm = await registeredTool.execute("arm-progress", { itemKey, reason: "wait for progress", wakeCondition: "progress", leaseSeconds: 60, producerPid: process.pid, producerMarkerPath: marker }, undefined, undefined, ctx);
  let progressEnded = false;
  const progressEndPromise = emit("agent_end", { type: "agent_end", messages: [{ role: "assistant", stopReason: "stop" }] }).then(() => { progressEnded = true; });
  fs.writeFileSync(path.join(root, taskId, "evt-progress.json"), JSON.stringify(event(progressArm.details, { eventId: "evt-progress", sequence: 2, message: "progress wake", level: "green", state: "progress", actionable: false, terminal: false })));
  await waitUntil(() => progressEnded); await progressEndPromise;
  assert.equal(sent.length, 2); assert.match(sent[1].text, /progress wake/);

  await emit("agent_start");
  let autoEnded = false;
  const autoEndPromise = emit("agent_end", { type: "agent_end", messages: [{ role: "assistant", stopReason: "stop" }] }).then(() => { autoEnded = true; });
  await new Promise(r => setTimeout(r, 80));
  assert.equal(autoEnded, false);
  assert.equal(fs.existsSync(leasePath), true, "released non-terminal live-producer lease must auto-rearm once");
  fs.writeFileSync(path.join(root, taskId, "evt-auto-wake.json"), JSON.stringify(event(progressArm.details, { eventId: "evt-auto-wake", sequence: 3, message: "auto-rearm wake", level: "green", state: "progress", actionable: false, terminal: false })));
  await waitUntil(() => autoEnded); await autoEndPromise;
  assert.equal(sent.length, 3); assert.match(sent[2].text, /auto-rearm wake/);
  assert.equal(sent[2].text.split("\n").length, 2, "signal notifications must not append policy boilerplate either");
  assert.ok(sent[2].text.endsWith("auto-rearm wake"), "the original signal message is preserved without a footer");
  assert.doesNotMatch(sent[2].text, /For signals, partial\/expired results|a signal or terminal hint alone does not prove completion/);
  await emit("agent_start");

  // Replay is consumed/deduped and cannot inject twice.
  fs.writeFileSync(path.join(root, taskId, "evt-replay.json"), JSON.stringify(event(arm.details, { eventId: "evt-valid", sequence: 1 })));
  await new Promise(r => setTimeout(r, 120)); assert.equal(sent.length, 3);

  // Protocol-v1 directed events remain compatible for a busy live worker,
  // while ownership is still checked against the durable registry.
  fs.writeFileSync(path.join(root, taskId, "evt-legacy.json"), JSON.stringify({
    level: "yellow", source: "legacy-watcher", message: "legacy busy notification",
    itemId: legacyItemId, to: taskId, ts: Math.floor(Date.now() / 1000),
  }));
  await waitUntil(() => sent.length === 4);
  assert.match(sent[3].text, /legacy busy notification/);
  await emit("agent_start");
  fs.writeFileSync(path.join(root, taskId, "evt-legacy-unowned.json"), JSON.stringify({
    level: "yellow", source: "legacy-watcher", message: "must not deliver",
    itemId: "999999", to: taskId, ts: Math.floor(Date.now() / 1000),
  }));
  await new Promise(r => setTimeout(r, 100));
  assert.equal(sent.length, 4, "legacy compatibility must still enforce ownership");

  // Expired events are ignored even with otherwise valid identity.
  const rearm = await registeredTool.execute("rearm", { itemKey, reason: "expiry", wakeCondition: "fresh only", leaseSeconds: 60, producerPid: process.pid, producerMarkerPath: marker }, undefined, undefined, ctx);
  fs.writeFileSync(path.join(root, taskId, "evt-expired.json"), JSON.stringify(event(rearm.details, { eventId: "evt-expired", expiresAt: new Date(Date.now() - 1000).toISOString() })));
  await new Promise(r => setTimeout(r, 120)); assert.equal(sent.length, 4);

  // Already-armed wait lease must NOT block agent_end on error, aborted, or willRetry turns,
  // while keeping the lease intact on disk so a recovered normal turn still holds as expected.
  for (const ev of [
    { type: "agent_end", messages: [{ role: "assistant", stopReason: "error", errorMessage: "Request timed out" }] },
    { type: "agent_end", willRetry: true, messages: [{ role: "assistant", stopReason: "stop" }] },
    { type: "agent_end", messages: [{ role: "assistant", stopReason: "aborted" }] },
  ]) {
    let settled = false;
    const p = emit("agent_end", ev).then(() => { settled = true; });
    await new Promise(r => setTimeout(r, 30));
    assert.equal(settled, true, `armed lease must not block agent_end for ${JSON.stringify(ev)}`);
    await p;
    assert.equal(fs.existsSync(leasePath), true, "armed lease must stay preserved across error/retry/abort turns");
  }
  let holdAfterRetrySettled = false;
  const holdAfterRetry = emit("agent_end", { type: "agent_end", messages: [{ role: "assistant", stopReason: "stop" }] }).then(() => { holdAfterRetrySettled = true; });
  await new Promise(r => setTimeout(r, 50));
  assert.equal(holdAfterRetrySettled, false, "armed lease must still hold on normal stop after error/retry turns");

  await emit("session_shutdown", { reason: "test" });
  await holdAfterRetry;
  console.log("notification wait tests passed");
} finally { fs.rmSync(root, { recursive: true, force: true }); }
