// Start a real Fleet control plane and two independent outbound Crew workers.
// By default only the Atoll HTTP service and model endpoint are fixtures.
import assert from "node:assert/strict";
import { spawn } from "node:child_process";
import { randomBytes } from "node:crypto";
import { once } from "node:events";
import { mkdtempSync, mkdirSync, rmSync } from "node:fs";
import { createServer } from "node:http";
import { tmpdir } from "node:os";
import { setTimeout as delay } from "node:timers/promises";
import { client } from "./client.mjs";

const secret = () => randomBytes(32).toString("hex");
const admin = secret(),
  workers = { east: secret(), west: secret() },
  children = [];
const dir = mkdtempSync(tmpdir() + "/fleet-cluster-");
const model = "anthropic/test";
const template = process.env.FLEET_TEST_ATOLL_TEMPLATE || "shell";
let statsUnavailable = false;
let ranTool = false;
let origin,
  created = 0,
  deleted = 0;
const fixture = createServer(async (req, res) => {
  let body = "";
  for await (const data of req) body += data;
  if (req.url === "/v1/messages") {
    const inBox = body.includes("sandbox-check") && !!process.env.FLEET_TEST_ATOLL_URL;
    const callTool = inBox && !body.includes("tool_result");
    if (inBox && !callTool && body.includes("fleet-proof:/work")) ranTool = true;
    res.writeHead(200, { "content-type": "text/event-stream" });
    for (const item of [
      {
        type: "message_start",
        message: {
          id: "msg_reply",
          type: "message",
          role: "assistant",
          model: "test",
          content: [],
          usage: { input_tokens: 10, output_tokens: 0 },
        },
      },
      {
        type: "content_block_start",
        index: 0,
        content_block: callTool ? { type: "tool_use", id: "call1", name: "Bash", input: {} } : { type: "text", text: "" },
      },
      {
        type: "content_block_delta",
        index: 0,
        delta: callTool
          ? { type: "input_json_delta", partial_json: JSON.stringify({ command: "printf 'fleet-proof:%s' \"$PWD\"" }) }
          : { type: "text_delta", text: "远程测试完成" },
      },
      { type: "content_block_stop", index: 0 },
      { type: "message_delta", delta: { stop_reason: callTool ? "tool_use" : "end_turn" }, usage: { output_tokens: 4 } },
      { type: "message_stop" },
    ])
      res.write("event: " + item.type + "\ndata: " + JSON.stringify(item) + "\n\n");
    return res.end();
  }
  if (req.headers.authorization !== "Bearer atoll-fixture") {
    res.writeHead(401);
    return res.end();
  }
  const path = req.url.split("?")[0];
  const json = (value) => {
    res.writeHead(200, { "Content-Type": "application/json" });
    res.end(JSON.stringify(value));
  };
  if (path === "/v1/leases" && req.method === "POST" && JSON.parse(body).template === template) {
    if (created > 0) {
      res.writeHead(403);
      return res.end();
    }
    created++;
    return json({ id: "test-lease", state: "running" });
  }
  if (path === "/v1/leases/test-lease/commands" && body.includes("mkdir -p /work")) return json({ id: "init" });
  if (path === "/v1/leases/test-lease/commands/init") return json({ state: "succeeded" });
  if (path === "/v1/leases/test-lease/stats" && statsUnavailable) {
    res.writeHead(503);
    return res.end();
  }
  if (path === "/v1/leases/test-lease/stats")
    return json({
      at: new Date().toISOString(),
      cpu: 2.5,
      cpuLimit: 1,
      memory: 12582912,
      memoryLimit: 134217728,
      pids: 3,
      readBytes: 4096,
      writeBytes: 2048,
    });
  if (path === "/v1/leases/test-lease") {
    if (req.method === "DELETE") {
      deleted++;
      res.writeHead(204);
      return res.end();
    }
    return json({ id: "test-lease", state: "running" });
  }
  res.writeHead(404);
  res.end();
});
const { api, wait } = client(() => origin, admin);
function launch(name, args, env) {
  const root = dir + "/" + name;
  mkdirSync(root);
  const child = spawn(
    "./bin/fleet",
    ["-keel", process.cwd() + "/bin/keel", "-root", root, "-data", root + "-state", "-models", model, ...args],
    { env: { PATH: process.env.PATH, ...env } },
  );
  children.push(child);
  return child;
}
async function stop(child) {
  if (child.exitCode !== null || child.signalCode !== null) return;
  const done = once(child, "exit");
  child.kill("SIGTERM");
  await done;
}
try {
  fixture.listen(0, "127.0.0.1");
  await once(fixture, "listening");
  const base = "http://127.0.0.1:" + fixture.address().port;
  const hubEnv = {
    FLEET_TOKEN: admin,
    FLEET_WORKERS: JSON.stringify(workers),
    FLEET_DATABASE_URL: process.env.FLEET_TEST_DATABASE_URL || "",
  };
  async function coordinator(name, listen = "127.0.0.1:0") {
    const child = launch(name, ["-listen", listen], hubEnv);
    const log = (await once(child.stderr, "data"))[0].toString();
    origin = log.match(/http:\/\/127.0.0.1:\d+/)?.[0];
    assert(origin, "hub did not start");
    return child;
  }
  const hub = await coordinator("hub");
  for (const path of ["/startz", "/readyz", "/livez"]) assert.equal((await fetch(origin + path)).status, 200);
  assert.equal((await fetch(origin + "/api/telemetry")).status, 401);
  const telemetry = await fetch(origin + "/api/telemetry", { headers: { Authorization: "Bearer " + admin } });
  assert.equal(telemetry.status, 200);
  assert.match(await telemetry.text(), /go_goroutine_count/);
  assert.equal((await fetch(origin + "/healthz")).status, 204);
  assert.equal((await api("info")).storage, process.env.FLEET_TEST_DATABASE_URL ? "postgres" : "memory");
  for (const [id, token] of Object.entries(workers)) {
    const env = { FLEET_WORKER_TOKEN: token, ANTHROPIC_API_KEY: "model-test", ANTHROPIC_BASE_URL: base };
    const args = ["-worker", origin + "/crew", "-capacity", "1"];
    if (id === "west") {
      args.push("-templates", template);
      env.FLEET_ATOLL_URL = process.env.FLEET_TEST_ATOLL_URL || base;
      env.FLEET_ATOLL_TOKEN = process.env.FLEET_TEST_ATOLL_TOKEN || "atoll-fixture";
    }
    launch(id, args, env);
  }
  await wait("info", (i) => i.nodes.filter((n) => n.online).length === 2);
  const create = async (config) => "agents/" + (await api("agents", { workspace: ".", model, ...config }, 201)).id;
  const plain = await create({ name: "只读审阅", node: "east" });
  const box = await create({ name: "沙箱任务", node: "auto", template, workspace: "/work" });
  await api(plain + "/start", {});
  const one = await wait(plain, (a) => a.status === "running");
  assert.equal(one.assignedNode, "east");
  await api(box + "/start", {});
  const two = await wait(box, (a) => a.status === "running" && a.sandboxId, 85000);
  assert.equal(two.assignedNode, "west");
  assert.notEqual(one.pid, two.pid);
  const blocked = await create({ name: "等待容量", node: "auto" });
  await api(blocked + "/start", {}, 503);
  for (const path of [plain, box]) {
    await api(path + "/prompt", { text: path === box ? "sandbox-check · 验证沙箱工作目录。" : "检查远程任务回传。" });
    await wait(path, (a) => a.status === "running" && a.samples?.at(-1)?.rss > 0 && a.events.some((e) => e.text === "远程测试完成"));
  }
  if (process.env.FLEET_TEST_ATOLL_URL) assert(ranTool, "Bash did not report the sandbox working directory");
  const sampled = await wait(box, (a) => a.samples?.at(-1)?.container?.memory > 0 && a.samples.at(-1).container.cpu !== null, 25000);
  const sample = sampled.samples.at(-1).container;
  assert(sample.pids > 0 && sample.memoryLimit >= sample.memory && sample.cpuLimit > 0);
  assert(!(await api(plain)).samples.some((s) => s.container));
  const scrape = await fetch(origin + "/api/metrics", { headers: { Authorization: "Bearer " + admin } });
  assert.equal(scrape.status, 200);
  const metrics = await scrape.text();
  assert(metrics.includes('fleet_container_memory_working_set_bytes{agent="' + two.id + '"}'));
  assert(!metrics.includes('fleet_container_cpu_percent{agent="' + one.id + '"}'));
  console.log("Atoll container sample", JSON.stringify(sample));
  if (!process.env.FLEET_TEST_ATOLL_URL) {
    statsUnavailable = true;
    await wait(box, (a) => a.samples?.length > 1 && !a.samples.at(-1)?.container && a.status === "running", 16000);
    const missing = await (await fetch(origin + "/api/metrics", { headers: { Authorization: "Bearer " + admin } })).text();
    assert(missing.includes('fleet_container_sample_available{agent="' + two.id + '"} 0'));
    assert(!missing.includes('fleet_container_memory_working_set_bytes{agent="' + two.id + '"}'));
  }
  await api(box + "/stop", {});
  const end = await api(box);
  assert.equal(end.status, "stopped");
  assert(end.events.some((e) => e.type === "sandbox.released"));
  if (!process.env.FLEET_TEST_ATOLL_URL) {
    assert.equal(created, 1);
    assert.equal(deleted, 1);
    // The fixture rejects the next lease. Never switch to a host session.
    await api(box + "/start", {});
    const failed = await wait(box, (a) => a.status === "failed");
    assert.equal(failed.pid, 0);
    assert.equal(failed.session, "");
    assert(failed.events.some((e) => e.type === "sandbox.failed"));
    await api(box + "/prompt", { text: "must not run" }, 409);
  }
  await stop(hub);
  for (const pid of [one.pid, two.pid]) assert.throws(() => process.kill(pid, 0), { code: "ESRCH" });
  if (process.env.FLEET_TEST_DATABASE_URL) {
    // A fresh directory proves recovery came from PostgreSQL alone. The
    // workers find the coordinator again at its old address.
    const second = await coordinator("restored", new URL(origin).host);
    const tasks = (await api("tasks")).items.length;
    const restored = await api("agents");
    for (const id of [one.id, two.id]) assert(restored.some((a) => a.id === id && a.desired === "running"));
    const until = Date.now() + 45000;
    let again = await api(plain);
    while (again.status !== "running") {
      assert(Date.now() < until, "agent was not started again: " + JSON.stringify(again.recovery));
      await delay(200);
      again = await api(plain);
    }
    assert.equal(again.assignedNode, "east");
    assert(!again.recovery && !again.events.some((e) => e.type === "run.started"));
    const idle = await api(blocked);
    assert(idle.status === "stopped" && idle.desired === "stopped" && !idle.recovery);
    assert.equal((await api("tasks")).items.length, tasks);
    await stop(second);
    console.log("PostgreSQL catalog recovery with empty data directory OK");
  }
  console.log(
    "Crew hub + 2 workers: placement, capacity, PID, prompt, telemetry, Atoll " +
      (process.env.FLEET_TEST_ATOLL_URL ? "service" : "fixture") +
      ", release and shutdown OK",
  );
} finally {
  for (const child of children) await stop(child);
  fixture.close();
  rmSync(dir, { recursive: true, force: true });
}
