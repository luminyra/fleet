import { createServer } from "node:http";
import { spawn } from "node:child_process";
import { once } from "node:events";
import { randomBytes } from "node:crypto";
import { mkdtempSync, mkdirSync, rmSync } from "node:fs";
import { tmpdir } from "node:os";
import assert from "node:assert/strict";
import { client } from "./client.mjs";
import { jobFixture } from "./jobs.mjs";

// Run from the Fleet module after building both binaries.
const dir = mkdtempSync(tmpdir() + "/fleet-");
mkdirSync(dir + "/work");
const token = randomBytes(32).toString("hex");
const mock = createServer((req, res) => {
  req.resume();
  res.writeHead(200, { "content-type": "text/event-stream" });
  for (const item of [
    {
      type: "message_start",
      message: {
        id: "msg_test",
        type: "message",
        role: "assistant",
        model: "test",
        content: [],
        usage: { input_tokens: 20, output_tokens: 0 },
      },
    },
    { type: "content_block_start", index: 0, content_block: { type: "text", text: "" } },
    { type: "content_block_delta", index: 0, delta: { type: "text_delta", text: "本地模拟响应，已收到测试任务。" } },
    { type: "content_block_stop", index: 0 },
    { type: "message_delta", delta: { stop_reason: "end_turn" }, usage: { output_tokens: 12 } },
    { type: "message_stop" },
  ])
    res.write("event: " + item.type + "\ndata: " + JSON.stringify(item) + "\n\n");
  res.end();
});
mock.listen(0, "127.0.0.1");
await once(mock, "listening");
const jobs = await jobFixture();
const args = [
  "-templates", jobs.template,
  "-keel",
  process.cwd() + "/bin/keel",
  "-root",
  dir + "/work",
  "-data",
  dir + "/state",
  "-models",
  "anthropic/test",
  "-listen",
  "127.0.0.1:0",
];
const env = {
  ...jobs.env,
  PATH: process.env.PATH,
  FLEET_TOKEN: token,
  ANTHROPIC_API_KEY: "local-fixture",
  ANTHROPIC_BASE_URL: "http://127.0.0.1:" + mock.address().port,
};
let proc, url;
async function launch() {
  proc = spawn("./bin/fleet", args, { env });
  const log = (await once(proc.stderr, "data"))[0].toString();
  url = log.match(/http:\/\/127.0.0.1:\d+/)?.[0];
  assert(url, log);
}
async function stop() {
  const exit = once(proc, "exit");
  proc.kill("SIGTERM");
  assert.equal((await exit)[0], 0);
}
const { api, wait } = client(() => url, token);
try {
  await launch();
  for (const path of ["/", "/index.html"]) assert.equal((await fetch(url + path)).status, 404);
  assert.equal((await fetch(url + "/api/info")).status, 401);
  await jobs.check(url, token);
  const { root, models } = await api("info");
  let id;
  for (const name of ["文档校对", "代码审阅"]) {
    const agent = await api("agents", { name, workspace: root, model: models[0] }, 201);
    assert.equal(agent.name, name);
    id = agent.id;
  }
  const path = "agents/" + id;
  await api(path + "/start", {});
  const { pid } = await wait(path, (a) => a.status === "running");
  await api(path + "/prompt", { text: "检查本地测试任务是否可以正常返回。" });
  await wait(path, (a) => a.samples?.length >= 3 && a.events.some((e) => e.text === "本地模拟响应，已收到测试任务。"));
  await stop();
  assert(Number.isInteger(pid) && pid > 1);
  assert.throws(() => process.kill(pid, 0), { code: "ESRCH" });
  await launch();
  await jobs.check(url, token);
  const agents = await api("agents");
  assert.equal(agents.length, 2);
  // Only the agent that was running comes back, without its earlier run.
  const back = await wait(path, (a) => a.status === "running");
  assert(back.desired === "running" && !back.recovery && !back.events.some((e) => e.type === "run.started"));
  const other = agents.find((a) => a.id !== id);
  assert(other.status === "stopped" && other.desired === "stopped" && !other.pid);
  assert.equal((await api("tasks")).items.length, 1);
  await stop();
  console.log("Fleet API → Keel → local SSE, process cleanup and persisted recovery OK");
} catch (e) {
  console.error(e.message.replaceAll(token, "[redacted]").slice(0, 500));
  process.exitCode = 1;
} finally {
  if (proc?.exitCode === null && proc.signalCode === null) {
    const done = once(proc, "exit");
    proc.kill();
    await done;
  }
  mock.close();
  jobs.close();
  rmSync(dir, { recursive: true, force: true });
}
