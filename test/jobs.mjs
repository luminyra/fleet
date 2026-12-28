// Exercise the actual Fleet sandbox child and Keel SDK. Only the lease
// service and model are fixtures; no container or vendor account is needed.
import assert from "node:assert/strict";
import { randomBytes } from "node:crypto";
import { once } from "node:events";
import { createServer } from "node:http";
import { setTimeout as delay } from "node:timers/promises";

export async function jobFixture() {
  const token = randomBytes(32).toString("hex");
  const actual = process.env.FLEET_TEST_ATOLL_URL;
  if (actual && !process.env.FLEET_TEST_ATOLL_TOKEN) throw Error("missing test Atoll token");
  const template = actual ? (process.env.FLEET_TEST_ATOLL_TEMPLATE || "shell") : "job";
  const atollToken = actual ? process.env.FLEET_TEST_ATOLL_TOKEN : randomBytes(32).toString("hex");
  let launches = 0, releases = 0;
  const atoll = createServer(async (req, res) => {
    if (req.headers.authorization !== "Bearer " + atollToken) return res.writeHead(401).end();
    let body = "";
    for await (const data of req) body += data;
    res.setHeader("content-type", "application/json");
    switch (req.method + " " + req.url.split("?")[0]) {
      case "POST /v1/leases":
        assert.deepEqual(JSON.parse(body), { template: "job" });
        launches++;
        return res.end('{"id":"lease-job","state":"running"}');
      case "GET /v1/leases/lease-job":
        return res.end('{"id":"lease-job","state":"running"}');
      case "POST /v1/leases/lease-job/commands":
        assert.equal(JSON.parse(body).command, "mkdir -p /work");
        return res.end('{"id":"init"}');
      case "GET /v1/leases/lease-job/commands/init":
        return res.end('{"state":"succeeded"}');
      case "DELETE /v1/leases/lease-job":
        releases++;
        return res.writeHead(204).end();
      default:
        return res.writeHead(404).end();
    }
  });
  if (!actual) {
    atoll.listen(0, "127.0.0.1");
    await once(atoll, "listening");
  }
  let id;
  return {
    close: () => { if (!actual) atoll.close(); },
    template,
    env: {
      FLEET_ATOLL_URL: actual || "http://127.0.0.1:" + atoll.address().port,
      FLEET_ATOLL_TOKEN: atollToken,
      FLEET_JOB_GRANTS: JSON.stringify([{ app: "app", subject: "owner", token, template, model: "anthropic/test" }]),
    },
    async check(origin, admin) {
      const headers = { Authorization: "Bearer " + token };
      assert.equal((await fetch(origin + "/api/info", { headers })).status, 401);
      const url = origin + "/v1/jobs";
      assert.equal((await fetch(url + "/private", { headers: { Authorization: "Bearer " + admin } })).status, 401);
      const created = await fetch(url, {
        method: "POST", headers, body: JSON.stringify({ requestKey: "one", prompt: "回复本地测试结果" }),
        signal: AbortSignal.timeout(5000),
      });
      assert.equal(created.status, id ? 200 : 202);
      const job = await created.json();
      if (id) assert.equal(job.id, id);
      id = job.id;
      for (let i = 0; i < (actual ? 900 : 150); i++) {
        const current = await (await fetch(url + "/" + id, { headers })).json();
        if (["starting","running"].includes(current.status)) {
          await delay(100);
          continue;
        }
        assert.equal(current.status, "succeeded");
        assert.equal(current.result, "本地模拟响应，已收到测试任务。");
        const { events } = await (await fetch(url + "/" + id + "/events?after=1", { headers })).json();
        assert.deepEqual(events.map(e => e.status), ["running","succeeded"]);
        if (!actual) {
          assert.equal(launches, 1);
          assert.equal(releases, 1);
        }
        return;
      }
      throw Error("timeout waiting for Fleet sandbox job");
    },
  };
}
