import assert from "node:assert/strict";
import { setTimeout as delay } from "node:timers/promises";

// The server gets a new port after each restart.
export function client(origin, admin) {
  async function api(path, body, status = body ? 204 : 200) {
    const res = await fetch(origin() + "/api/" + path, {
      method: body ? "POST" : "GET",
      headers: { Authorization: "Bearer " + admin },
      body: JSON.stringify(body),
      signal: AbortSignal.timeout(25000),
    });
    assert.equal(res.status, status, path + " returned " + res.status);
    if (status === 200 || status === 201) return res.json();
  }
  async function wait(path, ok, ms = 15000) {
    const until = Date.now() + ms;
    while (Date.now() < until) {
      const value = await api(path);
      if (ok(value)) return value;
      if (value.status === "failed") throw Error("agent failed: " + value.events.map((e) => e.type + " " + e.text).join(", "));
      await delay(150);
    }
    throw Error("timeout waiting for " + path);
  }
  return { api, wait };
}
