import test from "node:test";
import assert from "node:assert/strict";
import { readdirSync } from "node:fs";
import { httpEndpoint } from "../lib/http.js";

const url = "https://example.test/";
test("HTTP adapter preserves UTF-8, status, response body and headers", async () => {
  const text = JSON.stringify({ csv: "Portugal,€5" });
  const reply = await httpEndpoint(event => {
    assert.deepEqual(event, { httpMethod: "POST", body: text });
    return { statusCode: 201, body: text, headers: { "cache-control": "no-store" } };
  })(new Request(url, { method: "POST", body: text }));
  assert.equal(reply.status, 201);
  assert.equal(reply.headers.get("cache-control"), "no-store");
  assert.equal(await reply.text(), text);
});

test("all reporting endpoints run as native functions and reject unsupported methods", async () => {
  const dir = new URL("../netlify/functions/", import.meta.url);
  const files = readdirSync(dir).filter(name => name.endsWith(".js"));
  assert.ok(files.includes("fetch-ios.js"));
  for (const file of files) {
    const mod = await import(new URL(file, dir));
    assert.equal(mod.handler, undefined, file);
    const res = await mod.default(new Request(url, { method: "PUT" }));
    assert.ok(res instanceof Response, file);
    assert.ok([400, 405].includes(res.status), file);
  }
});

test("refresh accepts an empty selection and preserves JSON and CORS", async () => {
  const { default: refresh } = await import("../netlify/functions/refresh.js");
  const res = await refresh(new Request(url, { method: "POST", body: '{"sources":[]}' }));
  assert.equal(res.status, 200);
  assert.equal(res.headers.get("content-type"), "application/json");
  assert.equal(res.headers.get("access-control-allow-origin"), "*");
  assert.deepEqual((await res.json()).results, {});
});
