#!/usr/bin/env node

import assert from "node:assert/strict";
import { spawnSync } from "node:child_process";
import { createServer } from "node:http";
import { mkdtempSync, readFileSync, rmSync, statSync, writeFileSync } from "node:fs";
import { tmpdir } from "node:os";
import { resolve } from "node:path";
import test from "node:test";
import { assetGatewayRssEvidence, chatPayload, createMockServer, createRequestSpool, HarnessFailure, MockState, seed, smallChat, streamChat, waitForPriorArchivePhase, waitForTextRouteRecovery } from "./benchmark-memory.ts";
import { StreamStartBarrier } from "./benchmark-stream-barrier.ts";
import { DatabaseSync } from "node:sqlite";
import { FirstSoakFailureEvidence, readSoakFailureClassification } from "./benchmark-soak-diagnostics.ts";

const benchmarkEntry = resolve(import.meta.dirname, "./benchmark-memory.ts");
const factoryEntry = resolve(import.meta.dirname, "../../src/http_settings/factory.rs");

test("asset measurement waits for both prior CAS writers and SQL projection, and refuses absent metrics", async () => {
  const directory = mkdtempSync(resolve(tmpdir(), "mtc-archive-phase-"));
  const path = resolve(directory, "phase.db");
  const database = new DatabaseSync(path);
  database.exec("CREATE TABLE conversation_projection_outbox(projected_at INTEGER); INSERT INTO conversation_projection_outbox VALUES(NULL)");
  let reads = 0;
  let omitGauge = false;
  const server = createServer((request, response) => {
    assert.equal(request.headers.authorization, "Bearer synthetic-phase-token");
    reads += 1;
    if (reads >= 2) database.exec("UPDATE conversation_projection_outbox SET projected_at = 1");
    response.writeHead(200, { "content-type": "text/plain" });
    response.end([
      `memeloop_token_center_background_work_items{queue="proxy_archive_streams",state="active"} ${reads < 3 ? 1 : 0}`,
      'memeloop_token_center_deferred_persistence_jobs 0',
      'memeloop_token_center_request_persistence_jobs 0',
      ...(omitGauge ? [] : ['memeloop_token_center_background_work_items{queue="proxy_lifecycles",state="active"} 0']),
    ].join("\n"));
  });
  try {
    await new Promise<void>((done) => server.listen(0, "127.0.0.1", done));
    const address = server.address();
    assert.ok(address && typeof address !== "string");
    const url = `http://127.0.0.1:${address.port}`;
    const drained = await waitForPriorArchivePhase(path, url, "synthetic-phase-token");
    assert.ok(reads >= 3, "finished SQL projection alone cannot release a live writer");
    assert.equal(drained.pending_projections, 0);
    assert.deepEqual(Object.values(drained.gauges), [0, 0, 0, 0]);
    omitGauge = true;
    await assert.rejects(waitForPriorArchivePhase(path, url, "synthetic-phase-token"), /gauge absent: lifecycles/u);
  } finally {
    await new Promise<void>((done) => server.close(() => done()));
    database.close();
    rmSync(directory, { recursive: true, force: true });
  }
});

test("memory roles use a real owner-private journal directory rather than the production default", () => {
  const temporary = mkdtempSync(resolve(tmpdir(), "mtc-memory-spool-"));
  try {
    const spool = createRequestSpool(temporary);
    assert.equal(spool, resolve(temporary, "request-spool"));
    assert.equal(statSync(spool).mode & 0o777, 0o700);
    const receipt = resolve(spool, "write-probe");
    writeFileSync(receipt, "owned", { mode: 0o600, flag: "wx" });
    assert.equal(readFileSync(receipt, "utf8"), "owned");
    const source = readFileSync(benchmarkEntry, "utf8");
    assert.match(source, /MTC_RESPONSES_REQUEST_SPOOL_PATH: requestSpool/u);
    assert.match(source, /startRole\(binary, role, ports\[role\]!, environment, log\)/u);
  } finally {
    rmSync(temporary, { recursive: true, force: true });
  }
});

test("memory mock does not retire connections behind the configurable gateway pool", () => {
  const server = createMockServer();
  const source = readFileSync(factoryEntry, "utf8");
  assert.match(source, /\.pool_idle_timeout\(\s*effective\s*\.pool_idle_timeout_ms\s*\.value\s*\.map\(Duration::from_millis\)/u);
  assert.equal(server.keepAliveTimeout, 0, "mock must not impose an idle deadline on an unlimited configured pool");
  assert.ok(server.keepAliveTimeoutBuffer > 0, "mock keep-alive retirement must retain a positive scheduling buffer");
  assert.ok(server.headersTimeout > server.keepAliveTimeout + server.keepAliveTimeoutBuffer, "header deadline must not retire a keep-alive socket first");
  assert.ok(server.requestTimeout > server.headersTimeout, "complete-request deadline must contain the header deadline");
  assert.equal(server.maxRequestsPerSocket, 0, "the mock must not impose an unrelated request-count retirement boundary");
});

test("first soak failure evidence is frozen before repeated cooldown failures", () => {
  const evidence = new FirstSoakFailureEvidence();
  let reads = 0;
  evidence.capture(() => { reads += 1; return { status: 502, code: "upstream_transport" }; });
  for (let index = 0; index < 99; index += 1) evidence.capture(() => { reads += 1; return { status: 503 }; });
  assert.equal(reads, 1);
  assert.equal(evidence.value?.status, 502);
  assert.equal(evidence.value?.code, "upstream_transport");
  const failedRead = new FirstSoakFailureEvidence();
  failedRead.capture(() => { throw new Error("secret diagnostic error"); });
  assert.equal(failedRead.value?.reason, "first_failure_capture_unavailable");
  assert.ok(!JSON.stringify(failedRead.value).includes("secret"));
  const source = readFileSync(benchmarkEntry, "utf8");
  assert.match(source, /check\("soak request failures", soak.failures, "==", 0, soak.failures === 0\)/u);
  assert.match(source, /failures \+= 1; firstFailureEvidence\.capture\(firstFailure\)/u);
});

test("soak classification reads are tenant/time bounded and omit payloads", () => {
  const temporary = mkdtempSync(resolve(tmpdir(), "mtc-soak-classification-"));
  const path = resolve(temporary, "fixture.db");
  const database = new DatabaseSync(path);
  try {
    database.exec(`
      CREATE TABLE tenants(id TEXT, external_id TEXT);
      CREATE TABLE upstream_accounts(id TEXT, tenant_id TEXT, credential TEXT);
      CREATE TABLE upstream_account_health(upstream_account_id TEXT, consecutive_failures INTEGER, cooldown_until INTEGER, last_failure_kind TEXT, updated_at INTEGER);
      CREATE TABLE request_records(id TEXT, tenant_id TEXT, status_code INTEGER, error_code TEXT, created_at INTEGER, completed_at INTEGER, upstream_account_id TEXT, request_payload TEXT);
      INSERT INTO tenants VALUES ('bench', 'memory-benchmark'), ('other', 'other');
      INSERT INTO upstream_accounts VALUES ('account', 'bench', 'credential-secret'), ('foreign', 'other', 'foreign-secret');
      INSERT INTO upstream_account_health VALUES ('account', 1, 5000, 'transport', 200), ('foreign', 1, 5000, 'transport', 200);
      INSERT INTO request_records VALUES ('first-failure', 'bench', 502, 'upstream_transport', 200, 210, 'account', 'payload-secret');
      INSERT INTO request_records VALUES ('foreign-failure', 'other', 502, 'upstream_transport', 200, 210, 'foreign', 'foreign-secret');
      INSERT INTO request_records VALUES ('old-failure', 'bench', 502, 'upstream_transport', 1, 2, 'account', 'old-secret');
    `);
    const before = database.prepare("SELECT COUNT(*) AS count FROM request_records").get();
    const evidence = readSoakFailureClassification(path, 100);
    assert.equal(evidence.available, true);
    const rendered = JSON.stringify(evidence);
    assert.ok(rendered.includes("first-failure"));
    assert.ok(rendered.includes("upstream_transport"));
    for (const forbidden of ["foreign", "old-failure", "secret", "request_payload", "credential"]) assert.ok(!rendered.includes(forbidden));
    assert.deepEqual(database.prepare("SELECT COUNT(*) AS count FROM request_records").get(), before);
  } finally {
    database.close();
    rmSync(temporary, { recursive: true, force: true });
  }
});

test("TypeScript CLI exposes the memory harness without a shell wrapper", () => {
  const result = spawnSync(process.execPath, [benchmarkEntry, "--help"], { encoding: "utf8", shell: false });
  assert.equal(result.status, 0, result.stderr);
  assert.match(result.stdout, /^Usage: benchmark-memory\.ts /u);
});

test("TypeScript CLI preserves prerequisite exit code and report evidence", () => {
  const temporary = mkdtempSync(resolve(tmpdir(), "mtc-memory-cli-test-"));
  try {
    const output = resolve(temporary, "report.json");
    const missingBinary = resolve(temporary, "missing-binary");
    const result = spawnSync(process.execPath, [benchmarkEntry, "--profile", "short", "--binary", missingBinary, "--output", output], { encoding: "utf8", shell: false });
    assert.equal(result.status, 3);
    const report = JSON.parse(readFileSync(output, "utf8")) as Record<string, unknown>;
    assert.equal(report.exit_code, 3);
    assert.equal(report.error_kind, "prerequisite");
    assert.equal(report.binary, missingBinary);
    assert.equal(report.passed, false);
  } finally {
    rmSync(temporary, { force: true, recursive: true });
  }
});

test("asset gateway gate uses elevated phase start, not original idle", () => {
  const evidence = assetGatewayRssEvidence(180, 150, 40); assert.equal(evidence.gateway_phase_delta_rss_mib, 30); assert.equal(evidence.gateway_cumulative_delta_from_original_idle_mib, 140); assert.ok(evidence.gateway_phase_delta_rss_mib <= 96); assert.ok(evidence.gateway_cumulative_delta_from_original_idle_mib > 96);
});
test("asset gateway phase delta never reports negative growth", () => assert.equal(assetGatewayRssEvidence(149, 150, 40).gateway_phase_delta_rss_mib, 0));

test("stream start barrier releases only after every configured stream arrives", async () => {
  const barrier = new StreamStartBarrier(3, 1_000);
  let released = false;
  const first = barrier.arrive().then((value) => { released = value; return value; });
  await Promise.resolve();
  assert.equal(released, false);
  const second = barrier.arrive();
  await Promise.resolve();
  assert.equal(released, false);
  const third = barrier.arrive();
  assert.deepEqual(await Promise.all([first, second, third]), [true, true, true]);
  assert.deepEqual(barrier.evidence(), { required: 3, admitted: 3, released: true, failure: null });
});

test("stream start barrier releases every waiter after a client disconnect", async () => {
  const barrier = new StreamStartBarrier(3, 1_000);
  const controller = new AbortController();
  const first = barrier.arrive();
  const disconnected = barrier.arrive(controller.signal);
  controller.abort();
  assert.deepEqual(await Promise.all([first, disconnected]), [false, false]);
  assert.deepEqual(barrier.evidence(), { required: 3, admitted: 2, released: true, failure: "client_disconnected" });
});

test("stream start barrier releases waiters after its bounded timeout", async () => {
  const barrier = new StreamStartBarrier(2, 1);
  assert.equal(await barrier.arrive(), false);
  assert.deepEqual(barrier.evidence(), { required: 2, admitted: 1, released: true, failure: "timeout" });
});

test("every benchmark route explicitly confirms its custom model", async () => {
  const requests: Array<[string, Record<string, any>]> = [];
  const requestJson = async (_url: string, _method: string, path: string, _token: string, payload?: unknown): Promise<Record<string, any>> => { requests.push([path, payload as Record<string, any>]); if (path === "/internal/v1/upstreams") return { id: `upstream-${requests.length}` }; if (path === "/internal/v1/model-routes") return { id: `route-${requests.length}` }; if (path === "/internal/v1/keys") return { key: "mts_test" }; return {}; };
  const key = await seed("http://control.invalid", "http://gateway.invalid", "service-token", "http://mock.invalid", requestJson, async () => 1); assert.equal(key, "mts_test"); const routes = requests.filter(([path]) => path === "/internal/v1/model-routes").map(([, payload]) => payload); assert.equal(routes.length, 4); assert.deepEqual(new Set(routes.map((route) => route.protocol)), new Set(["openai", "generation"])); const keyPayload = requests.find(([path]) => path === "/internal/v1/keys")![1]; assert.equal(keyPayload.route_ids.length, 4); assert.equal(keyPayload.policy.enforcement_mode, "metered_unlimited"); assert.ok(!("allowed_models" in keyPayload.policy)); for (const route of routes) { assert.equal(route.custom_model_confirmed, true); assert.equal(route.priority, 0); } const responsesUpstream = requests.filter(([path]) => path === "/internal/v1/upstreams").map(([, payload]) => payload).find((payload) => payload.config?.image_api_mode === "responses-tool"); assert.equal(responsesUpstream?.config.image_main_model, "gpt-5.6-sol");
});

test("stream fixture exercises the streaming proxy path with valid Chat SSE", async () => {
  const server = createMockServer(new MockState()); await new Promise<void>((done) => server.listen(0, "127.0.0.1", done)); try { const address = server.address(); assert.ok(address && typeof address !== "string"); const response = await fetch(`http://127.0.0.1:${address.port}/v1/chat/completions`, { method: "POST", headers: { "content-type": "application/json" }, body: JSON.stringify(chatPayload("stream", 4096)) }); assert.equal(response.status, 200); assert.equal(response.headers.get("content-type"), "text/event-stream"); const body = Buffer.from(await response.arrayBuffer()); assert.equal(body.length, 4096); const text = body.toString("utf8"); assert.match(text, /"id":"chatcmpl-memory-stream"/u); assert.match(text, /"finish_reason":"stop"/u); assert.match(text, /"prompt_tokens":2,"completion_tokens":1,"total_tokens":3/u); assert.ok(text.endsWith("data: [DONE]\n\n")); } finally { await new Promise<void>((done) => server.close(() => done())); }
});

test("soak chat uses bounded node:http requests instead of Undici fetch", async () => {
  const server = createMockServer(new MockState()); await new Promise<void>((done) => server.listen(0, "127.0.0.1", done)); const originalFetch = globalThis.fetch; globalThis.fetch = () => { throw new Error("Undici fetch must not be used by soak chat"); }; try { const address = server.address(); assert.ok(address && typeof address !== "string"); for (let index = 0; index < 25; index += 1) assert.ok(await smallChat(`http://127.0.0.1:${address.port}`, "test-key") > 0); } finally { globalThis.fetch = originalFetch; await new Promise<void>((done) => server.close(() => done())); }
});

test("soak waits for the intentional response-limit breaker to recover", async () => {
  let attempts = 0;
  const evidence = await waitForTextRouteRecovery(async () => {
    attempts += 1;
    if (attempts < 3) throw new HarnessFailure('small chat failed with HTTP 503: {"error":{"message":"no healthy upstream is currently available","type":"upstream_error"}}');
    return 1;
  }, 1_000, 0);
  assert.equal(evidence.attempts, 3);
  assert.equal(evidence.temporarily_unavailable, 2);
  assert.ok(evidence.duration_seconds >= 0);
});

test("soak recovery fails closed for an unrelated upstream error", async () => {
  await assert.rejects(waitForTextRouteRecovery(async () => { throw new HarnessFailure('small chat failed with HTTP 503: {"error":{"message":"maintenance"}}'); }, 1_000, 0), /maintenance/u);
});

test("large stream is counted incrementally without Undici or body aggregation", async () => {
  const server = createMockServer(new MockState()); await new Promise<void>((done) => server.listen(0, "127.0.0.1", done)); const originalFetch = globalThis.fetch; globalThis.fetch = () => { throw new Error("Undici fetch must not be used by stream chat"); }; try { const address = server.address(); assert.ok(address && typeof address !== "string"); assert.equal(await streamChat(`http://127.0.0.1:${address.port}`, "test-key", 4 * 1024 * 1024), 4 * 1024 * 1024); } finally { globalThis.fetch = originalFetch; await new Promise<void>((done) => server.close(() => done())); }
});

test("control scale route traversal keeps the full fixture and rejects duplicate or missing rows", async () => {
  const { readControlScalePages } = await import("./benchmark-memory.ts");
  const requests: string[] = [];
  const result = await readControlScalePages("/internal/v1/model-routes?limit=1000000", async (path) => {
    requests.push(path);
    const rows = requests.length === 1 ? [{ id: "b", created_at: 7 }, { id: "a", created_at: 7 }] : requests.length === 2 ? [{ id: "c", created_at: 6 }] : [];
    return { status: 200, body: Buffer.from(JSON.stringify(rows)) };
  }, 3);
  assert.equal(result.rows, 3);
  assert.equal(result.page_count, 3);
  assert.equal(result.maximum_page_rows, 2);
  assert.ok(result.response_bytes > result.maximum_response_bytes);
  assert.match(requests[1]!, /before_created_at=7&before_id=a/);
  await assert.rejects(readControlScalePages("/internal/v1/model-routes?limit=1000000", async () => ({ status: 200, body: Buffer.from('[{"id":"a","created_at":7}]') }), 3), /duplicate identity/);
  await assert.rejects(readControlScalePages("/internal/v1/model-routes?limit=1000000", async () => ({ status: 200, body: Buffer.from('[]') }), 3), /0 of 3/);
});

 test("control scale keeps cumulative coverage separate from HTTP page peaks", async () => {
  const { readControlScalePages } = await import("./benchmark-memory.ts");
  let calls = 0;
  const result = await readControlScalePages("/internal/v1/model-routes?limit=1000000", async () => {
    const start = calls++ * 100;
    const rows = start >= 201 ? [] : Array.from({ length: Math.min(100, 201 - start) }, (_, i) => ({ id: String(start + i), created_at: 1000 - start - i }));
    return { status: 200, body: Buffer.from(JSON.stringify(rows)) };
  }, 201);
  assert.equal(result.rows, 201);
  assert.equal(result.maximum_page_rows, 100);
  assert.ok(result.response_bytes > result.maximum_response_bytes);
  await assert.rejects(readControlScalePages("/internal/v1/model-routes?limit=1000000", async () => ({ status: 200, body: Buffer.from(JSON.stringify(Array.from({ length: 101 }, (_, i) => ({ id: String(i), created_at: i })))) })), /100-row page boundary/);
});
