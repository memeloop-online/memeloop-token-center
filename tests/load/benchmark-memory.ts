#!/usr/bin/env node
/** Reproducible gateway/worker RSS and streaming acceptance harness. */

import { spawn, spawnSync, type ChildProcess } from "node:child_process";
import { createHash, randomUUID } from "node:crypto";
import { accessSync, constants, existsSync, mkdirSync, mkdtempSync, readFileSync, readdirSync, rmSync, statSync, writeFileSync } from "node:fs";
import { createServer, request as httpRequest, type IncomingMessage, type RequestOptions, type Server, type ServerResponse } from "node:http";
import { request as httpsRequest } from "node:https";
import { cpus, totalmem, arch, release } from "node:os";
import { dirname, relative, resolve } from "node:path";
import { setTimeout as delay } from "node:timers/promises";
import { fileURLToPath } from "node:url";
import { DatabaseSync } from "node:sqlite";
import { StreamStartBarrier } from "./benchmark-stream-barrier.ts";
import { FirstSoakFailureEvidence, readSoakFailureClassification } from "./benchmark-soak-diagnostics.ts";

export const MIB = 1024 * 1024;
export const NATIVE_MMAP_THRESHOLD_BYTES = 64 * 1024;

// Match the glibc setting in the production runtime images.
export function nativeAllocatorEnvironment(): { GLIBC_TUNABLES: string } {
  return { GLIBC_TUNABLES: `glibc.malloc.mmap_threshold=${NATIVE_MMAP_THRESHOLD_BYTES}` };
}

export const FORMER_RESPONSE_LIMIT_BYTES = 64 * MIB;
export const MP4_PREFIX = Buffer.from("000000186674797069736f6d0000020069736f6d69736f32", "hex");
export const ASSET_RANGE_START = 32;
export const ASSET_RANGE_BYTES = 4096;
const ASSET_DOWNLOAD_CHUNK_BYTES = 256 * 1024;
// The gateway's generic reqwest pool retires idle connections after 30 seconds.
// Keep the in-process benchmark upstream alive well beyond that boundary so
// the memory gate measures the service rather than Node's shorter defaults.
const MOCK_KEEP_ALIVE_TIMEOUT_MS = 0;
const MOCK_KEEP_ALIVE_TIMEOUT_BUFFER_MS = 5_000;
const MOCK_HEADERS_TIMEOUT_MS = 130_000;
const MOCK_REQUEST_TIMEOUT_MS = 300_000;
type Obj = Record<string, any>;

export class HarnessFailure extends Error {}
export class PrerequisiteFailure extends Error {}

const round = (value: number, digits = 3): number => Number(value.toFixed(digits));
const percentile = (values: number[], fraction: number): number => values.length ? [...values].sort((a, b) => a - b)[Math.max(0, Math.min(values.length - 1, Math.ceil(fraction * values.length) - 1))]! : 0;

export function processMemory(pid: number): Obj {
  let status: string; try { status = readFileSync(`/proc/${pid}/status`, "utf8"); } catch { throw new HarnessFailure(`process ${pid} exited while memory was sampled`); }
  let smaps = ""; try { smaps = readFileSync(`/proc/${pid}/smaps_rollup`, "utf8"); } catch { /* optional */ }
  return processMemoryFromProc(status, smaps);
}

export function processMemoryFromProc(status: string, smaps: string): Obj {
  const statusMib = (name: string): number => Number(new RegExp(`^${name}:\\s+(\\d+)`, "mu").exec(status)?.[1] ?? 0) / 1024;
  const smapsMib = (name: string): number => Number(new RegExp(`^${name}:\\s+(\\d+)`, "mu").exec(smaps)?.[1] ?? 0) / 1024;
  return {
    rss_mib: statusMib("VmRSS"),
    high_water_mib: statusMib("VmHWM"),
    pss_mib: smapsMib("Pss"),
    rss_anon_mib: statusMib("RssAnon"),
    rss_file_mib: statusMib("RssFile"),
    rss_shmem_mib: statusMib("RssShmem"),
    data_mib: statusMib("VmData"),
    swap_mib: statusMib("VmSwap"),
    pss_anon_mib: smapsMib("Pss_Anon"),
    pss_file_mib: smapsMib("Pss_File"),
    pss_shmem_mib: smapsMib("Pss_Shmem"),
    private_clean_mib: smapsMib("Private_Clean"),
    private_dirty_mib: smapsMib("Private_Dirty"),
    shared_clean_mib: smapsMib("Shared_Clean"),
    shared_dirty_mib: smapsMib("Shared_Dirty"),
    anonymous_mib: smapsMib("Anonymous"),
  };
}

export class Sampler {
  readonly samples: Obj[] = []; private timer?: NodeJS.Timeout; private started = 0; private failure?: Error; private readonly pids: Record<string, number>; private readonly intervalMs: number;
  constructor(pids: Record<string, number>, intervalMs = 50) { this.pids = pids; this.intervalMs = intervalMs; }
  start(): void { this.started = performance.now(); const sample = (): void => { try { const item: Obj = { elapsed_seconds: (performance.now() - this.started) / 1000 }; for (const [name, pid] of Object.entries(this.pids)) item[name] = processMemory(pid); this.samples.push(item); } catch (error) { this.failure = error instanceof Error ? error : new Error(String(error)); if (this.timer) clearInterval(this.timer); } }; sample(); this.timer = setInterval(sample, this.intervalMs); }
  stop(): void { if (this.timer) clearInterval(this.timer); if (this.failure) throw this.failure; }
  maxCurrentRss(name: string): number { return Math.max(0, ...this.samples.map((sample) => Number(sample[name]?.rss_mib ?? 0))); }
  lifetimeHighWaterEvidence(name: string): Obj { const start = Number(this.samples[0]?.[name]?.high_water_mib ?? 0); const end = Number(this.samples.at(-1)?.[name]?.high_water_mib ?? 0); return { start_rss_mib: round(start), end_rss_mib: round(end), growth_mib: round(Math.max(0, end - start)) }; }
}

async function withSampler<T>(pids: Record<string, number>, operation: (sampler: Sampler) => Promise<T>, intervalMs = 50): Promise<T> { const sampler = new Sampler(pids, intervalMs); sampler.start(); try { return await operation(sampler); } finally { sampler.stop(); } }
async function memorySummary(pid: number, durationMs = 1000, intervalMs = 100): Promise<Obj> { const samples: Obj[] = []; const deadline = performance.now() + durationMs; while (performance.now() < deadline) { samples.push(processMemory(pid)); await delay(intervalMs); } const rss = samples.map((item) => item.rss_mib as number); const pss = samples.map((item) => item.pss_mib as number).filter((value) => value > 0); return { rss_mib_median: round(percentile(rss, 0.5)), rss_mib_p95: round(percentile(rss, 0.95)), rss_mib_max: round(Math.max(...rss)), pss_mib_median: pss.length ? round(percentile(pss, 0.5)) : 0, lifetime_high_water_rss_mib: round(Math.max(...samples.map((item) => item.high_water_mib as number))), sample_count: samples.length }; }

export function assetGatewayRssEvidence(phasePeakRssMib: number, phaseStartRssMib: number, originalIdleRssMib: number): Obj { return { gateway_phase_delta_rss_mib: round(Math.max(0, phasePeakRssMib - phaseStartRssMib)), gateway_cumulative_delta_from_original_idle_mib: round(Math.max(0, phasePeakRssMib - originalIdleRssMib)) }; }
function rssSlope(samples: Obj[], name: string): number { if (samples.length < 3) return 0; const tail = samples.slice(Math.floor(samples.length / 3)); const xs = tail.map((sample) => Number(sample.elapsed_seconds)); const ys = tail.map((sample) => Number(sample[name].rss_mib)); const meanX = xs.reduce((a, b) => a + b, 0) / xs.length; const meanY = ys.reduce((a, b) => a + b, 0) / ys.length; const denominator = xs.reduce((sum, value) => sum + (value - meanX) ** 2, 0); return denominator ? xs.reduce((sum, x, index) => sum + (x - meanX) * (ys[index]! - meanY), 0) / denominator * 60 : 0; }

export class MockState {
  assets = new Map<string, number>();
  imageRawBytes = 11 * MIB;
  imageItemCount = 10;
  standardImageRequests = 0;
  responsesToolImageRequests = 0;
  activeStreams = 0;
  peakStreams = 0;
  streamStartBarrier?: StreamStartBarrier;

  begin(): void { this.activeStreams += 1; this.peakStreams = Math.max(this.peakStreams, this.activeStreams); }
  end(): void { this.activeStreams -= 1; }
  resetStreamPeak(): void { if (this.activeStreams) throw new HarnessFailure("cannot reset mock concurrency while a stream is active"); this.peakStreams = 0; }
  armStreamStartBarrier(required: number, timeoutMs: number): StreamStartBarrier {
    if (this.streamStartBarrier && !this.streamStartBarrier.evidence().released) throw new HarnessFailure("cannot replace an active stream start barrier");
    this.streamStartBarrier = new StreamStartBarrier(required, timeoutMs);
    return this.streamStartBarrier;
  }

  async waitForStreamStart(request: IncomingMessage, response: ServerResponse, barrier: StreamStartBarrier | undefined): Promise<boolean> {
    if (!barrier) return true;
    const controller = new AbortController();
    const abort = (): void => controller.abort();
    request.once("aborted", abort);
    response.once("close", abort);
    try {
      return await barrier.arrive(controller.signal);
    } finally {
      request.off("aborted", abort);
      response.off("close", abort);
    }
  }
}

async function requestJson(request: IncomingMessage): Promise<Obj> { const chunks: Buffer[] = []; for await (const chunk of request) chunks.push(Buffer.from(chunk)); const value = JSON.parse(Buffer.concat(chunks).toString("utf8") || "{}"); if (typeof value !== "object" || value === null || Array.isArray(value)) throw new Error("body is not an object"); return value as Obj; }
function jsonResponse(response: ServerResponse, status: number, value: unknown): void { const body = Buffer.from(JSON.stringify(value)); response.writeHead(status, { "content-type": "application/json", "content-length": body.length }); response.end(body); }
async function streamBytes(response: ServerResponse, state: MockState, total: number, chunkSize: number, delayMs: number, contentType = "application/octet-stream", prefix = Buffer.alloc(0)): Promise<void> {
  state.begin();
  try {
    response.writeHead(200, { "content-type": contentType, "content-length": total });
    let remaining = total;
    if (prefix.length) { response.write(prefix); remaining -= prefix.length; }
    const block = Buffer.alloc(Math.min(chunkSize, remaining), "x");
    while (remaining > 0 && !response.destroyed) {
      const take = Math.min(block.length, remaining);
      if (!response.write(block.subarray(0, take))) {
        await new Promise<void>((done) => {
          const drained = (): void => { response.off("close", closed); done(); };
          const closed = (): void => { response.off("drain", drained); done(); };
          response.once("drain", drained);
          response.once("close", closed);
        });
      }
      remaining -= take;
      if (delayMs) await delay(delayMs);
    }
    if (!response.destroyed) response.end();
  } finally { state.end(); }
}

async function streamAssetBytes(request: IncomingMessage, response: ServerResponse, state: MockState, total: number): Promise<void> {
  const rawRange = request.headers.range;
  let start = 0;
  let end = total - 1;
  let status = 200;
  if (rawRange !== undefined) {
    const match = /^bytes=(\d+)-(\d*)$/u.exec(rawRange);
    if (!match) {
      response.writeHead(416, { "content-range": `bytes */${total}`, "content-length": 0, "accept-ranges": "bytes" });
      response.end();
      return;
    }
    start = Number(match[1]);
    end = match[2] ? Math.min(Number(match[2]), total - 1) : total - 1;
    if (!Number.isSafeInteger(start) || !Number.isSafeInteger(end) || start > end || start >= total) {
      response.writeHead(416, { "content-range": `bytes */${total}`, "content-length": 0, "accept-ranges": "bytes" });
      response.end();
      return;
    }
    status = 206;
  }
  const length = end - start + 1;
  const headers: Record<string, string | number> = {
    "content-type": "video/mp4",
    "content-length": length,
    "accept-ranges": "bytes",
  };
  if (status === 206) headers["content-range"] = `bytes ${start}-${end}/${total}`;
  state.begin();
  try {
    response.writeHead(status, headers);
    let position = start;
    if (position < MP4_PREFIX.length) {
      const prefixEnd = Math.min(end + 1, MP4_PREFIX.length);
      response.write(MP4_PREFIX.subarray(position, prefixEnd));
      position = prefixEnd;
    }
    const block = Buffer.alloc(ASSET_DOWNLOAD_CHUNK_BYTES, "x");
    while (position <= end && !response.destroyed) {
      const take = Math.min(block.length, end - position + 1);
      if (!response.write(block.subarray(0, take))) {
        await new Promise<void>((done) => {
          const drained = (): void => { response.off("close", closed); done(); };
          const closed = (): void => { response.off("drain", drained); done(); };
          response.once("drain", drained);
          response.once("close", closed);
        });
      }
      position += take;
    }
    if (!response.destroyed) response.end();
  } finally { state.end(); }
}

async function writeStreamChunk(response: ServerResponse, chunk: Buffer): Promise<boolean> {
  if (response.destroyed) return false;
  if (response.write(chunk)) return true;
  await new Promise<void>((done) => {
    const drained = (): void => { response.off("close", closed); done(); };
    const closed = (): void => { response.off("drain", drained); done(); };
    response.once("drain", drained);
    response.once("close", closed);
  });
  return !response.destroyed;
}

export async function streamChatSse(request: IncomingMessage, response: ServerResponse, state: MockState, total: number, maximumFrameBytes: number, delayMs: number, barrier?: StreamStartBarrier, id = "chatcmpl-memory-stream"): Promise<void> {
  function chatSseFrame(choices: unknown[], usage?: Obj): Buffer {
    return Buffer.from(`data: ${JSON.stringify({ id, object: "chat.completion.chunk", model: "benchmark-text", choices, ...(usage ? { usage } : {}) })}\n\n`);
  }
  const finish = chatSseFrame([{ index: 0, delta: {}, finish_reason: "stop" }]);
  const usage = chatSseFrame([], { prompt_tokens: 2, completion_tokens: 1, total_tokens: 3 });
  const done = Buffer.from("data: [DONE]\n\n");
  const tailBytes = finish.length + usage.length + done.length;
  const emptyContentFrameBytes = chatSseFrame([{ index: 0, delta: { content: "" }, finish_reason: null }]).length;
  const contentBytes = total - tailBytes;
  const frameCount = Math.ceil(contentBytes / maximumFrameBytes);
  if (frameCount < 1 || contentBytes < frameCount * emptyContentFrameBytes) throw new HarnessFailure("stream byte target is too small for a valid Chat SSE response");
  const payloadBytes = contentBytes - frameCount * emptyContentFrameBytes;
  const basePayloadBytes = Math.floor(payloadBytes / frameCount);
  const extraPayloadFrames = payloadBytes % frameCount;

  state.begin();
  try {
    if (!await state.waitForStreamStart(request, response, barrier)) {
      if (!response.destroyed) response.destroy();
      return;
    }
    response.writeHead(200, { "content-type": "text/event-stream", "content-length": total });
    for (let index = 0; index < frameCount; index += 1) {
      const payloadLength = basePayloadBytes + (index < extraPayloadFrames ? 1 : 0);
      const frame = chatSseFrame([{ index: 0, delta: { content: "x".repeat(payloadLength) }, finish_reason: null }]);
      if (!await writeStreamChunk(response, frame)) return;
      if (delayMs) await delay(delayMs);
    }
    for (const frame of [finish, usage, done]) if (!await writeStreamChunk(response, frame)) return;
    response.end();
  } finally { state.end(); }
}

export function createMockServer(state = new MockState()): Server {
  const server = createServer(async (request, response) => { try {
    const path = request.url ?? "/";
    if (request.method === "POST" && path === "/v1/chat/completions") { const body = await requestJson(request); const benchmark = body.benchmark; if (benchmark?.mode === "stream" || benchmark?.mode === "oversize") { await streamChatSse(request, response, state, Number(benchmark.bytes), Math.max(4096, Math.min(Number(benchmark.chunk_bytes ?? 262144), MIB)), Number(benchmark.delay_ms ?? 0), benchmark?.mode === "stream" ? state.streamStartBarrier : undefined); return; } jsonResponse(response, 200, { id: "chatcmpl-memory-benchmark", object: "chat.completion", model: body.model ?? "benchmark-text", choices: [{ index: 0, message: { role: "assistant", content: "ok" }, finish_reason: "stop" }], usage: { prompt_tokens: 2, completion_tokens: 1, total_tokens: 3 } }); return; }
    if (request.method === "POST" && path === "/api/v3/contents/generations/tasks") { const body = await requestJson(request); const assetMib = Number(body.benchmark_asset_mib ?? 100); const id = `bench-${assetMib}-${randomUUID().slice(0, 12)}`; state.assets.set(id, assetMib * MIB); jsonResponse(response, 200, { id }); return; }
    if (request.method === "POST" && path === "/v1/images/generations") { const body = await requestJson(request); if (body.n !== state.imageItemCount) { jsonResponse(response, 400, { error: "unexpected image result count" }); return; } state.standardImageRequests += 1; const base = Math.floor(state.imageRawBytes / state.imageItemCount); const remainder = state.imageRawBytes % state.imageItemCount; const data = Array.from({ length: state.imageItemCount }, (_, index) => ({ b64_json: Buffer.alloc(base + (index < remainder ? 1 : 0), "x").toString("base64"), revised_prompt: `memory benchmark image ${index}` })); jsonResponse(response, 200, { created: 1_700_000_000, data, usage: { input_tokens: 1, output_tokens: 1, total_tokens: 2 }, provider_secret: "must-not-reach-the-client" }); return; }
    if (request.method === "POST" && path === "/v1/responses") { const body = await requestJson(request); if (body.stream !== false || body.tools?.[0]?.type !== "image_generation") { jsonResponse(response, 400, { error: "unexpected Responses image request" }); return; } state.responsesToolImageRequests += 1; jsonResponse(response, 200, { id: "resp_memory_image", output: [{ type: "image_generation_call", id: "ig_memory_image", result: Buffer.alloc(state.imageRawBytes, "x").toString("base64"), provider_secret: "must-not-reach-the-client" }], usage: { input_tokens: 1, output_tokens: 1, total_tokens: 2 } }); return; }
    const task = /^\/api\/v3\/contents\/generations\/tasks\/(.+)$/u.exec(path); if (request.method === "GET" && task) { const bytes = state.assets.get(task[1]!); if (bytes === undefined) { jsonResponse(response, 404, { error: "unknown job" }); return; } jsonResponse(response, 200, { id: task[1], status: "succeeded", duration: 1, content: { video_url: `http://${request.headers.host}/assets/${task[1]}` } }); return; }
    const asset = /^\/assets\/(.+)$/u.exec(path); if (request.method === "GET" && asset) { const bytes = state.assets.get(asset[1]!); if (bytes === undefined) { jsonResponse(response, 404, { error: "unknown asset" }); return; } await streamAssetBytes(request, response, state, bytes); return; }
    jsonResponse(response, 404, { error: "mock route not found" });
  } catch { jsonResponse(response, 400, { error: "invalid request" }); } });
  server.keepAliveTimeout = MOCK_KEEP_ALIVE_TIMEOUT_MS;
  server.keepAliveTimeoutBuffer = MOCK_KEEP_ALIVE_TIMEOUT_BUFFER_MS;
  server.headersTimeout = MOCK_HEADERS_TIMEOUT_MS;
  server.requestTimeout = MOCK_REQUEST_TIMEOUT_MS;
  server.maxRequestsPerSocket = 0;
  return server;
}

interface ApiResponse { status: number; body: Buffer; headers: Record<string, string> }
function requestForURL(target: URL, options: RequestOptions, callback: (response: IncomingMessage) => void) { if (target.protocol === "http:") return httpRequest(target, options, callback); if (target.protocol === "https:") return httpsRequest(target, options, callback); throw new HarnessFailure(`unsupported benchmark URL protocol: ${target.protocol}`); }
function responseHeaders(response: IncomingMessage): Record<string, string> { const headers: Record<string, string> = {}; for (const [name, value] of Object.entries(response.headers)) if (value !== undefined) headers[name] = Array.isArray(value) ? value.join(", ") : value; return headers; }
export function boundedResponseBodySummary(body: Buffer, maximumBytes = 1024): string {
  const sample = body.subarray(0, maximumBytes).toString("utf8").replaceAll(/[\r\n\t]+/g, " ").replaceAll(/[^\x20-\x7e]/g, "?").trim();
  return `${sample || "<empty>"}${body.length > maximumBytes ? " … [truncated]" : ""} [${body.length} bytes]`;
}
export async function apiRequest(baseUrl: string, method: string, path: string, token: string, payload?: unknown, timeoutMs = 30_000, extraHeaders: Record<string, string> = {}): Promise<ApiResponse> {
  const target = new URL(path, baseUrl); const headers: Record<string, string | number> = { authorization: `Bearer ${token}`, connection: "close", ...extraHeaders }; const body = payload === undefined ? undefined : Buffer.from(JSON.stringify(payload)); if (body) { headers["content-type"] = "application/json"; headers["content-length"] = body.length; }
  return await new Promise<ApiResponse>((resolveResponse, rejectResponse) => { const chunks: Buffer[] = []; let received = 0; let settled = false; const reject = (error: Error): void => { if (!settled) { settled = true; rejectResponse(error); } }; const request = requestForURL(target, { method, headers }, (response) => { const declared = Number(response.headers["content-length"] ?? 0); if (Number.isFinite(declared) && declared > 80 * MIB) { response.destroy(new HarnessFailure("buffered benchmark response exceeds 80 MiB")); return; } response.on("data", (raw: Buffer) => { const chunk = Buffer.from(raw); received += chunk.length; if (received > 80 * MIB) { response.destroy(new HarnessFailure("buffered benchmark response exceeds 80 MiB")); return; } chunks.push(chunk); }); response.once("aborted", () => reject(new HarnessFailure("buffered benchmark response was aborted"))); response.once("error", reject); response.once("end", () => { if (settled) return; settled = true; resolveResponse({ status: response.statusCode ?? 0, body: Buffer.concat(chunks, received), headers: responseHeaders(response) }); }); }); request.setTimeout(timeoutMs, () => request.destroy(new HarnessFailure(`${method} ${target.pathname} timed out after ${timeoutMs} ms`))); request.once("error", reject); request.end(body); });
}
export async function apiJson(baseUrl: string, method: string, path: string, token: string, payload?: unknown, expected = [200, 201, 202], timeoutMs = 30_000): Promise<Obj> { const response = await apiRequest(baseUrl, method, path, token, payload, timeoutMs); if (!expected.includes(response.status)) throw new HarnessFailure(`${method} ${path} returned HTTP ${response.status}: ${boundedResponseBodySummary(response.body)}`); try { return JSON.parse(response.body.toString("utf8")) as Obj; } catch { throw new HarnessFailure(`${method} ${path} returned non-JSON success: ${boundedResponseBodySummary(response.body)}`); } }

export function customModelRoutePayload(tenant: string, publicModel: string, upstreamAccountId: string, upstreamModel: string, protocol: string): Obj { return { tenant_external_id: tenant, public_model: publicModel, upstream_account_ids: [upstreamAccountId], upstream_model: upstreamModel, protocol, priority: 0, custom_model_confirmed: true }; }
export async function seed(controlUrl: string, gatewayUrl: string, serviceToken: string, mockUrl: string, requestJson = apiJson, proveChat = smallChat): Promise<string> {
  const tenant = "memory-benchmark";
  const upstream = async (name: string, driver: string): Promise<string> => String((await requestJson(controlUrl, "POST", "/internal/v1/upstreams", serviceToken, { tenant_external_id: tenant, name, driver, config: { base_url: mockUrl }, credential: { type: "none" } })).id);
  const textUpstream = await upstream("Memory benchmark text", "http-json"); const textRoute = await requestJson(controlUrl, "POST", "/internal/v1/model-routes", serviceToken, customModelRoutePayload(tenant, "benchmark-text", textUpstream, "benchmark-text", "openai")); await requestJson(controlUrl, "POST", "/internal/v1/prices/USD/benchmark-text", serviceToken, { input_per_million: "0.01", output_per_million: "0.02" });
  const assetUpstream = await upstream("Memory benchmark asset", "volcengine-seedance"); const assetRoute = await requestJson(controlUrl, "POST", "/internal/v1/model-routes", serviceToken, customModelRoutePayload(tenant, "benchmark-seedance", assetUpstream, "benchmark-seedance", "generation")); await requestJson(controlUrl, "POST", "/internal/v1/generation-prices/USD/benchmark-seedance", serviceToken, { billing_unit: "second", price_per_unit: "0.01" });
  const imageUpstream = await upstream("Memory benchmark image", "http-json"); const imageRoute = await requestJson(controlUrl, "POST", "/internal/v1/model-routes", serviceToken, customModelRoutePayload(tenant, "benchmark-image", imageUpstream, "benchmark-image-upstream", "generation")); await requestJson(controlUrl, "POST", "/internal/v1/generation-prices/USD/benchmark-image", serviceToken, { billing_unit: "image", price_per_unit: "0.01" });
  const responsesImageUpstream = String((await requestJson(controlUrl, "POST", "/internal/v1/upstreams", serviceToken, { tenant_external_id: tenant, name: "Memory benchmark Responses-tool image", driver: "http-json", config: { base_url: mockUrl, image_api_mode: "responses-tool", image_main_model: "gpt-5.6-sol" }, credential: { type: "none" } })).id); const responsesImageRoute = await requestJson(controlUrl, "POST", "/internal/v1/model-routes", serviceToken, customModelRoutePayload(tenant, "benchmark-responses-image", responsesImageUpstream, "gpt-image-2", "generation")); await requestJson(controlUrl, "POST", "/internal/v1/generation-prices/USD/benchmark-responses-image", serviceToken, { billing_unit: "image", price_per_unit: "0.01" });
  const issued = await requestJson(controlUrl, "POST", "/internal/v1/keys", serviceToken, { tenant_external_id: tenant, principal_external_id: "memory-benchmark-user", alias: "Memory benchmark credential", currency: "USD", initial_balance: "100000", route_ids: [textRoute.id, assetRoute.id, imageRoute.id, responsesImageRoute.id], policy: { requests_per_minute: 1_000_000, tokens_per_minute: 1_000_000_000, max_concurrency: 32, enforcement_mode: "metered_unlimited", daily_budget: null, weekly_budget: null, lifetime_budget: null } }); const key = String(issued.key); await proveChat(gatewayUrl, key); return key;
}

export function chatPayload(mode = "small", bytes = 0, delayMs = 0): Obj { const payload: Obj = { model: "benchmark-text", messages: [{ role: "user", content: "memory benchmark" }], max_tokens: 1 }; if (mode !== "small") payload.benchmark = { mode, bytes, chunk_bytes: 256 * 1024, delay_ms: delayMs }; return payload; }
export async function smallChat(url: string, key: string): Promise<number> {
  const target = new URL("/v1/chat/completions", url); const body = Buffer.from(JSON.stringify(chatPayload()));
  const response = await new Promise<ApiResponse>((resolveResponse, rejectResponse) => {
    const chunks: Buffer[] = []; let received = 0; let settled = false;
    const settleError = (error: Error): void => { if (!settled) { settled = true; rejectResponse(error); } };
    const request = httpRequest({ hostname: target.hostname, port: target.port, path: `${target.pathname}${target.search}`, method: "POST", headers: { authorization: `Bearer ${key}`, "content-type": "application/json", "content-length": body.length, connection: "close" } }, (incoming) => {
      incoming.on("data", (chunk: Buffer) => { received += chunk.length; if (received > MIB) { incoming.destroy(new HarnessFailure("small chat exceeded the 1 MiB diagnostic response limit")); return; } chunks.push(chunk); });
      incoming.once("error", settleError);
      incoming.once("end", () => { if (settled) return; settled = true; const headers: Record<string, string> = {}; for (const [name, value] of Object.entries(incoming.headers)) if (value !== undefined) headers[name] = Array.isArray(value) ? value.join(", ") : value; resolveResponse({ status: incoming.statusCode ?? 0, body: Buffer.concat(chunks, received), headers }); });
    });
    request.setTimeout(30_000, () => request.destroy(new HarnessFailure("small chat timed out after 30000 ms")));
    request.once("error", settleError); request.end(body);
  });
  if (response.status !== 200 || !response.body.length) throw new HarnessFailure(`small chat failed with HTTP ${response.status}: ${boundedResponseBodySummary(response.body, 512)}`); return response.body.length;
}
export async function waitForTextRouteRecovery(probe: () => Promise<number>, timeoutMs = 45_000, retryDelayMs = 100): Promise<Obj> {
  const started = performance.now(); const deadline = started + timeoutMs; let attempts = 0; let temporarilyUnavailable = 0;
  while (performance.now() < deadline) {
    attempts += 1;
    try { await probe(); return { attempts, temporarily_unavailable: temporarilyUnavailable, duration_seconds: round((performance.now() - started) / 1000) }; }
    catch (error) {
      const message = error instanceof HarnessFailure ? error.message : "";
      const expectedHalfOpenWait = message.startsWith("small chat failed with HTTP 503:") && message.includes('"message":"no healthy upstream is currently available"');
      if (!expectedHalfOpenWait) throw error;
      temporarilyUnavailable += 1;
      await delay(retryDelayMs);
    }
  }
  throw new HarnessFailure(`text route did not recover from the large-response delivery within ${timeoutMs} ms`);
}
export async function streamChat(url: string, key: string, bytes: number, delayMs = 0): Promise<number> {
  const target = new URL("/v1/chat/completions", url); const body = Buffer.from(JSON.stringify(chatPayload("stream", bytes, delayMs)));
  return await new Promise<number>((resolveResponse, rejectResponse) => { let received = 0; let settled = false; const reject = (error: Error): void => { if (!settled) { settled = true; rejectResponse(error); } }; const request = requestForURL(target, { method: "POST", headers: { authorization: `Bearer ${key}`, "content-type": "application/json", "content-length": body.length, connection: "close" } }, (response) => { response.on("data", (raw: Buffer) => { received += Buffer.byteLength(raw); }); response.once("aborted", () => reject(new HarnessFailure("stream response was aborted"))); response.once("error", reject); response.once("end", () => { if (settled) return; settled = true; const status = response.statusCode ?? 0; if (status !== 200 || received !== bytes) { rejectResponse(new HarnessFailure(`stream returned HTTP ${status} and ${received} bytes; expected ${bytes}`)); return; } resolveResponse(received); }); }); request.setTimeout(180_000, () => request.destroy(new HarnessFailure("stream chat timed out after 180000 ms"))); request.once("error", reject); request.end(body); });
}

function scaleUuid(namespace: number, sequence: number): string { const hex = (BigInt(namespace) << 112n | BigInt(sequence)).toString(16).padStart(32, "0"); return `${hex.slice(0, 8)}-${hex.slice(8, 12)}-${hex.slice(12, 16)}-${hex.slice(16, 20)}-${hex.slice(20)}`; }
function seedControlScale(databasePath: string, rowCount = 100_000): void {
  const database = new DatabaseSync(databasePath, { timeout: 60_000 }); database.exec("PRAGMA busy_timeout = 60000"); const tenantId = String((database.prepare("SELECT id FROM tenants WHERE external_id = ?").get("memory-benchmark") as Obj).id);
  const tenants = database.prepare("INSERT INTO tenants (id, external_id, created_at) VALUES (?, ?, ?)");
  const upstreams = database.prepare("INSERT INTO upstream_accounts (id, tenant_id, name, driver, auth_kind, config_json, status, credential_generation, created_at, updated_at) VALUES (?, ?, ?, 'http-json', 'none', '{}', 'active', 1, ?, ?)");
  const routes = database.prepare("INSERT INTO model_routes (id, tenant_id, public_model, upstream_account_id, upstream_model, protocol, priority, enabled, created_at, updated_at) VALUES (?, ?, ?, ?, ?, 'openai', 0, 1, ?, ?)");
  const principals = database.prepare("INSERT INTO service_principals (id, name, status, credential_generation, created_at, updated_at) VALUES (?, ?, 'active', 1, ?, ?)");
  const credentials = database.prepare("INSERT INTO service_credentials (id, service_principal_id, generation, secret_hash, fingerprint, scopes_json, tenant_external_id, created_at, revoked_at) VALUES (?, ?, 1, ?, ?, '[\"requests:read\"]', NULL, ?, NULL)");
  database.exec("BEGIN IMMEDIATE"); try { for (let index = 1; index <= rowCount; index += 1) { const suffix = String(index).padStart(6, "0"); tenants.run(scaleUuid(5, index), `scale-tenant-${suffix}`, index); upstreams.run(scaleUuid(6, index), tenantId, `scale-upstream-${suffix}`, index, index); routes.run(scaleUuid(7, index), tenantId, `scale-model-${suffix}`, scaleUuid(6, index), `scale-model-${suffix}`, index, index); principals.run(scaleUuid(8, index), `scale-service-${suffix}`, index, index); credentials.run(scaleUuid(9, index), scaleUuid(8, index), Buffer.from("scale-fixture-hash"), `scale-fingerprint-${suffix}`, index); } database.exec("COMMIT"); } catch (error) { database.exec("ROLLBACK"); throw error; }
  for (const table of ["tenants", "upstream_accounts", "model_routes", "service_principals"]) database.exec(`ANALYZE ${table}`); database.close();
}

export async function readControlScalePages(path: string, read: (path: string) => Promise<{ status: number; body: Buffer }>, expectedRoutes?: number): Promise<{ rows: number; response_bytes: number; page_count: number; maximum_page_rows: number; maximum_response_bytes: number }> {
  const tenantList = path.startsWith("/internal/v1/tenants?");
  const serviceList = path.startsWith("/internal/v1/service-tokens?");
  const seen = new Set<string>();
  let next = path;
  let count = 0;
  let bytes = 0;
  let pages = 0;
  let maxRows = 0;
  let maxBytes = 0;
  for (;;) {
    const response = await read(next);
    let rows: Obj[];
    try { rows = JSON.parse(response.body.toString("utf8")); }
    catch { throw new HarnessFailure(`control scale path returned invalid JSON: ${next}`); }
    if (response.status !== 200 || !Array.isArray(rows)) throw new HarnessFailure(`control scale path failed with HTTP ${response.status}: ${next}: ${boundedResponseBodySummary(response.body)}`);
    if (rows.length > 100) throw new HarnessFailure("route response exceeded its 100-row page boundary");
    maxRows = Math.max(maxRows, rows.length);
    maxBytes = Math.max(maxBytes, response.body.length);
    bytes += response.body.length;
    pages += 1;
    count += rows.length;
    if (rows.length === 0) break;
    for (const row of rows) {
      const identity = tenantList ? row.external_id : serviceList ? row.service_id : row.id;
      if (typeof identity !== "string" || (!tenantList && !Number.isSafeInteger(row.created_at)) || seen.has(identity)) throw new HarnessFailure("route pagination returned invalid or duplicate identity");
      seen.add(identity);
    }
    const last = rows[rows.length - 1]!;
    const cursor = tenantList
      ? new URLSearchParams({ limit: "1000000", after_external_id: String(last.external_id) })
      : new URLSearchParams({ limit: "1000000", before_created_at: String(last.created_at), before_id: String(serviceList ? last.service_id : last.id) });
    next = `${path.split("?")[0]}?${cursor}`;
  }
  if (expectedRoutes !== undefined && count !== expectedRoutes) throw new HarnessFailure(`route pagination returned ${count} of ${expectedRoutes} fixture routes`);
  return { rows: count, response_bytes: bytes, page_count: pages, maximum_page_rows: maxRows, maximum_response_bytes: maxBytes };
}

async function runControlScale(controlUrl: string, token: string, pid: number, idle: number, expectedCounts: Record<string, number>): Promise<Obj> { const paths = ["/internal/v1/tenants?limit=1000000", "/internal/v1/service-tokens?limit=1000000", "/internal/v1/upstreams?limit=1000000", "/internal/v1/model-routes?limit=1000000"]; const started = performance.now(); return withSampler({ control: pid }, async (sampler) => { const pages = await Promise.all([...paths, ...paths, ...paths, ...paths].map(async (path) => { const before = performance.now(); const result = await readControlScalePages(path, (next) => apiRequest(controlUrl, "GET", next, token, undefined, 60_000), expectedCounts[path.split("?")[0]!]); return { path, status: 200, ...result, latency_ms: round(performance.now() - before) }; })); const peak = sampler.maxCurrentRss("control"); return { fixture_rows_per_resource: 100_000, concurrency: 16, pages, maximum_page_rows: Math.max(...pages.map((page) => page.maximum_page_rows)), maximum_response_bytes: Math.max(...pages.map((page) => page.maximum_response_bytes)), maximum_latency_ms: Math.max(...pages.map((page) => page.latency_ms)), duration_seconds: round((performance.now() - started) / 1000), control_peak_rss_mib: round(peak), control_delta_rss_mib: round(peak - idle), sample_count: sampler.samples.length }; }); }

interface ImageBenchmarkMode { name: "standard-openai-images" | "codex-responses-tool"; model: string; results: number; upstreamRequests: () => number }
async function runSynchronousImages(url: string, key: string, pid: number, idle: number, mode: ImageBenchmarkMode): Promise<Obj> {
  const started = performance.now();
  const payload = { model: mode.model, prompt: "bounded memory image", n: mode.results, response_format: "b64_json" };
  const beforeUpstream = mode.upstreamRequests();
  return withSampler({ gateway: pid }, async (sampler) => {
    const attempts = await Promise.all([0, 1].map(async (index) => {
      const idempotencyKey = `memory-${mode.name}-${index}-${randomUUID()}`;
      const first = await apiRequest(url, "POST", "/v1/images/generations", key, payload, 120_000, { "idempotency-key": idempotencyKey });
      if (first.status !== 200) throw new HarnessFailure(`${mode.name} first image request failed with HTTP ${first.status}; request_id=${first.headers["x-mtc-request-id"] ?? "<missing>"}; model=${mode.model}; body=${boundedResponseBodySummary(first.body)}`);
      const body = JSON.parse(first.body.toString("utf8")) as Obj;
      if (!Array.isArray(body.data) || body.data.length !== mode.results) throw new HarnessFailure(`${mode.name} returned an unexpected result count`);
      if (first.body.includes("must-not-reach-the-client")) throw new HarnessFailure(`${mode.name} leaked a provider-only field`);
      if (Number(first.headers["content-length"]) !== first.body.length) throw new HarnessFailure(`${mode.name} Content-Length did not equal the first HTTP body length`);
      const replay = await apiRequest(url, "POST", "/v1/images/generations", key, payload, 120_000, { "idempotency-key": idempotencyKey });
      const replayBody = JSON.parse(replay.body.toString("utf8")) as Obj;
      const error = replayBody.error as Obj | undefined;
      if (replay.status !== 409 || error?.code !== "image_result_not_retained") throw new HarnessFailure(`${mode.name} did not reject an unretained replay explicitly`);
      if (Number(replay.headers["content-length"]) !== replay.body.length) throw new HarnessFailure(`${mode.name} replay Content-Length did not equal its body length`);
      if (replay.headers["x-mtc-request-id"] !== first.headers["x-mtc-request-id"]) throw new HarnessFailure(`${mode.name} replay changed x-mtc-request-id`);
      return first.body.length;
    }));
    const upstreamRequests = mode.upstreamRequests() - beforeUpstream;
    if (upstreamRequests !== attempts.length) throw new HarnessFailure(`${mode.name} replay unexpectedly reached upstream`);
    const peak = sampler.maxCurrentRss("gateway");
    return { mode: mode.name, concurrency: 2, first_responses: attempts.length, exact_replays: 0, unretained_replay_rejections: attempts.length, upstream_requests: upstreamRequests, results_per_response: mode.results, raw_image_bytes_per_response: 11 * MIB, maximum_response_bytes: Math.max(...attempts), content_length_and_replay_exact: false, replay_policy_verified: true, duration_seconds: round((performance.now() - started) / 1000), gateway_peak_rss_mib: round(peak), gateway_delta_rss_mib: round(peak - idle), sample_count: sampler.samples.length };
  });
}

async function disconnectChat(url: string, key: string, bytes: number): Promise<number> {
  const target = new URL("/v1/chat/completions", url), body = Buffer.from(JSON.stringify(chatPayload("stream", bytes, 0.5)));
  return await new Promise<number>((resolveDisconnect, rejectDisconnect) => {
    let settled = false, received = 0;
    const request = httpRequest({ hostname: target.hostname, port: target.port, path: target.pathname, method: "POST", headers: { authorization: `Bearer ${key}`, "content-type": "application/json", "content-length": body.length, connection: "close" } }, (response) => {
      response.on("data", (chunk: Buffer) => {
        received += chunk.length;
        if (!settled && received >= 64 * 1024) { settled = true; resolveDisconnect(received); response.destroy(); request.destroy(); }
      });
      response.on("end", () => { if (!settled) { settled = true; resolveDisconnect(received); } });
    });
    request.on("error", (error) => { if (!settled) { settled = true; rejectDisconnect(error); } });
    request.end(body);
  });
}
async function oversizeChat(url: string, key: string, bytes: number): Promise<[number, number, string | undefined, boolean]> { const target = new URL("/v1/chat/completions", url); const body = Buffer.from(JSON.stringify(chatPayload("oversize", bytes))); return await new Promise((resolveResponse) => { let status = 0; let received = 0; let tail = Buffer.alloc(0); const done = Buffer.from("data: [DONE]\n\n"); let settled = false; const finish = (error?: unknown): void => { if (settled) return; settled = true; resolveResponse([status, received, error === undefined ? undefined : error instanceof Error ? error.name : String(error), tail.equals(done)]); }; const request = requestForURL(target, { method: "POST", headers: { authorization: `Bearer ${key}`, "content-type": "application/json", "content-length": body.length, connection: "close" } }, (response) => { status = response.statusCode ?? 0; void (async () => { try { for await (const raw of response) { const bytes = Buffer.from(raw); received += bytes.length; tail = Buffer.concat([tail, bytes.subarray(Math.max(0, bytes.length - done.length))]).subarray(-done.length); } finish(); } catch (error) { finish(error); } })(); }); request.setTimeout(180_000, () => request.destroy(new HarnessFailure("oversize chat timed out after 180000 ms"))); request.once("error", finish); request.end(body); }); }
async function waitForRequestErrors(url: string, key: string, errorCode: string, minimum: number): Promise<number> { const deadline = performance.now() + 20_000; while (performance.now() < deadline) { const values = await apiJson(url, "GET", `/self/v1/requests?${new URLSearchParams({ status: "error", error_code: errorCode, limit: "100" })}`, key); if (Array.isArray(values) && values.length >= minimum) return values.length; await delay(200); } return 0; }

export async function waitForPriorArchivePhase(databasePath: string, gateway: string, token: string): Promise<Obj> {
  const reader = new DatabaseSync(databasePath, { readOnly: true, timeout: 1000 });
  const started = performance.now();
  const required = {
    archive_workers: 'memeloop_token_center_background_work_items{queue="proxy_archive_streams",state="active"}',
    deferred_jobs: 'memeloop_token_center_deferred_persistence_jobs',
    request_jobs: 'memeloop_token_center_request_persistence_jobs',
    lifecycles: 'memeloop_token_center_background_work_items{queue="proxy_lifecycles",state="active"}',
  };
  let last: Obj = {};
  try {
    while (performance.now() - started < 120_000) {
      const pending = Number((reader.prepare("SELECT COUNT(*) AS pending FROM conversation_projection_outbox WHERE projected_at IS NULL").get() as Obj).pending);
      const metrics = await apiRequest(gateway, "GET", "/metrics", token, undefined, 2000);
      if (metrics.status !== 200) throw new HarnessFailure(`prior archive phase metrics unavailable: HTTP ${metrics.status}`);
      const lines = metrics.body.toString("utf8").split("\n");
      const gauges = Object.fromEntries(Object.entries(required).map(([name, prefix]) => {
        const line = lines.find((line) => line.startsWith(`${prefix} `));
        if (!line) throw new HarnessFailure(`prior archive phase gauge absent: ${name}`);
        const value = Number(line.slice(prefix.length + 1));
        if (!Number.isFinite(value) || value < 0) throw new HarnessFailure(`invalid prior archive phase gauge: ${name}`);
        return [name, value];
      }));
      last = { pending_writes: pending, gauges, wait_ms: round(performance.now() - started) };
      if (pending === 0 && Object.values(gauges).every((value) => value === 0)) return last;
      await delay(100);
    }
    throw new HarnessFailure(`prior archive phase did not drain: ${JSON.stringify(last)}`);
  } finally { reader.close(); }
}

function walkFiles(root: string, current = root): string[] { return readdirSync(current, { withFileTypes: true }).flatMap((entry) => entry.isDirectory() ? walkFiles(root, resolve(current, entry.name)) : [resolve(current, entry.name)]); }
function archiveInventory(root: string): Record<string, number> {
  const inventory: Record<string, number> = {};
  for (const path of walkFiles(root)) {
    const locator = relative(root, path).replaceAll("\\", "/");
    const metadata = statSync(path, { throwIfNoEntry: false });
    if (!metadata) {
      // Archive spills are intentionally deleted after immutable CAS
      // publication, and may disappear between readdir and stat. Missing
      // durable archive objects remain a harness failure.
      if (locator.startsWith("conversation-staging/v1/")) continue;
      throw new HarnessFailure(`archive object disappeared during inventory: ${locator}`);
    }
    inventory[locator] = metadata.size;
  }
  return inventory;
}
function expectedMockAssetSha256(total: number): string { const hash = createHash("sha256"); hash.update(MP4_PREFIX); let remaining = total - MP4_PREFIX.length; const block = Buffer.alloc(MIB, "x"); while (remaining) { const take = Math.min(remaining, block.length); hash.update(block.subarray(0, take)); remaining -= take; } return hash.digest("hex"); }

async function streamDownloadToHash(url: string, path: string, key: string, range?: string, timeoutMs = 180_000, chunkDelayMs = 0): Promise<Obj> { const target = new URL(path, url); const headers: Record<string, string> = { authorization: `Bearer ${key}`, connection: "close" }; if (range) headers.range = range; return await new Promise<Obj>((resolveResponse, rejectResponse) => { let settled = false; const reject = (error: Error): void => { if (!settled) { settled = true; rejectResponse(error); } }; const request = requestForURL(target, { headers }, (response) => { void (async () => { const hash = createHash("sha256"); let received = 0; let maximum = 0; try { for await (const raw of response) { const chunk = Buffer.from(raw); hash.update(chunk); received += chunk.length; maximum = Math.max(maximum, chunk.length); if (chunkDelayMs) await delay(chunkDelayMs); } if (settled) return; settled = true; resolveResponse({ status: response.statusCode ?? 0, bytes_received: received, sha256: hash.digest("hex"), maximum_sink_chunk_bytes: maximum, headers: responseHeaders(response) }); } catch (error) { reject(error instanceof Error ? error : new HarnessFailure(String(error))); } })(); }); request.setTimeout(timeoutMs, () => request.destroy(new HarnessFailure(`asset download timed out after ${timeoutMs} ms`))); request.once("error", reject); request.end(); }); }
function verifyFullAsset(download: Obj, bytes: number): void { const headers = download.headers as Record<string, string>; const expected = expectedMockAssetSha256(bytes); const valid = download.status === 200 && download.bytes_received === bytes && download.sha256 === expected && headers["content-length"] === String(bytes) && headers["content-type"] === "video/mp4" && headers["accept-ranges"] === "bytes" && (headers["cache-control"] ?? "").split(",").map((item) => item.trim()).includes("no-store") && (headers["content-disposition"] ?? "").startsWith("attachment;") && download.maximum_sink_chunk_bytes <= ASSET_DOWNLOAD_CHUNK_BYTES; if (!valid) throw new HarnessFailure(`provider asset full download failed status/size/hash/header validation: ${JSON.stringify(download)}`); download.expected_sha256 = expected; }
function verifyRangeAsset(download: Obj, bytes: number): void { const end = ASSET_RANGE_START + ASSET_RANGE_BYTES - 1; const headers = download.headers as Record<string, string>; const expected = createHash("sha256").update(Buffer.alloc(ASSET_RANGE_BYTES, "x")).digest("hex"); const valid = download.status === 206 && download.bytes_received === ASSET_RANGE_BYTES && download.sha256 === expected && headers["content-length"] === String(ASSET_RANGE_BYTES) && headers["content-range"] === `bytes ${ASSET_RANGE_START}-${end}/${bytes}` && headers["content-type"] === "video/mp4" && headers["accept-ranges"] === "bytes" && (headers["cache-control"] ?? "").split(",").map((item) => item.trim()).includes("no-store") && download.maximum_sink_chunk_bytes <= ASSET_DOWNLOAD_CHUNK_BYTES; if (!valid) throw new HarnessFailure(`provider asset bounded range failed status/size/hash/header validation: ${JSON.stringify(download)}`); download.expected_sha256 = expected; }

async function runAsset(url: string, key: string, assetMib: number, pids: Record<string, number>, archiveRoot: string): Promise<Obj> { const beforeInventory = archiveInventory(archiveRoot); const beforeBytes = Object.values(beforeInventory).reduce((a, b) => a + b, 0); const started = performance.now(); return withSampler(pids, async (sampler) => { const job = await apiJson(url, "POST", "/v1/videos/generations", key, { model: "benchmark-seedance", input: { duration: 1, benchmark_asset_mib: assetMib } }); const jobId = String(job.job_id); const deadline = performance.now() + Math.max(120_000, assetMib * 2000); let final: Obj | undefined; while (performance.now() < deadline) { const candidate = await apiJson(url, "GET", `/self/v1/generations/${jobId}`, key); if (["succeeded", "failed", "cancelled"].includes(candidate.status)) { final = candidate; break; } await delay(100); } if (!final) throw new HarnessFailure("large asset generation did not finish before timeout"); if (!Array.isArray(final.assets) || final.assets.length !== 1) throw new HarnessFailure("large asset generation did not expose exactly one asset"); const assetId = String(final.assets[0]?.asset_id ?? ""); if (!assetId) throw new HarnessFailure("large asset generation omitted its provider asset id"); if (final.assets[0]?.size_bytes !== 0 || final.result?.media_archived !== false) throw new HarnessFailure("large asset generation did not expose the metadata-only media policy"); const expectedBytes = assetMib * MIB; const assetPath = `/self/v1/generations/${jobId}/assets/${assetId}`; const download = await withSampler({ gateway: pids.gateway! }, async (downloadSampler) => { const full = await streamDownloadToHash(url, assetPath, key, undefined, Math.max(180_000, assetMib * 2000), 1); verifyFullAsset(full, expectedBytes); const range = await streamDownloadToHash(url, assetPath, key, `bytes=${ASSET_RANGE_START}-${ASSET_RANGE_START + ASSET_RANGE_BYTES - 1}`); verifyRangeAsset(range, expectedBytes); return { route: assetPath, full, range, gateway_peak_rss_mib: round(downloadSampler.maxCurrentRss("gateway")), gateway_lifetime_high_water: downloadSampler.lifetimeHighWaterEvidence("gateway"), sample_count: downloadSampler.samples.length }; }); const afterInventory = archiveInventory(archiveRoot); const afterBytes = Object.values(afterInventory).reduce((a, b) => a + b, 0); return { job_id: jobId, status: final.status, error_code: final.error_code, asset_id: assetId, asset_mib: assetMib, expected_asset_bytes: expectedBytes, media_archived: final.result?.media_archived, archive_bytes_before: beforeBytes, archive_bytes_after: afterBytes, archive_growth_bytes: afterBytes - beforeBytes, exact_size_asset_objects: Object.entries(afterInventory).filter(([path, size]) => size === expectedBytes && beforeInventory[path] !== size).map(([path]) => path).sort(), duration_seconds: round((performance.now() - started) / 1000), gateway_peak_rss_mib: round(sampler.maxCurrentRss("gateway")), worker_peak_rss_mib: round(sampler.maxCurrentRss("worker")), gateway_lifetime_high_water: sampler.lifetimeHighWaterEvidence("gateway"), worker_lifetime_high_water: sampler.lifetimeHighWaterEvidence("worker"), sample_count: sampler.samples.length, download }; }); }

// Diagnostic-only: one bounded request in flight, never awaited by soak workers.
function soakMetrics(url: string, token: string, complete: (value: Obj) => void, cancellationReason = "soak_finished_before_metrics"): () => void {
  const startedAt = new Date().toISOString();
  let settled = false;
  const finish = (value: Obj): void => {
    if (settled) return;
    settled = true;
    clearTimeout(timer);
    complete({ started_at: startedAt, sampled_at: new Date().toISOString(), ...value });
  };
  const request = requestForURL(new URL("/metrics", url), { method: "GET", headers: { authorization: `Bearer ${token}`, connection: "close" } }, (response) => {
    const chunks: Buffer[] = [];
    let bytes = 0;
    response.on("data", (chunk: Buffer) => {
      bytes += chunk.length;
      if (bytes > MIB) { finish({ status: "unknown", reason: "metrics_size" }); response.destroy(); request.destroy(); return; }
      chunks.push(chunk);
    });
    response.once("error", () => finish({ status: "unknown", reason: "metrics_read" }));
    response.once("aborted", () => finish({ status: "unknown", reason: "metrics_aborted" }));
    response.once("end", () => {
      if (response.statusCode !== 200) { finish({ status: "unknown", reason: "metrics_http" }); return; }
      const lines = Buffer.concat(chunks).toString("utf8").split("\n");
      const gauges: Obj = {};
      for (const [name, series] of Object.entries({
        archive_activities: 'memeloop_token_center_background_work_items{queue="archive_activities",state="active"}',
        lifecycle_used_bytes: 'memeloop_token_center_proxy_memory_bytes{pool="lifecycle",measure="used"}',
        retained_request_used_bytes: 'memeloop_token_center_proxy_memory_bytes{pool="retained_request",measure="used"}',
        allocator_allocated_bytes: 'memeloop_token_center_allocator_bytes{state="allocated"}',
        allocator_active_bytes: 'memeloop_token_center_allocator_bytes{state="active"}',
        allocator_resident_bytes: 'memeloop_token_center_allocator_bytes{state="resident"}',
        native_allocated_bytes: 'memeloop_token_center_native_allocator_bytes{state="allocated"}',
        native_free_bytes: 'memeloop_token_center_native_allocator_bytes{state="free"}',
        native_mmap_bytes: 'memeloop_token_center_native_allocator_bytes{state="mmap"}',
        native_releasable_bytes: 'memeloop_token_center_native_allocator_bytes{state="releasable"}',
        sqlite_heap_bytes: 'memeloop_token_center_sqlite_heap_bytes',
        db_pool_idle_connections: 'memeloop_token_center_db_pool_connections{state="idle"}',
        db_pool_in_use_connections: 'memeloop_token_center_db_pool_connections{state="in_use"}',
      })) {
        const matches = lines.filter((line) => line.startsWith(`${series} `));
        const rawValue = matches.length === 1 ? matches[0]!.slice(series.length + 1).trim() : "";
        const value = rawValue ? Number(rawValue) : NaN;
        gauges[name] = Number.isFinite(value) && value >= 0 ? value : null;
      }
      finish({ status: Object.values(gauges).includes(null) ? "unknown" : "ok", gauges });
    });
  });
  const timer = setTimeout(() => { finish({ status: "unknown", reason: "metrics_timeout" }); request.destroy(); }, 2000);
  request.once("error", () => finish({ status: "unknown", reason: "metrics_request" }));
  request.end();
  return () => { finish({ status: "unknown", reason: cancellationReason }); request.destroy(); };
}

function soakMemoryWindow(samples: Obj[], start: number, end: number, wallStart: number): Obj {
  const window = samples.filter((sample) => sample.elapsed_seconds >= start && sample.elapsed_seconds <= end);
  const missing = !window.length || Number(window[0]?.elapsed_seconds) - start > 0.6 || end - Number(window.at(-1)?.elapsed_seconds) > 0.6 || window.some((sample, index) => index > 0 && sample.elapsed_seconds - window[index - 1]!.elapsed_seconds > 0.6);
  return {
    status: missing ? "unknown" : "ok", sample_count: window.length,
    first_sample_at: window.length ? new Date(wallStart + window[0]!.elapsed_seconds * 1000).toISOString() : null,
    last_sample_at: window.length ? new Date(wallStart + window.at(-1)!.elapsed_seconds * 1000).toISOString() : null,
    ...Object.fromEntries(["rss_mib", "rss_anon_mib", "rss_file_mib"].map((field) => {
      const values = window.map((sample) => Number(sample.gateway?.[field]));
      return [field, values.length && values.every(Number.isFinite) ? { first: round(values[0]!), last: round(values.at(-1)!), median: round(percentile(values, 0.5)), peak: round(Math.max(...values)) } : "unknown"];
    })),
  };
}

async function runSoak(url: string, key: string, seconds: number, concurrency: number, targetRps: number, pid: number, metricsToken: string, firstFailure: () => Obj): Promise<Obj> { const firstFailureEvidence = new FirstSoakFailureEvidence(); const deadline = performance.now() + seconds * 1000; let successes = 0; let failures = 0; const latencies: number[] = []; const failureCounts = new Map<string, number>(); const failureSamples: string[] = []; const pauseMs = concurrency / targetRps * 1000; const started = performance.now(); return withSampler({ gateway: pid }, async (sampler) => {
    const wallStart = Date.now();
    const progress: Obj[] = [];
    let latestCompleted: Obj | undefined;
    let lastRequestCompletedAt: string | null = null;
    let cancelMetrics: (() => void) | undefined;
    const row = (phase: string): Obj => {
      const elapsed = (performance.now() - started) / 1000;
      return { phase, process_pid: pid, reported_at: new Date().toISOString(), elapsed_seconds: round(elapsed), successes, failures,
        memory: soakMemoryWindow(sampler.samples, Math.max(0, elapsed - 60), elapsed, wallStart) };
    };
    const emit = (item: Obj): void => { console.log(JSON.stringify({ soak_progress: item })); };
    const collect = (phase: string): void => {
      const item = { ...row(phase), metrics: { status: "unknown", reason: "in_flight" } as Obj };
      progress.push(item);
      if (cancelMetrics) {
        item.metrics = { status: "unknown", reason: "previous_collection_in_flight" };
        emit(item);
        return;
      }
      cancelMetrics = soakMetrics(url, metricsToken, (value) => {
        item.metrics = value;
        if (value.reason !== "soak_finished_before_metrics") latestCompleted = value;
        cancelMetrics = undefined;
        emit(item);
      });
    };
    collect("initial");
    const progressTimer = setInterval(() => collect("minute"), 60_000);
    try { await Promise.all(Array.from({ length: concurrency }, async () => { while (performance.now() < deadline) { const before = performance.now(); try { await smallChat(url, key); successes += 1; latencies.push(performance.now() - before); } catch (error) { failures += 1; firstFailureEvidence.capture(firstFailure); const message = error instanceof Error ? `${error.name}: ${error.message}` : String(error); failureCounts.set(message, (failureCounts.get(message) ?? 0) + 1); if (failureSamples.length < 10) failureSamples.push(message); } lastRequestCompletedAt = new Date().toISOString(); const elapsed = performance.now() - before; if (pauseMs > elapsed) await delay(pauseMs - elapsed); } })); } finally {
      clearInterval(progressTimer);
      cancelMetrics?.();
      const final = { ...row("final"), metrics: { status: "unknown", reason: "not_collected_at_finish", last_completed: latestCompleted ?? null,
        last_completed_age_ms: latestCompleted ? Math.max(0, Date.now() - Date.parse(String(latestCompleted.sampled_at))) : null } };
      progress.push(final);
      emit(final);
    }
    const elapsed = (performance.now() - started) / 1000;
    const finalSample = Number(sampler.samples.at(-1)?.elapsed_seconds ?? 0);
    return { progress, process_pid: pid, last_request_completed_at: lastRequestCompletedAt, initial_memory_window: soakMemoryWindow(sampler.samples, 0, Math.min(60, finalSample), wallStart), final_memory_window: soakMemoryWindow(sampler.samples, Math.max(0, finalSample - 60), finalSample, wallStart), configured_seconds: seconds, duration_seconds: round(elapsed), target_rps: targetRps, concurrency, successes, failures, failure_counts: Object.fromEntries([...failureCounts].sort(([left], [right]) => left.localeCompare(right))), failure_samples: failureSamples, first_failure_evidence: firstFailureEvidence.value, achieved_rps: elapsed ? round(successes / elapsed) : 0, latency_ms_p50: round(percentile(latencies, 0.5)), latency_ms_p95: round(percentile(latencies, 0.95)), latency_ms_p99: round(percentile(latencies, 0.99)), gateway_peak_rss_mib: round(sampler.maxCurrentRss("gateway")), gateway_lifetime_high_water: sampler.lifetimeHighWaterEvidence("gateway"), gateway_rss_slope_mib_per_minute: round(rssSlope(sampler.samples, "gateway")), sample_count: sampler.samples.length }; }, 200); }

function freePort(): Promise<number> { return new Promise((done, reject) => { const server = createServer(); server.once("error", reject); server.listen(0, "127.0.0.1", () => { const address = server.address(); if (!address || typeof address === "string") { reject(new Error("failed to allocate port")); return; } const port = address.port; server.close((error) => error ? reject(error) : done(port)); }); }); }
export function createRequestSpool(temporary: string): string {
  const directory = resolve(temporary, "request-spool");
  mkdirSync(directory, { mode: 0o700 });
  return directory;
}
async function waitReady(url: string, child: ChildProcess, log: string): Promise<void> { const deadline = performance.now() + 30_000; while (performance.now() < deadline) { if (child.exitCode !== null) throw new PrerequisiteFailure(`service exited with ${child.exitCode}:\n${readFileSync(log, "utf8").slice(-4000)}`); try { if ((await apiRequest(url, "GET", "/readyz", "unused", undefined, 1000)).status === 200) return; } catch { /* retry */ } await delay(100); } throw new PrerequisiteFailure(`service at ${url} did not become ready`); }
async function stopProcess(child: ChildProcess): Promise<void> { if (child.exitCode !== null || child.pid === undefined) return; const exited = new Promise<void>((done) => child.once("exit", () => done())); try { process.kill(-child.pid, "SIGTERM"); } catch { return; } if (await Promise.race([exited.then(() => true), delay(8000).then(() => false)])) return; if (child.exitCode === null && child.pid !== undefined) try { process.kill(-child.pid, "SIGKILL"); } catch { return; } await Promise.race([exited, delay(2000)]); }
function runMigration(binary: string, environment: NodeJS.ProcessEnv, log: string): void { const result = spawnSync(binary, ["migrate"], { env: environment, encoding: "utf8", shell: false, timeout: 60_000 }); writeFileSync(log, `${result.stdout ?? ""}${result.stderr ?? ""}`); if (result.error || result.status !== 0) throw new PrerequisiteFailure(`database migration failed:\n${readFileSync(log, "utf8").slice(-4000)}`); }
function startRole(binary: string, role: string, port: number, environment: NodeJS.ProcessEnv, log: string): ChildProcess { const descriptor = statSync(log, { throwIfNoEntry: false }); if (!descriptor) writeFileSync(log, ""); return spawn(binary, ["serve", "--role", role], { env: { ...environment, MTC_LISTEN: `127.0.0.1:${port}` }, detached: true, shell: false, stdio: ["ignore", "pipe", "pipe"] }); }
function attachLog(child: ChildProcess, path: string): void { child.stdout?.on("data", (chunk: Buffer) => writeFileSync(path, chunk, { flag: "a" })); child.stderr?.on("data", (chunk: Buffer) => writeFileSync(path, chunk, { flag: "a" })); }
function fileSha256(path: string): string { const hash = createHash("sha256"); const file = readFileSync(path); hash.update(file); return hash.digest("hex"); }
function diagnosticLogTails(temporary: string, maximumBytes = 16 * 1024): Record<string, string> { return Object.fromEntries(["control", "gateway", "worker"].map((role) => { const path = `${temporary}/${role}.log`; try { const content = readFileSync(path); return [role, content.subarray(Math.max(0, content.length - maximumBytes)).toString("utf8")]; } catch { return [role, ""]; } })); }
type HarnessErrorWithDiagnostics = Error & { diagnosticLogTails?: Record<string, string> };
function withDiagnosticLogTails(error: unknown, temporary: string): HarnessErrorWithDiagnostics { const failure: HarnessErrorWithDiagnostics = error instanceof Error ? error as HarnessErrorWithDiagnostics : new HarnessFailure(String(error)); failure.diagnosticLogTails = diagnosticLogTails(temporary); return failure; }
function gitValue(repository: string, args: string[]): string | undefined { const result = spawnSync("git", args, { cwd: repository, encoding: "utf8", shell: false }); return result.status === 0 ? result.stdout.trim() : undefined; }
function cgroupMemoryLimitMib(): number | undefined { for (const file of ["/sys/fs/cgroup/memory.max", "/sys/fs/cgroup/memory/memory.limit_in_bytes"]) try { const value = readFileSync(file, "utf8").trim(); if (value !== "max" && Number(value) < 2 ** 60) return round(Number(value) / MIB); } catch { /* next */ } return undefined; }

interface Arguments { profile: "short" | "acceptance"; binary?: string; output?: string; assetMib?: number; soakSeconds?: number; concurrency?: number; streamMib?: number; targetRps: number; idleMaxMib: number; streamDeltaMaxMib: number; controlListDeltaMaxMib: number; imageDeltaMaxMib: number; assetGatewayDeltaMaxMib: number; assetWorkerDeltaMaxMib: number; retainedDeltaMaxMib: number; soakSlopeMaxMibPerMinute: number; gatewayLimitMib: number; gatewayHeadroomMib: number; comparisonRssMib: number; comparisonMaxRatio: number }
const argumentKeys: Record<string, keyof Arguments> = { "--binary": "binary", "--output": "output", "--asset-mib": "assetMib", "--soak-seconds": "soakSeconds", "--concurrency": "concurrency", "--stream-mib": "streamMib", "--target-rps": "targetRps", "--idle-max-mib": "idleMaxMib", "--stream-delta-max-mib": "streamDeltaMaxMib", "--control-list-delta-max-mib": "controlListDeltaMaxMib", "--image-delta-max-mib": "imageDeltaMaxMib", "--asset-gateway-delta-max-mib": "assetGatewayDeltaMaxMib", "--asset-worker-delta-max-mib": "assetWorkerDeltaMaxMib", "--retained-delta-max-mib": "retainedDeltaMaxMib", "--soak-slope-max-mib-per-minute": "soakSlopeMaxMibPerMinute", "--gateway-limit-mib": "gatewayLimitMib", "--gateway-headroom-mib": "gatewayHeadroomMib", "--comparison-rss-mib": "comparisonRssMib", "--comparison-max-ratio": "comparisonMaxRatio" };
function parseArgs(argv: string[]): Arguments { const args: Arguments = { profile: "short", targetRps: 20, idleMaxMib: 96, streamDeltaMaxMib: 128, controlListDeltaMaxMib: 64, imageDeltaMaxMib: 128, assetGatewayDeltaMaxMib: 96, assetWorkerDeltaMaxMib: 192, retainedDeltaMaxMib: 64, soakSlopeMaxMibPerMinute: 2, gatewayLimitMib: 256, gatewayHeadroomMib: 32, comparisonRssMib: 1024, comparisonMaxRatio: 0.25 }; for (let index = 0; index < argv.length; index += 2) { const flag = argv[index]!; if (flag === "--help" || flag === "-h") { console.log("Usage: benchmark-memory.ts [--profile short|acceptance] [--binary PATH] [--output PATH] [memory thresholds]"); process.exit(0); } const value = argv[index + 1]; if (value === undefined) throw new PrerequisiteFailure(`${flag} requires a value`); if (flag === "--profile") { if (value !== "short" && value !== "acceptance") throw new PrerequisiteFailure("profile must be short or acceptance"); args.profile = value; continue; } const key = argumentKeys[flag]; if (!key) throw new PrerequisiteFailure(`unrecognized argument: ${flag}`); if (key === "binary" || key === "output") (args as Obj)[key] = value; else { const number = Number(value); if (!Number.isFinite(number)) throw new PrerequisiteFailure(`${flag} requires a number`); (args as Obj)[key] = number; } } return args; }
function profileValues(args: Arguments): Obj { const defaults = args.profile === "short" ? { asset_mib: 100, soak_seconds: 30, concurrency: 4, stream_mib: 4 } : { asset_mib: 500, soak_seconds: 900, concurrency: 12, stream_mib: 16 }; return { asset_mib: args.assetMib ?? defaults.asset_mib, soak_seconds: args.soakSeconds ?? defaults.soak_seconds, concurrency: args.concurrency ?? defaults.concurrency, stream_mib: args.streamMib ?? defaults.stream_mib }; }
function check(name: string, actual: unknown, operator: string, expected: unknown, passed: boolean): Obj { return { name, actual, operator, expected, passed }; }
function writeReport(output: string, report: Obj): void { mkdirSync(dirname(output), { recursive: true }); writeFileSync(output, `${JSON.stringify(report, null, 2)}\n`); }

function validateArguments(args: Arguments, values: Obj): number {
  if (values.concurrency < 1 || values.concurrency > 64) throw new PrerequisiteFailure("concurrency must be between 1 and the default per-gateway lifecycle capacity of 64");
  if (values.asset_mib < 100 || values.asset_mib > 500) throw new PrerequisiteFailure("asset-mib must be in the MM-05 acceptance range 100..500");
  if (values.soak_seconds < 1) throw new PrerequisiteFailure("soak-seconds must be positive"); if (values.stream_mib < 1) throw new PrerequisiteFailure("stream-mib must be positive");
  if (args.profile === "acceptance" && (values.asset_mib !== 500 || values.soak_seconds < 900 || values.concurrency < 12 || values.stream_mib < 16)) throw new PrerequisiteFailure("acceptance profile requires a 500 MiB asset, at least a 900 second soak, at least 12 concurrent streams, and at least 16 MiB per stream");
  const limits = [args.targetRps, args.idleMaxMib, args.streamDeltaMaxMib, args.controlListDeltaMaxMib, args.imageDeltaMaxMib, args.assetGatewayDeltaMaxMib, args.assetWorkerDeltaMaxMib, args.retainedDeltaMaxMib, args.soakSlopeMaxMibPerMinute, args.gatewayLimitMib, args.gatewayHeadroomMib, args.comparisonRssMib, args.comparisonMaxRatio]; if (limits.some((value) => !Number.isFinite(value) || value <= 0)) throw new PrerequisiteFailure("numeric limits must be finite and positive");
  if (args.comparisonMaxRatio > 1) throw new PrerequisiteFailure("comparison-rss-mib must be positive and comparison-max-ratio must be in (0, 1]"); if (args.gatewayHeadroomMib >= args.gatewayLimitMib) throw new PrerequisiteFailure("gateway-limit-mib must be positive and gateway-headroom-mib must be in (0, limit)");
  const budget = args.gatewayLimitMib - args.gatewayHeadroomMib; if (args.idleMaxMib >= budget) throw new PrerequisiteFailure("idle-max-mib must leave room below the gateway limit/headroom budget"); return budget;
}

export async function execute(args: Arguments): Promise<[number, Obj]> {
  const repository = resolve(dirname(fileURLToPath(import.meta.url)), "../.."); const values = profileValues(args); const gatewayBudget = validateArguments(args, values); const binary = resolve(args.binary ?? `${repository}/target/release/memeloop-token-center`);
  try { accessSync(binary, constants.X_OK); } catch { throw new PrerequisiteFailure(`executable not found: ${binary}; run cargo build --release --bin memeloop-token-center`); } if (!existsSync("/proc/self/status")) throw new PrerequisiteFailure("RSS acceptance requires Linux /proc");
  const binarySha = fileSha256(binary); const binaryMtime = new Date(statSync(binary).mtimeMs).toISOString(); const output = resolve(args.output ?? `${repository}/tests/load/results/memory-latest.json`); const startedAt = new Date(); const temporary = mkdtempSync("/tmp/mtc-memory-benchmark-"); const archiveRoot = `${temporary}/archive`; mkdirSync(archiveRoot); const database = `${temporary}/benchmark.db`; const serviceToken = "benchmark-bootstrap-token-not-for-production"; const children: Record<string, ChildProcess> = {}; let mock: Server | undefined;
  const requestSpool = createRequestSpool(temporary);
  const environment: NodeJS.ProcessEnv = {}; for (const name of ["HOME", "LANG", "LC_ALL", "NO_COLOR", "PATH", "RUST_BACKTRACE", "SSL_CERT_DIR", "SSL_CERT_FILE", "TMPDIR", "TZ"]) if (process.env[name] !== undefined) environment[name] = process.env[name]; Object.assign(environment, { MTC_DATABASE_URL: `sqlite://${database}?mode=rwc`, MTC_DATABASE_MAX_CONNECTIONS: "2", MTC_KEY_PEPPER: "memory-benchmark-pepper-has-at-least-32-bytes", MTC_SERVICE_TOKEN: serviceToken, MTC_ARCHIVE_BACKEND: "filesystem", MTC_ARCHIVE_PATH: archiveRoot, MTC_RESPONSES_REQUEST_SPOOL_PATH: requestSpool, MTC_ALLOW_OAUTH_LOOPBACK: "true", MTC_RUN_MIGRATIONS_ON_START: "true", RUST_LOG: process.env.RUST_LOG ?? "warn" });
  try {
    runMigration(binary, environment, `${temporary}/migration.log`); environment.MTC_RUN_MIGRATIONS_ON_START = "false";
    const state = new MockState(); mock = createMockServer(state); await new Promise<void>((done, reject) => { mock!.once("error", reject); mock!.listen(0, "127.0.0.1", done); }); const mockAddress = mock.address(); if (!mockAddress || typeof mockAddress === "string") throw new PrerequisiteFailure("mock server has no port"); const mockUrl = `http://127.0.0.1:${mockAddress.port}`;
    const ports = Object.fromEntries(await Promise.all(["control", "gateway", "worker"].map(async (role) => [role, await freePort()]))) as Record<string, number>; const urls = Object.fromEntries(Object.entries(ports).map(([role, port]) => [role, `http://127.0.0.1:${port}`])) as Record<string, string>;
    const nativeAllocatorEnv = nativeAllocatorEnvironment();
    Object.assign(environment, nativeAllocatorEnv);
    for (const role of ["control", "gateway", "worker"]) { const log = `${temporary}/${role}.log`; children[role] = startRole(binary, role, ports[role]!, environment, log); attachLog(children[role]!, log); }
    await Promise.all(["control", "gateway", "worker"].map((role) => waitReady(urls[role]!, children[role]!, `${temporary}/${role}.log`)));
    const key = await seed(urls.control!, urls.gateway!, serviceToken, mockUrl); await smallChat(urls.gateway!, key); await smallChat(urls.gateway!, key); await smallChat(urls.gateway!, key); await delay(1000);
    // Gateway metrics require a real scoped DB identity; bootstrap credentials
    // are deliberately accepted only by control-serving roles.
    const metricsIdentity = await apiJson(urls.control!, "POST", "/internal/v1/service-tokens", serviceToken, { name: "memory-prior-archive-metrics", scopes: ["metrics:read"] });
    const metricsToken = String(metricsIdentity.token ?? "");
    if (!metricsToken) throw new HarnessFailure("scoped gateway metrics token missing");
    const idleEntries = await Promise.all(Object.entries(children).map(async ([role, child]) => [role, await memorySummary(child.pid!)] as const)); const idle = Object.fromEntries(idleEntries) as Obj; const idleGateway = idle.gateway.rss_mib_median as number; const idleWorker = idle.worker.rss_mib_median as number; const idleControl = idle.control.rss_mib_median as number;
    seedControlScale(database); const scaleDb = new DatabaseSync(database); const expectedRoutes = Number((scaleDb.prepare("SELECT COUNT(*) AS n FROM model_routes WHERE archived_at IS NULL").get() as Obj).n); const expectedCounts: Record<string, number> = {
      "/internal/v1/model-routes": expectedRoutes,
      "/internal/v1/tenants": Number((scaleDb.prepare("SELECT COUNT(*) AS n FROM tenants WHERE status='active'").get() as Obj).n),
      "/internal/v1/service-tokens": Number((scaleDb.prepare("SELECT COUNT(*) AS n FROM service_principals p JOIN service_credentials c ON c.service_principal_id=p.id AND c.generation=p.credential_generation").get() as Obj).n),
      "/internal/v1/upstreams": Number((scaleDb.prepare("SELECT COUNT(*) AS n FROM upstream_accounts a JOIN tenants t ON t.id=a.tenant_id").get() as Obj).n),
    }; scaleDb.close(); if (expectedRoutes !== 100_004) throw new HarnessFailure(`control scale fixture has ${expectedRoutes} routes; expected 100004`); const controlScale = await runControlScale(urls.control!, serviceToken, children.control!.pid!, idleControl, expectedCounts);
    const streamBytes = values.stream_mib * MIB; const streamStarted = performance.now(); state.resetStreamPeak(); const streamStartBarrier = state.armStreamStartBarrier(values.concurrency, 30_000); const stream = await withSampler({ gateway: children.gateway!.pid! }, async (sampler) => { const received = await Promise.all(Array.from({ length: values.concurrency }, () => streamChat(urls.gateway!, key, streamBytes, 5))); const peak = sampler.maxCurrentRss("gateway"); return { concurrency: values.concurrency, bytes_per_response: streamBytes, bytes_received: received.reduce((a, b) => a + b, 0), observed_peak_concurrency: state.peakStreams, start_barrier: streamStartBarrier.evidence(), duration_seconds: round((performance.now() - streamStarted) / 1000), gateway_peak_rss_mib: round(peak), gateway_delta_rss_mib: round(peak - idleGateway), gateway_lifetime_high_water: sampler.lifetimeHighWaterEvidence("gateway"), sample_count: sampler.samples.length }; });
    const standardImage = await runSynchronousImages(urls.gateway!, key, children.gateway!.pid!, idleGateway, { name: "standard-openai-images", model: "benchmark-image", results: 10, upstreamRequests: () => state.standardImageRequests });
    await delay(2000); const responsesImageBaseline = await memorySummary(children.gateway!.pid!);
    const responsesImage = await runSynchronousImages(urls.gateway!, key, children.gateway!.pid!, responsesImageBaseline.rss_mib_median, { name: "codex-responses-tool", model: "benchmark-responses-image", results: 1, upstreamRequests: () => state.responsesToolImageRequests }); responsesImage.gateway_phase_start = responsesImageBaseline;
    const disconnectAttempts = Math.max(2, Math.min(4, values.concurrency)); const disconnect = await withSampler({ gateway: children.gateway!.pid! }, async (sampler) => { const disconnected = await Promise.all(Array.from({ length: disconnectAttempts }, () => disconnectChat(urls.gateway!, key, 16 * MIB))); const errors = await waitForRequestErrors(urls.gateway!, key, "client_cancelled", disconnectAttempts); return { attempts: disconnectAttempts, client_bytes_before_close: disconnected.reduce((a, b) => a + b, 0), recorded_client_cancelled_errors: errors, gateway_peak_rss_mib: round(sampler.maxCurrentRss("gateway")), gateway_lifetime_high_water: sampler.lifetimeHighWaterEvidence("gateway"), sample_count: sampler.samples.length }; });
    const responseLimit = await withSampler({ gateway: children.gateway!.pid! }, async (sampler) => { const [status, received, clientError, terminalReceived] = await oversizeChat(urls.gateway!, key, FORMER_RESPONSE_LIMIT_BYTES + MIB); return { upstream_bytes: FORMER_RESPONSE_LIMIT_BYTES + MIB, former_limit_bytes: FORMER_RESPONSE_LIMIT_BYTES, http_status: status, client_bytes_received: received, client_error: clientError, terminal_received: terminalReceived, gateway_peak_rss_mib: round(sampler.maxCurrentRss("gateway")), gateway_lifetime_high_water: sampler.lifetimeHighWaterEvidence("gateway"), sample_count: sampler.samples.length }; });
    const priorArchiveDrain = await waitForPriorArchivePhase(database, urls.gateway!, metricsToken);
    const preCooldown = processMemory(children.gateway!.pid!); await delay(2000); const phaseSummary = await memorySummary(children.gateway!.pid!); const phaseStart: Obj = { pre_cooldown_rss_mib: round(preCooldown.rss_mib), cooldown_seconds: 2, sample_duration_seconds: 1, sample_interval_seconds: 0.1, ...phaseSummary };
    const asset = await runAsset(urls.gateway!, key, values.asset_mib, { gateway: children.gateway!.pid!, worker: children.worker!.pid! }, archiveRoot); asset.prior_archive_phase_drain = priorArchiveDrain; asset.gateway_phase_start = phaseStart; Object.assign(asset, assetGatewayRssEvidence(asset.gateway_peak_rss_mib, phaseSummary.rss_mib_median, idleGateway)); asset.gateway_delta_rss_mib = asset.gateway_cumulative_delta_from_original_idle_mib; asset.worker_delta_rss_mib = round(asset.worker_peak_rss_mib - idleWorker);
    const routeRecovery = await waitForTextRouteRecovery(() => smallChat(urls.gateway!, key));
    const preSoak = processMemory(children.gateway!.pid!).rss_mib as number; const soak = await runSoak(urls.gateway!, key, values.soak_seconds, Math.min(4, values.concurrency), args.targetRps, children.gateway!.pid!, metricsToken, () => ({ classification: readSoakFailureClassification(database, Date.now() - 60_000), diagnostic_log_tails: diagnosticLogTails(temporary) }));
    const cooldownStartedAt = new Date().toISOString();
    let cooldownMetrics: Obj = { status: "unknown", reason: "not_sampled", process_pid: children.gateway!.pid! };
    let cancelCooldownMetrics: (() => void) | undefined;
    // Observe once inside the existing cooldown; never extend it for metrics.
    const cooldownTimer = setTimeout(() => {
      cancelCooldownMetrics = soakMetrics(urls.gateway!, metricsToken, (value) => {
        cooldownMetrics = { ...value, process_pid: children.gateway!.pid!,
          cooldown_started_at: cooldownStartedAt,
          since_last_request_ms: soak.last_request_completed_at === null ? null : Math.max(0, Date.parse(String(value.sampled_at)) - Date.parse(String(soak.last_request_completed_at))) };
      }, "cooldown_finished_before_metrics");
    }, 4000);
    let cooldown: Obj;
    try { await delay(5000); cooldown = await memorySummary(children.gateway!.pid!); }
    finally { clearTimeout(cooldownTimer); cancelCooldownMetrics?.(); }
    soak.cooldown_metrics = cooldownMetrics;
    soak.route_recovery_after_response_limit = routeRecovery; soak.pre_soak_gateway_rss_mib = round(preSoak); soak.cooldown_gateway_rss_mib = cooldown.rss_mib_median; soak.retained_delta_from_idle_mib = round(cooldown.rss_mib_median - idleGateway);
    const checks: Obj[] = [
      check("100k-row control resources remain page bounded", controlScale.maximum_page_rows, "<=", 100, controlScale.maximum_page_rows <= 100), check("bounded control pages remain below 1 MiB", controlScale.maximum_response_bytes, "<=", MIB, controlScale.maximum_response_bytes <= MIB), check("concurrent control list RSS delta", controlScale.control_delta_rss_mib, "<=", args.controlListDeltaMaxMib, controlScale.control_delta_rss_mib <= args.controlListDeltaMaxMib), check("gateway idle RSS", idleGateway, "<=", args.idleMaxMib, idleGateway <= args.idleMaxMib),
      check("concurrent streams reached EOF", stream.bytes_received, "==", values.concurrency * streamBytes, stream.bytes_received === values.concurrency * streamBytes), check("stream start barrier admitted and released every configured stream", stream.start_barrier, "==", { required: values.concurrency, admitted: values.concurrency, released: true, failure: null }, stream.start_barrier.admitted === values.concurrency && stream.start_barrier.released && stream.start_barrier.failure === null), check("mock observed configured stream concurrency", stream.observed_peak_concurrency, ">=", values.concurrency, stream.observed_peak_concurrency >= values.concurrency), check("concurrent stream memory samples", stream.sample_count, ">=", 2, stream.sample_count >= 2), check("concurrent stream RSS delta", stream.gateway_delta_rss_mib, "<=", args.streamDeltaMaxMib, stream.gateway_delta_rss_mib <= args.streamDeltaMaxMib),
      check("two bounded standard OpenAI image responses completed", standardImage.first_responses, "==", 2, standardImage.first_responses === 2), check("standard OpenAI image response cap", standardImage.maximum_response_bytes, "<=", 16 * MIB, standardImage.maximum_response_bytes <= 16 * MIB), check("standard OpenAI image unretained replay policy", standardImage.replay_policy_verified, "==", true, standardImage.replay_policy_verified === true && standardImage.unretained_replay_rejections === 2 && standardImage.upstream_requests === 2), check("standard OpenAI image RSS delta", standardImage.gateway_delta_rss_mib, "<=", args.imageDeltaMaxMib, standardImage.gateway_delta_rss_mib <= args.imageDeltaMaxMib),
      check("two bounded Codex Responses-tool image responses completed", responsesImage.first_responses, "==", 2, responsesImage.first_responses === 2), check("Codex Responses-tool image response cap", responsesImage.maximum_response_bytes, "<=", 16 * MIB, responsesImage.maximum_response_bytes <= 16 * MIB), check("Codex Responses-tool unretained replay policy", responsesImage.replay_policy_verified, "==", true, responsesImage.replay_policy_verified === true && responsesImage.unretained_replay_rejections === 2 && responsesImage.upstream_requests === 2), check("Codex Responses-tool image RSS delta", responsesImage.gateway_delta_rss_mib, "<=", args.imageDeltaMaxMib, responsesImage.gateway_delta_rss_mib <= args.imageDeltaMaxMib), check("disconnects recorded as client cancellations", disconnect.recorded_client_cancelled_errors, ">=", disconnectAttempts, disconnect.recorded_client_cancelled_errors >= disconnectAttempts),
      check("valid SSE above the former 64 MiB cumulative cap arrives complete", responseLimit.client_bytes_received, "==", FORMER_RESPONSE_LIMIT_BYTES + MIB, responseLimit.http_status === 200 && responseLimit.client_bytes_received === FORMER_RESPONSE_LIMIT_BYTES + MIB && responseLimit.client_error === undefined && responseLimit.terminal_received === true),
      check("large asset job succeeded", asset.status, "==", "succeeded", asset.status === "succeeded"), check("large media body is not archived", { archive_growth_bytes: asset.archive_growth_bytes, exact_size_asset_objects: asset.exact_size_asset_objects.length, media_archived: asset.media_archived }, "metadata only", { archive_growth_bytes: asset.archive_growth_bytes, exact_size_asset_objects: asset.exact_size_asset_objects.length, media_archived: asset.media_archived }, asset.archive_growth_bytes < MIB && asset.exact_size_asset_objects.length === 0 && asset.media_archived === false), check("large asset memory samples", asset.sample_count, ">=", 2, asset.sample_count >= 2), check("large asset phase-start RSS samples after bounded decay cooldown", phaseStart.sample_count, ">=", 8, phaseStart.sample_count >= 8), check("provider asset streamed through the gateway", asset.download.full.bytes_received, "==", asset.expected_asset_bytes, asset.download.full.bytes_received === asset.expected_asset_bytes), check("provider asset gateway download memory samples", asset.download.sample_count, ">=", 2, asset.download.sample_count >= 2), check("provider asset bounded range verified", asset.download.range.status, "==", 206, asset.download.range.status === 206 && asset.download.range.bytes_received === ASSET_RANGE_BYTES), check("large asset gateway phase RSS delta", asset.gateway_phase_delta_rss_mib, "<=", args.assetGatewayDeltaMaxMib, asset.gateway_phase_delta_rss_mib <= args.assetGatewayDeltaMaxMib), check("large asset worker RSS delta", asset.worker_delta_rss_mib, "<=", args.assetWorkerDeltaMaxMib, asset.worker_delta_rss_mib <= args.assetWorkerDeltaMaxMib),
      check("soak request failures", soak.failures, "==", 0, soak.failures === 0), check("soak memory samples", soak.sample_count, ">=", 2, soak.sample_count >= 2), check("post-soak retained RSS delta", soak.retained_delta_from_idle_mib, "<=", args.retainedDeltaMaxMib, soak.retained_delta_from_idle_mib <= args.retainedDeltaMaxMib),
    ]; if (values.soak_seconds >= 900) checks.push(check("15 minute soak RSS slope", soak.gateway_rss_slope_mib_per_minute, "<=", args.soakSlopeMaxMibPerMinute, soak.gateway_rss_slope_mib_per_minute <= args.soakSlopeMaxMibPerMinute));
    const observedPeak = processMemory(children.gateway!.pid!).high_water_mib as number; const comparison = { reference: "operator-supplied reference process", reference_rss_mib: args.comparisonRssMib, gateway_peak_rss_mib: observedPeak, measurement: "process lifetime VmHWM", gateway_to_reference_ratio: round(observedPeak / args.comparisonRssMib, 4) }; checks.push(check("gateway peak versus reference RSS", comparison.gateway_to_reference_ratio, "<=", args.comparisonMaxRatio, comparison.gateway_to_reference_ratio <= args.comparisonMaxRatio)); const rolesAlive = Object.fromEntries(Object.entries(children).map(([role, child]) => [role, child.exitCode === null])); checks.push(check("control, gateway, and worker remained alive", rolesAlive, "==", { control: true, gateway: true, worker: true }, Object.values(rolesAlive).every(Boolean))); const afterSha = fileSha256(binary); checks.push(check("release binary unchanged during the run", afterSha, "==", binarySha, afterSha === binarySha)); checks.push(check("gateway process RSS budget under the 256 MiB deployment limit", observedPeak, "<=", gatewayBudget, observedPeak <= gatewayBudget));
    const passed = checks.every((item) => item.passed); const report: Obj = { schema_version: 5, benchmark: "memeloop-token-center-memory", profile: args.profile, started_at: startedAt.toISOString(), finished_at: new Date().toISOString(), git_revision: gitValue(repository, ["rev-parse", "HEAD"]), git_dirty: Boolean(gitValue(repository, ["status", "--porcelain"])), binary, binary_sha256: binarySha, binary_sha256_after: afterSha, binary_mtime: binaryMtime, system: { kernel: release(), architecture: arch(), logical_cpu_count: cpus().length, host_memory_mib: round(totalmem() / MIB), cgroup_memory_limit_mib: cgroupMemoryLimitMib(), node: process.version }, runtime_topology: "control/gateway/worker split; SQLite; filesystem archive", native_allocator_environment: nativeAllocatorEnv, configuration: { ...values, target_rps: args.targetRps }, resource_budget: { gateway_limit_mib: args.gatewayLimitMib, required_gateway_headroom_mib: args.gatewayHeadroomMib, maximum_observed_gateway_rss_mib: gatewayBudget, measured_quantity: "gateway process RSS", observed_gateway_lifetime_high_water_rss_mib: round(observedPeak), reserved_for: "container and cgroup-charged overhead outside process RSS" }, idle, control_scale: controlScale, stream, synchronous_images: { standard_openai: standardImage, codex_responses_tool: responsesImage }, disconnect, response_limit: responseLimit, asset, soak, comparison, checks, passed, exit_code: passed ? 0 : 2 }; if (!passed) report.diagnostic_log_tails = diagnosticLogTails(temporary); writeReport(output, report); return [report.exit_code, report];
  } catch (error) {
    // Capture each role before cleanup removes the temporary directory. The
    // caller serializes this evidence into the same report as the failure.
    throw withDiagnosticLogTails(error, temporary);
  } finally { await Promise.all(Object.values(children).map(stopProcess)); if (mock) await new Promise<void>((done) => mock!.close(() => done())); rmSync(temporary, { recursive: true, force: true }); }
}

function failureReport(args: Arguments, exitCode: number, kind: string, error: unknown): Obj { const repository = resolve(dirname(fileURLToPath(import.meta.url)), "../.."); const binary = resolve(args.binary ?? `${repository}/target/release/memeloop-token-center`); const report: Obj = { schema_version: 3, benchmark: "memeloop-token-center-memory", profile: args.profile, finished_at: new Date().toISOString(), git_revision: gitValue(repository, ["rev-parse", "HEAD"]), git_dirty: Boolean(gitValue(repository, ["status", "--porcelain"])), binary, passed: false, exit_code: exitCode, error_kind: kind, error: (error instanceof Error ? error.message : String(error)).slice(0, 4000) }; const tails = error instanceof Error ? (error as HarnessErrorWithDiagnostics).diagnosticLogTails : undefined; if (tails) report.diagnostic_log_tails = tails; if (existsSync(binary)) { try { report.binary_sha256 = fileSha256(binary); report.binary_mtime = new Date(statSync(binary).mtimeMs).toISOString(); } catch { /* evidence best effort */ } } return report; }
export async function main(argv = process.argv.slice(2)): Promise<number> { let args: Arguments; try { args = parseArgs(argv); } catch (error) { console.error(JSON.stringify({ passed: false, exit_code: 3, error_kind: "prerequisite", error: error instanceof Error ? error.message : String(error) })); return 3; } try { const [code, report] = await execute(args); console.log(JSON.stringify({ passed: report.passed, checks: report.checks }, null, 2)); return code; } catch (error) { const prerequisite = error instanceof PrerequisiteFailure; const report = failureReport(args, prerequisite ? 3 : 4, prerequisite ? "prerequisite" : error instanceof HarnessFailure ? "functional" : "harness", error); const repository = resolve(dirname(fileURLToPath(import.meta.url)), "../.."); try { writeReport(resolve(args.output ?? `${repository}/tests/load/results/memory-latest.json`), report); } catch { /* retain stderr */ } console.error(JSON.stringify(report)); return report.exit_code; } }
if (import.meta.url === `file://${process.argv[1]}`) process.exitCode = await main();
