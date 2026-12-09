import { createReadStream, createWriteStream } from "node:fs";
import { mkdir, realpath, stat } from "node:fs/promises";
import { once } from "node:events";
import { createHash } from "node:crypto";
import { isAbsolute, join, relative, resolve } from "node:path";
import { finished } from "node:stream/promises";

if (process.env.GITHUB_ACTIONS !== "true" || !process.env.RUNNER_TEMP) {
  throw new Error("Only the existing GitHub Actions job may generate these fixtures");
}
const baseDir = await realpath(process.env.RUNNER_TEMP);
const out = resolve(process.argv[2]);
const rel = relative(baseDir, out);
const rows = Number(process.argv[3] ?? 10_000);
if (!rel || rel === ".." || rel.startsWith("../") || isAbsolute(rel) || rel.includes("/") ||
    !Number.isInteger(rows) || rows < 1 || rows > 500_000) {
  throw new Error("Require one new direct child of RUNNER_TEMP and valid bucket cardinality");
}
await mkdir(out, { mode: 0o700 });
const last_update = { secs_since_epoch: 1735689600, nanos_since_epoch: 0 };
const identity = { last_update, scanner_cycle: 10, scanner_epoch: 7 };
const base = {
  total_capacity: rows * 4096, total_used_capacity: rows * 1024, total_free_capacity: rows * 3072,
  ...identity, objects_total_count: rows, versions_total_count: rows, delete_markers_total_count: 0,
  objects_total_size: rows * 1024, replication_info: {}, buckets_count: rows,
  usage_snapshot_complete: true, usage_snapshot_converged: true,
};
const usage = {
  size: 1024, replication_pending_size_v1: 0, replication_failed_size_v1: 0, replicated_size_v1: 0,
  replication_pending_count_v1: 0, replication_failed_count_v1: 0, objects_count: 1,
  object_size_histogram: { 1024: 1 }, object_versions_histogram: { 1: 1 }, versions_count: 1,
  delete_markers_count: 0, replica_size: 0, replica_count: 0, replication_info: {},
};
async function emit(name, data, legacyFence = false) {
  const file = join(out, name);
  const stream = createWriteStream(file, { flags: "wx", mode: 0o600 });
  async function write(chunk) {
    if (!stream.write(chunk)) await once(stream, "drain");
  }
  await write(JSON.stringify(data).slice(0, -1) + ',"buckets_usage":{');
  const suffix = ":" + JSON.stringify(usage);
  for (let i = 0; i < rows; ++i) {
    await write((i ? "," : "") + `"fixture-${String(i).padStart(7, "0")}"` + suffix);
  }
  await write("}");
  if (legacyFence) {
    await write(',"bucket_sizes":{');
    for (let i = 0; i < rows; ++i) {
      await write((i ? "," : "") + `"fixture-${String(i).padStart(7, "0")}":1024`);
    }
    await write("}");
  }
  stream.end("}");
  await finished(stream);
  const hash = createHash("sha256");
  for await (const block of createReadStream(file)) hash.update(block);
  return { path: name, bytes: (await stat(file)).size, sha256: hash.digest("hex") };
}
const observed = {
  ...base, scanner_cycle: 11, usage_snapshot_converged: false, usage_snapshot_authoritative_baseline: identity,
};
const legacy = { ...base, scanner_epoch: 8, usage_snapshot_complete: false, disk_usage_status: [] };
delete legacy.scanner_cycle;
delete legacy.usage_snapshot_converged;
const payloads = [];
for (const [name, value, isLegacy] of [
  [".usage.v2.json", base], [".usage.v2.json.bkp", base], [".usage.json", legacy, true], [".usage.json.bkp", legacy, true],
  [".usage.observed.json", observed],
]) payloads.push(await emit(name, value, isLegacy));
console.log(JSON.stringify({ buckets_per_snapshot: rows, synthetic: true, payloads }));
