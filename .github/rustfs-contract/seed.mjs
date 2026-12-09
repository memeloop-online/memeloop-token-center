// Hook for the existing archive-contract startup step, after approved source delivery.
import { spawnSync } from "node:child_process";
import { mkdir, realpath } from "node:fs/promises";
import { dirname, join, relative } from "node:path";
if (process.env.GITHUB_ACTIONS !== "true" || !process.env.RUNNER_TEMP) {
  throw new Error("Only archive-contract may seed the disposable RustFS drive");
}
const temp = await realpath(process.env.RUNNER_TEMP);
const source = await realpath(process.argv[2]);
const inside = relative(temp, source);
if (!inside || inside === ".." || inside.startsWith("../")) throw new Error("Source must be the verified GHA input");
const input = join(temp, "rustfs-contract-usage-inputs");
const root = join(temp, "rustfs-contract-native-volume");
await mkdir(root, { mode: 0o700 });
const run = (command, args, env) => {
  const r = spawnSync(command, args, { cwd: source, env, stdio: "inherit" });
  if (r.error || r.status !== 0) throw r.error ?? new Error(`${command} exited ${r.status}`);
};
run(process.execPath, [join(dirname(new URL(import.meta.url).pathname), "rustfs-synthetic-usage-fixture.mjs"), input], process.env);
for (const selector of [
  "data_usage_define::cancelled_usage_decoder_releases_pending_object_reader",
  "scanner::tests::scanner_usage_reset_rejects_complete_json_short_of_advertised_size",
  "scanner::tests::scanner_usage_state_reset_slots_reject_primary_aba",
  "scanner::tests::scanner_usage_state_reset_publishes_fenced_bootstrap_marker",
]) {
  const result = spawnSync("cargo", ["test", "--locked", "-p", "rustfs-scanner", "--lib", selector,
    "--", "--exact", "--test-threads=1"], { cwd: source, env: process.env, encoding: "utf8", maxBuffer: 32 * 1024 * 1024 });
  process.stdout.write(result.stdout ?? "");
  process.stderr.write(result.stderr ?? "");
  if (result.error || result.status !== 0 || !/^test result: ok\. 1 passed; 0 failed; 0 ignored;/m.test(result.stdout ?? "")) {
    throw result.error ?? new Error(`Required exact test did not pass once: ${selector}`);
  }
}
const seed = spawnSync("cargo", ["test", "--locked", "-p", "rustfs-scanner", "--lib", "scanner::tests::scanner_seed_legacy_usage_on_archive_contract_volume",
              "--", "--exact", "--ignored", "--test-threads=1"], {
  cwd: source,
  env: { ...process.env, RUSTFS_CONTRACT_USAGE_INPUTS: input, RUSTFS_CONTRACT_VOLUME_ROOT: root },
  encoding: "utf8",
  maxBuffer: 32 * 1024 * 1024,
});
process.stdout.write(seed.stdout ?? "");
process.stderr.write(seed.stderr ?? "");
if (seed.error || seed.status !== 0) throw seed.error ?? new Error(`seed cargo exited ${seed.status}`);
if (!/^test result: ok\. 1 passed; 0 failed; 0 ignored;/m.test(seed.stdout ?? "")) {
  throw new Error("The exact native seed test did not execute exactly once");
}
console.log(`Use only the disposable bind mount ${join(root, "pool0/disk0")}:/data for rustfs-contract`);
