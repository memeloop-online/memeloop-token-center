#!/usr/bin/env python3
"""Generate an instrumented, temporary copy adjacent to the existing harness."""
import pathlib, sys
src, dst = map(pathlib.Path, sys.argv[1:])
assert src.parent.resolve() == dst.parent.resolve() and src != dst
s = src.read_text()

def one(old, new):
    global s
    assert s.count(old) == 1, f"exact harness anchor missing or ambiguous: {old[:96]}"
    s = s.replace(old, new, 1)

one(', role, ports[role]!, environment, log);', ''', role, ports[role]!,
      role === "gateway" && process.env.MTC_DIAG_AB_ARM === "B"
        ? { ...environment, GLIBC_TUNABLES: nativeAllocatorEnv.GLIBC_TUNABLES + ":glibc.malloc.arena_max=2" }
        : environment, log);''')
one('export async function smallChat(url: string, key: string): Promise<number> {',
    'export async function smallChat(url: string, key: string, firstByte?: (ms: number) => void): Promise<number> {\n  const ttfbStart = performance.now();')
one('received += chunk.length; if (received > MIB) { incoming.destroy',
    'if (received === 0 && chunk.length > 0) firstByte?.(performance.now() - ttfbStart); received += chunk.length; if (received > MIB) { incoming.destroy')
one('const latencies: number[] = [];', 'const latencies: number[] = []; const ttfb: number[] = [];')
one('await smallChat(url, key); successes += 1;',
    'let first: number | undefined; await smallChat(url, key, (ms) => { first = ms; }); if (first !== undefined) ttfb.push(first); successes += 1;')
one('achieved_rps: elapsed ? round(successes / elapsed) : 0, latency_ms_p50:',
    'achieved_rps: elapsed ? round(successes / elapsed) : 0, ttfb_samples: ttfb.length, ttfb_ms_p50: round(percentile(ttfb, 0.5)), ttfb_ms_p95: round(percentile(ttfb, 0.95)), ttfb_ms_p99: round(percentile(ttfb, 0.99)), latency_ms_p50:')
one('native_allocator_environment: nativeAllocatorEnv, configuration:',
    'native_allocator_environment: nativeAllocatorEnv, diagnostic_gateway_glibc_tunables: nativeAllocatorEnv.GLIBC_TUNABLES + (process.env.MTC_DIAG_AB_ARM === "B" ? ":glibc.malloc.arena_max=2" : ""), configuration:')
with dst.open("x") as f:
    f.write(s)
