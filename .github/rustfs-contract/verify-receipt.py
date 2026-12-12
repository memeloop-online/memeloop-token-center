#!/usr/bin/env python3
"""Fail closed on missing/ambiguous receipts from the fixed RustFS fixture."""
import datetime as dt
import json
import sys
from pathlib import Path

METHODS = {"PUT", "POST", "DELETE", "PATCH"}
MAX_GAP = 35


def need(ok, reason):
    if not ok:
        raise ValueError(reason)


def load(file):
    return json.loads(Path(file).read_text())


def when(text):
    value = dt.datetime.fromisoformat(text.replace("Z", "+00:00"))
    need(value.tzinfo is not None, "missing timezone")
    return value


def envelope(a):
    i = a["identity"]
    need(bool(i["id"]) and type(i["pid"]) is int and i["pid"] > 1
         and not i["oom"] and i["running"], "fixture stopped or OOM")
    when(i["started"])
    return i["id"], i["pid"], i["started"], when(a["at"])


def same(a, b):
    x, y = envelope(a), envelope(b)
    need(x[:3] == y[:3] and x[3] < y[3], "identity changed or timestamp did not advance")
    return (y[3] - x[3]).total_seconds()


def series(a):
    out = {}
    for r in a["http"]:
        k = tuple(r[x] for x in ("method", "operation", "outcome"))
        n = r["total"]
        need(all(type(x) is str and x for x in k) and k not in out
             and type(n) is int and n >= 0, "invalid or duplicate HTTP series")
        out[k] = n
    need(bool(out), "missing HTTP counters")
    return out


def http_delta(a, b, mode, range_receipt=None):
    same(a, b)
    x, y = series(a), series(b)
    need(all(y.get(k, -1) >= n for k, n in x.items()), "HTTP counter reset or disappearance")
    delta = {k: n-x.get(k, 0) for k, n in y.items()}
    writes = {m: sum(n for (method, _, _), n in delta.items() if method == m) for m in METHODS}
    get = sum(n for (method, op, status), n in delta.items()
              if method == "GET" and "".join(c for c in op.lower().removeprefix("s3:") if c.isalpha()) == "getobject"
              and status == "2xx")
    if mode == "canary":
        need(all(writes[m] > 0 for m in ("PUT", "POST", "DELETE")) and get > 0,
             "canary did not prove mutation and GET counters are visible")
    else:
        need(not any(writes.values()), "external HTTP mutation in no-write interval")
        if mode == "single-get":
            need(Path(range_receipt).read_text().split() == ["206", "1"] and get == 1,
                 "Range positive control must be HTTP 206/1 reference byte and GetObject +1")
    return {"successful_getobject": get, "mutations_by_method": writes}


def cycle(a):
    s = a["scanner"]
    need(s["enabled"] is True, "scanner is disabled")
    need(type(s["complete"]) is list and len(set(s["complete"])) == len(s["complete"]),
         "invalid completion list")
    for t in s["complete"]:
        when(t)
    for key in ("number", "timeouts", "recovery", "checkpoint_used", "checkpoint_save_failures"):
        need(type(s[key]) is int and s[key] >= 0, f"missing scanner {key}")
    return s


def quiet(folder):
    files = sorted(Path(folder).glob("quiet-*.json"))
    need(len(files) >= 3 and all(p.name == f"quiet-{i:04d}.json" for i, p in enumerate(files)),
         "incomplete or noncontiguous quiet receipts")
    rows = [load(p) for p in files]
    need(not (Path(folder) / "FAILED").exists(), "observer failure marker")
    begin = envelope(rows[0])[3]
    # From the baseline through every sample: no mutations, gaps, resets, OOM or restarts.
    completions = set()
    for prev, cur in zip(rows, rows[1:]):
        need(same(prev, cur) <= MAX_GAP, "sampling gap")
        http_delta(prev, cur, "window")
        for a in (prev, cur):
            mem = a["memory"]
            need(mem["limit"] == 1073741824 and mem["oom"] == 0 and mem["oom_kill"] == 0
                 and all(type(mem[k]) is int and mem[k] >= 0 for k in ("current", "peak", "anon", "file"))
                 and bool(a["io"]) and a["inodes"]["free"] > 0, "missing cgroup/data evidence or OOM")
        p, q = cycle(prev), cycle(cur)
        need(all(p[k] == q[k] for k in ("timeouts", "recovery", "checkpoint_used", "checkpoint_save_failures")),
             "scanner timeout, recovery or checkpoint activity")
        new = set(q["complete"]) - set(p["complete"])
        need(len(new) <= 1, "multiple completions under a single last-result sample")
        if new:
            marker = next(iter(new))
            need(begin < when(marker) <= envelope(cur)[3] and when(marker) >= envelope(prev)[3],
                 "completion outside its attributed sampling interval")
            need(q["result"] == "success" and q["result_code"] == 1 and q["partial_reason"] == "unknown"
                 and q["budget_limited"] is False and q["active"] is False
                 and q["checkpoint"] is False and type(q["persisted_count"]) is int and q["persisted_count"] == 0
                 and q["number"] == 0,
                 "completion cannot be paired with a single full successful cycle")
            completions.add(marker)
    need(len(completions) >= 2, "fewer than two independently verified full scanner cycles")
    return {"complete_cycles": sorted(completions), "quiet": http_delta(rows[0], rows[-1], "window")}


try:
    cli = sys.argv[1:]
    if cli[0] == "quiet":
        root = Path(cli[1])
        pre_a, pre_b = load(root / "pre-a.json"), load(root / "pre-b.json")
        post_a, post_b = load(root / "post-a.json"), load(root / "post-b.json")
        rows = sorted(root.glob("quiet-*.json"))
        need(rows, "quiet series missing")
        http_delta(pre_a, pre_b, "single-get", root / "range.txt")
        http_delta(pre_b, load(rows[0]), "window")
        http_delta(load(rows[-1]), post_a, "window")
        http_delta(post_a, post_b, "canary")
        result = quiet(root)
    else:
        result = http_delta(load(cli[1]), load(cli[2]), cli[0], cli[3] if len(cli) > 3 else None)
    print(json.dumps(result, sort_keys=True))
except (ValueError, KeyError, IndexError, TypeError, OSError) as error:
    sys.exit(f"FAIL: {error}")
