#!/usr/bin/env python3
"""Alternate baseline and prepared planner builds on the same loopback benchmark."""
import argparse
import json
import math
import os
from pathlib import Path
import re
import subprocess
import statistics
import time

try:
    import resource
except ImportError:
    resource = None

root = Path(__file__).resolve().parents[1]
parser = argparse.ArgumentParser()
parser.add_argument("--offline", action="store_true")
parser.add_argument("--output", type=Path, default=None)
args = parser.parse_args()
stage = root / ".planner-build"
if not stage.is_dir():
    raise SystemExit("Run experiments/prepare_planner.py first")
cargo = os.environ.get("CARGO", "cargo")

def executable(directory):
    command = [cargo, "test", "--release", "--locked", "--test", "bench_multi",
               "--no-run", "--message-format=json"]
    if args.offline:
        command.append("--offline")
    result = subprocess.run(command, cwd=directory, text=True, stdout=subprocess.PIPE, check=True)
    for line in result.stdout.splitlines():
        try:
            item = json.loads(line)
        except json.JSONDecodeError:
            continue
        if item.get("reason") == "compiler-artifact" and item.get("executable") and item["target"]["name"] == "bench_multi":
            return item["executable"]
    raise SystemExit("Benchmark executable not found")

baseline = executable(root)
patched = executable(stage)
binaries = {"baseline": baseline, "patched": patched, "planner": patched}

def cpu():
    if resource is None:
        return None
    r = resource.getrusage(resource.RUSAGE_CHILDREN)
    return r.ru_utime + r.ru_stime

runs = []
def parse_scenarios(stderr):
    scenarios = []
    samples = []
    for line in stderr.splitlines():
        match = re.search(r"range=\d+-\d+ first_payload_byte_us=(\d+) complete_us=(\d+)", line)
        if match:
            samples.append(tuple(map(int, match.groups())))
        summary = re.search(r"multi_summary readers=(\d+) limit=(.*?) elapsed_us=(\d+)", line)
        if summary:
            readers, limit, elapsed = summary.groups()
            if len(samples) != int(readers):
                raise SystemExit("Unexpected number of reader measurements")
            first = sorted(s[0] for s in samples)
            scenarios.append({"readers": int(readers), "limit": limit, "elapsed_us": int(elapsed),
                              "first_payload_p50_us": statistics.median(first),
                              "first_payload_p95_us": first[math.ceil(0.95 * len(first)) - 1],
                              "complete_us": [s[1] for s in samples]})
            samples = []
    return scenarios

order = ["baseline", "patched", "planner", "planner", "patched", "baseline"]
for mode in order:
    before_cpu = cpu()
    started = time.monotonic()
    env = os.environ.copy()
    env["ALEKS_BENCH_PLANNER"] = "0" if mode == "patched" else "1"
    p = subprocess.run([binaries[mode], "benchmark_multi_reader", "--exact", "--ignored", "--nocapture", "--test-threads=1"],
                       cwd=root if mode == "baseline" else stage, text=True,
                       stdout=subprocess.PIPE, stderr=subprocess.PIPE, timeout=300, env=env)
    if p.returncode:
        raise SystemExit(f"{mode} benchmark failed: {p.stderr[-4000:]}")
    elapsed = time.monotonic() - started
    after_cpu = cpu()
    summaries = parse_scenarios(p.stderr)
    if len(summaries) != 12:
        raise SystemExit(f"Unexpected benchmark output: {p.stderr[-1000:]}")
    stats = re.search(r"planner_calls=(\d+) planned_pieces=(\d+) prep_calls=(\d+) prep_ns=(\d+) max_ns=(\d+)", p.stderr)
    run = {"mode": mode, "wall_seconds": elapsed,
           "cpu_seconds": None if before_cpu is None else after_cpu - before_cpu,
           "scenarios": summaries}
    if stats:
        run["preparation"] = dict(zip(("planner_calls", "planned_pieces", "prep_calls", "prep_ns", "max_ns"),
                                      map(int, stats.groups())))
    lock = re.search(r"engine_lock_wait_ns=(\d+) engine_lock_max_ns=(\d+)", p.stderr)
    if lock:
        run["engine_lock_wait_ns"], run["engine_lock_max_ns"] = map(int, lock.groups())
    runs.append(run)
    print(mode, f"{elapsed:.2f}s", flush=True)

output = args.output or root / "experiments" / f"multi-results-{time.time_ns()}.json"
with output.open("x") as f:
    json.dump({"order": order, "runs": runs}, f, indent=2)
    f.write("\n")
print(output)
