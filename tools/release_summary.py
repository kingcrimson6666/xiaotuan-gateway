"""Publish aggregates from a complete, passing matrix. Never export raw labels or logs."""
from __future__ import annotations

import argparse
import json
import math
from pathlib import Path
import re

from perf_audit import audit, require
from qualify_perf import ROLES
from verify_matrix import verify


def number(value):
    require(type(value) in (int, float) and math.isfinite(value), "invalid numerical measurement")
    return value


def largest(samples, key):
    return max(number(s[key]) for s in samples)


def aggregate(report, plan):
    checks = report["verdicts"]
    names = set(ROLES["P3"] + ROLES["P4"])
    require(set(checks) == names and all(v is True for v in checks.values()), "incomplete acceptance")
    builds = dict(gateway=plan["gateway_sha"], driver=plan["driver_sha"],
                  historical_gateway=plan["acceptance"]["baseline_sha"])
    require(len(set(builds.values())) == 3 and
            all(re.fullmatch("[a-f0-9]{64}", h) for h in builds.values()), "invalid build IDs")
    result = {}

    def add(key, **metrics):
        require(key in names and key not in result, "unknown or duplicate check")
        result[key] = metrics

    for item in report["checks"]:
        k = item["id"]
        fields = dict(wss=number(item["wss"]), tunnels=number(item["accounts"]),
                      peak_mib=number(item["max_cgroup_peak"]))
        if k == "idle":
            fields["increment_kib_per_wss"] = number(item["max_wss_kib"])
        elif k == "admission":
            fields["min_connections_per_s"] = number(item["min_dial"])
        else:
            w = item["worst_ms"]
            fields.update(active=number(item["active"]), bytes=number(item["size"]),
                          min_echo_per_s=number(item["minimum_goodput"]),
                          echoes=number(item["total"]["replies"]),
                          worst_ms={f: number(w[f]) for f in ("p99", "scheduled_p99", "up99", "down99")})
        add(k, **fields)
    for item in report["comparisons"]:
        keys = ("select_count", "cpu_pct", "rss_mib", "peak_mib", "p99", "goodput")
        add(item["id"], pairs=len(item["pairs"]),
            median_improvement_pct={k: number(item["savings"][k]["median_pct"]) for k in keys})
    for item in report["exercises"]:
        k, samples = item["id"], item["cases"]
        if k in ("raw", "merge"):
            add(k, max_p99_ratio=largest(item["pairs"], "ratio"),
                max_control_p99_ms=largest(samples, "control_p99_ms"),
                total_restored=sum(number(s["restored"]) for s in samples))
        elif k == "hour":
            h = samples[0]
            metrics = ("p99_us", "HeapKiB", "GoRoutines", "FD")
            add(k, delivered=number(h["delivered"]), restored=number(h["restored"]),
                first_last={field: [number(v) for v in h["first_last"][field]] for field in metrics})
        else:
            add(k, affected_devices=number(samples[0]["affected"]),
                max_resume_p99_ms=largest(samples, "resume99_ms"),
                max_resume_all_ms=largest(samples, "resume_all_ms"))
    for item in report["calibration"]:
        add(item["id"], nominal=number(item["nominal"]), rate=number(item["rate"]))
    require(set(result) == names and len(report["digests"]) == 69, "missing aggregate")
    return dict(schema=1, builds=builds, samples=69, passed=len(result), measurements=result)


def summarize(directory: Path):
    verify(directory)
    plan = json.loads((directory / "plan.json").read_bytes())
    report, _ = audit(directory / "evidence", plan)
    return aggregate(report, plan)


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("directory", type=Path, help="directory containing a frozen plan, jobs and evidence")
    args = parser.parse_args()
    print(json.dumps(summarize(args.directory), sort_keys=True, indent=2, allow_nan=False))
