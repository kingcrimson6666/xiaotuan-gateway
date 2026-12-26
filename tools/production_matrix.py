"""Freeze the gateway's isolated acceptance workloads before measurement.

This creates a data-only job manifest. It does not run commands or accept
server addresses. Each job runs in a fresh scope via perf_isolated.sh.
"""
from __future__ import annotations

import argparse
import hashlib
import json
from pathlib import Path
import re

from qualify_perf import ROLES


def digest(path: Path) -> str:
    return hashlib.sha256(path.read_bytes()).hexdigest()


def matrix(tag: str, baseline: str, candidate: str, driver: str) -> tuple[dict, list[dict]]:
    if not re.fullmatch(r"[a-z0-9][a-z0-9_-]{0,14}", tag):
        raise ValueError("use a short, anonymous alphanumeric tag")
    hashes = (baseline, candidate, driver)
    if len(set(hashes)) != 3 or not all(re.fullmatch("[a-f0-9]{64}", h) for h in hashes):
        raise ValueError("three distinct binary digests required")
    required = {stage: {role: role for role in roles} for stage, roles in ROLES.items()}
    plan = dict(gateway_sha=candidate, driver_sha=driver, groups=[], ab=[], cases=[],
                calibration=[], expected={k: True for roles in ROLES.values() for k in roles},
                acceptance=dict(baseline_sha=baseline, required=required))
    pinned = dict(expected_gateway=candidate, expected_driver=driver)
    jobs: list[dict] = []

    def add(role, scenario, args="", binary="candidate"):
        label = f"{tag}-{len(jobs):02d}-{role}"
        jobs.append(dict(label=label, role=role, binary=binary, scenario=scenario, args=args.split()))
        return label

    # The order flips after every pair. Both measurements use the same
    # driver, TLS identities, warmup, pacing and independent MySQL setup.
    def paired(role, seconds, warm):
        pairs = []
        args = (f"-accounts 2500 -active 160 -seconds {seconds} -warm {warm} "
                "-tunnel-basis 5")
        for i in range(5):
            order = ["baseline", "candidate"]
            if i % 2:
                order.reverse()
            labels = {key: add(role, "custom", args, key) for key in order}
            pairs.append([labels["baseline"], labels["candidate"]])
        plan["ab"].append(dict(id=role, pairs=pairs, primary="select_count",
                               metrics=["select_count", "cpu_pct", "rss_mib", "peak_mib",
                                        "goroutines", "p99", "goodput"],
                               guard=["p99", "rss_mib", "goodput"]))

    def group(role, scenario, args, gate, floor):
        labels = [add(role, scenario, args) for _ in range(3)]
        plan["groups"].append(dict(id=role, labels=labels, gate=gate, floor=floor, **pinned))

    def calibration(role, scenario, args, size, nominal, wss):
        plan["calibration"].append(dict(id=role, label=add(role, scenario, args),
                                        bytes=size, nominal=nominal, wss=wss, mode="ws"))

    def exercise(role, labels, pairs=False, repeat=3):
        plan["cases"].append(dict(id=role, labels=labels, pairs=pairs, repeat=repeat, **pinned))

    paired("short_pairs", 40, 9)
    for role in ("raw", "merge"):
        flags = "-merge" if role == "merge" else ""
        exercise(role, [add(role, "large-mixed", flags + slow)
                        for _ in range(3) for slow in ("", " -slow")], pairs=True)
    for suffix in "abc":
        calibration("mixed_driver_" + suffix, "large-reference", "", 256, 25000, 10000)
    calibration("joint_driver", "reference", "-accounts 2500 -seconds 44 -tunnel-basis 4", 1024, 10100, 10000)
    for role, rate, size, nominal in (("small_driver", 80, 256, 36600), ("normal_driver", 75, 1024, 33600)):
        calibration(role, "reference",
                    f"-accounts 300 -active 600 -rate {rate} -seconds 36 -warm 9 -tunnel-basis 4 -size {size}",
                    size, nominal, 1200)
    group("joint", "joint", "-tunnel-basis 4", "joint", 10000)
    group("small", "speed", "-tunnel-basis 4 -active 440 -size 256", "interactive", 21783)
    group("normal", "speed", "-tunnel-basis 4 -active 380", "interactive", 18812)
    paired("sustained_pairs", 180, 30)
    for role in ("devices", "connector", "expiry", "stall", "epoch"):
        opts = f"-seconds 44 -fault {role}" + (" -active 0" if role == "stall" else "")
        exercise(role, [add(role, "exercise", opts) for _ in range(3)])
    group("idle", "idle", "-dial 900", "idle", 10000)
    group("admission", "ceiling", "", "admission", 500)
    exercise("hour", [add("hour", "joint-soak")], repeat=0)
    if {job["role"] for job in jobs} != plan["expected"].keys() or len(jobs) != 69:
        raise ValueError("incomplete release matrix")
    return plan, jobs


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("directory", type=Path)
    parser.add_argument("--tag", required=True)
    for item in ("baseline", "candidate", "driver"):
        parser.add_argument("--" + item, type=Path, required=True)
    args = parser.parse_args()
    plan, jobs = matrix(args.tag, digest(args.baseline), digest(args.candidate), digest(args.driver))
    args.directory.mkdir(parents=True, exist_ok=False)
    for name, value in (("plan", plan), ("jobs", jobs)):
        path = args.directory / (name + ".json")
        path.write_text(json.dumps(value, indent=2) + "\n", encoding="utf-8")
        print(path.name, digest(path))


if __name__ == "__main__":
    main()
