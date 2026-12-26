"""Check the frozen release schedule before delegating to the original gates.

A successful prefix check is a progress report, never a qualification.
No commands are executed and no sample, plan or cutoff is rewritten.
"""
from __future__ import annotations

import argparse
from datetime import datetime
import json
from pathlib import Path
import sys

from perf_audit import require
from production_matrix import matrix
from qualify_perf import qualify


def configuration(role):
    # Separate from the launch flags so changed shell defaults are detected.
    c = dict(GatewayMem="1520MiB", Accounts=2500, Devices=2, Rate=50, Active=202,
             Mode="ws", Seconds=180, Warm=30, DialRate=600, Size=1024, Procs=2, GC=100,
             Peers=4, TunnelSeconds=4, StreamLimit=0, Cycles=0, Fault="", Reference=False,
             Mixed=False, Merge=False, MySQL=True, Split=False, Profile=False, FloorKiB=122880)
    if role in ("short_pairs", "sustained_pairs"):
        c.update(Active=160, TunnelSeconds=5)
        if role == "short_pairs":
            c.update(Seconds=40, Warm=9)
    elif role in ("raw", "merge"):
        c.update(Active=500, Seconds=55, Warm=8, Size=256, Mixed=True, Merge=role == "merge")
    elif role.startswith("mixed_driver_"):
        c.update(Active=660, Size=256, Seconds=64, Warm=12, Procs=4, Reference=True)
    elif role == "joint_driver":
        c.update(Active=264, Seconds=44, Warm=12, Procs=4, Reference=True)
    elif role in ("small_driver", "normal_driver"):
        small = role == "small_driver"
        c.update(Accounts=300, Active=600, Rate=80 if small else 75, Seconds=36, Warm=9,
                 Size=256 if small else 1024, Procs=4, Reference=True)
    elif role in ("small", "normal"):
        small = role == "small"
        c.update(Accounts=300, Active=440 if small else 380, Size=256 if small else 1024)
    elif role in ("devices", "connector", "expiry", "stall", "epoch"):
        c.update(Fault=role, Active=0 if role == "stall" else 202, Seconds=44, Warm=0)
    elif role in ("idle", "admission"):
        idle = role == "idle"
        c.update(Accounts=2500 if idle else 4096, Active=0, Seconds=300, Warm=0,
                 GatewayMem="815MiB" if idle else "1390MiB", DialRate=900 if idle else 1200,
                 TunnelSeconds=60)
    elif role == "hour":
        c.update(Cycles=12, Seconds=300)
    elif role != "joint":
        raise ValueError("unknown workload")
    return c


def check_sample(row, job, plan):
    label = job["label"]
    c = configuration(job["role"])
    c.update(Slow="-slow" in job["args"], Label=label, Gateway="gateway")
    require(row["Config"] == c, f"changed launch configuration for {label}")
    gateway = plan["acceptance"]["baseline_sha"] if job["binary"] == "baseline" else plan["gateway_sha"]
    require(row["GatewaySHA"] == gateway and row["DriverSHA"] == plan["driver_sha"],
            "binary mismatch: " + label)
    require(row["Clock"] == "CLOCK_MONOTONIC_RAW" and row["MySQLVersion"],
            "invalid clock or database: " + label)
    # A failed exercise can stop before the final resource snapshots exist.
    require(row["Integrity"] and row["Drained"] and not row["Error"] and not row["ResourceStop"],
            "incomplete or corrupt sample: " + label)
    for phase in ("Start", "Tunnels", "Before", "After", "Drain"):
        s = row[phase]
        require(s["Max"] == 2 << 30 and s["CPUQuota"] == str(100000*c["Procs"]) + " 100000"
                and s["Cpus"] == ("0-3" if c["Reference"] else "0,2")
                and s["Swap"] == s["OOM"] == 0, "invalid resource boundary at " + phase + " for " + label)


def verify(directory: Path, prefix=False):
    plan = json.loads((directory / "plan.json").read_bytes())
    jobs = json.loads((directory / "jobs.json").read_bytes())
    # The first label is <anonymous tag>-00-short_pairs.
    tag = jobs[0]["label"].removesuffix("-00-short_pairs")
    expected = matrix(tag, plan["acceptance"]["baseline_sha"], plan["gateway_sha"], plan["driver_sha"])
    require((plan, jobs) == expected, "changed plan or manifest")
    evidence = directory / "evidence"
    names = {path.name for path in evidence.glob("*.jsonl")}
    require(names and names == {job["label"] + ".jsonl" for job in jobs[:len(names)]},
            "missing, duplicate or unlisted files")
    environment = set()
    previous = None
    for job in jobs[:len(names)]:
        path = evidence / (job["label"] + ".jsonl")
        require(not path.is_symlink(), "unexpected symlink")
        row = json.loads(path.read_bytes())
        check_sample(row, job, plan)
        started = datetime.strptime(row["Started"], "%Y-%m-%dT%H:%M:%SZ")
        require(previous is None or started > previous,
                "samples out of order: " + job["label"])
        previous = started
        environment.add((row["Platform"], row["Go"], row["MySQLVersion"]))
    require(len(environment) == 1, "driver or database environment changed")
    if prefix:
        return len(names)
    require(len(names) == len(jobs), "incomplete release matrix")
    verdict = qualify(evidence, plan)
    require(verdict["passed"], "qualification failed")
    return verdict


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("directory", type=Path, help="plan.json, jobs.json and evidence/*.jsonl")
    parser.add_argument("--prefix", action="store_true", help="audit only the completed prefix")
    args = parser.parse_args()
    result = verify(args.directory, args.prefix)
    if args.prefix:
        print("PROGRESS", result, "sample configurations verified, no release verdict")
    else:
        print("PASS", result["evidence_files"], "isolated workload samples")


if __name__ == "__main__":
    try:
        main()
    except (IndexError, TypeError, OSError, KeyError, ValueError) as err:
        print("HOLD", err, file=sys.stderr)
        sys.exit(1)
