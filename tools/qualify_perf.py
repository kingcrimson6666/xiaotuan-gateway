"""Offline 2-core qualification, independent of the expected outcome of a run.

A reproduced failure is valid evidence, never a passing release gate. Performance
qualification has no deployment side effects. The optional challenger cannot
replace a failed default profile or a missing one-hour sample.
"""
from __future__ import annotations

import argparse
import json
from pathlib import Path
import sys

import perf_audit as audit

ROLES = {
    "P3": ("short_pairs", "sustained_pairs"),
    "P4": ("idle", "admission", "small", "normal", "joint",
           "devices", "connector", "expiry", "stall", "epoch",
           "raw", "merge", "hour", "joint_driver", "small_driver", "normal_driver",
           "mixed_driver_a", "mixed_driver_b", "mixed_driver_c"),
}
LIMITS = {
    "idle": ("idle", 10000), "admission": ("admission", 500),
    "small": ("interactive", 10000), "normal": ("interactive", 10000),
    "joint": ("joint", 10000),
}


def decision(verdicts: dict, required: dict) -> dict:
    """No missing stage, role, duplicate case, truthy string or empty conjunction."""
    audit.require(set(required) == set(ROLES), "incomplete qualification stages")
    seen = set()
    stages = {}
    failed = []
    for stage, roles in ROLES.items():
        mapping = required[stage]
        audit.require(set(mapping) == set(roles), "incomplete " + stage)
        detail = {}
        for role in roles:
            key = mapping[role]
            audit.require(isinstance(key, str) and key and key not in seen, "duplicate/empty role " + role)
            audit.require(type(verdicts.get(key)) is bool, "missing boolean verdict " + key)
            seen.add(key)
            status = verdicts[key]
            if not status:
                failed.append(key)
            detail[role] = {"case": key, "passed": status}
        stages[stage] = {"passed": all(v["passed"] for v in detail.values()), "items": detail}
    return {"passed": not failed, "failed": failed, "stages": stages}


def validate_pairs(spec, samples, seconds, go_gc, baseline, candidate):
    audit.require(spec["primary"] == "select_count" and len(spec["pairs"]) >= 5,
                  "five disjoint pairs with a query-count objective required")
    audit.require({"p99", "rss_mib", "goodput"} <= set(spec["guard"]), "missing regression guards")
    orders = []
    for a, b in spec["pairs"]:
        ra, rb = samples[a], samples[b]
        audit.require(baseline != candidate and ra["GatewaySHA"] == baseline and rb["GatewaySHA"] == candidate,
                      "reversed or wrong build")
        orders.append(ra["Started"] < rb["Started"])
        audit.require(ra["Started"] != rb["Started"], "indistinguishable starts")
        for r in (ra, rb):
            c = r["Config"]
            audit.require(not c["Reference"] and not c["Profile"] and c["MySQL"] and
                          c["Seconds"] == seconds and c["Warm"] >= (30 if seconds >= 180 else 9)
                          and c["GC"] == go_gc and c["Mode"] == "ws" and c["Size"] == 1024 and not c["Mixed"]
                          and (c["Accounts"], c["Devices"], c["Active"], c["Rate"]) == (2500, 2, 160, 50),
                          "invalid paired workload")
    audit.require(all(a != b for a, b in zip(orders, orders[1:])), "order must alternate")


def validate_case(spec, role, samples, gc=100):
    paired = role in ("raw", "merge")
    labels = spec["labels"]
    if role == "hour":
        audit.require(len(labels) == 1 and not spec.get("pairs"), "one continuous run required")
    else:
        n = spec.get("repeat", 0)
        audit.require(n >= 3 and bool(spec.get("pairs")) == paired and len(labels) == n*(2 if paired else 1),
                      "incomplete case " + role)
    for i, label in enumerate(labels):
        c = samples[label]["Config"]
        audit.require(c["MySQL"] and not c["Profile"] and not c["Reference"] and c["GC"] == gc and c["Mode"] == "ws"
                      and (c["Accounts"], c["Devices"], c["Rate"]) == (2500, 2, 50),
                      "wrong identity or load profile for " + role)
        if paired:
            audit.require(c["Mixed"] and c["Merge"] == (role == "merge") and c["Slow"] == bool(i % 2)
                          and c["Size"] == 256 and c["Active"] == 500 and c["Seconds"] >= 55,
                          "weak or swapped mixed load")
        elif role == "hour":
            audit.require(c["Cycles"] == 12 and c["Seconds"] == 300 and c["Active"] == 202
                          and c["Size"] == 1024, "short or reduced soak")
        else:
            audit.require(c["Fault"] == role and c["Active"] == (0 if role == "stall" else 202)
                          and c["Size"] == 1024 and c["Seconds"] >= 44, "wrong fault " + role)


def qualify(directory: Path, plan: dict) -> dict:
    report, _ = audit.audit(directory, plan)
    audit.require(not report["different"] and report["verdicts"] == plan["expected"],
                  "unexpected, unlisted or changed result")
    contract = plan["acceptance"]
    required = contract["required"]
    result = decision(report["verdicts"], required)
    rows, cases, _, digest = audit.scan(directory)
    audit.require(digest == report["digests"], "input changed during qualification")
    samples = {k: v[0] for k, v in rows.items()}
    samples.update(cases)
    groups = {g["id"]: g for g in report["checks"]}
    pairs = {x["id"]: x for x in plan["ab"]}
    exercises = {x["id"]: x for x in plan["cases"]}
    refs = {x["id"]: x for x in plan["calibration"]}
    baseline, candidate = contract["baseline_sha"], plan["gateway_sha"]

    def current(keys):
        for k in keys:
            r = samples[k]
            audit.require(r["DriverSHA"] == plan["driver_sha"] and r["Clock"] == "CLOCK_MONOTONIC_RAW"
                          and r["GatewaySHA"] == candidate, "unexpected build or clock: " + k)

    def check_ab(key, seconds, gc):
        spec = pairs[key]
        validate_pairs(spec, samples, seconds, gc, baseline, candidate)
        current([b for _, b in spec["pairs"]])

    check_ab(required["P3"]["short_pairs"], 40, 100)
    check_ab(required["P3"]["sustained_pairs"], 180, 100)
    calibration_labels = set()
    for role, key in required["P4"].items():
        if role in LIMITS:
            g = groups[key]
            gate, rate = LIMITS[role]
            current(g["labels"])
            audit.require(g["gate"] == gate and g["floor"] >= rate and g["scope"] == "edge2"
                          and g["runs"] >= 3, "insufficient group " + role)
            audit.require(all(samples[t]["Config"]["GC"] == 100 for t in g["labels"]), "wrong default GC")
            if role in ("small", "normal"):
                audit.require(g["size"] == (256 if role == "small" else 1024), "wrong payload")
        elif "driver" in role:
            ref = refs[key]
            label = ref["label"]
            current([label])
            size, nominal, connections = {
                "joint_driver": (1024, 10100, 10000),
                "normal_driver": (1024, groups[required["P4"]["normal"]]["intended"], 1200),
                "small_driver": (256, groups[required["P4"]["small"]]["intended"], 1200),
            }.get(role, (256, 25000, 10000))
            audit.require(label not in calibration_labels and ref["bytes"] == size and ref["nominal"] >= nominal
                          and ref["wss"] == connections and ref.get("mode", "ws") == "ws", "invalid calibration")
            calibration_labels.add(label)
        else:
            current(exercises[key]["labels"])
            validate_case(exercises[key], role, samples)

    # Optional research runs are explicitly separate from mandatory release checks.
    optional = contract.get("challenger")
    if optional:
        gc = optional["gc"]
        sa, mix = optional["short_pairs"], optional["raw"]
        audit.require(gc != 100 and 15 <= gc <= 150, "identical/unsupported challenger")
        check_ab(sa, 40, gc)
        current(exercises[mix]["labels"])
        validate_case(exercises[mix], "raw", samples, gc)
        result["challenger"] = {"gc": gc, "short_pairs": report["verdicts"][sa],
                                "raw": report["verdicts"][mix], "scope": "two experiments only"}
    result["gateway_sha"] = candidate
    result["driver_sha"] = plan["driver_sha"]
    result["evidence_files"] = len(digest)
    result["scope"] = "Single gateway P3/P4 performance only. No deployment, public model or cluster qualification."
    return result


def main():
    p = argparse.ArgumentParser(description=__doc__)
    p.add_argument("evidence", type=Path)
    p.add_argument("plan", type=Path)
    p.add_argument("--out", type=Path)
    p.add_argument("--require-pass", action="store_true", help="exit 2 when a required measurement failed")
    opt = p.parse_args()
    if opt.out:
        out = opt.out.resolve()
        audit.require(not opt.out.is_symlink() and out != opt.plan.resolve()
                      and not out.is_relative_to(opt.evidence.resolve()), "output would overwrite input")
    result = qualify(opt.evidence, json.loads(opt.plan.read_bytes()))
    if opt.out:
        audit.write(opt.out, result)
    print("PASS" if result["passed"] else "HOLD", " ".join(result["failed"]))
    return 2 if opt.require_pass and not result["passed"] else 0


if __name__ == "__main__":
    try:
        sys.exit(main())
    except (KeyError, OSError, ValueError, TypeError, IndexError) as e:
        print("INVALID", str(e), file=sys.stderr)
        sys.exit(1)
