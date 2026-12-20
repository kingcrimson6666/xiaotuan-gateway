#!/usr/bin/env python3
"""Recompute all reported gateway test groups from the delivered JSONL files.

Only Python 3.10+ and the two neighboring report modules are required.
No running service, provider key, DB, shell, or network connection is used.
"""
from __future__ import annotations

import argparse
import csv
import hashlib
import json
from pathlib import Path
import statistics as stats

import assess_exercises as ex
import report_perf as perf


def require(ok, reason):
    if not ok:
        raise ValueError(reason)


def groups(rows, cfg):
    """Never merge percentiles across unpaired repeats; report the worst one."""
    trials = [rows[key] for key in cfg["labels"]]
    xs = [x for _, x in trials]
    gate, goal = cfg["gate"], cfg["floor"]
    good = [perf.formal(raw, x, gate, goal) for raw, x in trials]
    verdict = perf.triple(trials, gate, goal)
    same = {x["intended"] for x in xs}
    require(len(same) == 1 and len({x["config_hash"] for x in xs}) == 1,
            "mismatched configuration: " + cfg["id"])
    require(len({x["start"] for x in xs}) == len(xs), "duplicate sample time")
    for k, field in (("expected_gateway","gateway_sha"), ("expected_driver","driver_sha")):
        if k in cfg:
            require(all(x[field] == cfg[k] for x in xs), "unexpected binary " + cfg["id"])
    worst = max(xs, key=lambda x: x["p99"])
    def most(key):
        return max((x[key] for x in xs if x[key] is not None), default=None)
    def least(key):
        return min((x[key] for x in xs if x[key] is not None), default=None)
    totals = {k: sum(x[k] for x in xs) for k in
              ("planned", "sent", "replies", "late", "within", "limited", "disconnected", *perf.ERRORS)}
    x = xs[0]
    return dict(**cfg, passed=verdict, passes=sum(good), runs=len(trials), each_pass=good,
                scope=x["scope"], gateway_sha=x["gateway_sha"], driver_sha=x["driver_sha"], size=x["size"], mode=x["mode"], accounts=x["accounts"],
                wss=x["target"], active=x["active"], intended=x["intended"], seconds=x["seconds"],
                minimum_goodput=least("goodput"), minimum_in_window=least("within_s"),
                min_dial=least("dial_ok_s"), max_connect_p99=most("dial_p99_ms"),
                max_late_pct=most("late_pct"), max_rss=most("rss_mib"),
                max_cgroup_peak=most("peak_mib"), max_cpu=most("cpu_pct"),
                max_wss_kib=most("wss_kib"), max_fds=most("fd"), worst_rtt_label=worst["label"],
                worst_ms={k: most(k) for k in ("p50", "p95", "p99", "p999", "max_ms",
                                             "scheduled_p99", "up99", "down99")},
                issues=[x["issues"] for x in xs if x["issues"]], total=totals)


def pair_audit(rows, cfg):
    """Summarize alternating A/B pairs. No causal claim for unmatched rows."""
    pairs = cfg["pairs"]
    require(len(pairs) >= 3 and len({k for p in pairs for k in p}) == 2*len(pairs),
            "three or more disjoint pairs required")
    group = []
    stable = set()
    for a, b in pairs:
        ar, ax = rows[a]
        br, bx = rows[b]
        def key(raw):
            return {k: v for k, v in raw["Config"].items() if k not in ("Gateway", "Label")}
        require(key(ar) == key(br) and ax["driver_sha"] == bx["driver_sha"] and ax["db"] == bx["db"]
                and ax["scope"] == bx["scope"] == "edge2", "non-matching A/B " + a + " " + b)
        stable.add((ax["gateway_sha"], bx["gateway_sha"], ax["driver_sha"], ax["db"],
                    json.dumps(key(ar), sort_keys=True)))
        diff = {}
        for metric in cfg["metrics"]:
            before, after = ax[metric], bx[metric]
            if before is not None and before > 0 and after is not None:
                # For these two metrics, a higher value means more delivered work.
                sign = -1 if metric in ("goodput", "dial_ok_s") else 1
                diff[metric] = round(sign * (1 - after / before)*100, 4)
        group.append(dict(a=a, b=b, saved_pct=diff, both_valid=bool(
            ax["checks_ok"] and bx["checks_ok"] and ax["paced"] and bx["paced"])))
    require(len(stable) == 1, "changed A/B conditions in " + cfg["id"])
    combined = {}
    for metric in cfg["metrics"]:
        if not all(metric in x["saved_pct"] for x in group):
            continue
        vs = [x["saved_pct"][metric] for x in group]
        combined[metric] = dict(median_pct=round(stats.median(vs), 4), low_pct=min(vs),
                                high_pct=max(vs), improved=sum(v > 0 for v in vs))
    primary = combined.get(cfg["primary"])
    passes = (all(x["both_valid"] for x in group) and primary is not None and
              primary["low_pct"] > 0 and primary["median_pct"] >= 10 and
              all(k in combined and combined[k]["median_pct"] >= -5 for k in cfg["guard"]))
    return dict(id=cfg["id"], primary=cfg["primary"], guard=cfg["guard"], passed=passes,
                savings=combined, pairs=group)


def scan(source):
    regular, special, s0, manifest = {}, {}, {}, {}
    for f in sorted(source.glob("*.jsonl")):
        buf = f.read_bytes()
        manifest[f.name] = hashlib.sha256(buf).hexdigest()
        data = [json.loads(line) for line in buf.decode("utf8").splitlines()]
        require(data, f"empty record {f.name}")
        if data[0].get("type") == "environment":
            runs = [r for r in data if r["type"] == "sample"]
            s0[f.stem] = dict(groups=len(runs), planned=sum(v["Planned"] for v in runs),
                              delivered=sum(v["Delivered"] for v in runs), late=sum(v["Late"] for v in runs),
                              max_p99_ms=max((r["RTTus"]["P99"] / 1000 for r in runs), default=0))
            continue
        for lineno, r in enumerate(data, 1):
            tag = r["Config"]["Label"]
            require(tag not in regular and tag not in special, f"duplicate record {tag}")
            if any(r.get(k) for k in ("Fault", "Mix", "Endurance")):
                special[tag] = r
            else:
                x = perf.summarize(r)
                x.update(source=f.name, line=lineno, guest_error=r.get("Error", ""),
                         issued=r["Connected"], ready_failures=r["DialFailed"],
                         control_cpu=r["Start"].get("Cpus"), sql_version=r.get("MySQLVersion", ""))
                regular[tag] = r, x
    return regular, special, s0, manifest


def scoped_check(special, cfg):
    labels = cfg["labels"]
    trials = [special[k] for k in labels]
    require(len(set(labels)) == len(trials), "duplicate case")
    require(len({r["Started"] for r in trials}) == len(trials), "duplicate case time")
    for key, field in (("expected_gateway", "GatewaySHA"), ("expected_driver", "DriverSHA")):
        if key in cfg:
            require(all(r[field] == cfg[key] for r in trials), "unexpected binary " + cfg["id"])
    if cfg.get("repeat", 0):
        n = cfg["repeat"]
        stride = 2 if cfg.get("pairs") else 1
        require(n >= 3 and len(trials) == n * stride, "incomplete exercise")
        for i in range(stride):
            def shape(r):
                conf = {k:v for k,v in r["Config"].items() if k != "Label"}
                return (json.dumps(conf, sort_keys=True), r["GatewaySHA"], r["DriverSHA"], r["MySQLVersion"])
            require(len({shape(r) for r in trials[i::stride]}) == 1, "exercise parameters changed")
    checks = [ex.check(r) for r in trials]
    ok = all(x["passed"] for x in checks)
    pair_checks = []
    if cfg.get("pairs"):
        require(len(trials) % 2 == 0 and trials, "unpaired mix")
        pair_checks = [ex.compare_mixed(a, b) for a, b in zip(trials[::2], trials[1::2])]
        ok = ok and all(p["passed"] for p in pair_checks)
    return dict(id=cfg["id"], labels=labels, passed=bool(ok and checks), cases=checks, pairs=pair_checks)


def export_csv(target, xs):
    with target.open("w", newline="", encoding="utf-8-sig") as f:
        writer = csv.DictWriter(f, fieldnames=list(xs[0]))
        writer.writeheader()
        writer.writerows(xs)


def write(path, obj):
    path.write_text(json.dumps(obj, ensure_ascii=False, indent=2, allow_nan=False) + "\n",
                    encoding="utf8", newline="")


def audit(source, plan):
    rows, special, old, manifest = scan(source)
    checks = [groups(rows, g) for g in plan.get("groups", [])]
    matched = [pair_audit(rows, g) for g in plan.get("ab", [])]
    cases = [scoped_check(special, c) for c in plan.get("cases", [])]
    refs = []
    for cal in plan.get("calibration", []):
        r, x = rows[cal["label"]]
        ok = bool(x["scope"] == "reference" and x["checks_ok"] and x["paced"] and x["db"] != "fixture"
                  and r["Config"]["MySQL"] and not r["Config"]["Profile"]
                  and x["mode"] == cal.get("mode", "ws") and x["target"] == cal.get("wss", x["target"])
                  and x["gateway_sha"] == plan.get("gateway_sha", x["gateway_sha"])
                  and x["driver_sha"] == plan.get("driver_sha", x["driver_sha"])
                  and r.get("Clock") == "CLOCK_MONOTONIC_RAW" and x["size"] == cal["bytes"]
                  and x["goodput"] >= 1.3 * cal["nominal"])
        refs.append(dict(**cal, rate=x["goodput"], passed=ok))
    tests = {x["id"]:x["passed"] for x in checks + matched + cases + refs}
    require(len(tests) == len(checks + matched + cases + refs), "duplicate test name")
    expected = plan.get("expected", {})
    diffs = {k: v for k, v in tests.items() if k in expected and expected[k] != v}
    require(not (expected.keys() - tests.keys()), "missing expected test")
    metrics = [x for _, x in rows.values()]
    return (dict(regular_rows=len(metrics), special_rows=len(special), legacy=old, digests=manifest,
                 checks=checks, comparisons=matched, exercises=cases, calibration=refs, verdicts=tests,
                 different=diffs), metrics)


def main():
    p = argparse.ArgumentParser(description=__doc__)
    p.add_argument("evidence", type=Path)
    p.add_argument("plan", type=Path)
    p.add_argument("out", type=Path)
    a = p.parse_args()
    plan = json.loads(a.plan.read_text(encoding="utf8"))
    summary, rows = audit(a.evidence, plan)
    a.out.mkdir(parents=True, exist_ok=True)
    export_csv(a.out / "samples.csv", rows)
    write(a.out / "audit.json", summary)
    print(json.dumps(summary["verdicts"], ensure_ascii=False, indent=2))
    if summary["different"]:
        raise SystemExit("mismatches: " + str(summary["different"]))
    # Reproduction checks both positive AND negative controls. Success means
    # the declared outcomes matched; consult verdicts for each actual gate.
    print(f'{len(rows)} regular and {summary["special_rows"]} special rows; '
          f'{len(plan.get("expected", {}))} declared verdicts reproduced')


if __name__ == "__main__":
    main()
