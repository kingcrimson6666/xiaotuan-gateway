#!/usr/bin/env python3
"""Check scoped fault, slow-reader and rotating-credential runs separately."""
import argparse
import json
import pathlib
import statistics
from collections import Counter
from report_perf import consistent, same_scope, shape, raw_window


def merged_p99(histograms):
    # Each upper edge is conservative; the max of the last non-empty bin can
    # be lower than its normal boundary. Merge by those upper edges.
    bins = Counter()
    for histogram in histograms:
        for b in histogram:
            bins[b["Upper"]] += b["Count"]
    total = sum(bins.values())
    if not total:
        raise ValueError("empty timings")
    acc = 0
    for edge, count in sorted(bins.items()):
        acc += count
        if acc * 100 >= total * 99:
            return edge


def common(r):
    c = r["Config"]
    rel = r["Released"] or {}
    return (r.get("Clock") == "CLOCK_MONOTONIC_RAW" and same_scope(r["Start"], c) == "edge2"
            and (r.get("Endurance") or raw_window(r["Measured"], c["Seconds"]))
            and r["Integrity"] and r["Drained"] and not r["Error"] and not r["ResourceStop"]
            and not c["Profile"] and not c["Reference"] and c["MySQL"]
            and r["Ready"] == r["FinalProbes"] == c["Accounts"] * c["Devices"] * 2
            and not any(r[k] for k in ("DialFailed", "ProbeFailed", "IdentityErrors", "MissedSamples"))
            and not any(rel.get(k, -1) for k in ("ag_devices", "ag_queue_bytes", "ag_commands_inflight"))
            and not r["After"]["Swap"] and not r["After"]["OOM"])


def fault(r):
    f = r["Fault"]
    c = r["Config"]
    case = f["Type"]
    devices = c["Devices"] * (c["Accounts"] if case == "stall" else c["Accounts"] // 10)
    streams = devices * 2
    ok = (common(r) and f["Clean"] and f["Fresh"] and f["ControlProbe"]
          and shape(c, r["Measured"], "Seconds") and r["Paced"]
          and f["AffectedDevices"] == devices and f["ClosedStreams"] == f["RecoveredStreams"] == streams
          and r["Disconnections"] == streams * (2 if case == "expiry" else 1)
          and f["Recover99MS"] <= 30000 and f["RecoverAllMS"] <= 60000)
    if case in ("epoch", "expiry"):
        ok = ok and f["RejectedOld"] == devices and f["ClosedMS"] <= 6000
    if case == "epoch":
        ok = ok and f["ChangedRows"] == devices
    elif case == "stall":
        ok = ok and f["BlockedStatus"] == 503
    elif case == "connector":
        ok = ok and f["ExtraSessions"] == devices // c["Devices"]
    return dict(case=case, affected=devices, closed_ms=f["ClosedMS"], resume99_ms=f["Recover99MS"],
                resume_all_ms=f["RecoverAllMS"], denied=f["RejectedOld"], delivered=r["Measured"]["Received"],
                status=f["BlockedStatus"], passed=bool(ok))


def mixed(r):
    c, x, m = r["Config"], r["Mix"], r["Measured"]
    count = max(1, c["Active"] // 100)
    slow = count if c["Slow"] else 0
    d = r["Changes"] or {}
    ok = (common(r) and x["HealthyOK"] and x["Safe"] and r["Paced"]
          and x["Background"] == count and not x["Failures"] and x["ControlsUS"]["P99"] <= 500000
          and x["Slow"] == x["StalledClosed"] == x["Restored"] == r["Disconnections"] == slow
          and x["Controls"] == x["Events"] == 5*c["Seconds"] and x["EndGround"] == x["StartGround"] == 2*count
          and shape(dict(c, Active=c["Active"] - count), m, "Seconds"))
    if not slow:
        ok = ok and x["BackgroundWrites"] == x["BackgroundReturned"] == count*c["Rate"]*c["Seconds"]
    return dict(case="mixed", slow=slow, merged=c["Merge"], control_p99_ms=x["ControlsUS"]["P99"]/1000,
                delivered=m["Received"], p99_ms=m["ActualUS"]["P99"]/1000,
                writes=d.get("ag_ws_writes_total"), frames=d.get("ag_ws_frames_total"),
                slow_admitted=x["BackgroundWrites"] if slow else 0,
                slow_received=x["BackgroundReturned"] if slow else 0, restored=x["Restored"], passed=bool(ok))


def compare_mixed(base, paused):
    a, b = base["Config"], paused["Config"]
    if a["Slow"] or not b["Slow"]:
        raise ValueError("control first, then paused variant")
    for k, v in a.items():
        if k not in ("Label", "Slow") and b[k] != v:
            raise ValueError("non-matching trial " + k)
    for k in ("GatewaySHA", "DriverSHA", "MySQLVersion"):
        if base[k] != paused[k]:
            raise ValueError("binary or dependency changed")
    x, y = mixed(base), mixed(paused)
    ratio = y["p99_ms"]/x["p99_ms"] if x["p99_ms"] > 0 else None
    return dict(merged=x["merged"], ratio=ratio, passed=bool(x["passed"] and y["passed"] and ratio is not None and ratio <= 1.20))


def endurance(r):
    c, report = r["Config"], r["Endurance"]
    n, secs = c["Cycles"], c["Seconds"]
    rows, histograms = report["Windows"], report["WindowRTT"]
    ok = (common(r) and r["Paced"] and not r["Reopens"]
          and report["Restored"] == report["Replaced"] == r["Disconnections"] == r["Ready"]//2*n
          and len(histograms) == len(rows) == n and len(report["RefreshMS"]) == n
          and report["Seconds"] >= n*secs and max(report["RefreshMS"]) < 60000
          and report["Delivered"] == n*secs*c["Active"]*c["Rate"]
          and report["Late"] == sum(w["Late"] for w in rows)
          and all(shape(c, w, "Seconds") and raw_window(w, secs) and consistent(h, w["ActualUS"]) for h, w in zip(histograms, rows)))
    summary = dict(case="rotation", seconds=report["Seconds"], restored=report["Restored"],
                   delivered=report["Delivered"], valid=bool(ok), passed=False)
    if n*secs != 3600 or 600 % secs or not ok:
        return summary
    take = 600 // secs
    trace = r["Trace"]
    pairs = {"p99_us": [merged_p99(histograms[:take]), merged_p99(histograms[-take:])]}
    for key in ("HeapKiB", "GoRoutines", "FD"):
        pairs[key] = [statistics.median(x[key] for x in part) for part in (trace[:600], trace[-600:])]
    for key, (a, b) in pairs.items():
        ok = ok and a > 0 and b/a <= (1.1 if key == "p99_us" else 1.05)
    ok = ok and len(trace) >= 3600-n and all(v["Agents"] == c["Accounts"] for v in trace)
    summary.update(case="one_hour", first_last=pairs, passed=bool(ok))
    return summary


def check(r):
    if r.get("Fault"):
        summary = fault(r)
    elif r.get("Mix"):
        summary = mixed(r)
    elif r.get("Endurance"):
        summary = endurance(r)
    else:
        raise ValueError("not an exercise")
    return dict(label=r["Config"]["Label"], scope=same_scope(r["Start"], r["Config"]), **summary)


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("files", nargs="+", type=pathlib.Path)
    parser.add_argument("--pairs", action="store_true", help="measure the healthy-client degradation of consecutive pairs")
    args = parser.parse_args()
    for path in args.files:
        rows = [json.loads(line) for line in path.read_text(encoding="utf8").splitlines()]
        if not rows or args.pairs and len(rows) % 2:
            raise ValueError("incomplete file")
        for r in rows:
            print(json.dumps(check(r), ensure_ascii=False))
        if args.pairs:
            for left, right in zip(rows[::2], rows[1::2]):
                print(json.dumps(compare_mixed(left, right)))


if __name__ == "__main__":
    main()
