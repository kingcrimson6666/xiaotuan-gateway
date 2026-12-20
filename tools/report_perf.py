#!/usr/bin/env python3
"""Recompute numerical performance gates from private cmd/scale JSONL trials.

An exploratory record is never promoted to a formal score. Throughput counts
one verified response, including time beyond the nominal end. No averaging of
percentiles and no pooling of different environments. Standard library only.
"""
import argparse
import csv
import hashlib
import json
import math
import pathlib
import sys

MIB = 1024 * 1024
TWO_GIB = 2048 * MIB
ERRORS = ("Missing", "Duplicates", "OutOfOrder", "Corrupt", "Stray", "Failures", "Rejected")
LOSSES = ("DialFailed", "Limited", "ProbeFailed", "Disconnections", "IdentityErrors", "Reopens",
          "MissedSamples", "ResourceStop")
REJECTS = ("ag_rejections_total", "ag_queue_rejections_total", "ag_drops_total", "ag_timeouts_total",
           "ag_agent_disconnects_total", "ag_sql_group_failures_total", "ag_owner_group_failures_total",
           "ag_stream_recheck_failures_total", "ag_owner_recheck_failures_total", "ag_stream_ping_failures_total")


def bucket(changes, direction, expected, permille=990):
    """Conservative upper endpoint in ms. Return None for empty/invalid series."""
    if expected <= 0:
        return None
    prefix = "ag_wss_" + direction + "_seconds"
    if changes.get(prefix + "_count") != expected:
        return None
    hist = sorted((float(k.split('"')[1]), count) for k, count in changes.items()
                  if k.startswith(prefix + '_bucket{le="'))
    if not hist or hist[-1] != (float("inf"), expected):
        return None
    if any(not 0 <= count <= expected for _, count in hist):
        return None
    if any(i[1] > j[1] for i, j in zip(hist, hist[1:])):
        return None
    for seconds, count in hist:
        if count * 1000 >= permille * expected:
            return seconds * 1000 if math.isfinite(seconds) else None
    return None


def shape(config, row, phase):
    offered = config["Active"] * config["Rate"] * config[phase]
    return (offered == row["Planned"] == row["Sent"] == row["Received"]
            and not any(row[k] for k in ERRORS)
            and row["ActualUS"]["N"] == row["PlannedUS"]["N"] == row["SendLagUS"]["N"] == offered
            and 0 <= row["Within"] <= offered and 0 <= row["Late"] <= offered)


def raw_window(row, seconds):
    """A completed interval cannot be shorter than its schedule or final response."""
    return (0 < seconds <= row.get("RawWindowSec", 0) <= seconds + 6
            and seconds <= row["TimeSec"] <= row["RawWindowSec"] + 1e-6
            and row.get("GoWindowSec", 0) > 0)


def same_scope(s, cfg):
    if cfg.get("Reference"):
        if (s["Max"] == TWO_GIB and s["CPUQuota"] == "400000 100000"
                and s["Cpus"] == "0-3" and cfg.get("Procs") == 4):
            return "reference"
        return "other"
    if (s["Max"] == TWO_GIB and s["CPUQuota"] == "200000 100000"
            and s["Cpus"] == "0,2" and cfg.get("Procs", 2) == 2):
        return "edge2"
    if 0 < s["Max"] < TWO_GIB and s["CPUQuota"] == "200000 100000":
        return "shared2"
    return "other"


def continuous_growth(values):
    return len(values) >= 30 and all(x < y for x, y in zip(values, values[1:]))


def consistent(points, quantiles):
    total = quantiles["N"]
    if not total:
        return not points and all(n == 0 for n in quantiles.values())
    if not points or sum(b["Count"] for b in points) != total:
        return False
    if any(b["Count"] <= 0 or b["Upper"] < 0 for b in points):
        return False
    if any(a["Upper"] >= b["Upper"] for a, b in zip(points, points[1:])):
        return False
    if points[-1]["Upper"] != quantiles["Max"]:
        return False
    for key, ratio in [("P50", 500), ("P95", 950), ("P99", 990), ("P999", 999)]:
        n = 0
        for b in points:
            n += b["Count"]
            if n * 1000 >= ratio * total:
                if b["Upper"] != quantiles[key]:
                    return False
                break
    return True


def summarize(r):
    if r.get("Mix") or r.get("Fault") or r.get("Endurance"):
        raise ValueError("use assess_exercises.py with special workloads")
    cfg, m = r["Config"], r["Measured"]
    b, a, begin, end = r["Before"], r["After"], r["Begin"] or {}, r["End"] or {}
    d, closed, trace = r["Changes"] or {}, r["Released"] or {}, r["Trace"] or []
    mode = cfg["Mode"]
    size, users, seconds = cfg["Size"], cfg["Accounts"], cfg["Seconds"]
    target = 2 * users * cfg["Devices"]
    scope = same_scope(r["Start"], cfg)
    problems = []
    if "RTT" in r:
        for kind, values in [("RTT", m["ActualUS"]), ("Schedule", m["PlannedUS"]),
                             ("SendLag", m["SendLagUS"]), ("Handshake", r["HandshakeUS"])]:
            if not consistent(r[kind], values):
                problems.append("histogram_" + kind)
        if r["DialFailed"] != sum((r["AdmissionFailures"] or {}).values()):
            problems.append("admission_failures")
    if r["Error"] or not r["Integrity"]:
        problems.append(r["Error"] or "driver")
    if any(r[k] != 0 for k in LOSSES) or not r["Drained"]:
        problems.append("loss_or_stop")
    if not (r["Connected"] == r["Ready"] == r["FinalProbes"] == target):
        problems.append("probes")
    if not shape(cfg, m, "Seconds") or not shape(cfg, r["Warmup"], "Warm"):
        problems.append("accounting")
    if any(v.get("ag_agents") != users for v in (begin, end, closed)):
        problems.append("tunnels")
    if (any(v.get("ag_devices") != target for v in (begin, end))
            or any(v["Agents"] != users or v["Devices"] != target for v in trace)):
        problems.append("concurrency")
    if any(closed.get(k) != 0 for k in ("ag_devices", "ag_queue_bytes", "ag_commands_inflight")):
        problems.append("drain")
    if any(closed.get(k, 0) for k in REJECTS):
        problems.append("rejects")
    if (not trace or len(trace) < seconds - 1 or any(i != v["Second"] for i, v in enumerate(trace, 1))
            or any(v["FD"] > 55705 for v in trace)):
        problems.append("sampling")
    if continuous_growth([v["Queue"] for v in trace[-30:]]) or continuous_growth(
            [v["Sent"] - v["Received"] for v in trace[-30:]]):
        problems.append("backlog")
    if (any(v["Swap"] or v["OOM"] != r["Start"]["OOM"] for v in (b, a, r["Drain"]))
            or not all(same_scope(v, cfg) == scope for v in (b, a, r["Drain"]))):
        problems.append("resource")
    if cfg["MySQL"] and (not r["MySQLVersion"].startswith("8.") or r["MySQLSelects"] < 1):
        problems.append("mysql")
    declared = cfg.get("StreamLimit", 0) or 16384
    if cfg.get("StreamLimit") or "ag_wss_capacity" in begin:
        if not (1 <= declared <= 24576 and target <= declared
                and all(v.get("ag_wss_capacity") == declared for v in (begin, end, closed))):
            problems.append("stream_limit")
    if mode == "http":
        if d.get("ag_responses_total") != m["Received"]:
            problems.append("http")
    elif d.get("ag_ws_frames_total") != m["Received"] or d.get("ag_payload_bytes_total") != m["Received"] * size:
        problems.append("frames")
    if "Clock" in r and (r["Clock"] != "CLOCK_MONOTONIC_RAW" or not raw_window(m, seconds)
                          or cfg["Warm"] and not raw_window(r["Warmup"], cfg["Warm"])):
        problems.append("raw_duration")
    if m["TimeSec"] < seconds or m["TimeSec"] > seconds + 5:
        problems.append("window")
    duration = max(m["TimeSec"], seconds)
    rate = m["Received"] / duration
    if not math.isclose(rate, m["Goodput"], abs_tol=0.001):
        problems.append("goodput")
    for k, v in d.items():
        if k in end and k in begin and end[k] - begin[k] != v:
            problems.append("metric_delta")
            break
    up, down = (bucket(d, k, m["Received"]) for k in ("up", "down"))
    paced = bool(r["Paced"] and m["Late"] * 1000 <= m["Planned"])
    measured = m["ActualUS"]
    rtt = measured["P99"] / 1000
    rss = sorted(v["RSSKiB"] for v in trace[-60:])
    baseline = sorted(r.get("IdleTunnels") or [r["Tunnels"]["RssKiB"]])
    if not rss or rss[len(rss)//2] != r["SteadyRSS"] or baseline[len(baseline)//2] != r["Tunnels"]["RssKiB"]:
        problems.append("rss")
    rss_per = (r["SteadyRSS"] - r["Tunnels"]["RssKiB"]) / target
    both = (up is not None and down is not None and max(up, down) < 10)
    clean = not problems
    pass_io = clean and paced and both and mode == "ws" and not cfg["Profile"]
    interactive = pass_io and rtt <= 30
    peak = max(a["Peak"], r["Drain"]["Peak"])
    observed = bool(trace and b["Usec"] and a["Usec"] >= b["Usec"] and m["TimeSec"] > 0)
    elapsed = max(1, m["TimeSec"])
    gain = max(0, a["ProcTicks"] - b["ProcTicks"])
    alloc = d.get("ag_alloc_bytes_total")
    counts = [v["Received"] for v in trace]
    return dict(
        label=cfg["Label"], start=r["Started"], scope=scope, clock=r.get("Clock", "Go monotonic"),
        raw_window=m.get("RawWindowSec"), go_window=m.get("GoWindowSec"), db=r["MySQLVersion"] or "fixture",
        gateway=cfg["Gateway"], gateway_sha=r["GatewaySHA"], driver_sha=r["DriverSHA"],
        mode=mode, size=size, stream_limit=declared, accounts=users, wss=r["Ready"], target=target, active=cfg["Active"],
        seconds=seconds, warm=cfg["Warm"], peers=cfg.get("Peers", 1), soft=cfg["GatewayMem"],
        dial_target=cfg["DialRate"], dial_ok_s=round(r["ReadyRate"], 3), dial_seconds=round(r["ConnectSec"], 4),
        dial_p99_ms=r["HandshakeUS"]["P99"]/1000, limited=r["Limited"], disconnected=r["Disconnections"],
        intended=cfg["Active"] * cfg["Rate"], planned=m["Planned"], sent=m["Sent"], replies=m["Received"],
        within=m["Within"], within_s=round(m["Within"]/seconds, 3), goodput=round(rate, 5),
        one_second_high=max((y-x for x, y in zip(counts, counts[1:])), default=0),
        late=m["Late"], late_pct=round(100*m["Late"]/max(1, m["Planned"]), 6),
        **{k: m[k] for k in ERRORS},
        p50=measured["P50"]/1000, p95=measured["P95"]/1000, p99=rtt,
        p999=measured["P999"]/1000, max_ms=measured["Max"]/1000,
        scheduled_p99=m["PlannedUS"]["P99"]/1000, sendlag_p99=m["SendLagUS"]["P99"]/1000,
        up99=up, down99=down, rss_mib=round(r["SteadyRSS"]/1024, 3),
        tunnel_mib=round(r["Tunnels"]["RssKiB"]/1024, 3), wss_kib=round(rss_per, 4),
        peak_mib=round(peak/MIB, 3), kernel_mib=round(a["Kernel"]/MIB, 2) if "Kernel" in a else None,
        cpu_pct=round(gain/elapsed, 3) if observed else None,
        driver_pct=round((a["DriverTicks"]-b["DriverTicks"])/elapsed, 3) if observed and "DriverTicks" in a else None,
        group_pct=round((a["Usec"]-b["Usec"])/elapsed/10000, 3) if observed else None,
        throttle_ms=round((a["Throttled"]-b["Throttled"])/1000, 3),
        gc=d.get("ag_gc_cycles_total"), alloc_per_msg=round(alloc/m["Received"], 3) if alloc and m["Received"] else None,
        fd=a["FD"], goroutines=end.get("ag_goroutines"), stack_mib=round(end.get("ag_stack_bytes", 0)/MIB, 3),
        select_count=r["MySQLSelects"], select_per_s=round(r["MySQLSelects"]/elapsed, 3),
        waits=d.get("ag_sql_waits_total"), queue_peak=end.get("ag_queue_peak_bytes"), queue_final=closed.get("ag_queue_bytes"),
        checks_ok=clean, paced=paced, io_ok=pass_io, interactive=interactive, issues=",".join(problems),
        config_hash=hashlib.sha256(json.dumps({k:v for k, v in cfg.items() if k != "Label"}, sort_keys=True).encode()).hexdigest()[:16])

def formal(r, x, gate, goal=10000):
    """Evaluate one row. triple() must still check the matched repeats."""
    c = r["Config"]
    if not (x["checks_ok"] and c["MySQL"] and not c["Profile"] and not c.get("Reference")):
        return False
    if x["scope"] != ("shared2" if gate == "cloud" else "edge2"):
        return False
    # Legacy guest-clock rows stay in the CSV, but are exploratory only.
    if r.get("Clock") != "CLOCK_MONOTONIC_RAW":
        return False
    if gate == "cloud":
        affinity = "1" if c.get("Split") else "0-1"
        if (c.get("Split") and c["Procs"] != 1 or
                any(r[k]["Max"] != 324*MIB or r[k]["Cpus"] != affinity
                    for k in ("Start", "Before", "After", "Drain"))):
            return False
    if gate == "admission":
        return r["ConnectSec"] >= 10 and x["seconds"] >= 30 and r["ReadyRate"] >= goal
    if gate == "online":
        return x["seconds"] >= 300 and x["active"] == 0 and x["wss"] >= goal
    if gate == "idle":
        return (x["seconds"] >= 300 and x["active"] == 0 and x["wss"] == 10000 and x["accounts"] == 2500
                and len(r.get("IdleTunnels") or []) == 60 and 0 < x["wss_kib"] < 64)
    if x["seconds"] < 180 or x["warm"] < 30 or r["Measured"]["Goodput"] < goal:
        return False
    if gate == "http":
        return x["mode"] == "http" and x["paced"]
    if gate == "throughput":
        return x["io_ok"]
    if gate in ("interactive", "cloud"):
        return x["interactive"]
    if gate == "joint":
        return (x["interactive"] and x["wss"] == 10000 and x["accounts"] == 2500
                and x["active"] == 202 and x["intended"] == 10100 and x["size"] == 1024
                and x["seconds"] == 180 and x["planned"] == 1818000 and max(r["After"]["Peak"], r["Drain"]["Peak"]) <= TWO_GIB * .85)
    raise ValueError("unknown gate")


def triple(pairs, gate, goal):
    if len(pairs) < 3 or len({x["start"] for _, x in pairs}) != len(pairs):
        return False
    fixed = {(x["config_hash"], x["scope"], x["gateway_sha"], x["driver_sha"], x["db"]) for _, x in pairs}
    return len(fixed) == 1 and all(formal(r, x, gate, goal) for r, x in pairs)


def records(files, prefix=""):
    seen = set()
    for f in files:
        for number, line in enumerate(f.read_text(encoding="utf8").splitlines(), 1):
            row = json.loads(line)
            label = row["Config"]["Label"]
            if not label.startswith(prefix):
                continue
            if label in seen:
                raise ValueError(f"{f.name} duplicate label at line {number}")
            seen.add(label)
            yield row, summarize(row)


def main():
    p = argparse.ArgumentParser(description=__doc__)
    p.add_argument("jsonl", nargs="+", type=pathlib.Path)
    p.add_argument("--csv", type=pathlib.Path)
    p.add_argument("--prefix", default="")
    p.add_argument("--goal", type=int, default=10000)
    p.add_argument("--gate", choices=("joint", "interactive", "throughput", "admission", "idle", "online", "cloud", "http"))
    args = p.parse_args()
    if args.goal <= 0:
        p.error("goal must be positive")
    pairs = list(records(args.jsonl, args.prefix))
    if not pairs:
        p.error("no rows")
    if args.csv:
        with args.csv.open("w", newline="", encoding="utf-8-sig") as out:
            writer = csv.DictWriter(out, fieldnames=list(pairs[0][1]))
            writer.writeheader()
            writer.writerows(x for _, x in pairs)
    else:
        for _, x in pairs:
            print(x["label"], x["scope"], x["wss"], x["goodput"], x["p99"], x["up99"], x["down99"],
                  x["issues"] or ("ok" if x["paced"] else "late"))
    if args.gate:
        result = triple(pairs, args.gate, args.goal)
        print(json.dumps(dict(gate=args.gate, goal=args.goal, passed=result, runs=len(pairs),
                              total=sum(x["replies"] for _, x in pairs),
                              min_goodput=min(x["goodput"] for _, x in pairs),
                              worst_p99_ms=max(x["p99"] for _, x in pairs))))
        return int(not result)
    return 0


if __name__ == "__main__":
    sys.exit(main())
