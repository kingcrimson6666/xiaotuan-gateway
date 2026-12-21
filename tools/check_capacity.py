"""Recalculate the published historical samples. No network, credentials or Go required."""

from __future__ import annotations

import csv
import hashlib
import io
import json
import re
from pathlib import Path

DATA = Path(__file__).resolve().parents[1] / "docs" / "benchmarks"
# Fixed workload matrix, (active devices, messages per device per second).
CASES = {
    "dedicated-14k": (280, 50),
    "dedicated-15k": (300, 50),
    "dedicated-16k": (320, 50),
    "shared-1920": (32, 60),
    "shared-2080": (32, 65),
    "idle": (0, 0),
}


def require(ok, message):
    if not ok:
        raise ValueError(message)


def read_bins(raw, expected):
    rows = csv.reader(io.StringIO(raw.decode("ascii")))
    require(next(rows, []) == ["upper_us", *expected], "unexpected histogram columns")
    columns = {key: [] for key in expected}
    prior = -1
    for row in rows:
        require(len(row) == len(expected) + 1, "truncated histogram row")
        require(all(cell.isdecimal() for cell in row), "invalid histogram count")
        upper = int(row[0])
        require(upper > prior, "unordered or repeated bin")
        prior = upper
        for key, count in zip(expected, row[1:]):
            if int(count):
                columns[key].append((upper, int(count)))
    return columns


def p99(bins, samples):
    """Non-cumulative bins with inclusive upper bounds in microseconds."""
    require(samples > 0 and sum(n for _, n in bins) == samples, "histogram count mismatch")
    rank = (99 * samples + 99) // 100
    running = 0
    for upper, n in bins:
        running += n
        if running >= rank:
            return upper
    raise ValueError("missing percentile")


def calculate(document, raw):
    require(document["schema"] == 1 and document["historical"] is True, "unknown dataset")
    for key in ("gateway_sha256", "driver_sha256"):
        require(re.fullmatch("[a-f0-9]{64}", document[key]), "invalid historical build id")
    require(hashlib.sha256(raw).hexdigest() == document["histograms_sha256"], "CSV digest mismatch")
    cases = document["cases"]
    require(tuple(c["id"] for c in cases) == tuple(CASES), "missing or duplicated case")
    keys = [
        f"{name}.{i}.{kind}"
        for name in CASES
        if name != "idle"
        for i in (1, 2, 3)
        for kind in ("rtt", "scheduled")
    ]
    bins = read_bins(raw, keys)
    output = {}
    for case in cases:
        name = case["id"]
        shared = name.startswith("shared")
        idle = name == "idle"
        require([r["round"] for r in case["rounds"]] == [1, 2, 3], f"{name}: rounds")
        require(
            case["quota_cpus"] == 2 and case["memory_mib"] == (324 if shared else 2048),
            f"{name}: gateway budget",
        )
        require(
            case["wss"] == case["mtls_tunnels"] * 4 == (24576 if idle else 64 if shared else 10000),
            f"{name}: connections",
        )
        require(
            (case["warmup_s"], case["window_s"]) == ((0, 300) if idle else (30, 180)),
            f"{name}: window",
        )
        require(case["payload_bytes"] == (0 if idle else 1024), f"{name}: payload")
        active, rate = CASES[name]
        require((case["active"], case["per_second"]) == (active, rate), f"{name}: workload")
        target = active * rate
        rates, actual, scheduled = [], [], []
        total = 0
        for trial in case["rounds"]:
            require(
                trial["ready"] == trial["final_probes"] == case["wss"]
                and trial["disconnections"] == 0,
                f"{name}: disconnected client",
            )
            if idle:
                require(
                    "received" not in trial and "rtt_p99_us" not in trial, "unexpected idle samples"
                )
                continue
            count = trial["received"]
            require(trial["sent"] == count == target * case["window_s"], f"{name}: delivery")
            require(
                0 <= trial["within_window"] <= count and 0 <= trial["late"] * 1000 <= count,
                f"{name}: pacing counts",
            )
            require(trial["elapsed_ns"] >= case["window_s"] * 10**9, f"{name}: elapsed")
            total += count
            rates.append(count * 10**9 / trial["elapsed_ns"])
            for kind, results in (("rtt", actual), ("scheduled", scheduled)):
                key = f"{name}.{trial['round']}.{kind}"
                value = p99(bins[key], count)
                require(value == trial[kind + "_p99_us"], f"{key}: incorrect P99")
                results.append(value)
        output[name] = {
            "received": total,
            "minimum_rate": min(rates, default=None),
            "worst_rtt_us": max(actual, default=None),
            "worst_scheduled_us": max(scheduled, default=None),
            "rounds_within_30ms": sum(x <= 30000 for x in actual) if actual else None,
        }
    return output


def main():
    results = calculate(
        json.loads((DATA / "capacity.json").read_bytes()), (DATA / "latency.csv").read_bytes()
    )
    print("Historical loopback data only. Rates are complete echoes/s, latencies are ms.")
    print("case              received     min rate   RTT P99   scheduled P99   RTT <= 30 ms")
    for name, r in results.items():
        if r["minimum_rate"] is None:
            print(f"{name:16}  no payload, no latency statistic")
            continue
        print(
            f"{name:16} {r['received']:9,d}  {r['minimum_rate']:11,.2f} "
            f"{r['worst_rtt_us'] / 1000:9.3f} {r['worst_scheduled_us'] / 1000:15.3f} "
            f"{r['rounds_within_30ms']:10d}/3"
        )


if __name__ == "__main__":
    main()
