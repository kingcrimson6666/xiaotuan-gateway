"""Turn one complete S0 JSONL into a checked Markdown table.

The ranges are per-run values. Quantiles are never pooled or averaged.
A malformed, partial or failed run returns a nonzero exit code.
"""
import argparse
from collections import defaultdict
import json
import math
from pathlib import Path


def require(value, reason):
    if not value:
        raise ValueError(reason)


def report(path):
    data = [json.loads(line) for line in path.read_text("utf8").splitlines() if line.strip()]
    require(len(data) > 2 and data[0].get("type") == "environment", "missing environment")
    env = data[0]
    require(env["scope"] == "loopback S0" and env["model"] == "synthetic echo", "wrong scope")
    require(data[-1] == dict(type="exit", active=0, queue_bytes=0, inflight=0, failures=[]), "unclean exit")
    groups = defaultdict(list)
    idle = []
    for row in data[1:-1]:
        if row.get("type") in ("profile_top", "profile", "warmup"):
            continue
        require(row["type"] == "sample", "unknown record")
        require(not any(row[k] for k in ("exit", "Duplicates", "Corrupt", "OutOfOrder", "Failed", "Timeouts",
                "Rejected", "Missed", "gw_drops", "gw_reconnects", "queue_rejections", "gw_rejections")), "failed sample")
        if row["Mode"] == "idle":
            require(row["observed_idle"] == row["Workers"] == row["Connected"] == 12, "idle mismatch")
            idle.append(row["iteration"])
            continue
        ws = row["Mode"] == "ws"
        rate = row["Workers"] * row["RatePerWorker"]
        require(row["Delivered"] == row["Sent"] == row["Planned"] == 3*rate, "send/delivery mismatch")
        require(row["ws_frames"] == (row["Delivered"] if ws else 0), "server/client frame mismatch")
        require(row["ws_writes"] == row["Writes"], "server/client write mismatch")
        require(not ws or row["Connected"] == row["Workers"], "incomplete handshake")
        require(math.isclose(row["DeliveredPerSec"], row["Delivered"]/row["DurationSec"], abs_tol=.011), "incorrect goodput")
        groups[(row["Mode"], row["Size"], rate, row["Batched"])].append(row)

    sweep = {("ws", 1024, rate, False) for rate in (200,400,800)}
    paired = {(mode, size, rate, batch) for size in (256,1024) for mode,rate,batch in (
        ("http",50,False), ("ws",200,False), ("ws",200,True))}
    require(set(groups) in (sweep,paired) and sorted(idle) == [1,2,3], "incomplete load matrix")
    result = ["### " + ("固定负载和合并对照" if set(groups)==paired else "三档负载"),
              "", "提交 `" + env["git"][:12] + "`，范围为各轮的最小值至最大值。每档 3 轮，每轮计划 3 秒。",
              "", "| 模式 | 每条 B | 计划条/秒 | 实收条/秒 | 送达总数 | 迟发 | 往返 P50 ms | P95 ms | P99 ms | 排队 P99 上界 ms | WS 写入 |",
              "| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: |"]
    for (mode, size, rate, batch), rows in sorted(groups.items()):
        require(sorted(r["iteration"] for r in rows) == [1,2,3], "wrong repetition count")

        def spread(values, precision=3):
            numbers = list(values)
            lo, hi = min(numbers), max(numbers)
            return f"{lo:.{precision}f}" if lo == hi else f"{lo:.{precision}f}–{hi:.{precision}f}"

        latency = [spread(r["RTTus"][p]/1000 for r in rows) for p in ("P50","P95","P99")]
        bounds = [r["queue_p99_upper_us"] for r in rows]
        require(all(isinstance(v, int) or v == ">50000" for v in bounds), "missing queue statistic")
        queue_label = ">50" if ">50000" in bounds else f"{max(bounds)/1000:.3f}"
        result.append("| " + " | ".join(map(str, [
            ("WSS 合并" if batch else "WSS 逐条") if mode=="ws" else "HTTPS",
            size, rate, spread((r["DeliveredPerSec"] for r in rows),2),
            sum(r["Delivered"] for r in rows), sum(r["Late"] for r in rows), *latency,
            queue_label,
            sum(r["Writes"] for r in rows) if mode=="ws" else "—"])) + " |")
    result.extend(["", "已核对客户端、网关和结束状态。迟发指比计划晚超过一个发送周期，不计为丢失。"])
    return "\n".join(result)


if __name__ == "__main__":
    parser = argparse.ArgumentParser()
    parser.add_argument("files", type=Path, nargs="+")
    print("\n\n".join(report(p) for p in parser.parse_args().files))
