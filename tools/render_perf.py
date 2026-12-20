#!/usr/bin/env python3
"""Build an offline, read-only capacity report directly from checked records."""
import argparse
import json
from pathlib import Path

import perf_audit as audit


def display(summary, rows, plan):
    observations = {x["label"]: x for x in rows}
    groups = {g["id"]: g for g in summary["checks"]}
    views = []
    keys = ("label", "replies", "goodput", "p50", "p95", "p99", "p999", "up99",
            "down99", "late_pct", "rss_mib")
    for spec in plan["display"]["views"]:
        candidates, cards = [], []
        for name in spec["groups"]:
            g = groups[name]
            audit.require(g["gate"] in ("interactive", "joint", "cloud"), "wrong display gate")
            items = [observations[k] for k in g["labels"]]
            for x in items:
                audit.require(x["mode"] == "ws" and x["scope"] == spec["scope"]
                              and x["size"] == spec["size"] and x["wss"] == spec["wss"]
                              and x["gateway_sha"] == plan["gateway_sha"], "wrong display cohort")
            if g["passed"]:
                candidates.append(g)
            notes = [f'{g["passes"]}/{g["runs"]} 轮达到交互目标',
                     f'每轮 {g["seconds"]} 秒',
                     f'计划 {g["total"]["planned"]:,} 条',
                     f'正确送达 {g["total"]["replies"]:,} 条']
            if not g["passed"]:
                if any(x["p99"] > 30 for x in items):
                    notes.append("有轮次的回显 P99 超过 30 ms")
                if any(not x["paced"] for x in items):
                    notes.append("有轮次的迟发占比超过 0.1%")
                if any(x["checks_ok"] and x["paced"] and not x["io_ok"] for x in items):
                    notes.append("有轮次的内部转发 P99 未能证明小于 10 ms")
                if any(not x["checks_ok"] for x in items):
                    notes.append("存在校验失败，详见逐轮检查表")
            cards.append(dict(ok=g["passed"], rate=g["intended"], min=g["minimum_goodput"],
                              ms=g["worst_ms"]["p99"], note=" · ".join(notes),
                              rows=[{k: x[k] for k in keys} for x in items]))
        audit.require(candidates, "a view must include at least one successful group")
        best = max(candidates, key=lambda x: x["minimum_goodput"])
        stats = [
            ["达标档最低有效速率", f'{best["minimum_goodput"]:,.2f}', "条/秒 · 按完整回显计数"],
            ["最慢一轮往返 P99", f'{best["worst_ms"]["p99"]:.2f}', "毫秒 · 目标 ≤ 30 ms"],
            ["该档正确送达", f'{best["total"]["replies"]:,}', f'{best["runs"]} 轮 × {best["seconds"]} 秒'],
        ]
        views.append(dict(id=spec["id"], title=spec["title"], name=spec["name"],
                          context=spec["context"], summary=spec["summary"], stats=stats,
                          subtitle=spec.get("subtitle", "每档按计划条数排列。实线长度表示三轮中最慢的 P99。"),
                          groups=sorted(cards, key=lambda x: x["rate"])))
    checks = [[[title, sub, summary["verdicts"][tag]] for tag, title, sub in col]
              for col in plan["display"]["checks"]]
    return dict(views=views, checks=checks, date=plan["display"]["date"],
                footer=f'网关 SHA-256　{plan["gateway_sha"][:16]}…　·　'
                       f'{summary["regular_rows"]} 轮常规记录　·　{summary["special_rows"]} 轮专项记录'
                       '　·　包含探索、校准和未达标轮次。')


def render(source, plan, output):
    summary, rows = audit.audit(source, plan)
    audit.require(not summary["different"], "a declared benchmark verdict no longer matches")
    data = display(summary, rows, plan)
    template = Path(__file__).with_name("perf_report.html").read_text(encoding="utf8")
    marker = "__PA_AUDIT__"
    audit.require(template.count(marker) == 1, "bad template")
    encoded = json.dumps(data, ensure_ascii=False, allow_nan=False, separators=(",", ":"))
    html = template.replace(marker, encoded.replace("<", "\\u003c"))
    output.write_text(html, encoding="utf8", newline="")


def main():
    p = argparse.ArgumentParser(description=__doc__)
    p.add_argument("evidence", type=Path)
    p.add_argument("plan", type=Path)
    p.add_argument("report", type=Path)
    args = p.parse_args()
    render(args.evidence, json.loads(args.plan.read_text(encoding="utf8")), args.report)


if __name__ == "__main__":
    main()
