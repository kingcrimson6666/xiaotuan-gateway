"""Reproducible S0 only, on loopback with a separate synthetic echo process.
All three binaries inherit the same CPU limit as the harness. Never use these
numbers to estimate capacity on a dedicated machine.
"""
import argparse
from contextlib import ExitStack
import json
import os
from pathlib import Path
import re
import subprocess
import tempfile
import threading
import time
from urllib.request import build_opener, ProxyHandler

from local_process import ports, stop
from s0_observe import counters, difference, group_path, inventory


def resource(pid):
    path = Path("/proc") / str(pid)
    ticks = os.sysconf("SC_CLK_TCK")
    stat = (path / "stat").read_text().split()
    mem = dict(re.findall(r"(VmRSS|VmHWM):\s+(\d+)", (path / "status").read_text()))
    return (int(stat[13])+int(stat[14])) / ticks, int(mem["VmRSS"]), int(mem["VmHWM"])


def percentile_bucket(prev, curr, prefix, pct):
    old = prev.get(prefix + "_count", 0)
    total = curr[prefix + "_count"] - old
    if not total:
        return None
    for name, val in curr.items():
        if name.startswith(prefix + "_bucket") and val - prev.get(name, 0) >= total*pct/100:
            upper = name.split('"')[1]
            return int(float(upper)*1e6) if upper != "+Inf" else ">50000"
    raise ValueError("missing bucket")


def main(bindir, report, root, stack, fast, sweep, profiler=None):
    assert __debug__ and os.getuid() != 0
    public, tunnel, admin = ports(3)
    lab = root / "sandbox"
    subprocess.run([bindir / "lab", "-dir", lab, "-https", public, "-grpc", tunnel, "-admin", admin], check=True)
    cfg = lab / "ingress/gateway.json"
    cfg.write_text(json.dumps({**json.loads(cfg.read_text()), "profiling": True}))
    proc = {}
    for name, folder in (("gateway", "ingress"), ("connector", "computer")):
        proc[name] = subprocess.Popen([bindir / name], cwd=lab / folder, stdin=subprocess.DEVNULL)
        stack.callback(stop, proc[name])
    gateway = proc["gateway"]
    client = build_opener(ProxyHandler({}))

    def get(path):
        with client.open("http://" + admin + path, timeout=15) as resp:
            return resp.read()

    def metrics():
        lines = [line.split() for line in get("/metrics").decode().splitlines() if line.startswith("ag_")]
        return {name: float(val) for name, val in lines}

    def ready():
        for _ in range(140):
            try:
                m = metrics()
                if (m.get("ag_agents") == 1 and m.get("ag_devices") == 0 and
                        m.get("ag_queue_bytes") == 0 and m.get("ag_commands_inflight") == 0):
                    return m
            except OSError:
                pass
            time.sleep(.08)
        raise RuntimeError("gateway not at baseline")

    ready()
    failures = []
    group = group_path()
    with report.open("x", encoding="utf8") as out:
        def record(obj):
            print(json.dumps(obj, separators=(",", ":"), ensure_ascii=False), file=out, flush=True)

        record(dict(type="environment", stamp=time.strftime("%Y-%m-%dT%H:%M:%S%z"),
                    **inventory(bindir),
                    go=subprocess.check_output(["go", "version"], text=True).strip(),
                    procs=os.getenv("GOMAXPROCS"), memory=os.getenv("GOMEMLIMIT"),
                    cpu=os.cpu_count(), machine=os.uname().machine, kernel=os.uname().release,
                    model="synthetic echo", protocol="WSS HTTPS gRPC mTLS", scope="loopback S0",
                    clients=2, computers=1))
        def run(mode, size, batch, iteration, workers=4, rate=50, count=150, hold=3, measurement="sample"):
            before = ready()
            cpu, rss, _ = resource(gateway.pid)
            peak = rss
            cmd = [bindir / "bench", "-origin", "https://" + public, "-client", lab / "client",
                   "-mode", mode, "-size", str(size), "-workers", str(workers), "-rate", str(rate),
                   "-n", str(count), "-hold", str(hold)+"s"]
            if batch:
                cmd.append("-batch")
            group_start = counters(group)
            start = time.monotonic()
            p = subprocess.Popen(cmd, stdout=subprocess.PIPE, text=True)
            devices = 0
            try:
                while p.poll() is None:
                    peak = max(peak, resource(gateway.pid)[1])
                    if mode == "idle":
                        devices = max(devices, int(metrics()["ag_devices"]))
                    if time.monotonic()-start > 35:
                        raise TimeoutError("benchmark did not exit")
                    time.sleep(.12)
                row = json.loads(p.stdout.read())
            finally:
                stop(p)
            wall = time.monotonic() - start
            after = ready()
            shared = difference(group_start, counters(group))
            cpu1, final, high = resource(gateway.pid)
            diff = lambda name: int(after[name]-before[name])
            frames, writes = diff("ag_ws_frames_total"), diff("ag_ws_writes_total")
            row.update(type=measurement, iteration=iteration, group=shared, wall_s=round(wall,3),
                       gw_cpu_s=round(cpu1-cpu,3), gw_rss_start_kib=rss, gw_rss_max_sample_kib=peak,
                       gw_rss_end_kib=final, process_high_water_kib=high, observed_idle=devices,
                       gw_gc=diff("ag_gc_cycles_total"), gw_goroutines_end=int(after["ag_goroutines"]),
                       queued_samples=diff("ag_queue_seconds_count"),
                       queue_p99_upper_us=percentile_bucket(before,after,"ag_queue_seconds",99),
                       queue_high_water_bytes=int(after["ag_queue_peak_bytes"]),
                       queue_rejections=diff("ag_queue_rejections_total"), gw_rejections=diff("ag_rejections_total"),
                       gw_drops=diff("ag_drops_total"), gw_reconnects=diff("ag_registrations_total"),
                       ws_frames=frames, ws_writes=writes, exit=p.returncode)
            record(row)
            if (p.returncode or frames!=row["Delivered"]*(mode=="ws") or writes!=row["Writes"]
                    or (mode=="idle" and devices!=workers) or
                    any(row[k] for k in ("gw_drops","queue_rejections","gw_rejections","gw_reconnects"))):
                failures.append((mode,size,batch,iteration))
            print(f"{measurement} {iteration} {mode}{'+' if batch else ''} {size}B "
                  f"{row['Delivered']}/{row['Planned']} writes={writes} p99={row['RTTus']['P99']}us "
                  f"queue≤{row['queue_p99_upper_us']}us", flush=True)

        run("ws", 256, True, 0, count=50, measurement="warmup")
        for iteration in range(1,2 if fast else 4):
            run("idle", 256, False, iteration, workers=12, hold=2)
            if sweep:
                for concurrency in (2, 4, 8):
                    run("ws", 1024, False, iteration, workers=concurrency, rate=100, count=300)
                continue
            for size in (256, 1024):
                for batch in ((False,True) if iteration%2 else (True,False)):
                    run("ws",size,batch,iteration,count=50 if fast else 150)
                run("http",size,False,iteration,workers=2,rate=25,count=25 if fast else 75)
        if not fast and not sweep:
            profile = root / "cpu.pprof"
            def capture():
                profile.write_bytes(get("/debug/pprof/profile?seconds=4"))
            monitor = threading.Thread(target=capture, daemon=True)
            monitor.start()
            run("ws",1024,True,0,workers=4,count=235,measurement="profile")
            monitor.join(timeout=15)
            if monitor.is_alive() or not profile.exists() or not profile.stat().st_size:
                raise RuntimeError("empty CPU profile")
            # Some isolated builders mount their persistent Go cache noexec.
            # Allow the same tool installed in the ephemeral binary directory.
            pprof = [str(profiler.resolve(strict=True))] if profiler else ["go", "tool", "pprof"]
            result = subprocess.run([*pprof, "-top", "-nodecount=12",
                                     str(bindir / "gateway"), str(profile)],
                                    capture_output=True, text=True, timeout=45)
            if result.returncode or "Total samples" not in result.stdout:
                raise RuntimeError("CPU profile analysis failed: " + result.stderr[:400])
            record(dict(type="profile_top",text=result.stdout))
        baseline = ready()
        record(dict(type="exit",active=baseline["ag_devices"],queue_bytes=baseline["ag_queue_bytes"],
                    inflight=baseline["ag_commands_inflight"],failures=failures))
        if failures:
            raise AssertionError(failures)
    print("S0: PASS; no missing, duplicate, out-of-order or changed echo. No capacity claim.")


if __name__ == "__main__":
    parser = argparse.ArgumentParser()
    parser.add_argument("bin",type=Path)
    parser.add_argument("report",type=Path)
    parser.add_argument("--fast",action="store_true",help="diagnostic dry run without profile")
    parser.add_argument("--sweep",action="store_true",help="short 200/400/800 sends per second, loopback only")
    parser.add_argument("--pprof", type=Path, help="explicit Go pprof binary for isolated builders with a noexec cache")
    opts = parser.parse_args()
    with tempfile.TemporaryDirectory(prefix="pa-s0-") as path, ExitStack() as stack:
        main(opts.bin.resolve(),opts.report.resolve(),Path(path),stack,opts.fast,opts.sweep,opts.pprof)
