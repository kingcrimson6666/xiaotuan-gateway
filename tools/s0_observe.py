"""Optional Linux counters for the whole experiment group, including clients.
Do not record host identifiers or cgroup paths.
"""
import hashlib
from pathlib import Path
import subprocess


def inventory(bindir):
    git = subprocess.run(["git", "rev-parse", "HEAD"], capture_output=True, text=True)
    result = {}
    for name in ("gateway", "connector", "bench", "lab"):
        with (bindir / name).open("rb") as source:
            digest = hashlib.sha256()
            for chunk in iter(lambda: source.read(1024 * 1024), b""):
                digest.update(chunk)
            result[name] = digest.hexdigest()
    return {"git": git.stdout.strip() if git.returncode == 0 else "unversioned", "binary_sha256": result}


def group_path():
    try:
        group = next(row[3:] for row in Path("/proc/self/cgroup").read_text().splitlines()
                     if row.startswith("0::/"))
        mount = Path("/sys/fs/cgroup")
        path = (mount / group.lstrip("/")).resolve(strict=True)
        if path.is_relative_to(mount) and (path / "cpu.stat").is_file():
            return path
    except (StopIteration, OSError, RuntimeError):
        pass
    return None


def counters(path):
    if path is None:
        return {}
    data = {}
    for file, prefix, keys in (
            ("cpu.stat", "cpu", ("usage_usec", "nr_periods", "nr_throttled", "throttled_usec")),
            ("memory.events", "mem", ("high", "max", "oom", "oom_kill"))):
        try:
            for row in (path / file).read_text().splitlines():
                key, value = row.split()
                if key in keys:
                    data[prefix + "_" + key] = int(value)
        except (OSError, ValueError):
            pass
    for resource in ("cpu", "memory", "io"):
        try:
            for row in (path / (resource + ".pressure")).read_text().splitlines():
                parts = row.split()
                if parts and parts[0] == "some":
                    total = next(p[6:] for p in parts[1:] if p.startswith("total="))
                    data[resource + "_stall_usec"] = int(total)
        except (OSError, StopIteration, ValueError):
            pass
    return data


def difference(before, after):
    # Unreadable or reset counters are absent. Do not silently turn them into zero.
    return {k: v-before[k] for k, v in after.items() if k in before and v >= before[k]}
