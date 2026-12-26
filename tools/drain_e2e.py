"""Verify SIGTERM at a real request boundary on temporary Linux loopback processes."""
import argparse
from concurrent.futures import ThreadPoolExecutor
from contextlib import ExitStack
import json
import os
from pathlib import Path
import signal
import ssl
import subprocess
import tempfile
import time
from urllib.error import HTTPError
from urllib.request import HTTPSHandler, ProxyHandler, Request, build_opener

from local_process import ports, stop


def eventually(check, why):
    until = time.monotonic() + 6
    while time.monotonic() < until:
        try:
            if check():
                return
        except OSError:
            pass
        time.sleep(0.04)
    raise RuntimeError(why)


def verify(binaries, root, stack):
    if os.getuid() == 0 or not __debug__:
        raise RuntimeError("run as a regular user with assertions")
    public, tunnel, admin = ports(3)
    lab = root / "lab"
    subprocess.run([binaries / "lab", "-dir", lab, "-https", public, "-grpc", tunnel,
                    "-admin", admin], check=True)
    children = []
    for name, folder in (("gateway", "ingress"), ("connector", "computer")):
        p = subprocess.Popen([binaries / name], cwd=lab / folder, stdin=subprocess.DEVNULL)
        stack.callback(stop, p)
        children.append(p)
    gateway, echo = children
    local = build_opener(ProxyHandler({}))

    def probe(path):
        try:
            with local.open("http://" + admin + path, timeout=2) as r:
                return r.status
        except HTTPError as e:
            e.close()
            return e.code

    def metrics():
        with local.open("http://" + admin + "/metrics", timeout=2) as r:
            rows = r.read().decode("ascii").splitlines()
            return dict(line.split() for line in rows if line.startswith("ag_"))

    eventually(lambda: metrics()["ag_agents"] == "1", "missing echo")
    assert probe("/readyz") == probe("/livez") == 200
    tls = ssl.create_default_context(cafile=str(lab / "client/root.crt"))
    client = build_opener(ProxyHandler({}), HTTPSHandler(context=tls))
    token = next((lab / "client").glob("*.token")).read_text()
    payload = {"operation": "single-echo"}
    request = Request("https://" + public + "/v1/requests", data=json.dumps(payload).encode(),
                      headers={"Authorization": "Bearer " + token, "Content-Type": "application/json"})

    def write_once():
        with client.open(request, timeout=12) as r:
            assert r.status == 200
            return json.load(r)

    # Only our disposable echo child is paused, never an existing service.
    with ThreadPoolExecutor(max_workers=1) as pool:
        echo.send_signal(signal.SIGSTOP)
        try:
            response = pool.submit(write_once)
            eventually(lambda: metrics()["ag_commands_total"] == "1", "write was not accepted")
            gateway.terminate()
            eventually(lambda: probe("/readyz") == 503, "gateway did not drain")
            assert probe("/livez") == 200 and not response.done()
            state = metrics()
            assert state["ag_draining"] == state["ag_agents"] == state["ag_commands_inflight"] == "1"
        finally:
            echo.send_signal(signal.SIGCONT)
        assert response.result(timeout=8) == payload
    assert gateway.wait(timeout=8) == 0
    print("PASS SIGTERM: readiness closed, liveness retained, in-flight POST returned before exit")


if __name__ == "__main__":
    parser = argparse.ArgumentParser()
    parser.add_argument("bin", type=Path)
    with tempfile.TemporaryDirectory(prefix="gateway-drain-") as path, ExitStack() as stack:
        verify(parser.parse_args().bin.resolve(), Path(path), stack)
