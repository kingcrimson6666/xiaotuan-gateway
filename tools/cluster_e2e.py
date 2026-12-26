"""Two separate gateway processes with fresh local MySQL and Redis.

Run ONLY under tools/isolated-mysql.sh. Test identity fixtures live for the
duration of this subprocess. The test never connects to an existing Redis.
"""
import argparse
import asyncio
from contextlib import ExitStack
import json
import os
from pathlib import Path
import ssl
import subprocess
import tempfile
import time

import aiohttp
from local_process import ports, stop

try:
    from asyncio import timeout as deadline
except ImportError:  # Python 3.10
    from async_timeout import timeout as deadline


def put(path, obj):
    with path.open("w", encoding="utf8") as out:
        json.dump(obj, out)
    path.chmod(0o600)


async def run(bin_dir, root, stack, candidate=None, desktop_pair=False):
    assert __debug__ and os.getuid() != 0
    dsn = os.environ.pop("AG_TEST_DSN")
    assert dsn.startswith("ag_test:") and dsn.endswith("/test.sock)/ag_test") and "ag-mysql." in dsn
    mysql_file = root / "mysql"
    mysql_file.write_text(dsn)
    mysql_file.chmod(0o600)
    base = Path(os.environ["DB_PREFIX"]).resolve()
    sock = root / "r.sock"

    def spawn(*args, cwd=root, env=None):
        p = subprocess.Popen(args, cwd=cwd, stdin=subprocess.DEVNULL, env=env)
        stack.callback(stop, p)
        return p

    def redis():
        p = spawn(base / "bin/redis-server", "--port", "0", "--unixsocket", sock,
                  "--unixsocketperm", "700", "--save", "", "--appendonly", "no",
                  "--logfile", str(root / "redis.log"), "--dir", str(root),
                  env={**os.environ, "LD_LIBRARY_PATH": str(base / "lib/x86_64-linux-gnu")})
        for _ in range(60):
            if sock.exists() and p.poll() is None:
                return p
            time.sleep(.05)
        raise RuntimeError("temporary Redis unavailable")

    store = redis()
    names = ("east", "west")
    addresses = ports(8)
    if candidate:
        lab = candidate.resolve(strict=True)
        assert (lab / "east/peer.crt").is_file() and not (lab / "finish").exists()
        addresses[0], addresses[2] = "127.0.0.1:26843", "127.0.0.1:26845"
        addresses[5], addresses[6] = "127.0.0.1:26844", "127.0.0.1:26846"
    else:
        lab = root / "lab"
        subprocess.run([bin_dir / "lab", "-peers", "-dir", lab, "-grpc", addresses[1]], check=True)

    def control(op, *args):
        subprocess.run([bin_dir / "control", "-mysql-file", mysql_file, *args, op], check=True)

    control("init")
    devices = ("desk-a", "web-a")
    for dev in devices:
        control("enroll", "-account", "synthetic-a", "-device", dev)
    if desktop_pair and not candidate:
        raise ValueError("desktop pairing needs an isolated candidate")
    pair = lab / "client/pairing.code" if desktop_pair else root / "pair"
    control("issue", "-account", "synthetic-a", "-instance", "lab-a", "-out", pair)
    template = json.loads((lab / "ingress/gateway.json").read_text())
    template.pop("lab_only")
    template["mysql_file"] = str(mysql_file)
    gw = []
    for i, name in enumerate(names):
        public, tunnel, admin, peer = addresses[i*4:i*4+4]
        private = lab / name
        other = int(not i)
        node = dict(node=name, listen=peer, peers={names[other]: addresses[4*other+3]},
                    redis=dict(socket=str(sock), namespace="qa"),
                    tls=dict(cert=str(private / "peer.crt"), key=str(private / "peer.key"),
                             ca=str(private / "ca.crt")))
        f = root / (name + ".json")
        put(f, {**template, "https": public, "grpc": tunnel, "admin": admin, "cluster": node})
        gw.append(spawn(bin_dir / "gateway", "-config", f, cwd=lab / "ingress"))

    def connector(i):
        source = lab / "computer"
        path = source / ("pc" + str(i) + ".json")
        put(path, {**json.loads((source / "connector.json").read_text()), "address": addresses[4*i+1]})
        return spawn(bin_dir / "connector", "-config", path, cwd=source)

    tls = ssl.create_default_context(cafile=str(lab / "client/root.crt"))
    tokens = [dict(Authorization="Bearer " + (lab / "client" / f"{dev}.token").read_text()) for dev in devices]
    async with aiohttp.ClientSession(connector=aiohttp.TCPConnector(ssl=tls), trust_env=False,
                                    timeout=aiohttp.ClientTimeout(total=12)) as session:
        async def metrics(i):
            async with session.get("http://" + addresses[i*4+2] + "/metrics") as r:
                lines = (await r.text()).splitlines()
                # Counters are integral. Histogram sums are fractional seconds.
                return {name: int(value) if value.isdecimal() else float(value)
                        for name, value in (line.split() for line in lines if line.startswith("ag_"))}

        async def probes(ready):
            for i in (0, 1):
                for path, expected in (("/livez", 200), ("/readyz", ready)):
                    async with session.get("http://" + addresses[i*4+2] + path) as r:
                        assert r.status == expected, (i, path, r.status, expected)

        async def wait(i, count):
            async with deadline(22):
                while True:
                    if gw[i].poll() is not None:
                        raise RuntimeError("gateway exited")
                    try:
                        if (await metrics(i))["ag_agents"] == count:
                            return
                    except aiohttp.ClientError:
                        pass
                    await asyncio.sleep(.09)

        async def call(i, path="/v1/assistant", *, body=None, dev=0, status=200, headers=None):
            auth = headers if headers is not None else tokens[dev]
            async with session.request("GET" if body is None else "POST", "https://" + addresses[i*4] + path,
                                       headers=auth, json=body, allow_redirects=False) as r:
                value = await r.json()
                if r.status != status:
                    raise AssertionError((i, path, status, r.status, value.get("error")))
                return value

        async def socket(i, path="/api/ws", dev=0, ticket=None, events=False):
            auth = {} if ticket else tokens[dev]
            sub = ["pa-events-v1" if events else "hermes-gateway-v1"]
            if ticket:
                sub.append("hermes-gateway-ticket." + ticket)
            return await session.ws_connect("https://" + addresses[i*4] + path, headers=auth, protocols=sub)

        await wait(0, 0)
        await wait(1, 0)
        if not candidate:
            await probes(200)
        await call(1, status=409)
        if not desktop_pair:
            body = {"code": pair.read_text()}
            binding = await call(1, "/v1/gateway/pair", body=body, status=201)
            assert binding["instance"] == "lab-a"
            await call(0, "/v1/gateway/pair", body=body, status=409)
        if candidate:
            # A separately sandboxed Connector joins the second node. Never
            # execute the synthetic POST, fault or revocation tests on Hermes.
            (lab / "ready").touch(exist_ok=False)
            print("ready: waiting for external connector", flush=True)
            async with deadline(240):
                while (await metrics(1))["ag_agents"] != 1:
                    await asyncio.sleep(.3)
            if desktop_pair:
                assert (await call(1, "/v1/gateway/me"))["binding"]["instance"] == "lab-a"
                await call(1, "/v1/gateway/pair", body={"code": pair.read_text()}, status=409)
                print("desktop paired; replay rejected by the other node", flush=True)
            (lab / "paired").touch(exist_ok=False)
            print("west registered, east accepts desktop connections", flush=True)
            for _ in range(720):
                if (lab / "finish").exists():
                    break
                await asyncio.sleep(1)
            east, west = await metrics(0), await metrics(1)
            for name, row in [("east",east),("west",west)]:
                print(name, {key: row[key] for key in ("ag_agents","ag_peer_transfers_total",
                    "ag_peer_errors_total","ag_peer_cancelled_total","ag_client_cancelled_total",
                    "ag_drops_total","ag_agent_disconnects_total","ag_devices","ag_commands_total","ag_responses_total",
                    "ag_queue_rejections_total","ag_queue_bytes","ag_ws_frames_total","ag_ws_writes_total")}, flush=True)
            assert east["ag_peer_transfers_total"] > 0 and west["ag_commands_total"] > 0
            return
        pc = connector(0)
        await wait(0, 1)
        for i in range(2):
            received = await call(i, dev=i)
            assert received["device"] == devices[i] and received["account"] == "synthetic-a"
        await call(1, headers={**tokens[0], "X-Pa-Handoff": "forged"}, status=403)
        await call(1, headers={**tokens[0], "Origin": "https://untrusted.invalid"}, status=403)
        await call(1, "/v1/assistant?account=other", status=403)
        assert await call(1, "/v1/requests", body={"message": "联验"}) == {"message": "联验"}
        print("T01/T02/T10 shared MySQL, one pair, replay denied, both identities, origin and path OK")
        # Mint on the owner, upgrade at the other edge, consume only once globally.
        ticket = (await call(0, "/v1/gateway/tickets", body={"purpose": "interactive"}, status=201))["ticket"]
        ws = await socket(1, ticket=ticket)
        try:
            replay = await socket(0, ticket=ticket)
        except aiohttp.WSServerHandshakeError as e:
            assert e.status == 401
        else:
            await replay.close()
            raise AssertionError("ticket replay")
        await ws.send_json({"id": "hello"})
        assert await ws.receive_json(timeout=4) == {"id": "hello"}
        await ws.close()
        events = await socket(1, "/v1/events?after=0", dev=1, events=True)
        assert (await events.receive_json(timeout=4))["cursor"] == 1
        await events.close()
        assert (await metrics(1))["ag_peer_transfers_total"] >= 4
        print("T11 mTLS peer HTTP + multiplexed native and event WebSockets, cross-node ticket replay denied")
        competing = connector(1)
        await asyncio.sleep(.7)
        await wait(0, 1)
        assert (await metrics(1))["ag_agents"] == 0
        stop(competing)
        stop(pc)
        await wait(0, 0)
        pc = connector(1)
        await wait(1, 1)
        assert (await call(0, dev=1))["device"] == devices[1]
        assert (await metrics(0))["ag_peer_transfers_total"] >= 1
        print("T11 competing registration rejected, migration east -> west OK")
        opened = await socket(0)
        stop(store)
        await probes(503)
        for i in range(2):
            assert (await call(i, status=503))["error"] == "route_unavailable"
        await wait(1, 0)
        assert (await opened.receive(timeout=7)).type in (aiohttp.WSMsgType.CLOSE, aiohttp.WSMsgType.CLOSED,
                                                        aiohttp.WSMsgType.ERROR)
        await opened.close()
        assert (await metrics(1))["ag_lease_failures_total"] >= 1
        store = redis()
        await wait(1, 1)
        await probes(200)
        assert (await call(0, dev=1))["device"] == devices[1]
        print("T11 Redis outage closed active channel, new calls failed closed, liveness 200, readiness 200/503/200, rediscovery OK")
        opened = await socket(0, dev=0)
        await call(0, "/v1/gateway/revoke", body={"device": devices[0]}, dev=1)
        assert (await opened.receive(timeout=9)).type in (aiohttp.WSMsgType.CLOSE, aiohttp.WSMsgType.CLOSED,
                                                        aiohttp.WSMsgType.ERROR)
        await opened.close()
        await call(1, status=403)
        assert (await call(0, dev=1))["device"] == devices[1]
        await call(0, "/v1/gateway/unbind", body={"generation": binding["generation"]}, dev=1)
        await wait(1, 0)
        await call(1, dev=1, status=409)
        print("T01/T02 cross-node revocation closed only the right device, unbind fenced the old connector OK")
        stop(pc)
    print("PASS two gateway processes, MySQL directory, Redis Unix socket, lab echo agent")


if __name__ == "__main__":
    parser = argparse.ArgumentParser()
    parser.add_argument("bin", type=Path)
    parser.add_argument("--candidate", type=Path, help="test only: use prebuilt lab -peers with an external Connector")
    parser.add_argument("--desktop-pair",action="store_true",help="let the private desktop submit the one-time code")
    opts = parser.parse_args()
    with tempfile.TemporaryDirectory(prefix="pa-gw-peer-") as path, ExitStack() as stack:
        asyncio.run(run(opts.bin.resolve(), Path(path), stack, opts.candidate, opts.desktop_pair))
