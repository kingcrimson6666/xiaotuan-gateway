import copy
import unittest
from report_perf import bucket, summarize, triple, TWO_GIB, consistent


def sample():
    frames = 1818000
    def traffic(n):
        sec = n / 10100
        q = dict(N=n, P50=10, P95=40, P99=9900, P999=20000, Max=100000)
        return dict(Planned=n, Sent=n, Received=n, Missing=0, Duplicates=0, OutOfOrder=0, Corrupt=0,
                    Stray=0, Failures=0, Rejected=0, Within=n, Late=0, TimeSec=sec, Goodput=n/sec, RawWindowSec=sec+0.02, GoWindowSec=sec+1.1,
                    ActualUS=q.copy(), PlannedUS=q.copy(), SendLagUS=q.copy())
    cfg = dict(Mode="ws", Size=1024, Accounts=2500, Devices=2, Active=202, Rate=50, Seconds=180, Warm=30,
               DialRate=600, Profile=False, GatewayMem="1520MiB", Label="synthetic", Gateway="unit",
               MySQL=True, Reference=False, Procs=2)
    after = dict(Max=TWO_GIB, CPUQuota="200000 100000", Cpus="0,2", Swap=0, OOM=0, ProcTicks=1000,
                 Peak=1000000000, FD=12515, DriverTicks=1000, Usec=100, Throttled=0, Kernel=42)
    monitor = [dict(Second=n+1, Agents=2500, Devices=10000, Queue=0, Sent=n*10100, Received=n*10100,
                    RSSKiB=850000, FD=12515) for n in range(180)]
    changes = dict(ag_ws_frames_total=frames, ag_payload_bytes_total=frames*1024)
    for side in ("up", "down"):
        name = "ag_wss_" + side + "_seconds"
        changes[name + "_count"] = frames
        changes[name + '_bucket{le="0.005"}'] = frames
        changes[name + '_bucket{le="+Inf"}'] = frames
    counts = dict(ag_devices=10000, ag_agents=2500)
    return dict(Clock="CLOCK_MONOTONIC_RAW", Config=cfg, Started="0", Start=after.copy(), Before=after.copy(), After=after.copy(),
                Drain=after.copy(), Tunnels=dict(RssKiB=240000), SteadyRSS=850000,
                Warmup=traffic(303000), Measured=traffic(frames), Trace=monitor, Released=dict(ag_agents=2500,
                ag_devices=0, ag_queue_bytes=0, ag_commands_inflight=0), Changes=changes,
                Begin=counts.copy(), End=counts.copy(), Integrity=True, Error="", Drained=True,
                Connected=10000, Ready=10000, FinalProbes=10000, MySQLVersion="8.0", MySQLSelects=10000,
                DialFailed=0, Limited=0, ProbeFailed=0, Disconnections=0, IdentityErrors=0, Reopens=0,
                MissedSamples=0, ResourceStop=False, Paced=True, ReadyRate=600, ConnectSec=16.6667,
                HandshakeUS=dict(P99=1000), GatewaySHA="a"*64, DriverSHA="b"*64)


class Verify(unittest.TestCase):
    def test_denominator(self):
        r = sample()
        x = summarize(r)
        self.assertTrue(x["interactive"], x["issues"])
        self.assertEqual(x["goodput"], 10100)
        r["Measured"]["TimeSec"] = 181
        self.assertFalse(summarize(r)["checks_ok"])
        r["Measured"]["Goodput"] = 1818000/181
        self.assertLess(summarize(r)["goodput"], 10100)

    def test_corruption_and_overload(self):
        for key in ("Duplicates", "OutOfOrder", "Corrupt", "Stray", "Failures", "Rejected", "Missing", "Late"):
            r = sample()
            r["Measured"][key] = 2000
            self.assertFalse(summarize(r)["interactive"], key)
        for key in ("Disconnections", "IdentityErrors", "ProbeFailed", "Reopens", "MissedSamples"):
            r = sample()
            r[key] = 1
            self.assertFalse(summarize(r)["checks_ok"], key)
        for key in ("Planned", "Sent", "Received"):
            r = sample()
            r["Measured"][key] -= 1
            self.assertFalse(summarize(r)["checks_ok"], key)
        r = sample()
        for v in r["Trace"]:
            v["Queue"] = v["Second"]
        self.assertFalse(summarize(r)["interactive"])
        r = sample()
        r["Released"]["ag_queue_bytes"] = 1
        self.assertFalse(summarize(r)["interactive"])

    def test_short_guest_clock(self):
        for phase, secs in (("Measured", 180), ("Warmup", 30)):
            v = sample()
            v[phase]["RawWindowSec"] = secs - 0.001
            self.assertIn("raw_duration", summarize(v)["issues"])
        v = sample()
        del v["Clock"]
        rows = [dict(copy.deepcopy(v), Started=str(i)) for i in range(3)]
        self.assertFalse(triple([(x, summarize(x)) for x in rows], "joint", 10000))

    def test_wrong_capacity(self):
        r = sample()
        r["Config"]["StreamLimit"] = 20000
        self.assertIn("stream_limit", summarize(r)["issues"])
        for k in ("Begin", "End", "Released"):
            r[k]["ag_wss_capacity"] = 20000
        self.assertTrue(summarize(r)["checks_ok"])
        r["End"]["ag_wss_capacity"] = 20001
        self.assertIn("stream_limit", summarize(r)["issues"])

    def test_bad_bins(self):
        self.assertIsNone(bucket({}, "up", 0))
        r = sample()
        d = r["Changes"]
        d['ag_wss_up_seconds_bucket{le="0.005"}'] = 0
        self.assertFalse(summarize(r)["io_ok"])
        d['ag_wss_up_seconds_bucket{le="0.010"}'] = 1818000
        self.assertFalse(summarize(r)["io_ok"])
        d['ag_wss_up_seconds_bucket{le="0.005"}'] = 1818001
        self.assertFalse(summarize(r)["io_ok"])

    def test_recompute(self):
        bins = [dict(Upper=3, Count=950), dict(Upper=1999, Count=50)]
        q = dict(N=1000, P50=3, P95=3, P99=1999, P999=1999, Max=1999)
        self.assertTrue(consistent(bins, q))
        self.assertFalse(consistent(bins, dict(q, P99=20)))
        self.assertFalse(consistent(bins[:-1], q))
        self.assertFalse(consistent(bins[::-1], q))

    def test_three_independent_runs(self):
        r = sample()
        group = [dict(copy.deepcopy(r), Started=str(i)) for i in range(3)]
        def result(a):
            return triple([(v, summarize(v)) for v in a], "joint", 10000)
        self.assertTrue(result(group))
        self.assertFalse(result([r]*3))
        self.assertFalse(result(group[:2]))
        group[-1]["Measured"]["ActualUS"]["P99"] = 30001
        self.assertFalse(result(group))
        group[-1]["Measured"]["ActualUS"]["P99"] = 29999
        group[-1]["Config"]["Reference"] = True
        self.assertFalse(result(group))
        group[-1]["Config"]["Reference"] = False
        group[-1]["After"]["Max"] *= 2
        self.assertFalse(result(group))


if __name__ == "__main__":
    unittest.main()
