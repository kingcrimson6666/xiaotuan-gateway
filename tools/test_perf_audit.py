"""Negative controls for the offline benchmark summary and HTML generator."""
from pathlib import Path
import json
import tempfile
import unittest

import perf_audit as a
import render_perf
from test_report_perf import sample


class OfflineChecks(unittest.TestCase):
    def setUp(self):
        box = tempfile.TemporaryDirectory()
        self.addCleanup(box.cleanup)
        self.ev = Path(box.name)
        self.f = self.ev / "evidence.jsonl"
        self.data = []
        self.labels = []
        for i in range(3):
            r = sample()
            r["Started"] = str(i)
            key = f"joint-{i}"
            r["Config"]["Label"] = key
            self.labels.append(key)
            self.data.append(r)
        self.cfg = dict(id="joint", gate="joint", floor=10000, labels=self.labels,
                        expected_gateway="a"*64, expected_driver="b"*64)
        self.plan = dict(groups=[self.cfg], expected=dict(joint=True), gateway_sha="a"*64)
        self.save()

    def save(self):
        self.f.write_text("".join(json.dumps(r) + "\n" for r in self.data), encoding="utf8")

    def test_single_slow_round_is_not_averaged_away(self):
        self.assertTrue(a.audit(self.ev, self.plan)[0]["verdicts"]["joint"])
        self.data[1]["Measured"]["ActualUS"]["P99"] = 38000
        self.save()
        r, _ = a.audit(self.ev, self.plan)
        self.assertEqual(r["checks"][0]["passes"], 2)
        self.assertEqual(r["checks"][0]["worst_ms"]["p99"], 38.0)
        self.assertEqual(r["different"], dict(joint=False))
        self.plan["expected"]["joint"] = False
        self.assertFalse(a.audit(self.ev, self.plan)[0]["different"])

    def test_mismatched_driver_or_duplicated_evidence(self):
        self.data[2]["DriverSHA"] = "9"*64
        self.save()
        with self.assertRaisesRegex(ValueError, "unexpected binary"):
            a.audit(self.ev, self.plan)
        self.data[2] = self.data[1]
        self.save()
        with self.assertRaisesRegex(ValueError, "duplicate record"):
            a.audit(self.ev, self.plan)

    def test_profile_is_excluded_and_too_few_runs_fail(self):
        self.data[2]["Config"]["Profile"] = True
        self.save()
        with self.assertRaisesRegex(ValueError, "mismatched configuration"):
            a.audit(self.ev, self.plan)
        self.labels.pop()
        self.assertFalse(a.audit(self.ev, self.plan)[0]["verdicts"]["joint"])

    def test_reference_clock_cpu_and_workload_match(self):
        self.plan = dict(calibration=[dict(id="ref", label=self.labels[0], bytes=1024,
                                         nominal=7200, mode="ws", wss=10000)])
        q = self.data[0]
        q["Config"].update(Reference=True, Procs=4)
        for k in ("Start", "Before", "After", "Drain"):
            q[k].update(Cpus="0-3", CPUQuota="400000 100000")
        def check():
            self.save()
            return a.audit(self.ev, self.plan)[0]["verdicts"]["ref"]
        self.assertTrue(check())
        for key, wrong in (("mode", "http"), ("wss", 1200), ("nominal", 10000)):
            c = self.plan["calibration"][0]
            old = c[key]
            c[key] = wrong
            self.assertFalse(check())
            c[key] = old
        self.plan["driver_sha"] = "c"*64
        self.assertFalse(check())
        self.plan["driver_sha"] = "b"*64
        self.assertTrue(check())
        q["After"]["Cpus"] = "0,2"
        self.assertFalse(check())

    def test_repeated_exercises_require_matching_parameters(self):
        trials = dict(zip(self.labels, self.data))
        spec = dict(id="recovery", labels=self.labels, repeat=3)
        self.data[1]["Config"]["Accounts"] = 100
        with self.assertRaisesRegex(ValueError, "parameters changed"):
            a.scoped_check(trials, spec)
        spec["repeat"] = 4
        with self.assertRaisesRegex(ValueError, "incomplete exercise"):
            a.scoped_check(trials, spec)

    def test_cloud_affinity_and_memory(self):
        self.cfg.update(gate="cloud")
        for r in self.data:
            r["Config"].update(Procs=1, Split=True)
            for k in ("Start", "Before", "After", "Drain"):
                r[k].update(Cpus="1", Max=324*1024*1024, Peak=220*1024*1024)
        def check():
            self.save()
            return a.audit(self.ev, self.plan)[0]["verdicts"]["joint"]
        self.assertTrue(check())
        self.data[2]["Before"]["Cpus"] = "0-1"
        self.assertFalse(check())
        self.data[2]["Before"]["Cpus"] = "1"
        self.data[2]["After"]["Max"] += 1
        self.assertFalse(check())

    def test_offline_template_never_interprets_dynamic_markup(self):
        row = dict(id="joint", groups=["joint"], scope="edge2", size=1024, wss=10000, title="title",
                   name="name", context="text", summary="</script><img src=x>")
        self.plan["display"] = dict(date="today", views=[row], checks=[[["joint", "one", "two"]]])
        target = self.ev / "report.html"
        render_perf.render(self.ev, self.plan, target)
        html = target.read_text(encoding="utf8")
        self.assertNotIn("__PA_AUDIT__", html)
        self.assertNotIn(row["summary"], html)
        self.assertIn("connect-src 'none'", html)


if __name__ == "__main__":
    unittest.main()
