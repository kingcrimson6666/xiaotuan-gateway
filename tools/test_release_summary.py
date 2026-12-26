import json
import unittest

from qualify_perf import ROLES
from release_summary import aggregate, number


class PublicReleaseTest(unittest.TestCase):
    def setUp(self):
        self.plan = dict(gateway_sha="0"*64, driver_sha="1"*64, acceptance=dict(baseline_sha="2"*64))
        keys = ROLES["P3"] + ROLES["P4"]
        self.checks = {k: True for k in keys}
        # Unit inputs mirror the shapes of the audit output. They are never
        # written to a release directory or used as qualification evidence.
        group = dict(wss=8, accounts=2, max_cgroup_peak=5, max_wss_kib=10, min_dial=15,
                     active=2, size=256, minimum_goodput=10, total=dict(replies=9),
                     worst_ms=dict(p99=3, scheduled_p99=4, up99=1, down99=1))
        stats = {k: dict(median_pct=0) for k in ("select_count", "cpu_pct", "rss_mib",
                                                  "peak_mib", "p99", "goodput")}
        case = dict(label="private-label", affected=2, resume99_ms=5, resume_all_ms=6,
                    control_p99_ms=4, restored=2, delivered=55,
                    first_last={k: [1, 1] for k in ("p99_us", "HeapKiB", "GoRoutines", "FD")})
        self.report = dict(
            verdicts=self.checks, digests={f"private-{i}": "" for i in range(69)},
            checks=[dict(id=k, **group) for k in ("joint", "small", "normal", "idle", "admission")],
            comparisons=[dict(id=k, savings=stats, pairs=[{}]*5) for k in ROLES["P3"]],
            exercises=[dict(id=k, cases=[case], pairs=[dict(ratio=1)])
                       for k in ("devices", "connector", "expiry", "stall", "epoch", "raw", "merge", "hour")],
            calibration=[dict(id=k, nominal=10, rate=14, label="private-label")
                         for k in keys if "driver" in k])

    def test_only_fixed_aggregate_fields_leave_the_lab(self):
        self.report["machine_name"] = "private-host"
        out = aggregate(self.report, self.plan)
        self.assertNotIn("private", json.dumps(out))
        self.assertEqual((out["passed"], out["samples"]), (21, 69))
        self.assertEqual(out["measurements"]["normal"]["worst_ms"]["p99"], 3)
        self.assertEqual(out["measurements"]["hour"]["first_last"]["FD"], [1, 1])

    def test_unverified_data_cannot_be_published_as_a_pass(self):
        self.checks["hour"] = False
        with self.assertRaises(ValueError):
            aggregate(self.report, self.plan)
        self.checks["hour"] = True
        self.report["digests"].popitem()
        with self.assertRaises(ValueError):
            aggregate(self.report, self.plan)

    def test_no_unlisted_keys_or_text_metrics(self):
        for value in ("private-name", None, True, float("nan"), float("inf")):
            with self.assertRaises(ValueError):
                number(value)
        self.report["calibration"][0]["id"] = "private-path"
        with self.assertRaises(ValueError):
            aggregate(self.report, self.plan)
