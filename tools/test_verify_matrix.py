from copy import deepcopy
import json
from pathlib import Path
from tempfile import TemporaryDirectory
import unittest

from production_matrix import matrix
import verify_matrix as vm


class VerifyTest(unittest.TestCase):
    def setUp(self):
        self.plan, self.jobs = matrix("test", "0"*64, "1"*64, "2"*64)

    def sample(self, job):
        cfg = vm.configuration(job["role"])
        cfg.update(Label=job["label"], Gateway="gateway", Slow="-slow" in job["args"])
        probe = dict(CPUQuota="400000 100000" if cfg["Reference"] else "200000 100000",
                     Cpus="0-3" if cfg["Reference"] else "0,2", Max=2147483648, Swap=0, OOM=0)
        return dict(Config=cfg, GatewaySHA=("0" if job["binary"] == "baseline" else "1")*64,
                    DriverSHA="2"*64, Clock="CLOCK_MONOTONIC_RAW", MySQLVersion="test",
                    Platform="unit", Go="unit", Integrity=True, Drained=True, ResourceStop=False,
                    Error="", Started="2026-01-01T00:00:00Z",
                    **{name: probe.copy() for name in ("Start", "Tunnels", "Before", "After", "Drain")})

    def test_all_roles_and_both_cpu_budgets(self):
        for job in self.jobs:
            sample = self.sample(job)
            vm.check_sample(sample, job, self.plan)
            for path, value in [(("After", "Swap"), 1), (("Before", "Max"), 1),
                                (("Tunnels", "Cpus"), "0-7"),
                                (("Start", "CPUQuota"), "max"), (("Drain", "OOM"), 1),
                                (("Config", "Seconds"), 1), (("Config", "Profile"), True),
                                (("Config", "Rate"), 1), (("Config", "DialRate"), 1)]:
                changed = deepcopy(sample)
                changed[path[0]][path[1]] = value
                with self.assertRaises(ValueError):
                    vm.check_sample(changed, job, self.plan)

    def test_incomplete_run_reports_before_missing_teardown(self):
        job = self.jobs[11]
        r = self.sample(job)
        r.update(Integrity=False, Drained=False, Error="incomplete", Drain={})
        with self.assertRaisesRegex(ValueError, "incomplete or corrupt"):
            vm.check_sample(r, job, self.plan)

    def test_partial_or_modified_evidence_never_qualifies(self):
        with TemporaryDirectory() as name:
            d = Path(name)
            (d/"jobs.json").write_text(json.dumps(self.jobs))
            (d/"plan.json").write_text(json.dumps(self.plan))
            e = d/"evidence"
            e.mkdir()
            job = self.jobs[0]
            (e/(job["label"]+".jsonl")).write_text(json.dumps(self.sample(job)))
            self.assertEqual(vm.verify(d, prefix=True), 1)
            with self.assertRaises(ValueError):
                vm.verify(d)
            extra = e/"stray.jsonl"
            extra.write_text("{}")
            with self.assertRaises(ValueError):
                vm.verify(d, prefix=True)
            extra.unlink()
            second = self.jobs[1]
            next_path = e/(second["label"]+".jsonl")
            row = self.sample(second)
            next_path.write_text(json.dumps(row))
            with self.assertRaisesRegex(ValueError, "out of order"):
                vm.verify(d, prefix=True)
            row["Started"] = "2026-01-01T00:01:30Z"
            next_path.write_text(json.dumps(row))
            self.assertEqual(vm.verify(d, prefix=True), 2)
            self.plan["groups"][0]["floor"] = 1
            (d/"plan.json").write_text(json.dumps(self.plan))
            with self.assertRaises(ValueError):
                vm.verify(d, prefix=True)
