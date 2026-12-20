"""Failure-mode tests for the performance qualification step."""
import unittest
from copy import deepcopy

from qualify_perf import ROLES, decision, validate_pairs, validate_case


class AcceptanceTests(unittest.TestCase):
    def setUp(self):
        self.req = {p: {k: "id_" + k for k in v} for p, v in ROLES.items()}
        self.flags = {k: True for stage in self.req.values() for k in stage.values()}
        self.base = dict(GC=100, Seconds=55, Warm=9, Profile=False, Reference=False,
                         Accounts=2500, Devices=2, Size=256, Active=500, Rate=50,
                         MySQL=True, Mixed=True, Merge=False, Mode="ws", Cycles=0)
        self.samples = {str(i): dict(Config=dict(self.base, Slow=bool(i % 2))) for i in range(6)}
        self.group = dict(repeat=3, labels=list(self.samples), pairs=True)

    def test_negative_exploration_does_not_count_as_a_release_failure(self):
        self.flags["above_limit"] = False
        self.assertTrue(decision(self.flags, self.req)["passed"])

    def test_known_regression_blocks_release(self):
        self.flags.update(id_short_pairs=False, id_raw=False)
        result = decision(self.flags, self.req)
        self.assertFalse(result["passed"])
        self.assertEqual(result["failed"], ["id_short_pairs", "id_raw"])
        self.assertFalse(result["stages"]["P4"]["passed"])

    def test_missing_and_untyped_verdict(self):
        for invalid in ("false", 1, None):
            self.flags["id_hour"] = invalid
            self.assertRaises(ValueError, decision, self.flags, self.req)
        del self.flags["id_hour"]
        self.assertRaises(ValueError, decision, self.flags, self.req)

    def test_no_aliasing_or_dropping_criteria(self):
        for stage in ("P3", "P4"):
            broken = deepcopy(self.req)
            del broken[stage]
            self.assertRaises(ValueError, decision, self.flags, broken)
        self.req["P4"]["merge"] = self.req["P4"]["raw"]
        self.assertRaises(ValueError, decision, self.flags, self.req)

    def test_reduced_or_merged_run_cannot_replace_raw(self):
        validate_case(self.group, "raw", self.samples)
        for key, value in (("Rate", 46), ("Active", 495), ("Slow", True), ("Merge", True),
                           ("GC", 150), ("Reference", True), ("MySQL", False), ("Size", 1024)):
            rows = deepcopy(self.samples)
            rows["0"]["Config"][key] = value
            self.assertRaises(ValueError, validate_case, self.group, "raw", rows)

    def test_pilot_cannot_replace_one_hour(self):
        cfg = self.samples["0"]["Config"]
        cfg.update(Cycles=2, Seconds=46, Size=1024, Active=202, Mixed=False)
        h = dict(labels=["0"])
        self.assertRaises(ValueError, validate_case, h, "hour", self.samples)
        cfg.update(Cycles=12, Seconds=300)
        validate_case(h, "hour", self.samples)

    def test_missing_pairs_and_mislabeled_fault(self):
        self.assertRaises(ValueError, validate_case, dict(self.group, repeat=2), "raw", self.samples)
        rows = {str(i): dict(Config=dict(self.base, Size=1024, Active=202, Fault="expiry", Mixed=False))
                for i in range(3)}
        cfg = dict(repeat=3, labels=list(rows))
        validate_case(cfg, "expiry", rows)
        self.assertRaises(ValueError, validate_case, cfg, "epoch", rows)

    def test_matched_pairs_must_alternate_and_keep_guards(self):
        pairs = [(str(i*2), str(i*2+1)) for i in range(5)]
        cfg = dict(self.base, Active=160, Mixed=False, Size=1024, Seconds=40)
        s = dict(primary="select_count", guard=["p99", "rss_mib", "goodput"], pairs=pairs)
        rows = {}
        for i, (a, b) in enumerate(pairs):
            rows[a] = dict(GatewaySHA="old", Started=2*i+(i%2), Config=cfg)
            rows[b] = dict(GatewaySHA="new", Started=2*i+(1-i%2), Config=cfg)
        def check(spec=s):
            validate_pairs(spec, rows, 40, 100, "old", "new")
        check()
        for invalid in (dict(s, guard=["rss_mib"]), dict(s, pairs=pairs[:3])):
            self.assertRaises(ValueError, check, invalid)
        rows["0"]["Started"] = 4
        self.assertRaises(ValueError, check)


if __name__ == "__main__":
    unittest.main()
