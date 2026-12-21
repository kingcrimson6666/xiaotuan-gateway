"""Check the evidence as well as failure modes of the offline reader."""

import hashlib
import json
import unittest
from copy import deepcopy

from check_capacity import DATA, calculate, p99


class CapacityEvidenceTests(unittest.TestCase):
    def setUp(self):
        self.document = json.loads((DATA / "capacity.json").read_bytes())
        self.raw = (DATA / "latency.csv").read_bytes()

    def test_published_claims(self):
        results = calculate(self.document, self.raw)
        standard = results["dedicated-15k"]
        self.assertEqual(standard["received"], 8_100_000)
        self.assertAlmostEqual(standard["minimum_rate"], 14999.73, places=2)
        self.assertEqual(standard["worst_rtt_us"], 29951)
        self.assertEqual(standard["worst_scheduled_us"], 30079)
        self.assertEqual(standard["rounds_within_30ms"], 3)
        self.assertEqual(results["dedicated-16k"]["rounds_within_30ms"], 0)
        self.assertEqual(results["shared-1920"]["worst_rtt_us"], 29183)
        self.assertEqual(results["shared-2080"]["rounds_within_30ms"], 2)
        self.assertIsNone(results["idle"]["minimum_rate"])

    def test_nearest_rank_uses_inclusive_bucket(self):
        self.assertEqual(p99([(7, 99), (21, 1)], 100), 7)
        self.assertEqual(p99([(7, 99), (21, 2)], 101), 21)
        with self.assertRaises(ValueError):
            p99([(7, 99)], 100)

    def test_detects_changed_or_truncated_histograms(self):
        with self.assertRaisesRegex(ValueError, "digest"):
            calculate(self.document, self.raw + b"\n")
        short = self.raw[: self.raw.rstrip().rindex(b"\n")]
        self.document["histograms_sha256"] = hashlib.sha256(short).hexdigest()
        with self.assertRaisesRegex(ValueError, "histogram count"):
            calculate(self.document, short)

    def test_rejects_duplicate_round_and_changed_summary(self):
        for key, value in (("round", 1), ("rtt_p99_us", 1), ("sent", 1), ("elapsed_ns", 1)):
            with self.subTest(key=key), self.assertRaises(ValueError):
                changed = deepcopy(self.document)
                changed["cases"][1]["rounds"][1][key] = value
                calculate(changed, self.raw)
