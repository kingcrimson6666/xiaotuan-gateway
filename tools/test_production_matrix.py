import unittest
import production_matrix as prod


class MatrixTest(unittest.TestCase):
    def test_pin_roles_order_and_coverage(self):
        plan, jobs = prod.matrix("smoke", "0"*64, "1"*64, "2"*64)
        self.assertEqual(len(plan["expected"]), 21)
        self.assertTrue(all(plan["expected"].values()))
        labels = {j["label"]: j for j in jobs}
        self.assertEqual(len(labels), 69)
        self.assertTrue(all(len(k) <= 50 for k in labels))
        expected = []
        for entry in plan["ab"]:
            for i, (old, new) in enumerate(entry["pairs"]):
                self.assertEqual(labels[old]["binary"], "baseline")
                self.assertEqual(labels[new]["binary"], "candidate")
                self.assertEqual(labels[old]["args"], labels[new]["args"])
                self.assertEqual(old < new, i % 2 == 0)
                expected.extend([old, new])
        for entry in plan["groups"] + plan["cases"]:
            expected.extend(entry["labels"])
            self.assertEqual(entry["expected_gateway"], "1"*64)
            self.assertEqual(entry["expected_driver"], "2"*64)
        expected.extend(c["label"] for c in plan["calibration"])
        self.assertCountEqual(expected, labels.keys())
        self.assertEqual([j["scenario"] for j in jobs if j["role"] == "hour"], ["joint-soak"])
        for role in ("raw", "merge"):
            items = [j for j in jobs if j["role"] == role]
            self.assertEqual(["-slow" in j["args"] for j in items], [False, True]*3)
            self.assertTrue(all(("-merge" in j["args"]) == (role == "merge") for j in items))

    def test_invalid_identity(self):
        for tag in ("../", "", "a"*16, "with space", "-flags"):
            with self.assertRaises(ValueError):
                prod.matrix(tag, "a"*64, "b"*64, "c"*64)
        with self.assertRaises(ValueError):
            prod.matrix("test", "a"*64, "a"*64, "c"*64)
