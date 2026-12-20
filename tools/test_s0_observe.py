import tempfile
import unittest
from pathlib import Path
from s0_observe import counters, difference


class Observations(unittest.TestCase):
    def test_unavailable_is_not_zero(self):
        self.assertEqual(counters(None), {})
        self.assertEqual(difference({"a": 3, "b": 4}, {"a": 2, "c": 1}), {})

    def test_only_aggregate_deltas(self):
        with tempfile.TemporaryDirectory() as td:
            p = Path(td)
            (p / "cpu.stat").write_text("usage_usec 5\nnr_throttled 2\nextra 91\n")
            (p / "memory.events").write_text("high 1\noom_kill 0\n")
            (p / "io.pressure").write_text("some avg10=0.10 total=10\nfull avg10=0.10 total=6\n")
            start = counters(p)
            (p / "cpu.stat").write_text("usage_usec 20\nnr_throttled 3\nextra 100\n")
            (p / "io.pressure").write_text("some avg10=0.12 total=14\nfull avg10=0.10 total=6\n")
            self.assertEqual(difference(start, counters(p)), {
                "cpu_usage_usec": 15, "cpu_nr_throttled": 1, "mem_high": 0,
                "mem_oom_kill": 0, "io_stall_usec": 4})


if __name__ == "__main__":
    unittest.main()
