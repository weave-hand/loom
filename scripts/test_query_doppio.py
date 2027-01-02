"""Run python3 -m unittest discover -s scripts -p test_query_doppio.py."""

import copy
import json
import os
from pathlib import Path
import subprocess
import sys
import tempfile
import unittest
from unittest import mock

import query_doppio as bench


def record(mode="cold"):
    return dict(
        id="Q1", mode=mode, sql="SELECT id FROM bench.orders", columns=["id"],
        rows=[[2], [1], [1]],
        io_metrics=dict.fromkeys(bench.IO, 1),
        pg_metrics=dict.fromkeys(bench.PG, 1),
        execution_stats=dict(output_rows=3, bytes_scanned=64, peak_memory_bytes=128,
                             spill_bytes=0, physical_plan_fingerprint="Scan()"),
    )


class PlantedFaults(unittest.TestCase):
    def setUp(self):
        self.old = record()
        self.rows = self.old.pop("rows")
        self.old["sha256"] = bench.digest(self.rows)
        self.new = copy.deepcopy(self.old)

    def test_rows_preserve_duplicates_and_types(self):
        self.new["sha256"] = bench.digest(reversed(self.rows))
        bench.check([self.old], [self.new], budgets=True)
        for rows in ([[2], [1]], [[2], ["1"], [1]]):
            self.new["sha256"] = bench.digest(rows)
            with self.assertRaisesRegex(ValueError, "sha256"):
                bench.check([self.old], [self.new])

    def test_costs(self):
        for name, keys in bench.CEILINGS.items():
            for key in keys:
                with self.subTest(key=key):
                    new = copy.deepcopy(self.old)
                    new[name][key] += 1
                    bench.check([self.old], [new])
                    with self.assertRaisesRegex(ValueError, key):
                        bench.check([self.old], [new], budgets=True)

    def test_plan(self):
        self.new["execution_stats"]["physical_plan_fingerprint"] = "Filter(Scan())"
        with self.assertRaisesRegex(ValueError, "physical_plan_fingerprint"):
            bench.check([self.old], [self.new], budgets=True)

    def test_peak_across_runs(self):
        self.new["pg_metrics"]["pg_rows_read"] = 4
        limits = bench.ceilings([{"queries": [q]} for q in (self.new, self.old)])
        bench.check(limits, [self.new], budgets=True)
        self.new["pg_metrics"]["pg_rows_read"] += 1
        with self.assertRaisesRegex(ValueError, "pg_rows_read"):
            bench.check(limits, [self.new], budgets=True)

    def test_cold_warm_drift(self):
        with tempfile.TemporaryDirectory() as tmp:
            for mode in ("cold", "warm"):
                q = record(mode)
                if mode == "warm":
                    q["rows"][0] = [42]
                (Path(tmp) / f"Q1-{mode}.json").write_text(json.dumps(q), encoding="utf-8")
            with self.assertRaisesRegex(ValueError, "cold and warm"):
                bench.read_records(Path(tmp))


class Processes(unittest.TestCase):
    def test_child_peak(self):
        big = bench.measure_process([sys.executable, "-c", "bytearray(64 << 20)"])
        small = bench.measure_process([sys.executable, "-c", "pass"])
        self.assertGreater(small["elapsed_ms"], 0)
        self.assertGreater(small["max_rss_bytes"], 0)
        self.assertGreater(big["max_rss_bytes"] - small["max_rss_bytes"], 32 << 20)

    def test_child_failure(self):
        with self.assertRaises(subprocess.CalledProcessError):
            bench.measure_process([sys.executable, "-c", "raise SystemExit(1)"])

    def test_separate_setup(self):
        with tempfile.TemporaryDirectory() as tmp:
            binary = Path(tmp) / "fixture"
            binary.write_text(f"""#!{sys.executable}
import os, sys
assert sys.argv[1:] == ["--setup"]
print("READY", os.getpid(), flush=True)
sys.stdin.read()
""", encoding="utf-8")
            binary.chmod(0o700)

            def measured(command, *, env):
                self.assertEqual(command[0], binary)
                self.assertNotEqual(command[1], "--setup")
                self.assertNotEqual(int(env["DOPPIO_DSN"]), os.getpid())
                os.kill(int(env["DOPPIO_DSN"]), 0)
                for mode in ("cold", "warm"):
                    path = Path(command[1]) / f"Q1-{mode}.json"
                    path.write_text(json.dumps(record(mode)), encoding="utf-8")
                return {"elapsed_ms": 1, "max_rss_bytes": 4096}

            with mock.patch.object(bench, "CORPUS_SIZE", 1), mock.patch.object(
                bench, "measure_process", side_effect=measured
            ) as child:
                runs = bench.measure(binary, os.environ, 3)
                self.assertEqual(child.call_count, 3)
                self.assertEqual(len(runs), 3)
                self.assertEqual(len(runs[0]["queries"]), 2)


if __name__ == "__main__":
    unittest.main()
