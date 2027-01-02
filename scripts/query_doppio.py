"""Measure Loom's pinned query corpus on Linux or macOS.

Run python3 scripts/query_doppio.py before.json --iterations 3, then repeat
with after.json --baseline before.json. Add --budgets only for a fixed plan.
The default builds the binary and fixture with Buck2. With --binary, set
POSTGRES_BIN_DIR and POSTGRES_LD_LIBRARY_PATH as in loom_fixture_test.

Cold means first execution in a pair. Warm repeats the SQL immediately with
the same warehouse, process, PG pool and OS cache. Both use fresh DataFusion
sessions, as in serving. We never flush the host page cache. Process time
includes connection, planning, collection and writing the corpus. Query time
excludes serialization. Only inline SELECTs contribute to pg_metrics.
"""

import argparse
import hashlib
import json
import os
from pathlib import Path
import statistics
import subprocess
import sys
import tempfile
import time

CORPUS_SIZE = 12
IO = ("get_ops", "get_range_ops", "get_ranges_ops", "head_ops", "list_ops", "bytes_read")
PG = ("pg_queries", "pg_rows_read")
CEILINGS = {
    "io_metrics": IO,
    "pg_metrics": PG,
    "execution_stats": ("bytes_scanned", "peak_memory_bytes", "spill_bytes"),
}


def digest(rows):
    """Keep duplicate rows, JSON types and column order."""
    encoded = sorted(
        json.dumps(row, separators=(",", ":"), ensure_ascii=False, allow_nan=False)
        for row in rows
    )
    return hashlib.sha256(("[" + ",".join(encoded) + "]").encode()).hexdigest()


def check(before, after, *, budgets=False):
    if len(before) != len(after):
        raise ValueError("incomplete corpus")
    for old, new in zip(before, after, strict=True):
        label = f"{old['id']} {old['mode']}"
        for key in ("id", "mode", "sql", "columns", "sha256"):
            if old[key] != new[key]:
                raise ValueError(f"{label} changed {key}")
        if budgets:
            for group, keys in CEILINGS.items():
                for key in keys:
                    if new[group][key] > old[group][key]:
                        raise ValueError(f"{label} exceeded {key}")
            key = "physical_plan_fingerprint"
            if new["execution_stats"][key] != old["execution_stats"][key]:
                raise ValueError(f"{label} changed {key}")


def measure_process(command, *, env=None):
    start = time.perf_counter_ns()
    with subprocess.Popen(command, env=env) as child:
        _, status, usage = os.wait4(child.pid, 0)
        child.returncode = os.waitstatus_to_exitcode(status)
        if child.returncode:
            raise subprocess.CalledProcessError(child.returncode, command)
    return {
        "elapsed_ms": (time.perf_counter_ns() - start) / 1_000_000,
        "max_rss_bytes": usage.ru_maxrss * (1 if sys.platform == "darwin" else 1024),
    }


def read_records(directory):
    records = []
    for i in range(1, CORPUS_SIZE + 1):
        for mode in ("cold", "warm"):
            path = directory / f"Q{i}-{mode}.json"
            record = json.loads(path.read_text(encoding="utf-8"))
            if (record["id"], record["mode"]) != (f"Q{i}", mode):
                raise ValueError(f"unexpected query in {path}")
            rows = record.pop("rows")
            if len(rows) != record["execution_stats"]["output_rows"]:
                raise ValueError(f"row count mismatch in {path}")
            record["sha256"] = digest(rows)
            if mode == "warm":
                for key in ("sql", "columns", "sha256"):
                    if records[-1][key] != record[key]:
                        raise ValueError(f"cold and warm differ on Q{i} {key}")
            records.append(record)
    return records


def measure(binary, env, iterations, baseline=None, budgets=False):
    runs = []
    with subprocess.Popen(
        [binary, "--setup"], stdin=subprocess.PIPE, stdout=subprocess.PIPE, text=True, env=env
    ) as setup:
        for line in setup.stdout:
            if line.startswith("READY "):
                dsn = line.removeprefix("READY ").strip()
                break
        else:
            raise RuntimeError("fixture exited before seeding finished")
        # The setup process retains its temporary directories until stdin closes.
        for _ in range(iterations):
            with tempfile.TemporaryDirectory() as directory:
                stats = measure_process([binary, directory], env=dict(env, DOPPIO_DSN=dsn))
                queries = read_records(Path(directory))
            if runs:
                check(runs[0]["queries"], queries)
            if baseline is not None:
                check(baseline, queries, budgets=budgets)
            runs.append({"process_stats": stats, "queries": queries})
    if setup.returncode:
        raise subprocess.CalledProcessError(setup.returncode, setup.args)
    return runs


def ceilings(runs):
    """Take the highest observed cost for each query and reject unstable plans."""
    records = []
    for group in zip(*(run["queries"] for run in runs), strict=True):
        record = {key: group[0][key] for key in ("id", "mode", "sql", "columns", "sha256")}
        for name, keys in CEILINGS.items():
            record[name] = {key: max(q[name][key] for q in group) for key in keys}
        key = "physical_plan_fingerprint"
        plans = {q["execution_stats"][key] for q in group}
        if len(plans) != 1:
            raise ValueError(f"unstable plan for {record['id']}")
        record["execution_stats"][key] = plans.pop()
        records.append(record)
    return records


def build():
    labels = [
        "//src/services/engine-serving:query-doppio",
        "//src/control-plane/postgres:postgres-bin",
        "//src/control-plane/postgres:libxml2",
    ]
    command = ["buck2", "build", "--console", "none", "--show-output"]
    if not os.environ.get("BUILDBUDDY_API_KEY"):
        command.extend(["--config", "project.remote_enabled=false"])
    output = subprocess.check_output(command + labels, text=True)
    paths = {label.removeprefix("root"): Path(p).absolute()
             for label, p in (line.split(maxsplit=1) for line in output.splitlines())}
    binary, pg, xml = (paths[label] for label in labels)
    return binary, dict(os.environ, POSTGRES_BIN_DIR=str(pg / "bin"),
                        POSTGRES_LD_LIBRARY_PATH=f"{pg / 'lib'}:{xml}")


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("output", type=Path)
    parser.add_argument("--binary", type=Path)
    parser.add_argument("--iterations", type=int, default=1)
    parser.add_argument("--baseline", type=Path)
    parser.add_argument("--budgets", action="store_true")
    args = parser.parse_args()
    if args.iterations < 1:
        parser.error("--iterations must be positive")
    if args.budgets and not args.baseline:
        parser.error("--budgets needs --baseline")
    baseline = None
    if args.baseline:
        if args.output.resolve() == args.baseline.resolve():
            parser.error("keep the baseline and output separate")
        baseline = ceilings(json.loads(args.baseline.read_text(encoding="utf-8")))
    binary, env = (args.binary.resolve(), os.environ) if args.binary else build()
    runs = measure(binary, env, args.iterations, baseline, args.budgets)
    args.output.write_text(json.dumps(runs, indent=2) + "\n", encoding="utf-8")
    wall = statistics.median(run["process_stats"]["elapsed_ms"] for run in runs)
    peak = max(run["process_stats"]["max_rss_bytes"] for run in runs)
    print(f"{len(runs)} runs, {len(runs[0]['queries'])} records each, "
          f"median {wall:.2f} ms, peak RSS {peak} bytes")


if __name__ == "__main__":
    main()
