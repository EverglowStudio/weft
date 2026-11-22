"""Measure the RSS of the ingest test process and its provider processes on macOS."""

import argparse
import json
import os
import subprocess
import tempfile
import time
from pathlib import Path


def measure(binary, count, report, peaks):
    with tempfile.TemporaryFile(mode="w+") as log:
        command = [binary, "--exact", "catalog::durable_catalog_cardinality", "--ignored", "--nocapture"]
        with subprocess.Popen(
            command,
            env={**os.environ, "WEFT_CATALOG_CARDINALITY": str(count)},
            stdout=log,
            stderr=subprocess.STDOUT,
        ) as job:
            peak = samples = 0
            next_report = time.monotonic() + 15
            while job.poll() is None:
                children = subprocess.run(
                    ["pgrep", "-P", str(job.pid)], capture_output=True, text=True
                ).stdout.split()
                pids = ",".join([str(job.pid), *children])
                rows = subprocess.run(
                    ["ps", "-o", "rss=", "-p", pids], capture_output=True, text=True,
                ).stdout.split()
                if rows:
                    peak = max(peak, sum(map(int, rows)))
                    samples += 1
                if report and time.monotonic() >= next_report:
                    report.write_text(json.dumps({
                        **peaks, "in_progress": count, "peak_so_far_kib": peak, "samples": samples,
                    }))
                    next_report = time.monotonic() + 15
                time.sleep(0.025)
        log.seek(0)
        output = log.read()
        print(output, flush=True)
        if job.returncode or f"COMPLETED_CATALOG entries={count} " not in output:
            failed = {**peaks, "failed_count": count, "peak_so_far_kib": peak,
                      "samples": samples, "process_exit": job.returncode}
            if report:
                report.write_text(json.dumps(failed))
            print(json.dumps(failed), flush=True)
            raise SystemExit(f"{count}-file publication did not complete")
        if not samples or not peak:
            raise SystemExit(f"No RSS sample for {count}-file publication")
        print(f"catalog_entries={count} peak_kib={peak} samples={samples}", flush=True)
        return peak


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("binary", help="PostgreSQL-enabled process_contract test binary")
    parser.add_argument("--report", type=Path, help="write interim and final measurements")
    args = parser.parse_args()
    small = measure(args.binary, 1_000, args.report, {})
    large = measure(args.binary, 100_000, args.report, {"peak_1k_kib": small})
    growth = large / small - 1
    result = json.dumps({"peak_1k_kib": small, "peak_100k_kib": large, "growth": growth})
    if args.report:
        args.report.write_text(result)
    print(result, flush=True)
    if growth > 0.20:
        raise SystemExit("Peak RSS growth exceeds 20%")
