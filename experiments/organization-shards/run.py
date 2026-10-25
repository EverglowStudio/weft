#!/usr/bin/env python3
"""Run an already-built organization-sharding driver in separate processes; never build or install."""

import argparse
import hashlib
import json
import os
from pathlib import Path
import platform
import subprocess
import sys
import time
import tomllib


HERE = Path(__file__).resolve().parent


def git(directory, *args):
    return subprocess.check_output(["git", "-C", str(directory), *args], text=True).strip()


def sha256(path):
    digest = hashlib.sha256()
    with path.open("rb") as stream:
        for chunk in iter(lambda: stream.read(1024 * 1024), b""):
            digest.update(chunk)
    return digest.hexdigest()


def capture(binary, output, label, args):
    stdout = output / f"{label}.stdout.json"
    stderr = output / f"{label}.stderr.log"
    started = time.perf_counter()
    with stdout.open("xb") as out, stderr.open("xb") as err:
        process = subprocess.Popen([str(binary), *map(str, args)], stdout=out, stderr=err)
        _, status, usage = os.wait4(process.pid, 0)
        process.returncode = os.waitstatus_to_exitcode(status)
    measurements = {
        "label": label,
        "exit_code": process.returncode,
        "wall_ms": (time.perf_counter() - started) * 1000,
        "user_cpu_ms": usage.ru_utime * 1000,
        "system_cpu_ms": usage.ru_stime * 1000,
        "peak_rss_bytes": usage.ru_maxrss * (1 if sys.platform == "darwin" else 1024),
        "rss_scope": "one native driver process, including allocator, SQL driver and Loro; not a logical-cache limit",
        "stdout": stdout.name,
        "stderr": stderr.name,
    }
    if process.returncode == 0:
        measurements["result"] = json.loads(stdout.read_text())
    (output / f"{label}.json").write_text(json.dumps(measurements, indent=2) + "\n")
    if process.returncode:
        raise RuntimeError(f"{label} 失败，退出码 {process.returncode}；诊断：{stderr}")
    return measurements


def main():
    parser = argparse.ArgumentParser(description="organization-sharding 集中测量：仅运行既有制品，不构建、不安装工具。")
    parser.add_argument("--binary", required=True, type=Path, help="主 agent 已构建的 organization-shards")
    parser.add_argument("--fixtures", required=True, type=Path, help="现成 rooted 百万 NDJSON 目录")
    parser.add_argument("--output", required=True, type=Path, help="新建的 .artifacts 输出目录（拒绝覆盖）")
    parser.add_argument("--sizes", nargs="+", type=int, choices=[10000, 100000, 1000000], default=[10000])
    parser.add_argument("--samples", type=int, default=1, help="每种规模的独立样本数，不推断尾延迟")
    parser.add_argument("--lazy-sizes", nargs="*", type=int, default=[10000], help="有限单体 Graph 对照规模；不同输入，不作等价加速比")
    options = parser.parse_args()
    if options.samples < 1:
        parser.error("samples 必须大于零")
    binary = options.binary.resolve(strict=True)
    fixtures = options.fixtures.resolve(strict=True)
    output = options.output.resolve()
    output.mkdir(parents=True, exist_ok=False)
    manifest = tomllib.loads((HERE / "Cargo.toml").read_text())
    fork = (HERE / manifest["dependencies"]["loro"]["path"]).resolve().parents[1]
    repository = HERE.parents[1]
    selected = git(repository, "rev-parse", "HEAD:loro")
    actual = git(fork, "rev-parse", "HEAD")
    if selected != actual:
        raise RuntimeError("实际 Loro checkout 与所选 Weft gitlink 不一致")
    identity = {
        "schema": 1,
        "repository_revision": git(repository, "rev-parse", "HEAD"),
        "repository_status": git(repository, "status", "--short"),
        "fork_revision": actual,
        "fork_status": git(fork, "status", "--short"),
        "binary_sha256": sha256(binary),
        "binary": str(binary),
        "platform": platform.platform(),
        "machine": platform.machine(),
        "python": platform.python_version(),
        "rustc": subprocess.check_output(["rustc", "--version"], text=True).strip(),
        "cargo_lock_sha256": sha256(HERE / "Cargo.lock") if (HERE / "Cargo.lock").exists() else None,
        "source_sha256": {str(path.relative_to(HERE)): sha256(path) for path in sorted(HERE.rglob("*")) if path.is_file() and (path.suffix == ".rs" or path.name in ["Cargo.toml", "run.py"]) and "target" not in path.parts},
        "fixture_manifest_sha256": sha256(fixtures / "manifest.json"),
        "samples": options.samples,
        "limits": {"shard_records_including_tombstones":4096, "cache_documents":8, "cache_encoded_bytes":64*1024*1024, "candidate_documents":8, "candidate_encoded_bytes":64*1024*1024, "assembly_encoded_bytes":64*1024*1024},
        "sampling_boundary": "No concurrent build or load. Each seed, probe, audit, and comparator is a separate native process. Audit is excluded from seed/probe timings. A new process is not an OS-cold filesystem cache. One sample is not a tail-latency estimate.",
    }
    (output / "identity.json").write_text(json.dumps(identity, indent=2) + "\n")
    results = []
    for size in options.sizes:
        for sample in range(options.samples):
            prefix = f"shards-{size}-{sample}"
            database = output / f"{prefix}.db"
            for mode, args in [
                ("seed", ["seed", fixtures, database, size]),
                ("probe", ["probe", database]),
                ("audit", ["audit", database]),
            ]:
                print(f"运行 {prefix}-{mode}", file=sys.stderr, flush=True)
                results.append(capture(binary, output, f"{prefix}-{mode}", args))
    for size in options.lazy_sizes:
        for sample in range(options.samples):
            label = f"lazy-{size}-{sample}"
            print(f"运行 {label}", file=sys.stderr, flush=True)
            results.append(capture(binary, output, label, ["lazy", size, output / f"{label}.snapshot"]))
    report = {"identity":identity, "runs":results, "status":"measured", "limits":"Native prototype only. No production Item schema/body/CAS, Connect transport, Web/OPFS or product UI integration."}
    (output / "report.json").write_text(json.dumps(report, indent=2) + "\n")
    print(json.dumps({"report":str(output / "report.json"), "runs":len(results)}))


if __name__ == "__main__":
    try:
        main()
    except (OSError, ValueError, RuntimeError, subprocess.CalledProcessError) as error:
        print(str(error), file=sys.stderr)
        sys.exit(1)
