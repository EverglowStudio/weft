#!/usr/bin/env python3
"""Run only an already-built driver inside an explicitly supplied private netns.

No namespace, container, database, archive, or dependency is provisioned here.
Only this invocation's randomly named nft table and process group are changed.
"""
import argparse
import hashlib
import json
import os
from pathlib import Path
import secrets
import shutil
import signal
import subprocess
import sys
import time

MAX_BYTES = 2 * 1024 * 1024
MAX_SECONDS = 300


def emit(**values):
    print(json.dumps(values, separators=(",", ":")), flush=True)


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--netns", required=True, type=Path)
    parser.add_argument("--binary", required=True, type=Path)
    args = parser.parse_args()
    nsenter, nft = shutil.which("nsenter"), shutil.which("nft")
    if sys.platform != "linux" or not nsenter or not nft:
        emit(event="launcher", passed=False, error="preprovisioned_linux_nsenter_nft_required")
        return 1
    binary = args.binary.resolve(strict=True)
    if not binary.is_file() or not os.access(binary, os.X_OK):
        raise ValueError("binary")
    # Hold an FD so namespace lifetime/path reuse cannot switch the destination.
    namespace = os.open(args.netns, os.O_RDONLY | os.O_CLOEXEC)
    current = os.stat("/proc/self/ns/net")
    target = os.fstat(namespace)
    if (current.st_dev, current.st_ino) == (target.st_dev, target.st_ino):
        os.close(namespace)
        emit(event="launcher", passed=False, error="refusing_callers_network_namespace")
        return 1
    prefix = [nsenter, f"--net=/proc/self/fd/{namespace}", "--"]
    table = "weft_p06_" + secrets.token_hex(6)
    rules = f'''table inet {table} {{
        quota traffic {{ over {MAX_BYTES} bytes; }}
        counter accepted {{ }}
        counter blocked {{ }}
        chain input {{
            type filter hook input priority -10; policy accept;
            iifname != "lo" quota name "traffic" counter name "blocked" drop
            iifname != "lo" counter name "accepted"
        }}
        chain output {{
            type filter hook output priority -10; policy accept;
            oifname != "lo" quota name "traffic" counter name "blocked" drop
            oifname != "lo" counter name "accepted"
        }}
    }}'''

    def firewall(*arguments, data=None):
        return subprocess.run(prefix + [nft, *arguments], input=data, text=True,
                              stdout=subprocess.PIPE, stderr=subprocess.DEVNULL,
                              pass_fds=(namespace,), timeout=5, check=True)

    digest = hashlib.sha256()
    with binary.open("rb") as source:
        for block in iter(lambda: source.read(1024 * 1024), b""):
            digest.update(block)
    binary_hash = digest.hexdigest()
    installed = False
    child = None
    result = 1
    started = time.monotonic()
    try:
        firewall("-f", "-", data=rules)
        installed = True
        environment = dict(os.environ, NO_PROXY="*", no_proxy="*", WEFT_P06_QUOTA_BYTES=str(MAX_BYTES))
        # A dedicated session lets the outer deadline stop this driver and its
        # inherited Mihomo children together. That path is failure, never reap PASS.
        emit(event="launcher_start", binary_sha256=binary_hash, max_ip_bytes=MAX_BYTES, max_seconds=MAX_SECONDS)
        child = subprocess.Popen(prefix + [str(binary)], env=environment, pass_fds=(namespace,),
                                 start_new_session=True, stderr=subprocess.DEVNULL)
        try:
            status = child.wait(timeout=max(0.01, MAX_SECONDS - (time.monotonic() - started)))
        except subprocess.TimeoutExpired:
            os.killpg(child.pid, signal.SIGKILL)
            child.wait()
            emit(event="launcher_timeout", passed=False, owner_reap_proven=False)
            status = 1
        values = json.loads(firewall("-j", "list", "table", "inet", table).stdout)
        counters = {entry["counter"]["name"]: entry["counter"] for entry in values["nftables"] if "counter" in entry}
        accepted = counters["accepted"]["bytes"]
        blocked = counters["blocked"]["packets"]
        elapsed = time.monotonic() - started
        passed = status == 0 and accepted <= MAX_BYTES and blocked == 0 and elapsed <= MAX_SECONDS
        emit(event="namespace_budget", accepted_ip_bytes=accepted, dropped_packets=blocked,
             elapsed_ms=round(elapsed * 1000), passed=passed)
        result = 0 if passed else 1
    finally:
        if child is not None and child.poll() is None:
            os.killpg(child.pid, signal.SIGKILL)
            child.wait()
        if installed:
            try:
                firewall("delete", "table", "inet", table)
            except (OSError, subprocess.SubprocessError):
                # The name contains no input data and identifies only our table.
                emit(event="launcher_cleanup", passed=False, error="owned_quota_remove_failed", owned_table=table)
                result = 1
        os.close(namespace)
    emit(event="launcher_result", passed=result == 0)
    return result


if __name__ == "__main__":
    try:
        sys.exit(main())
    except (OSError, ValueError, KeyError, subprocess.SubprocessError, KeyboardInterrupt):
        emit(event="launcher", passed=False, error="isolated_launcher_failed")
        sys.exit(1)
