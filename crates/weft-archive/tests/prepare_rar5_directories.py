#!/usr/bin/env python3
"""Restore and certify the fixed upstream RAR5 directory/payload regression.

Only the integration owner's queue may execute this recipe. The standard
library restores the upstream UU representation unchanged; official RAR only
lists and reads it. No archive creation, update, reordering, download or install
is performed. All outputs belong to a fresh workspace .artifacts directory.
"""

from __future__ import annotations

import argparse
import binascii
import hashlib
import json
import os
from pathlib import Path
import re
import resource
import selectors
import signal
import subprocess
import sys
import time

REFERENCE_REVISION = "5ddc1d9822a390424ce5bd42f35e58acc9e88df4"
ARCHIVE_NAME = "test_read_format_rar5_win32.rar"
ARCHIVE_BYTES = 2968
ARCHIVE_SHA256 = "f33f17c7b3f1a623bba4f81b41565860ae9f1589dfaf7386e62a520543390c49"
UU_BYTES = 4140
UU_SHA256 = "6c8f491affa3d2a38dc5ff212ca319ef2dfccbf01c481a3aad479ee30808664f"
LICENSE_SHA256 = "30e556b3959e3985d66efefec5eaac51d4995053caa1d3cffe6eb916f146f229"
MAX_FIXTURE_BYTES = 128 * 1024
MAX_TOOL_OUTPUT = 64 * 1024
MAX_TOOL_BYTES = 64 * 1024 * 1024
MAX_CORPUS_BYTES = 512 * 1024
TOOL_TIMEOUT_SECONDS = 20
MAX_TOOL_CALLS = 8
# CRCs come from the fixed upstream test_read_format_rar5.c:829 contract.
# Sizes/SHA-256 were independently frozen by the central official RAR lt/p run.
PAYLOADS = (
    ("test.bin", 1200, "7cca70cd", "588870a2dade35c2650fbb7898c9a9c7f21fce7c281198604e8d0c9737f2c375"),
    ("test1.bin", 4096, "7e13b2c6", "7d89f86f9f69d744ffff3fc043e15bf89fc3ffc134ffcbb31d164a99bb8b67b0"),
    ("test2.bin", 4096, "f166afcb", "f81e6fceeeab366306b23466bf6bb3aac2875e0906dc20a8652be0696ceb15a2"),
    ("test3.bin", 4096, "9fb123d9", "5e621f2b6ce8fed758c3df8221f994eda55d1e432c7cc4349c34a30ec2e1c43d"),
    ("test4.bin", 4096, "10c43ed4", "2627f40180217252956edb9a426e8d3e344adaf89019d3bccbe04f6c3416dcdd"),
    ("test5.bin", 4096, "b9d155f2", "b0622b648b174abd9c5f3965155bbcc82c642f997ab8949add0a8632bf94e636"),
    ("test6.bin", 4096, "36a448ff", "0b79ce23670b7c2e5a0d4b62f0de7b0c745522be9ed6a9ec70da6991c2f010f2"),
)


def sha256(data: bytes) -> str:
    return hashlib.sha256(data).hexdigest()


def bounded_file(path: Path, limit: int) -> bytes:
    with path.open("rb") as stream:
        data = stream.read(limit + 1)
    if len(data) > limit:
        raise ValueError(f"文件超过 {limit} 字节上限: {path}")
    return data


def tool_sha256(path: Path) -> str:
    digest = hashlib.sha256()
    total = 0
    with path.open("rb") as stream:
        while block := stream.read(64 * 1024):
            total += len(block)
            if total > MAX_TOOL_BYTES:
                raise ValueError("RAR 可执行文件超过 64 MiB 上限")
            digest.update(block)
    return digest.hexdigest()


def workspace_root() -> Path:
    for parent in Path(__file__).resolve().parents:
        if (parent / "AGENTS.md").is_file() and (parent / "docs/CONTEXT.md").is_file():
            return parent
    raise ValueError("无法从脚本位置定位 Weft workspace")


def tool_file_limit() -> None:
    # Only the child receives this defensive limit; RAR is used read-only.
    resource.setrlimit(resource.RLIMIT_FSIZE, (MAX_FIXTURE_BYTES, MAX_FIXTURE_BYTES))


def run_rar(rar: Path, args: list[str], cwd: Path, commands: list[dict]) -> bytes:
    if not args or args[0] not in {"lt", "p"}:
        raise ValueError("此 recipe 只允许官方 RAR lt/p，只读原始归档")
    if len(commands) >= MAX_TOOL_CALLS:
        raise ValueError("RAR 调用次数超过固定 recipe 上限")
    environment = {
        key: value for key, value in os.environ.items()
        if key not in {"RAR", "RARINISWITCHES"}
    }
    environment.update(LC_ALL="C", TZ="UTC")
    process = subprocess.Popen(
        [str(rar), *args], cwd=cwd, env=environment,
        stdin=subprocess.DEVNULL, stdout=subprocess.PIPE, stderr=subprocess.STDOUT,
        start_new_session=True, preexec_fn=tool_file_limit,
    )
    output = bytearray()
    deadline = time.monotonic() + TOOL_TIMEOUT_SECONDS
    try:
        with selectors.DefaultSelector() as selector:
            selector.register(process.stdout, selectors.EVENT_READ)
            while selector.get_map():
                remaining = deadline - time.monotonic()
                if remaining <= 0:
                    raise TimeoutError("RAR 调用超过 20 秒")
                for key, _ in selector.select(min(remaining, 0.1)):
                    block = os.read(key.fd, 4096)
                    if not block:
                        selector.unregister(key.fileobj)
                        continue
                    if len(output) + len(block) > MAX_TOOL_OUTPUT:
                        raise ValueError("RAR 输出超过 64 KiB")
                    output.extend(block)
            status = process.wait(timeout=max(0.001, deadline - time.monotonic()))
        if status != 0:
            detail = bytes(output[-2048:]).decode("utf-8", errors="replace")
            raise ValueError(f"RAR {args[0]} 失败，退出码 {status}: {detail}")
    except BaseException:
        try:
            os.killpg(process.pid, signal.SIGKILL)
        except ProcessLookupError:
            pass
        process.wait()
        raise
    finally:
        process.stdout.close()
    data = bytes(output)
    commands.append({
        "args": args, "stdout_bytes": len(data), "stdout_sha256": sha256(data),
    })
    return data


def technical_entries(description: str) -> list[dict[str, str]]:
    # Parse only the mature tool's text output, never RAR binary headers.
    entries: list[dict[str, str]] = []
    for line in description.splitlines():
        field = re.fullmatch(r"\s+([A-Za-z][A-Za-z0-9 ]*):\s*(.*?)\s*", line)
        if field is None:
            continue
        key, value = field.groups()
        if key == "Name":
            entries.append({"Name": value})
        elif entries:
            entries[-1][key] = value
    return entries


def prepare(rar: Path, reference: Path, output: Path) -> dict:
    artifact_root = (workspace_root() / ".artifacts").resolve()
    if output == artifact_root or not output.is_relative_to(artifact_root):
        raise ValueError("输出必须为 workspace .artifacts 下全新的独立子目录")
    if output.is_relative_to(reference) or reference.is_relative_to(output):
        raise ValueError("输出不能与只读 libarchive 参考仓重叠")
    if output.exists():
        raise ValueError("拒绝覆盖已有输出目录；请由主队列选择新的目录")
    if not rar.is_file() or not os.access(rar, os.X_OK):
        raise ValueError("--rar 必须显式指向主已准备的官方 RAR 可执行文件")
    tool_hash = tool_sha256(rar)
    uu_path = reference / "libarchive/test" / f"{ARCHIVE_NAME}.uu"
    encoded = bounded_file(uu_path, UU_BYTES)
    if len(encoded) != UU_BYTES or sha256(encoded) != UU_SHA256:
        raise ValueError("固定上游 UU 输入大小/hash 不符")
    license_data = bounded_file(reference / "COPYING", MAX_TOOL_OUTPUT)
    if sha256(license_data) != LICENSE_SHA256:
        raise ValueError("固定上游 COPYING hash 不符")
    lines = encoded.splitlines()
    if lines[0] != f"begin 644 {ARCHIVE_NAME}".encode() or lines[-2:] != [b"\x60", b"end"]:
        raise ValueError("固定上游 UU 包装不符")
    data = b"".join(binascii.a2b_uu(line) for line in lines[1:-1])
    if len(data) != ARCHIVE_BYTES or sha256(data) != ARCHIVE_SHA256:
        raise ValueError("还原后 RAR 大小/hash 与中央独立认证输入不符")
    if not data.startswith(b"Rar!\x1a\x07\x01\0"):
        raise ValueError("上游输入不是真实 RAR5")

    output.mkdir(parents=True, exist_ok=False)
    archive = output / ARCHIVE_NAME
    with archive.open("xb") as stream:
        stream.write(data)
    (output / "COPYING.libarchive").write_bytes(license_data)
    commands: list[dict] = []
    common = ["-cfg-", "-c-", "-r-", "-qo-"]
    technical = run_rar(rar, ["lt", *common, str(archive)], output, commands)
    (output / "rar-lt.txt").write_bytes(technical)
    description = technical.decode("utf-8")
    listed = technical_entries(description)
    expected_names = ["testdir", *[name for name, _, _, _ in PAYLOADS]]
    if [entry.get("Name") for entry in listed] != expected_names:
        raise ValueError("RAR 实际 ordinal 与固定上游目录/payload 合同不符")
    if [entry.get("Type") for entry in listed] != ["Directory", *["File"] * 7]:
        raise ValueError("RAR 技术清单的条目类型不符")
    if int(listed[0].get("Size", "0")) != 0:
        raise ValueError("前置目录不应有普通 payload")
    version = next((line.strip() for line in description.splitlines()
                    if line.lstrip().startswith("RAR ")), None)
    details = next((line.removeprefix("Details:").strip()
                    for line in description.splitlines() if line.startswith("Details:")), None)
    if version is None or details != "RAR 5":
        raise ValueError("RAR 技术清单与已认证的非 solid RAR5 输入不符")

    entries = [{"ordinal": 0, "name": "testdir", "kind": "directory", "size": 0}]
    for ordinal, (name, size, expected_crc, expected_hash) in enumerate(PAYLOADS, start=1):
        header = listed[ordinal]
        if int(header.get("Size", "-1")) != size:
            raise ValueError(f"普通 payload 声明大小与中央认证不符: {name}")
        if header.get("CRC32", "").lower() != expected_crc:
            raise ValueError(f"普通 payload 声明 CRC 与上游合同不符: {name}")
        decoded = run_rar(rar, ["p", *common, str(archive), name], output, commands)
        actual_crc = f"{binascii.crc32(decoded):08x}"
        if len(decoded) != size or actual_crc != expected_crc or sha256(decoded) != expected_hash:
            raise ValueError(f"官方 RAR 真实回读大小/CRC/hash 与固定合同不符: {name}")
        entries.append({
            "ordinal": ordinal, "name": name, "kind": "file", "size": size,
            "crc32": actual_crc, "sha256": expected_hash,
            "compression": header.get("Compression"),
        })

    if bounded_file(archive, MAX_FIXTURE_BYTES) != data:
        raise ValueError("只读认证后归档字节发生变化")
    manifest = {
        "schema": "weft-m09-rar5-native-directory-v1",
        "archive": {
            "path": archive.name, "size": len(data), "sha256": sha256(data),
            "format": "RAR5", "details": details, "solid": False,
        },
        "source": {
            "repository": "https://github.com/libarchive/libarchive",
            "revision": REFERENCE_REVISION, "uu_path": str(uu_path),
            "uu_size": UU_BYTES, "uu_sha256": UU_SHA256,
            "license": "BSD-2-Clause (distribution COPYING; no separate UU notice)",
            "license_sha256": LICENSE_SHA256,
            "contract": "libarchive/test/test_read_format_rar5.c:test_read_format_rar5_extract_win32",
        },
        "reader": {"path": str(rar), "sha256": tool_hash, "banner": version},
        "entries": entries,
        "independent_payload_verification": "official rar p; seven original BIN members checked against fixed size, upstream CRC and central SHA-256",
        "scope": "native directory/payload boundary; no images or image decoding",
        "commands": commands,
        "limits": {
            "file_bytes": MAX_FIXTURE_BYTES, "tool_output_bytes": MAX_TOOL_OUTPUT,
            "tool_calls": MAX_TOOL_CALLS, "tool_seconds_each": TOOL_TIMEOUT_SECONDS,
            "corpus_bytes": MAX_CORPUS_BYTES, "reader_rss_cap": None,
        },
        "m09_contract_run": False,
    }
    manifest_bytes = (json.dumps(manifest, indent=2, ensure_ascii=False) + "\n").encode("utf-8")
    corpus_bytes = sum(path.stat().st_size for path in output.iterdir()) + len(manifest_bytes)
    if corpus_bytes > MAX_CORPUS_BYTES or len(manifest_bytes) > MAX_TOOL_OUTPUT:
        raise ValueError("输出总字节/manifest 超过有界 recipe 上限")
    # Publish success only after all eight ordinals and seven payloads pass.
    with (output / "manifest.json").open("xb") as stream:
        stream.write(manifest_bytes)
    return {
        "archive": str(archive), "sha256": sha256(data), "size": len(data),
        "manifest": str(output / "manifest.json"),
    }


def main() -> int:
    parser = argparse.ArgumentParser(description="由主队列还原固定上游 RAR5 并用官方 RAR 只读认证；不创建、追加或重排归档")
    parser.add_argument("--rar", required=True, type=Path, help="主显式提供的官方 RAR 可执行文件路径，不搜索 PATH")
    parser.add_argument("--libarchive-reference", required=True, type=Path, help="固定 libarchive 参考仓目录，只读")
    parser.add_argument("--output", required=True, type=Path, help="workspace .artifacts 下不存在的输出目录")
    args = parser.parse_args()
    try:
        root = workspace_root()
        paths = [(path if path.is_absolute() else root / path).resolve()
                 for path in (args.rar, args.libarchive_reference, args.output)]
        print(json.dumps(prepare(*paths), ensure_ascii=False))
    except (OSError, ValueError, TimeoutError, subprocess.SubprocessError) as error:
        print(f"M09 夹具准备失败: {error}", file=sys.stderr)
        return 1
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
