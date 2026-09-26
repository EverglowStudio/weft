#!/usr/bin/env python3
"""Install or reconstruct the pinned native closure without network access."""
from __future__ import annotations

import argparse
import base64
import hashlib
import json
import os
from pathlib import Path
import plistlib
import re
import shutil
import stat
import subprocess
import sys
import tempfile
import zipfile

TOOLS = Path(__file__).resolve().parent
PACKAGE = TOOLS.parent
LOCK = TOOLS / "dependencies.lock.json"
PLATFORMS = {"maccatalyst": {"6", "MACCATALYST"}, "simulator": {"7", "IOSSIMULATOR"}}


def digest(path: Path) -> str:
    with path.open("rb") as stream:
        return hashlib.file_digest(stream, "sha256").hexdigest()


def relative(root: Path, name: str) -> Path:
    path = Path(name)
    if path.is_absolute() or not path.parts or any(p in (".", "..") for p in path.parts):
        raise ValueError(f"依赖清单包含非法相对路径：{name}")
    return root / path


def load_lock() -> dict:
    lock = json.loads(LOCK.read_text())
    if lock["schema"] != 1:
        raise ValueError("不支持此原生依赖清单版本")
    for name, expected in lock["angle"]["recipe_sha256"].items():
        if digest(relative(TOOLS, name)) != expected:
            raise ValueError(f"ANGLE 固定重建配置已变化：{name}")
    return lock


def verify_tree(root: Path, lock: dict) -> str:
    if root.is_symlink() or not root.is_dir():
        raise ValueError(f"需要完整封存依赖目录（不能是符号链接）：{root}")
    files, links, directories = {}, {}, set()
    for directory, children, leaves in os.walk(root, followlinks=False):
        for name in children + leaves:
            path = Path(directory) / name
            key = path.relative_to(root).as_posix()
            mode = path.lstat().st_mode
            if stat.S_ISLNK(mode):
                links[key] = os.readlink(path)
                if key not in lock["symlinks"] or links[key] != lock["symlinks"][key]:
                    raise ValueError(f"依赖符号链接不符：{key}")
                resolved = path.resolve(strict=True)
                if not resolved.is_relative_to(root.resolve()):
                    raise ValueError(f"依赖符号链接越界：{key}")
            elif stat.S_ISDIR(mode):
                directories.add(key)
            elif stat.S_ISREG(mode):
                if key not in lock["files"]:
                    raise ValueError(f"依赖目录包含未固定文件：{key}")
                files[key] = digest(path)
                if files[key] != lock["files"][key]["sha256"]:
                    raise ValueError(f"依赖 SHA-256 不符：{key}")
            else:
                raise ValueError(f"依赖目录包含特殊文件：{key}")
    expected_files = {name: entry["sha256"] for name, entry in lock["files"].items()}
    expected_dirs = {str(parent) for name in (*expected_files, *lock["symlinks"])
                     for parent in Path(name).parents if parent != Path(".")}
    if files != expected_files or links != lock["symlinks"] or directories != expected_dirs:
        raise ValueError("依赖目录不完整或包含未固定目录；需要完整的 30 个包及 Headers")
    inventory = json.dumps({"files": files, "symlinks": links}, sort_keys=True).encode()
    return hashlib.sha256(inventory).hexdigest()


def output(argv: list[str]) -> str:
    result = subprocess.run(argv, text=True, capture_output=True)
    if result.returncode:
        raise RuntimeError(f"原生依赖检查失败：{' '.join(argv)}\n{result.stderr.strip()}")
    return result.stdout


def check_platform(binary: Path, variant: str, architectures: list[str]) -> None:
    actual = output(["xcrun", "lipo", "-archs", str(binary)]).split()
    if set(actual) != set(architectures):
        raise ValueError(f"依赖 CPU 架构不符：{binary}")
    # otool reads both ar members and dynamic images. vtool does not inspect ar.
    # The supported product targets are arm64; x86_64 is pinned but not executed.
    commands = output(["xcrun", "otool", "-arch", "arm64", "-l", str(binary)])
    platforms = re.findall(r"^\s*platform\s+(\S+)\s*$", commands, re.MULTILINE)
    if not platforms or not {p.upper() for p in platforms}.issubset(PLATFORMS[variant]):
        raise ValueError(f"依赖 Mach-O 平台不符（需要 {variant}）：{binary}")
    if re.search(r"\bcmd LC_VERSION_MIN_", commands):
        raise ValueError(f"依赖包含无法确认 Catalyst/Simulator 平台的旧 load command：{binary}")


def verify(root: Path, lock: dict) -> dict:
    tree_sha256 = verify_tree(root, lock)
    slices = []
    for target in lock["targets"]:
        xc = relative(root, target["name"] + ".xcframework")
        libraries = plistlib.loads((xc / "Info.plist").read_bytes())["AvailableLibraries"]
        if libraries != target["libraries"]:
            raise ValueError(f"XCFramework slice 元数据不符：{target['name']}")
        if (len(libraries) != 2
                or {s.get("SupportedPlatformVariant") for s in libraries} != set(PLATFORMS)):
            raise ValueError(f"需要且仅接受 Catalyst 与 Simulator 两个 slice：{target['name']}")
        for library in libraries:
            variant = library["SupportedPlatformVariant"]
            if library["SupportedPlatform"] != "ios" or "arm64" not in library["SupportedArchitectures"]:
                raise ValueError(f"依赖缺少正确的 iOS arm64 平台：{target['name']}")
            binary = relative(relative(xc, library["LibraryIdentifier"]), library["BinaryPath"])
            check_platform(binary, variant, library["SupportedArchitectures"])
            slices.append({"name": target["name"], "variant": variant, "architecture": "arm64"})
    return {"tree_sha256": tree_sha256, "lock_sha256": digest(LOCK),
            "entrypoint_sha256": digest(Path(__file__)), "slices": slices,
            "regular_files": len(lock["files"]), "symlinks": len(lock["symlinks"])}


def publish(destination: Path, lock: dict, populate) -> dict:
    # Only publish a verified, private staging directory. Never repair, merge or
    # overwrite another owner's Artifacts, including a broken symlink.
    if destination.exists() or destination.is_symlink():
        raise ValueError(f"不覆盖已有目录；请先使用 verify 核验：{destination}")
    destination.parent.mkdir(parents=True, exist_ok=True)
    with tempfile.TemporaryDirectory(prefix=".weft-dependencies-", dir=destination.parent) as temp:
        stage = Path(temp) / "Artifacts"
        populate(stage)
        receipt = verify(stage, lock)
        if destination.exists() or destination.is_symlink():
            raise ValueError(f"安装期间目标已出现，未覆盖：{destination}")
        stage.rename(destination)
    return receipt


def prepare(bundle: Path, destination: Path, lock: dict) -> dict:
    verify_tree(bundle, lock)
    if destination.exists() or destination.is_symlink():
        return verify(destination, lock)
    return publish(destination, lock, lambda stage: shutil.copytree(bundle, stage, symlinks=True))


def assemble(archives: Path, angle: Path, destination: Path, lock: dict) -> dict:
    """Repackage the recorded bytes; this does not compile or fetch ANGLE."""
    for archive in lock["mpvkit"]["archives"]:
        source = archives / (archive["name"] + ".xcframework.zip")
        if source.stat().st_size != archive["archive_bytes"] or digest(source) != archive["sha256"]:
            raise ValueError(f"固定 MPVKit archive 不符：{source.name}")

    def populate(stage: Path) -> None:
        stage.mkdir()
        for name, entry in lock["files"].items():
            destination_file = relative(stage, name)
            destination_file.parent.mkdir(parents=True, exist_ok=True)
            if "metadata_base64" in entry:
                # Preserve the already validated Xcode metadata, including binary
                # plists. No compiler/signature changes or header re-exports.
                destination_file.write_bytes(base64.b64decode(entry["metadata_base64"], validate=True))
            elif "archive" in entry:
                with zipfile.ZipFile(relative(archives, entry["archive"])) as archive:
                    with archive.open(entry["member"]) as source, destination_file.open("xb") as sink:
                        shutil.copyfileobj(source, sink, 1024 * 1024)
            else:
                shutil.copyfile(relative(angle, entry["angle_path"]), destination_file)
        for name, target in lock["symlinks"].items():
            relative(stage, name).symlink_to(target)

    return publish(destination, lock, populate)


def main() -> None:
    parser = argparse.ArgumentParser(description="WeftMedia 固定原生依赖：离线准备、严格 SHA/平台核验")
    sub = parser.add_subparsers(dest="command", required=True)
    install = sub.add_parser("prepare", help="从完整封存 bundle 安装到本脚本所属包的 Artifacts")
    install.add_argument("--bundle", type=Path, required=True, help="包含 30 个 XCFramework 和 Headers 的目录")
    check = sub.add_parser("verify", help="核验完整文件/链接库存、SHA-256 与两种 arm64 平台")
    check.add_argument("--bundle", type=Path, default=PACKAGE / "Artifacts", help="默认核验本包 Artifacts")
    pack = sub.add_parser("assemble", help="从固定本地 zip 与修后 ANGLE 输出重组封存 bundle；不编译、不下载")
    pack.add_argument("--archives", type=Path, required=True, help="固定 28 个 MPVKit zip 所在目录")
    pack.add_argument("--angle-source", type=Path, required=True, help="固定 ANGLE 根目录，含 include 和 out/weft-* 输出")
    pack.add_argument("--output", type=Path, required=True, help="必须不存在的新 bundle 目录")
    args = parser.parse_args()
    lock = load_lock()
    if args.command == "prepare":
        receipt = prepare(args.bundle.absolute(), PACKAGE / "Artifacts", lock)
    elif args.command == "verify":
        receipt = verify(args.bundle.absolute(), lock)
    else:
        receipt = assemble(args.archives, args.angle_source, args.output.absolute(), lock)
    print(json.dumps(receipt, indent=2, ensure_ascii=False))


if __name__ == "__main__":
    try:
        main()
    except (OSError, RuntimeError, ValueError, KeyError, zipfile.BadZipFile) as error:
        print(f"失败：{error}", file=sys.stderr)
        raise SystemExit(1)
