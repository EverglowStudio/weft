#!/usr/bin/env python3
"""Central, explicitly invoked generation and unsigned packaging for Weft FSKit."""
from __future__ import annotations

import argparse
import json
import os
from pathlib import Path
import platform
import plistlib
import shutil
import sys

from common import (APPLE, DEFAULT_IDENTITY, EXT, MODULE, ROOT, PackageIdentity,
                    bundle_info, command, digest, fresh_directory, hashes,
                    read_json, require, verify_bundle_info, write_json)

BRIDGE = ROOT / "crates/weft-mount-bridge/Cargo.toml"
GENERATOR = ROOT / "tools/weft-bindgen/Cargo.toml"
RUNTIME_CRATES = ("uniffi", "uniffi_core", "uniffi_macros", "uniffi_pipeline")


def metadata(manifest, env):
    return json.loads(command(["cargo", "metadata", "--locked", "--format-version", "1",
                               "--manifest-path", manifest], env=env))


def package(data, name):
    found = [item for item in data["packages"] if item["name"] == name]
    require(len(found) == 1, f"{name} 必须使用唯一实际 Cargo 来源")
    return found[0]


def source_inputs(data, generator):
    roots = [package(data, "weft-mount-bridge")["id"]]
    nodes = {node["id"]: node for node in data["resolve"]["nodes"]}
    packages = {item["id"]: item for item in data["packages"]}
    directories, visited = {APPLE, Path(__file__).resolve().parent, GENERATOR.parent}, set()
    while roots:
        identity = roots.pop()
        if identity in visited:
            continue
        visited.add(identity)
        item = packages[identity]
        path = Path(item["manifest_path"]).resolve().parent
        if item["source"] is None:
            require(path.is_relative_to(ROOT), f"本地依赖位于此 Weft 源码树之外：{item['name']}")
            directories.add(path)
        roots.extend(dep["pkg"] for dep in nodes[identity]["deps"]
                     if any(kind["kind"] != "dev" for kind in dep["dep_kinds"]))
    for item in generator["packages"]:
        if item["source"] is None:
            directories.add(Path(item["manifest_path"]).resolve().parent)
    files = {ROOT / name for name in ("Cargo.toml", "Cargo.lock", "rust-toolchain.toml", ".cargo/config.toml")
             if (ROOT / name).is_file()}
    files.update((ROOT / "proto").rglob("*.proto"))
    for directory in directories:
        files.update(path for path in directory.rglob("*") if path.is_file()
                     and path.suffix in {".rs", ".toml", ".lock", ".swift", ".py", ".plist", ".entitlements"}
                     and not {"target", ".artifacts", "__pycache__"}.intersection(path.relative_to(directory).parts))
    return {str(path.relative_to(ROOT)): digest(path) for path in sorted(files)}


def sources(env):
    data, generator = metadata(BRIDGE, env), metadata(GENERATOR, env)
    require(Path(package(data, "weft-mount-bridge")["manifest_path"]).resolve() == BRIDGE,
            "bridge 必须来自实际生产 Weft workspace")
    require(Path(package(generator, "weft-bindgen")["manifest_path"]).resolve() == GENERATOR,
            "生成器必须来自同一 Weft 的 tools/weft-bindgen")
    fork = ROOT / "uniffi-rs"
    gitlink = command(["git", "ls-tree", "HEAD", "--", "uniffi-rs"]).split()
    require(len(gitlink) == 4 and gitlink[:2] == ["160000", "commit"], "缺少固定 UniFFI gitlink")
    require(command(["git", "rev-parse", "HEAD"], cwd=fork) == gitlink[2], "UniFFI checkout 与实际 Weft gitlink 不同")
    require(not command(["git", "status", "--porcelain"], cwd=fork), "UniFFI fork 有未提交变化，不能建立固定来源制品")
    for graph, names in ((data, RUNTIME_CRATES), (generator, (*RUNTIME_CRATES, "uniffi_bindgen"))):
        for name in names:
            item = package(graph, name)
            require(item["source"] is None and Path(item["manifest_path"]).resolve() == fork / name / "Cargo.toml",
                    f"{name} 未使用同一固定 Weft fork")
    return dict(revision=command(["git", "rev-parse", "HEAD"]),
                status=command(["git", "status", "--short"]), uniffi_gitlink=gitlink[2],
                inputs=source_inputs(data, generator),
                generator_manifest=str(GENERATOR), cargo_target=env["CARGO_TARGET_DIR"])


def environment(args):
    require(platform.system() == "Darwin", "生产 FSKit 制品需要 macOS")
    target = Path(args.target_dir).expanduser().resolve()
    require(target.is_dir(), "--target-dir 必须是主 agent 指定的已有共享缓存目录")
    require(shutil.disk_usage(target).free >= 30 * 1024**3, "磁盘剩余不足 30 GiB；将构建留在中央队列")
    return dict(os.environ, CARGO_TARGET_DIR=str(target), CARGO_BUILD_JOBS="2", CARGO_INCREMENTAL="0")


def bindings(args, env):
    before = sources(env)
    output = fresh_directory(args.output)
    command(["cargo", "build", "--locked", "--manifest-path", GENERATOR, "-j", "2"], env=env)
    command(["cargo", "build", "--locked", "--manifest-path", BRIDGE, "--lib", "--release", "-j", "2"], env=env)
    target = Path(env["CARGO_TARGET_DIR"])
    generator = target / "debug/weft-bindgen"
    library = target / "release/libweft_mount_bridge.dylib"
    command([generator, "generate", "--library", library, "--crate", "weft_mount_bridge",
             "--language", "swift", "--no-format", "--out-dir", output], env=env)
    for suffix in (".swift", "FFI.h", "FFI.modulemap"):
        require((output / (MODULE + suffix)).is_file(), f"正式生成器未输出 {MODULE + suffix}")
    shutil.copy2(target / "release/libweft_mount_bridge.a", output)
    after = sources(env)
    require(before == after, "生成期间源码变化；保留失败制品并重新排队")
    write_json(output / "bindings.json", dict(sources=before, artifacts=hashes(output),
                                              generator_sha256=digest(generator), metadata_library_sha256=digest(library)))
    print(json.dumps({"generated": True, "bindings": str(output), "runtime_tested": False}))


def bundle(args, env):
    identity = PackageIdentity(args.app_id, args.filesystem_type, args.app_name, args.display_name)
    bindings_dir = Path(args.bindings).expanduser().resolve()
    receipt = read_json(bindings_dir / "bindings.json")
    artifacts = {name: value for name, value in hashes(bindings_dir).items() if name != "bindings.json"}
    require(artifacts == receipt["artifacts"], "正式绑定或静态库已变化")
    before = sources(env)
    require(before == receipt["sources"], "生成绑定对应源码已变化；请先重新生成")
    output = fresh_directory(args.output)
    app = output / identity.app_name
    extension = app / EXT
    for path, role in ((app, "Host"), (extension, "Extension")):
        (path / "Contents/MacOS").mkdir(parents=True)
        with (path / "Contents/Info.plist").open("xb") as output_info:
            plistlib.dump(bundle_info(identity, role), output_info)
    module = output / "module"
    module.mkdir()
    sdk = command(["xcrun", "--sdk", "macosx", "--show-sdk-path"])
    sdk_version = command(["xcrun", "--sdk", "macosx", "--show-sdk-version"])
    require(sdk_version.split(".")[0] == "27", "此生产源码使用 macOS 27 FSKit Handler 合同")
    module_cache = Path(env["CARGO_TARGET_DIR"]) / "fskit-module-cache"
    module_cache.mkdir(exist_ok=True)
    shared = ["xcrun", "swiftc", "-parse-as-library", "-j", "2", "-swift-version", "5", "-sdk", sdk,
              "-target", f"{platform.machine()}-apple-macos27.0", "-module-cache-path", module_cache]
    imported = ["-I", bindings_dir, "-Xcc", f"-fmodule-map-file={bindings_dir / (MODULE + 'FFI.modulemap')}"]
    command(shared + imported + ["-module-name", MODULE, "-emit-module", "-emit-object", "-whole-module-optimization",
                                  "-emit-module-path", module / (MODULE + ".swiftmodule"),
                                  bindings_dir / (MODULE + ".swift"), "-o", module / (MODULE + ".o")])
    command(shared + [APPLE / "Host.swift", "-o", app / "Contents/MacOS/WeftFiles"])
    swift = sorted(path for path in APPLE.glob("*.swift") if path.name != "Host.swift")
    # ExtensionKit initializes launch state before the Swift @main entry point.
    command(shared + imported + ["-I", module, "-module-name", "WeftFSKit", "-application-extension",
                                  "-framework", "FSKit", "-framework", "ExtensionFoundation",
                                  "-framework", "Security", "-framework", "SystemConfiguration", "-lresolv", "-liconv",
                                  "-Xlinker", "-e", "-Xlinker", "_NSExtensionMain", "-Xlinker", "-export_dynamic",
                                  *swift, module / (MODULE + ".o"), bindings_dir / "libweft_mount_bridge.a",
                                  "-o", extension / "Contents/MacOS/WeftFSKit"])
    require(before == sources(env), "打包期间源码变化；本次制品不能验收")
    verify_bundle_info(app, identity)
    write_json(output / "bundle.json", dict(identity=identity.receipt(), sources=before, bindings_receipt_sha256=digest(bindings_dir / "bindings.json"),
                                            bundle_sha256=hashes(app), sdk=sdk, sdk_version=sdk_version,
                                            xcode=command(["xcodebuild", "-version"]),
                                            swift=command(["xcrun", "swiftc", "--version"]),
                                            signed=False, installed=False, mounted=False))
    print(json.dumps({"built": True, "signed": False, "build": str(output)}))


def main():
    parser = argparse.ArgumentParser(description="中央串行生成 typed UniFFI Swift 与生产 FSKit 包；不签名、安装或挂载")
    parser.add_argument("action", choices=("bindings", "bundle"), help="bindings 正式生成；bundle 编译未签名 App")
    parser.add_argument("--target-dir", required=True, help="已存在的中央 Cargo 共享缓存目录")
    parser.add_argument("--output", required=True, help="当前源码树 .artifacts 内尚不存在的输出目录")
    parser.add_argument("--bindings", help="bundle 使用的正式 bindings 输出目录")
    parser.add_argument("--app-id", default=DEFAULT_IDENTITY.app_id, help="bundle 宿主标识；扩展派生为 .fs")
    parser.add_argument("--filesystem-type", default=DEFAULT_IDENTITY.filesystem_type, help="bundle 的 FSKit type 与 URL scheme")
    parser.add_argument("--app-name", default=DEFAULT_IDENTITY.app_name, help="bundle 输出的单个 .app 文件名")
    parser.add_argument("--display-name", default=DEFAULT_IDENTITY.display_name, help="bundle 显示名称")
    args = parser.parse_args()
    require(args.action != "bundle" or args.bindings, "bundle 需要 --bindings")
    env = environment(args)
    (bindings if args.action == "bindings" else bundle)(args, env)


if __name__ == "__main__":
    try:
        main()
    except Exception as error:
        print(f"FSKit 构建失败：{error}", file=sys.stderr)
        sys.exit(1)
