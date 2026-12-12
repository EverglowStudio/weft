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
import stat
import sys

from common import (APPLE, DEFAULT_IDENTITY, EXT, MODULE, ROOT, PackageIdentity,
                    bundle_info, command, digest, fresh_directory, hashes,
                    read_json, require, verify_bundle_info, write_json)

BRIDGE = ROOT / "crates/weft-mount-bridge/Cargo.toml"
GENERATOR = ROOT / "tools/weft-bindgen/Cargo.toml"
RUNTIME_CRATES = ("uniffi", "uniffi_core", "uniffi_macros", "uniffi_pipeline")
MIN_FREE_BYTES = 30 * 1024**3
CARGO_PROFILE_DIRS = ("debug", "release")
CARGO_CACHE_SUBDIRS = ("deps", "build", "incremental", ".fingerprint")
CARGO_OUTPUT_ENV = (
    "CARGO_TARGET_DIR",
    "CARGO_BUILD_TARGET_DIR",
    "CARGO_BUILD_BUILD_DIR",
    "WEFT_CARGO_CONSUMER_ROOT",
    "WEFT_CARGO_CONSUMER_TARGET",
)


def nearest_git(path: Path) -> Path | None:
    return next((p for p in (path, *path.parents) if (p / ".git").exists()), None)


def clean_cargo_env(base_env: dict[str, str]) -> dict[str, str]:
    """Strip inherited Cargo target/build/consumer overrides before per-manifest isolation."""
    env = dict(base_env)
    for key in CARGO_OUTPUT_ENV:
        env.pop(key, None)
    return env


def _cargo_home(env: dict[str, str] | None = None) -> Path:
    source = os.environ if env is None else env
    raw = (source.get("CARGO_HOME") or "").strip()
    return Path(raw).expanduser().resolve() if raw else (Path.home() / ".cargo").resolve()


def _nearest_existing_dir(path: Path) -> Path:
    for candidate in (path, *path.parents):
        if os.path.lexists(candidate):
            return candidate
    return Path("/")


def _check_mutable_workspace(workspace_root: Path, *, env: dict[str, str] | None = None) -> None:
    """Reject immutable Cargo git/registry checkouts before creating any target directory."""
    ws = workspace_root.resolve()
    cargo_home = _cargo_home(env)
    for immutable_root in (cargo_home / "git/checkouts", cargo_home / "registry/src"):
        require(not ws.is_relative_to(immutable_root),
                f"refusing to write Cargo target inside immutable Cargo checkout: {ws}")


def _check_writable_anchor(path: Path) -> None:
    anchor = _nearest_existing_dir(path)
    require(not anchor.is_symlink() and anchor.is_dir(), f"writable cache anchor is not a directory: {anchor}")
    require(os.access(anchor, os.W_OK | os.X_OK), f"refusing to write inside read-only directory: {anchor}")


def _verify_confined_dir(path: Path, base: Path, *, label: str) -> Path:
    """Ensure every existing component from base to path is a real directory strictly inside base."""
    base_resolved = base.resolve()
    try:
        rel = path.relative_to(base_resolved)
    except ValueError:
        try:
            rel = path.relative_to(base)
        except ValueError:
            require(False, f"{label} escapes cache base {base_resolved}: {path}")
    require(bool(rel.parts) and ".." not in rel.parts and "." not in rel.parts,
            f"{label} must be strictly nested inside cache base {base_resolved}: {path}")
    cur = base_resolved
    for part in rel.parts:
        cur = cur / part
        if os.path.lexists(cur):
            info = cur.lstat()
            require(not stat.S_ISLNK(info.st_mode), f"{label} must not be or traverse a symlink: {cur}")
            require(stat.S_ISDIR(info.st_mode), f"{label} is not a directory: {cur}")
    resolved = (base_resolved / rel).resolve()
    require(resolved == base_resolved / rel and resolved.is_relative_to(base_resolved) and resolved != base_resolved,
            f"{label} resolves outside cache base {base_resolved}: {resolved}")
    return resolved


def verify_cargo_target_tree(target_dir: Path, cache_base: Path) -> Path:
    """Verify the role target dir and existing Cargo/Swift cache subdirs are real and confined."""
    resolved_target = _verify_confined_dir(target_dir, cache_base, label="isolated Cargo target")
    if not os.path.lexists(resolved_target):
        return resolved_target
    for entry in sorted(resolved_target.iterdir()):
        if entry.is_symlink():
            require(False, f"Cargo cache entry must not be a symlink: {entry}")
    for name in (*CARGO_PROFILE_DIRS, *CARGO_CACHE_SUBDIRS, "fskit-module-cache"):
        sub = resolved_target / name
        if os.path.lexists(sub):
            _verify_confined_dir(sub, resolved_target, label=f"Cargo cache subdirectory {name}")
    profile_roots = [resolved_target / p for p in CARGO_PROFILE_DIRS if os.path.lexists(resolved_target / p)]
    for entry in sorted(resolved_target.iterdir()):
        if entry.is_dir() and entry.name not in (*CARGO_PROFILE_DIRS, *CARGO_CACHE_SUBDIRS, "fskit-module-cache"):
            for profile in CARGO_PROFILE_DIRS:
                triple_profile = entry / profile
                if os.path.lexists(triple_profile):
                    profile_roots.append(_verify_confined_dir(triple_profile, resolved_target,
                                                              label=f"Cargo cache subdirectory {entry.name}/{profile}"))
    for profile_dir in profile_roots:
        for sub_name in CARGO_CACHE_SUBDIRS:
            sub = profile_dir / sub_name
            if os.path.lexists(sub):
                _verify_confined_dir(sub, resolved_target, label=f"Cargo cache subdirectory {sub.relative_to(resolved_target)}")
    module_cache = resolved_target / "fskit-module-cache"
    if module_cache.is_dir():
        for entry in sorted(module_cache.iterdir()):
            require(not entry.is_symlink(), f"FSKit Swift module cache entry must not be a symlink: {entry}")
    return resolved_target


def is_workspace_owned(path: Path, workspace_root: Path, *, env=None) -> bool:
    """Mirror cached_cargo confinement: writable output must live inside its manifest workspace."""
    ws = workspace_root.resolve()
    resolved = path.resolve()
    if resolved == ws or not resolved.is_relative_to(ws) or nearest_git(resolved) != nearest_git(ws):
        return False
    for parent in (resolved, *resolved.parents):
        if parent == ws:
            break
        manifest = parent / "Cargo.toml"
        if manifest.is_file():
            actual = command(
                ["cargo", "locate-project", "--workspace", "--manifest-path", manifest, "--message-format", "plain"],
                cwd=parent,
                env=env,
            )
            return Path(actual).resolve().parent == ws
    return True


def isolated_target_dir(workspace_root: Path, requested_target: Path, role: str, *, env=None) -> Path:
    """Allocate an isolated Cargo target directory confined under the selected cache base."""
    ws = workspace_root.resolve()
    _check_mutable_workspace(ws, env=env)
    requested = requested_target.expanduser().resolve()
    if is_workspace_owned(requested, ws, env=env):
        cache_base = requested
    else:
        fallback_base = ws / "target"
        if os.path.lexists(fallback_base):
            info = fallback_base.lstat()
            require(not stat.S_ISLNK(info.st_mode), f"fallback Cargo target base must not be a symlink: {fallback_base}")
            require(stat.S_ISDIR(info.st_mode), f"fallback Cargo target base is not a directory: {fallback_base}")
        cache_base = fallback_base
    candidate = cache_base / f"fskit-{role}"
    verified = verify_cargo_target_tree(candidate, cache_base)
    require(is_workspace_owned(verified, ws, env=env), f"isolated Cargo target escapes workspace {ws}: {verified}")
    _check_writable_anchor(verified)
    return verified


def manifest_env(base_env: dict[str, str], target_dir: Path) -> dict[str, str]:
    """Bind both Cargo target-dir and build-dir to the manifest's isolated output directory."""
    resolved = target_dir.resolve()
    env = clean_cargo_env(base_env)
    env["CARGO_TARGET_DIR"] = str(resolved)
    env["CARGO_BUILD_BUILD_DIR"] = str(resolved)
    return env


def _paths_overlap(a: Path, b: Path) -> bool:
    ra, rb = a.expanduser().resolve(), b.expanduser().resolve()
    return ra == rb or ra.is_relative_to(rb) or rb.is_relative_to(ra)


def _require_disjoint_output(output_path: str | Path, targets: dict[str, Path]) -> None:
    """Ensure stage output directories never overlap rebuildable Cargo/Swift caches."""
    out = Path(output_path).expanduser().absolute()
    caches = {
        "bridge_target": targets["bridge"],
        "generator_target": targets["generator"],
        "module_cache": targets["bridge"] / "fskit-module-cache",
    }
    for name, cache_dir in caches.items():
        require(not _paths_overlap(out, cache_dir),
                f"output directory {out} must be disjoint from {name} ({cache_dir})")


def _check_free_space(path: Path) -> None:
    anchor = _nearest_existing_dir(path)
    require(shutil.disk_usage(anchor).free >= MIN_FREE_BYTES,
            f"free disk space below 30 GiB on {anchor}; keep builds in central queue")


def _check_stage_free_space(requested_target: Path, targets: dict[str, Path], output_path: str | Path) -> None:
    """Run the 30 GiB gate once before compilation across effective output and cache volumes."""
    seen: set[Path] = set()
    for path in (requested_target, targets["bridge"], targets["generator"], Path(output_path).expanduser().absolute()):
        anchor = _nearest_existing_dir(path).resolve()
        if anchor not in seen:
            seen.add(anchor)
            _check_free_space(anchor)


def metadata(manifest, env):
    return json.loads(command(["cargo", "metadata", "--locked", "--format-version", "1",
                               "--manifest-path", manifest], env=clean_cargo_env(env)))


def package(data, name):
    found = [item for item in data["packages"] if item["name"] == name]
    require(len(found) == 1, f"{name} must resolve to a single Cargo package")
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
            require(path.is_relative_to(ROOT), f"local dependency outside this Weft tree: {item['name']}")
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


def sources(env, requested_target: Path):
    clean = clean_cargo_env(env)
    data, generator = metadata(BRIDGE, clean), metadata(GENERATOR, clean)
    require(Path(package(data, "weft-mount-bridge")["manifest_path"]).resolve() == BRIDGE,
            "bridge must come from this Weft workspace")
    require(Path(package(generator, "weft-bindgen")["manifest_path"]).resolve() == GENERATOR,
            "generator must come from this Weft checkout's tools/weft-bindgen")
    fork = ROOT / "uniffi-rs"
    gitlink = command(["git", "ls-tree", "HEAD", "--", "uniffi-rs"]).split()
    require(len(gitlink) == 4 and gitlink[:2] == ["160000", "commit"], "missing pinned UniFFI gitlink")
    require(command(["git", "rev-parse", "HEAD"], cwd=fork) == gitlink[2],
            "UniFFI checkout differs from Weft gitlink")
    require(not command(["git", "status", "--porcelain"], cwd=fork),
            "UniFFI fork has uncommitted changes; cannot build pinned artifacts")
    for graph, names in ((data, RUNTIME_CRATES), (generator, (*RUNTIME_CRATES, "uniffi_bindgen"))):
        for name in names:
            item = package(graph, name)
            require(item["source"] is None and Path(item["manifest_path"]).resolve() == fork / name / "Cargo.toml",
                    f"{name} must resolve to the same pinned Weft UniFFI fork")
    bridge_target = isolated_target_dir(Path(data["workspace_root"]), requested_target, "bridge", env=clean)
    generator_target = isolated_target_dir(Path(generator["workspace_root"]), requested_target, "generator", env=clean)
    require(bridge_target != generator_target, "bridge and generator Cargo targets must be isolated")
    targets = {"bridge": bridge_target, "generator": generator_target}
    receipt = dict(
        revision=command(["git", "rev-parse", "HEAD"]),
        status=command(["git", "status", "--short"]),
        uniffi_gitlink=gitlink[2],
        inputs=source_inputs(data, generator),
        generator_manifest=str(GENERATOR),
        cargo_target=str(bridge_target),
        cargo_targets={role: str(path) for role, path in targets.items()},
    )
    return receipt, targets


def environment(args):
    require(platform.system() == "Darwin", "production FSKit artifacts require macOS")
    target = Path(args.target_dir).expanduser().resolve()
    require(target.is_dir(), "--target-dir must be an existing directory")
    return dict(clean_cargo_env(os.environ), CARGO_BUILD_JOBS="2", CARGO_INCREMENTAL="0"), target


def _parse_cargo_artifacts(raw_output: str, manifest: Path, target_name: str, target_dir: Path) -> list[dict]:
    expected_manifest = manifest.resolve()
    expected_name = target_name.replace("-", "_")
    expected_root = target_dir.resolve()
    matched = []
    for line in raw_output.splitlines():
        line = line.strip()
        if not line.startswith("{"):
            continue
        try:
            msg = json.loads(line)
        except ValueError:
            continue
        if (msg.get("reason") == "compiler-artifact"
                and Path(msg.get("manifest_path", "")).resolve() == expected_manifest
                and str(msg.get("target", {}).get("name", "")).replace("-", "_") == expected_name):
            matched.append(msg)
    require(matched, f"Cargo did not report expected artifact for {target_name}")
    for msg in matched:
        reported = [*(msg.get("filenames") or ()), *([msg["executable"]] if msg.get("executable") else ())]
        for raw_path in reported:
            artifact = Path(raw_path).resolve()
            require(artifact.is_relative_to(expected_root),
                    f"Cargo artifact escaped isolated target {expected_root}: {artifact}")
    return matched


def _prepare_cargo_target(target_dir: Path, workspace_root: Path, base_env: dict[str, str]) -> Path:
    _check_mutable_workspace(workspace_root, env=base_env)
    _verify_confined_dir(target_dir, workspace_root, label="isolated Cargo target")
    verified = verify_cargo_target_tree(target_dir, target_dir.parent)
    _check_writable_anchor(verified)
    verified.mkdir(parents=True, exist_ok=True)
    return verify_cargo_target_tree(verified, verified.parent)


def _prepare_module_cache(bridge_target: Path, base_env: dict[str, str]) -> Path:
    _check_mutable_workspace(ROOT, env=base_env)
    _verify_confined_dir(bridge_target, ROOT, label="isolated Cargo bridge target")
    verified_bridge = verify_cargo_target_tree(bridge_target, bridge_target.parent)
    module_cache = _verify_confined_dir(verified_bridge / "fskit-module-cache", verified_bridge,
                                        label="FSKit Swift module cache")
    _check_writable_anchor(module_cache)
    module_cache.mkdir(parents=True, exist_ok=True)
    return _verify_confined_dir(module_cache, verified_bridge, label="FSKit Swift module cache")


def build_generator(target_dir: Path, base_env: dict[str, str]) -> Path:
    verified = _prepare_cargo_target(target_dir, GENERATOR.parent, base_env)
    out = command(
        ["cargo", "build", "--locked", "--manifest-path", GENERATOR, "--bin", "weft-bindgen",
         "--target-dir", verified, "--message-format=json-render-diagnostics", "-j", "2"],
        cwd=GENERATOR.parent,
        env=manifest_env(base_env, verified),
    )
    executables = [
        Path(msg["executable"]).resolve()
        for msg in _parse_cargo_artifacts(out, GENERATOR, "weft-bindgen", verified)
        if msg.get("executable")
    ]
    require(len(executables) == 1 and executables[0].is_file(), "Cargo did not emit a unique weft-bindgen binary")
    return executables[0]


def build_bridge(target_dir: Path, base_env: dict[str, str]) -> Path:
    verified = _prepare_cargo_target(target_dir, ROOT, base_env)
    out = command(
        ["cargo", "build", "--locked", "--manifest-path", BRIDGE, "--lib", "--release",
         "--target-dir", verified, "--message-format=json-render-diagnostics", "-j", "2"],
        cwd=ROOT,
        env=manifest_env(base_env, verified),
    )
    files = [
        Path(item).resolve()
        for msg in _parse_cargo_artifacts(out, BRIDGE, "weft_mount_bridge", verified)
        for item in (msg.get("filenames") or ())
    ]
    statics = [path for path in files if path.name == "libweft_mount_bridge.a" and path.is_file()]
    require(len(statics) == 1, "Cargo did not emit a unique libweft_mount_bridge.a")
    return statics[0]


def bindings(args, env, requested_target: Path):
    before, targets = sources(env, requested_target)
    _require_disjoint_output(args.output, targets)
    _check_stage_free_space(requested_target, targets, args.output)
    verify_cargo_target_tree(targets["generator"], targets["generator"].parent)
    verify_cargo_target_tree(targets["bridge"], targets["bridge"].parent)
    output = fresh_directory(args.output)
    generator = build_generator(targets["generator"], env)
    # Extract metadata from the archive the extension links. Keep our locked
    # Cargo invocation and validate all reported paths before staging the file.
    static_library = build_bridge(targets["bridge"], env)
    archive = Path(shutil.copy2(static_library, output / static_library.name))
    metadata_hash = digest(archive)
    command([generator, "generate", "--library", archive, "--crate", "weft_mount_bridge",
             "--language", "swift", "--no-format", "--out-dir", output], env=clean_cargo_env(env))
    for suffix in (".swift", "FFI.h", "FFI.modulemap"):
        require((output / (MODULE + suffix)).is_file(), f"generator did not emit {MODULE + suffix}")
    artifacts = hashes(output)
    require(metadata_hash == artifacts[archive.name] == digest(static_library),
            "bridge archive changed during bindings generation")
    after, _ = sources(env, requested_target)
    require(before == after, "sources changed during bindings generation; preserve failed artifacts and retry")
    write_json(output / "bindings.json", dict(
        sources=before,
        artifacts=artifacts,
        generator_sha256=digest(generator),
        metadata_library_sha256=metadata_hash,
        static_library_sha256=artifacts[archive.name],
        cargo_targets={role: str(path) for role, path in targets.items()},
    ))
    print(json.dumps({"generated": True, "bindings": str(output), "runtime_tested": False}))


def bundle(args, env, requested_target: Path):
    identity = PackageIdentity(args.app_id, args.filesystem_type, args.app_name, args.display_name)
    bindings_dir = Path(args.bindings).expanduser().resolve()
    receipt = read_json(bindings_dir / "bindings.json")
    artifacts = {name: value for name, value in hashes(bindings_dir).items() if name != "bindings.json"}
    require(artifacts == receipt["artifacts"], "generated bindings or static library changed")
    before, targets = sources(env, requested_target)
    require(before == receipt["sources"], "sources changed since bindings generation; regenerate bindings first")
    _require_disjoint_output(args.output, targets)
    _check_stage_free_space(requested_target, targets, args.output)
    module_cache = _prepare_module_cache(targets["bridge"], env)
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
    require(sdk_version.split(".")[0] == "27", "this production source requires macOS 27 FSKit Handler contract")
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
    require(before == sources(env, requested_target)[0], "sources changed during bundling; artifact rejected")
    verify_bundle_info(app, identity)
    write_json(output / "bundle.json", dict(
        identity=identity.receipt(),
        sources=before,
        bindings_receipt_sha256=digest(bindings_dir / "bindings.json"),
        bundle_sha256=hashes(app),
        sdk=sdk,
        sdk_version=sdk_version,
        xcode=command(["xcodebuild", "-version"]),
        swift=command(["xcrun", "swiftc", "--version"]),
        signed=False,
        installed=False,
        mounted=False,
    ))
    print(json.dumps({"built": True, "signed": False, "build": str(output)}))


def main():
    parser = argparse.ArgumentParser(
        description="Serially generate typed UniFFI Swift bindings and unsigned production FSKit bundle"
    )
    parser.add_argument("action", choices=("bindings", "bundle"),
                        help="bindings generates Swift FFI + staticlib; bundle compiles the unsigned .app")
    parser.add_argument("--target-dir", required=True,
                        help="existing target directory for workspace-owned Cargo outputs")
    parser.add_argument("--output", required=True,
                        help="fresh output directory inside this checkout's .artifacts")
    parser.add_argument("--bindings", help="bindings directory consumed by bundle")
    parser.add_argument("--app-id", default=DEFAULT_IDENTITY.app_id,
                        help="host bundle identifier; extension derives .fs")
    parser.add_argument("--filesystem-type", default=DEFAULT_IDENTITY.filesystem_type,
                        help="FSKit filesystem type and URL scheme")
    parser.add_argument("--app-name", default=DEFAULT_IDENTITY.app_name,
                        help="single output .app directory name")
    parser.add_argument("--display-name", default=DEFAULT_IDENTITY.display_name,
                        help="bundle display name")
    args = parser.parse_args()
    require(args.action != "bundle" or args.bindings, "bundle requires --bindings")
    env, requested_target = environment(args)
    (bindings if args.action == "bindings" else bundle)(args, env, requested_target)


if __name__ == "__main__":
    try:
        main()
    except Exception as error:
        print(f"FSKit build failed: {error}", file=sys.stderr)
        sys.exit(1)
