#!/usr/bin/env python3
"""Explicit, owned macOS FSKit build/install/mount/test/cleanup orchestration."""
from __future__ import annotations

import argparse
import json
import os
import platform
import plistlib
import secrets
import shutil
import signal
import subprocess
import sys
import time
import uuid
from datetime import datetime, timezone
from pathlib import Path

import signing
from common import (APP_ID, ARTIFACTS, EXT, EXT_ID, OWNER, ROOT, Run,
                    atomic_json, command, digest, load_json)

LSREGISTER = Path("/System/Library/Frameworks/CoreServices.framework/Versions/Current/Frameworks/LaunchServices.framework/Versions/Current/Support/lsregister")


def initialize(_):
    ARTIFACTS.mkdir(exist_ok=True, mode=0o700)
    if ARTIFACTS.is_symlink():
        raise RuntimeError("Artifact directory must not be a symlink")
    identity = uuid.uuid4().hex
    current = ARTIFACTS / "current.json"
    with current.open("x") as out:
        json.dump({"run": identity}, out)
        out.flush()
        os.fsync(out.fileno())
    base = ARTIFACTS / "runs" / identity
    base.mkdir(parents=True, mode=0o700)
    marker = dict(owner=OWNER, run=identity, base=str(base))
    atomic_json(base / "owner.json", marker)
    for name in ("state", "mount", "build", "evidence"):
        path = base / name
        path.mkdir(mode=0o700)
        atomic_json(path / "owner.json", marker)
    atomic_json(base / "state/config.json", dict(run=identity, control_token=secrets.token_hex(32),
                                               callback_token=secrets.token_hex(32), port=None))
    atomic_json(base / "evidence/backend-launch.json", dict(run=identity, state="not_started"))
    print(json.dumps({"run": identity, "directory": str(base), "status": "NOT_BUILT"}))


def source_hashes():
    sources = {}
    candidates = [ROOT / "Cargo.toml", ROOT / "Cargo.lock"]
    for directory in ("src", "apple", "scripts", "checks"):
        candidates.extend((ROOT / directory).rglob("*"))
    for path in sorted(candidates):
        if path.is_file() and (path.suffix in {".rs", ".swift", ".py"} or path.name in {"Cargo.toml", "Cargo.lock"}):
            sources[str(path.relative_to(ROOT))] = digest(path)
    return sources


def provenance():
    return dict(recorded_at_utc=datetime.now(timezone.utc).isoformat(), sources=source_hashes(),
                git_head=command(["git", "rev-parse", "HEAD"], cwd=ROOT).strip(),
                git_status=command(["git", "status", "--short", "--", "."], cwd=ROOT).strip(),
                os=command(["sw_vers"]), xcode=command(["xcodebuild", "-version"]),
                rust=command(["rustc", "--version"], cwd=ROOT), python=sys.version)


def plist(path, value):
    with path.open("wb") as out:
        plistlib.dump(value, out)


def bundle(path, identifier, executable, marker):
    (path / "Contents/MacOS").mkdir(parents=True)
    (path / "Contents/Resources").mkdir()
    atomic_json(path / "Contents/Resources/p04-owner.json", marker)
    return dict(CFBundleIdentifier=identifier, CFBundleExecutable=executable, CFBundleName=executable,
                CFBundleDisplayName="Weft P04 Gate", CFBundleVersion="1", CFBundleShortVersionString="0.1",
                CFBundlePackageType="APPL" if identifier == APP_ID else "XPC!", LSMinimumSystemVersion="27.0")


def app_owned(run, path):
    if path.is_symlink() or path.resolve() != path:
        raise RuntimeError("Refusing indirect application")
    marker = load_json(path / "Contents/Resources/p04-owner.json")
    with (path / "Contents/Info.plist").open("rb") as source:
        info = plistlib.load(source)
    if marker != run.marker or info["CFBundleIdentifier"] != APP_ID:
        raise RuntimeError("Application marker or identifier mismatch")


def check_signing(args):
    # No Run is opened and no evidence is written, even when preflight fails.
    print(json.dumps(signing.summary(signing.prepare(args)), indent=2))


def build(args):
    run = Run()
    if platform.system() != "Darwin" or int(platform.mac_ver()[0].split(".")[0]) != 27:
        raise RuntimeError("This gate targets the macOS 27 Handler SDK only")
    if run.app.exists() or run.mounts() or (run.state / "ready.json").exists():
        raise RuntimeError("Stop and uninstall the owned run before rebuilding")
    # Validate both profiles and the existing private-key identity before deleting
    # a build bundle, invoking a compiler, or touching a signing key.
    profiles = signing.prepare(args)
    if shutil.disk_usage(run.build).free < 2 * 1024 ** 3:
        raise RuntimeError("Less than 2 GiB free; defer the build to the main queue")
    if run.built_app.exists():
        app_owned(run, run.built_app)
        shutil.rmtree(run.built_app)
    before = provenance()
    target = Path(args.target_dir).expanduser().resolve() if args.target_dir else ARTIFACTS / "cargo-target"
    environment = dict(os.environ, CARGO_BUILD_JOBS="2", CARGO_INCREMENTAL="0", CARGO_TARGET_DIR=str(target))
    command(["cargo", "build", "--locked", "--manifest-path", ROOT / "Cargo.toml", "-j", "2"],
            cwd=ROOT, env=environment, timeout=900)
    shutil.copy2(target / "debug/weft-p04-fskit-gate", run.binary)
    info = bundle(run.built_app, APP_ID, "WeftP04Host", run.marker)
    info["LSApplicationCategoryType"] = "public.app-category.utilities"
    plist(run.built_app / "Contents/Info.plist", info)
    extension = run.built_app / EXT
    info = bundle(extension, EXT_ID, "WeftP04Gate", run.marker)
    info["NSAppTransportSecurity"] = {"NSAllowsLocalNetworking": True, "NSAllowsArbitraryLoads": True}
    info["EXAppExtensionAttributes"] = dict(
        EXExtensionPointIdentifier="com.apple.fskit.fsmodule", FSFileSystemType="weftp04", FSShortName="weftp04",
        FSSupportedSchemes=["weftp04"], FSSupportsGenericURLResources=True,
        FSSupportsBlockResources=False, FSSupportsPathURLs=False, FSSupportsServerURLs=False,
        FSRequiresSecurityScopedPathURLResources=False, FSMediaTypes={},
        FSActivateOptionSyntax={"shortOptions": "g:m:o:u:"},
        FSPersonalities={"WeftP04Gate": {"FSName": "weftp04", "FSfileObjectsAreCaseSensitive": True}})
    plist(extension / "Contents/Info.plist", info)
    sdk = command(["xcrun", "--sdk", "macosx", "--show-sdk-path"]).strip()
    shared = ["xcrun", "swiftc", "-parse-as-library", "-j", "2", "-swift-version", "5", "-sdk", sdk,
              "-target", f"{platform.machine()}-apple-macos27.0", "-module-cache-path", run.build / "module-cache"]
    command(shared + [ROOT / "apple/Host.swift", "-o", run.built_app / "Contents/MacOS/WeftP04Host"], timeout=180)
    # Xcode's ExtensionKit product inherits _NSExtensionMain as its linker entry.
    # It initializes ExtensionMain launch arguments before the Swift @main body;
    # entering that body directly traps in _EXRunningExtension._shared on macOS 27.
    # Keep the user main dynamically visible, matching Xcode's -rdynamic linkage.
    command(shared + ["-application-extension", "-framework", "FSKit", "-framework", "ExtensionFoundation",
                      "-Xlinker", "-e", "-Xlinker", "_NSExtensionMain", "-Xlinker", "-export_dynamic",
                      ROOT / "apple/Client.swift", ROOT / "apple/Volume.swift", ROOT / "apple/Extension.swift",
                      "-o", extension / "Contents/MacOS/WeftP04Gate"], timeout=180)
    for path, identifier in ((extension, EXT_ID), (run.built_app, APP_ID)):
        profiles[identifier].embed(path)
        entitlements = signing.entitlements(identifier, args.team)
        ent = run.build / (identifier + ".entitlements")
        plist(ent, entitlements)
        command(["codesign", "--force", "--sign", signing.IDENTITY, "--options", "runtime",
                 "--entitlements", ent, path], timeout=60)
    command(["codesign", "--verify", "--deep", "--strict", run.built_app])
    after = provenance()
    if before["sources"] != after["sources"]:
        raise RuntimeError("Sources changed during build; artifacts are not eligible for validation")
    after.update(binary_sha256=digest(run.binary), extension_sha256=digest(extension / "Contents/MacOS/WeftP04Gate"),
                 app_sha256=digest(run.built_app / "Contents/MacOS/WeftP04Host"), cargo_target=str(target),
                 signing=signing.summary(profiles))
    signing.verify_embedded(run.built_app, after)
    atomic_json(run.evidence / "build.json", after)
    print(json.dumps({"built": True, "installed": False, "evidence": str(run.evidence / "build.json")}))


def install(_):
    run = Run()
    app_owned(run, run.built_app)
    signing.verify_embedded(run.built_app, load_json(run.evidence / "build.json"))
    if run.app.exists():
        raise RuntimeError("Install path already exists; no overwrite is permitted")
    registered = subprocess.run(["pluginkit", "-m", "-A", "-D", "-v", "-i", EXT_ID], text=True, capture_output=True, timeout=20)
    if ".appex" in registered.stdout:
        raise RuntimeError("An extension with this experiment ID is already registered; inspect it first")
    command(["codesign", "--verify", "--deep", "--strict", run.built_app])
    receipt = dict(run=run.run, app=str(run.app), installed=False,
                   containers_before={identifier: (Path.home() / "Library/Containers" / identifier).exists() for identifier in (APP_ID, EXT_ID)})
    atomic_json(run.evidence / "install.json", receipt)
    command(["ditto", run.built_app, run.app], timeout=60)
    app_owned(run, run.app)
    command([LSREGISTER, "-f", run.app])
    command(["pluginkit", "-a", run.app / EXT])
    receipt["installed"] = True
    atomic_json(run.evidence / "install.json", receipt)
    print("已安装本轮独立 App；主 agent 需在系统设置中启用 Weft P04 Gate 文件系统扩展，再执行 start / mount。")


def process_identity(run, pid):
    actual = command(["ps", "-p", pid, "-o", "command="]).strip()
    if actual != f"{run.binary} {run.state}":
        raise RuntimeError("PID is not the exact owned backend; refusing to signal")
    return command(["ps", "-p", pid, "-o", "lstart="]).strip()


def backend_launch(run):
    value = load_json(run.evidence / "backend-launch.json")
    if value["run"] != run.run:
        raise RuntimeError("Backend launch marker belongs to another run")
    return value


def pid_live(pid):
    if not isinstance(pid, int) or isinstance(pid, bool) or pid <= 0:
        raise RuntimeError("Invalid backend PID")
    result = subprocess.run(["ps", "-p", str(pid), "-o", "stat="], capture_output=True, text=True, timeout=5)
    if result.returncode == 1 and not result.stdout.strip() and not result.stderr.strip():
        return False
    if result.returncode != 0 or not result.stdout.strip():
        raise RuntimeError("Cannot establish whether the backend process is stopped")
    return not result.stdout.strip().startswith("Z")


def stopped_launch(run, launch, reason, **details):
    proof = dict(launch, state="stopped", reason=reason, **details)
    atomic_json(run.evidence / "backend-launch.json", proof)
    return dict(stopped=True, reason=reason, pid=proof.get("pid"))


def start(_):
    run = Run()
    receipt_path = run.evidence / "backend.json"
    if receipt_path.exists() and pid_live(load_json(receipt_path)["pid"]):
        raise RuntimeError("Recorded backend PID still exists; inspect or stop it first")
    # This does not stop a live recorded process: admission above rejects it.
    # Missing/uncertain ownership also prevents another launch into the same state.
    stop_backend(run)
    if receipt_path.exists():
        # The preceding check proved the previous launch stopped. Do not leave its
        # receipt looking like the next child if that child's receipt write fails.
        receipt_path.unlink()
    proof = load_json(run.evidence / "build.json")
    if digest(run.binary) != proof["binary_sha256"]:
        raise RuntimeError("Backend artifact changed after build")
    ready_path = run.state / "ready.json"
    if ready_path.exists():
        if load_json(ready_path)["run"] != run.run:
            raise RuntimeError("Foreign ready marker")
        ready_path.unlink()
    launch = dict(run=run.run, launch_id=uuid.uuid4().hex, state="starting")
    # Persist uncertainty BEFORE spawning. If this write fails, no child exists.
    # A missing process receipt after an interrupted spawn is never proof of exit.
    atomic_json(run.evidence / "backend-launch.json", launch)
    proc = None
    spawn_attempted = False
    try:
        with (run.evidence / "backend.log").open("w") as out:
            spawn_attempted = True
            proc = subprocess.Popen([str(run.binary), str(run.state)], stdout=out, stderr=out, start_new_session=True)
        receipt = dict(pid=proc.pid, started=process_identity(run, proc.pid), binary=str(run.binary),
                       state=str(run.state), run=run.run, launch_id=launch["launch_id"])
        atomic_json(receipt_path, receipt)
        deadline = time.monotonic() + 10
        while time.monotonic() < deadline:
            if proc.poll() is not None:
                raise RuntimeError("Backend exited; inspect this run's backend.log")
            try:
                ready = run.ready()
                available = ready["pid"] == proc.pid and run.call("hello")["run"] == run.run
            except (OSError, ValueError):
                available = False
            if available:
                config = run.config()
                config["port"] = ready["port"]
                atomic_json(run.state / "config.json", config)
                atomic_json(run.evidence / "backend-launch.json", dict(launch, state="running", pid=proc.pid))
                print(json.dumps({"started": True, "pid": proc.pid, "port": ready["port"]}))
                return
            time.sleep(0.1)
        raise RuntimeError("Backend readiness timed out")
    except BaseException as failure:
        # Keep direct Popen ownership until ALL startup persistence has succeeded.
        # poll/kill/wait act on our own child; no lost receipt or PID lookup is needed.
        if proc is not None:
            try:
                if proc.poll() is None:
                    proc.kill()
                code = proc.wait(timeout=10)
                stopped_launch(run, launch, "owned_child_reaped", pid=proc.pid, returncode=code)
            except BaseException as stop_error:
                raise RuntimeError("Startup failed and child stop evidence is uncertain; preserve all resources") from stop_error
        elif not spawn_attempted:
            stopped_launch(run, launch, "not_spawned")
        else:
            raise RuntimeError("Spawn did not return a child handle; ownership is uncertain; preserve all resources") from failure
        raise


def stop_backend(run, abrupt=False):
    launch = backend_launch(run)
    receipt_path = run.evidence / "backend.json"
    if not receipt_path.exists():
        if launch["state"] == "not_started" and not any((run.state / p).exists() for p in ("ready.json", "backend.lock")):
            return dict(stopped=True, reason="not_started", pid=None)
        if launch["state"] == "stopped" and launch.get("reason") in ("owned_child_reaped", "not_spawned", "recorded_pid_stopped"):
            return dict(stopped=True, reason=launch["reason"], pid=launch.get("pid"))
        raise RuntimeError("Missing backend receipt without proven child exit; preserving resources")
    receipt = load_json(receipt_path)
    pid = receipt["pid"]
    if (receipt["run"] != run.run or receipt["launch_id"] != launch.get("launch_id")
            or receipt["binary"] != str(run.binary) or receipt["state"] != str(run.state)):
        raise RuntimeError("Backend receipt does not match this launch")
    if not pid_live(pid):
        return stopped_launch(run, launch, "recorded_pid_stopped", pid=pid)
    if process_identity(run, pid) != receipt["started"]:
        raise RuntimeError("Backend ownership or process start time changed")
    if abrupt:
        os.kill(pid, signal.SIGKILL)
    else:
        if run.ready()["pid"] != pid:
            raise RuntimeError("Ready endpoint does not belong to the recorded backend")
        run.call("shutdown")
    for _ in range(60):
        if not pid_live(pid):
            return stopped_launch(run, launch, "recorded_pid_stopped", pid=pid)
        time.sleep(0.1)
    raise RuntimeError("Owned backend did not exit; preserving resources")


def mount(_):
    run = Run()
    app_owned(run, run.app)
    proof = load_json(run.evidence / "build.json")
    signing.verify_embedded(run.app, proof)
    if digest(run.app / EXT / "Contents/MacOS/WeftP04Gate") != proof["extension_sha256"]:
        raise RuntimeError("Installed extension does not match the recorded build")
    if run.mounts():
        raise RuntimeError("Mountpoint already occupied")
    run.owned(run.mount)
    ready, config = run.ready(), run.config()
    token = config["callback_token"]
    resource = f"weftp04://127.0.0.1:{ready['port']}/?run={run.run}&token={token}"
    # Do not print the command: the mounted resource contains a per-run token.
    process = subprocess.run(["/sbin/mount", "-F", "-t", "weftp04", resource, str(run.mount)],
                             capture_output=True, text=True, timeout=30)
    proof = dict(returncode=process.returncode, stdout=process.stdout.replace(token, "<token>"),
                 stderr=process.stderr.replace(token, "<token>"),
                 mounts=[line.replace(token, "<token>") for line in run.mounts()])
    atomic_json(run.evidence / "mount.json", proof)
    if process.returncode:
        raise RuntimeError(f"FSKit mount failed; see {run.evidence / 'mount.json'}")
    run.require_mount()
    print(json.dumps({"mounted": True, "path": str(run.mount)}))


def unmount(run):
    if run.mounts():
        # A stopped backend is allowed for cleanup, but a foreign mount is not.
        if not all(line.startswith("weftp04://127.0.0.1:") and f"run={run.run}" in line for line in run.mounts()):
            raise RuntimeError("Foreign mount at owned path; refusing unmount")
        command(["/sbin/umount", run.mount], timeout=30)
    if run.mounts():
        raise RuntimeError("Owned mount remains; preserving all resources")
    run.owned(run.mount)


def remount(_):
    run = Run()
    unmount(run)
    mount(None)


def crash_restart(_):
    run = Run()
    run.require_mount()
    before = run.ready()
    stop_backend(run, abrupt=True)
    start(None)
    if run.ready()["port"] != before["port"] or run.ready()["pid"] == before["pid"]:
        raise RuntimeError("Restart did not retain the endpoint with a new process")
    atomic_json(run.evidence / "crash-restart.json", dict(old_pid=before["pid"], new_pid=run.ready()["pid"],
                                                        sigkill=True, mounted_during_crash=True, power_loss_tested=False))


CASES = ["publication", "save", "replace", "namespace", "links-names-pagination", "range", "conflict", "commit-failure", "rename-race"]


def test(_):
    run = Run()
    run.require_mount()
    if source_hashes() != load_json(run.evidence / "build.json")["sources"]:
        raise RuntimeError("Fixture sources changed after build; queue a fresh build/run")
    report_path = run.evidence / "validation.json"
    if report_path.exists():
        raise RuntimeError("Validation already attempted; preserve evidence and use a new owned run")
    report = dict(run=run.run, started_at_utc=datetime.now(timezone.utc).isoformat(),
                  cases=[], bounded_suite_passed=False, full_P04_accepted=False,
                  build=load_json(run.evidence / "build.json"), limitations=[
                      "No production graph directory occurrences or conflict suffix projection",
                      "No Finder/TextEdit/IINA/QuickTime UI run, NAS, random block cache, or power loss",
                      "No extension kill, lost extension/backend callback reply, or uncertain post-rename fsync fault",
                      "Single loopback backend; bounded JSON snapshot store is not production Weft storage"])
    atomic_json(report_path, report)

    def case(name, expected=0):
        started = time.monotonic()
        try:
            result = subprocess.run([sys.executable, "-B", str(ROOT / "scripts/validation.py"), name],
                                    capture_output=True, text=True, timeout=45)
            item = dict(name=name, passed=result.returncode == expected, returncode=result.returncode,
                        stdout=result.stdout[-16384:], stderr=result.stderr[-16384:])
        except subprocess.TimeoutExpired:
            item = dict(name=name, passed=False, error="45 second deadline; child killed; inspect owned mount/backend")
        item["elapsed_ms"] = round((time.monotonic() - started) * 1000, 3)
        report["cases"].append(item)
        atomic_json(report_path, report)
        if not item["passed"]:
            raise RuntimeError(f"Mounted case {name} failed; evidence: {report_path}")

    for name in CASES:
        case(name)
    case("interrupt-publisher", expected=77)
    crash_restart(None)
    case("after-crash")
    remount(None)
    case("replay")
    report["bounded_suite_passed"] = True
    report["finished_at_utc"] = datetime.now(timezone.utc).isoformat()
    report["status"] = run.call("status")
    atomic_json(report_path, report)
    print(json.dumps({"bounded_suite_passed": True, "full_P04_accepted": False, "evidence": str(report_path)}))


def cleanup(_):
    run = Run()
    unmount(run)
    backend_proof = stop_backend(run)
    if backend_proof.get("stopped") is not True:
        raise RuntimeError("Backend exit is not proven; preserving resources")
    mounts = command(["/sbin/mount"]).splitlines()
    if any(f" on {run.base}/" in line or f" on {run.base} (" in line for line in mounts):
        raise RuntimeError("A nested mount remains under this run; refusing recursive cleanup")
    for app in (run.app, run.built_app):
        if app.exists():
            app_owned(run, app)
            registration = subprocess.run(["pluginkit", "-m", "-A", "-D", "-v", "-i", EXT_ID],
                                          capture_output=True, text=True, timeout=20)
            if str(app / EXT) in registration.stdout:
                command(["pluginkit", "-r", app / EXT])
            removed = subprocess.run([str(LSREGISTER), "-u", str(app)], capture_output=True, text=True, timeout=20)
            if removed.returncode and "-10814" not in removed.stdout + removed.stderr:
                raise RuntimeError("Owned application could not be unregistered")
            shutil.rmtree(app)
    for path in (run.state, run.mount, run.build):
        run.owned(path)
        shutil.rmtree(path)
    # Container directories were created by macOS, without our marker. They are
    # reported and preserved, never recursively removed on inferred ownership.
    containers = [str(Path.home() / "Library/Containers" / name) for name in (APP_ID, EXT_ID)
                  if (Path.home() / "Library/Containers" / name).exists()]
    atomic_json(run.evidence / "cleanup.json", dict(run=run.run, app_absent=not run.app.exists(),
                mount_absent=not run.mount.exists(), backend_stopped=backend_proof["stopped"],
                backend_stop_proof=backend_proof, state_absent=not run.state.exists(),
                preserved_unmarked_containers=containers, shared_cargo_cache_preserved=True))
    (ARTIFACTS / "current.json").unlink()
    print(json.dumps({"cleaned": True, "evidence_preserved": str(run.evidence), "containers_preserved": containers}))


def parser():
    p = argparse.ArgumentParser(description="独立 FSKit 平台实验；实际命令仅由主 agent 串行执行。")
    sub = p.add_subparsers(dest="command", required=True)
    for name, help_text in [("init", "新建独立运行目录与资源标记"), ("install", "注册独立签名 App"),
                           ("start", "启动本轮后端"), ("mount", "挂载本轮 FSKit 资源"),
                           ("test", "运行有界真实 syscall 验证及强停/重挂载恢复"),
                           ("remount", "正常卸载后重新挂载"), ("crash-restart", "仅强停标记的后端并重开"),
                           ("cleanup", "仅清理本轮标记资源，保留证据与未标记容器")]:
        sub.add_parser(name, help=help_text)
    for name, help_text in [("check-signing", "只读校验独立 ID 的两份 Mac 开发 profile，不写运行证据"),
                            ("build", "主队列构建 Rust 与 macOS 27 扩展，嵌入 profile 并签名")]:
        signing_parser = sub.add_parser(name, help=help_text)
        signing_parser.add_argument("--identity", required=True, help="固定已有 Apple Development 证书 SHA-1；不自动创建")
        signing_parser.add_argument("--team", required=True, help="固定 Team ID 988X5R3XCJ")
        signing_parser.add_argument("--host-profile", required=True, help="本轮独立 host ID 的 Mac App Development profile")
        signing_parser.add_argument("--extension-profile", required=True, help="本轮独立 extension ID、含 FSKit 授权的 Mac App Development profile")
        if name == "build":
            signing_parser.add_argument("--target-dir", help="主 agent 分配的 Cargo 缓存目录")
    return p


def main():
    args = parser().parse_args()
    actions = {"init": initialize, "check-signing": check_signing, "build": build, "install": install, "start": start, "mount": mount,
               "test": test, "remount": remount, "crash-restart": crash_restart, "cleanup": cleanup}
    try:
        actions[args.command](args)
    except Exception as error:
        # Record the exact failing step without URL credentials or command arguments.
        detail = str(error)
        if args.command != "check-signing":
            try:
                run = Run()
                for key in ("control_token", "callback_token"):
                    detail = detail.replace(run.config()[key], "<token>")
                atomic_json(run.evidence / f"blocked-{args.command}.json", dict(step=args.command, error=detail, accepted=False))
            except Exception:
                pass
        print(f"FSKit experiment {args.command} 失败：{detail}", file=sys.stderr)
        return 1
    return 0


if __name__ == "__main__":
    sys.exit(main())
