"""Deterministic tests for per-manifest Cargo target isolation in FSKit builds."""
from __future__ import annotations

import argparse
import hashlib
import json
from pathlib import Path
import tempfile
import unittest
from unittest.mock import patch

import build
import common


class IsolatedTargetTests(unittest.TestCase):
    def _make_fake_repo(self, root: Path) -> tuple[Path, Path]:
        (root / ".git").mkdir(parents=True)
        (root / "Cargo.toml").write_text('[workspace]\nmembers = ["crates/weft-mount-bridge"]\nexclude = ["tools/weft-bindgen"]\n')
        bridge_ws = root
        gen_ws = root / "tools/weft-bindgen"
        gen_ws.mkdir(parents=True)
        (gen_ws / "Cargo.toml").write_text('[workspace]\n[package]\nname = "weft-bindgen"\nversion = "0.1.0"\n')
        return bridge_ws.resolve(), gen_ws.resolve()

    def _fake_locate_project(self, argv, *, cwd=None, env=None, timeout=None):
        manifest = Path(argv[argv.index("--manifest-path") + 1]).resolve()
        return str(manifest)

    def test_allocates_distinct_workspace_owned_targets_for_bridge_and_generator(self):
        with tempfile.TemporaryDirectory(prefix="weft-fskit-iso-") as tmp:
            base = Path(tmp).resolve()
            repo = base / "weft"
            bridge_ws, gen_ws = self._make_fake_repo(repo)
            external = base / "external-target"
            external.mkdir()
            other_repo = base / "other-repo"
            (other_repo / ".git").mkdir(parents=True)
            (other_repo / "target").mkdir()
            escape_link = repo / "escape-link"
            escape_link.symlink_to(other_repo / "target", target_is_directory=True)

            with patch.object(build, "command", side_effect=self._fake_locate_project):
                # 1. Requested target inside root workspace (e.g. weft/.artifacts/stage/target).
                in_root = repo / ".artifacts/stage/target"
                in_root.mkdir(parents=True)
                b_target = build.isolated_target_dir(bridge_ws, in_root, "bridge")
                g_target = build.isolated_target_dir(gen_ws, in_root, "generator")
                self.assertEqual(b_target, in_root / "fskit-bridge")
                self.assertEqual(g_target, gen_ws / "target/fskit-generator")
                self.assertTrue(b_target.is_relative_to(bridge_ws))
                self.assertTrue(g_target.is_relative_to(gen_ws))
                self.assertNotEqual(b_target, g_target)

                # 2. Requested target outside root workspace falls back to each manifest's own target/.
                self.assertEqual(build.isolated_target_dir(bridge_ws, external, "bridge"), bridge_ws / "target/fskit-bridge")
                self.assertEqual(build.isolated_target_dir(gen_ws, external, "generator"), gen_ws / "target/fskit-generator")

                # 3. Symlink escaping to another git checkout is never used for either manifest.
                self.assertEqual(build.isolated_target_dir(bridge_ws, escape_link, "bridge"), bridge_ws / "target/fskit-bridge")
                self.assertEqual(build.isolated_target_dir(gen_ws, escape_link, "generator"), gen_ws / "target/fskit-generator")

                # 4. Requested target inside generator workspace is accepted for generator only, rejected for bridge.
                in_gen = gen_ws / "target/shared"
                in_gen.mkdir(parents=True)
                self.assertEqual(build.isolated_target_dir(gen_ws, in_gen, "generator"), in_gen / "fskit-generator")
                self.assertEqual(build.isolated_target_dir(bridge_ws, in_gen, "bridge"), bridge_ws / "target/fskit-bridge")

                # 5. Pre-existing escaping symlink at <ws>/target fails closed.
                (gen_ws / "target").rename(gen_ws / "target-old")
                (gen_ws / "target").symlink_to(other_repo / "target", target_is_directory=True)
                with self.assertRaisesRegex(RuntimeError, "must not be a symlink"):
                    build.isolated_target_dir(gen_ws, in_root, "generator")

    def test_accepts_verified_external_build_root_per_cargo_workspace(self):
        with tempfile.TemporaryDirectory(prefix="weft-fskit-ext-") as tmp:
            base = Path(tmp).resolve()
            repo = base / "weft"
            bridge_ws, gen_ws = self._make_fake_repo(repo)
            build_base = base / "weft-build"
            build_base.mkdir(mode=0o700)
            bridge_root = build_base / "task-w" / "weft"
            bridge_root.mkdir(parents=True, mode=0o700)
            (bridge_root / "CACHEDIR.TAG").write_text("Signature: 8a477f597d28d172789f06886806bc55\n")
            (bridge_root / ".build-root.lock").touch(mode=0o600)
            (bridge_root / "owner.json").write_text(json.dumps({
                "schema": "weft-build-root-v1",
                "task": "task-w",
                "task_dir": "task-w",
                "workspace_root": str(bridge_ws),
            }))
            env = {"WEFT_BUILD_ROOT_BASE": str(build_base), "WEFT_TASK_ID": "task-w"}
            with patch.object(build, "command", side_effect=self._fake_locate_project):
                b_target = build.isolated_target_dir(bridge_ws, bridge_root, "bridge", env=env)
                g_target = build.isolated_target_dir(gen_ws, bridge_root, "generator", env=env)
                self.assertEqual(b_target, bridge_root / "fskit-bridge")
                # Generator is a distinct Cargo workspace so it must NOT share bridge's external build root.
                self.assertEqual(g_target, gen_ws / "target/fskit-generator")
                prepared = build._prepare_cargo_target(b_target, bridge_ws, env)
                self.assertEqual(prepared, b_target)
                with patch.object(build, "ROOT", bridge_ws):
                    mod_cache = build._prepare_module_cache(b_target, env)
                    self.assertEqual(mod_cache, b_target / "fskit-module-cache")
                # Removing CACHEDIR.TAG invalidates the external build root immediately.
                (bridge_root / "CACHEDIR.TAG").unlink()
                self.assertFalse(build.is_workspace_owned(bridge_root, bridge_ws, env=env))

    def test_manifest_env_scrubs_cross_workspace_and_consumer_overrides(self):
        with tempfile.TemporaryDirectory(prefix="weft-fskit-env-") as tmp:
            target = (Path(tmp) / "isolated").resolve()
            polluted = {
                "PATH": "/usr/bin",
                "CARGO_TARGET_DIR": "/other/target",
                "CARGO_BUILD_TARGET_DIR": "/other/build-target",
                "CARGO_BUILD_BUILD_DIR": "/other/build-dir",
                "WEFT_CARGO_CONSUMER_ROOT": "/other/consumer",
                "WEFT_CARGO_CONSUMER_TARGET": "/other/consumer/target",
            }
            env = build.manifest_env(polluted, target)
            self.assertEqual(env["CARGO_TARGET_DIR"], str(target))
            self.assertEqual(env["CARGO_BUILD_BUILD_DIR"], str(target))
            self.assertNotIn("CARGO_BUILD_TARGET_DIR", env)
            self.assertNotIn("WEFT_CARGO_CONSUMER_ROOT", env)
            self.assertNotIn("WEFT_CARGO_CONSUMER_TARGET", env)

    def test_bindings_consumes_exact_isolated_cargo_artifacts_and_rejects_escape(self):
        with tempfile.TemporaryDirectory(prefix="weft-fskit-bind-") as tmp:
            root = Path(tmp).resolve()
            artifacts = root / ".artifacts"
            artifacts.mkdir()
            gen_target = root / "tools/weft-bindgen/target/fskit-generator"
            bridge_target = root / ".artifacts/stage/target/fskit-bridge"
            gen_bin = gen_target / "debug/weft-bindgen"
            staticlib = bridge_target / "release/libweft_mount_bridge.a"
            for path, payload in ((gen_bin, b"gen-bin"), (staticlib, b"static-bytes")):
                path.parent.mkdir(parents=True, exist_ok=True)
                path.write_bytes(payload)

            fake_bridge = root / "crates/weft-mount-bridge/Cargo.toml"
            fake_gen = root / "tools/weft-bindgen/Cargo.toml"
            for manifest in (fake_bridge, fake_gen):
                manifest.parent.mkdir(parents=True, exist_ok=True)
                manifest.write_text("[package]\nname = 'stub'\n")

            output_dir = artifacts / "out-bindings"
            recorded_calls = []

            def fake_command(argv, *, cwd=None, env=None, timeout=None):
                recorded_calls.append((list(map(str, argv)), Path(cwd) if cwd else None, dict(env or {})))
                if argv[:2] == ["cargo", "build"] and str(fake_gen) in map(str, argv):
                    return json.dumps({
                        "reason": "compiler-artifact",
                        "manifest_path": str(fake_gen),
                        "target": {"name": "weft-bindgen", "kind": ["bin"]},
                        "executable": str(gen_bin),
                        "filenames": [str(gen_bin)],
                    })
                if argv[:2] == ["cargo", "build"] and str(fake_bridge) in map(str, argv):
                    return json.dumps({
                        "reason": "compiler-artifact",
                        "manifest_path": str(fake_bridge),
                        "target": {"name": "weft_mount_bridge", "kind": ["lib", "staticlib"]},
                        "executable": None,
                        "filenames": [str(staticlib)],
                    })
                if str(argv[0]) == str(gen_bin):
                    out_dir = Path(argv[argv.index("--out-dir") + 1])
                    for suffix in (".swift", "FFI.h", "FFI.modulemap"):
                        (out_dir / (common.MODULE + suffix)).write_text(f"// {suffix}\n")
                    return ""
                raise AssertionError(f"unexpected command: {argv}")

            fake_sources = (
                {"revision": "a" * 40, "status": "", "uniffi_gitlink": "b" * 40, "inputs": {},
                 "generator_manifest": str(fake_gen), "cargo_target": str(bridge_target),
                 "cargo_targets": {"bridge": str(bridge_target), "generator": str(gen_target)}},
                {"bridge": bridge_target, "generator": gen_target},
            )
            args = argparse.Namespace(output=str(output_dir))
            with patch.object(common, "ROOT", root), \
                 patch.object(build, "ROOT", root), \
                 patch.object(build, "BRIDGE", fake_bridge), \
                 patch.object(build, "GENERATOR", fake_gen), \
                 patch.object(build, "sources", return_value=fake_sources), \
                 patch.object(build, "command", side_effect=fake_command):
                build.bindings(args, {"PATH": "/usr/bin", "CARGO_BUILD_JOBS": "2"}, artifacts / "stage/target")

            self.assertEqual(len(recorded_calls), 3)
            gen_argv, gen_cwd, gen_env = recorded_calls[0]
            br_argv, br_cwd, br_env = recorded_calls[1]
            run_argv, _, _ = recorded_calls[2]
            self.assertEqual(gen_cwd, fake_gen.parent)
            self.assertEqual(br_cwd, root)
            self.assertEqual(gen_env["CARGO_TARGET_DIR"], str(gen_target))
            self.assertEqual(gen_env["CARGO_BUILD_BUILD_DIR"], str(gen_target))
            self.assertEqual(br_env["CARGO_TARGET_DIR"], str(bridge_target))
            self.assertEqual(br_env["CARGO_BUILD_BUILD_DIR"], str(bridge_target))
            self.assertIn("--message-format=json-render-diagnostics", gen_argv)
            self.assertIn("--message-format=json-render-diagnostics", br_argv)
            self.assertEqual(run_argv[0], str(gen_bin))
            self.assertEqual(run_argv[run_argv.index("--library") + 1], str(output_dir / staticlib.name))
            self.assertEqual((output_dir / "libweft_mount_bridge.a").read_bytes(), b"static-bytes")
            receipt = json.loads((output_dir / "bindings.json").read_text())
            self.assertEqual(receipt["static_library_sha256"], hashlib.sha256(b"static-bytes").hexdigest())
            self.assertEqual(receipt["metadata_library_sha256"], receipt["static_library_sha256"])
            self.assertEqual(receipt["cargo_targets"], {"bridge": str(bridge_target), "generator": str(gen_target)})

            # Artifact reported outside its isolated target directory must fail closed.
            outside = root / "outside/weft-bindgen"
            outside.parent.mkdir(parents=True)
            outside.write_bytes(b"escaped")
            bad_json = json.dumps({
                "reason": "compiler-artifact",
                "manifest_path": str(fake_gen),
                "target": {"name": "weft-bindgen", "kind": ["bin"]},
                "executable": str(outside),
                "filenames": [str(outside)],
            })
            with self.assertRaisesRegex(RuntimeError, "escaped isolated target"):
                build._parse_cargo_artifacts(bad_json, fake_gen, "weft-bindgen", gen_target)

    def test_bundle_uses_isolated_bridge_module_cache_and_bindings_artifacts(self):
        with tempfile.TemporaryDirectory(prefix="weft-fskit-bundle-") as tmp:
            root = Path(tmp).resolve()
            artifacts = root / ".artifacts"
            bindings_dir = artifacts / "bindings"
            bindings_dir.mkdir(parents=True)
            bridge_target = artifacts / "stage/target/fskit-bridge"
            gen_target = root / "tools/weft-bindgen/target/fskit-generator"
            for name, body in (
                (common.MODULE + ".swift", b"// swift\n"),
                (common.MODULE + "FFI.h", b"// h\n"),
                (common.MODULE + "FFI.modulemap", b"module WeftMountBridgeFFI {}\n"),
                ("libweft_mount_bridge.a", b"staticlib"),
            ):
                (bindings_dir / name).write_bytes(body)
            fake_sources = (
                {"revision": "a" * 40, "status": "", "uniffi_gitlink": "b" * 40, "inputs": {},
                 "generator_manifest": str(root / "tools/weft-bindgen/Cargo.toml"),
                 "cargo_target": str(bridge_target),
                 "cargo_targets": {"bridge": str(bridge_target), "generator": str(gen_target)}},
                {"bridge": bridge_target, "generator": gen_target},
            )
            common.write_json(bindings_dir / "bindings.json", {
                "sources": fake_sources[0],
                "artifacts": common.hashes(bindings_dir),
            })
            swift_calls = []

            def fake_command(argv, *, cwd=None, env=None, timeout=None):
                strs = list(map(str, argv))
                if strs[:2] == ["xcrun", "--sdk"] and "--show-sdk-path" in strs:
                    return "/FakeSDK"
                if strs[:2] == ["xcrun", "--sdk"] and "--show-sdk-version" in strs:
                    return "27.0"
                if strs[:2] == ["xcrun", "swiftc"] and "--version" in strs:
                    return "Apple Swift 6"
                if strs[:1] == ["xcodebuild"]:
                    return "Xcode 27"
                if strs[:2] == ["xcrun", "swiftc"]:
                    swift_calls.append(strs)
                    out = Path(strs[strs.index("-o") + 1])
                    out.parent.mkdir(parents=True, exist_ok=True)
                    out.write_bytes(b"compiled")
                    return ""
                raise AssertionError(f"unexpected command: {strs}")

            out_bundle = artifacts / "out-bundle"
            args = argparse.Namespace(
                bindings=str(bindings_dir),
                output=str(out_bundle),
                app_id=common.DEFAULT_IDENTITY.app_id,
                filesystem_type=common.DEFAULT_IDENTITY.filesystem_type,
                app_name=common.DEFAULT_IDENTITY.app_name,
                display_name=common.DEFAULT_IDENTITY.display_name,
            )
            with patch.object(common, "ROOT", root), \
                 patch.object(build, "ROOT", root), \
                 patch.object(build, "sources", return_value=fake_sources), \
                 patch.object(build, "command", side_effect=fake_command):
                build.bundle(args, {"PATH": "/usr/bin"}, artifacts / "stage/target")

            self.assertEqual(len(swift_calls), 3)
            expected_cache = str(bridge_target / "fskit-module-cache")
            for call in swift_calls:
                self.assertEqual(call[call.index("-module-cache-path") + 1], expected_cache)
            self.assertIn(str(bindings_dir / "libweft_mount_bridge.a"), swift_calls[2])
            self.assertTrue((out_bundle / "bundle.json").is_file())

    def test_rejects_symlinked_role_dir_and_profile_subdirs_before_cargo_or_swift(self):
        with tempfile.TemporaryDirectory(prefix="weft-fskit-sym-") as tmp:
            base = Path(tmp).resolve()
            repo = base / "weft"
            bridge_ws, gen_ws = self._make_fake_repo(repo)
            ordinary = repo / "target"
            ordinary.mkdir()
            cache_base = repo / ".artifacts/stage/target"
            cache_base.mkdir(parents=True)

            # Finding 2: role dir symlinked into checkout's ordinary Cargo target (still workspace-owned!) fails closed.
            (cache_base / "fskit-bridge").symlink_to(ordinary, target_is_directory=True)
            with patch.object(build, "command", side_effect=self._fake_locate_project):
                with self.assertRaisesRegex(RuntimeError, "symlink"):
                    build.isolated_target_dir(bridge_ws, cache_base, "bridge")
            (cache_base / "fskit-bridge").unlink()

            # Finding 1: symlinked Cargo profile/cache subdirs fail before invoking Cargo.
            bridge_target = cache_base / "fskit-bridge"
            bridge_target.mkdir()
            fake_bridge = repo / "crates/weft-mount-bridge/Cargo.toml"
            fake_bridge.parent.mkdir(parents=True, exist_ok=True)
            fake_bridge.write_text("[package]\nname='stub'\n")
            for rel in ("debug", "release", "deps", "build", "incremental", ".fingerprint",
                        "release/deps", "release/build", "debug/incremental", "debug/.fingerprint"):
                sub = bridge_target / rel
                sub.parent.mkdir(parents=True, exist_ok=True)
                target_dest = ordinary / rel.replace("/", "_")
                target_dest.mkdir(parents=True, exist_ok=True)
                sub.symlink_to(target_dest, target_is_directory=True)
                with self.subTest(subdir=rel), \
                     patch.object(build, "ROOT", repo), \
                     patch.object(build, "BRIDGE", fake_bridge), \
                     patch.object(build, "command") as cmd:
                    with self.assertRaisesRegex(RuntimeError, "symlink"):
                        build.build_bridge(bridge_target, {"PATH": "/usr/bin"})
                    cmd.assert_not_called()
                sub.unlink()

            # Finding 1: symlinked fskit-module-cache fails in bundle() before creating output or invoking swiftc.
            bindings_dir = repo / ".artifacts/bindings"
            bindings_dir.mkdir(parents=True)
            for name, body in (
                (common.MODULE + ".swift", b"// swift\n"),
                (common.MODULE + "FFI.h", b"// h\n"),
                (common.MODULE + "FFI.modulemap", b"module WeftMountBridgeFFI {}\n"),
                ("libweft_mount_bridge.a", b"staticlib"),
            ):
                (bindings_dir / name).write_bytes(body)
            gen_target = gen_ws / "target/fskit-generator"
            fake_sources = (
                {"revision": "a" * 40, "status": "", "uniffi_gitlink": "b" * 40, "inputs": {},
                 "generator_manifest": str(gen_ws / "Cargo.toml"),
                 "cargo_target": str(bridge_target),
                 "cargo_targets": {"bridge": str(bridge_target), "generator": str(gen_target)}},
                {"bridge": bridge_target, "generator": gen_target},
            )
            common.write_json(bindings_dir / "bindings.json", {
                "sources": fake_sources[0],
                "artifacts": common.hashes(bindings_dir),
            })
            (bridge_target / "fskit-module-cache").symlink_to(ordinary, target_is_directory=True)
            out_bundle = repo / ".artifacts/out-bundle"
            args = argparse.Namespace(
                bindings=str(bindings_dir), output=str(out_bundle),
                app_id=common.DEFAULT_IDENTITY.app_id, filesystem_type=common.DEFAULT_IDENTITY.filesystem_type,
                app_name=common.DEFAULT_IDENTITY.app_name, display_name=common.DEFAULT_IDENTITY.display_name,
            )
            with patch.object(common, "ROOT", repo), \
                 patch.object(build, "ROOT", repo), \
                 patch.object(build, "sources", return_value=fake_sources), \
                 patch.object(build, "command") as cmd:
                with self.assertRaisesRegex(RuntimeError, "symlink"):
                    build.bundle(args, {"PATH": "/usr/bin"}, cache_base)
                cmd.assert_not_called()
            self.assertFalse(out_bundle.exists())

    def test_rejects_immutable_cargo_checkouts_and_readonly_workspace_without_mkdir(self):
        with tempfile.TemporaryDirectory(prefix="weft-fskit-imm-") as tmp:
            base = Path(tmp).resolve()
            cargo_home = base / "cargo-home"
            external = base / "external"
            external.mkdir()
            env = {"PATH": "/usr/bin", "CARGO_HOME": str(cargo_home)}
            for sub in ("git/checkouts/weft-abc/rev123", "registry/src/index-1/weft-0.1.0"):
                with self.subTest(immutable=sub):
                    repo = cargo_home / sub
                    bridge_ws, gen_ws = self._make_fake_repo(repo)
                    with patch.object(build, "command") as cmd:
                        with self.assertRaisesRegex(RuntimeError, "immutable Cargo checkout"):
                            build.isolated_target_dir(gen_ws, external, "generator", env=env)
                        with patch.object(build, "GENERATOR", gen_ws / "Cargo.toml"):
                            with self.assertRaisesRegex(RuntimeError, "immutable Cargo checkout"):
                                build.build_generator(gen_ws / "target/fskit-generator", env)
                        cmd.assert_not_called()
                    self.assertFalse((gen_ws / "target").exists())
                    self.assertFalse((bridge_ws / "target").exists())

            # Read-only checkout fails closed before creating target/.
            ro_repo = base / "readonly-weft"
            _, ro_gen = self._make_fake_repo(ro_repo)
            ro_gen.chmod(0o500)
            try:
                with patch.object(build, "GENERATOR", ro_gen / "Cargo.toml"), \
                     patch.object(build, "command") as cmd:
                    with self.assertRaisesRegex(RuntimeError, "read-only"):
                        build.isolated_target_dir(ro_gen, external, "generator", env=env)
                    with self.assertRaisesRegex(RuntimeError, "read-only"):
                        build.build_generator(ro_gen / "target/fskit-generator", env)
                    cmd.assert_not_called()
                self.assertFalse((ro_gen / "target").exists())
            finally:
                ro_gen.chmod(0o700)

    def test_rejects_overlapping_output_and_cache_directories_before_creating_either(self):
        with tempfile.TemporaryDirectory(prefix="weft-fskit-disjoint-") as tmp:
            root = Path(tmp).resolve()
            artifacts = root / ".artifacts"
            artifacts.mkdir()
            bridge_target = artifacts / "run/target/fskit-bridge"
            gen_target = root / "tools/weft-bindgen/target/fskit-generator"
            fake_sources = (
                {"revision": "a" * 40, "status": "", "uniffi_gitlink": "b" * 40, "inputs": {},
                 "generator_manifest": str(root / "tools/weft-bindgen/Cargo.toml"),
                 "cargo_target": str(bridge_target),
                 "cargo_targets": {"bridge": str(bridge_target), "generator": str(gen_target)}},
                {"bridge": bridge_target, "generator": gen_target},
            )
            overlapping_outputs = (
                ("equals_bridge", bridge_target),
                ("contains_bridge", artifacts / "run"),
                ("inside_bridge", bridge_target / "nested"),
                ("inside_module_cache", bridge_target / "fskit-module-cache/nested"),
                ("inside_generator", gen_target / "nested"),
            )
            for label, bad_out in overlapping_outputs:
                with self.subTest(stage="bindings", case=label), \
                     patch.object(common, "ROOT", root), \
                     patch.object(build, "ROOT", root), \
                     patch.object(build, "sources", return_value=fake_sources), \
                     patch.object(build, "command") as cmd:
                    with self.assertRaisesRegex(RuntimeError, "must be disjoint"):
                        build.bindings(argparse.Namespace(output=str(bad_out)), {"PATH": "/usr/bin"}, artifacts / "run/target")
                    cmd.assert_not_called()
                self.assertFalse(bridge_target.exists())
                self.assertFalse(gen_target.exists())
                self.assertFalse(bad_out.exists())

            bindings_dir = artifacts / "valid-bindings"
            bindings_dir.mkdir()
            (bindings_dir / "libweft_mount_bridge.a").write_bytes(b"a")
            common.write_json(bindings_dir / "bindings.json", {
                "sources": fake_sources[0], "artifacts": common.hashes(bindings_dir),
            })
            for label, bad_out in overlapping_outputs:
                args = argparse.Namespace(
                    bindings=str(bindings_dir), output=str(bad_out),
                    app_id=common.DEFAULT_IDENTITY.app_id, filesystem_type=common.DEFAULT_IDENTITY.filesystem_type,
                    app_name=common.DEFAULT_IDENTITY.app_name, display_name=common.DEFAULT_IDENTITY.display_name,
                )
                with self.subTest(stage="bundle", case=label), \
                     patch.object(common, "ROOT", root), \
                     patch.object(build, "ROOT", root), \
                     patch.object(build, "sources", return_value=fake_sources), \
                     patch.object(build, "command") as cmd:
                    with self.assertRaisesRegex(RuntimeError, "must be disjoint"):
                        build.bundle(args, {"PATH": "/usr/bin"}, artifacts / "run/target")
                    cmd.assert_not_called()
                self.assertFalse((bridge_target / "fskit-module-cache").exists())
                self.assertFalse(bad_out.exists())

    def test_free_space_gate_runs_pre_build_only_and_survives_build_disk_consumption(self):
        with tempfile.TemporaryDirectory(prefix="weft-fskit-space-") as tmp:
            root = Path(tmp).resolve()
            artifacts = root / ".artifacts"
            artifacts.mkdir()
            gen_ws = root / "tools/weft-bindgen"
            fake_bridge = root / "crates/weft-mount-bridge/Cargo.toml"
            fake_gen = gen_ws / "Cargo.toml"
            for manifest in (fake_bridge, fake_gen):
                manifest.parent.mkdir(parents=True, exist_ok=True)
                manifest.write_text("[package]\nname='stub'\n")
            gen_target = gen_ws / "target/fskit-generator"
            bridge_target = artifacts / "stage/target/fskit-bridge"
            gen_bin = gen_target / "debug/weft-bindgen"
            staticlib = bridge_target / "release/libweft_mount_bridge.a"
            for path, payload in ((gen_bin, b"gen"), (staticlib, b"st")):
                path.parent.mkdir(parents=True, exist_ok=True)
                path.write_bytes(payload)

            fake_sources = (
                {"revision": "a" * 40, "status": "", "uniffi_gitlink": "b" * 40, "inputs": {},
                 "generator_manifest": str(fake_gen), "cargo_target": str(bridge_target),
                 "cargo_targets": {"bridge": str(bridge_target), "generator": str(gen_target)}},
                {"bridge": bridge_target, "generator": gen_target},
            )
            free_bytes = {"value": 31 * 1024**3}

            def fake_disk_usage(_path):
                return type("Usage", (), {"total": 100 * 1024**3, "used": 69 * 1024**3, "free": free_bytes["value"]})()

            def fake_command(argv, *, cwd=None, env=None, timeout=None):
                strs = list(map(str, argv))
                if strs[:2] == ["cargo", "build"] and str(fake_gen) in strs:
                    # Simulate 2 GiB consumed during compilation (31 GiB -> 29 GiB).
                    free_bytes["value"] = 29 * 1024**3
                    return json.dumps({"reason": "compiler-artifact", "manifest_path": str(fake_gen),
                                       "target": {"name": "weft-bindgen", "kind": ["bin"]},
                                       "executable": str(gen_bin), "filenames": [str(gen_bin)]})
                if strs[:2] == ["cargo", "build"] and str(fake_bridge) in strs:
                    return json.dumps({"reason": "compiler-artifact", "manifest_path": str(fake_bridge),
                                       "target": {"name": "weft_mount_bridge", "kind": ["lib", "staticlib"]},
                                       "executable": None, "filenames": [str(staticlib)]})
                if strs[0] == str(gen_bin):
                    out_dir = Path(strs[strs.index("--out-dir") + 1])
                    for suffix in (".swift", "FFI.h", "FFI.modulemap"):
                        (out_dir / (common.MODULE + suffix)).write_text(f"// {suffix}\n")
                    return ""
                raise AssertionError(strs)

            # 1. Starting at 31 GiB and dropping to 29 GiB during compilation must succeed.
            out_ok = artifacts / "out-ok"
            with patch.object(common, "ROOT", root), \
                 patch.object(build, "ROOT", root), \
                 patch.object(build, "BRIDGE", fake_bridge), \
                 patch.object(build, "GENERATOR", fake_gen), \
                 patch.object(build, "sources", return_value=fake_sources), \
                 patch.object(build.shutil, "disk_usage", side_effect=fake_disk_usage), \
                 patch.object(build, "command", side_effect=fake_command):
                build.bindings(argparse.Namespace(output=str(out_ok)), {"PATH": "/usr/bin"}, artifacts / "stage/target")
            self.assertTrue((out_ok / "bindings.json").is_file())
            self.assertEqual(free_bytes["value"], 29 * 1024**3)

            # 2. Real sources() provenance recheck must NOT re-enforce the 30 GiB disk gate post-build.
            repo = root / "prov-weft"
            bridge_ws, gen_ws2 = self._make_fake_repo(repo)
            fork = repo / "uniffi-rs"
            p_bridge = repo / "crates/weft-mount-bridge/Cargo.toml"
            p_gen = gen_ws2 / "Cargo.toml"
            def fake_meta(manifest, _env):
                if Path(manifest) == p_bridge:
                    pkgs = [{"name": "weft-mount-bridge", "manifest_path": str(p_bridge), "source": None, "id": "b"},
                            *[{"name": n, "manifest_path": str(fork / n / "Cargo.toml"), "source": None, "id": n}
                              for n in build.RUNTIME_CRATES]]
                    return {"workspace_root": str(bridge_ws), "packages": pkgs}
                pkgs = [{"name": "weft-bindgen", "manifest_path": str(p_gen), "source": None, "id": "g"},
                        *[{"name": n, "manifest_path": str(fork / n / "Cargo.toml"), "source": None, "id": n}
                          for n in (*build.RUNTIME_CRATES, "uniffi_bindgen")]]
                return {"workspace_root": str(gen_ws2), "packages": pkgs}
            def fake_git(argv, *, cwd=None, env=None, timeout=None):
                strs = list(map(str, argv))
                if strs[:2] == ["git", "ls-tree"]:
                    return f"160000 commit {'a' * 40}\tuniffi-rs"
                if strs[:2] == ["git", "rev-parse"]:
                    return "a" * 40
                if strs[:2] == ["git", "status"]:
                    return ""
                return self._fake_locate_project(argv, cwd=cwd, env=env, timeout=timeout)
            with patch.object(build, "ROOT", repo), \
                 patch.object(build, "BRIDGE", p_bridge), \
                 patch.object(build, "GENERATOR", p_gen), \
                 patch.object(build, "metadata", side_effect=fake_meta), \
                 patch.object(build, "command", side_effect=fake_git), \
                 patch.object(build, "source_inputs", return_value={}), \
                 patch.object(build.shutil, "disk_usage", side_effect=AssertionError("sources() must not check disk_usage")):
                receipt, _ = build.sources({"PATH": "/usr/bin"}, repo / "target")
            self.assertEqual(receipt["revision"], "a" * 40)

            # 3. Starting at 29 GiB MUST fail pre-build before creating output or running Cargo.
            out_fail = artifacts / "out-low-space"
            with patch.object(common, "ROOT", root), \
                 patch.object(build, "ROOT", root), \
                 patch.object(build, "sources", return_value=fake_sources), \
                 patch.object(build.shutil, "disk_usage", side_effect=fake_disk_usage), \
                 patch.object(build, "command") as cmd:
                with self.assertRaisesRegex(RuntimeError, "below 30 GiB"):
                    build.bindings(argparse.Namespace(output=str(out_fail)), {"PATH": "/usr/bin"}, artifacts / "stage/target")
                cmd.assert_not_called()
            self.assertFalse(out_fail.exists())


if __name__ == "__main__":
    unittest.main()
