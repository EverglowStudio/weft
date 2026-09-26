"""Direct dependency-entry contracts. No SDK, Cargo, download or media is needed."""
from __future__ import annotations

import base64
import hashlib
from pathlib import Path
import plistlib
import tempfile
import unittest
from unittest.mock import patch
import zipfile

import dependencies as deps


class DependencyContracts(unittest.TestCase):
    def setUp(self):
        self.temp = tempfile.TemporaryDirectory()
        self.addCleanup(self.temp.cleanup)
        self.root = Path(self.temp.name)
        self.bundle = self.root / "bundle"
        self.bundle.mkdir()
        (self.bundle / "payload").write_bytes(b"fixed bytes")
        (self.bundle / "alias").symlink_to("payload")
        self.lock = {"files": {"payload": {"sha256": deps.digest(self.bundle / "payload")}},
                     "symlinks": {"alias": "payload"}, "targets": []}

    def test_complete_inventory_and_digest_are_required(self):
        original = deps.verify_tree(self.bundle, self.lock)
        (self.bundle / "payload").write_bytes(b"changed")
        with self.assertRaisesRegex(ValueError, "SHA-256"):
            deps.verify_tree(self.bundle, self.lock)
        (self.bundle / "payload").write_bytes(b"fixed bytes")
        self.assertEqual(original, deps.verify_tree(self.bundle, self.lock))
        (self.bundle / "unexpected").mkdir()
        with self.assertRaisesRegex(ValueError, "未固定目录"):
            deps.verify_tree(self.bundle, self.lock)

    def test_missing_or_unpinned_file_is_rejected(self):
        (self.bundle / "alias").unlink()
        with self.assertRaisesRegex(ValueError, "不完整"):
            deps.verify_tree(self.bundle, self.lock)
        (self.bundle / "alias").symlink_to("payload")
        (self.bundle / "extra").write_bytes(b"untracked header")
        with self.assertRaisesRegex(ValueError, "未固定文件"):
            deps.verify_tree(self.bundle, self.lock)

    def test_symlink_cannot_be_replaced_by_matching_file(self):
        (self.bundle / "alias").unlink()
        (self.bundle / "alias").write_bytes(b"fixed bytes")
        with self.assertRaisesRegex(ValueError, "未固定文件"):
            deps.verify_tree(self.bundle, self.lock)

    def test_external_and_root_symlinks_are_rejected(self):
        (self.root / "outside").write_bytes(b"fixed bytes")
        (self.bundle / "alias").unlink()
        (self.bundle / "alias").symlink_to("../outside")
        self.lock["symlinks"]["alias"] = "../outside"
        with self.assertRaisesRegex(ValueError, "越界"):
            deps.verify_tree(self.bundle, self.lock)
        root_link = self.root / "linked-bundle"
        root_link.symlink_to(self.bundle, target_is_directory=True)
        with self.assertRaisesRegex(ValueError, "不能是符号链接"):
            deps.verify_tree(root_link, self.lock)

    def test_platform_reads_archive_members_and_rejects_foreign_member(self):
        binary = Path("archive.a")
        commands = "cmd LC_BUILD_VERSION\n platform 6\ncmd LC_BUILD_VERSION\n platform 6\n"
        with patch.object(deps, "output", side_effect=["arm64 x86_64\n", commands]) as run:
            deps.check_platform(binary, "maccatalyst", ["x86_64", "arm64"])
            self.assertEqual(run.call_args_list[1].args[0],
                             ["xcrun", "otool", "-arch", "arm64", "-l", "archive.a"])
        for bad in (commands + " platform 7\n", "", "cmd LC_VERSION_MIN_IPHONEOS\n platform 6\n"):
            with self.subTest(commands=bad), patch.object(deps, "output", side_effect=["arm64", bad]):
                with self.assertRaises(ValueError):
                    deps.check_platform(binary, "maccatalyst", ["arm64"])

    def test_named_platform_and_exact_architecture_set(self):
        with patch.object(deps, "output", side_effect=["arm64", " platform IOSSIMULATOR\n"]):
            deps.check_platform(Path("dynamic"), "simulator", ["arm64"])
        with patch.object(deps, "output", return_value="arm64 x86_64"):
            with self.assertRaisesRegex(ValueError, "CPU"):
                deps.check_platform(Path("dynamic"), "simulator", ["arm64"])

    def test_prepare_publishes_only_after_successful_verification(self):
        target = self.root / "installed"
        with patch.object(deps, "verify", side_effect=ValueError("wrong platform")):
            with self.assertRaisesRegex(ValueError, "wrong platform"):
                deps.prepare(self.bundle, target, self.lock)
        self.assertFalse(target.exists())
        self.assertEqual(list(self.root.glob(".weft-dependencies-*")), [])
        with patch.object(deps, "verify", return_value={"verified": True}):
            self.assertEqual(deps.prepare(self.bundle, target, self.lock), {"verified": True})
        self.assertEqual((target / "payload").read_bytes(), b"fixed bytes")
        self.assertTrue((target / "alias").is_symlink())
        (self.bundle / "payload").write_bytes(b"source changed later")
        self.assertEqual((target / "payload").read_bytes(), b"fixed bytes")

    def test_existing_install_is_verified_without_repair_or_overwrite(self):
        target = self.root / "installed"
        target.mkdir()
        (target / "owned").write_bytes(b"another owner")
        with patch.object(deps, "verify", side_effect=ValueError("incomplete")), \
                patch.object(deps.shutil, "copytree") as copy:
            with self.assertRaisesRegex(ValueError, "incomplete"):
                deps.prepare(self.bundle, target, self.lock)
            copy.assert_not_called()
        self.assertEqual((target / "owned").read_bytes(), b"another owner")

    def test_late_destination_is_not_replaced(self):
        target = self.root / "installed"

        def concurrent_owner(stage, lock):
            target.mkdir()
            (target / "owned").write_bytes(b"new owner")
            return {}

        with patch.object(deps, "verify", side_effect=concurrent_owner):
            with self.assertRaisesRegex(ValueError, "目标已出现"):
                deps.prepare(self.bundle, target, self.lock)
        self.assertEqual((target / "owned").read_bytes(), b"new owner")

    def test_assemble_uses_pinned_zip_member_and_angle_bytes(self):
        archives = self.root / "archives"
        archives.mkdir()
        archive = archives / "Libmpv.xcframework.zip"
        member = "source/library.a"
        with zipfile.ZipFile(archive, "w") as z:
            z.writestr(member, b"archive bytes")
            z.writestr("../../never-extracted", b"unused member")
        angle = self.root / "angle"
        angle.mkdir()
        (angle / "libEGL").write_bytes(b"patched EGL")
        lock = {"mpvkit": {"archives": [{"name": "Libmpv", "archive_bytes": archive.stat().st_size,
                                        "sha256": deps.digest(archive)}]},
                "files": {"library.a": {"archive": archive.name, "member": member},
                          "libEGL": {"angle_path": "libEGL"},
                          "Info.plist": {"metadata_base64": base64.b64encode(b"metadata").decode()}},
                "symlinks": {"alias": "libEGL"}}
        for name, contents in {"library.a": b"archive bytes", "libEGL": b"patched EGL", "Info.plist": b"metadata"}.items():
            lock["files"][name]["sha256"] = hashlib.sha256(contents).hexdigest()
        target = self.root / "assembled"
        with patch.object(deps, "verify", side_effect=lambda stage, lock: deps.verify_tree(stage, lock)):
            deps.assemble(archives, angle, target, lock)
        self.assertEqual((target / "library.a").read_bytes(), b"archive bytes")
        self.assertEqual((target / "alias").read_bytes(), b"patched EGL")
        self.assertEqual((target / "Info.plist").read_bytes(), b"metadata")
        archive.write_bytes(b"corrupt")
        with self.assertRaisesRegex(ValueError, "archive 不符"):
            deps.assemble(archives, angle, self.root / "rejected", lock)
        self.assertFalse((self.root / "rejected").exists())

    def test_production_lock_preserves_full_closure_and_fixed_origins(self):
        lock = deps.load_lock()
        self.assertEqual(lock["mpvkit"]["revision"], "288527dffbc6d3e63cce147fc7b520c64a791603")
        self.assertEqual(lock["angle"]["revision"], "c053bf85793bbb83016b1196d04e5df3594b9bcc")
        distribution = lock["distribution"]
        self.assertEqual(distribution["release_repository"], "EverglowStudio/weft")
        self.assertEqual(distribution["release_tag"], "media-native-20260927-r1")
        self.assertEqual(distribution["remote_bundle_url"],
                         "https://github.com/EverglowStudio/weft/releases/download/"
                         + distribution["release_tag"] + "/" + distribution["archive_name"])
        self.assertRegex(distribution["archive_sha256"], r"^[a-f0-9]{64}$")
        self.assertGreater(distribution["archive_bytes"], 0)
        self.assertEqual(len(lock["mpvkit"]["archives"]), 28)
        self.assertEqual(len({t["name"] for t in lock["targets"]}), 30)
        self.assertEqual(len(lock["files"]), 115)
        self.assertEqual(len(lock["symlinks"]), 6)
        for name, entry in lock["files"].items():
            self.assertEqual(len(set(entry) & {"archive", "angle_path", "metadata_base64"}), 1, name)
        for target in lock["targets"]:
            metadata = lock["files"][target["name"] + ".xcframework/Info.plist"]
            contents = base64.b64decode(metadata["metadata_base64"], validate=True)
            self.assertEqual(hashlib.sha256(contents).hexdigest(), metadata["sha256"])
            self.assertEqual(plistlib.loads(contents)["AvailableLibraries"], target["libraries"])
            for library in target["libraries"]:
                self.assertEqual(library["SupportedPlatform"], "ios")
                self.assertIn(library["SupportedPlatformVariant"], deps.PLATFORMS)
                self.assertIn("arm64", library["SupportedArchitectures"])
                if target["name"] not in ("libEGL", "libGLESv2"):
                    self.assertTrue(library["LibraryPath"].endswith(".a"))
                    self.assertNotIn("HeadersPath", library)


if __name__ == "__main__":
    unittest.main()
