import json
import os
from pathlib import Path
import subprocess
import sys
import tempfile
import unittest
from unittest import mock

import native


class NativeTests(unittest.TestCase):
    def setUp(self):
        tmp = tempfile.TemporaryDirectory()
        self.addCleanup(tmp.cleanup)
        self.root = Path(tmp.name).resolve()
        self.target = "aarch64-apple-ios"
        self.directory = self.root / self.target
        self.prefix = self.directory / native.PROFILE

    def invoke(self, action, *options):
        return subprocess.run(
            [sys.executable, "-B", native.__file__, action, "--root", self.root,
             "--target", self.target, *options],
            capture_output=True, text=True,
        )

    def fixture(self):
        self.prefix.mkdir(parents=True)
        values = dict(native.VERSIONS, profile="lgpl", target=self.target)
        (self.prefix / native.METADATA).write_text(
            "".join(f"{key}={value}\n" for key, value in values.items())
        )
        for name, libraries in native.LIBRARIES.items():
            dep = self.prefix / name
            (dep / "include").mkdir(parents=True)
            (dep / "include/header.h").write_text("/* header */")
            (dep / "lib").mkdir()
            for library in libraries.split():
                (dep / "lib" / f"lib{library}.a").write_bytes(b"!<arch>\nfixture")
        receipt = {
            "target": self.target,
            "input_sha256": native.fingerprint(native.inputs()),
            "sha256": native.slice_digest(self.prefix, self.target),
        }
        (self.directory / native.RECEIPT).write_text(json.dumps(receipt))
        return receipt

    def test_source_lock(self):
        self.assertEqual(native.fingerprint(native.inputs()), native.PREBUILT_INPUT)

    def test_missing_slice_never_fetches_for_verify_or_offline(self):
        for result in (self.invoke("verify"), self.invoke("prepare", "--offline")):
            self.assertNotEqual(result.returncode, 0)
            self.assertEqual(result.stdout, "")
            self.assertIn("missing native slice", result.stderr)
        self.assertFalse(self.directory.exists())

    def test_reuse_receipt(self):
        receipt = self.fixture()
        result = self.invoke("prepare", "--offline")
        self.assertEqual(result.returncode, 0, result.stderr)
        self.assertEqual(result.stdout, self.invoke("verify").stdout)
        report = json.loads(result.stdout)
        self.assertEqual(report["slices"], {self.target: receipt["sha256"]})
        self.assertNotIn(str(self.root), result.stdout)
        (self.directory / native.RECEIPT).unlink()
        with self.assertRaisesRegex(ValueError, "content lock"):
            native.verify(self.directory, native.PREBUILT_INPUT)

    def test_prebuilt_requires_matching_recipe(self):
        receipt = self.fixture()
        (self.directory / native.RECEIPT).unlink()
        with mock.patch.dict(native.PREBUILT, {self.target: receipt["sha256"]}):
            self.assertEqual(
                native.verify(self.directory, native.PREBUILT_INPUT), receipt["sha256"]
            )
            with self.assertRaisesRegex(ValueError, "source and content lock"):
                native.verify(self.directory, "changed")

    def test_stage_local_build(self):
        destination = self.root / "native"
        destination.mkdir()
        receipt = self.fixture()

        def simulate(command, *, cwd, **kwargs):
            self.assertEqual(cwd.parent.parent, destination)
            if command[0] == native.HERE / "apple.sh":
                output = cwd / "third_party/dist" / self.target
                output.mkdir(parents=True)
                self.prefix.rename(output / "lgpl")

        with mock.patch.dict(os.environ, LIBERIKA_REPO=str(self.root)), mock.patch.object(
            subprocess, "run", side_effect=simulate
        ) as run:
            native.build(destination, self.target, native.PREBUILT_INPUT)
        self.assertEqual(run.call_args_list[0].args[0][-1], native.REVISION)
        self.assertEqual(list(destination.iterdir()), [destination / self.target])
        self.assertEqual(
            native.verify(destination / self.target, native.PREBUILT_INPUT), receipt["sha256"]
        )

    def test_changed_inputs(self):
        self.fixture()
        with self.assertRaisesRegex(ValueError, "stale"):
            native.verify(self.directory, "changed")
        for file in ("libass/lib/libass.a", "zlib/include/header.h"):
            path = self.prefix / file
            original = path.read_bytes()
            path.write_bytes(original + b"modified")
            with self.assertRaisesRegex(ValueError, "changed"):
                native.verify(self.directory, native.PREBUILT_INPUT)
            path.write_bytes(original)
        (self.prefix / "ffmpeg/lib/libavcodec.a").unlink()
        with self.assertRaisesRegex(ValueError, "missing static library"):
            native.verify(self.directory, native.PREBUILT_INPUT)

    def test_wrong_version_or_target(self):
        self.fixture()
        path = self.prefix / native.METADATA
        original = path.read_text()
        for key in ("target", "profile", *native.VERSIONS):
            path.write_text(original.replace(f"{key}=", f"{key}=wrong"))
            with self.assertRaisesRegex(ValueError, f"expected {key}="):
                native.verify(self.directory, native.PREBUILT_INPUT)


if __name__ == "__main__":
    unittest.main()
