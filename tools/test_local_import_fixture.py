import hashlib
import os
from pathlib import Path
import tempfile
import unittest
from unittest import mock

from local_import_fixture import receipt


class FixtureTests(unittest.TestCase):
    def setUp(self):
        directory = Path(self.enterContext(tempfile.TemporaryDirectory()))
        self.manifest = directory / "Cargo.toml"
        self.binary = directory / "local import"
        self.binary.write_bytes(b"actual build")
        self.binary.chmod(0o700)
        self.identity = "local-import:" + "a" * 64
        self.artifact = {"reason": "build-script-executed", "package_id": "provider",
                         "env": [["WEFT_LOCAL_IMPORT_ARTIFACT", self.identity]]}
        self.compiler = {"reason": "compiler-artifact", "package_id": "provider", "manifest_path": str(self.manifest),
                         "target": {"name": "weft-local-import", "kind": ["bin"]}, "executable": str(self.binary)}

    def test_identity_matches_the_current_executable_and_manifest(self):
        with mock.patch.dict(os.environ, WEFT_LOCAL_IMPORT_EXECUTABLE="/old", WEFT_LOCAL_IMPORT_ARTIFACT="stale"):
            result = receipt(self.manifest, [self.artifact, self.compiler])
        self.assertEqual(result, {"manifest": str(self.manifest), "executable": str(self.binary), "artifact": self.identity,
                                  "sha256": hashlib.sha256(self.binary.read_bytes()).hexdigest()})

    def test_rejects_missing_or_unrelated_messages_and_unusable_executable(self):
        for messages in ([], [self.compiler], [{**self.artifact, "package_id": "other"}, self.compiler],
                         [self.artifact, {**self.compiler, "manifest_path": "unrelated/Cargo.toml"}],
                         [self.artifact, self.compiler, self.compiler]):
            with self.subTest(messages=messages), self.assertRaises(ValueError):
                receipt(self.manifest, messages)
        self.binary.chmod(0o600)
        with self.assertRaisesRegex(ValueError, "invalid"):
            receipt(self.manifest, [self.artifact, self.compiler])
