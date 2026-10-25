"""Pure path contracts; no RAR, archive decoding, download or binary hashing."""

from contextlib import redirect_stdout
import io
import os
from pathlib import Path
import tempfile
import unittest
from unittest.mock import patch

import prepare_rar5_directories as recipe


class RepositoryPaths(unittest.TestCase):
    def setUp(self):
        temporary = tempfile.TemporaryDirectory()
        self.addCleanup(temporary.cleanup)
        self.outer = Path(temporary.name).resolve()
        self.root = self.outer / "weft"
        script = self.root / "crates/weft-archive/tests/prepare_rar5_directories.py"
        script.parent.mkdir(parents=True)
        script.touch()
        self.artifacts = self.root / ".artifacts"
        self.artifacts.mkdir()
        self.enterContext(patch.object(recipe, "__file__", str(script)))
        for name in ("tool_sha256", "bounded_file", "run_rar"):
            self.enterContext(patch.object(
                recipe, name, side_effect=AssertionError(f"unexpected {name}"),
            ))

    def test_root_uses_script_location_without_private_workspace_markers(self):
        (self.outer / "AGENTS.md").touch()
        (self.outer / "docs").mkdir()
        (self.outer / "docs/CONTEXT.md").touch()
        self.assertFalse((self.root / "AGENTS.md").exists())
        self.assertFalse((self.root / "docs").exists())
        self.assertEqual(recipe.repository_root(), self.root)

    def test_cli_resolves_relative_paths_from_repository_not_cwd(self):
        original_cwd = Path.cwd()
        self.addCleanup(os.chdir, original_cwd)
        os.chdir(self.outer)
        argv = [
            "prepare_rar5_directories.py", "--rar", "tools/rar",
            "--libarchive-reference", "references/libarchive",
            "--output", ".artifacts/new-run",
        ]
        with patch.object(recipe.sys, "argv", argv), patch.object(
            recipe, "prepare", return_value={},
        ) as prepare, redirect_stdout(io.StringIO()):
            self.assertEqual(recipe.main(), 0)
        prepare.assert_called_once_with(
            self.root / "tools/rar", self.root / "references/libarchive",
            self.artifacts / "new-run",
        )
        self.assertFalse((self.artifacts / "new-run").exists())

    def test_output_rejects_artifact_root_and_canonical_escape(self):
        (self.artifacts / "escape").symlink_to(self.outer, target_is_directory=True)
        for output in (
            self.artifacts, self.outer / ".artifacts/run",
            self.root / ".artifacts-other/run",
            self.artifacts / "../outside/run", self.artifacts / "escape/run",
        ):
            with self.subTest(output=output), self.assertRaisesRegex(
                ValueError, "输出必须为 Weft 仓库",
            ):
                recipe.prepare(self.root / "rar", self.root / "reference", output.resolve())

    def test_existing_output_and_reference_overlap_remain_rejected(self):
        output = self.artifacts / "existing"
        output.mkdir()
        marker = output / "keep.txt"
        marker.write_text("unchanged")
        with self.assertRaisesRegex(ValueError, "拒绝覆盖已有输出目录"):
            recipe.prepare(self.root / "rar", self.root / "reference", output)
        self.assertEqual(marker.read_text(), "unchanged")
        reference = self.artifacts / "reference"
        reference.mkdir()
        for output in (reference, reference / "child", self.artifacts / "parent"):
            selected_reference = output / "child" if output.name == "parent" else reference
            with self.subTest(output=output), self.assertRaisesRegex(ValueError, "重叠"):
                recipe.prepare(self.root / "rar", selected_reference, output)


if __name__ == "__main__":
    unittest.main()
