"""P1 launcher failure checks. Main-agent execution only; no FSKit mount/build."""
import os
from pathlib import Path
import signal
import subprocess
import sys
import tempfile
import unittest
from unittest.mock import Mock, patch

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT / "scripts"))
import gate
from common import atomic_json, load_json


class OwnedRun:
    def __init__(self, base):
        self.base = Path(base)
        self.run = "1" * 32
        self.state = self.base / "state"
        self.evidence = self.base / "evidence"
        self.state.mkdir()
        self.evidence.mkdir()
        self.binary = self.base / "fixture-backend"
        self.binary.write_bytes(b"placeholder, not executed")
        atomic_json(self.evidence / "build.json", {"binary_sha256": gate.digest(self.binary)})
        atomic_json(self.evidence / "backend-launch.json", {"run": self.run, "state": "not_started"})


class LaunchFailures(unittest.TestCase):
    def setUp(self):
        root = ROOT / ".artifacts/launcher-checks"
        root.mkdir(parents=True, exist_ok=True)
        self.temporary = tempfile.TemporaryDirectory(prefix="p1-", dir=root)
        self.addCleanup(self.temporary.cleanup)
        self.run = OwnedRun(self.temporary.name)

    def assert_cleanup_refuses(self):
        with patch.object(gate, "Run", return_value=self.run), patch.object(gate, "unmount"), patch.object(gate.shutil, "rmtree") as remove:
            with self.assertRaises((RuntimeError, OSError)):
                gate.cleanup(None)
            remove.assert_not_called()
        self.assertTrue(self.run.state.exists())
        self.assertFalse((self.run.evidence / "cleanup.json").exists())

    def receipt_failure(self, stop_proof_fails=False):
        children = []
        real_popen = subprocess.Popen

        def spawn(*args, **kwargs):
            self.assertEqual(load_json(self.run.evidence / "backend-launch.json")["state"], "starting")
            # An actual directly-owned child tests kill + reap without launching a
            # filesystem backend, extension, or platform service.
            child = real_popen([sys.executable, "-B", "-c", "import signal; signal.pause()"],
                               stdout=kwargs["stdout"], stderr=kwargs["stderr"])
            children.append(child)
            return child

        def fail_receipt(path, value):
            if path.name == "backend.json" or (stop_proof_fails and path.name == "backend-launch.json" and value["state"] == "stopped"):
                raise OSError("injected durable receipt write failure")
            atomic_json(path, value)

        try:
            with patch.object(gate, "Run", return_value=self.run), patch.object(gate.subprocess, "Popen", side_effect=spawn), \
                 patch.object(gate, "process_identity", return_value="owned-test-child"), patch.object(gate, "atomic_json", side_effect=fail_receipt):
                with self.assertRaises((OSError, RuntimeError)):
                    gate.start(None)
            self.assertEqual(len(children), 1)
            self.assertEqual(children[0].returncode, -signal.SIGKILL)
            with self.assertRaises(ChildProcessError):
                os.waitpid(children[0].pid, os.WNOHANG)
            self.assertFalse((self.run.evidence / "backend.json").exists())
        finally:
            for child in children:
                if child.poll() is None:
                    child.kill()
                child.wait(timeout=5)

    def test_receipt_write_failure_kills_and_reaps_owned_child(self):
        self.receipt_failure()
        launch = load_json(self.run.evidence / "backend-launch.json")
        self.assertEqual(launch["state"], "stopped")
        self.assertEqual(launch["reason"], "owned_child_reaped")
        self.assertTrue(gate.stop_backend(self.run)["stopped"])

    def test_failed_stop_evidence_preserves_resources_even_if_child_was_reaped(self):
        self.receipt_failure(stop_proof_fails=True)
        self.assertEqual(load_json(self.run.evidence / "backend-launch.json")["state"], "starting")
        self.assert_cleanup_refuses()

    def test_kill_failure_leaves_starting_marker_and_refuses_cleanup(self):
        child = Mock(pid=1234)
        child.poll.return_value = None
        child.kill.side_effect = OSError("injected child kill failure")

        def fail_receipt(path, value):
            if path.name == "backend.json":
                raise OSError("injected receipt failure")
            atomic_json(path, value)

        with patch.object(gate, "Run", return_value=self.run), patch.object(gate.subprocess, "Popen", return_value=child), \
             patch.object(gate, "process_identity", return_value="owned-test-child"), patch.object(gate, "atomic_json", side_effect=fail_receipt):
            with self.assertRaisesRegex(RuntimeError, "uncertain"):
                gate.start(None)
        child.kill.assert_called_once()
        child.wait.assert_not_called()
        self.assertEqual(load_json(self.run.evidence / "backend-launch.json")["state"], "starting")
        self.assert_cleanup_refuses()

    def test_interrupted_spawn_without_receipt_is_not_reported_stopped(self):
        atomic_json(self.run.evidence / "backend-launch.json", {"run": self.run.run, "state": "starting", "launch_id": "2" * 32})
        self.assert_cleanup_refuses()

    def test_missing_launch_record_is_not_proof_of_no_process(self):
        (self.run.evidence / "backend-launch.json").unlink()
        self.assert_cleanup_refuses()

    def test_not_started_marker_with_backend_lock_is_not_sufficient(self):
        (self.run.state / "backend.lock").touch()
        self.assert_cleanup_refuses()

    def test_process_inspection_failure_is_not_an_exit(self):
        for code in (1, 2):
            with self.subTest(returncode=code):
                failed = subprocess.CompletedProcess([], code, "", "ps inspection failed")
                with patch.object(gate.subprocess, "run", return_value=failed):
                    with self.assertRaises(RuntimeError):
                        gate.pid_live(1234)


if __name__ == "__main__":
    unittest.main()
