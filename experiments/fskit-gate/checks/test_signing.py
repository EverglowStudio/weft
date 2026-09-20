"""Provisioning contract checks; no compiler, signing, account or service calls."""
from contextlib import redirect_stderr, redirect_stdout
from copy import deepcopy
from datetime import datetime, timedelta, timezone
import hashlib
from io import StringIO
from pathlib import Path
import plistlib
import subprocess
import sys
import tempfile
from types import SimpleNamespace
import unittest
from unittest.mock import Mock, patch

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT / "scripts"))
import gate
import signing
from common import APP_ID, EXT_ID, EXT


class ProvisioningChecks(unittest.TestCase):
    def setUp(self):
        # Only synthetic metadata is trusted by these unit checks. Real CMS/DER
        # authorization is still the operating system's launch-time decision.
        self.certificate = b"synthetic certificate, not a signing credential"
        self.identity = hashlib.sha1(self.certificate).hexdigest().upper()
        self.identity_patch = patch.object(signing, "IDENTITY", self.identity)
        self.identity_patch.start()
        self.addCleanup(self.identity_patch.stop)
        self.now = datetime(2026, 9, 20, tzinfo=timezone.utc)
        self.device = "00000000-0000000000000001"
        self.args = SimpleNamespace(identity=self.identity, team=signing.TEAM,
                                    host_profile="host.provisionprofile", extension_profile="extension.provisionprofile")

    def metadata(self, identifier=EXT_ID):
        grants = {"com.apple.application-identifier": f"{signing.TEAM}.{identifier}",
                  "com.apple.developer.team-identifier": signing.TEAM}
        if identifier == EXT_ID:
            grants[signing.FSKIT] = True
        return {"UUID": "10000000-0000-0000-0000-000000000001", "Platform": ["OSX"],
                "TeamIdentifier": [signing.TEAM], "ApplicationIdentifierPrefix": [signing.TEAM],
                "CreationDate": self.now - timedelta(days=1), "ExpirationDate": self.now + timedelta(days=1),
                "DeveloperCertificates": [self.certificate], "ProvisionedDevices": [self.device],
                "Entitlements": grants}

    def validate(self, metadata, identifier=EXT_ID):
        return signing.validate_metadata(metadata, identifier, self.identity, signing.TEAM, self.device, self.now)

    def temporary(self):
        parent = ROOT / ".artifacts/signing-checks"
        parent.mkdir(parents=True, exist_ok=True)
        directory = tempfile.TemporaryDirectory(prefix="profiles-", dir=parent)
        self.addCleanup(directory.cleanup)
        return Path(directory.name)

    def test_explicit_profiles_authorize_only_the_requested_gate_ids(self):
        for identifier in (APP_ID, EXT_ID):
            result = self.validate(self.metadata(identifier), identifier)
            self.assertEqual(result["bundle_id"], identifier)
            self.assertTrue(result["mac_device_matched"])
            self.assertEqual(result["fskit_granted"], identifier == EXT_ID)

    def test_host_standard_team_wildcard_keeps_exact_signed_application_id(self):
        profile = self.metadata(APP_ID)
        profile["Entitlements"]["com.apple.application-identifier"] = f"{signing.TEAM}.*"
        result = self.validate(profile, APP_ID)
        self.assertEqual(result["bundle_id"], APP_ID)
        self.assertEqual(signing.entitlements(APP_ID, signing.TEAM), {
            "com.apple.security.app-sandbox": True,
            "com.apple.application-identifier": f"{signing.TEAM}.{APP_ID}",
            "com.apple.developer.team-identifier": signing.TEAM,
        })

    def test_host_rejects_other_team_partial_wildcard_and_foreign_exact_ids(self):
        for app_id in ("OTHERTEAM1.*", "*", f"{signing.TEAM}.studio.*",
                       f"{signing.TEAM}.dev.frain.caslibrary27", f"{signing.TEAM}.{EXT_ID}"):
            with self.subTest(app_id=app_id):
                profile = self.metadata(APP_ID)
                profile["Entitlements"]["com.apple.application-identifier"] = app_id
                with self.assertRaises(RuntimeError):
                    self.validate(profile, APP_ID)
        profile = self.metadata(APP_ID)
        profile["Entitlements"]["com.apple.application-identifier"] = f"{signing.TEAM}.*"
        profile["Entitlements"]["com.apple.developer.team-identifier"] = "OTHERTEAM1"
        with self.assertRaises(RuntimeError):
            self.validate(profile, APP_ID)

    def test_wrong_platform_team_prefix_device_certificate_and_dates_are_rejected(self):
        changes = [
            ("Platform", ["iOS"]), ("Platform", "OSX"),
            ("TeamIdentifier", ["OTHERTEAM1"]), ("ApplicationIdentifierPrefix", ["OTHERTEAM1"]),
            ("ProvisionedDevices", []), ("ProvisionedDevices", ["hardware-uuid-is-not-provisioning-udid"]),
            ("DeveloperCertificates", [b"another certificate"]),
            ("CreationDate", self.now + timedelta(minutes=1)),
            ("ExpirationDate", self.now), ("ExpirationDate", "2027-01-01"), ("UUID", ""),
        ]
        for identifier in (APP_ID, EXT_ID):
            for key, value in changes:
                with self.subTest(identifier=identifier, key=key, value=value):
                    profile = self.metadata(identifier)
                    if identifier == APP_ID:
                        profile["Entitlements"]["com.apple.application-identifier"] = f"{signing.TEAM}.*"
                    profile[key] = value
                    with self.assertRaises(RuntimeError):
                        self.validate(profile, identifier)

    def test_extension_rejects_old_probe_wildcard_host_profile_and_missing_fskit_grant(self):
        for app_id in (f"{signing.TEAM}.dev.frain.caslibrary27.fskit", f"{signing.TEAM}.*", f"{signing.TEAM}.{APP_ID}"):
            with self.subTest(app_id=app_id):
                profile = self.metadata()
                profile["Entitlements"]["com.apple.application-identifier"] = app_id
                with self.assertRaises(RuntimeError):
                    self.validate(profile)
        for value in (None, False, 1, "true"):
            with self.subTest(fskit=value):
                profile = self.metadata()
                profile["Entitlements"][signing.FSKIT] = value
                with self.assertRaises(RuntimeError):
                    self.validate(profile)

    def test_entitlements_keep_sandbox_network_and_fixed_identity_without_debug_exemptions(self):
        original = {"com.apple.security.app-sandbox": True,
                    "com.apple.application-identifier": f"{signing.TEAM}.{EXT_ID}",
                    "com.apple.developer.team-identifier": signing.TEAM,
                    signing.FSKIT: True, "com.apple.security.network.client": True}
        self.assertEqual(signing.entitlements(EXT_ID, signing.TEAM), original)

    def test_invalid_or_unavailable_identity_stops_before_loading_profiles(self):
        for identity in ("-", "Apple Development", "0" * 40):
            args = deepcopy(self.args)
            args.identity = identity
            with self.subTest(identity=identity), patch.object(signing, "command") as command:
                with self.assertRaises(RuntimeError):
                    signing.prepare(args)
                command.assert_not_called()
        with patch.object(signing, "command", return_value="0 valid identities found"), patch.object(signing, "load_profile") as load:
            with self.assertRaises(RuntimeError):
                signing.prepare(self.args)
            load.assert_not_called()

    def test_provisioning_udid_is_used_and_hardware_uuid_is_not_a_fallback(self):
        with patch.object(signing, "command", return_value='{"SPHardwareDataType":[{"platform_UUID":"hardware","provisioning_UDID":"provisioning"}]}'):
            self.assertEqual(signing.mac_provisioning_udid(), "provisioning")
        with patch.object(signing, "command", return_value='{"SPHardwareDataType":[{"platform_UUID":"hardware"}]}'):
            with self.assertRaises(RuntimeError):
                signing.mac_provisioning_udid()

    def test_decoded_profile_embeds_original_cms_bytes_without_overwriting(self):
        directory = self.temporary()
        original = b"synthetic CMS bytes, not an actual provisionprofile"
        source = directory / "input.provisionprofile"
        source.write_bytes(original)
        result = subprocess.CompletedProcess([], 0, plistlib.dumps(self.metadata()), b"")
        with patch.object(signing.subprocess, "run", return_value=result) as run:
            profile = signing.load_profile(source, EXT_ID, self.identity, signing.TEAM, self.device, self.now)
        run.assert_called_once_with(["/usr/bin/security", "cms", "-D"], input=original, capture_output=True, timeout=20)
        source.write_bytes(b"changed input after validation")
        bundle = directory / "fresh.appex"
        (bundle / "Contents").mkdir(parents=True)
        profile.embed(bundle)
        self.assertEqual((bundle / "Contents/embedded.provisionprofile").read_bytes(), original)
        self.assertEqual(profile.summary["profile_sha256"], hashlib.sha256(original).hexdigest())
        with self.assertRaises(FileExistsError):
            profile.embed(bundle)

    def test_profile_hashes_are_checked_for_host_and_extension(self):
        app = self.temporary() / "fresh.app"
        profiles = {}
        for bundle, identifier in ((app, APP_ID), (app / EXT, EXT_ID)):
            (bundle / "Contents").mkdir(parents=True, exist_ok=True)
            cms = identifier.encode()
            metadata = self.validate(self.metadata(identifier), identifier)
            metadata["profile_sha256"] = hashlib.sha256(cms).hexdigest()
            profiles[identifier] = signing.Profile(cms, metadata)
            profiles[identifier].embed(bundle)
        proof = {"signing": signing.summary(profiles)}
        signing.verify_embedded(app, proof)
        self.assertFalse(proof["signing"]["amfi_launch_accepted"])
        for bundle in (app, app / EXT):
            path = bundle / "Contents/embedded.provisionprofile"
            saved = path.read_bytes()
            path.write_bytes(b"different profile")
            with self.assertRaises(RuntimeError):
                signing.verify_embedded(app, proof)
            path.write_bytes(saved)
        with self.assertRaises(RuntimeError):
            signing.verify_embedded(app, {})

    def test_read_only_preflight_failure_never_opens_run_or_writes_evidence(self):
        argv = ["gate.py", "check-signing", "--identity", self.identity, "--team", signing.TEAM,
                "--host-profile", "missing-host", "--extension-profile", "missing-extension"]
        with patch.object(sys, "argv", argv), patch.object(signing, "prepare", side_effect=RuntimeError("missing profile")), \
             patch.object(gate, "Run") as run, patch.object(gate, "atomic_json") as write, redirect_stderr(StringIO()):
            self.assertEqual(gate.main(), 1)
        run.assert_not_called()
        write.assert_not_called()

    def test_read_only_preflight_success_never_opens_run_or_writes_evidence(self):
        with patch.object(signing, "prepare", return_value={}), patch.object(gate, "Run") as run, \
             patch.object(gate, "atomic_json") as write, redirect_stdout(StringIO()):
            gate.check_signing(self.args)
        run.assert_not_called()
        write.assert_not_called()

    def test_build_profile_failure_precedes_compilers_signing_and_bundle_deletion(self):
        run = Mock()
        run.app.exists.return_value = False
        run.mounts.return_value = []
        run.state = self.temporary()
        with patch.object(gate, "Run", return_value=run), patch.object(gate.platform, "system", return_value="Darwin"), \
             patch.object(gate.platform, "mac_ver", return_value=("27.0", (), "")), \
             patch.object(signing, "prepare", side_effect=RuntimeError("missing profile")), \
             patch.object(gate, "command") as command, patch.object(gate.shutil, "rmtree") as remove:
            with self.assertRaises(RuntimeError):
                gate.build(self.args)
        command.assert_not_called()
        remove.assert_not_called()


if __name__ == "__main__":
    unittest.main()
