"""Package/provisioning contracts with synthetic files; no system tool calls."""
from copy import deepcopy
from datetime import datetime, timedelta, timezone
import hashlib
import json
from pathlib import Path
import plistlib
import sys
import tempfile
import unittest
from unittest.mock import patch

import common
import signing

GATE = common.PackageIdentity("studio.everglow.weft.p04.gate", "weftvq3", "WeftVQ3Gate.app", "Weft VQ3 Gate")


class PackageChecks(unittest.TestCase):
    def test_output_identity_changes_without_changing_executables_or_source_templates(self):
        for identity in (common.DEFAULT_IDENTITY, GATE):
            for role, executable in (("Host", "WeftFiles"), ("Extension", "WeftFSKit")):
                source = (common.APPLE / f"{role}-Info.plist").read_bytes()
                info = common.bundle_info(identity, role)
                self.assertEqual(info["CFBundleIdentifier"], identity.identifier(role))
                self.assertEqual(info["CFBundleDisplayName"], identity.display_name)
                self.assertEqual(info["CFBundleName"], identity.display_name)
                self.assertEqual(info["CFBundleExecutable"], executable)
                self.assertEqual((common.APPLE / f"{role}-Info.plist").read_bytes(), source)
                if role == "Extension":
                    attributes = info["EXAppExtensionAttributes"]
                    self.assertEqual(attributes["FSFileSystemType"], identity.filesystem_type)
                    self.assertEqual(attributes["FSShortName"], identity.filesystem_type)
                    self.assertEqual(attributes["FSSupportedSchemes"], [identity.filesystem_type])
                    self.assertEqual(attributes["FSPersonalities"]["WeftFiles"]["FSName"], identity.filesystem_type)

    def test_receipt_has_one_complete_identity_without_old_receipt_fallback(self):
        self.assertEqual(common.PackageIdentity.from_receipt(GATE.receipt()), GATE)
        for field in GATE.receipt():
            value = GATE.receipt()
            del value[field]
            with self.subTest(field=field), self.assertRaises(RuntimeError):
                common.PackageIdentity.from_receipt(value)
        value = GATE.receipt()
        value["extension_id"] = common.DEFAULT_IDENTITY.extension_id
        with self.assertRaises(RuntimeError):
            common.PackageIdentity.from_receipt(value)

    def test_type_and_output_name_bounds_reject_ambiguous_or_traversing_names(self):
        for field, values in {
            "filesystem_type": ["", "WeftVQ3", "3weft", "abcdefghijklmnop", "weft-vq3", "weft_vq3", "weft.vq3", "weftvq3/", "weftvq3:", "weftvq3\0", "weftvq3\n", "wëft"],
            "app_name": ["../WeftFiles.app", "/Applications/WeftFiles.app", "WeftFiles", "A.app/Other.app"],
            "app_id": ["", "no-dot", "studio.everglow.*", "studio/evil", "studio..evil"],
            "display_name": ["", "hidden\nname", " padded "],
        }.items():
            for value in values:
                args = dict(app_id=GATE.app_id, filesystem_type=GATE.filesystem_type,
                            app_name=GATE.app_name, display_name=GATE.display_name)
                args[field] = value
                with self.subTest(field=field, value=value), self.assertRaises(RuntimeError):
                    common.PackageIdentity(**args)


class ProvisioningChecks(unittest.TestCase):
    def setUp(self):
        self.certificate = b"synthetic certificate, not a credential"
        self.certificate_id = hashlib.sha1(self.certificate).hexdigest().upper()
        patched = patch.object(signing, "IDENTITY", self.certificate_id)
        patched.start()
        self.addCleanup(patched.stop)
        self.now = datetime(2026, 10, 29, tzinfo=timezone.utc)
        self.device = "synthetic-provisioning-udid"

    def metadata(self, identity, role):
        grants = {"com.apple.application-identifier": f"{signing.TEAM}.{identity.identifier(role)}",
                  "com.apple.developer.team-identifier": signing.TEAM}
        if role == "Extension":
            grants[signing.FSKIT] = True
        return dict(UUID="synthetic-profile", Platform=["OSX"], TeamIdentifier=[signing.TEAM],
                    ApplicationIdentifierPrefix=[signing.TEAM],
                    CreationDate=self.now - timedelta(days=1), ExpirationDate=self.now + timedelta(days=1),
                    DeveloperCertificates=[self.certificate], ProvisionedDevices=[self.device], Entitlements=grants)

    def validate(self, metadata, identity=GATE, role="Extension"):
        return signing.validate_metadata(metadata, identity, role, self.device, self.now)

    def test_selected_role_requires_exact_extension_id_and_allows_only_host_team_wildcard(self):
        for identity in (common.DEFAULT_IDENTITY, GATE):
            for role in ("Host", "Extension"):
                metadata = self.metadata(identity, role)
                result = self.validate(metadata, identity, role)
                self.assertEqual(result["bundle_id"], identity.identifier(role))
                requested = signing.entitlements(identity, role)
                self.assertEqual(requested["com.apple.application-identifier"], f"{signing.TEAM}.{identity.identifier(role)}")
                self.assertIs(requested["com.apple.security.app-sandbox"], True)
                self.assertNotIn("com.apple.security.get-task-allow", requested)
                if role == "Extension":
                    self.assertIs(requested[signing.FSKIT], True)
                    self.assertIs(requested["com.apple.security.network.client"], True)
                metadata["Entitlements"]["com.apple.application-identifier"] = f"{signing.TEAM}.*"
                if role == "Host":
                    self.validate(metadata, identity, role)
                else:
                    with self.assertRaises(RuntimeError):
                        self.validate(metadata, identity, role)
        with self.assertRaises(RuntimeError):
            self.validate(self.metadata(common.DEFAULT_IDENTITY, "Extension"))
        with self.assertRaises(RuntimeError):
            self.validate(self.metadata(GATE, "Extension"), common.DEFAULT_IDENTITY)

    def test_profile_device_certificate_dates_and_fskit_guards_remain_required(self):
        changes = {
            "Platform": ["iOS"], "TeamIdentifier": ["OTHERTEAM"], "ApplicationIdentifierPrefix": ["OTHERTEAM"],
            "ProvisionedDevices": ["hardware-uuid-is-not-provisioning-udid"], "DeveloperCertificates": [b"other"],
            "CreationDate": self.now + timedelta(seconds=1), "ExpirationDate": self.now, "UUID": "",
        }
        for role in ("Host", "Extension"):
            for key, value in changes.items():
                metadata = self.metadata(GATE, role)
                metadata[key] = value
                with self.subTest(role=role, key=key), self.assertRaises(RuntimeError):
                    self.validate(metadata, role=role)
        for value in [None, False, 1, "true"]:
            metadata = self.metadata(GATE, "Extension")
            metadata["Entitlements"][signing.FSKIT] = value
            with self.subTest(grant=value), self.assertRaises(RuntimeError):
                self.validate(metadata)
        for grant in [f"{signing.TEAM}.studio.*", f"OTHERTEAM.{GATE.extension_id}", f"{signing.TEAM}.{GATE.app_id}"]:
            metadata = self.metadata(GATE, "Extension")
            metadata["Entitlements"]["com.apple.application-identifier"] = grant
            with self.assertRaises(RuntimeError):
                self.validate(metadata)


class ReceiptChecks(unittest.TestCase):
    def setUp(self):
        directory = tempfile.TemporaryDirectory(prefix="weft-fskit-identity-")
        self.addCleanup(directory.cleanup)
        self.build = Path(directory.name).resolve()
        self.app = self.build / GATE.app_name
        for bundle, role in ((self.app, "Host"), (self.app / common.EXT, "Extension")):
            (bundle / "Contents").mkdir(parents=True)
            (bundle / "Contents/Info.plist").write_bytes(plistlib.dumps(common.bundle_info(GATE, role)))
        self.proof = dict(identity=GATE.receipt(), bundle_sha256=common.hashes(self.app), signed=False)
        common.write_json(self.build / "bundle.json", self.proof)

    def test_plist_mismatch_rejected_before_preflight_even_if_bundle_hashes_match(self):
        # A hash alone cannot authorize a different filesystem identity.
        for field in ["FSFileSystemType", "FSShortName", "FSSupportedSchemes"]:
            info = common.bundle_info(GATE, "Extension")
            info["EXAppExtensionAttributes"][field] = ["weftfs"] if field == "FSSupportedSchemes" else "weftfs"
            (self.app / common.EXT / "Contents/Info.plist").write_bytes(plistlib.dumps(info))
            proof = dict(self.proof, bundle_sha256=common.hashes(self.app))
            (self.build / "bundle.json").write_text(json.dumps(proof))
            argv = ["signing.py", "preflight", "--build", str(self.build), "--host-profile", "unused", "--extension-profile", "unused"]
            with patch.object(sys, "argv", argv), patch.object(signing, "prepare") as prepare:
                with self.assertRaises(RuntimeError):
                    signing.main()
                prepare.assert_not_called()

    def test_missing_build_identity_or_changed_bytes_never_use_production_defaults(self):
        for proof in [{"bundle_sha256": self.proof["bundle_sha256"], "signed": False},
                      dict(self.proof, identity=common.DEFAULT_IDENTITY.receipt()),
                      dict(self.proof, bundle_sha256={})]:
            (self.build / "bundle.json").write_text(json.dumps(proof))
            with self.assertRaises(RuntimeError):
                common.unsigned_bundle(self.build)

    def test_signing_uses_receipt_roles_original_cms_and_inner_before_outer_order(self):
        profiles = {}
        for role in ("Host", "Extension"):
            cms = f"synthetic {role} CMS bytes".encode()
            profiles[GATE.identifier(role)] = signing.Profile(cms, {"profile_sha256": hashlib.sha256(cms).hexdigest()})
        with patch.object(signing, "command", return_value="") as command:
            signing.sign(self.build, deepcopy(self.proof), GATE, profiles)
        calls = [call.args[0] for call in command.call_args_list]
        self.assertEqual([call[-1] for call in calls], [self.app / common.EXT, self.app, self.app])
        self.assertEqual(calls[2][1:4], ["--verify", "--deep", "--strict"])
        for bundle, role in ((self.app / common.EXT, "Extension"), (self.app, "Host")):
            identifier = GATE.identifier(role)
            self.assertEqual((bundle / "Contents/embedded.provisionprofile").read_bytes(), profiles[identifier].cms)
            value = plistlib.loads((self.build / f"{identifier}.entitlements").read_bytes())
            self.assertEqual(value, signing.entitlements(GATE, role))
        signed = common.read_json(self.build / "signed.json")
        self.assertEqual(signed["identity"], GATE.receipt())
        self.assertEqual(signed["bundle_receipt_sha256"], common.digest(self.build / "bundle.json"))
        self.assertEqual(signed["bundle_sha256"], common.hashes(self.app))
        with self.assertRaises(RuntimeError):
            common.unsigned_bundle(self.build)


if __name__ == "__main__":
    unittest.main()
