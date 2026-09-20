"""Explicit Mac development provisioning for this isolated FSKit gate.

CMS decoding and metadata checks are a preflight, not an AMFI acceptance result.
The original Apple-issued CMS bytes are embedded unchanged; macOS validates the
signed profile, including its DER representation, when launching the extension.
"""
from __future__ import annotations

from dataclasses import dataclass, field
from datetime import datetime, timezone
import hashlib
import json
from pathlib import Path
import plistlib
import re
import subprocess

from common import APP_ID, EXT_ID, EXT, command, digest

IDENTITY = "BA9E5F7FC987E6B9EA69B27D7811FF46FCC5C979"
TEAM = "988X5R3XCJ"
MAX_PROFILE = 1024 * 1024
FSKIT = "com.apple.developer.fskit.fsmodule"


def require(condition, message):
    if not condition:
        raise RuntimeError(message)


def entitlements(identifier, team):
    require(identifier in (APP_ID, EXT_ID), "Unexpected gate bundle identifier")
    require(team == TEAM, "This gate requires its existing official development team")
    value = {"com.apple.security.app-sandbox": True,
             "com.apple.application-identifier": f"{team}.{identifier}",
             "com.apple.developer.team-identifier": team}
    if identifier == EXT_ID:
        value.update({FSKIT: True, "com.apple.security.network.client": True})
    return value


def profile_date(value, key):
    require(isinstance(value, datetime), f"Profile has no valid {key}")
    return value.replace(tzinfo=timezone.utc) if value.tzinfo is None else value.astimezone(timezone.utc)


def validate_metadata(profile, identifier, identity, team, device, now):
    """Check the gate's Mac App Development profile authorization."""
    require(isinstance(profile, dict), "Decoded profile is not a dictionary")
    require(identity == IDENTITY and team == TEAM, "Signing identity or team differs from the fixed gate identity")
    requested = entitlements(identifier, team)
    for key, expected in (("Platform", "OSX"), ("TeamIdentifier", team), ("ApplicationIdentifierPrefix", team)):
        values = profile.get(key, [])
        require(isinstance(values, list) and all(isinstance(v, str) for v in values) and expected in values,
                f"Profile {key} does not match the macOS gate")
    created = profile_date(profile.get("CreationDate"), "CreationDate")
    expires = profile_date(profile.get("ExpirationDate"), "ExpirationDate")
    require(created <= now < expires, "Profile is not currently valid")
    grants = profile.get("Entitlements")
    require(isinstance(grants, dict), "Profile has no entitlement grants")
    # Only the host may use Apple's standard same-team wildcard profile. Signed
    # application identifiers remain exact; the FSKit extension requires its own ID.
    application_id = grants.get("com.apple.application-identifier")
    require(application_id == requested["com.apple.application-identifier"]
            or (identifier == APP_ID and application_id == f"{team}.*"),
            f"Profile does not authorize com.apple.application-identifier for {identifier}")
    require(grants.get("com.apple.developer.team-identifier") == requested["com.apple.developer.team-identifier"],
            f"Profile does not authorize com.apple.developer.team-identifier for {identifier}")
    if identifier == EXT_ID:
        require(grants.get(FSKIT) is True, "Extension profile does not grant the FSKit Module entitlement")
    # Sandbox and network.client remain signed as requested. They are unrestricted
    # macOS entitlements and need not appear in the provisioning allowlist (TN3125).
    certificates = profile.get("DeveloperCertificates", [])
    require(isinstance(certificates, list) and all(isinstance(c, bytes) for c in certificates),
            "Profile has invalid DeveloperCertificates")
    require(identity in {hashlib.sha1(c).hexdigest().upper() for c in certificates},
            "Profile does not authorize the selected existing signing certificate")
    devices = profile.get("ProvisionedDevices", [])
    require(isinstance(devices, list) and all(isinstance(d, str) for d in devices),
            "Profile has invalid ProvisionedDevices")
    require(isinstance(device, str) and device and device.upper() in {d.upper() for d in devices},
            "Mac App Development profile does not include this Mac's Provisioning UDID")
    require(isinstance(profile.get("UUID"), str) and profile["UUID"], "Profile has no UUID")
    return dict(bundle_id=identifier, profile_uuid=profile["UUID"], team=team,
                certificate_sha1=identity, expires_at_utc=expires.isoformat(),
                mac_device_matched=True, fskit_granted=grants.get(FSKIT) is True)


@dataclass(frozen=True)
class Profile:
    cms: bytes = field(repr=False)
    summary: dict

    def embed(self, bundle):
        # Only called on the fresh build bundle, before its signature is created.
        # Keep the signed CMS bytes, not a decoded/re-encoded property list.
        destination = bundle / "Contents/embedded.provisionprofile"
        with destination.open("xb") as output:
            output.write(self.cms)
        destination.chmod(0o644)


def load_profile(path, identifier, identity, team, device, now):
    path = Path(path).expanduser()
    require(path.is_file() and not path.is_symlink(), f"Missing or indirect profile for {identifier}: {path}")
    with path.open("rb") as source:
        cms = source.read(MAX_PROFILE + 1)
    require(0 < len(cms) <= MAX_PROFILE, "Provisioning profile exceeds the 1 MiB input bound")
    # stdin preserves the exact single read that will later be embedded. It also
    # avoids creating decoded profiles or certificates outside the owned build.
    result = subprocess.run(["/usr/bin/security", "cms", "-D"], input=cms,
                            capture_output=True, timeout=20)
    require(result.returncode == 0, f"security cms could not decode the profile for {identifier}")
    require(len(result.stdout) <= 4 * MAX_PROFILE, "Decoded provisioning profile exceeds its bound")
    try:
        payload = plistlib.loads(result.stdout)
    except Exception as error:
        raise RuntimeError(f"Invalid decoded provisioning profile for {identifier}") from error
    summary = validate_metadata(payload, identifier, identity, team, device, now)
    summary["profile_sha256"] = hashlib.sha256(cms).hexdigest()
    return Profile(cms, summary)


def mac_provisioning_udid():
    hardware = json.loads(command(["/usr/sbin/system_profiler", "SPHardwareDataType", "-json"], timeout=20))
    rows = hardware.get("SPHardwareDataType", [])
    require(len(rows) == 1 and isinstance(rows[0].get("provisioning_UDID"), str),
            "Cannot identify this Mac's Provisioning UDID; hardware UUID is not a substitute")
    return rows[0]["provisioning_UDID"]


def prepare(args):
    """Read only: no Run, account update, certificate creation, signing or writes."""
    identity = args.identity.upper()
    require(identity == IDENTITY and args.team == TEAM,
            "Use the fixed existing Apple Development fingerprint and team; no alternate signing path")
    identities = command(["/usr/bin/security", "find-identity", "-v", "-p", "codesigning"])
    require(re.search(rf'(?m)^\s*\d+\)\s+{identity}\s+"Apple Development:[^"\n]+"\s*$', identities) is not None,
            "The fixed valid Apple Development identity/private key is unavailable")
    device = mac_provisioning_udid()
    now = datetime.now(timezone.utc)
    return {APP_ID: load_profile(args.host_profile, APP_ID, identity, args.team, device, now),
            EXT_ID: load_profile(args.extension_profile, EXT_ID, identity, args.team, device, now)}


def summary(profiles):
    return dict(identity_sha1=IDENTITY, team=TEAM, metadata_preflight_passed=True,
                amfi_launch_accepted=False,
                profiles={identifier: profile.summary for identifier, profile in profiles.items()})


def verify_embedded(app, proof):
    """Bind installation and mounting to the profiles recorded by the new build."""
    signing = proof.get("signing", {})
    require(signing.get("identity_sha1") == IDENTITY and signing.get("team") == TEAM,
            "Build has no matching provisioning evidence; queue a new provisioned build")
    profiles = signing.get("profiles", {})
    for bundle, identifier in ((app, APP_ID), (app / EXT, EXT_ID)):
        path = bundle / "Contents/embedded.provisionprofile"
        expected = profiles.get(identifier, {})
        require(path.is_file() and not path.is_symlink(), f"Embedded profile is missing for {identifier}")
        require(expected.get("bundle_id") == identifier and digest(path) == expected.get("profile_sha256"),
                f"Embedded profile differs from the recorded build for {identifier}")
