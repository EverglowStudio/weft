#!/usr/bin/env python3
"""Validate production provisioning and sign the inner extension before its host.

Profile decoding validates metadata, not AMFI acceptance. Original Apple-issued
CMS bytes are embedded unchanged. Nothing creates identities or changes accounts.
"""
from __future__ import annotations

import argparse
from dataclasses import dataclass, field
from datetime import datetime, timezone
import hashlib
import json
from pathlib import Path
import plistlib
import re
import subprocess
import sys

from common import APPLE, EXT, command, digest, hashes, require, unsigned_bundle, write_json

IDENTITY = "BA9E5F7FC987E6B9EA69B27D7811FF46FCC5C979"
TEAM = "988X5R3XCJ"
FSKIT = "com.apple.developer.fskit.fsmodule"
MAX_PROFILE = 1024 * 1024


def entitlements(identity, role):
    identifier = identity.identifier(role)
    requested = plistlib.loads((APPLE / f"{role}.entitlements").read_bytes())
    require(requested["com.apple.developer.team-identifier"] == TEAM, "源码 entitlement 团队不匹配")
    requested["com.apple.application-identifier"] = f"{TEAM}.{identifier}"
    return requested


def utc(value, label):
    require(isinstance(value, datetime), f"profile 缺少 {label}")
    return value.replace(tzinfo=timezone.utc) if value.tzinfo is None else value.astimezone(timezone.utc)


def validate_metadata(profile, identity, role, device, now):
    require(isinstance(profile, dict), "profile 不是 property list 字典")
    identifier = identity.identifier(role)
    requested = entitlements(identity, role)
    for key, expected in (("Platform", "OSX"), ("TeamIdentifier", TEAM),
                          ("ApplicationIdentifierPrefix", TEAM)):
        values = profile.get(key)
        require(isinstance(values, list) and expected in values, f"profile 的 {key} 不匹配")
    expires = utc(profile.get("ExpirationDate"), "ExpirationDate")
    require(utc(profile.get("CreationDate"), "CreationDate") <= now < expires, "profile 不在有效期内")
    grants = profile.get("Entitlements")
    require(isinstance(grants, dict), "profile 缺少 entitlement grants")
    app_id = grants.get("com.apple.application-identifier")
    require(app_id == f"{TEAM}.{identifier}" or (role == "Host" and app_id == f"{TEAM}.*"),
            f"profile 未授权构建凭据中的精确标识 {identifier}")
    require(grants.get("com.apple.developer.team-identifier") == TEAM, "profile team 不匹配")
    if role == "Extension":
        require(grants.get(FSKIT) is True, "扩展 profile 未授权 FSKit Module")
    require(requested["com.apple.application-identifier"] == f"{TEAM}.{identifier}" and
            requested["com.apple.developer.team-identifier"] == TEAM, "源码 entitlements 与固定团队不匹配")
    certificates = profile.get("DeveloperCertificates", [])
    require(isinstance(certificates, list) and all(isinstance(item, bytes) for item in certificates),
            "profile 中的证书格式无效")
    require(IDENTITY in {hashlib.sha1(item).hexdigest().upper() for item in certificates},
            "profile 未授权既有 Apple Development 证书")
    devices = profile.get("ProvisionedDevices", [])
    require(isinstance(devices, list) and all(isinstance(item, str) for item in devices)
            and device.upper() in {item.upper() for item in devices}, "profile 未包含本机 Provisioning UDID")
    require(isinstance(profile.get("UUID"), str) and profile["UUID"], "profile 缺少 UUID")
    return dict(bundle_id=identifier, profile_uuid=profile["UUID"], team=TEAM,
                certificate_sha1=IDENTITY, expires_at_utc=expires.isoformat(),
                mac_device_matched=True, fskit_granted=grants.get(FSKIT) is True)


@dataclass(frozen=True)
class Profile:
    cms: bytes = field(repr=False)
    summary: dict

    def embed(self, bundle):
        with (bundle / "Contents/embedded.provisionprofile").open("xb") as output:
            output.write(self.cms)


def load_profile(path, identity, role, device, now):
    path = Path(path).expanduser()
    require(path.is_file() and not path.is_symlink(), f"profile 缺失或经过符号链接：{path}")
    with path.open("rb") as source:
        cms = source.read(MAX_PROFILE + 1)
    require(0 < len(cms) <= MAX_PROFILE, "profile 超出 1 MiB 边界")
    result = subprocess.run(["/usr/bin/security", "cms", "-D"], input=cms, capture_output=True, timeout=20)
    require(result.returncode == 0 and len(result.stdout) <= 4 * MAX_PROFILE, "无法解码 Apple profile")
    summary = validate_metadata(plistlib.loads(result.stdout), identity, role, device, now)
    summary["profile_sha256"] = hashlib.sha256(cms).hexdigest()
    return Profile(cms, summary)


def prepare(args, identity):
    identities = command(["/usr/bin/security", "find-identity", "-v", "-p", "codesigning"], timeout=20)
    require(re.search(rf'(?m)^\s*\d+\)\s+{IDENTITY}\s+"Apple Development:[^"\n]+"\s*$', identities),
            "固定既有 Apple Development identity/private key 不可用")
    hardware = json.loads(command(["/usr/sbin/system_profiler", "SPHardwareDataType", "-json"], timeout=20))
    rows = hardware.get("SPHardwareDataType", [])
    require(len(rows) == 1 and isinstance(rows[0].get("provisioning_UDID"), str),
            "无法取得本机 Provisioning UDID；hardware UUID 不能替代")
    now = datetime.now(timezone.utc)
    return {identity.app_id: load_profile(args.host_profile, identity, "Host", rows[0]["provisioning_UDID"], now),
            identity.extension_id: load_profile(args.extension_profile, identity, "Extension", rows[0]["provisioning_UDID"], now)}


def summary(profiles, identity):
    return dict(identity=identity.receipt(), identity_sha1=IDENTITY, team=TEAM, metadata_preflight_passed=True,
                amfi_launch_accepted=False,
                profiles={identifier: profile.summary for identifier, profile in profiles.items()})


def sign(build, proof, identity, profiles):
    checked, selected, app = unsigned_bundle(build)
    require(checked == proof and selected == identity, "profile 预检期间构建身份或凭据变化")
    for bundle, role in ((app / EXT, "Extension"), (app, "Host")):
        identifier = identity.identifier(role)
        profiles[identifier].embed(bundle)
        path = build / f"{identifier}.entitlements"
        with path.open("xb") as output:
            plistlib.dump(entitlements(identity, role), output)
        command(["/usr/bin/codesign", "--force", "--sign", IDENTITY, "--options", "runtime",
                 "--entitlements", path, bundle], timeout=60)
    command(["/usr/bin/codesign", "--verify", "--deep", "--strict", app], timeout=30)
    for bundle, identifier in ((app / EXT, identity.extension_id), (app, identity.app_id)):
        require(digest(bundle / "Contents/embedded.provisionprofile") == profiles[identifier].summary["profile_sha256"],
                "嵌入的 CMS 字节与预检不匹配")
    write_json(build / "signed.json", dict(identity=identity.receipt(), signing=summary(profiles, identity), bundle_sha256=hashes(app),
                                           bundle_receipt_sha256=digest(build / "bundle.json"),
                                           installed=False, mounted=False))
    print(json.dumps({"signed": True, "installed": False, "app": str(app)}))


def main():
    parser = argparse.ArgumentParser(description="生产 Weft FSKit profile 预检与由内向外签名；不安装或改账号权限")
    parser.add_argument("action", choices=("preflight", "sign"), help="preflight 只读预检；sign 签名既有新构建")
    parser.add_argument("--host-profile", required=True, help="Apple 签发的所选宿主 profile")
    parser.add_argument("--extension-profile", required=True, help="Apple 签发的所选 FSKit 扩展精确标识 profile")
    parser.add_argument("--build", required=True, help="包含 bundle.json 与其指定 .app 的构建目录；预检与签名共用身份")
    args = parser.parse_args()
    build = Path(args.build).expanduser().resolve()
    proof, identity, _ = unsigned_bundle(build)
    profiles = prepare(args, identity)
    if args.action == "preflight":
        print(json.dumps(dict(summary(profiles, identity), bundle_receipt_sha256=digest(build / "bundle.json")),
                         ensure_ascii=False, indent=2))
    else:
        sign(build, proof, identity, profiles)


if __name__ == "__main__":
    try:
        main()
    except Exception as error:
        print(f"FSKit 签名失败：{error}", file=sys.stderr)
        sys.exit(1)
