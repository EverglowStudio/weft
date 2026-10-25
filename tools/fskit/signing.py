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

from common import APP_ID, APPLE, EXT, EXT_ID, command, digest, hashes, read_json, require, write_json

IDENTITY = "BA9E5F7FC987E6B9EA69B27D7811FF46FCC5C979"
TEAM = "988X5R3XCJ"
FSKIT = "com.apple.developer.fskit.fsmodule"
MAX_PROFILE = 1024 * 1024


def entitlements(identifier):
    name = "Extension" if identifier == EXT_ID else "Host"
    require(identifier in (APP_ID, EXT_ID), "未知生产 bundle identifier")
    return plistlib.loads((APPLE / f"{name}.entitlements").read_bytes())


def utc(value, label):
    require(isinstance(value, datetime), f"profile 缺少 {label}")
    return value.replace(tzinfo=timezone.utc) if value.tzinfo is None else value.astimezone(timezone.utc)


def validate_metadata(profile, identifier, device, now):
    require(isinstance(profile, dict), "profile 不是 property list 字典")
    requested = entitlements(identifier)
    for key, expected in (("Platform", "OSX"), ("TeamIdentifier", TEAM),
                          ("ApplicationIdentifierPrefix", TEAM)):
        values = profile.get(key)
        require(isinstance(values, list) and expected in values, f"profile 的 {key} 不匹配")
    expires = utc(profile.get("ExpirationDate"), "ExpirationDate")
    require(utc(profile.get("CreationDate"), "CreationDate") <= now < expires, "profile 不在有效期内")
    grants = profile.get("Entitlements")
    require(isinstance(grants, dict), "profile 缺少 entitlement grants")
    app_id = grants.get("com.apple.application-identifier")
    require(app_id == f"{TEAM}.{identifier}" or (identifier == APP_ID and app_id == f"{TEAM}.*"),
            f"profile 未授权生产标识 {identifier}；不能沿用 FSKit 实验扩展 profile")
    require(grants.get("com.apple.developer.team-identifier") == TEAM, "profile team 不匹配")
    if identifier == EXT_ID:
        require(grants.get(FSKIT) is True, "生产扩展 profile 未授权 FSKit Module")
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


def load_profile(path, identifier, device, now):
    path = Path(path).expanduser()
    require(path.is_file() and not path.is_symlink(), f"profile 缺失或经过符号链接：{path}")
    with path.open("rb") as source:
        cms = source.read(MAX_PROFILE + 1)
    require(0 < len(cms) <= MAX_PROFILE, "profile 超出 1 MiB 边界")
    result = subprocess.run(["/usr/bin/security", "cms", "-D"], input=cms, capture_output=True, timeout=20)
    require(result.returncode == 0 and len(result.stdout) <= 4 * MAX_PROFILE, "无法解码 Apple profile")
    summary = validate_metadata(plistlib.loads(result.stdout), identifier, device, now)
    summary["profile_sha256"] = hashlib.sha256(cms).hexdigest()
    return Profile(cms, summary)


def prepare(args):
    identities = command(["/usr/bin/security", "find-identity", "-v", "-p", "codesigning"], timeout=20)
    require(re.search(rf'(?m)^\s*\d+\)\s+{IDENTITY}\s+"Apple Development:[^"\n]+"\s*$', identities),
            "固定既有 Apple Development identity/private key 不可用")
    hardware = json.loads(command(["/usr/sbin/system_profiler", "SPHardwareDataType", "-json"], timeout=20))
    rows = hardware.get("SPHardwareDataType", [])
    require(len(rows) == 1 and isinstance(rows[0].get("provisioning_UDID"), str),
            "无法取得本机 Provisioning UDID；hardware UUID 不能替代")
    now = datetime.now(timezone.utc)
    return {APP_ID: load_profile(args.host_profile, APP_ID, rows[0]["provisioning_UDID"], now),
            EXT_ID: load_profile(args.extension_profile, EXT_ID, rows[0]["provisioning_UDID"], now)}


def summary(profiles):
    return dict(identity_sha1=IDENTITY, team=TEAM, metadata_preflight_passed=True,
                amfi_launch_accepted=False,
                profiles={identifier: profile.summary for identifier, profile in profiles.items()})


def sign(args, profiles):
    build = Path(args.build).expanduser().resolve()
    proof = read_json(build / "bundle.json")
    app = build / "WeftFiles.app"
    require(proof["bundle_sha256"] == hashes(app), "待签 App 与构建凭据不匹配")
    require(not (build / "signed.json").exists(), "此构建已有签名记录；保留原记录")
    for bundle, identifier in ((app / EXT, EXT_ID), (app, APP_ID)):
        info = plistlib.loads((bundle / "Contents/Info.plist").read_bytes())
        require(info["CFBundleIdentifier"] == identifier, "bundle identifier 与生产签名不匹配")
        profiles[identifier].embed(bundle)
        path = build / f"{identifier}.entitlements"
        with path.open("xb") as output:
            plistlib.dump(entitlements(identifier), output)
        command(["/usr/bin/codesign", "--force", "--sign", IDENTITY, "--options", "runtime",
                 "--entitlements", path, bundle], timeout=60)
    command(["/usr/bin/codesign", "--verify", "--deep", "--strict", app], timeout=30)
    for bundle, identifier in ((app / EXT, EXT_ID), (app, APP_ID)):
        require(digest(bundle / "Contents/embedded.provisionprofile") == profiles[identifier].summary["profile_sha256"],
                "嵌入的 CMS 字节与预检不匹配")
    write_json(build / "signed.json", dict(signing=summary(profiles), bundle_sha256=hashes(app),
                                           bundle_receipt_sha256=digest(build / "bundle.json"),
                                           installed=False, mounted=False))
    print(json.dumps({"signed": True, "installed": False, "app": str(app)}))


def main():
    parser = argparse.ArgumentParser(description="生产 Weft FSKit profile 预检与由内向外签名；不安装或改账号权限")
    parser.add_argument("action", choices=("preflight", "sign"), help="preflight 只读预检；sign 签名既有新构建")
    parser.add_argument("--host-profile", required=True, help="Apple 签发的生产宿主 profile")
    parser.add_argument("--extension-profile", required=True, help="Apple 签发的生产 FSKit 扩展精确标识 profile")
    parser.add_argument("--build", help="包含 bundle.json 与 WeftFiles.app 的构建目录")
    args = parser.parse_args()
    require(args.action != "sign" or args.build, "sign 需要 --build")
    profiles = prepare(args)
    if args.action == "preflight":
        print(json.dumps(summary(profiles), ensure_ascii=False, indent=2))
    else:
        sign(args, profiles)


if __name__ == "__main__":
    try:
        main()
    except Exception as error:
        print(f"FSKit 签名失败：{error}", file=sys.stderr)
        sys.exit(1)
