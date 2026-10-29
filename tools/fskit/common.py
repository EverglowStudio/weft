"""Production FSKit paths and artifact provenance; no prototype imports."""
from __future__ import annotations

import hashlib
import json
from dataclasses import asdict, dataclass
from pathlib import Path
import plistlib
import re
import subprocess

ROOT = Path(__file__).resolve().parents[2]
APPLE = ROOT / "apple/WeftFSKit"
EXT = Path("Contents/Extensions/WeftFSKit.appex")
MODULE = "WeftMountBridge"


def require(condition, message):
    if not condition:
        raise RuntimeError(message)


@dataclass(frozen=True)
class PackageIdentity:
    app_id: str
    filesystem_type: str
    app_name: str
    display_name: str

    def __post_init__(self):
        require(isinstance(self.app_id, str) and len(self.app_id) <= 240
                and re.fullmatch(r"[A-Za-z0-9-]+(?:\.[A-Za-z0-9-]+)+", self.app_id),
                "app-id 必须是显式反向域名 bundle identifier")
        # Same contract as weft_mount_bridge::FileSystemType; Darwin's native
        # filesystem type has 15 ASCII bytes plus its terminating NUL.
        require(isinstance(self.filesystem_type, str)
                and re.fullmatch(r"[a-z][a-z0-9]{0,14}", self.filesystem_type),
                "filesystem-type 必须匹配 [a-z][a-z0-9]{0,14}")
        require(isinstance(self.app_name, str) and len(self.app_name) <= 255
                and re.fullmatch(r"[A-Za-z0-9][A-Za-z0-9_-]*\.app", self.app_name),
                "app-name 必须是单个 ASCII .app 文件名")
        require(isinstance(self.display_name, str) and 0 < len(self.display_name) <= 128
                and self.display_name == self.display_name.strip()
                and all(character.isprintable() for character in self.display_name),
                "display-name 必须是非空可显示名称")

    @property
    def extension_id(self):
        return self.app_id + ".fs"

    def identifier(self, role):
        require(role in ("Host", "Extension"), "未知 bundle 角色")
        return self.app_id if role == "Host" else self.extension_id

    def receipt(self):
        return dict(asdict(self), extension_id=self.extension_id)

    @classmethod
    def from_receipt(cls, value):
        require(isinstance(value, dict) and set(value) == {
            "app_id", "extension_id", "filesystem_type", "app_name", "display_name"},
            "构建凭据缺少完整包身份；必须重新打包")
        identity = cls(**{name: value[name] for name in
                         ("app_id", "filesystem_type", "app_name", "display_name")})
        require(value["extension_id"] == identity.extension_id, "扩展标识不是宿主标识的 .fs 派生值")
        return identity


DEFAULT_IDENTITY = PackageIdentity("studio.everglow.weft.fskit", "weftfs", "WeftFiles.app", "Weft Files")


def bundle_info(identity, role):
    """Render output metadata without mutating the production source template."""
    info = plistlib.loads((APPLE / f"{role}-Info.plist").read_bytes())
    info["CFBundleIdentifier"] = identity.identifier(role)
    info["CFBundleName"] = identity.display_name
    info["CFBundleDisplayName"] = identity.display_name
    if role == "Extension":
        attributes = info["EXAppExtensionAttributes"]
        attributes["FSFileSystemType"] = identity.filesystem_type
        attributes["FSShortName"] = identity.filesystem_type
        attributes["FSSupportedSchemes"] = [identity.filesystem_type]
        attributes["FSPersonalities"]["WeftFiles"]["FSName"] = identity.filesystem_type
    return info


def verify_bundle_info(app, identity):
    for bundle, role in ((app, "Host"), (app / EXT, "Extension")):
        info = plistlib.loads((bundle / "Contents/Info.plist").read_bytes())
        require(info == bundle_info(identity, role), f"{role} 输出 plist 与构建身份/模板不匹配")


def unsigned_bundle(build):
    proof = read_json(build / "bundle.json")
    identity = PackageIdentity.from_receipt(proof.get("identity"))
    app = build / identity.app_name
    require(app.is_dir() and not app.is_symlink() and app == app.resolve(), "待签 App 路径无效")
    require(not any(path.is_symlink() for path in app.rglob("*")), "待签 App 不允许符号链接")
    require(proof.get("signed") is False, "需要未签名构建凭据")
    require(not (build / "signed.json").exists(), "此构建已有签名记录；保留原记录")
    require(proof["bundle_sha256"] == hashes(app), "待签 App 与构建凭据不匹配")
    verify_bundle_info(app, identity)
    return proof, identity, app


def command(argv, *, cwd=ROOT, env=None, timeout=None):
    result = subprocess.run(list(map(str, argv)), cwd=cwd, env=env, timeout=timeout,
                            text=True, capture_output=True)
    require(result.returncode == 0,
            f"{Path(str(argv[0])).name} 失败（{result.returncode}）：\n{result.stderr[-8192:]}")
    return result.stdout.strip()


def digest(path):
    with Path(path).open("rb") as stream:
        return hashlib.file_digest(stream, "sha256").hexdigest()


def hashes(directory):
    return {str(path.relative_to(directory)): digest(path)
            for path in sorted(directory.rglob("*")) if path.is_file()}


def write_json(path, value):
    # Receipts are written only after their stage succeeds, in a fresh directory.
    with path.open("x") as output:
        json.dump(value, output, ensure_ascii=False, indent=2)
        output.write("\n")


def read_json(path):
    require(path.is_file() and not path.is_symlink() and path.stat().st_size <= 8 * 1024 * 1024,
            f"制品凭据缺失或超出边界：{path}")
    return json.loads(path.read_text())


def fresh_directory(path):
    path = Path(path).expanduser().absolute()
    require(path == path.resolve(), "输出目录不能经过符号链接")
    require(path.is_relative_to(ROOT / ".artifacts"), "输出目录必须位于此源码树的 .artifacts 内")
    require(not path.exists(), "输出目录已存在；保留已有证据并选择新的目录")
    path.mkdir(parents=True, mode=0o700)
    return path
