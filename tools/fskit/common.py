"""Production FSKit paths and artifact provenance; no prototype imports."""
from __future__ import annotations

import hashlib
import json
from pathlib import Path
import subprocess

ROOT = Path(__file__).resolve().parents[2]
APPLE = ROOT / "apple/WeftFSKit"
APP_ID = "studio.everglow.weft.fskit"
EXT_ID = APP_ID + ".fs"
EXT = Path("Contents/Extensions/WeftFSKit.appex")
MODULE = "WeftMountBridge"


def require(condition, message):
    if not condition:
        raise RuntimeError(message)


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
