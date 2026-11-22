"""Shared ownership, bounded RPC, and publication helpers for this experiment."""
from __future__ import annotations

import hashlib
import http.client
import json
import os
import re
import subprocess
import time
import uuid
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
ARTIFACTS = ROOT / ".artifacts"
APP_ID = "studio.everglow.weft.p04.gate"
EXT_ID = APP_ID + ".fs"
EXT = Path("Contents/Extensions/WeftP04Gate.appex")
OWNER = "weft-p04-fskit-gate-v1"
FRAME = 4 * 1024 * 1024


def uuidv7_hex() -> str:
    unix_ms = time.time_ns() // 1_000_000
    raw = bytearray(unix_ms.to_bytes(6, "big") + os.urandom(10))
    raw[6] = (raw[6] & 0x0F) | 0x70
    raw[8] = (raw[8] & 0x3F) | 0x80
    return uuid.UUID(bytes=bytes(raw)).hex


def atomic_json(path: Path, value):
    data = (json.dumps(value, indent=2, ensure_ascii=False) + "\n").encode()
    temp = path.with_suffix(path.suffix + ".pending")
    fd = os.open(temp, os.O_CREAT | os.O_WRONLY | os.O_TRUNC, 0o600)
    with os.fdopen(fd, "wb") as out:
        out.write(data)
        out.flush()
        os.fsync(out.fileno())
    os.replace(temp, path)
    fd = os.open(path.parent, os.O_RDONLY)
    try:
        os.fsync(fd)
    finally:
        os.close(fd)


def load_json(path: Path):
    if path.is_symlink() or path.stat().st_size > FRAME:
        raise RuntimeError(f"Invalid owned JSON file: {path}")
    return json.loads(path.read_text())


def digest(path: Path):
    h = hashlib.sha256()
    with path.open("rb") as source:
        for block in iter(lambda: source.read(65536), b""):
            h.update(block)
    return h.hexdigest()


def command(args, timeout=30, **kwargs):
    result = subprocess.run(list(map(str, args)), text=True, capture_output=True, timeout=timeout, **kwargs)
    if result.returncode:
        # Callers passing credentials must capture/redact failures themselves.
        raise RuntimeError(f"{Path(str(args[0])).name} exited {result.returncode}: "
                           f"{result.stdout[-8192:]}{result.stderr[-8192:]}")
    return result.stdout


class Run:
    def __init__(self):
        current = load_json(ARTIFACTS / "current.json")
        self.run = current["run"]
        if not re.fullmatch(r"[0-9a-f]{32}", self.run):
            raise RuntimeError("Invalid run identity")
        self.base = ARTIFACTS / "runs" / self.run
        self.marker = {"owner": OWNER, "run": self.run, "base": str(self.base)}
        self.owned(self.base)
        self.state = self.base / "state"
        self.mount = self.base / "mount"
        self.build = self.base / "build"
        self.evidence = self.base / "evidence"
        self.app = Path("/Applications") / f"WeftP04Gate-{self.run}.app"
        self.built_app = self.build / "WeftP04Gate.app"
        self.binary = self.build / "weft-p04-fskit-gate"
        for path in (self.state, self.build, self.evidence):
            self.owned(path)

    def owned(self, path: Path):
        if path.is_symlink() or path.resolve() != path:
            raise RuntimeError(f"Refusing indirect resource: {path}")
        if load_json(path / "owner.json") != self.marker:
            raise RuntimeError(f"Ownership mismatch: {path}")

    def config(self):
        value = load_json(self.state / "config.json")
        if value["run"] != self.run:
            raise RuntimeError("State identity mismatch")
        return value

    def ready(self):
        ready = load_json(self.state / "ready.json")
        if ready["run"] != self.run:
            raise RuntimeError("Backend identity mismatch")
        return ready

    def call(self, op, **fields):
        ready, config = self.ready(), self.config()
        body = json.dumps(dict(op=op, token=config["control_token"], **fields)).encode()
        if len(body) > FRAME:
            raise ValueError("Request exceeds frame budget")
        conn = http.client.HTTPConnection("127.0.0.1", ready["port"], timeout=10)
        try:
            conn.request("POST", "/control", body, {"Content-Type": "application/json"})
            reply = conn.getresponse()
            data = reply.read(FRAME + 1)
            if reply.status != 200 or len(data) > FRAME:
                raise RuntimeError("Invalid backend response")
            value = json.loads(data)
        finally:
            conn.close()
        if "errno" in value:
            raise OSError(value["errno"], os.strerror(value["errno"]))
        return value["ok"]

    def mounts(self):
        return [line for line in command(["/sbin/mount"]).splitlines()
                if f" on {self.mount} (" in line]

    def require_mount(self):
        lines = self.mounts()
        expected = f"weftp04://127.0.0.1:{self.ready()['port']}/"
        if len(lines) != 1 or not lines[0].startswith(expected) or "weftp04" not in lines[0]:
            raise RuntimeError("The exact owned FSKit mount is not active")
        if self.call("hello")["run"] != self.run:
            raise RuntimeError("Wrong backend")

    def node(self, path=""):
        c = self.call("status")["catalog"]
        node = 2
        for part in Path(path).parts:
            node = next(e["node"] for e in c["entries"] if e["parent"] == node and e["name"] == part)
        return c["nodes"][str(node)]

    def plan(self, path, data=b"", kind="upsert", source=None):
        dest = Path(path)
        parent = self.node(str(dest.parent) if str(dest.parent) != "." else "")["id"]
        source = Path(source or path)
        source_parent = self.node(str(source.parent) if str(source.parent) != "." else "")["id"]
        try:
            old = self.node(str(source if kind != "upsert" else dest))
        except StopIteration:
            old = None
        content = self.call("stage", bytes=list(data)) if kind == "upsert" else {"hash": "", "size": 0}
        plan = dict(id=uuidv7_hex(), kind=kind, parent=parent, name=dest.name,
                    source_parent=source_parent, source_name=source.name,
                    expected_id=None if old is None else old["id"],
                    expected_version=None if old is None else old["version"], **content)
        before = self.call("status")["catalog"]["entries"]
        self.call("prepare", plan=plan)
        if self.call("status")["catalog"]["entries"] != before:
            raise AssertionError("Preparing intent changed the visible namespace")
        return plan

    def materialize(self, path, plan):
        self.require_mount()
        temporary = self.mount / Path(path).parent / (".p04-" + plan["id"])
        if not temporary.exists():
            fd = os.open(temporary, os.O_CREAT | os.O_EXCL | os.O_RDWR, 0o644)
            try:
                os.ftruncate(fd, plan["size"])
                os.fsync(fd)
            finally:
                os.close(fd)
        if temporary.stat().st_size != plan["size"]:
            raise AssertionError("Kernel length differs from prepared content")
        return temporary

    def publish(self, path, plan, source=None):
        self.require_mount()
        receipt = self.call("prepare", plan=plan)
        if receipt["state"] == "applied":
            self.verify_visible(path)
            if source is not None:
                self.verify_visible(source)
            return False
        # No backend connection/lock is held while the syscall reenters FSKit.
        if plan["kind"] == "upsert":
            os.replace(self.materialize(path, plan), self.mount / path)
        elif plan["kind"] == "rename":
            os.rename(self.mount / source, self.mount / path)
        else:
            os.unlink(self.mount / path)
        state = self.call("status")["catalog"]["intents"][plan["id"]]["state"]
        if state != "applied":
            raise AssertionError("Syscall succeeded without a durable callback receipt")
        self.verify_visible(path)
        return True

    def verify_visible(self, path):
        # A durable callback receipt alone does not establish kernel visibility
        # after an uncertain reply. Detect divergence instead of silently replaying
        # a no-op; explicit remount is the fixture's recovery boundary in that case.
        try:
            expected = self.node(path)
        except StopIteration:
            expected = None
        try:
            actual = os.stat(self.mount / path, follow_symlinks=False)
        except FileNotFoundError:
            actual = None
        matches = (expected is None and actual is None) or (
            expected is not None and actual is not None and actual.st_ino == expected["id"]
            and (expected["kind"] != "file" or actual.st_size == expected["size"]))
        if not matches:
            raise RuntimeError("Callback catalog and kernel view differ; preserve evidence and explicitly remount before replay")
