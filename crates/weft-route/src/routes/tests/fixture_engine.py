#!/usr/bin/python3
"""Local controller/child contract fixture. This is not Mihomo or an exit-node test."""
import http.server
import json
import os
import pathlib
import signal
import socket
import socketserver
import sys
import threading
import time
import uuid


def uuidv7() -> str:
    unix_ms = time.time_ns() // 1_000_000
    raw = bytearray(unix_ms.to_bytes(6, "big") + os.urandom(10))
    raw[6] = (raw[6] & 0x0F) | 0x70
    raw[8] = (raw[8] & 0x3F) | 0x80
    return str(uuid.UUID(bytes=bytes(raw)))


directory = pathlib.Path(sys.argv[sys.argv.index("-d") + 1])
config = json.loads((directory / "config.yaml").read_text())
mode_file = directory / "fixture-mode"
mode = mode_file.read_text() if mode_file.exists() else "normal"
if (directory.parent / "hold-next-validation").exists():
    mode = "hold-validation"
for proxy in config["proxies"]:
    if proxy["server"] in ("reject-config.invalid", "wrong-version.invalid"):
        mode = proxy["server"].removesuffix(".invalid")
if "-t" in sys.argv:
    if mode == "hold-validation":
        signal.signal(signal.SIGTERM, signal.SIG_IGN)
        (directory / "validation-pid").write_text(str(os.getpid()))
        while not (directory / "allow-validation").exists():
            time.sleep(0.01)
    sys.exit(1 if mode == "reject-config" else 0)
with (directory.parent / "launch-events").open("a") as events:
    events.write(str(os.getpid()) + "\n")
if mode == "ignore-term":
    signal.signal(signal.SIGTERM, signal.SIG_IGN)
(directory / "pid").write_text(str(os.getpid()))
groups = {
    group["name"]: {"type": "Selector", "all": group["proxies"], "now": "REJECT"}
    for group in config["proxy-groups"]
}
connections = {}
lock = threading.Lock()


def exact(sock, length):
    value = b""
    while len(value) < length:
        piece = sock.recv(length - len(value))
        if not piece:
            raise EOFError()
        value += piece
    return value


def client(sock, listener):
    identity = None
    try:
        assert exact(sock, 3) == b"\x05\x01\x00"
        sock.sendall(b"\x05\x00")
        request = exact(sock, 4)
        assert request[:3] == b"\x05\x01\x00"
        host = None
        if request[3] == 3:
            host = exact(sock, exact(sock, 1)[0])
        else:
            exact(sock, 4 if request[3] == 1 else 16)
        exact(sock, 2)
        with lock:
            allowed = groups[listener["proxy"]]["now"] != "REJECT"
        if not allowed:
            sock.sendall(b"\x05\x02\x00\x01\x00\x00\x00\x00\x00\x00")
            return
        if host == b"pending-handshake.invalid":
            # Mimic Mihomo's ordering: outbound dial/TLS is not yet a tracker.
            # Tests synchronize with this barrier, never infer completion from elapsed time.
            (directory / "handshake-started").write_text("pending")
            while not (directory / "finish-handshake").exists():
                time.sleep(0.01)
        identity = uuidv7()
        with lock:
            connections[identity] = (sock, listener)
        sock.sendall(b"\x05\x00\x00\x01\x7f\x00\x00\x01\x00\x01")
        while True:
            data = sock.recv(4096)
            if not data:
                break
            sock.sendall(data)
    except (OSError, EOFError, AssertionError):
        pass
    finally:
        with lock:
            connections.pop(identity, None)
        sock.close()


def inbound(listener):
    server = socket.socket()
    server.setsockopt(socket.SOL_SOCKET, socket.SO_REUSEADDR, 1)
    server.bind((listener["listen"], listener["port"]))
    server.listen()
    while True:
        sock, _ = server.accept()
        threading.Thread(target=client, args=(sock, listener), daemon=True).start()


class Controller(http.server.BaseHTTPRequestHandler):
    def log_message(self, *_args):
        pass

    def address_string(self):
        return "local"

    def authenticate(self):
        if self.headers.get("Authorization") == "Bearer " + config["secret"]:
            return True
        self.respond(401, {})
        return False

    def respond(self, status, body=None):
        data = json.dumps(body).encode() if body is not None else b""
        self.send_response(status)
        self.send_header("Content-Length", str(len(data)))
        self.end_headers()
        self.wfile.write(data)

    def do_GET(self):
        if not self.authenticate():
            return
        if self.path == "/version":
            self.respond(200, {"version": "bad-version" if mode == "wrong-version" else "v1.19.31"})
        elif self.path.startswith("/proxies/"):
            with lock:
                group = dict(groups[self.path.removeprefix("/proxies/")])
            self.respond(200, group)
        elif self.path == "/connections":
            with lock:
                values = [
                    {"id": key, "metadata": {"inboundName": listener["name"], "inboundPort": str(listener["port"])}}
                    for key, (_sock, listener) in connections.items()
                ]
            self.respond(200, {"connections": values or None})
        else:
            self.respond(404, {})

    def do_PUT(self):
        if not self.authenticate():
            return
        if mode == "control-failure" or (directory / "control-failure").exists():
            self.respond(500, {})
            return
        body = json.loads(self.rfile.read(int(self.headers["Content-Length"])))
        with lock:
            group = groups[self.path.removeprefix("/proxies/")]
            assert body["name"] in group["all"]
            group["now"] = body["name"]
        self.respond(204)

    def do_DELETE(self):
        if not self.authenticate():
            return
        with lock:
            entry = connections.pop(self.path.removeprefix("/connections/"), None)
        if entry:
            try:
                entry[0].shutdown(socket.SHUT_RDWR)
                entry[0].close()
            except OSError:
                pass
        self.respond(204)


def crash_monitor():
    while True:
        if (directory / "crash-now").exists():
            os._exit(7)
        time.sleep(0.02)


class ThreadingUnixHTTPServer(socketserver.ThreadingMixIn, socketserver.UnixStreamServer):
    daemon_threads = True
    allow_reuse_address = True
    server_name = "localhost"
    server_port = 0


if (directory.parent / "record-controller-config").exists():
    unix_path = config.get("external-controller-unix")
    unix_parent_mode = None
    if unix_path:
        unix_parent_mode = os.stat(pathlib.Path(unix_path).parent).st_mode & 0o777
    meta = {
        "external-controller": config.get("external-controller"),
        "external-controller-unix": unix_path,
        "dir_mode": os.stat(directory).st_mode & 0o777,
        "config_mode": os.stat(directory / "config.yaml").st_mode & 0o777,
        "unix_parent_mode": unix_parent_mode,
        "has_secret": bool(config.get("secret")),
    }
    with (directory.parent / "controller-configs.jsonl").open("a") as out:
        out.write(json.dumps(meta) + "\n")

for listener in config["listeners"]:
    threading.Thread(target=inbound, args=(listener,), daemon=True).start()
threading.Thread(target=crash_monitor, daemon=True).start()
if "external-controller-unix" in config:
    unix_path = config["external-controller-unix"]
    try:
        os.unlink(unix_path)
    except FileNotFoundError:
        pass
    ThreadingUnixHTTPServer(unix_path, Controller).serve_forever()
else:
    address, port = config["external-controller"].rsplit(":", 1)
    http.server.ThreadingHTTPServer((address, int(port)), Controller).serve_forever()
