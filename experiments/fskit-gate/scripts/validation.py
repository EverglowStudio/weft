#!/usr/bin/env python3
"""Only real mounted syscalls count as FSKit platform evidence."""
import ctypes
import errno
import hashlib
import json
import os
import sys
import unicodedata

from common import Run, atomic_json, load_json


def check(value, message):
    if not value:
        raise AssertionError(message)


class DarwinXattrs:
    """Bounded real FD syscalls, using Xcode 27 sys/xattr.h signatures."""

    def __init__(self):
        self.lib = ctypes.CDLL("/usr/lib/libSystem.B.dylib", use_errno=True)
        fd, name, pointer = ctypes.c_int, ctypes.c_char_p, ctypes.c_void_p
        size, position, options = ctypes.c_size_t, ctypes.c_uint32, ctypes.c_int
        for symbol, arguments, result in (
            ("fsetxattr", [fd, name, pointer, size, position, options], ctypes.c_int),
            ("fgetxattr", [fd, name, pointer, size, position, options], ctypes.c_ssize_t),
            ("flistxattr", [fd, pointer, size, options], ctypes.c_ssize_t),
            ("fremovexattr", [fd, name, options], ctypes.c_int),
        ):
            function = getattr(self.lib, symbol)
            function.argtypes, function.restype = arguments, result

    @staticmethod
    def result(value):
        if value < 0:
            code = ctypes.get_errno()
            raise OSError(code, os.strerror(code))
        return value

    @staticmethod
    def name(value):
        encoded = value.encode("utf-8")
        check(b"\0" not in encoded and 0 < len(encoded) <= 127, "Invalid fixture xattr name")
        return encoded

    def set(self, fd, name, value, options=0):
        check(len(value) <= 65537, "Fixture xattr exceeds the one-byte-over-limit probe")
        check(options in (0, 2, 4), "Only normal, XATTR_CREATE or XATTR_REPLACE is allowed")
        # The owned buffer and encoded name live through the synchronous C call.
        # Empty data still has a non-null allocation; its explicit byte count is zero.
        buffer = ctypes.create_string_buffer(value)
        self.result(self.lib.fsetxattr(fd, self.name(name), buffer, len(value), 0, options))

    def get(self, fd, name):
        buffer = ctypes.create_string_buffer(65536)
        count = self.result(self.lib.fgetxattr(fd, self.name(name), buffer, len(buffer), 0, 0))
        check(count <= len(buffer), "xattr returned a count beyond the supplied buffer")
        return buffer.raw[:count]

    def names(self, fd):
        buffer = ctypes.create_string_buffer(64 * 128)
        count = self.result(self.lib.flistxattr(fd, buffer, len(buffer), 0))
        check(count <= len(buffer), "xattr list exceeded the supplied buffer")
        value = buffer.raw[:count]
        check(not value or value.endswith(b"\0"), "xattr list is not NUL terminated")
        return [name.decode("utf-8") for name in value[:-1].split(b"\0")] if value else []

    def remove(self, fd, name):
        self.result(self.lib.fremovexattr(fd, self.name(name), 0))


def expect_errno(code, operation, message):
    try:
        operation()
    except OSError as error:
        check(error.errno == code, f"{message}: expected errno {code}, got {error.errno}")
    else:
        raise AssertionError(f"{message}: operation unexpectedly succeeded")


def write_all(fd, data):
    offset = 0
    while offset < len(data):
        count = os.write(fd, data[offset:])
        check(count > 0, "Write made no progress")
        offset += count


def save(path, data):
    fd = os.open(path, os.O_CREAT | os.O_TRUNC | os.O_WRONLY, 0o644)
    try:
        write_all(fd, data)
        os.fsync(fd)
    finally:
        os.close(fd)


def contents(path, expected):
    check(path.read_bytes() == expected, f"Content mismatch: {path.name}")
    check(path.stat().st_size == len(expected), f"Length cache mismatch: {path.name}")


def receipt(run, plan, callback="Rename"):
    c = run.call("status")["catalog"]
    check(c["intents"][plan["id"]]["state"] == "applied", "Missing applied intent")
    rows = [e for e in c["events"] if e["operation_id"] == plan["id"] and e["callback"] == callback]
    check(len(rows) == 1, "Applied receipt is missing or duplicated")
    return rows


def publication(run):
    (run.mount / "Library").mkdir()
    (run.mount / "Other").mkdir()
    target = "Library/imported.txt"
    check(not (run.mount / target).exists(), "Negative lookup was not primed")
    check("imported.txt" not in os.listdir(run.mount / "Library"), "Initial directory was not empty")
    data = b"prepared immutable object\n"
    plan = run.plan(target, data)
    check(not (run.mount / target).exists(), "Prepare became visible without a syscall")
    before = sorted(p.name for p in (run.state / "objects").iterdir())
    run.publish(target, plan)
    contents(run.mount / target, data)
    check("imported.txt" in os.listdir(run.mount / "Library"), "Publication did not refresh directory enumeration")
    check(before == sorted(p.name for p in (run.state / "objects").iterdir()), "Publication copied an object")
    receipt(run, plan)
    events = run.call("status")["catalog"]["events"]
    observed = [e["callback"] for e in events if e["operation_id"] == plan["id"]]
    check(observed == ["Prepare", "Create", "Rename"], "Expected durable prepare/create/rename sequence")
    return dict(callbacks=observed, negative_lookup_cleared=True, immutable_object_reused=True)


def local_save(run):
    path = run.mount / "Library/imported.txt"
    fd = os.open(path, os.O_RDWR)
    try:
        os.ftruncate(fd, 0)
        write_all(fd, b"local edited long content")
        os.fsync(fd)
        contents(path, b"local edited long content")
        os.ftruncate(fd, 5)
        os.fsync(fd)
        contents(path, b"local")
    finally:
        os.close(fd)
    node = run.node("Library/imported.txt")
    check(node["size"] == 5, "Catalog length differs after truncate")
    check((run.state / node["data"]).read_bytes() == b"local", "Local durable bytes differ")
    counts = run.call("status")["counts"]
    check(counts.get("write", 0) > 0 and counts.get("setattr", 0) > 0, "No real write/truncate callbacks")
    return dict(growth_and_shrink=True, fsync_syscalls_succeeded=True,
                volume_sync_callbacks_observed=counts.get("sync", 0),
                persistence_boundary="each successful mutation, not inferred from fsync routing")


def replace(run):
    path = run.mount / "Library/imported.txt"
    alias = run.mount / "Other/shared.txt"
    os.link(path, alias)
    save(alias, b"shared")
    contents(path, b"shared")
    old_id = run.node("Library/imported.txt")["id"]
    fd = os.open(path, os.O_RDONLY)
    try:
        old = os.pread(fd, 100, 0)
        for value in (b"update", b"a much longer new version", b"x"):
            plan = run.plan("Library/imported.txt", value)
            run.publish("Library/imported.txt", plan)
            contents(path, value)
            contents(alias, old)
            check(os.pread(fd, 100, 0) == old, "Replacement changed the old FD")
            check(run.node("Library/imported.txt")["id"] != old_id, "Replace retained the wrong file identity")
            receipt(run, plan)
        # Ordinary application's temporary-save pattern, independent of publisher intents.
        temporary = run.mount / "Library/editor-save.tmp"
        save(temporary, b"application safe save")
        os.replace(temporary, path)
        contents(path, b"application safe save")
        contents(alias, old)
        check(os.pread(fd, 100, 0) == old, "Application save changed the old FD")
    finally:
        os.close(fd)
    return dict(same_size_growth_shrink=True, other_entry_preserved=True, old_fd_preserved=True, application_temp_replace=True)


def namespace(run):
    old, new = "Library/imported.txt", "Other/renamed.txt"
    check(not (run.mount / new).exists(), "Prime rename destination negative lookup")
    check("imported.txt" in os.listdir(run.mount / "Library"), "Prime old directory listing")
    check("renamed.txt" not in os.listdir(run.mount / "Other"), "Prime new directory listing")
    plan = run.plan(new, kind="rename", source=old)
    run.publish(new, plan, source=old)
    receipt(run, plan)
    check(not (run.mount / old).exists(), "Old name cached after rename")
    check("imported.txt" not in os.listdir(run.mount / "Library"), "Old directory listing retained renamed entry")
    contents(run.mount / new, b"application safe save")
    fd = os.open(run.mount / new, os.O_RDONLY)
    try:
        plan = run.plan(new, kind="remove")
        run.publish(new, plan)
        receipt(run, plan, "Remove")
        check(not (run.mount / new).exists(), "Name cached after unlink")
        check(os.pread(fd, 100, 0) == b"application safe save", "Unlink invalidated the open FD")
    finally:
        os.close(fd)
    check("renamed.txt" not in os.listdir(run.mount / "Other"), "Enumeration retained removed name")
    return dict(rename_and_unlink_receipts=True, name_cache_updated=True, open_unlink=True)


def links_names_pagination(run):
    folder = run.mount / "Library/pages"
    folder.mkdir()
    for i in range(70):
        fd = os.open(folder / f"entry-{i:03}", os.O_CREAT | os.O_EXCL | os.O_WRONLY, 0o644)
        os.close(fd)
    check(set(os.listdir(folder)) == {f"entry-{i:03}" for i in range(70)}, "Directory pagination omitted/duplicated entries")
    old_id = run.node("Library/pages")["id"]
    moved = run.mount / "Other/moved"
    os.rename(folder, moved)
    check(run.node("Other/moved")["id"] == old_id, "Directory move changed identity")
    check(len(os.listdir(moved)) == 70, "Directory move lost children")
    composed = "caf\u00e9"
    decomposed = unicodedata.normalize("NFD", composed)
    save(moved / composed, b"nfc")
    try:
        fd = os.open(moved / decomposed, os.O_CREAT | os.O_EXCL | os.O_WRONLY, 0o644)
    except OSError as error:
        check(error.errno == errno.EEXIST, "Unexpected normalized collision error")
    else:
        os.close(fd)
        raise AssertionError("Normalization collision silently created a second local name")
    contents(moved / composed, b"nfc")
    link = moved / "loop"
    os.symlink("loop", link)
    check(os.readlink(link) == "loop", "Cycle link is not inspectable")
    try:
        fd = os.open(link, os.O_RDONLY)
    except OSError as error:
        check(error.errno == errno.ELOOP, "Cycle did not stop at ELOOP")
    else:
        os.close(fd)
        raise AssertionError("Self-link unexpectedly resolved")
    os.rename(link, moved / "renamed-loop")
    os.unlink(moved / "renamed-loop")
    check(moved.is_dir(), "Removing a loop removed its containing directory")
    return dict(paged_entries=70, moved_directory_same_identity=True, nfc_collision_preserved=True,
                cycle_is_link=True, native_xattrs=native_xattrs(run),
                graph_directory_occurrences="not implemented in this platform fixture")


def native_xattrs(run):
    folder = run.mount / "xattr-checks"
    folder.mkdir()
    path, alias, temporary = folder / "file.bin", folder / "alias.bin", folder / "editor.tmp"
    save(path, b"original file bytes")
    xa = DarwinXattrs()
    key = "user.weft-p04"
    before = run.node("xattr-checks/file.bin")
    fd = os.open(path, os.O_RDWR)
    try:
        expect_errno(errno.ENOATTR, lambda: xa.get(fd, key), "Missing native xattr")
        expect_errno(errno.ENOATTR, lambda: xa.set(fd, key, b"x", 4), "Replace missing native xattr")
        expect_errno(errno.ENOATTR, lambda: xa.remove(fd, key), "Delete missing native xattr")
        xa.set(fd, key, b"", 2)
        check(xa.get(fd, key) == b"" and key in xa.names(fd), "Empty xattr was treated as absent")
        expect_errno(errno.EEXIST, lambda: xa.set(fd, key, b"x", 2), "Create existing native xattr")
        value = b"native\0binary\xff\x80"
        xa.set(fd, key, value, 4)
        check(xa.get(fd, key) == value, "Binary xattr did not round trip")
        after = run.node("xattr-checks/file.bin")
        check(after["xattrs"][key] == list(value), "Xattr success was not in the durable inode")
        check((after["version"], after["data"], after["size"]) ==
              (before["version"], before["data"], before["size"]), "Xattr changed the content version or data")

        os.link(path, alias)
        linked = os.open(alias, os.O_RDWR)
        try:
            check(xa.get(linked, key) == value, "Hard link did not share inode metadata")
            xa.set(linked, key, b"shared metadata", 4)
            check(xa.get(fd, key) == b"shared metadata", "Hard-link xattr mutation was not shared")
        finally:
            os.close(linked)
        save(temporary, b"replacement file bytes")
        replacement = os.open(temporary, os.O_RDWR)
        try:
            xa.set(replacement, key, b"replacement metadata", 2)
        finally:
            os.close(replacement)
        os.replace(temporary, path)
        os.unlink(alias)
        xa.set(fd, key, b"unlinked metadata", 4)
        check(xa.get(fd, key) == b"unlinked metadata", "Unlinked old FD lost native metadata")
        check(os.pread(fd, 64, 0) == b"original file bytes", "Xattrs changed old FD contents")
    finally:
        os.close(fd)

    durable = b"durable\0native metadata\xff"
    fd = os.open(path, os.O_RDWR)
    try:
        check(xa.get(fd, key) == b"replacement metadata", "Replacement inherited the old inode's xattr")
        large = bytes(range(256)) * 256
        xa.set(fd, "user.weft-p04.large", large, 2)
        check(xa.get(fd, "user.weft-p04.large") == large, "64 KiB xattr did not round trip")
        expect_errno(errno.E2BIG, lambda: xa.set(fd, "user.weft-p04.large", large + b"x", 4), "Oversized xattr")
        check(xa.get(fd, "user.weft-p04.large") == large, "Rejected xattr changed the stored value")
        xa.remove(fd, "user.weft-p04.large")
        expect_errno(errno.ENOATTR, lambda: xa.get(fd, "user.weft-p04.large"), "Deleted native xattr")
        check("user.weft-p04.large" not in xa.names(fd), "Deleted xattr remained in the list")
        run.call("fail_commit", callback="SetXattr")
        expect_errno(errno.EIO, lambda: xa.set(fd, key, durable, 4), "Failed xattr commit")
        check(xa.get(fd, key) == b"replacement metadata", "Failed xattr commit became visible")
        xa.set(fd, key, durable, 4)
        os.fsync(fd)
        check(xa.get(fd, key) == durable, "Xattr retry did not persist")
        names = xa.names(fd)
        check(key in names and len(names) == len(set(names)), "Native xattr list is incomplete or duplicated")
    finally:
        os.close(fd)
    directory = os.open(folder, os.O_RDONLY)
    try:
        xa.set(directory, "user.weft-p04.directory", b"directory metadata", 2)
        check(xa.get(directory, "user.weft-p04.directory") == b"directory metadata", "Directory xattr mismatch")
        xa.remove(directory, "user.weft-p04.directory")
    finally:
        os.close(directory)
    save(folder / "._user-file", b"ordinary user file")
    contents(folder / "._user-file", b"ordinary user file")
    check(set(os.listdir(folder)) == {"file.bin", "._user-file"}, "AppleDouble sidecar exists or an ordinary name was hidden")
    node = run.node("xattr-checks/file.bin")
    check(node["xattrs"][key] == list(durable), "Durable catalog metadata differs")
    counts = run.call("status")["counts"]
    check(all(counts.get(op, 0) > 0 for op in ("get_xattr", "set_xattr", "list_xattrs")), "Native xattr callbacks were not observed")
    atomic_json(run.evidence / "xattr-replay.json", dict(path="xattr-checks/file.bin", id=node["id"], name=key, value=list(durable)))
    return dict(native_callbacks=True, empty_binary_and_64k=True, create_replace_delete_errors=True,
                hard_link_and_old_fd=True, directory_xattrs=True, failed_commit_preserved_value=True,
                no_appledouble_sidecars=True, ordinary_dot_underscore_name_preserved=True)


def xattr_replay(run):
    row = load_json(run.evidence / "xattr-replay.json")
    fd = os.open(run.mount / row["path"], os.O_RDONLY)
    try:
        check(DarwinXattrs().get(fd, row["name"]) == bytes(row["value"]), "Native xattr lost after restart/remount")
    finally:
        os.close(fd)
    node = run.node(row["path"])
    check(node["id"] == row["id"] and node["xattrs"][row["name"]] == row["value"], "Durable xattr inode changed")
    return dict(catalog_inode_preserved=True, native_xattr_preserved=True)


def large_reads(run):
    path = run.mount / "read-boundaries.bin"
    chunk = 65536
    # Nonzero bytes vary across RPC boundaries, exposing zero padding and a
    # repeated first chunk. This bounded fixture crosses three full RPC chunks.
    expected = bytes((index * 29 + (index // chunk) * 7) % 251 + 1 for index in range(3 * chunk + 317))
    fd = os.open(path, os.O_CREAT | os.O_EXCL | os.O_WRONLY, 0o644)
    try:
        for offset in range(0, len(expected), 32768):
            write_all(fd, expected[offset:offset + 32768])
        os.fsync(fd)
    finally:
        os.close(fd)
    node = run.node("read-boundaries.bin")
    stored = (run.state / node["data"]).read_bytes()
    check(node["size"] == len(expected) and stored == expected, "Large-read fixture was not durably written")
    check(path.stat().st_size == len(expected), "Large-read fixture length differs on the mount")
    whole = path.read_bytes()
    check(whole == expected, "Path.read_bytes lost or changed bytes across the RPC boundary")
    sequential, positioned = [], []
    fd = os.open(path, os.O_RDONLY)
    try:
        offset = 0
        for requested in (chunk + 1, chunk + 23, len(expected)):
            actual = os.read(fd, requested)
            check(actual == expected[offset:offset + requested], f"Single read mismatch at {offset} for {requested} bytes")
            sequential.append(dict(offset=offset, requested=requested, returned=len(actual)))
            offset += len(actual)
            check(os.lseek(fd, 0, os.SEEK_CUR) == offset, "Sequential read changed the file position incorrectly")
        check(offset == len(expected), "Sequential reads did not reach the real EOF")
        check(os.read(fd, chunk + 1) == b"", "Sequential read beyond EOF did not return zero bytes")
        os.lseek(fd, 23, os.SEEK_SET)
        for offset, requested in [(0, 0), (0, chunk), (0, len(expected)), (1, chunk + 1),
                                  (chunk - 1, chunk + 3), (chunk, chunk + 1), (chunk + 1, chunk + 7),
                                  (2 * chunk - 1, chunk + 2), (len(expected) - 17, chunk + 1),
                                  (len(expected), chunk + 1), (len(expected) + 1, chunk + 1)]:
            actual = os.pread(fd, requested, offset)
            check(actual == expected[offset:offset + requested], f"Single pread mismatch at {offset} for {requested} bytes")
            check(os.lseek(fd, 0, os.SEEK_CUR) == 23, "pread changed the file position")
            positioned.append(dict(offset=offset, requested=requested, returned=len(actual)))
    finally:
        os.close(fd)
    return dict(fixture_bytes=len(expected), expected_sha256=hashlib.sha256(expected).hexdigest(),
                stored_sha256=hashlib.sha256(stored).hexdigest(), path_read_bytes_sha256=hashlib.sha256(whole).hexdigest(),
                sequential_reads=sequential, positioned_reads=positioned, eof_returned_zero=True)


def ranges(run):
    path = run.mount / "Library/range.bin"
    fd = os.open(path, os.O_CREAT | os.O_EXCL | os.O_RDWR, 0o644)
    try:
        os.ftruncate(fd, 512 * 1024)
        check(os.pwrite(fd, b"tail", 500 * 1024) == 4, "Random write was short")
        check(os.pwrite(fd, b"head", 0) == 4, "Head write was short")
        os.fsync(fd)
        for offset, expected in [(500 * 1024, b"tail"), (0, b"head"), (128 * 1024, b"\0" * 4)]:
            check(os.pread(fd, 4, offset) == expected, "Nonsequential range/sparse read mismatch")
        check(os.pread(fd, 4, 512 * 1024) == b"", "EOF did not return zero bytes")
        try:
            os.ftruncate(fd, 1024 * 1024 + 1)
        except OSError as error:
            check(error.errno == errno.EFBIG, "File budget violation returned the wrong error")
        else:
            raise AssertionError("File budget was exceeded")
        check(os.fstat(fd).st_size == 512 * 1024, "Rejected truncate changed the file length")
    finally:
        os.close(fd)
    return dict(synthetic_sparse_bytes=512 * 1024, nonsequential_pread=True,
                large_reads=large_reads(run),
                video_player_or_network_range_evidence=False)


def conflict(run):
    path = "Library/conflict.txt"
    save(run.mount / path, b"before")
    plan = run.plan(path, b"stale background content")
    run.materialize(path, plan)
    save(run.mount / path, b"new local edit")
    try:
        run.publish(path, plan)
    except OSError as error:
        check(error.errno == errno.EBUSY, "Stale version did not return EBUSY")
    else:
        raise AssertionError("Stale publisher overwrote a local edit")
    contents(run.mount / path, b"new local edit")
    check(run.call("status")["catalog"]["intents"][plan["id"]]["state"] == "materialized", "Conflict was falsely acknowledged")
    return dict(stale_version_rejected=True, local_edit_preserved=True)


def commit_failure(run):
    path = "Library/failure.txt"
    save(run.mount / path, b"before failed commit")
    plan = run.plan(path, b"after retry")
    temporary = run.materialize(path, plan)
    run.call("fail_commit", callback="Rename")
    try:
        run.publish(path, plan)
    except OSError as error:
        check(error.errno == errno.EIO, "Injected commit failure was not EIO")
    else:
        raise AssertionError("Failed catalog commit was reported as a successful rename")
    contents(run.mount / path, b"before failed commit")
    check(temporary.exists(), "Failed rename lost the materialized intent")
    check(run.call("status")["catalog"]["intents"][plan["id"]]["state"] == "materialized", "Failed commit saved a false receipt")
    run.publish(path, plan)
    contents(run.mount / path, b"after retry")
    receipt(run, plan)
    return dict(commit_error_propagated=True, no_false_receipt=True, retry_succeeded=True)


def rename_race(run):
    source, target = "Library/rename-race-source.txt", "Other/rename-race-target.txt"
    save(run.mount / source, b"prepared source")
    plan = run.plan(target, kind="rename", source=source)
    # The target was absent at prepare, but is present in the callback's fresh
    # lookup. Its overItem is valid; that must not authorize an intent overwrite.
    save(run.mount / target, b"new local target")
    source_id, target_id = run.node(source)["id"], run.node(target)["id"]
    try:
        run.publish(target, plan, source=source)
    except OSError as error:
        check(error.errno == errno.EBUSY, "Intent target race did not return EBUSY")
    else:
        raise AssertionError("Prepared rename overwrote a newly created local target")
    contents(run.mount / source, b"prepared source")
    contents(run.mount / target, b"new local target")
    check(run.node(source)["id"] == source_id and run.node(target)["id"] == target_id, "Failed intent changed an entry identity")
    catalog = run.call("status")["catalog"]
    check(catalog["intents"][plan["id"]]["state"] == "prepared", "Rejected rename was acknowledged")
    check(not any(e["callback"] == "Rename" and e["operation_id"] == plan["id"] for e in catalog["events"]), "Rejected rename saved a receipt")
    old = os.open(run.mount / target, os.O_RDONLY)
    try:
        temporary = run.mount / "Other/ordinary-replace.tmp"
        save(temporary, b"ordinary app replacement")
        os.replace(temporary, run.mount / target)
        contents(run.mount / target, b"ordinary app replacement")
        check(os.pread(old, 100, 0) == b"new local target", "Ordinary replacement changed the old FD")
    finally:
        os.close(old)
    return dict(prepared_absence_revalidated=True, new_local_target_preserved=True, ordinary_replace_allowed=True)


def interrupt_publisher(run):
    save(run.mount / "Library/durable.txt", b"saved before abrupt backend loss")
    rows = []
    for state, value in [("prepared", b"prepared only"), ("materialized", b"created before interruption"), ("applied", b"syscall before publisher ack")]:
        path = f"Library/recovery-{state}.txt"
        plan = run.plan(path, value)
        if state == "materialized":
            run.materialize(path, plan)
        if state == "applied":
            # Deliberately omit the publisher's post-syscall acknowledgement read.
            os.replace(run.materialize(path, plan), run.mount / path)
        rows.append(dict(path=path, plan=plan, bytes=list(value), state_before=state))
    atomic_json(run.evidence / "pending-replay.json", rows)
    # The supervisor expects this exit code, then SIGKILLs the independent backend.
    os._exit(77)


def after_crash(run):
    contents(run.mount / "Library/durable.txt", b"saved before abrupt backend loss")
    snapshot = run.call("status")["catalog"]
    for row in load_json(run.evidence / "pending-replay.json"):
        check(snapshot["intents"][row["plan"]["id"]]["state"] == row["state_before"], "Intent state lost on backend restart")
    return dict(saved_data_survived_backend_sigkill=True, pending_states_survived=True, native_xattrs=xattr_replay(run))


def replay(run):
    contents(run.mount / "Library/durable.txt", b"saved before abrupt backend loss")
    for row in load_json(run.evidence / "pending-replay.json"):
        changed = run.publish(row["path"], row["plan"])
        check(changed == (row["state_before"] != "applied"), "Applied operation was not idempotent")
        check(not run.publish(row["path"], row["plan"]), "Repeated replay reissued syscalls")
        contents(run.mount / row["path"], bytes(row["bytes"]))
        receipt(run, row["plan"])
    return dict(normal_remount=True, prepared_and_materialized_replayed=True, lost_publisher_ack_deduplicated=True,
                native_xattrs=xattr_replay(run))


CASES = {"publication": publication, "save": local_save, "replace": replace, "namespace": namespace,
         "links-names-pagination": links_names_pagination, "range": ranges, "large-read": large_reads,
         "xattrs": native_xattrs, "conflict": conflict,
         "commit-failure": commit_failure, "rename-race": rename_race, "interrupt-publisher": interrupt_publisher,
         "after-crash": after_crash, "replay": replay}


if __name__ == "__main__":
    run = Run()
    run.require_mount()
    result = CASES[sys.argv[1]](run)
    print(json.dumps(result, sort_keys=True))
