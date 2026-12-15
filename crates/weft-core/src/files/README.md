# Fixed remote files

`fixed_file_remote(client: Client, expected: Manifest)` returns
`FileResult<Arc<dyn FileRemote>>`. It reuses the client's existing authenticated
transport/configuration, validates the expected hash/size, rejects direct
clients without a transport, and binds every request to that hash. The remote
manifest must equal the expected manifest. Each RPC has the existing 30-second
bound and observes the client lifetime. Item file selection uses this same
implementation; there is no second download protocol or CAS writer.

Pass the remote to the existing `ManagedFiles::download` and await the returned
transfer. Cancelling a transfer requires awaiting its cleanup; dropping an
observer does not cancel owned work. The wrapper is a network constraint, not
proof of local durability. An already-present CAS object can be reused without
network calls, so callers must still validate the exact local size and complete
readiness for the requested receipt. `ManagedFiles::ready_path(hash)` fully
reverifies content and durable publication; `open_reader(hash).manifest()`
provides the pinned size but opening alone does not scan the full file.

File integration direct contract sources use real authenticated TLS/FileService, CAS and
ManagedFiles transfers, wrong identity/size/authentication, corrupted source
content, and client cancellation during an actual stalled HTTP connection.
They were prepared source-only and have not run in the worker. The `files.rs`
public re-export is supplied as a separate integration wiring patch.

# Owned streaming candidates

`FileStore::create_owned_file(path, size)` creates a new inode and returns an
opaque `OwnedFileWriter`. The data inode is created under CAS's private staging;
`path` is its same-device recovery hard link, or a concurrently written recovery
mirror across devices and in Android and HarmonyOS apps. The caller must exclusively own its staging directory
and every alias until publication and scratch cleanup; it must not reopen the
file for writing. No existing source is adopted. Independently mutable sources
continue to use `import_file_cancellable`, including both original verification
scans. Writeback's `seal_owned_file_cancellable` retains its stopped-source contract.

The writer has no exposed descriptor, mutable path, seek or digest setter. It
shares the existing manifest builder with writeback/import: whole BLAKE3 and 256 KiB
chunk hashes are accumulated while writing, and each digest goes straight to
the WEFTFL02 table. Memory is independent of file size. A failed write poisons
the candidate; exact length, write shutdown and blob/table/parent durability are
required before `finish` returns `OwnedFile`. That type is not cloneable or
constructible from a `Manifest`, and it is not CAS publication or SQL Ready.

After committing its own intent, the caller moves the candidate into
`ManagedFiles::seal_owned_stream_cancellable`. This retains writeback's writer lock,
identity checks, existing-object
verification and manifest-first/no-clobber publication, directly publishing the
stopped CAS inode. It does not reread a new object. Existing/raced-in objects still
receive complete validation. When the configured recovery directory is on another
device, the bounded writer also writes and syncs that recovery mirror. Both writes
are counted; there is no second hash or read pass. Android and HarmonyOS use a
recovery mirror. Their app sandboxes restrict hard links, so the store atomically moves
private staging names with `RENAME_NOREPLACE`. This preserves the original import
and recovery files. A transfer keeps a separate, compact progress table until
the object is durable. Other platforms select the mirror only on CrossesDevices
and propagate other link and I/O errors.

Raw scratch retains its original name on success, cancellation and failure, so
the caller's reservation catalog and explicit recovery stay authoritative.
The caller removes it only after publication/withdrawal permits cleanup. A
restart loses the live candidate; recovering raw scratch requires ordinary
import, and existing CAS requires `ready_path` verification. No persistent trust
flag, new manifest encoding, schema or compatibility path is introduced. Private
CAS working names are cleaned on ordinary drop. Their fixed-width names are
derived from the canonical recovery path, so after abrupt process death the
caller can use `discard_owned_file(path)` once that stage's writer/seal has joined.
This removes only its two private work files, before unlinking raw scratch and
releasing its reservation. It is not a scan or CAS garbage collection. The path
key is neither a content identity nor a diagnostic label. Cleanup remains callable
during ManagedFiles shutdown and propagates real IO errors.

ManagedFiles hands the exclusive writer to the caller's blocking worker, like
it hands a reader to its consumer. The caller owns writing, bounds its writers
and must stop/join them before closing ManagedFiles; durable ingest's existing runtime
already provides this order and its one-frame channel. Runtime close makes
subsequent writes/finish fail, but does not claim to join a worker owned by the
caller. Queued sealing is fully owned by the existing actor: dropping a reply
does not drop its blocking work, and close cancels/drains that work normally.

The file I/O observation same-device source contracts assert whole/chunk 1/1, content reads 0,
writes 1x and copies 0 for a new stream; dedup/cross-device/recovery report their
actual additional work. These are candidate assertions, not performance results.
Central validation and the fixed before/after samples remain required.

## Offline adoption of one immutable object on Unix

Run `cargo run --locked --manifest-path tools/weft-bench/Cargo.toml --bin cas_adopt -- CAS_ROOT IMMUTABLE_SOURCE BLAKE3 BYTES` from the Weft repository. The source inode must stay immutable while either store retains a link. The command prints `linked` or `reused` in its JSON receipt.

`FileStore::adopt_immutable_object` verifies the declared length and whole BLAKE3, generates a WEFTFL02 table of 256 KiB chunk hashes, and publishes through the CAS writer for that hash. A new object shares the source device and inode. An existing object keeps its inode after full verification. Conflicting bytes or tables fail without replacement. A different source device returns the filesystem cross-device error. Retry the same hash after interruption to reclaim its adoption scratch and finish publication.
