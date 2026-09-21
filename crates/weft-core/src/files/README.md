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

P19 direct contract sources use real authenticated TLS/FileService, CAS and
ManagedFiles transfers, wrong identity/size/authentication, corrupted source
content, and client cancellation during an actual stalled HTTP connection.
They were prepared source-only and have not run in the worker. The `files.rs`
public re-export is supplied as a separate integration wiring patch.
