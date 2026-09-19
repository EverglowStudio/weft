# Independent plugin process fixture

This is a separate Cargo workspace and binary that depends only on the public
SDK for its normal plugin implementation. Its additional Connect/hyper code
is an intentionally invalid wire peer used to test host boundary checks.
`weft-plugin-host` is a test-only dependency. No Item, SQL, Loro, CAS or ingest
implementation is linked or simulated.

The deterministic provider exposes 257 stable file identities in bounded
pages and streams synthetic bytes in chunks. Tests spawn the built binary,
use real Connect over Unix sockets, and verify that children are reaped and
owned socket directories are removed. Optional marker files contain only
fixture PID/socket/control events, never credentials or media payloads.

From the Weft repository root, the build owner should run these commands
serially against the existing shared target cache. This implementation worker
has not run a build or test. Lockfile updates are left to the integration
owner because the shared Cargo graph is being edited by several worktrees.

```sh
# Resolve new root members while preserving the existing locked dependencies.
CARGO_INCREMENTAL=0 cargo metadata --offline --format-version 1 > /dev/null
# The independent fixture has its own new lockfile.
CARGO_INCREMENTAL=0 cargo generate-lockfile --offline --manifest-path plugins/protocol-fixture/Cargo.toml

# An independently buildable real executable, without core/storage/providers.
CARGO_INCREMENTAL=0 cargo build -j 2 --locked --manifest-path plugins/protocol-fixture/Cargo.toml
CARGO_INCREMENTAL=0 cargo test -j 2 --locked --manifest-path plugins/protocol-fixture/Cargo.toml --test process_contract -- --test-threads=1
CARGO_INCREMENTAL=0 cargo clippy -j 2 --locked -p weft-plugin-sdk -p weft-plugin-host --all-targets -- -D warnings
```

Set `CARGO_TARGET_DIR` externally to the central cache; do not copy a target
directory or build the worktree concurrently with another platform worktree.
Initialize the pinned Connect submodule in the integrated source checkout
before running Cargo. No fixture binary, target directory or runtime data
belongs in Git.

Coverage includes real paging and bounded range bytes, progress/completion,
8-frame cumulative ACK backpressure, cancellation and dropped call futures,
queue/consumer deadlines, global/per-plugin/queue admission limits, clean
shutdown and forced kill, cancellation-safe repeated close, startup failure
cleanup, crash isolation and replacement, buffered unary response refusal
after replacement, failed/timed-out Cancel RPC propagation and process reaping
before return (including interrupted/retried cleanup waits), SDK
version/lease/attempt refusal, cross-process-instance lease fencing,
externally managed development sockets,
and invalid wire sequence/attempt/size/page/end-of-stream rejection. These
are protocol/process checks, not actual provider/NAS/download/ingest evidence.
