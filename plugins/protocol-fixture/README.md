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

`tests/action_contract.rs` adds independent source contracts for the explicit
Action unary. Its action fixture owns a real Unix pipe worker, a scratch file
and a release socket for each complete invocation. The provider future owns
the pipe writer; `finish_call` joins EOF/release before removing scratch. The
host result and close must remain pending while those resources are live.
The tests also cover an accepted business error, observer loss, cancellation,
supersede, deadline, a real nonempty-directory cleanup failure, invalid echo,
oversize response, absent capability and process exit after acceptance. Call
and PID counts check that errors do not cause automatic replay or restart;
cleanup success additionally checks real paths and process reaping.

The additional dual-error Action contract combines a real permission-denied
reply or cancellation with the nonempty-directory unlink failure. It checks
both typed causes, pipe/worker completion, process reaping, and identical
retained causes across repeated close and rejected new work. The original
success-plus-cleanup-failure case remains `Error::Cleanup`. The 19 process
contracts retain their timeouts and resource assertions; failed Cancel and
interrupted cleanup waits now also assert `CallCleanup` and retain both causes
across repeated observations. Ordinary business errors with successful cleanup
remain covered by the existing Action contract.

These changes are source-only. The original Action `wiring.patch` enables
Tokio `io-util` for this fixture; the dual-error delta needs no wiring change.
After integration, the build owner can queue both targets serially:

```sh
CARGO_INCREMENTAL=0 cargo test -j 2 --locked --manifest-path plugins/protocol-fixture/Cargo.toml --test action_contract --test process_contract -- --test-threads=1
```

These contracts do not make an HTTP payment or prove external exactly-once
execution. Trove management's durable fence and 32 KiB site request/result contract are
validated in its independent workstream.

The fixture now speaks numeric protocol 2. Its raw service explicitly implements
ObserveProgress binding and the Active-finished terminal; it never relies on a
protocol-1 fallback. The progress process contracts add pre-response Resolve and
Read-future counters, both Read reporting paths, dropped/slow readers, supersede,
malformed binding/payload/sequence, lost/stuck observation and a simultaneous
protocol/Cancel failure. They preserve original byte/credit/owned-reap checks.
These additions are source-only until the central queue builds and runs them.
