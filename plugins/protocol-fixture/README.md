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

Run the executable and host contracts from the Weft repository root:

```sh
cargo test --locked --manifest-path plugins/protocol-fixture/Cargo.toml
```

Coverage includes real paging and bounded range bytes, progress/completion,
one-batch discovery and eight-frame read ACK backpressure, cancellation and dropped call futures,
queue/consumer deadlines, global/per-plugin/queue admission limits, clean
shutdown and forced kill, cancellation-safe repeated close, startup failure
cleanup, crash isolation and replacement, buffered response refusal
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

The fixture requires protocol 4. Its raw service implements ObserveProgress binding
and the Active-finished terminal. The progress contracts cover counters before
the first discovery or read frame, both Read reporting paths, dropped/slow readers, supersede,
malformed binding/payload/sequence, lost/stuck observation and a simultaneous
protocol/Cancel failure. They preserve original byte/credit/owned-reap checks.
