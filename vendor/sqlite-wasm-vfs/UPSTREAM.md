# sqlite-wasm-vfs 0.2.0 provenance

This directory was originally copied from `vendor/sqlite-wasm-vfs` at siuper-core
commit `5adc7a27d662c0c23c9a9611633f391f61cb9c64` and extracted into Weft through
weft-demo. Uncommitted changes from the reference repository were not copied.
The original MIT license, manifest, and source are retained, including the local
fix described below.

- [Upstream repository](https://github.com/Spxg/sqlite-wasm-rs)
- [Published source](https://docs.rs/crate/sqlite-wasm-vfs/0.2.0/source/)
- Published VCS commit: `6ea82fa491abcb9e89965e4e84f342a2c0a1f7b6`
- Upstream directory: `crates/sqlite-wasm-vfs`
- Registry archive SHA256: `7f7a5c9ac229421d577bb5a9bb59048838509958b218dd4e0b3c1214a87c361e`
- Original `src/sahpool.rs` SHA256: `c805a0b99dbd216b569010dc1f29ce34475b483746e78fef4920d30b3de719e2`

## Fix inherited from siuper-core

The SAH-pool handle cleanup and unpause rollback fix changes only `src/sahpool.rs`:
`PendingAccessHandle` closes newly acquired handles that have not entered the
pool if reading the file header fails. `UnpauseRollback` releases acquired
handles when resuming the pool fails or is cancelled, preserving the original
error and paused state so the same Worker can retry.

This behavior follows SQLite's original SAH-pool
[pool concurrency / unpauseVfs contract](https://sqlite.org/wasm/doc/6ee03a052f/persistence.md).
The published Rust port has no other public cleanup API that preserves stored
data: `pause_vfs()` is a no-op while paused, whereas `clear_all()` and
`reduce_capacity()` modify stored files.

The fix adds no public API, changes no dependency versions, and neither deletes
files nor adjusts pool capacity. Weft uses a direct path dependency so separately
generated binding hosts resolve the same source, and excludes this directory
from workspace members.

The reference project's original OPFS regression is
`runBrowserStorageUnpauseFailureGate(root)` in
`packages/unified-async-fixture/browser-storage.mjs`. It tests real file locks,
cleanup after failure, and retries within the same Worker. This is evidence from
the reference project, not a claim that Weft or weft-demo ran that test.
For weft-demo's multi-tab hosting handoff and reopen tests, see the
[pre-extraction validation record](https://github.com/EverglowStudio/weft-demo/blob/0cfb4a0cd7b85fbe595ec3ff30b0f1b6f12ccf1f/docs/VALIDATION.md).
Before updating this dependency, compare upstream fixes and run the relevant
OPFS regressions.

## Large file positions

The `rsqlite-vfs` 0.1 callbacks convert SQLite file positions to `usize`, which
has only 32 bits in the browser. The SAH pool overrides the four callbacks that
carry positions or lengths and passes their 64-bit values through the exact
integer range of the browser API. The pool header and on-disk layout are the
same. The dedicated-worker regression exercises SQLite's registered callbacks
on both sides of 4 GiB and verifies short-read padding.

## Worker handover

The pool owns its access handles exclusively and rejects a second open of
the same file. Weft uses the default `rsqlite-vfs` reserved-lock check so
SQLite can replay a hot rollback journal when a new Worker takes over.
The upstream override always reported a writer and suppressed that recovery.
The dedicated-worker test checks the registered callback. The demo browser
test retries the same command after closing the owner tab during a write.
