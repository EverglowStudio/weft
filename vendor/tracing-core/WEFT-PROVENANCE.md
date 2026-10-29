# Weft dependency source

This directory starts from the published `tracing-core 0.1.36` crates.io
package, checksum
`db97caf9d906fbde555dd62fa95ddba9eecfd14cb388e4f491a66d74cd5fb79a`.
Its `.cargo_vcs_info.json` identifies upstream commit
`10a9e838a35e6ded79d66af246be2ee05417136d` in
<https://github.com/tokio-rs/tracing>, subdirectory `tracing-core`.
The upstream MIT license and published sources are retained. The registry
completion marker and standalone lock are omitted. Production roots own
their locks; standalone test resolution creates an ignored local lock.

The callsite registry change follows
<https://github.com/tokio-rs/tracing/pull/3615> at commit
`40d32e12160568f367c04571164a343bd61ec74f`, adapted to the published source.
It replaces the current-thread lookup in the single registered dispatcher
case with owned snapshots of live dispatchers. Subscriber registration and
level callbacks execute outside registry locks. A generation check prevents
stale registration results from publishing a false negative, and a scoped
registration guard handles recursive subscriber consultation.

One local production difference retains the live strong snapshot before
pruning weak entries. A temporary upgrade during pruning therefore cannot
release the last subscriber while the registry write lock is held. The
snapshot outlives that lock. Public APIs and the ordinary cached event path
are unchanged. `Callsite::set_interest` remains inside the registry read
lock for atomic generation checking and publication; `DefaultCallsite`
implements it with an atomic store. This does not promise arbitrary custom
Callsite reentrancy or automatic rebuilding when the last dispatcher drops.

Six regression sources derive from that fixed upstream PR revision. The
cold-callsite test uses a small real Subscriber in place of the unpublished
upstream mock crate. Two local tests cover a thread-dependent dynamic filter
and the last snapshot owner's reentrant Drop. The Drop test does not force
the narrow temporary-upgrade pruning interleaving; that invariant also
depends on the strong-reference lifetime described above.

The normalized manifest explicitly registers these eight tests and reuses
`tracing =0.1.44` with `std` only as a development dependency. Because this
vendor directory is excluded from the parent workspace, its standalone
tests require a crates.io patch pointing back to this exact directory. Check
that the resolved graph contains one tracing-core PackageId before running
them. Three tests also enforce the same Dispatch type at compile time.

Every consuming Cargo root must select this same core source; patches do not
propagate through dependencies. Weft and its independent plugin roots use
relative path patches. Published product roots use the same pinned Weft Git
revision. Existing generated-host patch propagation is reused.

The standalone vendor manifest declares its own empty workspace, so Cargo
resolves its tests without inheriting an enclosing checkout workspace.
