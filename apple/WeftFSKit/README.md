# Weft Files FSKit adapter

Production macOS 27 source for `studio.everglow.weft.fskit` and the embedded
`studio.everglow.weft.fskit.fs` extension. The system file-system type and URL
scheme are `weftfs`. The containing app is **Weft Files**.

The adapter imports **WeftMountBridge**, generated from the actual
`crates/weft-mount-bridge` UniFFI metadata by the generator in the same Weft
checkout. No generated declaration is maintained here. There is no dependency on
the P04 executable, prototype store, JSON RPC, or a second Swift business model.

`Extension.swift` supplies `UnaryFileSystemExtension` and
`FSUnaryFileSystemOperations`. `Volume.swift`, `Namespace.swift` and `IO.swift`
implement the public `FSVolume.Handler`, `ReadWriteHandler`, `DataCacheHandler`
and `XattrHandler` protocols. The containing app uses the public
`FSClient.openFileSystemExtensionsSettings` entry point. Packaging and the exact
central commands are in [tools/fskit](../../tools/fskit/README.md).

## Native lifetime and ordering

`WeftItems` holds only native objects indexed by FileId. Ordinary file aliases
share an FSItem. Rust supplies distinct directory-occurrence identities. Each
FSItem has an immutable Rust-allocated native ID; rename and replacement never
redirect an old FSItem or open reader by path. SDK parent/name operands are sent
separately to Rust's actual-callback helpers.

`Snapshot.retainId` is an optional, exact host acquisition token. GetRoot,
Lookup, and every `MutationResult.item` carry a fresh token. Parent/over-item,
attribute, and directory-page snapshots carry none. `Applied.entry` preserves
the P16 publication result and shares the mutation item's token only when their
identities match; otherwise it has no token. In particular, reproject retirement
and discard-new remove a temporary object while the publication result refers
to the installed or restored object. Swift always consumes `mutation.item`,
including its actual removed-object tombstone, and ignores `Applied.entry` for
native delivery. Rust's `retainItem` binds the original token permanently to the
allocated native ID.
When reusing an FSItem, synchronous `selectSnapshot` takes ownership of the
incoming surplus token and queues its exact occurrence/token for release.
The bounded queue, in-flight releases, and retained cleanup errors live in Rust.
Swift does not keep a token or cleanup table.

Bootstrap's root has no native token. Probe and volume initialization create no
native root object. The host holds a separate session-root pin. Activation uses
`rootItem` (the existing GetRoot RPC) to acquire a fresh token, then constructs
and delivers its FSItem under the native items lock.

The same `NSLock` covers Rust's synchronous snapshot selection, complete
`FSItem.Attributes` construction, native item delivery, and `tryReclaim`.
Snapshot sequence/high-water state and enumeration cookies belong to Rust.
The lock never spans I/O or an `await`. A successful `tryReclaim` removes the
native object under that lock, then reclaims that specific Rust native ID
outside the lock. Future OS reclaim does not delay the current callback reply.

Create, rename, remove, and publisher cycle-link creation use explicit SDK reply
blocks. Exact operands are frozen at handler entry. Rust captures an optional
publisher ticket once; reserved `.weft-publish-UUID[-new|-old]` names are never
treated as ordinary writes, and ordinary writes are never classified by FileId.
`NativeReply.swift` retains one block and one completion. Duplicate delivery
awaits that completion. SQL errors invoke the actual block with an error too.
The foreign async method returns only after block invocation, the attributes/
reclaim lock's release, and release of that invocation's captures. Rust then
awaits `drainNativeRetains` on both delivery success and failure before sending
Complete with the original full Begin payload. Ordinary mutations, lookup and
activation await the same drain after the real native block and keep their
native callback lease until it finishes. The drain joins queued and in-flight
token releases, remains available while stopping, and never waits on its own
callback tracker or future OS reclaim. Creating a future, losing an observer,
a disconnected IPC channel, or a deadline is not completion proof.

If native result construction fails after creating an FSItem, the same locked
delivery scope invokes `tryReclaim` on that still-undelivered object and removes
it from the native map. It replies with the actual error once, exits the lock,
then awaits reclaim of that exact native ID before the retained foreign future
can finish. Only the current invocation's native ID and error cross this cleanup
boundary. A later reclaim or drain error remains a typed Rust failure; it never
causes a second OS reply or turns failed cleanup into successful completion.

`NativeProcessIdentity` reads its PID and kernel start time with public
`proc_pidinfo(PROC_PIDTBSDINFO)` and adds one process-wide launch nonce. The
external Rust host supervises that instance with `kqueue`/`NOTE_EXIT`; the
extension cannot prove its own exit. `nativeReady` is a native mount callback,
not evidence that the OS mount succeeded. External typed Attach follows actual
mount success. Normal unmount awaits Rust admission stop, retained-reply drain,
and detach with Connect still alive. The SDK's later deactivation does no I/O.
`NativeCallbacks` counts at most 64 live native handlers, including the gap
between a returned Rust DTO and the actual SDK block. It stops ordinary native
admission, drains existing callbacks, awaits Rust detach while publisher replies
remain admissible, and drains once more. This count is not a business queue or
a condition that the current reply waits on before Complete.

## Supported boundary

The intended acceptance scope is an ordinary file library: Finder copy/new
folder, TextEdit create/edit/save/replacement, rename/move/unlink, attributes,
xattrs, and mounted media reads. This is not an APFS implementation or a claim
about arbitrary development workspaces. Arbitrary POSIX hard-link and symlink
creation returns `ENOTSUP`; graph aliases and publisher-created cycle links
retain their existing semantics.

Reads request at most 256 KiB and fill the SDK buffer across block boundaries.
A short verified P14 block is not EOF. Only the fixed reader's size permits a
short FSKit read. One native write consumes its entire supplied buffer through
sequential Rust writes of at most 256 KiB. The offset advances by each actual
Rust write count; success reports the full native length and the last real
snapshot. The callback lease spans every awaited write and result construction.
A zero-length write reads current attributes without mutating content. Invalid
ranges fail before writing; zero progress or an oversized Rust count fails with
`EIO`. A later RPC or native-result failure returns the real error, with earlier
applied chunks left intact, rather than reporting a successful short write.
There is no FSKit continuation guarantee for the unconsumed tail of a successful
write reply. Rust owns the P14/P15 handles, persistence, fsync/flush, sealing,
and first close error. `DataCacheHandler` grants `noCache` and receives a single
final close after all kernel references are gone. That close has no error
return; successful write replies therefore rely on Rust's durable write
contract. A volume sync callback is implemented but is not proof that a
particular application or file-level `fsync` actually invokes it.

Size goes through P15. Node-local mode, owner, supported flags and times, and
exact xattr bytes go through the catalog. Only attributes successfully consumed
by Rust are marked consumed. Xattrs use the ordinary SDK interface, with no
limited-name list: at most 64 KiB per value, 128 names per FileId, and the Rust
catalog's 256 KiB aggregate budget. Empty values remain distinct from missing
attributes. File aliases share metadata and xattrs. Unsupported flags report an
error rather than pretending to enforce immutable/compressed semantics.

The SDK's `mode` can contain a complete POSIX mode: native-ui-03 actually supplied
`0100644` for an existing regular file. The adapter accepts permission-only modes
or `S_IFREG`/`S_IFDIR`/`S_IFLNK` plus permissions, checks any type against the same
immutable native ID's current Rust entry, and passes only `07777` to the catalog.
The type check uses `getItem` outside the Items lock and within the same callback
lease, before the attribute mutation. No type or metadata is cached in Swift.
Create checks the SDK create operand and any explicit request type instead.
Mismatched types, other type encodings, and bits outside `S_IFMT | 07777` return
`EINVAL`; the ordinary read-only `.type` guard is unchanged. Permission-only
requests need no extra lookup. The converter does not alter the SDK request or
mark attributes consumed before the existing successful result boundary.
The unchanged diagnostic field `mode_invalid` records raw bits outside `07777`,
including a valid type; it is historical input evidence, not the new rejection
predicate. Earlier diagnostic artifacts remain unchanged.

## Central acceptance still required

These are source-level contracts, not results of a build or live mount. The
remaining P18 acceptance must use generated bindings and the signed production
extension, and preserve its artifact hashes and actual observed callbacks:

| Contract | Required observation |
| --- | --- |
| Native delivery/reclaim ordering | Real lookup/create delivery races with `tryReclaim`; old exact-token reclaim cannot release a new acquisition; alias surplus tokens drain; failed result construction reclaims its undelivered FSItem before callback completion |
| Root lifetime | Probe/bootstrap consume no native token; activation acquires a fresh root token separate from the session-root pin |
| Two-phase publication | Pause the actual native reply/cleanup; Begin returns SQL DTO while the publisher task remains pending; Complete and task drain follow actual return |
| Error and drop paths | SQL error reaches the real SDK block, dropped observer retains reply work, duplicate Begin does not rerun SQL, disconnect/deadline never becomes success |
| Process exit | Kill the recorded extension instance, observe its actual OS exit, retain typed ReplyLost, then drain host resources; PID/start/nonce mismatch is not accepted |
| Identity | Same-file aliases share FileId; rename affects one occurrence; replacement changes the target identity while another alias and old open reader keep their old object |
| I/O | Unaligned reads crossing 256 KiB boundaries, large SDK buffers, true EOF, fixed-version reads during replacement, sparse/truncate, write/close/reopen bytes |
| Complete native writes | Record the actual native input length and reply count for 256 KiB, 256 KiB + 1, and 1 MiB buffers; every Rust payload stays at most 256 KiB with contiguous offsets and the exact final tail. Finder copying the 3,066,033-byte MP4 must preserve length and SHA after close/reopen. Zero length performs no write; overflow fails before any chunk; an error after an applied chunk remains an error and the callback lease lasts through its completion. These observations remain pending central execution. |
| Ordinary metadata | FinderInfo and empty xattrs, create/replace/delete errors, aggregate limit, mode/flags/timestamps, non-file size request, local durability |
| POSIX mode conversion | Run the direct SDK contract below, then repeat the actual Finder MP4 copy: full `0100644` must reach a successful native result with mode consumed, retain the item's file type, and preserve the mounted length/SHA after close/reopen. Reject mismatched types, unknown bits and unsupported type encodings without an attribute mutation. Actual Finder validation remains pending. |
| Actual applications | Finder copy/new folder/rename/trash, TextEdit new/edit/save/replacement, IINA open/seek/close on the mounted file; capture visible application outcomes |
| Shutdown | Stop ordinary admission, keep callback/Complete transport alive through actual drain, normal unmount/reclaim/deactivate, repeated close retaining the first error |

Do not substitute direct Rust calls, prototype tests, a platform compile, or a
constructed Swift callback for those native/runtime observations. These checks
continue the existing P18 acceptance and do not introduce another review round.

`Contracts/AttributeMode.swift` directly exercises the production converter with
real SDK requests: the observed full regular-file mode, all permission bits,
file/directory/cycle-link type matches and mismatches, all other `S_IFMT`
encodings, high unknown bits, create operand consistency, unchanged read-only
and time guards, and the original consumed/non-file-size behavior. It is source
prepared for central execution, not an executed test or a mounted result.
The production packaging glob excludes this subdirectory. In the central queue,
from the Weft repository root, set `P18_BINDINGS` and `P18_BUNDLE` to the same
formal generation/bundle pair and `P18_MODE_OUT` to a new artifact directory:

```sh
mkdir "$P18_MODE_OUT"
xcrun swiftc -parse-as-library -j 2 -swift-version 5 \
  -sdk "$(xcrun --sdk macosx --show-sdk-path)" \
  -target "$(uname -m)-apple-macos27.0" \
  -module-cache-path "$P18_MODE_OUT/module-cache" \
  -I "$P18_BINDINGS" -I "$P18_BUNDLE/module" \
  -Xcc "-fmodule-map-file=$P18_BINDINGS/WeftMountBridgeFFI.modulemap" \
  apple/WeftFSKit/NativeSupport.swift apple/WeftFSKit/Attributes.swift \
  apple/WeftFSKit/Contracts/AttributeMode.swift \
  "$P18_BUNDLE/module/WeftMountBridge.o" "$P18_BINDINGS/libweft_mount_bridge.a" \
  -framework FSKit -framework Security -framework SystemConfiguration \
  -lresolv -liconv -o "$P18_MODE_OUT/attribute-mode-contract"
"$P18_MODE_OUT/attribute-mode-contract"
```

Public SDK references: Apple's [FSKit passthrough sample](https://developer.apple.com/documentation/fskit/building-a-passthrough-file-system),
[UnaryFileSystemExtension](https://developer.apple.com/documentation/fskit/unaryfilesystemextension),
[tryReclaim](https://developer.apple.com/documentation/fskit/fsitem/tryreclaim(_:)),
and [FSWriteFileResult](https://developer.apple.com/documentation/fskit/fswritefileresult/init(byteswritten:itemattributes:freespace:)).
The checked local headers are the macOS 27 SDK's `FSVolume.h`,
`FSVolumeHandlerResult.h`, `FSItem.h`, `FSVolumeDataCacheHandler.h`, and Darwin's
`sys/_types/_s_ifmt.h`. This SDK exposes the property as
[`FSItem.Attributes.mode`](https://developer.apple.com/documentation/fskit/fsitem/attributes/mode);
it does not expose a property named `posixMode` in these headers or its Swift interface.
