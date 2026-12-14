# Weft Files FSKit adapter

Production macOS 27 source for `studio.everglow.weft.fskit` and the embedded
`studio.everglow.weft.fskit.fs` extension. The system file-system type and URL
scheme are `weftfs`. The containing app is **Weft Files**.
The packaging tool can explicitly select the isolated **Weft VQ3 Gate** test
identity, `studio.everglow.weft.p04.gate` / `.fs`, output `WeftVQ3Gate.app`, and
type/scheme `weftvq3`. It renders output plists from these same templates; the
old experiment package/container and daily production installation are preserved.
`bundle.json.identity` controls both packaging and profile/signing checks.
The host displays its package name. The extension reads `FSFileSystemType` from
its own Info.plist, requires matching `FSShortName` and `FSSupportedSchemes`, and
passes that type to the generated Rust `connect` constructor and volume statfs.
Rust validates the expected type and resource scheme before connecting. Missing
or inconsistent package configuration has no `weftfs` fallback.

The adapter imports **WeftMountBridge**, generated from the actual
`crates/weft-mount-bridge` UniFFI metadata by the generator in the same Weft
checkout. No generated declaration is maintained here. There is no dependency on
the FSKit platform experiment executable, prototype store, JSON RPC, or a second Swift business model.

`Extension.swift` supplies `UnaryFileSystemExtension` and
`FSUnaryFileSystemOperations`. `Volume.swift`, `Namespace.swift` and `IO.swift`
implement the public `FSVolume.Handler`, `ReadWriteHandler`, `DataCacheHandler`
and `XattrHandler` protocols. The containing app uses the public
`FSClient.openFileSystemExtensionsSettings` entry point. Packaging and the exact
central commands are in [tools/fskit](../../tools/fskit/README.md).

## Native lifetime and ordering

The frozen-generation candidate maps both CycleLink and GenerationLink to the
SDK symlink type; the public generation boundary therefore reports a link under
lstat/d_type while ordinary path traversal follows it into a directory. Each
enumeration handler obtains a Rust directory callback lease, packs bounded pages,
and ends the lease before returning. UniFFI protects acquisition through delivery
and the explicit return, even if the calling task is cancelled. Page reads
remain cancellable. The native callback stays admitted until return completes.
Swift logs only typed resource sites and numeric counts. See the
[non-mount handoff contract](../../tools/fskit/README.md#directory-handoff-contract).
Swift stores no generation history. Every
new callback, including partial-page replay, checks the activation in Rust;
cross-generation cookies fail InvalidDirectoryCookie. This source requires newly
generated bindings and a matching host.

Directory enumeration uses names and IDs; attributes are supplied through the
normal item-attribute handler. Any non-nil attribute request returns `ENOTSUP`
before acquiring a directory lease, issuing a cookie, or packing any entry,
selecting Darwin's `readdir` + `getattr` fallback for `getattrlistbulk`. No
partial attribute batch is reported as successful EOF. On macOS 27 (`26A428`),
the native FSKit bulk attribute packer returns `EINVAL` on buffer-boundary
splits of mixed directories (reproduced on a 616-entry directory across
arbitrary `getattrlistbulk` buffer sizes, Foundation's content-type and
file-resource-ID keys, and `FileManager.contentsOfDirectory` with
`.skipsHiddenFiles`); returning `ENOTSUP` returns the full, identical set. Test
Foundation enumerators and array listings, arbitrary `getattrlistbulk` buffer
sizes, and Finder before enabling native bulk mode.

`WeftItems` holds only native objects indexed by Rust-allocated native ID. Every
item-returning delivery first calls `retainItem`; Rust deduplicates the exact
`(FileId, nativeIncarnation)` identity and owns its metadata high-water mark.
Aliases within one incarnation therefore share an FSItem. Remote publication
can deliver a different FSItem with the same public `FSItem.Attributes.fileID`
while the old object and reader remain alive. Swift keeps no incarnation,
content-version, snapshot or token dictionary.

The generated DTO is `Snapshot.nativeIncarnation: UInt64`, nonzero; bridge
`Entry` and `ItemIdentity` are unchanged. Non-files use their physical FileId
(root 2); only the agreed remote content-publication boundary advances a file's
incarnation. Ordinary writeback writes, flushes and seals keep it. The native ID is
immutable and never follows a path to a new incarnation. The host validates
exact retained identity and returns the corresponding reader/file/size snapshot.
Attribute-only replies and enumeration use `selectSnapshot(0, incoming)`; Rust
selects the high-water mark of that DTO's incarnation, never another version of
the same FileId. SDK parent/name operands remain separate. Actual-callback
helpers obtain source/over incarnations from their original native IDs.

`Snapshot.retainId` is an optional, exact host acquisition token. GetRoot,
Lookup, and every `MutationResult.item` carry a fresh token. Parent/over-item,
attribute, and directory-page snapshots carry none. `Applied.entry` preserves
the mount publisher publication result and shares the mutation item's token only when their
identities match; otherwise it has no token. In particular, reproject retirement
and discard-new remove a temporary object while the publication result refers
to the installed or restored object. Swift always consumes `mutation.item`,
including its actual removed-object tombstone, and ignores `Applied.entry` for
native delivery. Rust's `retainItem` binds the original token permanently to the
allocated native ID.
When reusing an FSItem, synchronous `retainItem` takes ownership of the incoming
surplus token and queues its exact occurrence/incarnation/token for release.
The bounded queue, in-flight releases, and retained cleanup errors live in Rust.
Swift does not keep a token or cleanup table.

Bootstrap's root has no native token. Probe and volume initialization create no
native root object. The host holds a separate session-root pin. Activation uses
`rootItem` (the existing GetRoot RPC) to acquire a fresh token, then constructs
and delivers its FSItem under the native items lock.

The same `NSLock` covers Rust's synchronous snapshot selection, complete
`FSItem.Attributes` construction, native item delivery, and `tryReclaim`.
Snapshot sequence/high-water state and enumeration cookies belong to Rust.
The lock never spans I/O or an `await`. Inside a successful `tryReclaim` block,
synchronous `retireItem` first disconnects Rust's native-ID reuse index, then
Swift removes that exact native object. Retirement performs no I/O, closes no
handles and does not stop ordinary admission. A lookup between retirement and
the old asynchronous cleanup obtains a new native ID; the old cleanup cannot
retarget or remove it. Only after leaving the lock does this callback await
`reclaimItem` for its exact retired ID. Retirement failures are carried with the
current cleanup and do not skip that await. Future OS reclaim does not delay
the current callback reply.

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

A normal `Failed` DTO still invokes `replyHandler(nil, nativeError(error))`.
Once that block returns, the invocation releases its captures and finishes its
cleanup before the foreign method returns successfully. This acknowledges
delivery of the error; the SDK receives the same error and the mutation remains
rejected. Result-construction, retirement and reclaim failures still throw.
Rust must require successful DTO fetch/validation, native delivery, retain drain
and Complete before completing the owned callback successfully; it preserves
every actual failure and never clears a previously retained session failure.
The host keeps the original typed catalog outcome with the immutable full Begin
payload. Only that Rust outcome and its complete rollback/drain/namespace proof
can authorize controlled obsolete rejection and the subsequent real reverse.
Swift does not classify errors by code, message or equality. Ordinary SQL and
publication failures continue through the host's failed Complete result.

If native result construction fails after creating an FSItem, the same locked
delivery scope invokes `tryReclaim` on that still-undelivered object,
synchronously retires its Rust ID and removes it from the native map. It replies
with the actual error once, exits the lock,
then awaits reclaim of that exact native ID before the retained foreign future
can finish. Only the current invocation's native ID and error cross this cleanup
boundary. A later reclaim or drain error remains a typed Rust failure; it never
causes a second OS reply or turns failed cleanup into successful completion.
When another alias's Create reuses an already-delivered FSItem, a failed result
constructor does not reclaim that shared object: only this invocation's newly
created native object is eligible for rollback. Its surplus token still drains.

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
A short verified file cache block is not EOF. Only the fixed reader's size permits a
short FSKit read. One native write consumes its entire supplied buffer through
sequential Rust writes of at most 256 KiB. The offset advances by each actual
Rust write count; success reports the full native length and the last real
snapshot. The callback lease spans every awaited write and result construction.
A zero-length write reads current attributes without mutating content. Invalid
ranges fail before writing; zero progress or an oversized Rust count fails with
`EIO`. A later RPC or native-result failure returns the real error, with earlier
applied chunks left intact, rather than reporting a successful short write.
There is no FSKit continuation guarantee for the unconsumed tail of a successful
write reply. Rust owns the file cache/writeback handles, persistence, fsync/flush, sealing,
and first close error. `DataCacheHandler` grants `noCache`. A memory-mapped file
can still receive page requests after descriptor close. The native read entry
point serves those with bounded one-shot readers for the retained file version.
It never keeps the descriptor's reader alive. Close has no error
return; successful write replies therefore rely on Rust's durable write
contract. A volume sync callback is implemented but is not proof that a
particular application or file-level `fsync` actually invokes it.

Size goes through writeback. Node-local mode, owner, supported flags and times, and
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
remaining FSKit host integration acceptance must use generated bindings and the signed production
extension, and preserve its artifact hashes and actual observed callbacks:

| Contract | Required observation |
| --- | --- |
| Native delivery/reclaim ordering | Real lookup/create delivery races with `tryReclaim`; synchronously retire the old native ID, acquire the same logical/incarnation key before its asynchronous reclaim completes, then prove old cleanup cannot remove the new native ID or its exact token. Alias surplus tokens drain; failed construction retires/reclaims only its newly created undelivered object before callback completion. |
| Root lifetime | Probe/bootstrap consume no native token; activation acquires a fresh root token separate from the session-root pin |
| Two-phase publication | Pause the actual native reply/cleanup; Begin returns SQL DTO while the publisher task remains pending; Complete and task drain follow actual return |
| Error and drop paths | SQL error reaches the real SDK block, dropped observer retains reply work, duplicate Begin does not rerun SQL, disconnect/deadline never becomes success |
| Negative reply completion | The real block receives the original mapped error exactly once; release captures and finish current cleanup before the foreign future returns, then drain queued/in-flight retains before Complete with the original Begin. Only successful fetch/validation, native delivery, release and Complete may finish the owned callback successfully. Preserve a pre-existing session error. |
| Negative reply failure boundaries | Native result/attribute construction, retirement, reclaim, retain drain and Complete failures remain failures, including simultaneous failures and observer drop. A duplicate delivery awaits the same completion without a second block. Generic SQL/publication failures still fail Complete. |
| Controlled obsolete rejection | Rust must retain the top-level typed `ObsoleteRejected` with completed rollback and exact Begin/ticket/actual. Every accepted attempt must drain; a sticky real failure, mixed Applied/Rejected, or repeat-attempt ABA mismatch prevents recovery. Only the exact syscall `EAGAIN`, all-attempt rejection/drain, unchanged stage/no receipt and actual descriptor namespace pre-state proof allow the subsequent real reverse/recovery. No successful mutation receipt is fabricated. |
| Process exit | Kill the recorded extension instance, observe its actual OS exit, retain typed ReplyLost, then drain host resources; PID/start/nonce mismatch is not accepted |
| Identity | Same-incarnation file aliases share a native ID/FSItem; different content incarnations retain the same public FileId and distinct native objects. Ordinary rename affects one occurrence and never retargets an old native ID. |
| Remote content publication | Keep the original graph02 assertions and timeout: after public SetFile, every realized alias's fresh open returns the new bytes/size with unchanged inode, while the held old FD returns its old bytes/size with the same inode. Each alias requires its real Create and rename-over reply; metadata/cursor advancement alone is insufficient. Ordinary writeback in-place writes retain the incarnation and their established shared-write behavior. |
| Multiple Create deliveries of one incarnation | Each publisher alias supplies a fresh exact token for the same new `(FileId, incarnation)`; `retainItem` must return the same native ID and C must hand the same existing FSItem to every real Create reply. Record source/over objects during replacement. A later Create result-construction failure must preserve that already-delivered FSItem and release only the surplus acquisition. This requires production mounted evidence; the independent probe used link for its second alias. |
| I/O | Unaligned reads crossing 256 KiB boundaries, large SDK buffers, true EOF, fixed-version reads during replacement, sparse/truncate, write/close/reopen bytes |
| Complete native writes | Record the actual native input length and reply count for 256 KiB, 256 KiB + 1, and 1 MiB buffers; every Rust payload stays at most 256 KiB with contiguous offsets and the exact final tail. Finder copying the 3,066,033-byte MP4 must preserve length and SHA after close/reopen. Zero length performs no write; overflow fails before any chunk; an error after an applied chunk remains an error and the callback lease lasts through its completion. These observations remain pending central execution. |
| Ordinary metadata | FinderInfo and empty xattrs, create/replace/delete errors, aggregate limit, mode/flags/timestamps, non-file size request, local durability |
| POSIX mode conversion | Run the direct SDK contract below, then repeat the actual Finder MP4 copy: full `0100644` must reach a successful native result with mode consumed, retain the item's file type, and preserve the mounted length/SHA after close/reopen. Reject mismatched types, unknown bits and unsupported type encodings without an attribute mutation. Actual Finder validation remains pending. |
| Actual applications | Finder copy/new folder/rename/trash, TextEdit new/edit/save/replacement, IINA open/seek/close on the mounted file; capture visible application outcomes |
| Shutdown | Stop ordinary admission, keep callback/Complete transport alive through actual drain, normal unmount/reclaim/deactivate, repeated close retaining the first error |

Do not substitute direct Rust calls, prototype tests, a platform compile, or a
constructed Swift callback for those native/runtime observations. These checks
continue the existing FSKit host integration acceptance and do not introduce another review round.

The A bridge's direct contracts must cover same-key native reuse and surplus
tokens, different-incarnation high-water isolation, and retirement followed by
new retention before old cleanup completes. C prepares the native ordering and
mounted contracts above without a handwritten bridge mock or another test-only
production API. Regenerate the formal bindings after assembling the matching
A/B/catalog/publisher sources before compiling this adapter.

The separate same-fileID platform probe did pass on macOS 27.0 (26A428),
Xcode 27.0 (27A266a), run `9b4cb161422a4f4884f1f77fb02ff135`: external inode 50,
G0 backend 5/objectTag 3 with 78-byte held reads, G1 backend 8/objectTag 4 with
90-byte fresh reads, and two actual G1-over-G0 rename entries/replies.
Its verdict SHA256 is
`a7803ef4aeafa2bbf8ea18f204e26422dbd0edb8a66194a9e1fbcf0edb3aaa3c`;
the OS evidence SHA256 is
`cd48768a5bedd2d02eca715de1afd97831dc4bb002820b50062a3951f35e52e2`.
Those archived files live under the C worktree's
`.artifacts/p18-incarnation-sdk-01/.artifacts/runs/9b4cb161422a4f4884f1f77fb02ff135/evidence/`.
All driver FDs closed and the probe was normally cleaned up. This establishes
the tested SDK capability only. It created G1 once and linked a temporary alias;
it does not establish production's repeated Create delivery, catalog staging,
writer fencing, Begin/Complete, recovery or full graph02 acceptance.

`Contracts/AttributeMode.swift` directly exercises the production converter with
real SDK requests: the observed full regular-file mode, all permission bits,
file/directory/cycle-link type matches and mismatches, all other `S_IFMT`
encodings, high unknown bits, create operand consistency, unchanged read-only
and time guards, and the original consumed/non-file-size behavior. It is source
prepared for central execution, not an executed test or a mounted result.
The production packaging glob excludes this subdirectory. In the central queue,
from the Weft repository root, set `FSKIT_BINDINGS` and `FSKIT_BUNDLE` to the same
formal generation/bundle pair and `FSKIT_MODE_OUT` to a new artifact directory:

```sh
mkdir "$FSKIT_MODE_OUT"
xcrun swiftc -parse-as-library -j 2 -swift-version 5 \
  -sdk "$(xcrun --sdk macosx --show-sdk-path)" \
  -target "$(uname -m)-apple-macos27.0" \
  -module-cache-path "$FSKIT_MODE_OUT/module-cache" \
  -I "$FSKIT_BINDINGS" -I "$FSKIT_BUNDLE/module" \
  -Xcc "-fmodule-map-file=$FSKIT_BINDINGS/WeftMountBridgeFFI.modulemap" \
  apple/WeftFSKit/NativeSupport.swift apple/WeftFSKit/Attributes.swift \
  apple/WeftFSKit/Contracts/AttributeMode.swift \
  "$FSKIT_BUNDLE/module/WeftMountBridge.o" "$FSKIT_BINDINGS/libweft_mount_bridge.a" \
  -framework FSKit -framework Security -framework SystemConfiguration \
  -lresolv -liconv -o "$FSKIT_MODE_OUT/attribute-mode-contract"
"$FSKIT_MODE_OUT/attribute-mode-contract"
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
