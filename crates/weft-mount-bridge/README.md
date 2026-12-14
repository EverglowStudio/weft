# Native mount bridge

`weft-mount-bridge` is the typed Connect and UniFFI boundary between a native
FSKit extension and the existing mount host. It depends on the platform client,
its fixed Connect/UniFFI sources, and the mount protobuf. It does not depend on
FileHost, catalog, publisher, cache, or writeback crates. The host implements
`MountService` from `src/types.rs`; `rpc::register` adds generated service routes
to its authenticated router, which is served with
`weft_core::rpc::configured_service`.

No database, publication queue, listener, durable retry state, or scheduler is
owned by this crate. The client's bounded tables contain only native object
lifetimes, host handle UUIDs, attribute delivery watermarks, and directory
cookies. Actual business work and durable idempotency belong to the host.

## Transport and mount identity

The generation-boundary candidate adds `GenerationLink`, exact `ItemRequest`
parents to Lookup/Page, and BeginDirectory/EndDirectory callback leases. This
requires regenerated Connect/UniFFI bindings and the matching host and extension;
the old wire is not supported. GenerationLink is a native symlink, and Rust
authorizes only the exact prepared-root target through publication callbacks.
CycleLink retains its restricted ancestor-only semantics.

Every actual FSKit enumeration callback obtains one Rust-owned lease before
reading or replaying a cached page. It can finish immutable pages in that
activation. A later callback revalidates the host generation even when all rows
are locally cached; an old cookie returns InvalidDirectoryCookie. EndDirectory
uses the independent completion connection. UUIDs are reserved before remote
admission so observer loss leaves exact cleanup ownership with detach. UniFFI
shields the delivery of both BeginDirectory and EndDirectory from Swift task
cancellation. Page reads remain cancellable. Swift returns each acquired lease
before releasing the native callback and preserves a primary page error if
cleanup also fails. Rust retains failed cleanup for detach.

`MountError.Failure.resource` is an optional native diagnostic with a finite
`ResourceSite` and unsigned `used`, `limit` and `reserved` counts. Usage includes
outstanding reservations. Sites without a numeric budget carry zero counts.
The resource field is local to UniFFI. Connect retains its code/message
contract, and the client identifies remote failures at the reply boundary.
Host text cannot supply a log label or a counter.

Lazy directory generations may share a logical FileId while carrying different
native incarnations. Dot entries resolve their exact parent with the existing
Lookup operation (`..`), then release that lookup's temporary retain. They do
not infer the parent's incarnation from FileId. Lookup alone accepts dot names;
ordinary create/rename name validation is unchanged. The cursor envelope is
bounded to `6 * 64 KiB + 4096` bytes, allowing a bounded product cursor plus JSON
escaping and catalog identity. An empty progress page advances within the same
lease; after 32 such pages in one native request the bridge returns Capacity,
never a false EOF. No new RPC or UniFFI signature is introduced by this lazy
source integration.

Production FSKit uses
`weftfs://127.0.0.1:<port>/?token=<bearer-token>&mount=<mount-id>` (numeric IPv6
loopback is also accepted). Rust parses the resource and uses the existing
`Client::authenticated_loopback` constructor. The token is an authorization
header, never an RPC path or logged resource URL. The host must bind loopback
and enforce its paired token on every route. This reuses FSKit platform experiment's proven sandbox
network-client path without reusing its JSON callback protocol. An explicit
Unix constructor is available for already authorized private sockets; sandbox
access to arbitrary UDS paths is not assumed.

`FileSystemType::parse(String)` validates an explicit local package type against
`[a-z][a-z0-9]{0,14}` (Darwin's 15-byte name plus NUL). It has no default and is
not a new wire field. `MountBridge::connect(resource_url, filesystem_type,
process)` validates the package's expected type before matching the URL scheme
and opening the authenticated client. Swift supplies this expected value from
the extension's Info.plist, never from the incoming URL. The isolated test package
uses `weftvq3`; either package rejects the other's resource scheme. Existing
numeric loopback, token, mount identity and process/session guards still apply.

Ordinary calls and completion calls use independently constructed physical
Connect clients. In particular, an occupied HTTP/2 pool or blocked callback
lane cannot prevent `CompleteCallback` or exact-token `Reclaim` from reaching
their independent endpoints. Reclaim validates the public session and exact
token/target directly; it must remain available throughout publisher drain.
There is no insecure or alternate-protocol fallback.

`MountBridge.connect(resourceUrl:process:)` registers the actual extension's
PID, kernel start identity (`seconds:microseconds`), and launch nonce. The
returned bridge already holds `MountInfo`; `info()` is synchronous and
`bootstrap()` returns that same information without a second registration.
Repeated probe/load registration for the same full process and mount must be
idempotent in the host. `cachedStatistics()` returns the most recently received
real host statistics; `statistics()` refreshes that cache.

The public `MountSession` identifies the native/transport instance. It is
distinct from `CallbackTicket.session_id`, which is the real mount publisher session created
by `Publisher.attach`. `nativeReady()` only indicates that handlers are usable.
After the external supervisor proves that the OS mount succeeded, it invokes
typed `AttachRequest { mount_id, path, process }`. A path, PID, root lookup, or
native-ready event alone is not proof of a mounted filesystem. Attach must keep
the public bootstrap session unchanged while retaining the separate mount publisher session
internally. This crate does not mount, sign, enable, or supervise an extension.

## Two-stage publication reply

1. Capture `ActualCallback` using the original native parent/name/FileId/incarnation
   operands at handler entry. `captureCallback(actual:)` returns a complete mount publisher
   ticket or `None` for an ordinary operation. A stale reserved operation must
   fail; it must not become an ordinary mutation. Capture once and keep that
   ticket by value.
2. `callback(ticket:actual:reply:)` synchronously admits an owned Rust task and
   retains the foreign `NativeReply`. The generated ABI uses a retained,
   cross-thread, reentrant foreign async contract. Reentry is needed only for
   synchronous `retainItem`/`selectSnapshot`/`retireItem` during native result delivery. No
   Rust state lock is held across foreign code.
3. `BeginCallback` contains the public session, random reply UUID, full mount publisher
   ticket, and exact actual operands. It returns `CallbackDelivery`, including
   an ordinary typed `Failed` case for SQL errors. It never waits for mount publisher's
   final `Task`. Same ID and same payload must return the same DTO without a
   second SQL operation; changed payload must fail.
4. `Applied` includes both the exact optional mount publisher entry/receipt and the complete
   `MutationResult` required by FSKit's non-null item and directory attributes.
   The host prepares these before Begin returns. Native delivery performs no
   follow-up SQL or RPC to obtain required result attributes.
5. Rust awaits `NativeReply.deliver(delivery:)` itself. The foreign implementation
   calls the real reply block exactly once, creates/delivers attributes under
   the same Items lock as reclaim, leaves that lock, and releases its callback
   cleanup captures before returning. Duplicate foreign delivery must observe
   the same completed native outcome, never call the block again. Constructing
   a future or taking a reply closure is not completion.
   Successfully invoking `replyHandler(nil, nativeError(error))` for a Failed
   DTO is a completed negative reply: after captures and cleanup finish, the
   foreign future returns `Ok(())`. Actual SDK construction, reply invocation,
   retirement or reclaim failures still return `Err`. Native code does not
   classify business rejection by matching an error code, message or equality.
6. Rust then awaits `drainNativeRetains()` on both successful and failed native
   delivery. This joins queued and executing surplus-token releases without
   waiting for the callback tracker containing itself or future OS reclaim.
   An incoming token not adopted before a foreign failure is also released.
   Only then does the owned Rust task call `CompleteCallback` on the separate
   connection, echoing the whole Begin request and the native outcome. Host
   completion signals its registry directly, never via the blocked callback
   lane. Only the host's eventual mount publisher `Task.wait` is publisher drain.

Dropping `ReplyTask` or its `wait()` future does not cancel either stage. Typed
SQL failures are still delivered to native code. Begin transport failure is
also delivered as a native failure and followed by an attempted failed Complete;
it is never interpreted as SQL success. Native throws/panics become failed
completion, and completion transport failure remains an error on the observer
and on detach. There is no automatic new-ID SQL replay or success on timeout.
The host retains uncertain slots until explicit reconciliation/process-exit
handling. Actual process death must be observed by the host, not inferred from
HTTP disconnection.

`NativeReplyOutcome::Replied` means the real positive or negative native reply
and retained-token drain completed; it is not an SQL success receipt. An owned
negative-delivery job returns `Ok(())` only when Begin returned the typed Failed
DTO, the foreign future succeeded, retained-token drain succeeded and Complete
returned success. No existing session failure is cleared. Generic SQL, database
and late-operation errors remain errors through the host's final Task/Complete.
Only the host may accept its original top-level typed `ObsoleteRejected` and
rollback proof, bound to the immutable Begin/session/reply ID/ticket/actual.
This bridge never recognizes obsolete work from the wire's Conflict/EAGAIN
projection. An error wrapped in rollback/cleanup is not a successful rejection.

Begin, native reply, retain drain and Complete failures are recorded separately.
Complete's Failed projection includes both native and drain failures when they
coexist, preserving the first real failure code and later stage/code causes.
Complete RPC failure is appended to the owned result; it never causes a second
native block or a rebound Complete payload. Session diagnostics keep the first
error in each of five fixed stages, including other owned bridge cleanup, in
observed order. Each cause's UTF-8 text is limited to 512 bytes; the combined
projection fits within 4 KiB. These diagnostics use the existing code/message
fields and are never parsed for recovery decisions. Existing first failures
remain latched through detach, including after a later successful negative reply.

Publisher acceptance remains a separate typed decision across every admitted
attempt: all replies must drain; mixed Applied/Rejected or any real failure is
fatal. Exact EAGAIN, unchanged stage/no receipt and descriptor-based evidence
that the namespace was not installed must precede controlled obsolete handling
and real reverse/recovery. Neither successful Complete nor these bridge tests
prove that whole-step condition or change historical failed mount evidence.

The host registry should bound active replies at 64 and completed replay DTOs
at 128. Uncompleted entries are never evicted. Completed entries can retire only
when their exact mount publisher step has retired, with a monotonic retired-step floor that
rejects later unknown old tickets. Within a still-active step, the mount publisher attempt
limit keeps replay entries bounded. A full safe cache returns Capacity; it must
not discard an uncertain native reply. No additional Forget RPC is required.

## Native items, I/O, and directory cookies

`retainItem(snapshot:)` returns an immutable native ID. Swift stores only the
actual FSItem plus that ID, keyed by this native ID. Every delivery calls
`retainItem`, including an alias of an existing FSItem. Rust deduplicates by
`(entry.file_id, native_incarnation)`: ordinary file aliases in one content
incarnation share a native ID, while a remote replacement gets a different ID
and FSItem with the same external FileId. Directories/cycle links use their
occurrence-specific physical FileId as the incarnation. All incarnations are
nonzero. The host assigns file incarnations at remote publication boundaries;
ordinary writeback writes remain in their existing incarnation. Neither content hash
nor revision is used to invent an incarnation in this crate.

`Snapshot.native_incarnation` and `ItemRequest.native_incarnation` carry that
exact identity; wire `Entry` and `ItemIdentity` are unchanged. File get/open
must resolve the existing host native retain registry by validated public
session, occurrence, FileId and incarnation, never substitute the current
catalog version. Directory/root queries validate the public session and use
`incarnation == file_id`. Open, read, write, truncate, flush, get and attribute
updates validate the returned snapshot against the native binding. The original native lifecycle identity
never changes because a path is renamed, replaced, or unlinked. Only explicit
namespace rename/remove resolves its SDK-supplied parent/name and verifies the
expected FileId and incarnation before obtaining a current occurrence stamp.
Actual Rename/Remove include `native_incarnation`; Rename also includes
`over_native_incarnation`, strictly paired with `over_file_id`. These exact
operands survive capture, Begin replay and Complete without recapture. Create
gets its incarnation from the host's exact staged result.

`Snapshot.retain_id: Option<String>` names one exact host native lease.
GetRoot, Lookup and every `MutationResult.item` issue a fresh token. Parents,
over-items, pages and attribute/I/O snapshots have no token. An Applied entry
shares the mutation token only when both name the same identity. Mount publisher can return
an installed/restored entry while the actual callback removes a temporary item;
that distinct SQL entry has no native token. Only `mutation.item` transfers a
native lease, and Begin replay returns the same DTO and token. Bootstrap holds
a separate session root pin until host detach and
returns a root snapshot without a native token. Swift does not construct its
root FSItem during volume initialization: activation calls `rootItem()` (the
existing GetRoot RPC) and delivers that snapshot under the Items lock.

A native ID owns its original token permanently. Reusing a native FSItem calls
`retainItem` and then `selectSnapshot` with the incoming snapshot; an additional token is queued once
for exact release. The original owner's token is never treated as surplus.
Selection preserves the input token while choosing attributes/sequence. New
token-producing RPCs reserve a bounded Rust ownership slot before admission;
even a rejected snapshot remains owned for release after leaving the Items
lock. Internal namespace lookups also return their temporary tokens.

After a real native reply, ordinary handlers and root/lookup delivery await
`drainNativeRetains()` before finishing their native callback lifetime. Failed
construction of a new, undelivered FSItem must tryReclaim and remove that object
under the same lock, invoke the real error reply once, then await
`reclaimItem(oldNativeId:)` outside the lock. Its NativeReply future ends only
after that exact rollback and capture cleanup. Later cleanup failure cannot
invoke an already completed OS reply a second time.

Inside every successful `FSItem.tryReclaim` closure, including construction
rollback, Swift calls synchronous `retireItem(nativeId:)` before removing the
native map entry. Retirement removes only that ID's deduplication index; it
does no I/O, closes no handle and has no fallible branch. Unknown/repeated IDs
are successful no-ops. A fresh retain in the gap before async reclaim therefore
gets a new native ID even for the same FileId/incarnation. The retired object's
original token and handles remain owned and budgeted until exact-ID reclaim
finishes. No old cleanup can remove the new ID's index, token or handles.

`ReclaimRequest { target: ItemRequest, retain_id: String }` never releases by
occurrence alone. A late old native reclaim therefore cannot release a new
generation's token, including when both name the same occurrence. The host
accepts an unknown token idempotently only after validating the current public
session; a known token with a different target/incarnation/session is rejected. Native
cleanup runs as owned work during stopping, independently of ordinary admission.
Release errors remain typed on the client session's eventual detach result.

Call synchronous `selectSnapshot(nativeId:snapshot:)` within the native Items
lock **before** constructing `FSItem.Attributes`. `(FileId, incarnation)`-shared sequence
watermarks prevent an old network response from receiving a newer framework
attribute sequence. The old incarnation's reader/size cannot be promoted by a
new incarnation's attributes. `nativeId == 0` selects by the snapshot's exact
identity even when no FSItem is returned. Once that identity has no native
owners and its idle watermark is evicted, a replay uses its original page
snapshot. Live owners' watermarks survive idle-cache pressure. The host assigns
sequence numbers at the SQL query/mutation linearization point.

Rust owns at most one host read and one host write UUID per native item. UUIDs
are assigned before open, so an uncertain open can use the exact same request.
Reads prefer an existing writable handle to see its dirty workfile; otherwise
they use the immutable file cache reader. They never retarget a pinned reader to a new
catalog version. Blocks are at most 256 KiB. An FSKit read larger than this must
be filled by repeated bounded calls in the native adapter. `flushItem` drains
already durable writes; it does not close/seal a writeback session. The SDK's one
`closeItem(nativeId:)` closes all actual host handles for that native item.

`readKernelItem` also handles a native page request following a successful
read-only close. The original `readItem` remains closed. Each late request
revalidates the retained native identity, opens a fresh read-only host handle,
checks the exact original file descriptor (content hash, size and media type)
and closes that UUID even on cancellation or failure. Reopen, a writer,
retirement or a different file version invalidates this permission. Reclaim
drains any incomplete close. No kernel data cache or delayed close is needed.

`enumerateItem(nativeId:leaseId:cookie:verifier:includeDots:)` keeps opaque catalog
cursors in Rust. It caches at most 64 pages of 128 entries across all enumerations.
For immutable generations, up to 256 additional evicted pages keep just their
issued cookie ranges and host cursors, with a shared string budget of eight
maximum wire cursors. A cold resume reads the saved page directly under the new
callback's generation lease, verifies its boundaries, and returns the suffix.
The bridge rejects an unknown or expired range, a different directory or
activation, or an unreproducible page with `InvalidDirectoryCookie`. Mutable
directories replay only cached rows. A request for dots returns unretained snapshots of the directory and its exact
physical parent with the child page. Neither uses a native lookup or reclaim.
Dots count toward the original page limit even if the resumed callback requests
different attributes. Neither cache owns a
host lease or survives native item reclaim.

A live FSItem owns its immutable native identity and attribute watermark until
its exact reclaim finishes. These entries grow with actual OS ownership; they
never compete with a new lookup's transfer slot. Up to 64 transfers may be in
flight: a reservation before RPC, then its undelivered token until adoption or
the acknowledgment of a surplus/failed delivery. A separate cache holds at most
4,096 attribute versions for identities without native owners. Selection compares
sequences only for the same identity; evicting an unrelated file cannot invalidate
a cached directory row. Exact releases are queued directly, without scanning
every live vnode for each reply. A 128-token completed window deduplicates recent delivery replays; the host's
exact-token idempotency makes older release retries harmless. At most 64
ordinary/callback operations and 64 native cleanup operations are admitted,
with one shared owned token-release task. Protobuf frames are bounded at 1 MiB with a 2 MiB
element allocation budget. Xattrs use exact names up to 255 UTF-8 bytes, values
up to 64 KiB, and at most 128 names. The host enforces D's 256 KiB aggregate
name/value budget per FileId. Unsupported BSD flags, hardlink creation, and
ordinary symlink creation return Unsupported; publisher cycle links still use
their exact `link_target`.

The native host first stops ordinary admission and drains escaped native
handlers. `detach()` then stops new Rust ordinary operations, keeps captured
publisher work and Complete available, drains owned work, and awaits host
detach. Exact-token Reclaim remains available, and queued/unclaimed tokens drain
before host detach. Host success means publisher callbacks, file cache readers, writeback handles and
other host resources have actually drained. Only then are local handles marked
closed and transport closed. FSKit's later reclaim between unmount and
deactivate only retires that old native ID locally. Failed host detach is not
converted into local success. Deactivate performs no I/O. Explicit disconnect
reports failure and cannot substitute for this normal shutdown contract.

## Central integration and verification

Add this crate to the root members without changing the selected Connect or
UniFFI revision. The crate emits a Rust library and static library, with the
fork's macro scaffolding and Tokio runtime enabled. Generate Swift using
`weft-bindgen generate --library libweft_mount_bridge.a --crate weft_mount_bridge
--language swift` from this workspace. Cargo discovers the crate's
`uniffi.toml` including the lifecycle declarations. The module is
`WeftMountBridge` with FFI module `WeftMountBridgeFFI`. No generated declarations
or fake FFI handles are checked in.

`src/contracts.rs` prepares real authenticated loopback Connect tests for Begin
DTO replay, changed-payload rejection, retained foreign completion ordering,
SQL-error delivery, dropped observer ownership, completion failure, frame
bounds, native identity/attribute high-water behavior, exact retain generations,
surplus deduplication, release gates, and retained cleanup failures.
`src/contracts/incarnations.rs` adds same-incarnation multi-Create alias reuse,
old/new attribute and handle isolation, fixed-incarnation response checks,
retire-before-reclaim races, and exact callback source/over operands. Its service is an
explicit transport fixture: it does not pretend to execute SQL or mount FSKit.
`src/contracts/completion.rs` adds completed negative replies with a dropped
observer and gated retain cleanup, exact DTO/Complete replay, generic host SQL
failure, native/drain failures equal to a business error, simultaneous native/
drain/Complete errors, earlier-session-error retention, Begin transport failure
and native-future panic. All use the actual Connect route and retained NativeReply future.
The internal diagnostic contract also checks bounded UTF-8 multi-cause projection.
These are prepared contract sources, not executed evidence for the new semantics.
The FileHost workset must provide actual mount catalog/file cache/writeback/mount publisher contracts, and the native
workset must provide real FSKit reply, sandbox, mount, signing and syscall
evidence.

The independent SDK probe proved distinct FSItem objects with external FileId
50 and held-old/new-open bytes on macOS 27.0 (26A428), Xcode 27.0 (27A266a).
Its final verdict SHA256 is
`a7803ef4aeafa2bbf8ea18f204e26422dbd0edb8a66194a9e1fbcf0edb3aaa3c`.
The probe used one Create followed by a temporary alias link. Production uses
an actual Create for every realized alias and returns the same new-incarnation
FSItem for those Create replies. The probe does not prove that extra behavior:
the original production graph contract must still demonstrate every alias's
new opens, held old descriptors, bytes, sizes and stable external FileId.

Worker validation is limited to source inspection, rustfmt parsing/formatting
and write-scope checks. No build, test execution, bindgen, install, target/lock
creation, commit, or push has been performed by this workset. The main agent
must queue compilation, these contracts, the real host integration contracts,
formal binding generation and signed native execution using its shared cache
and two-job limit. These prepared sources are not a production-mount acceptance
claim.
