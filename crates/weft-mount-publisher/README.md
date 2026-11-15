# Mount publisher

Mount publisher publishes durable Item storage organization changes through actual calls on a mounted
filesystem. Mount catalog owns every intent, stage, identity, receipt and cursor. Preparation
is not visibility; a syscall result is not a catalog receipt; a delivered SQL
result is not native reply drain.

The current FSKit host integration obsolete-publication repair is a source-only delta over central
`5d91172bc96f7a778a742b1dfec72902906eaf3b`. It inherits the integrated incarnation
and Move identity repairs and removes the temporary verify diagnostics. It
requires the matching catalog ObsoleteRejected, host slot/Inspector and native
negative-reply completion changes. No build, test run or production mount
validation of this candidate has been performed in its source worktree.
Historical mount publisher/module and graph reports remain separate evidence.

## Public entry points

`publish_generation(GenerationSwitch)` publishes a directory on the same owned
syscall queue. The catalog's generation selector names the immutable root.
First publication creates an empty directory and renames it to the absent
public name. A refresh reserves the new activation without creating a native
temp. It renames the old public directory to the absent private name with
no replacement. FSKit supplies no overItem. The mounted rename callback parks
the old activation there and installs the reserved new public in the same
catalog transaction. A pre-upgrade refresh whose temp was already created
first removes that exact inode with a real `rmdir`; its callback records the
tombstone and reserves a different identity for the new public directory.
The publisher checks both directory inodes, removes the parked temp with
`rmdir`, joins its callback and verifies temp absence and the new public inode
before settlement. The header records the rename ticket and timing; settlement
uses the session's last joined step, one after the rename when that session
also ran the rmdir. A fresh session resumes an Installed stage before rmdir;
an already Applied stage from a legacy forward rename only needs verification
and settlement. Dropping the returned Task observer does not cancel accepted
work. Both explicit frozen roots and retained lazy roots use this same
publication path. For a lazy root, catalog settlement also changes its durable
owner state to Current and the previous owner to Retiring; host callback leases
govern release. The publisher neither runs product queries nor preloads members.
It does not replace OS publication with a database pointer. Actual FSKit and
large-scale derived-view results remain separate verification requirements.

`Publisher::open(Arc<Owner>, MountConfig)` validates the initialized catalog and
binds the existing graph root. It neither initializes schema nor mounts anything.
Accepted initialization remains owned if the caller drops its future.

| Entry point | Contract |
| --- | --- |
| `attach(PathBuf) -> Result<Task<MountedSession>>` | After a real host mount, open its root without following symlinks and verify the catalog root inode/type. Return a new session UUID for the authenticated callback bridge. A matching inode alone does not prove a real mount. |
| `reconcile() -> Result<Task<Progress>>` | One bounded round. Continue while `more && mounted`; also wake after organization changes and actual directory enumeration. |
| `reconcile_with_inspector(Inspector) -> Result<Task<Progress>>` | Use coherent exact-identity samples around real stat for planner inspection and active ordinary File Put. Changed samples yield; obsolete intents reverse before replacement. SQL intent fences remain strict. |
| `callback_ticket(session, operation) -> Result<CallbackTicket>` | Capture session/op/step/direction at native handler entry. Parse the operation and slot with catalog's `temporary_operation`; never infer it from a matching inode. |
| `callback(ticket, actual, reply) -> Result<Task<PublicationCallbackResult>>` | Own callback SQL and native reply completion on the separate callback lane. The exact generic signature is in `src/runtime.rs`. |
| `supersede(operation, replacement) -> Result<Task<StagedPublication>>` | Join existing work, inspect durable phase, physically reverse a pre-install temporary object if needed, verify namespace and then link the replacement intent. Installed Reproject cannot supersede. |
| `detach() -> Result<Task<()>>` | Host first stops and drains actual native handlers. Accepted calls precede this queued detach; durable backlog remains. |
| `begin_close()` / `close().await` | Stop new publication, retain callback admission until issued work drains, then release native descriptors. Repeated close retains typed failures. Close Owner afterwards. |

`Task<T>::wait` observes accepted work. Dropping it does not cancel SQL, syscalls,
reply delivery, cleanup or close. `Progress.published` counts completed applied
publications, including individual postorder children. Abandoned creation does
not increment it. `scanned` counts bounded orchestration steps, not total rows or
an audit count. `cursor` is mount catalog's completed local cursor; `target` is the current
pass's local graph change head, not a peer version vector.

## Two-stage callback handoff

The callback accepts this closure:

```rust,ignore
F: FnOnce(Result<PublicationCallbackResult>) -> Fut + Send + 'static,
Fut: Future<Output = Result<()>> + Send + 'static,
```

Its owned lane performs SQL, invokes `reply` with the exact result (including SQL
errors), awaits the real native reply/cleanup completion and only then releases
the Gate lease. The final `Task` reports that drained result and retains both SQL
and reply errors. Its successful completion alone does not replace the executor's
separate join of the actual blocking syscall.

FSKit host integration owns the cross-IPC handoff; mount publisher has no reply-ID registry or extra business
mutation. `BeginCallback(reply_id, ticket, operands)` registers a bounded DTO
slot and completion sender before calling mount publisher. The closure first stores/delivers
the SQL outcome to the Begin response, then waits on the independent completion
receiver. **Begin must not await the final mount publisher Task to obtain the DTO.** The host
retains that final Task independently of the HTTP observer.

The native client owns the work across observer loss. It delivers the SQL result
to the actual FSKit escaping reply block, then sends `CompleteCallback` only after
that block has returned, attribute/reclaim locks have been released and this
callback's temporary resources are cleaned up. Completion does not await future
FSItem reclaim or an old open FD closing. Complete validates the full session,
original ticket and reply ID, and signals its sender directly; it must not enter
an occupied publisher lane. Control admission must remain available while Begin
calls wait for DTOs. DTO delivery failure is observer loss, not successful drain.
FSKit host integration retains the original outcome and waiter for same-ID recovery or actual native
failure settlement. SQL errors must also reach the native error reply block.

A disconnect cannot manufacture successful completion or erase a durable
receipt. Stop new publication while retaining pending completion and typed error;
settle failure after actual native reply/handler drain or proven extension
termination. Keep Begin/Complete available for already-issued work while closing.
The publisher never treats a timeout, counter reset or observer drop as drain.

## Physical publication and recovery

The catalog helpers encode and strictly parse operation-bearing names:
`TemporarySlot::Single` uses `.weft-publish-<uuid>`, `New` adds `-new`, and `Old`
adds `-old`. Graph names starting with the reserved prefix use catalog's reversible
display encoding; literal `~` escapes remain unambiguous. Ordinary mutations
cannot use a raw reserved component. Every step checks actual parent descriptors,
device, no-follow inode/type, source name, destination identity or absence, and
symlink target. SQL and Owner are released before a syscall.

| Change | Actual operations and callback boundaries |
| --- | --- |
| New or hidden-source Put | Exclusive create/mkdir/symlink Single, then rename to final. Hidden identities use Create, not a nonexistent source rename. |
| Existing same-kind namespace Put | Rename source to Single, then rename to final. Regular-file aliases use terminal unlink(Single) only when destination FileId **and native incarnation** both match, since POSIX rename would be a no-op. |
| Remote file-content Put at the same parent/name | Exclusive Create Single with a new native incarnation, then rename over the exact old FileId/incarnation. The old final name stays installed until that callback commits. |
| Remove | Reserve the parent barrier, remove already-realized children postorder, then rename source to Single and unlink/rmdir it. |
| Reproject | Create New, park the old physical source at Old, rename New to final, retire old children postorder and finally unlink/rmdir Old. |

Reproject is required for Directory/CycleLink type changes and CycleLink target
changes. A new OccurrenceId/FileId belongs to the new object; old IDs, FSItems,
leases and open FDs retain the old identity. A new symlink is created with the
actual target and checked with `readlinkat`; rename or a new DTO cannot change an
old symlink's bytes. The catalog atomically switches its logical path binding
only on the actual install callback. This crate owns no parallel path binding.

Remote content replacement stays a `PublicationChange::Put`; it never invokes
Reproject. Catalog recognizes a present file whose applied `source.file` differs
from `desired.file`, reserves a separate temporary OccurrenceId, and gives it the
same public FileId with a different nonzero `native_incarnation`. Temporary
occurrences consume the existing realized-identity budget and are never reused.
The source and destination snapshots retain the exact old alias and incarnation.
`old_temporary` is absent and the temporary uses Single. The Create callback
returns the temporary occurrence; the rename-over callback installs the new
incarnation at the original alias OccurrenceId and returns its real receipt.

Every realized alias of the canonical file uses the same new incarnation for
that publication target, but each requires its own actual Create and rename-over.
The first installed alias cannot update the other aliases' applied file snapshots
or make the planner skip them. The shared new FileId alone cannot justify an
unlink/no-op success. Non-file/root incarnations remain their physical FileIds;
ordinary writeback writes and closes update content within their existing incarnation.
Held old native objects, readers, size and highwater remain tied to the old one.

Rename/RevertRename callbacks freeze `native_incarnation` and the paired
`over_file_id`/`over_native_incarnation` options. Remove/RevertRemove freeze their
source incarnation. Create has no caller-supplied incarnation; its exact ticket
and reserved name select the catalog temporary. The existing Gate compares the
entire expected callback and session/operation/step/direction before admission,
including on retries and reverse operations. Stat still verifies public inode,
type, size and path; stat alone cannot distinguish two incarnations with the same
public inode. Actual callback operands and durable catalog facts supply that
additional proof. No size/identity inspection or active-stage check is weakened.

Before installation, failure recovery joins the syscall and native reply, then
removes only the new temporary through an exact RevertRemove callback. It never
renames the temporary over the retained old source. Reverted has no applied
receipt; reopening uses the existing recovery/supersede path. Applied recovery
uses the real receipt and namespace checks and never recreates an applied object.
Pending/error/late-reply ownership and repeated close errors use the existing
owned lanes; this delta adds no worker, callback API, token or journal.

FSKit host integration's private callback-turn guard mirrors the publisher's existing serial
callback lane: acquire turn, acquire snapshot guard, run SQL and assemble the
exact DTO, release snapshot guard, deliver Begin, await Complete/Task, then release
turn. Thus another callback waits for its turn without holding the snapshot
guard across an earlier callback's native reply. Already-accepted writeback operations
finish under that snapshot guard before the switch. Complete and Reclaim never
take turn; no publisher queue or admission budget changes. Publisher holds
neither host guard nor SQL across native syscalls. The host delivers the temporary native
identity as `mutation.item`. If `Applied.entry` has a different occurrence,
FileId or incarnation, its `retain_id` is None; only the mutation's existing token
is owned by A/C. Matching complete identities may share that token. Catalog's
`attributes_native(mount, occurrence, incarnation)` preserves old tombstones and
allows an archived temporary to read its own still-current incarnation; it never
redirects that native identity to a newer remote incarnation.

Simultaneously changing remote content and its parent or name is **not
implemented by this delta**. Catalog retains the original intent pending and
returns Conflict before a syscall, with no receipt or cursor advance. Pure
namespace changes and pure content replacements retain their separate supported
paths. No extra Installed/New/Old recovery flow is introduced. This limitation
and unexecuted production validation prevent a claim of complete FSKit host integration acceptance.

Reproject phases are Reserved → Materialized → Parked → Installed → Applied.
Before install, error recovery first joins/seals/drains the failed step, reads
its durable phase and verifies actual paths. Parked reverses Old to the source;
Materialized removes New through actual reverse callbacks. The resulting
Reverted state has no receipt. A hidden source has nothing to park: Create New →
Materialized → install directly Applied. After Installed, recovery only moves
forward. Old-tree cleanup errors retain pending state and typed causes; they
cannot become Reverted or an early applied receipt.

A Remove reservation is a durable subtree barrier before physical traversal.
Installed Reproject similarly barriers its retired old tree, even though its
Item storage edges remain alive. The publisher uses `realized_children` with occurrence
keysets and a stack of at most catalog `MAX_DEPTH`. Each child gets its own
operation-bearing stage and real callbacks. It does not scan or delete unseen
business children. Catalog revalidates the ancestor proof and emptiness at the
actual callback; the final real rmdir can still fail. Existing FDs, immutable
readers, dirty sessions, other aliases and Item storage child facts remain owned by their
original modules.

Reopen rediscovers pending stages and bounded pages from zero. Applied receipt
plus actual namespace is checked before accepting a lost reply; it is never
blindly replayed. Materialized/Parked recovery physically reverses before a fresh
successor. Installed recovery retires forward. Supersede happens only after
physical reconciliation and real callback drain; predecessor intents do not
receive invented applied receipts.

If a parent incoming edge becomes visible again while a descendant Remove is
pending, recovery first drains/reverses the descendant's issued work. It then
checks identity ancestry (at most `MAX_DEPTH`) and the existing pending set
(at most 1024 slots, pages of at most 128) for the outermost restored Remove
ancestor. That ancestor is physically reconciled, atomically superseded and
published before the descendant retries. Existing stack frames are reused, so
dependency reversal neither duplicates operations nor exceeds `MAX_DEPTH`.
This order also applies after reopen when the child's UUID sorts first.
Installed Reproject retirement remains forward-only and is never selected as
an ancestor to reverse. The catalog's barrier and receipt rules stay intact.

A discovery, Inspect or preparation error with no active publication discards
the in-memory discovery/pending position and starts the next round from durable
facts. Its typed error remains an error; an already-consumed candidate cannot
be skipped into a successful cursor. Active publications retain their recovery
stack and continue to require actual syscall and callback drain.

A never-installed new Put whose graph edge disappears has no physical subject
for a Remove receipt. Only source-less `Put { expected: None }` in Reserved or
Reverted can use catalog's `abandon_staged`. Between drained steps in a real
mounted session, the executor checks the temporary name is Missing and the final
name is either Missing or exactly the original expected destination. It submits
those two typed observations, the full original intent, session and sealed step.
Catalog revalidates graph/stage facts and records a separate Abandoned/NotApplied
identity; `receipt` stays None. Late callbacks conflict. Reopen, exact retry and
superseded creation chains use this tagged settlement, not a fabricated success.
SQL cannot itself prove the kernel observation or drain; those remain publisher
and host obligations.

## Bounds and ownership

- Each of the two queues has 16 waiting slots plus one active operation. Syscall
  and callback queues are separate to avoid waiting for a callback queued behind
  its own syscall. Each syscall admits at most 16 exact callback attempts.
- A reconciliation round performs at most 64 orchestration steps and completes
  at most 16 publications. A step has bounded SQL pages; recovering a child may
  inspect the catalog's already-bounded pending set, one page at a time.
- All catalog discovery pages are at most 128 entries. Observed directories
  continue by last occurrence until a short/empty page; there is no new global
  scan cap. Only root and actually enumerated directories discover fresh graph
  children. Lookup-only or publisher-created directories do not expand on their
  own. Existing occurrences/aliases/cycle links are checked independently.
- The planner holds bounded pages and one unresolved occurrence. Postorder holds
  at most `MAX_DEPTH` stage snapshots and one child query result. Path resolution
  is descriptor-relative and bounded by that same ancestry limit.
- mount catalog's 1,024 pending-slot and configured realized-identity budgets remain
  authoritative. Reproject costs two pending slots; its new identity counts
  toward the permanent realized budget. Allocations are never recycled by
  success, abandonment, reversal or supersede. No TTL, compatibility migration,
  second journal, whole-graph expansion or media copy is added.

Ordinary nonreserved create/rename/unlink and writeback writes/setAttributes keep their
existing paths. Same FileId is never enough to classify an internal publication.
CAS/file cache still own pinned reads; writeback still owns dirty bytes, sealing, CAS/Ready and
business publication. New regular-file creation here uses read-only exclusive
open, without write/truncate/fsync to imitate a writeback save.

## Central verification and remaining host wiring

After integrating the mount publisher catalog candidate and adding this crate to root
membership, central verification can run, with the existing shared target and
at most two jobs (commands below have not been executed here):

```sh
CARGO_INCREMENTAL=0 cargo test --locked --offline -p weft-mount-publisher --lib
CARGO_INCREMENTAL=0 cargo clippy --locked --offline -p weft-mount-publisher --all-targets -- -D warnings
```

Contract sources distinguish these evidence boundaries:

- `native_tests.rs`: real descriptor-relative disk operations, no-follow checks,
  new symlink/inode, retained old directory/file FDs, hardlink rename no-op,
  postorder removal, collision and physical pre-install reversal. No FSKit is
  emulated and no SQL callback is fabricated for these disk tests.
- `contracts.rs`: real Item storage/SQLite/Owner unmounted backlog, strict reopen,
  no-echo, observed paging beyond 128 and graph/planner decisions. Explicit SQL
  callback fixtures test planning only, not kernel visibility.
- `queue_tests.rs`, `worker_tests.rs`, `gate_tests.rs`, `runtime_tests.rs`:
  admission budgets, dropped observers, exact/late tickets, typed error retention
  and SQL-result delivery before actual reply-completion handoff. Controlled
  oneshot barriers are lifecycle contracts, not production mount evidence.
- `runtime_tests.rs` also injects a real late SQLite discovery error and retries
  actual failed disk Inspect calls. Neither may skip a candidate or advance the
  durable cursor. A retry on an ordinary directory has no FSKit callback and
  must retain a typed error and pending reservation, never a success receipt.
- `publication_tests.rs`: real Owner/SQLite ancestor-barrier rejection, Reserved
  parent and Reverted child scheduling, and a Reverted-parent SQLite reopen
  with the child's UUID first. Local disk renames/reversals precede explicit SQL
  fixture callbacks; only the successor callbacks settle the old chains and
  unblock the cursor. Catalog IDs are not those local disk inodes, so these
  contracts do not claim mounted callback correlation or kernel visibility.
- `content_tests.rs`: real SQLite/CAS source contracts for two applied aliases,
  stable public FileId, shared new incarnation, exact callbacks, retained old
  attributes/reader/FD bytes, per-alias receipt/cursor fencing, materialized reopen
  and reverse removal, and precise pending rejection of simultaneous content and
  path changes. Ordinary-disk calls have independent physical inodes; fixture
  byte copies are test setup, never publisher behavior. The executor contract
  executes real exclusive Create in an ordinary directory and requires ReplyLost
  with no install or receipt when no native callback occurs. Gate/runtime sources
  also cover stale source/over incarnations and exact reverse classification.

The content repair's contract sources have not been executed here. After
integrating the matching catalog/host/bridge candidates, central can run:

```sh
CARGO_INCREMENTAL=0 CARGO_BUILD_JOBS=2 cargo test --locked --offline -p weft-mount-publisher --lib content_tests::
CARGO_INCREMENTAL=0 CARGO_BUILD_JOBS=2 cargo test --locked --offline -p weft-mount-publisher --lib gate::tests::replacement_ticket_fences_source_and_over_incarnations_with_the_same_file_id -- --exact
CARGO_INCREMENTAL=0 CARGO_BUILD_JOBS=2 cargo test --locked --offline -p weft-mount-publisher --lib runtime::tests::reverse_classification_preserves_both_exact_native_incarnations -- --exact
CARGO_INCREMENTAL=0 CARGO_BUILD_JOBS=2 cargo test --locked --offline -p weft-mount-publisher --lib
CARGO_INCREMENTAL=0 CARGO_BUILD_JOBS=2 cargo clippy --locked --offline -p weft-mount-publisher --all-targets -- -D warnings
```

These are central commands, not a request to run duplicate worktree builds. The
baseline Inspector contracts and existing callback/drop/close contracts remain
unchanged apart from required incarnation operands in callback fixtures.

The separate macOS SDK probe proved one Create of the new FSItem, one POSIX link
for its other temporary alias, and two rename-over operations while keeping an
old FD readable. Production instead issues Create for **each** realized alias
and must return the already-retained shared `(FileId, incarnation)` FSItem for a
subsequent Create. That exact production behavior still needs the original
mounted graph02 contract, including fresh 90-byte reads, old 78-byte FD reads,
all alias replacements and real callback/reply drain. Neither the SDK probe nor
the ordinary-disk/SQL sources above proves this production path.

The discovery and recovery fixes add four contract sources while retaining the original
20 contracts. None has been run in this worktree. Central can select the new
contracts with the following exact filters after combining the catalog delta:

```sh
CARGO_INCREMENTAL=0 cargo test --locked --offline -j 2 -p weft-mount-publisher --lib runtime::tests::discovery_sql_failure_replays_the_unrealized_candidate_before_cursor_advance -- --exact
CARGO_INCREMENTAL=0 cargo test --locked --offline -j 2 -p weft-mount-publisher --lib runtime::tests::failed_inspect_is_rechecked_on_every_round_without_advancing_cursor -- --exact
CARGO_INCREMENTAL=0 cargo test --locked --offline -j 2 -p weft-mount-publisher --lib publication::tests::reverted_child_schedules_the_reserved_ancestor_before_its_own_successor -- --exact
CARGO_INCREMENTAL=0 cargo test --locked --offline -j 2 -p weft-mount-publisher --lib publication::tests::reopen_child_uuid_first_recovers_reverted_ancestor_before_child_successor -- --exact
```

FSKit host integration must connect an authenticated mounted session and real root, mount catalog lookup/page
and leases, the explicit FSKit reply-handler delivery above, file cache readers and writeback
Writeback. Keep FSItem delivery and tryReclaim under the same identity lock,
never redirect an old FSItem to the current logical binding. Wake reconciliation
after actual page calls and organization changes, preserving a wake that arrives
during an active round. Drain publisher/native callbacks before Owner shutdown.

The production mount fixture remains required: R→A, A→B, B→A(back), with realized
c/file under A. Move B to R and back through Item storage, hold old directory/file FDs,
and separately vary ancestor depth to change a cycle target. Verify actual
no-follow type/inode, readlink, directory open/enumeration, old FD bytes, aliases,
postorder callbacks, receipt/cursor blocking, each restart phase, collisions and
late replies. Verify real kernel size/cache refresh and Finder/TextEdit/player
behavior separately. SQL/DTO assertions, ordinary-directory disk tests and the
older FSKit platform experiment mount reports cannot substitute for these production checks.

## Graph03 Move identity guard: source contracts

That historical follow-up changed only contract sources and this README. Its production
publisher files remained byte-for-byte identical to
`e573329cae36911d59fc1ea7f11fe4e4897ab729`, including the content-incarnation repair,
Inspector, strict stage verification, callback lanes and admission budgets.

The graph03 production report reached the remote-content, held-FD, alias rename,
move, atomic-replace and unlink checks before failing the first
`cycle-to-directory-physical-replacement` check. Its OS observations showed a new
B inode and a new directory at B/back while the original B disappeared. The
check also requires B's original identity to survive its ordinary graph Move;
observing a directory at back alone is insufficient. Later graph cases did not
run, and the original 25-second budget and inode assertions remain unchanged.

The required catalog delta guards both fresh lookup and fresh page realization
before their first `put(None)`. A bound, present, nonreserved occurrence of the
same edge whose actual parent has a different canonical Item from the current
graph parent is a source awaiting physical Move. Lookup returns the existing
NotFound error and page omits that destination until publication can preserve
the source. Different parent occurrences of the same canonical Item remain
valid aliases, as do new edges. The catalog guard uses the existing edge index
and a bounded existence query; it adds no schema or public API. Catalog contracts
cover those legitimate aliases and release of the guard after the Move.

With no destination occurrence, the existing publisher Source scan reuses the
present old occurrence whose edge is no longer desired at its applied parent.
The existing namespace Put performs source-to-Single and Single-to-final renames
with the original OccurrenceId, FileId and native incarnation. Only after its
actual terminal callback changes applied ancestry can the original back edge
be planned as Reproject. No new publisher branch, wakeup or synthetic receipt is
needed, and a fresh Create cannot substitute for this directory Move.

Two source contracts exercise this boundary:

- `contracts::graph_move_plans_parent_namespace_before_reprojecting_descendants`
  now calls real SQLite lookup and page before any stage reservation. Both must
  leave the target absent. It performs two actual descriptor-relative renames on
  an ordinary disk directory, retains an open directory FD and checks its inode.
  Separate explicit SQL callback fixtures preserve the catalog source identity,
  then prepare the original back occurrence's Reproject with a distinct physical
  FileId. That pending Reproject has no receipt and blocks cursor advance. Disk
  inodes and catalog IDs are independent; this is not mounted callback evidence.
- `runtime::tests::guarded_move_unmounted_round_survives_observer_drop_close_and_reopen`
  accepts an actual unmounted reconciliation round behind a controlled real
  Owner queue barrier. Dropping the Task observer cannot finish close before that
  work drains. Repeated close and SQLite reopen preserve the old B/back, absent
  destination, unadvanced cursor and backlog; subsequent planning still selects
  the old B. No mount, native callback or physical publication is simulated.

These changes depend on the catalog Move guard and have not been compiled or
executed in this worktree. After integrating the matching catalog delta, central
can run these exact filters with its existing target:

```sh
CARGO_INCREMENTAL=0 CARGO_BUILD_JOBS=2 cargo test --locked --offline -p weft-mount-publisher --lib contracts::graph_move_plans_parent_namespace_before_reprojecting_descendants -- --exact
CARGO_INCREMENTAL=0 CARGO_BUILD_JOBS=2 cargo test --locked --offline -p weft-mount-publisher --lib runtime::tests::guarded_move_unmounted_round_survives_observer_drop_close_and_reopen -- --exact
```

The original mounted graph remains the production acceptance boundary. This
delta neither expands simultaneous remote-content/path-change support nor
changes the already-integrated content-incarnation implementation. It does not
establish complete FSKit host integration acceptance.

## Graph04/05 obsolete ordinary File Put: source candidate

The active oracle samples the exact occurrence before and after descriptor-based
stat. Occurrence, FileId, incarnation, canonical Item, parent, name, kind,
presence, edge and link target remain fixed. The complete samples include file,
content/row revision and optional writeback session/durable revision. Equal samples
still require the actual size; a stable missing entry, wrong identity or size is
fatal. Changed samples return a bounded Resample without cursor progress. Dirty
size alone can be Ready while the original SQL file remains unchanged. A sealed
file or changed graph intent is Obsolete; the sampled file never rewrites the
old intent or authorizes its forward SQL. This runs before the first arm and
after actual Create/Rename drain before the Materialized terminal arm, including
direct Materialized recovery. Restored and applied files use coherent sampling
with exact identity fences too. Installed/Applied objects are never reversed.

The last sample cannot prevent a later SQL race. Only catalog's top-level
`ObsoleteRejected { reason }`, emitted after successful full rollback, enters the
private callback control path. Rollback/Cleanup wrappers, generic Conflict and
all other errors remain fatal. Gate records every accepted attempt for the full
immutable ticket and operands, replays a sticky rejection without re-running SQL
after an ABA, and forbids mixed Applied/Rejected results. The public callback
signature is unchanged: after a genuine negative reply and owned cleanup return
Ok, its Task still reports the original typed rejection to the host, while a
private envelope prevents only that acknowledged result from poisoning lane
close. Existing Gate failures also reach the Task; they are never cleared.

The executor requires the joined namespace syscall's exact EAGAIN, all admitted
attempts rejected and drained, unchanged durable pre-phase with no receipt, and
unchanged names through the retained parent descriptors. It also checks exact
catalog occurrences/incarnations and the old destination or its absence; stat
alone cannot distinguish generations sharing a public inode. Only this entire
combination becomes Obsolete. A successful syscall plus rejection, an unrelated
I/O error, late/mismatched attempt, mixed outcome, unknown reply, native failure,
retain/reclaim failure or failed completion cannot take this path. The host and
bridge still retain their own close responsibility. No wire code/message or
error-string comparison establishes recovery.

Obsolete uses the existing real reverse/drain and supersede path. A source-less
alias first reads canonical current through `file(FileId)`, comparing the complete
ItemFile, not size or a historical alias. When graph content differs, a bounded
realized page selects a present, bound, non-temporary, same-path file and
`validate_native` proves that exact incarnation is current. Its ordinary content
replacement must actually finish before the pending source-less successor is
prepared. Recovery reuses an existing dependency and re-reads fresh desired and
canonical current afterwards; a receipt is not permanent proof of currentness.
No legal current source means pending plus typed failure, not repeated blind ID
allocation. Existing frame, page, callback, round and durable pending budgets are
unchanged. Mixed remote content plus parent/name change now uses the original Put
with the catalog's two-slot stage: Create, park the old occurrence, install the
new native incarnation, then retire the old slot. It remains outside ordinary
Obsolete normalization. Reverse is permitted only before installation; an
Installed stage resumes forward retirement. Each syscall still requires the
original exact callback and owned reply drain. The same-incarnation destination
case uses unlink rather than a same-inode rename that would leave the temporary.

The mixed contracts combine actual descriptor operations, Owner/SQLite callbacks,
old file descriptors, independent alias publication and stage reopen. Ordinary
disk inode numbers remain separate from catalog identities; these tests are not
an FSKit callback emulator or a mounted acceptance claim.

Fourteen additional contracts are provided, unexecuted in this worktree:

- Active Ready/Resample/Obsolete, equal-size dirty revision changes and strict
  identity/missing/size failures use real local stat with explicit sample
  fixtures. Full writeback session/host serialization is covered by the host contracts.
- Real Owner/SQLite callback rejection, delayed reply, observer drop, graph ABA,
  repeat close/reopen, generic SQL failure and negative-reply cleanup failures
  exercise the production callback lane. Admission is controlled; these tests do
  not claim a mounted native reply or a kernel-generated namespace EAGAIN.
- Gate contracts cover all 16 attempts, stale tickets, mixed/dropped attempts and
  nested failure retention. Executor contracts classify exact errno and use
  actual descriptor-relative rename/create to reject a changed namespace.
- Real writeback catalog hook plus SetFile/Ready, disk reverse, SQL reopen, canonical
  content dependency, pending reuse, successor receipt and late-callback checks
  cover both same-incarnation seal and subsequent remote content. Ordinary-disk
  hardlinks in these fixtures do not prove FSKit's multi-alias Create behavior.

After assembling the matching catalog, host, bridge and Swift candidates, central
must run the full publisher library and strict Clippy with its existing target:

```sh
CARGO_INCREMENTAL=0 CARGO_BUILD_JOBS=2 cargo test --locked --offline -p weft-mount-publisher --lib
CARGO_INCREMENTAL=0 CARGO_BUILD_JOBS=2 cargo clippy --locked --offline -p weft-mount-publisher --all-targets -- -D warnings
```

The independent `.artifacts/p18-obsolete-recovery-01/` bundle contains exact new
test filters, previous/new complete snapshots and a guarded central patch. The
original production graph, inode assertions and 25-second budget remain required.
No historical graph04/05/06 result is reclassified as passing, and this source
candidate does not establish complete FSKit host integration acceptance.

## Observed directory caches after retirement

Graph07 on central `8d45ff79c77f32f01b0460678ed6df080b0338e9` passed the
visible directory/cycle replacements and retained descriptor assertions, then
the host reported `Publisher(Catalog(NotFound))`. The saved, closed single-read
catalog sample shows both Reprojects Applied with receipts, no active or
unsettled publication, and retained hidden observed directories 31, 32 and 34.
It does not capture the in-memory planner or prove the exact throwing call.
State request 0022 failed to connect; it was not a business NotFound response.

An Observed page and an already-open DirectoryScan can survive publications in
the same planner pass. Both consumption points now re-read the original
occurrence and its current applied ancestor chain, bounded by `MAX_DEPTH`.
An explicitly hidden or non-directory entry ends only that cached scan. Missing
rows, database errors, malformed rows and ancestor cycles remain typed failures;
there is no global NotFound catch, identity rebinding or full-pass restart.
Realized/Existing and ordinary tombstone restoration are unchanged, as are the
executor oracle, callback Gate, public APIs and all scheduling budgets.

The check does not hold a transaction through the subsequent desired query.
Publisher publications are serialized on the same owned worker, so its own
retirement cannot interleave there. A separate external namespace writer can
still change the chain between the check and desired's transaction; that error
retains its original fatal behavior. This delta does not claim to solve that
separate concurrent-mutation boundary.

Three additional source-only contracts cover an actual observed page and an
opened edge batch across real Item storage Move, catalog Reproject/postorder callbacks and
ordinary disk operations; ordinary Remove/Restore retaining the original
occurrence; and missing-row, missing-ancestor, cycle and real SQL failure
propagation. Both caches resume their original Planner. Disk identities remain
separate from catalog identities, so these are not mounted callback evidence.
The previous 50 contract sources are unchanged; all 53 must be run centrally.
No test, build, live database access, mount operation or new review was run for
this candidate. Graph07 remains failed, and its original timeout and inode
assertions remain required. Exact filters, hashes and complete previous/new
snapshots are in `.artifacts/p18-observed-cache-01/` in the publisher worktree.
