# Mount publisher

P16 publishes durable P10 organization changes through actual calls on a mounted
filesystem. P13 owns every intent, stage, identity, receipt and cursor. Preparation
is not visibility; a syscall result is not a catalog receipt; a delivered SQL
result is not native reply drain.

This is a source-only candidate for macOS and Linux. It requires the P16 catalog
schema-3 candidate, which strictly rejects the previous layout. Root Cargo
membership and dependency integration belong to the central integrator. No P16
build, test run, production FSKit wiring or mount validation is claimed here.

## Public entry points

`Publisher::open(Arc<Owner>, MountConfig)` validates the initialized catalog and
binds the existing graph root. It neither initializes schema nor mounts anything.
Accepted initialization remains owned if the caller drops its future.

| Entry point | Contract |
| --- | --- |
| `attach(PathBuf) -> Result<Task<MountedSession>>` | After a real host mount, open its root without following symlinks and verify the catalog root inode/type. Return a new session UUID for the authenticated callback bridge. A matching inode alone does not prove a real mount. |
| `reconcile() -> Result<Task<Progress>>` | One bounded round. Continue while `more && mounted`; also wake after organization changes and actual directory enumeration. |
| `callback_ticket(session, operation) -> Result<CallbackTicket>` | Capture session/op/step/direction at native handler entry. Parse the operation and slot with catalog's `temporary_operation`; never infer it from a matching inode. |
| `callback(ticket, actual, reply) -> Result<Task<PublicationCallbackResult>>` | Own callback SQL and native reply completion on the separate callback lane. The exact generic signature is in `src/runtime.rs`. |
| `supersede(operation, replacement) -> Result<Task<StagedPublication>>` | Join existing work, inspect durable phase, physically reverse a pre-install temporary object if needed, verify namespace and then link the replacement intent. Installed Reproject cannot supersede. |
| `detach() -> Result<Task<()>>` | Host first stops and drains actual native handlers. Accepted calls precede this queued detach; durable backlog remains. |
| `begin_close()` / `close().await` | Stop new publication, retain callback admission until issued work drains, then release native descriptors. Repeated close retains typed failures. Close Owner afterwards. |

`Task<T>::wait` observes accepted work. Dropping it does not cancel SQL, syscalls,
reply delivery, cleanup or close. `Progress.published` counts completed applied
publications, including individual postorder children. Abandoned creation does
not increment it. `scanned` counts bounded orchestration steps, not total rows or
an audit count. `cursor` is P13's completed local cursor; `target` is the current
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

P18 owns the cross-IPC handoff; P16 has no reply-ID registry or extra business
mutation. `BeginCallback(reply_id, ticket, operands)` registers a bounded DTO
slot and completion sender before calling P16. The closure first stores/delivers
the SQL outcome to the Begin response, then waits on the independent completion
receiver. **Begin must not await the final P16 Task to obtain the DTO.** The host
retains that final Task independently of the HTTP observer.

The native client owns the work across observer loss. It delivers the SQL result
to the actual FSKit escaping reply block, then sends `CompleteCallback` only after
that block has returned, attribute/reclaim locks have been released and this
callback's temporary resources are cleaned up. Completion does not await future
FSItem reclaim or an old open FD closing. Complete validates the full session,
original ticket and reply ID, and signals its sender directly; it must not enter
an occupied publisher lane. Control admission must remain available while Begin
calls wait for DTOs. DTO delivery failure is observer loss, not successful drain.
P18 retains the original outcome and waiter for same-ID recovery or actual native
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
| Existing same-kind Put | Rename source to Single, then rename to final. Regular-file aliases with the exact same destination inode use terminal unlink(Single), since POSIX rename would be a no-op. |
| Remove | Reserve the parent barrier, remove already-realized children postorder, then rename source to Single and unlink/rmdir it. |
| Reproject | Create New, park the old physical source at Old, rename New to final, retire old children postorder and finally unlink/rmdir Old. |

Reproject is required for Directory/CycleLink type changes and CycleLink target
changes. A new OccurrenceId/FileId belongs to the new object; old IDs, FSItems,
leases and open FDs retain the old identity. A new symlink is created with the
actual target and checked with `readlinkat`; rename or a new DTO cannot change an
old symlink's bytes. The catalog atomically switches its logical path binding
only on the actual install callback. This crate owns no parallel path binding.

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
P10 edges remain alive. The publisher uses `realized_children` with occurrence
keysets and a stack of at most catalog `MAX_DEPTH`. Each child gets its own
operation-bearing stage and real callbacks. It does not scan or delete unseen
business children. Catalog revalidates the ancestor proof and emptiness at the
actual callback; the final real rmdir can still fail. Existing FDs, immutable
readers, dirty sessions, other aliases and P10 child facts remain owned by their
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
- P13's 1,024 pending-slot and configured realized-identity budgets remain
  authoritative. Reproject costs two pending slots; its new identity counts
  toward the permanent realized budget. Allocations are never recycled by
  success, abandonment, reversal or supersede. No TTL, compatibility migration,
  second journal, whole-graph expansion or media copy is added.

Ordinary nonreserved create/rename/unlink and P15 writes/setAttributes keep their
existing paths. Same FileId is never enough to classify an internal publication.
P08/P14 still own pinned reads; P15 still owns dirty bytes, sealing, CAS/Ready and
business publication. New regular-file creation here uses read-only exclusive
open, without write/truncate/fsync to imitate a P15 save.

## Central verification and remaining host wiring

After integrating the P16 catalog candidate and adding this crate to root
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
- `contracts.rs`: real P10/SQLite/Owner unmounted backlog, strict reopen,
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

The R1-01/R1-03 repair adds four contract sources while retaining the original
20 contracts. None has been run in this worktree. Central can select the new
contracts with the following exact filters after combining the catalog delta:

```sh
CARGO_INCREMENTAL=0 cargo test --locked --offline -j 2 -p weft-mount-publisher --lib runtime::tests::discovery_sql_failure_replays_the_unrealized_candidate_before_cursor_advance -- --exact
CARGO_INCREMENTAL=0 cargo test --locked --offline -j 2 -p weft-mount-publisher --lib runtime::tests::failed_inspect_is_rechecked_on_every_round_without_advancing_cursor -- --exact
CARGO_INCREMENTAL=0 cargo test --locked --offline -j 2 -p weft-mount-publisher --lib publication::tests::reverted_child_schedules_the_reserved_ancestor_before_its_own_successor -- --exact
CARGO_INCREMENTAL=0 cargo test --locked --offline -j 2 -p weft-mount-publisher --lib publication::tests::reopen_child_uuid_first_recovers_reverted_ancestor_before_child_successor -- --exact
```

P18 must connect an authenticated mounted session and real root, P13 lookup/page
and leases, the explicit FSKit reply-handler delivery above, P14 readers and P15
writeback. Keep FSItem delivery and tryReclaim under the same identity lock,
never redirect an old FSItem to the current logical binding. Wake reconciliation
after actual page calls and organization changes, preserving a wake that arrives
during an active round. Drain publisher/native callbacks before Owner shutdown.

The production mount fixture remains required: R→A, A→B, B→A(back), with realized
c/file under A. Move B to R and back through P10, hold old directory/file FDs,
and separately vary ancestor depth to change a cycle target. Verify actual
no-follow type/inode, readlink, directory open/enumeration, old FD bytes, aliases,
postorder callbacks, receipt/cursor blocking, each restart phase, collisions and
late replies. Verify real kernel size/cache refresh and Finder/TextEdit/player
behavior separately. SQL/DTO assertions, ordinary-directory disk tests and the
older P04 mount reports cannot substitute for these production checks.
