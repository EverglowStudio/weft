# FSKit platform experiment

**The bounded FSKit platform gate passed on macOS 27 in the fourth central run.** Six Rust contracts and all twelve mounted syscall/recovery steps passed, followed by byte-verified playback and seeking in both IINA and QuickTime from the actual mount. The signed package was enabled through System Settings. Owned cleanup proved the backend stopped and removed only the marked app, state and mount. The historical validation archive records the exact sources, artifacts, failures and remaining production mount work; it is not included in this repository. The following paragraphs retain the preceding failure/repair history. The main agent passed the Rust/Python/Swift checks. The first two installed packages failed at provisioning and extension initialization respectively. The third fresh run mounted successfully with the fixed profiles and linker entry and passed publication/save/replace/namespace, then failed directory assertions because macOS created AppleDouble sidecars. A subsequent mounted media read returned the correct length but incorrect bytes after 64 KiB. The main agent archived that evidence and completed normal cleanup before these IO repairs. This directory is the entire worker write scope. The main agent owns the build queue, signing, installation, system approval, mounted execution, and cleanup. The sole review reported no P0 and four selected P1 findings; their fixes received targeted checks, with no new review for the platform failures.

This is a macOS 27 `FSVolume.Handler` / `ReadWriteHandler` / `DataCacheHandler` / `XattrHandler` experiment. It uses a small independent Rust backend and a Swift protocol adapter. The bounded snapshot store and authenticated loopback HTTP transport are platform fixtures, not replacements for Weft storage, Rust Connect, production CAS, or mount catalog–mount publisher implementations. There is no legacy FSKit implementation or Catalyst exemption.

## Contract exercised

1. `stage` synchronizes an immutable object before publishing its name. `prepare` synchronizes a publish intent without changing the mounted namespace.
2. An independent Python publisher closes its control request before calling `open(O_CREAT|O_EXCL)`, `ftruncate`, `fsync`, `close`, `replace`, `rename`, or `unlink` on the real FSKit mount.
3. The extension's authenticated callback channel updates Rust catalog state. The directory change and operation receipt enter the same atomic, synchronized snapshot before callback success. Control requests cannot call filesystem mutation handlers.
4. Publication creates a temporary inode referencing the prepared object. Same-size `ftruncate` updates the kernel without copying that object. Rename atomically switches one directory entry. Other hard links and old descriptors retain their original inode. Unlink retains the inode's data for this bounded run.
5. Every successful write/truncate synchronizes a new on-disk data version and its catalog snapshot. This deliberately conservative fixture copies the previous data version on disk; it does not allocate or hash the complete file for every write. A failed/uncertain real catalog persistence poisons mutation admission until explicit restart. An injected pre-commit rename failure leaves both old catalog and receipt unchanged.
6. Publisher restart reads durable intent states: prepared creates a temporary entry, materialized resumes rename, applied verifies the mounted inode/length against the current catalog and skips mutation syscalls. Stale expected inode/version returns `EBUSY`. An intent-backed rename rechecks that its destination is still absent, including a new hard link to the source inode. An ordinary application rename can still replace a target. A syscall completed before the publisher's acknowledgement read is deduplicated using the callback's durable receipt. A receipt/kernel mismatch fails with an explicit remount requirement instead of declaring publication successful.
7. Native extended attributes are durable inode metadata. Hard links share them; replacement creates a separate inode and old descriptors retain their old metadata after unlink. Empty values differ from missing attributes. Metadata changes do not rewrite object bytes or alter the content-version check used by publish intents.

There is no mounted-path syscall in Rust or Swift. The backend processes bounded requests serially. Its process ownership file lock prevents two backends from opening the same state; the publisher never uses that lock. Before constructing attributes after IO, the Swift adapter compares the response revision with the newest retained snapshot for that inode. Attribute selection and construction share one synchronization context, so a delayed response cannot construct a higher FSKit attribute sequence with old fields. These bounded revision snapshots survive item reclamation. The same lock protects the item dictionary, explicit final activation/lookup/create replies, and `tryReclaim`; no await or IO occurs under it. The framework receives each item before the lock is released.

Data cache coherency is explicitly `.noCache`. Name/negative-lookup/length cache evidence must come from the mounted tests. A file `fsync` is not assumed to invoke volume `synchronize`: the test reports the actual observed callback count, and durability already precedes each successful mutation. This establishes process-crash behavior only after actual execution, never sudden power-loss durability.

The injected storage error is a pre-commit rename or xattr failure. Actual disk/fsync failure after a catalog rename and a lost extension/backend callback reply are not certified by that case. After an uncertain persistence failure, preserve evidence, unmount, restart, and remount before replay; restarting the backend alone cannot establish kernel namespace coherence. The automatic abrupt restart occurs only after the fixture has observed successful syscall boundaries.

## Bounds and deliberately missing product behavior

| Resource or behavior | Fixture contract |
| --- | --- |
| File size | 1 MiB; 512 KiB sparse/range and 196,925-byte nonzero read-boundary fixtures |
| Prepared object / byte RPC | 64 KiB; larger FSKit reads fill the supplied buffer through sequential bounded RPCs; writes retain the existing bounded short-write behavior |
| Native xattrs | 64 KiB per value, 64 names per inode, 127 UTF-8 bytes per exact name; 512 KiB aggregate names/NUL terminators/values across all retained inodes |
| HTTP frame / header | 4 MiB / 16 KiB; 5 s backend IO deadline, 10 s adapter/control deadline |
| Catalog | 256 retained inodes, 256 entries, 128 retained intents, 2,048 retained mutation events |
| Disk data | 64 MiB, at most 1,024 retained objects/versions; no GC |
| Enumeration | 32 rows per backend page; stable entry cookies with revision verifier |
| Test process | 45 s per case; failed cases remain failed; no automatic fixture reset |
| Local names | NFC, 255 UTF-8 bytes, reject empty/dot/dotdot/slash/NUL; collisions return `EEXIST` |
| File multi-entry | Real hard links; replacing one entry leaves other entries/old FDs intact |
| Cycles | Real inspectable/renameable/removable symlinks, self-loop yields `ELOOP` |

This does **not** implement graph directory occurrences, graph conflict suffix projection, complete metadata/ACL operations, Finder/TextEdit compatibility, NAS transfer, sparse network block cache, complete player/codec coverage, arbitrary APFS semantics, production outbox/CRDT synchronization, or object reclamation. Synthetic timestamps and volume space statistics describe this fixture; they are not filesystem fidelity or performance evidence. The current setter consumes only size and mode. A hard-link or symlink test does not certify the mount catalog graph projection contract.

Even a successful automated suite records `bounded_suite_passed: true` and **`full_P04_accepted: false`**. The main agent must separately resolve the roadmap's remaining graph/host/video conditions. Extension termination, a lost extension/backend callback reply, and uncertain post-rename fsync remain uncovered; publisher acknowledgement loss and a pre-commit error do not certify those conditions. An FSKit signing, permission, mount, cache, or IO failure is a FSKit platform experiment platform blocker, not a Catalyst exception.

## Selected P1 fixes and queued checks

The main agent ran these Rust, launcher, and Swift checks successfully before the first mount attempt. The commands remain here for reproducibility; their results do not establish platform launch or mount acceptance:

```sh
cd experiments/fskit-gate # From the Weft repository root.

CARGO_INCREMENTAL=0 CARGO_BUILD_JOBS=2 CARGO_TARGET_DIR="$PWD/.artifacts/cargo-target" \
  cargo test --locked --manifest-path Cargo.toml -j 2 p1_
python3 -B -m unittest discover -s checks -p 'test_launch.py' -v

mkdir -p "$PWD/.artifacts/p1-checks"
xcrun swiftc -parse-as-library -swift-version 5 -j 2 \
  -sdk "$(xcrun --sdk macosx --show-sdk-path)" \
  -target "$(uname -m)-apple-macos27.0" \
  -module-cache-path "$PWD/.artifacts/p1-checks/module-cache" \
  -framework FSKit apple/Client.swift checks/ConcurrencyChecks.swift \
  -o "$PWD/.artifacts/p1-checks/concurrency-checks"
"$PWD/.artifacts/p1-checks/concurrency-checks"
```

| Selected finding | Implementation and prepared evidence |
| --- | --- |
| P1 attribute sequencing | `apple/Client.swift` retains the newest metadata revision and constructs all attributes while synchronized. `checks/ConcurrencyChecks.swift` delays an old response until after both a newer growth and a newer shrink, checking size, parent and link count. |
| P1 lookup/reclaim identity | `apple/Volume.swift` uses explicit completion handlers for methods returning items; `GateItems.deliver` replies inside the same synchronization context as reclaim. The Swift check holds a reply in flight and checks that neither reclaim nor another lookup can cross its delivery. This helper does not emulate the kernel's reference accounting; actual mounted lookup/reclaim behavior remains pending. |
| P1 prepared rename target race | `src/store.rs` revalidates destination absence before even the same-inode no-op. `src/tests.rs` checks a newly created target and a newly created hard link, unchanged catalog/intent, and ordinary replacement. `scripts/validation.py` adds the mounted `rename-race` case, including target byte/identity preservation, no false receipt and ordinary replacement with an old FD. |
| P1 launch ownership | `scripts/gate.py` persists a launch marker before `Popen` and retains the child handle through all startup persistence. `checks/test_launch.py` injects receipt failure around a real isolated Python child, checks kill/reap, and checks cleanup refusal after missing/uncertain launch evidence, kill failure, or failed process inspection. No backend or FSKit service is launched by this check. |

The Rust checks operate on their own marked synthetic store under `.artifacts/store-checks`. Launcher checks use temporary directories under `.artifacts/launcher-checks`; only their directly owned test child can be killed. The Swift checks use bounded semaphore waits. These checks are evidence for the selected fixes only, not a replacement for build/install/mount verification.

P2 backlog only: enumeration currently uses the global catalog revision, so an unrelated write can produce `ESTALE`; cleanup can remain non-retryable after partial resource deletion. Neither is fixed in this revision.

## Provisioning failure and repair

The first run was `4e7c4875128c482c96955c4f0e8fe698`. Its backend started as PID 89571. The real mount returned 69, and the 2026-09-20 `taskgated-helper` / `amfid` log explicitly identified `studio.everglow.weft.p04.gate.fs` with `AppleMobileFileIntegrityError -413`, `No matching profile found`. The main agent subsequently cleaned up that owned run; its cleanup receipt reports `backend_stopped: true` and preserves unmarked OS containers. Its build, install, failed mount and cleanup receipts remain under `.artifacts/runs/4e7c4875128c482c96955c4f0e8fe698/evidence/`. They are historical evidence of this failed attempt and must not be overwritten or represented as acceptance of the repair.

The initial local profile inventory contained five Mac FSKit profiles for the same team but for old `dev.frain.cas*.fskit` IDs. None authorizes this gate's IDs. An iOS wildcard profile is not a Mac FSKit profile. The repair retains the existing identity, team, IDs, sandbox, network client entitlement, and hardened runtime.

The main agent subsequently provisioned a small Xcode project through the existing account and confirmed that signing still used the fixed existing certificate, with no new signing identity. That project's product is not installed; only its issued profiles feed this runner. The read-only `issued-profiles.json` under the workspace's `.artifacts/fskit-p04/provisioning/` records host authorization `988X5R3XCJ.*` and extension authorization `988X5R3XCJ.studio.everglow.weft.p04.gate.fs` with FSKit granted. The original inputs are `host.provisionprofile` and `extension.provisionprofile` in the same directory.

The supported **Mac App Development profile** inputs are:

1. Keep team `988X5R3XCJ` and bundle IDs `studio.everglow.weft.p04.gate` and `studio.everglow.weft.p04.gate.fs`; both signed application identifiers remain exact and team-prefixed. The host profile may authorize its exact ID or Apple's standard same-team `988X5R3XCJ.*`. The extension profile must authorize its exact ID and grant the FSKit Module entitlement. Other-team wildcards, partial wildcards and old probe IDs are rejected; no App Group or additional capability is needed to force an explicit host profile.
2. Select the existing Apple Development certificate with SHA-1 `BA9E5F7FC987E6B9EA69B27D7811FF46FCC5C979` and this Mac's **Provisioning UDID**. `system_profiler SPHardwareDataType -json` reports `provisioning_UDID`; its `platform_UUID` is a different identifier and is not substituted.
3. Use the issued profiles from the existing account, including profiles selected by the main agent's Xcode provisioning project. Keep the `.provisionprofile` files outside Git and pass their paths explicitly. No certificate creation, old probe ID reuse, global profile installation, or automatic account mutation is performed by this runner.

Apple documents the [development profile creation steps](https://developer.apple.com/help/account/provisioning-profiles/create-a-development-provisioning-profile/) and [profile authorization and embedding](https://developer.apple.com/documentation/technotes/tn3125-inside-code-signing-provisioning-profiles). Local `security help cms` confirms the read-only decoder; local `xcodebuild -help` says automatic `-allowProvisioningUpdates` may create certificates. This runner uses explicit downloaded inputs and does not invoke that automatic path. Apple's [FSKit sample](https://developer.apple.com/documentation/FSKit/building-a-passthrough-file-system) identifies the File system extension target and FSKit entitlement.

`check-signing` reads the two bounded CMS inputs and the existing keychain identity, then checks macOS platform, authorized App IDs (only the host accepts the standard same-team wildcard), exact prefix/team, validity dates, certificate membership, Provisioning UDID membership and the extension's FSKit grant. Signed application identifiers remain exact for both bundles. It does not initialize a run, sign, modify an account, or write evidence, including on failure. `build` repeats the preflight before deleting a build bundle or invoking a compiler, embeds the **original CMS bytes** at each bundle's `Contents/embedded.provisionprofile`, and signs the extension followed by the host. No decoded property list is used as an embedded profile. `install` and `mount` check that both embedded profile hashes match the build receipt.

Profile metadata checks and `codesign --verify` do not establish AMFI acceptance. macOS validates Apple's signed profile and DER representation on launch. Build evidence therefore records `metadata_preflight_passed` separately from `amfi_launch_accepted: false`. The provisioned run below subsequently demonstrated entitlement authorization and process launch, while still failing the actual mount gate.

The preceding explicit-profile-only revision passed 11 targeted Python checks on 2026-09-20 using synthetic metadata and mocked system commands. The host wildcard amendment adds positive/negative cases, keeps signed host entitlements exact, and applies the existing strict metadata rejection cases to both a wildcard host and an exact extension. These updated checks have not been run; the main agent owns their execution. The historical 11-check result does not certify this amendment, an Apple-issued profile or AMFI acceptance:

```sh
python3 -B -m unittest discover -s checks -p 'test_signing.py' -v
```

## Extension runtime initialization failure

Run `e0380dfda3114ac0b56921f52461fe9d` built and installed with the issued profiles, was enabled through the real UI, and started its backend. Mount again returned 69, this time after `taskgated-helper` explicitly allowed the extension's entitlements and process 94459 launched. The process then received `SIGTRAP` in `_EXRunningExtension._shared` before FSKit could probe the resource. The crash and sanitized system log are preserved in the workspace's `.artifacts/fskit-p04/provisioned-run/`; they are not evidence of a successful mount.

Read-only inspection isolated a missing linker entry point rather than a Swift callback or timeout failure:

- Xcode 27's installed `File System Extension.xctemplate/FileSystemExtension.swift` and the mature probe's `vendor/fskit/FSKitExt/FSKitExt.swift` use the same `@main` / `UnaryFileSystemExtension` entry shape as this gate. The extension-point metadata is already under `EXAppExtensionAttributes` as required by that template.
- Xcode's `DarwinProductTypes.xcspec` defines `LD_ENTRY_POINT = _NSExtensionMain` for `com.apple.product-type.app-extension`; `com.apple.product-type.extensionkit-extension` inherits it. The central provisioning project's actual link manifest confirms an alias from `_NSExtensionMain` to its debug executable entry and uses `-rdynamic`. The gate's direct `swiftc` command had neither the extension entry selection nor dynamic export setting.
- The crash starts at the gate's user `main`, then `AppExtension.main()`. In the matching system cache (ExtensionFoundation 97, UUID `231850d6-9680-3aed-890a-484d2bbefc28`), image offset `0x43cd0` branches to the fatal `brk #1` at `0x43d18` when the field at `ExtensionMain.shared + 32` is zero. Static symbol/instruction inspection shows `ExtensionMain.start(with: LaunchArguments)` fills that field. The precondition is that the standard extension bootstrap has initialized its launch arguments before `AppExtension.main()` accesses the running extension. `MainActor.assumeIsolated` is a caller in this stack; the recorded trap is inside its closure on the main thread.

The minimal repair changes only the extension link command: `-Xlinker -e -Xlinker _NSExtensionMain -Xlinker -export_dynamic`. The latter matches Xcode's `-rdynamic` behavior so the user `main` remains dynamically visible. The Swift entry, Info.plist module attributes, independent IDs, profiles, identity/team, sandbox, callbacks and deadlines remain unchanged. This repair follows the installed Xcode product contract. The main agent subsequently built, enabled and mounted fresh run `3b3338916b804b1aabdf1994fd48ed10` with it; that run's remaining IO failures are recorded below.

After the queued build, the main agent can inspect the actual gate executable without launching it:

```sh
P04_EXTENSION_EXECUTABLE="$(python3 -B -c 'import sys; sys.path.insert(0, "scripts"); from common import Run, EXT; print(Run().built_app / EXT / "Contents/MacOS/WeftP04Gate")')"
xcrun llvm-objdump --macho --private-headers "$P04_EXTENSION_EXECUTABLE"
xcrun llvm-objdump --macho --exports-trie "$P04_EXTENSION_EXECUTABLE"
xcrun llvm-objdump --macho --bind "$P04_EXTENSION_EXECUTABLE"
```

Check the extension entry binding and exported `_main`, then use the existing install/UI/start/mount/test sequence below. Link metadata inspection cannot replace actual extension launch, callbacks or mounted syscall evidence. This repair was prepared using read-only evidence inspection only; no worker build, signing, installation, service operation, mounted run, test or new review was performed.

## Mounted large-read failure and prepared repair

Run `3b3338916b804b1aabdf1994fd48ed10` has an actual successful mount and four successful syscall cases in its preserved evidence. The workspace's `.artifacts/fskit-p04/entrypoint-run/large-read-diagnostic.json` then records a 107,325-byte media file written through mounted writes of at most 32 KiB and fsync. Catalog size, stored length and stored SHA-256 matched the source. `Path.read_bytes()` returned 107,325 bytes with a different hash and the first difference at byte 65,536. Its cleanup receipt subsequently reports the backend stopped and the owned mount, app and state absent; unmarked OS containers remain preserved.

The installed Xcode 27 SDK's `FSVolume.h` ReadWriteHandler contract and `FSVolumeHandlerResult.h` [FSReadFileResult](https://developer.apple.com/documentation/fskit/fsreadfileresult) contract require copying the available requested range, with short success representing EOF. The mature probe's Handler forwards the full requested length to its read adapter. The gate instead capped the entire FSKit result at one 64 KiB RPC, which explains the observed boundary failure without claiming a kernel trace of its padding mechanism.

`GateVolume.read` now loops over at most 64 KiB per RPC and copies each reply directly into the next slice of the FSKit-provided buffer. Each reply's byte count must match the available range in that reply's catalog snapshot; a short non-EOF reply fails with EIO. The result reports the total actually filled at request completion or EOF, including zero for reads at/beyond EOF. Offset overflow and destination bounds fail explicitly. No request-sized buffer is allocated, no pointer or item lock spans an await, and final attributes retain the existing synchronized revision check. Rust RPC quotas, file limits, write behavior, cache policy and deadlines are unchanged.

The existing `range` case now also calls `large_reads`: a deterministic nonzero 196,925-byte file is written with at most 32 KiB per syscall and fsynced, then checked against catalog size and durable bytes. Assertions cover `Path.read_bytes`, three consecutive single `os.read` calls larger than 64 KiB, and single `os.pread` calls from 0, 1, 65,535, 65,536, 65,537 and 131,071, plus zero-length, exact-boundary and EOF cases. Pread must preserve the descriptor position. The JSON result includes whole-file hashes and requested/returned counts; no retry loop masks a short read. The original sparse/range and pagination assertions remain intact.

If the unchanged pagination failure stops the full suite before `range`, the main agent can execute this same read contract separately on the newly built owned mount. From this directory, the following command enforces the existing 45-second case deadline and matching build source hashes; archive its stdout with the fresh run's evidence. It does not alter the failed suite result or establish full FSKit platform experiment acceptance:

```sh
python3 -B - <<'PY'
import sys
sys.path.insert(0, "scripts")
from common import Run, command, load_json
from gate import source_hashes
run = Run()
run.require_mount()
if source_hashes() != load_json(run.evidence / "build.json")["sources"]:
    raise RuntimeError("Fixture sources changed after build; queue a fresh build/run")
print(command([sys.executable, "-B", "scripts/validation.py", "large-read"], timeout=45), end="")
PY
```

The standalone case creates `read-boundaries.bin` with O_EXCL in the owned mount root and leaves it for evidence and normal cleanup. Do not rerun it or the `range` case on that same fixture; collect another full-suite attempt on a fresh owned run. Media playback still requires a correct mounted byte comparison and actual host playback evidence after the repair.

## AppleDouble finding and prepared native-xattr repair

The third run's `pagination-diagnostic.json` reports all 70 expected entries present, 140 unique entries in total, and exactly 70 additional `._entry-*` names. Read-only inspection before cleanup found real catalog entries and 4,096-byte AppleDouble files: samples 000/035/069 had magic 0x00051607, version 0x00020000 and an ATTR record containing `com.apple.provenance`. Thus the extra entries are persisted metadata sidecars; this evidence does not show an enumeration omission. That gate revision implemented no `FSVolume.XattrHandler` and declared a maximum xattr size of zero. Apple's [XNU extended-attribute implementation](https://github.com/apple-oss-distributions/xnu/blob/main/bsd/vfs/vfs_xattr.c) invokes default storage when the native set-xattr operation returns ENOTSUP. Creation-time macOS metadata explains why ordinary file creation can need xattrs without an explicit Python setxattr call; the precise policy caller was not traced.

The selected repair adds general native `FSVolume.XattrHandler` get/set/list/delete methods and explicitly enables `xattrOperationsInhibited = false`. It retains `supportsLimitedXAttrs = false` and omits `supportedXattrNames`, following the mature probe's adapter and the installed SDK contract. The volume implements only `maximumXattrSize = 65536`; the obsolete zero-bit override is removed because FSKit gives the bits property precedence when both exist. No entitlement, profile, identity or account change is needed for this volume capability.

Rust stores an exact-key `BTreeMap<String, Vec<u8>>` on each inode. Keys are not normalized as directory filenames. Missing get/replace/delete returns ENOATTR, create-existing returns EEXIST, a missing non-delete value or invalid policy returns EINVAL, and an oversized value returns E2BIG. Empty values remain present and listed. Attribute count and aggregate capacity are checked before IO; ENOSPC leaves the catalog and mutation admission unchanged. Snapshot encoding now happens before persistence so a known frame-capacity rejection is also distinct from an uncertain filesystem failure. Successful sets/deletes use the existing synchronized atomic catalog commit and advance its revision without changing content version or applying a publisher intent. Unknown durability after actual persistence IO still poisons mutation admission.

The private fixture snapshot is now format 2 with required inode xattrs. Use a fresh owned run: format 1 is rejected, with no compatibility or migration path. The normal single-RPC/frame/file/data budgets and 45-second case deadline are unchanged. All xattr RPCs remain callback-only; the control channel cannot use them to bypass mounted syscalls.

Four prepared Rust `xattr_*` contracts cover policies/empty/binary/exact Unicode keys, content-version and intent preservation, hard links/replacement/unlinked inode/reopen, per-value/name-count/aggregate bounds, and atomic pre-commit failure with durable retry. The main agent can queue all six store checks (the four new checks plus the two original selected P1 checks) from this directory:

```sh
CARGO_INCREMENTAL=0 CARGO_BUILD_JOBS=2 \
  CARGO_TARGET_DIR="${CARGO_TARGET_DIR:-$PWD/target}" \
  cargo test --locked --manifest-path Cargo.toml -j 2
```

The original `links-names-pagination` case retains both exact 70-entry assertions and additionally runs real Darwin FD xattr syscalls. The syscall adapter uses the installed `sys/xattr.h` ABI, explicit bounded buffers, synchronous pointer lifetimes, and only normal/create/replace options. It never uses XATTR_NODEFAULT, XATTR_NOSECURITY or COPYFILE_DISABLE. Assertions cover empty/binary/64 KiB values, policy errors, native callback counts, durable catalog bytes, hard-link sharing, an old FD after replacement/unlink, directory metadata and injected pre-commit failure/retry. The fixture directory must contain exactly its two intended files, including a deliberately ordinary `._user-file`; no prefix filter can satisfy that assertion. The existing backend-kill and normal-remount cases both re-read the saved native xattr and check its durable inode.

The standalone `xattrs` case invokes the same mounted contract. For bounded diagnosis, use the source-matching 45-second command above with its final case argument changed from `large-read` to `xattrs`. It creates `xattr-checks/` with exclusive fixture names and writes `evidence/xattr-replay.json`; do not run it again, or re-enter the full suite's containing case, on the same fixture. Prefer the existing full-suite command on a fresh run. No directory assertion was relaxed, no system sidecar is hidden or discarded, and the old probe's result is not new acceptance. These new Rust and mounted contracts have not been executed by the worker.

## Main-agent commands

Run these sequentially in the main build queue after matching profiles are available and the old run's cleanup has succeeded. Set `P04_HOST_PROFILE` and `P04_EXTENSION_PROFILE` to the absolute paths of those two profiles. Preflight can run before `init`; it preserves existing failure evidence. The working directory is the experiment directory; scripts derive all paths from their own location.

```sh
cd experiments/fskit-gate # From the Weft repository root.

python3 -B scripts/gate.py check-signing \
  --identity BA9E5F7FC987E6B9EA69B27D7811FF46FCC5C979 \
  --team 988X5R3XCJ \
  --host-profile "${P04_HOST_PROFILE:?Set the host Mac development profile path}" \
  --extension-profile "${P04_EXTENSION_PROFILE:?Set the extension Mac development profile path}"
```

Proceed only after preflight succeeds. Create a fresh run so the first attempt's mount failure remains intact:

```sh
python3 -B scripts/gate.py init
python3 -B scripts/gate.py build \
  --identity BA9E5F7FC987E6B9EA69B27D7811FF46FCC5C979 \
  --team 988X5R3XCJ \
  --host-profile "${P04_HOST_PROFILE:?Set the host Mac development profile path}" \
  --extension-profile "${P04_EXTENSION_PROFILE:?Set the extension Mac development profile path}" \
  --target-dir "${CARGO_TARGET_DIR:-$PWD/target}"
python3 -B scripts/gate.py install
```

The fixed identity was confirmed again by read-only `security find-identity -v -p codesigning` on 2026-09-20. Its matching public certificate's OU was checked separately. If it is unavailable at execution time, preflight fails; the runner never creates a certificate or selects another signing identity/team. The target directory above is the main agent's cache used by the first build; an explicit `--target-dir` may select another main-assigned cache. Default Cargo cache is this experiment's `.artifacts/cargo-target`, retained by cleanup. Rust and Swift builds are sequential and use at most two jobs; `CARGO_INCREMENTAL=0`. The standalone `Cargo.lock` was resolved offline against installed packages.

`build` uses the selected Xcode SDK, compiles the small Rust binary and native Swift host/extension, creates app bundles directly, embeds validated profiles, then signs extension and host with sandbox/network/FSKit entitlements. The third package demonstrated actual mount success with those profiles and the corrected extension entry. The latest read/xattr repair still requires a fresh central build and mounted execution. Any signing, initialization or mounting rejection remains a concrete platform blocker.

After install, the main agent must confirm **Weft FSKit platform experiment Gate** in **System Settings → General → Login Items & Extensions → By Category → File System Extensions** using the actual UI. That category entry enabled the first package; its per-app detail page did not. Installation and the old package's enablement do not establish that the newly signed extension is enabled. The host app does not mount or start a backend itself.

```sh
python3 -B scripts/gate.py start
python3 -B scripts/gate.py mount
python3 -B scripts/gate.py test
python3 -B scripts/gate.py cleanup
```

`test` includes nine syscall cases, an intentionally terminated publisher process, a `SIGKILL` of only the recorded backend **while the owned mount remains active**, restart with the same endpoint/new PID, saved-byte/intent checks before unmount, normal remount, and replay. It does not run computer use. Do not concurrently edit fixture source or run another build while collecting this evidence. `build.json` binds the source hashes (including prepared checks), Rust binary hash, extension hash, Git revision/dirty state, tool versions, and actual Cargo target. Source changes after build are rejected by `test`.

For deliberate diagnosis, the separate commands are:

```sh
python3 -B scripts/gate.py remount
python3 -B scripts/gate.py crash-restart
```

Do not call `crash-restart` casually: it is a fault injection into this marked synthetic run. Neither command targets any other mount or process. Never use `pkill`, force-unmount, global `pluginkit` resets, container deletion, or a production daemon restart to make this fixture pass.

## Evidence and cleanup

`init` refuses an existing current run and creates `.artifacts/runs/<random-run-id>/` with individual ownership markers for state, mountpoint, build output, and evidence. App ID is `studio.everglow.weft.p04.gate`; extension ID is `studio.everglow.weft.p04.gate.fs`; filesystem type/scheme is `weftp04`. Installed app path includes the complete run ID. Backend binds a fresh loopback port and persists that endpoint for explicit restart. The existing registered experiment ID prevents another install from overwriting it.

- `evidence/build.json`: actual source/artifact identity, environment, and both provisioning profile UUIDs/hashes/expiry/certificate matching; no device list or decoded certificate data.
- `evidence/backend-launch.json`, `backend.json`: pre-spawn state and matching process ownership receipt; a missing receipt is never inferred to mean a launched child stopped.
- `evidence/install.json`, `mount.json`: exact installation and real mount status; resource token omitted.
- `evidence/validation.json`: per-case exit status, deadline, elapsed time and assertions, final callback state; no historical probe results.
- `evidence/crash-restart.json`, `pending-replay.json`: actual PIDs and replay prerequisites.
- `evidence/xattr-replay.json`: owned path/inode and synthetic xattr value checked after backend restart and normal remount.
- `evidence/blocked-<step>.json`: failed step and concrete reason, always `accepted: false`.
- `evidence/cleanup.json`: removed marked resources and intentionally preserved unmarked containers/cache.

Before spawning, `start` durably records `starting`. Until readiness, endpoint persistence and the running marker all succeed, a startup exception kills and reaps the directly owned child. If signaling, waiting, or persistence of its stop proof fails, the uncertain marker remains and resource deletion is refused. This also catches an interrupted launcher with no process receipt; manual diagnosis must establish exit before cleanup can proceed.

Cleanup first verifies the exact mount's scheme/run identity, unmounts without force, checks the daemon's executable/state arguments **and process start time**, then shuts it down. It requires an affirmative stop proof before deleting state and derives `backend_stopped` from that proof. It refuses recursive cleanup if another mount remains below the run. Only apps with matching bundle ID and signed ownership marker and individually marked run directories are removed. Registrations are removed by exact extension path. Evidence, Cargo cache, and macOS-created **unmarked** containers are preserved; their paths are reported. Keep hashes and sanitized summaries with the validation report, never tokens or private raw logs. Cleanup does not remove unrelated worktrees, caches, apps, mounts, or data.

On failure, read the run's evidence first. Use `cleanup` on the retained owned run after diagnosis, including after build/install/mount failure. If cleanup cannot prove ownership or unmount safely, it stops and preserves resources. Do not overwrite evidence, auto-accept failure, or reuse a dirty fixture as a new measurement.

## Sources and worker checks

Historical design inputs included independent Rust/Swift FSKit probes and their
2026-09-17 validation report. Only the essential Handler return shapes, overwrite
attributes, no-cache mode, and syscall publication pattern were reused. Those
private reference files are not required to build or run this experiment; no
legacy business package or old result is a dependency.

API signatures were checked against installed Xcode 27 headers and [Apple Handler documentation](https://developer.apple.com/documentation/fskit/fsvolume/handler), [DataCacheHandler documentation](https://developer.apple.com/documentation/fskit/fsvolume/datacachehandler). Local environment read-only checks found macOS 27.0 (26A428), selected Xcode `/Applications/Xcode-27.0.0.app/Contents/Developer`, and an existing development signing identity. These are prerequisites, not build/runtime acceptance.

The initial worker validation was Rust parsing/format checks, offline lockfile resolution, Python AST/CLI help, Swift **parse only**, and write-scope/whitespace checks. The main agent subsequently ran the selected P1 checks and the build/install/mount attempts described above. The preceding explicit-profile-only repair passed 11 pure Python checks, Python AST/CLI help and whitespace checks; its archived first-run receipt hashes and Rust/Swift source hashes remained unchanged. The host wildcard amendment changed only `scripts/signing.py`, `checks/test_signing.py` and this README; its updated unit checks were not executed by the worker. The startup repair changed only `scripts/gate.py` and this README and reached an actual mount in the third central run. The combined read/xattr repair changes only `apple/Volume.swift`, `src/model.rs`, `src/store.rs`, `src/tests.rs`, `scripts/validation.py` and this README. The worker formatted the three changed Rust sources and statically checked the source differences, Python syntax, SDK ABI and archived evidence hashes without running tests, compilation, signing, installation, service actions, mounted syscalls, CUA, commit or a new review. The read regression, native-xattr/AppleDouble behavior, remaining mounted cases and full FSKit platform experiment gate remain unaccepted.
