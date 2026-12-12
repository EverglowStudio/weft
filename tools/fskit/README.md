# Production FSKit central entry points

Run these only from the central integrated Weft checkout after the root Cargo
members, dependencies and lock have been updated by the integration owner.
This source preparation does not run any generation, build, signing, install,
mount, or application acceptance. The scripts locate Weft from their own paths.
They do not import `experiments/fskit-gate` or install tools, change accounts,
obtain certificates, modify extension enablement, or create a second daemon.

## Generate and package

Choose fresh output directories below the actual checkout's `.artifacts` and
the existing shared target directory used by the central queue. No command
deletes a prior result. Both Cargo and Swift use at most two jobs; Cargo
incremental compilation is disabled. The generator, runtime and macros must
resolve to the same clean UniFFI fork checkout at Weft's committed gitlink.

Run both stages serially through the main agent's central queue. Each stage
requires at least 30 GiB of free space on the target volume before it starts.
The explicit `--target-dir` is scoped per Cargo manifest workspace so `tools/weft-bindgen`
and `crates/weft-mount-bridge` never share cross-workspace Cargo targets or build
directories: workspace-owned `--target-dir` values isolate outputs under
`<target-dir>/fskit-<role>`, while cross-workspace targets fall back to each manifest's
own `<workspace-root>/target/fskit-<role>`. Swift uses
`<bridge-target>/fskit-module-cache`, created on demand, for its rebuildable
module cache. Generated bindings, the App, compiled module objects and receipts
remain in the fixed `.artifacts` output directories, separate from this cache.
Existing caches are not moved. The main agent may retire the module cache once
the workset is complete and no active or queued consumer needs it.

From the integrated Weft repository root, with `WEFT_TARGET` set to the existing
central target directory:

```sh
python3 -B tools/fskit/build.py bindings --target-dir "$WEFT_TARGET" --output "$PWD/.artifacts/fskit/bindings"
python3 -B tools/fskit/build.py bundle --target-dir "$WEFT_TARGET" --bindings "$PWD/.artifacts/fskit/bindings" --output "$PWD/.artifacts/fskit/bundle"
```

The first stage rebuilds the repository's `tools/weft-bindgen` and actual
`weft-mount-bridge` archive. The Swift generator extracts metadata from the
same archive linked into the extension. This keeps Cargo's locked build and
the per-manifest path checks while avoiding a second dynamic library.
`bindings.json` records source hashes, gitlink, generator hash and actual
library/generated artifact hashes. The second stage compiles that generated
module and links it into the extension; `bundle.json` records SDK/compiler,
input receipt, selected package identity and app hashes. No `.swift`, `.h`, module map or `.d.ts` declaration
is hand-written as a substitute for the generator. Stale bindings fail closed.

The extension links with `_NSExtensionMain` and exported Swift `@main`, matching
the proven ExtensionKit launch path. Its production app is `WeftFiles.app`;
the embedded extension is `Contents/Extensions/WeftFSKit.appex`.
`bundle` accepts `--app-id`, `--filesystem-type`, `--app-name` and
`--display-name`. The extension ID is always the host ID plus `.fs`. Type and
scheme share the strict `[a-z][a-z0-9]{0,14}` contract. The source plist templates
and executable/module names stay fixed; only the output plist values and app
directory use the selected identity. `bundle.json.identity` records all five
values, including the derived extension ID. A receipt without this identity
requires a new bundle; signing has no identity defaults or override flags.

## Directory handoff contract

After the two unsigned stages above, run the following from the same checkout
with a fresh output directory and `W` set to the workspace containing the
cached Cargo launcher. The Swift executable uses the generated module and real Rust bridge.
The Rust test serves authenticated loopback requests and holds acquisition,
page I/O and return at explicit barriers. It checks host ownership before
detach, saturation, error delivery, and retained cleanup failures. It does
not install an extension or mount a filesystem.

```sh
bindings="$PWD/.artifacts/fskit/bindings"
module="$PWD/.artifacts/fskit/bundle/module"
out="$PWD/.artifacts/fskit/directory-contract"
mkdir "$out"
xcrun swiftc -parse-as-library -j 2 -swift-version 5 -target "$(uname -m)-apple-macos27.0" \
  -sdk "$(xcrun --sdk macosx --show-sdk-path)" -module-cache-path "$out/cache" \
  -I "$bindings" -I "$module" -Xcc "-fmodule-map-file=$bindings/WeftMountBridgeFFI.modulemap" \
  apple/WeftFSKit/{Attributes,Callbacks,IO,Items,Namespace,NativeReply,NativeSupport,SetAttributesDiagnostic,Volume}.swift \
  apple/WeftFSKit/Contracts/DirectoryEnumeration.swift "$module/WeftMountBridge.o" \
  "$bindings/libweft_mount_bridge.a" -framework FSKit -framework Security -framework SystemConfiguration \
  -lresolv -liconv -o "$out/directory"
WEFT_FSKIT_DIRECTORY_CONTRACT="$out/directory" just -f "$W/justfile" cached-cargo test --locked \
  --manifest-path "$PWD/Cargo.toml" -p weft-mount-bridge --lib \
  ffi::resource_tests::directory::swift::generated_swift_directory_handoff -- --ignored --exact
```

## Provision and sign

The existing Apple Development certificate fingerprint is
`BA9E5F7FC987E6B9EA69B27D7811FF46FCC5C979`, team `988X5R3XCJ`.
Supply legitimate Apple-issued macOS development profiles for the production
host `studio.everglow.weft.fskit` and exact extension
`studio.everglow.weft.fskit.fs`. The host may use the team's ordinary wildcard
profile. The extension needs its own exact application identifier and FSKit
grant. A FSKit platform experiment extension profile cannot authorize this production identifier.
There is no automatic profile creation or signature fallback.

```sh
python3 -B tools/fskit/signing.py preflight --build "$PWD/.artifacts/fskit/bundle" --host-profile "$WEFT_HOST_PROFILE" --extension-profile "$WEFT_EXTENSION_PROFILE"
python3 -B tools/fskit/signing.py sign --build "$PWD/.artifacts/fskit/bundle" --host-profile "$WEFT_HOST_PROFILE" --extension-profile "$WEFT_EXTENSION_PROFILE"
```

Preflight and sign read the same `bundle.json.identity` and require exact output
host/extension plists and unsigned bundle hashes before any profile work.
The selected role determines the entitlement template, with the exact selected
application identifier. Preflight is read-only. It checks the existing identity/private key, team,
profile creation/expiry, certificate allowlist, actual Provisioning UDID and
FSKit authorization. Signing embeds the unchanged CMS bytes, signs the inner
extension first and host last, then verifies the result and hashes. CMS decode
and codesign verification are not AMFI launch acceptance. Capture actual system
launch separately. Signed entitlements are limited to sandbox, the exact
team/application identifiers, and the extension's FSKit/network-client grants.

## Central installation, mount and Attach

Installation and mount remain explicit central operations. Before installation,
compare the built app with `signed.json`, verify it with `codesign --verify
--deep --strict`, and confirm `/Applications/WeftFiles.app` does not already
exist and that this production extension is not registered elsewhere. Preserve
any existing installation instead of overwriting it. Then use the normal
`ditto`, LaunchServices and `pluginkit -a` sequence:

```sh
ditto "$PWD/.artifacts/fskit/bundle/WeftFiles.app" /Applications/WeftFiles.app
/System/Library/Frameworks/CoreServices.framework/Versions/Current/Frameworks/LaunchServices.framework/Versions/Current/Support/lsregister -f /Applications/WeftFiles.app
pluginkit -a /Applications/WeftFiles.app/Contents/Extensions/WeftFSKit.appex
open /Applications/WeftFiles.app
```

Use the app's **Open File System Extensions** button and enable **Weft Files**
through System Settings. Record the actual enabled/launch state; registration
alone is not acceptance. The explicitly selected isolated gate below may reuse
its idle test identity and matching profiles. Preserve the experiment's old app,
container and historical evidence; its profile does not authorize the different
production identifier.

The integrated central Rust caller must own this sequence:

1. Open the actual `FileHost`. For a fresh mount domain call
   `initialize_mount(MountOptions)` once; otherwise call `open_mount` to validate
   and recover the existing schema. Supply an existing catalog root Item,
   explicit mount ID, file cache/writeback limits, native uid/gid and volume name.
   `MountOptions.filesystem_type` is required: use
   `weft_mount_bridge::FileSystemType::parse("weftfs".into())?` for this default
   package, or the explicitly selected package type. Keep the
   same Owner, Store and CAS. No mount or reconciliation is implied by opening.
2. Register `weft_mount_bridge::rpc::register(mount_host, authorizer, router)` on
   the existing authenticated host router served by
   `weft_core::rpc::configured_service`. Preserve the callback/Complete routes
   and listener through shutdown. The production extension uses authenticated
   numeric loopback and `com.apple.security.network.client`.
3. Privately supply the resource URL
   `weftfs://127.0.0.1:PORT/?mount=MOUNT_ID&token=TOKEN` and an empty owned mount
   directory to `/sbin/mount -F -t weftfs RESOURCE_URL MOUNT_DIRECTORY`. Use an
   argument vector, capture output privately, and redact the token from evidence;
   do not echo the URL or put it in a committed file. Probe/load Bootstrap bind
   the same actual extension PID/start time/nonce to one public session.
4. Only after the mount command succeeds and the actual mount table identifies
   that path/resource, the owning daemon calls `MountHost::attach_mounted(path)`.
   The host reuses the exact process identity from its private Bootstrap session
   after NativeReady; callers do not retrieve or construct that identity. The
   existing strict Attach path checks the `statfs` mount path, configured type and
   mount publisher root inode before publishing, and returns the same public session.
   `NativeReady`, Bootstrap, or the command merely starting is not Attach.
5. Await real application operations and the typed host result. For shutdown,
   request `/sbin/umount MOUNT_DIRECTORY` for that exact owned mount while
   Connect remains available. Then await `MountHost::close` to drain mounted
   resources and escaped replies while Begin/Reclaim/Complete remain available.
   Stop and join the independent mount listener next. Finally close the owning
   `TroveHost`/`FileHost` to drain its remaining non-mount resources and Owner.
   A timeout/IPC disconnect never proves extension exit.

The B scope supplies a library, not a mount CLI. The above typed host composition
must be part of the central acceptance caller; this directory does not invent a
JSON Attach endpoint or claim a standalone mount command provides the product.
No global cleanup, profile permission change, automatic process kill, or removal
of unrelated apps/volumes is performed by these tools.

## Isolated synthetic generation gate

The selected test package reuses the idle `studio.everglow.weft.p04.gate` host
and exact `studio.everglow.weft.p04.gate.fs` extension identity, with
`WeftVQ3Gate.app`, display name **Weft VQ3 Gate**, and type/scheme `weftvq3`.
This packages the same production adapter and bridge. It does not change the
experiment's source, old package/container, or a daily Weft Files/Trove mount.
The containing app displays its own Info.plist name. The extension reads its
expected type from `EXAppExtensionAttributes`, checks the short name/scheme
agreement, and passes that value to Rust `connect` and volume statfs.
No Connect protocol field or extra transport is involved.

Choose a fresh `WEFT_GATE_OUTPUT` below the integrated checkout's `.artifacts`,
the existing central `WEFT_TARGET`, and the real matching `WEFT_GATE_HOST_PROFILE`
and `WEFT_GATE_EXTENSION_PROFILE`. Run serially from that checkout after the
central workspace's `just storage-check` before **each** new build stage:

```sh
python3 -B -m unittest discover -s tools/fskit -p 'test_*.py'
python3 -B tools/fskit/build.py bindings --target-dir "$WEFT_TARGET" --output "$WEFT_GATE_OUTPUT/bindings"
python3 -B tools/fskit/build.py bundle --target-dir "$WEFT_TARGET" \
  --bindings "$WEFT_GATE_OUTPUT/bindings" --output "$WEFT_GATE_OUTPUT/bundle" \
  --app-id studio.everglow.weft.p04.gate --filesystem-type weftvq3 \
  --app-name WeftVQ3Gate.app --display-name 'Weft VQ3 Gate'
python3 -B tools/fskit/signing.py preflight --build "$WEFT_GATE_OUTPUT/bundle" \
  --host-profile "$WEFT_GATE_HOST_PROFILE" --extension-profile "$WEFT_GATE_EXTENSION_PROFILE"
python3 -B tools/fskit/signing.py sign --build "$WEFT_GATE_OUTPUT/bundle" \
  --host-profile "$WEFT_GATE_HOST_PROFILE" --extension-profile "$WEFT_GATE_EXTENSION_PROFILE"
```

Check the exact test ID is still unregistered/unused and the destination absent,
then verify signed hashes before the central installation. Do not remove or
overwrite an existing app or container to make these checks pass. The normal
installation sequence for this selected package is:

```sh
ditto "$WEFT_GATE_OUTPUT/bundle/WeftVQ3Gate.app" /Applications/WeftVQ3Gate.app
/System/Library/Frameworks/CoreServices.framework/Versions/Current/Frameworks/LaunchServices.framework/Versions/Current/Support/lsregister -f /Applications/WeftVQ3Gate.app
pluginkit -a /Applications/WeftVQ3Gate.app/Contents/Extensions/WeftFSKit.appex
open /Applications/WeftVQ3Gate.app
```

Enable **Weft VQ3 Gate** using the public File System Extensions settings UI and
capture actual launch/AMFI evidence. No private preferences write can substitute
for this step. Existing profile metadata checks do not establish native launch.

From the central workspace root, set `WEFT_SOURCE` to the integrated Weft checkout
and `CARGO_TARGET_DIR` to the selected existing target. The cache wrapper supplies
the two-job limit; do not pass another `-j`. Run the relevant type/resource/host
contracts and the two non-mount gate contracts before the actual gate:

```sh
just cached-cargo test --locked --manifest-path "$WEFT_SOURCE/Cargo.toml" -p weft-mount-bridge --lib filesystem_type
just cached-cargo test --locked --manifest-path "$WEFT_SOURCE/Cargo.toml" -p weft-mount-bridge --lib resource_tests
just cached-cargo test --locked --manifest-path "$WEFT_SOURCE/Cargo.toml" -p weft-file-host --lib type_tests
just cached-cargo test --locked --manifest-path "$WEFT_SOURCE/Cargo.toml" -p weft-file-host --test generation_mount
WEFT_FSKIT_GATE_TYPE=weftvq3 just cached-cargo test --locked --manifest-path "$WEFT_SOURCE/Cargo.toml" \
  -p weft-file-host --test generation_mount actual_fskit_generation_800_801_800 -- --ignored --exact --nocapture
```

The ignored gate rejects missing, malformed, production or other type selection
before creating any run/library. The same validated `weftvq3` config supplies
MountOptions, URL scheme, mount argv, exact mount-table ownership, statfs, normal
close and strict reopen. Token, numeric loopback, process/start/nonce, public
session and root-inode checks remain required. A failed/unknown unmount retains
the exact listener/host for central recovery; there is no force cleanup.
This remains the bounded 800→801→800 capability gate. Source and synthetic
contract preparation is not a native pass or million-scale snapshot delivery.

## CUA and failure acceptance

Continue the existing FSKit host integration acceptance using the production app, bindings and
signed hashes. Use real Finder to copy a file/create a folder/rename/move/delete,
TextEdit to create/edit/save and exercise replacement, and IINA to open/seek/
close a mounted media file. Record screenshots or UI evidence together with the
actual Rust/FSKit operation outcomes. GUI appearance alone does not prove local
durability. Complete the identity, native reply, EOF, error, process-exit and
normal-close cases in [the adapter contract](../../apple/WeftFSKit/README.md).
Do not run a new review cycle or treat these instructions as passed evidence.
