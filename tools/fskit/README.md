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
The explicit `--target-dir` sets `CARGO_TARGET_DIR`; Swift uses
`CARGO_TARGET_DIR/fskit-module-cache`, created on demand, for its rebuildable
module cache. Generated bindings, the App, compiled module objects and receipts
remain in the fixed `.artifacts` output directories, separate from this cache.
Existing caches are not moved. The main agent may retire the module cache once
the workset is complete and no active or queued consumer needs it.

From the integrated Weft repository root, with `WEFT_TARGET` set to the existing
central target directory:

```sh
python3 -B tools/fskit/build.py bindings --target-dir "$WEFT_TARGET" --output "$PWD/.artifacts/fskit/p18-bindings"
python3 -B tools/fskit/build.py bundle --target-dir "$WEFT_TARGET" --bindings "$PWD/.artifacts/fskit/p18-bindings" --output "$PWD/.artifacts/fskit/p18-bundle"
```

The first stage rebuilds the repository's `tools/weft-bindgen` and actual
`weft-mount-bridge` static/dynamic libraries, then invokes its Swift generator.
`bindings.json` records source hashes, gitlink, generator hash and actual
library/generated artifact hashes. The second stage compiles that generated
module and links it into the extension; `bundle.json` records SDK/compiler,
input receipt and app hashes. No `.swift`, `.h`, module map or `.d.ts` declaration
is hand-written as a substitute for the generator. Stale bindings fail closed.

The extension links with `_NSExtensionMain` and exported Swift `@main`, matching
the proven ExtensionKit launch path. Its production app is `WeftFiles.app`;
the embedded extension is `Contents/Extensions/WeftFSKit.appex`.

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
python3 -B tools/fskit/signing.py preflight --host-profile "$WEFT_HOST_PROFILE" --extension-profile "$WEFT_EXTENSION_PROFILE"
python3 -B tools/fskit/signing.py sign --build "$PWD/.artifacts/fskit/p18-bundle" --host-profile "$WEFT_HOST_PROFILE" --extension-profile "$WEFT_EXTENSION_PROFILE"
```

Preflight is read-only. It checks the existing identity/private key, team,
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
ditto "$PWD/.artifacts/fskit/p18-bundle/WeftFiles.app" /Applications/WeftFiles.app
/System/Library/Frameworks/CoreServices.framework/Versions/Current/Frameworks/LaunchServices.framework/Versions/Current/Support/lsregister -f /Applications/WeftFiles.app
pluginkit -a /Applications/WeftFiles.app/Contents/Extensions/WeftFSKit.appex
open /Applications/WeftFiles.app
```

Use the app's **Open File System Extensions** button and enable **Weft Files**
through System Settings. Record the actual enabled/launch state; registration
alone is not acceptance. Do not rename or repurpose the FSKit platform experiment app/profile.

The integrated central Rust caller must own this sequence:

1. Open the actual `FileHost`. For a fresh mount domain call
   `initialize_mount(MountOptions)` once; otherwise call `open_mount` to validate
   and recover the existing schema. Supply an existing catalog root Item,
   explicit mount ID, file cache/writeback limits, native uid/gid and volume name. Keep the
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
   existing strict Attach path checks the `statfs` mount path, `weftfs` type and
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

## CUA and failure acceptance

Continue the existing FSKit host integration acceptance using the production app, bindings and
signed hashes. Use real Finder to copy a file/create a folder/rename/move/delete,
TextEdit to create/edit/save and exercise replacement, and IINA to open/seek/
close a mounted media file. Record screenshots or UI evidence together with the
actual Rust/FSKit operation outcomes. GUI appearance alone does not prove local
durability. Complete the identity, native reply, EOF, error, process-exit and
normal-close cases in [the adapter contract](../../apple/WeftFSKit/README.md).
Do not run a new review cycle or treat these instructions as passed evidence.
