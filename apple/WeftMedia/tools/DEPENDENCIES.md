# Fixed Apple media dependencies

`dependencies.py` belongs to the same Weft source as `Package.swift`. It installs
the MPVKit 1.0.0 closure (commit
`288527dffbc6d3e63cce147fc7b520c64a791603`) and the two patched ANGLE frameworks
recorded in `dependencies.lock.json`. No command fetches or compiles a dependency.
The supported product targets are arm64 iOS Simulator and Mac Catalyst, both
with deployment target 16. The bundled static archives also contain x86_64;
their complete bytes and architecture sets are checked, but x86_64 load commands
and execution are outside this entry's platform acceptance.

The lock retains all 28 upstream archive URLs and SHA-256 values from the fixed
MPVKit manifest, 30 XCFramework slice descriptions, 115 regular file hashes, six
framework symlinks, and the source receipts. The 27 repackaged static frameworks
remain link-only `.a` XCFrameworks; MoltenVK retains its existing `.a` layout.
The bridge uses the one fixed `Headers` directory. The lock contains the small
original plist metadata, including binary plists, as base64 so reconstruction
preserves Xcode's validated bytes. It contains no library binary or header body.
Xcode validation and the sole MPV backend remain enabled.

## Install and verify

The fixed bundle is attached to the private Weft repository release
`media-native-20260927-r1`. Use the same repository access as the source checkout.
Acquire it explicitly into a new directory, verify the archive before extraction,
then install with this source's verifier:

```sh
mkdir "$WEFT_MEDIA_DOWNLOAD"
gh release download media-native-20260927-r1 --repo EverglowStudio/weft \
  --pattern weft-media-mpvkit-1.0.0-angle-c053bf85-r2.tar.gz --dir "$WEFT_MEDIA_DOWNLOAD"
python3 - "$WEFT_MEDIA_DOWNLOAD/weft-media-mpvkit-1.0.0-angle-c053bf85-r2.tar.gz" <<'PY'
import hashlib, pathlib, sys
p = pathlib.Path(sys.argv[1])
assert p.stat().st_size == 101813062
with p.open('rb') as f:
    assert hashlib.file_digest(f, 'sha256').hexdigest() == 'a8efe2f092c3615cbbd565cf11c9af4b5757494796cd2d8f6becda8c8752f30f'
PY
tar -xzf "$WEFT_MEDIA_DOWNLOAD/weft-media-mpvkit-1.0.0-angle-c053bf85-r2.tar.gz" \
  -C "$WEFT_MEDIA_DOWNLOAD"
python3 -B tools/dependencies.py prepare --bundle "$WEFT_MEDIA_DOWNLOAD/Artifacts"
```

The release URL, archive length and SHA are also fixed in the lock. A replaced or
different archive must fail before extraction. The preparation command does not
download, discover a newer version, or accept an unverified binary receipt.

Use a complete, separately stored dependency directory containing the 30
XCFrameworks and `Headers`, at any local path. From this package directory:

```sh
python3 -B tools/dependencies.py prepare --bundle "$WEFT_MEDIA_BUNDLE"
python3 -B tools/dependencies.py verify
```

Installation copies into this package's ignored `Artifacts/`, including when the
package lives in a Cargo Git checkout. It checks the complete inventory and every
SHA, validates the exact two slices, uses `lipo` to check architectures and
`otool` to check arm64 Mach-O platforms in archives and dynamic images, and only
then publishes the private staging directory. A preexisting installation is
verified without repair or replacement. Missing files, old EGL bytes, extra
files/directories, incorrect symlinks, unsupported slices and platform mismatches
fail with a nonzero exit code. No receipt inside an input bundle is trusted as a
substitute for verification. `prepare` is not a build, launch or playback result.

Trove resolves the platform from its actual locked Cargo source:

```sh
python3 -B tools/apple.py --offline dependencies prepare --bundle "$WEFT_MEDIA_BUNDLE"
python3 -B tools/apple.py --offline dependencies verify
```

These commands run from the Trove repository. `tools/apple.py build` also verifies
this installed closure before Tuist/SwiftPM/Xcode and again when it checks that
build inputs stayed unchanged. It records the dependency tree, lock and verifier
hashes in its input evidence. There is no separate Weft checkout override.

## Reconstruct the sealed directory offline

Keep the 28 original zip files under their `<name>.xcframework.zip` names. Supply
the fixed ANGLE checkout with its public `include/` tree and the already built
`out/weft-catalyst/` and `out/weft-simulator/` outputs, including the loader fix:

```sh
python3 -B tools/dependencies.py assemble \
  --archives "$WEFT_MEDIA_ARCHIVES" \
  --angle-source "$WEFT_MEDIA_ANGLE" \
  --output "$WEFT_MEDIA_BUNDLE"
```

The output must not exist. Each zip's size and SHA are checked before selected
members are streamed to private staging. No zip paths are extracted wholesale.
ANGLE's exact four images and public headers are copied from the locked relative
paths. The recorded plist bytes and symlinks reconstruct the packaging; nested
GN framework copies, duplicate vendor header exports, signatures and other
unrecorded outputs are excluded. The entire result must pass the same SHA and
platform verification before publication. The operation does not rebuild ANGLE
or silently accept new output hashes.

## ANGLE source and rebuild record

ANGLE is fixed to `c053bf85793bbb83016b1196d04e5df3594b9bcc` from
`https://github.com/google/angle.git`. The lock records the complete observed
gclient source identities and synchronized revisions, the original `.gclient`
configuration, depot_tools revision
`b2042c50e4d8a0ecc69ebc60983024a5b477c4ca`, and the used GN/Clang SHA-256 values.
The successful build used Xcode 27.0, build 27A266a, GN 2442
(`f47f53967287`), and Chromium Clang 23 at LLVM commit
`53d18800eda3b7407e53366f27ca78e922c6e0db`. The fixed ANGLE DEPS provides the
transitive source/tool requirements. Provisioning those dependencies is a
separate, explicit operation; do not run floating gclient or depot_tools updates
as part of an application build.

`angle/catalyst.patch` preserves the original Catalyst platform fix;
`angle/framework-loader.patch` makes iOS/Catalyst EGL use its linked sibling
GLES entry points. The two checked-in GN argument files preserve the successful
Metal-only configuration and Apple's linker (`use_lld=false`). The lock pins
both patch files, both configurations, and all three patched source hashes.

For a separate clean ANGLE checkout at the fixed commit, with the fixed DEPS and
toolchain already provisioned, the recorded rebuild sequence is:

```sh
# WEFT_MEDIA_TOOLS is the absolute path to this tools directory.
# WEFT_MEDIA_ANGLE is the separately provisioned ANGLE source directory.
# WEFT_MEDIA_NINJA is the installed native ninja executable (not a depot wrapper).
# Run the workspace storage admission check before any new build.
git -C "$WEFT_MEDIA_ANGLE" apply --unidiff-zero --check "$WEFT_MEDIA_TOOLS/angle/catalyst.patch"
git -C "$WEFT_MEDIA_ANGLE" apply --unidiff-zero "$WEFT_MEDIA_TOOLS/angle/catalyst.patch"
git -C "$WEFT_MEDIA_ANGLE" apply --unidiff-zero --check "$WEFT_MEDIA_TOOLS/angle/framework-loader.patch"
git -C "$WEFT_MEDIA_ANGLE" apply --unidiff-zero "$WEFT_MEDIA_TOOLS/angle/framework-loader.patch"
mkdir -p "$WEFT_MEDIA_ANGLE/out/weft-catalyst" "$WEFT_MEDIA_ANGLE/out/weft-simulator"
cp "$WEFT_MEDIA_TOOLS/angle/catalyst.gnargs" "$WEFT_MEDIA_ANGLE/out/weft-catalyst/args.gn"
cp "$WEFT_MEDIA_TOOLS/angle/simulator.gnargs" "$WEFT_MEDIA_ANGLE/out/weft-simulator/args.gn"
cd "$WEFT_MEDIA_ANGLE"
export DEPOT_TOOLS_UPDATE=0 DEPOT_TOOLS_METRICS=0 PYTHONDONTWRITEBYTECODE=1
buildtools/mac/gn gen out/weft-catalyst --fail-on-unused-args
"$WEFT_MEDIA_NINJA" -C out/weft-catalyst -j2 libEGL libGLESv2
buildtools/mac/gn gen out/weft-simulator --fail-on-unused-args
"$WEFT_MEDIA_NINJA" -C out/weft-simulator -j2 libEGL libGLESv2
```

The stored diffs omit context-only whitespace; apply them only to the fixed
source below with `--unidiff-zero`. Their results are checked against the original
patched-source SHA values. Before running this sequence, compare actual repository/tool revisions with the
lock; after patching, compare the three changed source hashes with
`angle.patched_source_sha256`. Existing, already patched build outputs do not
need these steps; they can be passed directly to `assemble`.

**Rebuild limitation:** the fixed release supplies the already validated bundle,
including patched ANGLE. The source and packaging recipe are preserved, but a
fresh-machine source rebuild and bit-for-bit output reproducibility across
checkout paths/SDKs have not been verified. A different build that fails the
recorded SHA is rejected, even if its sources match. Qualifying a different build
requires a separately validated lock; there is no fallback dependency version.

## Direct script contracts

The contract source uses temporary byte trees and mocked inspection commands;
it needs neither Xcode nor media fixtures. Run centrally, from any directory:

```sh
python3 -B -m unittest discover -s "$WEFT_MEDIA_TOOLS" -p test_dependencies.py
```

The workspace stage records distinguish these script contracts, actual binary
verification, package compilation, and product playback. None substitutes for
another target's execution evidence.
