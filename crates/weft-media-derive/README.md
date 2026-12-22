# Media derivation

This native Unix crate provides an independent plugin SDK/host plugin executable and a small
host helper over the existing durable ingest ingest runtime. It derives PNG previews/regions,
copies selected compressed streams into another container, or makes an explicitly
lossy H.264/AAC playback proxy. The original CAS object is read and verified; tools
receive a private copy. There is no CAS writer, SQL schema, scheduler, media-session
replacement, or archive-entry source adaptation in this crate.

**Status:** central validation passed on 2026-09-20: three identity contracts,
seven real-tool contracts, strict crate Clippy and WASM native-exclusion checking.
The tested tools were FFmpeg/ffprobe 9.0.2 and vips/vipsheader 8.18.6. The sole
independent review completed with 0 P0, 0 P1 and one nonblocking P2: subtitle-only
remux is rejected by the final audio/video decode check and remains backlog.
This does not establish image session product integration or platform presentation.

The completed-job compaction publication/compaction wiring below is a source-only candidate. It has
not been compiled or executed; the original media derivation validation does not validate
this candidate. Central validation must integrate the matching completed-job compaction storage and
ingest changes first.

The implementation was prepared on `3433a170b91e9840d8e0ad35ecc2ee57b9bd176d`.
The historical source and validation archive is not distributed with this
repository. The results above do not validate subsequent API additions or a new
host build.

## Public contract

The modules have separate responsibilities: `types` owns canonical parameters;
`image` and `video` own mature tool recipes and output validation; `process`,
`scratch`, and `work` own child/file lifetimes; `provider` implements the actual
SDK trait; `run` owns durable ingest plus the extra provider cleanup barrier. The executable
in this crate is the only additional process entry point.


`render_remux` takes a verified original in an isolated directory and renders
and checks a fixed MP4 stream copy with the worker's trusted tools. Its
`DerivationReport` pins the original, operation, producer and output digest.
`publish_prepared` accepts that report and its verified output through the
normal durable ingest and publication checks. This allows a paired node to
perform the render while the original owner publishes the derived Item.

`start_video_probe(source: CasSource, tools: ToolIdentity, config: WorkerConfig,
executable: PathBuf) -> Result<VideoProbeRun>` is the read-only CAS stream entry
point. Its `wait(&self)` and `cancel_and_wait(&self)` both return
`Result<VideoSourceInfo>`. The clonable handle retains one owned completion:
dropping observers detaches accepted work, and repeated waits retain its result.
Call cancellation joins the same registration/resolve future, SDK finish,
provider/Work close, successful unforced worker reap, and Host close. Earlier
failures survive alongside any cleanup failures.

`VideoSourceInfo { source, tools, streams }` preserves the verified content
identity (`source.version == source.hash`) and the pinned `ToolIdentity::Ffmpeg`.
Each `VideoStreamInfo` returns the actual `index`, `kind` (`Video`, `Audio`,
`Subtitle`, `Other`), `codec`, `time_base`, and optional `width`, `height`,
`sample_rate`, `channels`. Indices are not list positions; no stream selection
or sorting is implicit. The independent worker reuses the existing file-only
FFprobe recipe with packets disabled, verifies tools before/after, and verifies
the scratch input and original CAS again before returning. The existing 4 KiB
fact transport ceiling applies to the **complete** result, including identities;
oversized facts return `Capacity`, never a truncated list.

Probe shares the same single `RUNNING` permit as `start`/`start_image`; it adds
no queue, durable ingest submission, generated media, Ready receipt, or CAS writes. Ordinary
`start` keeps its existing Completed/compacted fast paths and observable behavior.
This probe addition and its direct contract sources are source-only preparation;
they have not been compiled or executed. Central validation must run the probe
unit contracts and the `video_probe` cases in `native_contract` with real tools
and the existing synthetic media corpus corpus; historical media derivation results do not validate this API.

```rust,ignore
DerivationRequest {
    recipe_version: 1,
    source: CasSource { hash, size, version },
    operation: Operation::Thumbnail { max_edge: 1024 },
    tools: inspected_image_identity,
}

Operation::Tile {
    region: Region { x, y, width, height },
    max_edge,
}

// runtime: Arc<weft_ingest::IngestRuntime>; executable: absolute PathBuf.
let submitted = request.submit(node_id, space, parent_item_id)?;
runtime.submit(submitted.clone()).await?; // durable submission or exact same-key replay
let run = weft_media_derive::start(runtime, submitted, config, executable)?;
let outcome: DerivationOutcome = run.wait().await?;
match outcome {
    DerivationOutcome::Ready(ready) => { /* retained file, request and job details */ }
    DerivationOutcome::Compacting(receipt) => { /* original bounded completion */ }
    DerivationOutcome::Compacted(receipt) => { /* original bounded completion */ }
}
// Or: run.cancel_and_wait().await. Await before closing shared files/store.
```

`WorkerConfig { cas_root, scratch_root, tools: ToolPaths }` uses absolute paths.
The CAS must already exist. Scratch must have an existing parent, be exclusively
owned by this worker, and be disjoint from CAS and the host's durable ingest staging root.
CAS disjointness and scratch locking are enforced; the host supplies a separate
Durable ingest staging root. Tools are optional by family, with both executables required
for a configured family. `ToolPaths.video_hwaccel` defaults to explicit software
(`VideoHwAccel::None`) and optionally selects a host hardware media engine
(`VideoHwAccel::VideoToolbox`, `VideoHwAccel::Vaapi { device }`, or `VideoHwAccel::Qsv { device }`,
defaulting `device` to `/dev/dri/renderD128` in JSON). `inspect_tools` is blocking and fingerprints
the configured executables without requiring hardware device availability so lossless `Operation::Remux`
and `render_remux` remain decoupled from hardware media engines. Use `validate_video_hwaccel` (and
lossy `Operation::H264Proxy` execution) to validate the host platform, character device node
accessibility, FFmpeg's `-hwaccels`/`-encoders` tables, and probed input stream hardware decode
compatibility fail-closed with `Error::HardwareAccel` (no silent CPU decode or software encode
fallback). `Operation::H264Proxy` binds its `hwaccel: VideoHwAccelBackend` into the canonical
`DerivationRequest::key()` to prevent software/hardware cache aliasing while lossless `Operation::Remux`
and post-generation software `decode_verify` remain strictly independent of hardware acceleration.

`ReadyDerivation` contains the original typed `request`, durable `JobSnapshot`,
`item_id`, actual `ItemFile { hash, size, media_type }`, `reused`, and an optional
`DerivationReport`. The report is first-generation telemetry, not storage
authority. It can be absent after Completed reuse or recovery from a prepared
Durable ingest intent. Never use an estimated output hash as the new source.

Both `DerivationRun::wait` and `cancel_and_wait` return `DerivationOutcome`.
`Full(Completed)` still yields the original `ReadyDerivation`; the active durable ingest
`RunHandle::wait` still supplies a real `JobSnapshot`. `Compacting` and `Compacted`
return only the original `CompletedJobReceipt`, after comparing its key and
complete request digest with the reconstructed `SubmitJob`. These paths do not
query deleted targets, read a report, start a provider/tool, or consult the latest
publication object. The bounded receipt has no file hash or full request; it
cannot be treated as a Ready file. A host that needs retained file details must
save the exact historical result before explicitly compacting the job.

`MediaDerive::open`, its actual SDK `Plugin` implementation, and
`MediaDerive::close` are also available for embedding. An embedding host must stop
the SDK server, then await provider close. A plugin SDK/host Cancel acknowledgement alone
does not join a blocking media task. The `start` helper owns one plugin process
through durable ingest cancellation/writer drain, provider shutdown, pipe/file worker joins,
and successful process reap. A forced/nonzero provider exit is an error, even if
Durable ingest already committed Ready; the durable job remains queryable in that case.
Dropping a run observer detaches the owned task, as with durable ingest; it does not cancel.
Dropping a close observer retains the owned cleanup task and its sticky result.
If a disk or tool operation records a sticky failure, its own invocation reports
`ProviderFailure` to the host. This preserves the RPC cause on removal even if
the worker later exits unsuccessfully. Admission refusals on other leases stay
local to their requests.
If publication has already completed when cancellation wins the observer race,
the returned durable result remains successful: retained details produce Ready,
and compacted details produce the corresponding original bounded receipt.

Cancellation during worker registration retains and awaits that same registration
before applying the existing cancellation outcome and remove/close barrier. A
successful registration still requires a non-forced, successful owned process
exit; an actual registration failure is combined with the cancellation result.
Cancellation observed before starting registration avoids launching a worker.
The startup/shutdown limits remain 60/10 seconds; cancellation does not restart
either budget. During registration, image cancellation returns `Cancelled`
without submitting durable ingest work, while ordinary `start` retains its durable Completed
race behavior.

`tests/image_startup_contract.rs` provides two explicit executable contracts: a
Host-owned executable waits at a gate before exec of the real media derivation worker, or
exits with code 23 before exec. They check cancellation observer drop, retained
completion, scratch/lock/SQL cleanup and same-root real image derivation. They
require `WEFT_M10_PYTHON` (with Pillow), `WEFT_M10_VIPS`, and
`WEFT_M10_VIPSHEADER`, with `--ignored --test-threads=1`. The public error path
does not expose an independent `ExitReport` or its `forced` flag; the crash
contract checks the actual `Host(Crashed)` status code without inventing either.

## Identity and existing storage

`CasSource.hash` is the verified lowercase BLAKE3, `size` is the actual CAS length,
and `version` is the host's true pinned source version. Synthetic media corpus manifest SHA-256 and
Archive page source versioned archive entry identities are not CAS BLAKE3. A versioned page must
first enter CAS through the existing real import path before requesting media derivation.

The canonical JSON includes all typed parameters, output operation, recipe 1,
source identity/version, tool version strings, executable BLAKE3 hashes, and
hashes of complete bounded version/build-configuration output. Its derivation
key additionally binds `ARTIFACT`, a build-time hash of this crate's implementation
sources and manifest. The command key includes the node, Item space and parent,
so distinct placements do not alias one job. `SubmitJob.publication_scope` is a
domain-separated BLAKE3 digest of the stable plugin namespace, node and Item
space; it excludes the command, parent, tool paths and credentials. Completed-job compaction keeps
one publication object per canonical derivation target in that scope and a
separate placement under each parent. Another node or Item space gets a distinct
scope. The canonical recipe still defines the provider target identity, and the
complete request digest includes the parent, name, scope and all source fields.
Paths, credentials, routes, UI generation/sequence and image session explanatory reason are
not part of this content key. The host retains its original request/reason mapping.
Executable fingerprints do not inventory every dynamically linked library;
deployment must retain the inspected tool distribution. These hashes are
identity evidence, not a claim of hermetic reproducibility across distributions.

`SubmitJob.source` persists the canonical request. Durable ingest owns stable job identity,
claim/attempt/lease, targets, staged writes, publication intent, CAS sealing, and
transactional Item/Ready publication. `expected_root` is `None`: before the tools
run there is no real output version or size to pin. `start` reconstructs and
compares the entire submitted request, including these two new fields, before
admission. `resolve` generates and validates the file
before returning its exact length and `key:output_blake3` version. The second
Durable ingest resolve revalidates and returns the same retained output. `read` serves that
pinned file in at most 256 KiB frames, followed by an empty completion frame and
EOF; it verifies length and the final content hash.

Durable ingest currently stores `application/octet-stream` in `ItemFile` and drops
`Target.metadata`. Consumers interpret the format through `request.operation`
(`media_type()`/`extension()`), and query quality/tool identity from the durable
canonical request. Width/height and timings in `Target.metadata`/the optional
report are transient. No extra root/Item/body layout or compatibility table is
introduced to disguise these limitations.

## Media recipes and image session boundary

| Operation | Recipe and validation |
| --- | --- |
| `Thumbnail { max_edge }` | Frame 0; libvips file thumbnail API uses loader shrink/pyramid facilities, applies EXIF once, exports RGBA8 sRGB PNG with alpha, fits the edge without enlargement. Orientation is removed/normal. PNG is fully decoded after writing and checked for dimensions, bands, profile, orientation and length. |
| `Tile { region, max_edge }` | `Region { x, y, width, height }` is half-open, oriented full-resolution coordinates before scaling, left/top origin, x right and y down. Autorotate, validate/crop the region, then use the same PNG recipe. This is an explicit crop; materializing the oriented source can cost a whole-image preparation pass. It is not a viewport tile scheduler or a bounded ROI decoder. |
| `Remux { container, streams }` | MP4 or Matroska; one to eight sorted, distinct, explicit video/audio/subtitle stream indices. FFmpeg `-c copy`; verify codec/shape/audio properties, packet count, every compressed-payload SHA-256 and PTS/DTS. Allow only one tick per source/output time base for rescaling. Compare packet duration when both containers expose it. No implicit transcoding on failure. |
| `H264Proxy { video_stream, audio, max_edge, crf, preset }` | Explicitly lossy SDR libx264/yuv420p MP4; edge 64..1920 even, CRF 18..35, preset `Veryfast` or `Medium`, no B frames. Optional `AudioProxy { stream, bitrate_kbps }` requests AAC-LC/twoloop at 64..320 kbps, preserves source sample rate/channel layout (native AAC rates, 1..8 channels), and rejects encoder bitrate clamping. Verify output codec/dimensions/rotation, video packet count/display PTS, audio format and endpoints (at most 2048 samples of AAC padding plus muxer rounding), then decode the complete result. |

### Leading video DTS in remuxes

FFmpeg's `AVPacket` documentation (`libavcodec/packet.h`) permits DTS to be
`AV_NOPTS_VALUE` when the file does not store it, and requires DTS not to exceed
PTS. Its Matroska demuxer (`libavformat/matroskadec.c`) assigns non-MS-compatible
packet timecodes to PTS. A missing source DTS can therefore become known during
a stream-copy remux without a payload or presentation-time change.

The validator preserves every known source DTS with the existing rescale
tolerance. It accepts a newly exposed DTS only in a video's leading missing-DTS
prefix, proved backwards from the first subsequent **known source DTS** using
each preceding packet's positive source duration and present source PTS. Every
subtraction is checked; the inferred source DTS and each generated output DTS
must not exceed their respective PTS. For example, a 44 ms source DTS anchor
minus the preceding 40 ms duration proves a 4 ms DTS, not that packet's 44 ms
PTS. Comparison still permits only one source tick plus one output tick.

Lost known DTS, filled internal holes, absent anchors, missing/nonpositive
source durations or missing prefix PTS remain errors. Unchanged `None`/`None`
timestamps retain their previous policy; audio and subtitle DTS gain no new
exception. Packet count and order, every payload hash, all PTS, known DTS and
durations exposed by both containers are still compared. The final full
audio/video decode remains mandatory. This changes no recipe, tool arguments,
public API or resource limit, and performs no timestamp repair or transcoding.

The source-only regression includes typed private counterexamples and
`remux_dts::real_b_frame_leading_dts_remux_to_ingest_ready` in `native_contract`.
Since synthetic media corpus's videos use `-bf 0`, that central-only contract uses the inspected
FFmpeg/libx264 to encode a temporary 50-frame Matroska derivative of the fixed
`video-1080p` sample. It requires real B-frame reordering and a nonempty missing
DTS prefix with a known anchor before exercising the existing media derivation/durable ingest runner,
whole Ready output and packet comparison. It imports no private video bytes.
These new contracts have not been run in the source-only worktree; the
historical results below do not validate this change.

Video input demuxers are explicitly limited to MOV/MP4 and Matroska/WebM and the
file protocol. Strict remux validation can reject a container/codec combination
that rewrites packet payloads through a bitstream filter. Proxy validation can
reject inputs without the required per-picture packet/timestamp evidence. HDR
proxy tone mapping, professional image colour, CICP and gain maps are outside
recipe 1; recognized HDR/CICP input is rejected. There is no implicit quality,
route, codec, or source substitution.
Original image reads use libvips' existing `VIPS_BLOCK_UNTRUSTED` policy, including
the first header read, to exclude delegate loaders such as ImageMagick/SVG/PDF.
The real image baseline is JPEG, PNG, native GIF and TIFF; other blocked loader
families are outside this recipe. That policy is not used to read the private
native `.v` intermediates produced by these commands.

Image session's current `ImageDerivativeRequest.region == None` **or complete stored
rectangle** maps only to `Thumbnail { max_edge: 1024 }`, including when the reason
is `TileReaderRequired`. That rectangle is emitted before orientation is known;
it is not an oriented ROI. Image session's current frame/recipe are 0/1. No current image session
request produces these explicit Tiles and there is no tile-stitching integration.

The image derivative request conversion source slice adds the pure input conversion below. Its module export
and native `weft-media` dependency are supplied separately in `wiring.patch` for
central integration; the new contracts have not been compiled or run in this
worktree. This does not change the historical media derivation validation results above.

```rust,ignore
pub fn image_request(
    source: CasSource,
    demand: weft_media::images::ImageDerivativeRequest,
    tools: ToolIdentity,
) -> weft_media_derive::Result<DerivationRequest>;
```

Supply an actual CAS manifest with `source.version == source.hash`, and an image
identity returned by `inspect_tools`. The function rejects a different original
hash, any Versioned original, a different CAS version, nonzero frame, recipe
other than 1 or edge other than 1024. It accepts absent bounds or image session's nonempty
stored bounds at `(0, 0)` within media derivation's input-pixel budget. Bounds are only hints
from the whole-image probe: they never select a crop, and the existing worker
rechecks the actual image dimensions. Reason and those hints do not enter the
canonical request. Both the complete stored rectangle and absent bounds produce
the same `Thumbnail { max_edge: 1024 }`, including `TileReaderRequired`.

The returned request passes media derivation's existing canonical validation, retaining its
source-byte, recipe, tool-family, fingerprint and request-size limits. This
conversion performs no file read or tool execution and cannot establish that a
supplied manifest or fingerprint matches real bytes. The existing worker still
verifies both and owns orientation, color, output budgets and publication. Use
the existing `submit` and `start/wait` APIs; only their real `ReadyDerivation`
result authorizes consuming the new CAS file. Item metadata provides hash/size,
not an Item-space version to substitute for the CAS content version.

`tests/image_requests.rs` prepares four central-only contracts using the fixed
Synthetic media corpus corpus, real CAS imports, `inspect_tools` and the existing media derivation/durable ingest runner.
The large strip/tile case obtains actual image session demands, checks real SQLite Ready
and bounded hashing of output/original bytes, probes the output PNG, and checks
Completed reuse without inventing a Ready result. Rejection cases use real
imported inputs and inspected tools before mutating individual invalid fields.
They cover source identity/version/budgets, the current request shape and both
image-tool fingerprints. All four are ignored by default and require the same
central media derivation environment below. This is source preparation, not evidence of
Library/FFI, Web/Apple presentation, NAS, remote derivation or renew integration.

For an explicitly selected Ready PNG, the host retains
`Representation::Preview { original }`, closes/drains the old image session, and
opens a new source-only MediaSession followed by `ImageSession::open/probe`.
`PinnedFileSource::new` defaults to Original, so the host must preserve the
preview lineage mapping instead of mislabelling this file. The old session never
implicitly changes source. The encoded PNG still passes image session's independent 8 MiB
and 4,194,304-pixel admission checks. Platform premultiplied surfaces are not the
PNG's transport format. No image session/archive page source source or FFI is changed here.

## Ownership, recovery and budgets

| Bound | Enforcement |
| --- | --- |
| Execution/admission | One shared `start`/`start_image`/`start_video_probe` run per host process, one actual provider disk/tool operation, two admitted SDK callers. Capacity rejects excess callers; durable Pending work remains in durable ingest. No additional waiting scheduler. |
| Source/output | CAS source at most 512 MiB; image input at most 67,108,864 pixels; PNG edge at most 2048 and output at most 8 MiB; video output at most 128 MiB. Final output files also use `RLIMIT_FSIZE`. |
| Scratch reuse | At most eight complete candidates and 256 MiB total, reserving the request's full output budget plus a bounded report. No LRU eviction while a target is pinned. Per-attempt workspace limit 1792 MiB is checked every 10 ms; intermediate files have a 768 MiB per-file limit. This polling budget is not a hard filesystem quota. Unlinked library scratch and filesystem overhead are not a measured disk maximum. |
| CPU/deadlines | FFmpeg codec/filter threads and libvips concurrency set to two; tool CPU rlimit 180 seconds; each owned operation's wall deadline 180 seconds, checked between reads and while supervising children. Cancellation joins blocking OS I/O; it cannot promise a deadline for a stalled kernel filesystem call. |
| Buffers/process | At most 8 MiB captured stdout, 64 KiB stderr, 16,384 probed packets, 128 streams, 4 KiB request and 16 KiB report. Pipe readers always drain/join, including overflow. Tools have 64 descriptor and zero core-dump rlimits. FFmpeg single allocation is limited to 64 MiB; libvips cache is disabled with a 32 MiB cache setting and eight cache file handles. These are not process RSS limits. |

The worker holds an exclusive `worker.lock`; tool stdin inherits that descriptor
while actual inputs are private files (`-nostdin` for FFmpeg). Reopening cannot
reclaim scratch still held by an orphaned tool after a process kill. After the
lock becomes available, opening removes owned incomplete `<key>.partial`
directories; complete candidates are hash-checked on explicit resolve. Unknown
entries are refused, not swept. Normal close joins every tool and read worker,
removes its known candidate/partial directories, syncs the root, and releases the
lock. Cleanup failures remain errors and can leave scratch for an explicit reopen.
The cancelled job remains cancelled; a different explicit identity can start.
An expired Running claim resumes only through explicit durable ingest start. No open-time
media task or automatic retry runs.
A forcibly killed provider cannot confirm child completion. The helper returns
an error; scratch remains unavailable while a surviving tool holds its inherited
lock. Explicit reopen must wait for that process to exit, rather than removing
another process's active workspace.

## Research and static evidence

The inspected mature references are the workspace's FFmpeg
`6397b2b5b6493ed5cb61bd18fdac18a32ae27548` (`fftools`, stream-copy/ffprobe docs,
native AAC encoder), libvips `bb5b1b63c96a699414157dd20ec933af16d7e6a5`
(`resample/thumbnail.c`, `conversion/autorot.c`, `foreign/pngsave.c`,
`tools/vipsheader.c`, `iofuncs/init.c`), and Immich
`202015ed95dc2aed6c03fc571067d18a1b46bf98` (media repository's mature
orientation/ICC/thumbnail/FFmpeg pipeline). See also FFmpeg's official
[stream-copy contract](https://ffmpeg.org/ffmpeg.html#Stream-copy).

During the original preparation, read-only inspection on 2026-09-20 found FFmpeg and ffprobe **8.1** at
`/opt/homebrew/Cellar/ffmpeg/8.1_1/bin`, Apple clang 17.0.0. `-version`, AAC/libx264
encoder help, scale filter help, and full option help confirmed the used options,
including passthrough timing, packet hashes, whitelists and resource controls.
No media command ran in that preparation pass. `vips`/`vipsheader` were then absent
from PATH and `/opt/homebrew/bin`; this worktree did not attempt installation.
These historical facts are not the tool expectations for central validation.

The central queue subsequently installed vips/vipsheader **8.18.6** and restored
the existing custom Homebrew FFmpeg formula after an x265 dependency update.
Actual FFmpeg/ffprobe became **9.0.2**, retaining the `--with-libvmaf` build option;
their successful version output includes `--enable-libvmaf`. No VMAF score is
claimed. `tool-health-restored.json` records resolved paths, SHA-256 and version
output; each real request records the actual executable and version-output
BLAKE3 fingerprints. `tool-options/` records successful help for all five used
libvips operations, followed by real execution in the passing image contracts.

The fixed input manifest is the existing synthetic media corpus corpus at
`.artifacts/media-fixtures/m02-synthetic-v1/manifest.json`, SHA-256
`13c00a851e0c8b1dbf2787051d0a31098a74d28cd797d5f571c45897e2ac11f7`.
Contracts verify the manifest and each selected sample before real CAS import.
The corpus is not regenerated; the leading-DTS contract creates only the
temporary derivative described above.

## Central validation results and repeatable commands

The central owner integrated this crate, merged its root member/README row,
added only its package entry to Cargo.lock, and updated the independent
architecture member/dependency fixtures (`tools/quality.py` and
`tools/test_quality.py`; 54 engineering self-tests passed). Normal local edges
remain only core, storage, ingest, plugin-sdk and plugin-host. `compile-01`
records metadata and the three passing identity contracts; after equivalent
Clippy fixes, `compile-03` records strict Clippy and rebuilt native test artifacts.
The six existing core dependency warnings remain recorded; no lint exception was
added. `wasm-01` records the passing native-exclusion check.

The following are repeatable gate/contract entry points. Central native sampling
used the already-built test binaries directly, with the exact arguments and
binary hashes in `native-01/*-report.json`, after compilation finished. Use the
central checkout/cache; do not compile two worktrees into it concurrently.
The source-only worktree's Cargo.lock remains unchanged.

```sh
WEFT_SOURCE="$PWD" # Run from the Weft repository root.
export CARGO_TARGET_DIR="${CARGO_TARGET_DIR:-$PWD/target}"
export CARGO_BUILD_JOBS=2 CARGO_INCREMENTAL=0
export WEFT_M10_CORPUS="${WEFT_M10_CORPUS:?select the fixed m02-synthetic-v1 corpus}"
export WEFT_M10_FFMPEG="${WEFT_M10_FFMPEG:?select the installed FFmpeg executable}"
export WEFT_M10_FFPROBE="${WEFT_M10_FFPROBE:?select the matching ffprobe executable}"
export WEFT_M10_PYTHON="${WEFT_M10_PYTHON:?select Python with Pillow installed}"
# The central owner supplies installed, inspected absolute paths, without fallback.
: "${WEFT_M10_VIPS:?select actual libvips executable}"
: "${WEFT_M10_VIPSHEADER:?select matching vipsheader executable}"
export WEFT_M10_VIPS WEFT_M10_VIPSHEADER
"$WEFT_M10_VIPS" --version
"$WEFT_M10_VIPSHEADER" --version
"$WEFT_M10_VIPS" thumbnail --help-operation
"$WEFT_M10_VIPS" pngsave --help-operation
"$WEFT_M10_VIPS" autorot --help-operation
"$WEFT_M10_VIPS" extract_area --help-operation
"$WEFT_M10_VIPS" bandjoin_const --help-operation
cd "$WEFT_SOURCE"
cargo test --locked -p weft-media-derive --test identity
cargo test --locked -p weft-media-derive --lib --test native_contract --no-run
cargo clippy --locked -p weft-media-derive --all-targets --no-deps -- -D warnings
cargo check --locked -p weft-media-derive --lib --target wasm32-unknown-unknown
```

The passing WASM command only checks that the native-only library is excluded
correctly; it does not establish a WASM media capability. All seven exact
contracts below passed in `native-01`. Any required rerun must remain serial,
with compilation finished and source/tool distributions frozen:

```sh
cargo test --locked -p weft-media-derive --lib process::tests::real_tool_limits_join_pipes_and_reap_before_releasing_scratch -- --ignored --exact --nocapture --test-threads=1
cargo test --locked -p weft-media-derive --test native_contract real_ffmpeg_to_ingest_ready_remux_proxy_and_completed_reuse -- --ignored --exact --nocapture --test-threads=1
cargo test --locked -p weft-media-derive --test native_contract real_vips_png_orientation_alpha_roi_and_large_inputs -- --ignored --exact --nocapture --test-threads=1
cargo test --locked -p weft-media-derive --test native_contract two_resolves_pin_one_output_and_cache_capacity_is_reclaimed_on_close -- --ignored --exact --nocapture --test-threads=1
cargo test --locked -p weft-media-derive --test native_contract cancel_real_encoder_joins_children_reclaims_scratch_and_allows_new_identity -- --ignored --exact --nocapture --test-threads=1
cargo test --locked -p weft-media-derive --test native_contract changed_tools_and_corrupt_media_fail_without_ready -- --ignored --exact --nocapture --test-threads=1
cargo test --locked -p weft-media-derive --test native_contract abrupt_ingest_stop_requires_explicit_reopen -- --ignored --exact --nocapture --test-threads=1
```

The completed-job compaction candidate adds this separate central contract (not yet run):

```sh
cargo test --locked -p weft-media-derive --test native_contract completed_compaction_replays_original_receipt_without_provider -- --ignored --exact --nocapture --test-threads=1
```

It first derives a real synthetic media corpus sample through FFmpeg and SQLite/durable ingest, preserves the
actual Full Ready result, and invokes the public owned `compact_completed`.
Same-key submit, wait and cancel must return the original Compacted receipt with
its original object revision and counts after SQL target deletion. The replay
uses a nonexistent provider executable, absent tool paths and untouched scratch,
so provider redispatch cannot pass. Scope, source and expected-root tampering
must still be rejected. Production also explicitly handles `Compacting`; this
Media derivation contract does not race the compactor to sample that intermediate state.
Persistent Compacting recovery belongs to the storage layer's real SQL contract.

Do not blanket-run ignored tests: `ingest_child_entry` is a subprocess entry used
only by the explicit recovery parent. That parent kills its own real ingest
process during FFmpeg work, drains the separately owned provider, reopens the
actual SQL/CAS directories, checks no implicit progress, then starts explicitly
after lease expiry. The cancellation contract observes a real FFmpeg PID and
checks it is gone before reusing the same scratch root. The capacity contract
does two real resolves plus streamed-hash verification, fills the retained output
budget, closes, and reopens into an actual durable ingest run. The resource contract uses
FFprobe output overflow and a real 4K decode to exercise the file-size rlimit;
its raw failure output is not counted as a valid image.

The video/image contracts combine real tools, plugin SDK/host, durable ingest durable publication and
ManagedFiles Ready reads. They check unchanged original objects, explicit quality
identity separation, completed reuse, decoded output, oriented alpha/ROI against
Pillow, and both 8192-square strip/tiled synthetic media corpus images. First generation and Completed
reuse emit separate JSON records. `first_generation_ms` includes the CAS copy,
tools and validation up to the report; `source_copy_ms` and `validation_ms` are
subintervals. `total_ms` also includes process startup, durable ingest publication/cleanup,
and the subsequent source/output CAS Ready checks, Item query and scratch
assertions. It excludes the preceding source import and following Pillow oracle.
These are single-sample preparation intervals, not reliable tail latency or
displayed-frame latency.

Recorded first-generation/Completed-reuse `total_ms` for the four-track remux was
1874/148 ms, with identical Item/file identity; the reused report was absent.
The 8192-square strip/tiled inputs took 7952/8041 ms for first generation and
13284/13351 ms for the outer `total_ms`. Both produced a 166317-byte, 1024-square
RGBA8 sRGB PNG with the same actual content hash. This is one observation per
request under the actual 9.0.2/8.18.6 tools, not an 8.1 comparison or an OS-cold
performance guarantee.

For CPU/RSS evidence, central ran the exact already-built binaries under
`/usr/bin/time -l <absolute-test-binary> --exact <test-name> --ignored --nocapture
--test-threads=1`. The image contract's outer report took 84.816 seconds across
eight derivations, imports/checks and Pillow work; that is not a single thumbnail
time. Its `.time.log` reports 79.74 user seconds, 2.99 system seconds and
836812800 bytes maximum resident set size at the parent-test observation entry.
Those fields do not isolate libvips or establish aggregate concurrent child-media
RSS. The reports explicitly preserve that scope; no time-aligned process-tree
memory measurement, reliable tail latency, GPU or presentation result is claimed.
The acceptance document retains the complete measurement boundaries and hashes.

Existing durable ingest CAS/intent/SQL crash windows and claim fencing reuse the unchanged
historical durable-ingest validation (ingest `de9be365`, combined tip
`916d8934`): seven unit, fifteen real process, four jobs, four persistence and
three exact PostgreSQL contracts. This crate adds the real tool-to-Ready
composition and explicit media/ingest stop cases; it does not duplicate that SQL
pipeline or claim new PostgreSQL evidence. Product integration, NAS execution,
mobile decoders and three-platform presentation remain outside this candidate.

Interactive image callers use `start_image_attempt` when leaving a viewport or
changing an image should stop only the current work. Its `cancel_and_wait` joins
the same durable ingest attempt through provider, disk, SQL and completion-observer cleanup;
a claimed job becomes Paused and a later explicit call resumes the same recipe
and publication identity. Pending work can remain Pending; Completed receipts
remain unchanged. Paused staging retains the existing bounded durable ingest recovery
semantics. It does not restart automatically or revive a permanently Cancelled
job. `start` and `start_image` keep their permanent cancellation contract.

## MP4 movie-timescale regression fixture

The `synthetic_mp4_movie_timescale_to_ingest_ready` contract uses an
existing synthetic **MP4** through the original `start` worker and durable ingest Ready
publication. Set `WEFT_M10_TIMESCALE_FIXTURE` to its explicit absolute path;
`WEFT_M10_FFMPEG` and `WEFT_M10_FFPROBE` select the installed, inspected tools.
It needs no synthetic media corpus corpus, Python, TS input, or private diagnostic input.

The fixed input is 5,158 bytes with SHA-256
`5542b95ce3acdf6fac913e17f96d83c3b74ac2704c328a22ec092c2cb4146178`.
Its workspace evidence path is
`.artifacts/p23-central/timeline-quantization-facts-17/linux-direct-02/media/movie90000.mp4`.
The recorded synthetic source is 64x64 H.264, 12 packets, no audio or B frames;
PTS and DTS start at 16000 in time base 1/90000 and advance by 3000 per packet.
The test pins the complete MP4 hash/size and selects stream `[0]`. Import derives
the actual BLAKE3 CAS identity; the existing worker verifies every packet's
payload, PTS, DTS and duration and decodes the result before publication. It
does not synthesize media or add a second timestamp comparator.

Only Remux to MP4 adds `-movie_timescale`, using the maximum validated time-base
denominator among the selected streams, including audio/subtitle selections.
Matroska and H264Proxy recipes, packet tolerances, resource limits and public
request fields stay unchanged. The artifact-bound derivation key changes with
this implementation. This does not add codec/container support or
resolve the existing subtitle-only final decode limitation.

The new contract retains the original typed run result, joins that same owned
run even after an assertion or observer timeout, then attempts runtime, Files,
Store and temporary-root close before reporting failure. Source/CAS equality,
scratch entries and the released inherited lock are checked on both outcomes.
No additional process owner or independently observed exit report is invented.

Central command (requires the explicit fixture and inspected tools):

```sh
cargo test --locked --offline -p weft-media-derive --test native_contract \
  synthetic_mp4_movie_timescale_to_ingest_ready \
  -- --exact --ignored --nocapture --test-threads=1
```

Central validation used the same pinned Linux 5.1.9 tools and input for both
versions: the original worker failed the existing packet timestamp check; the
candidate reached real durable ingest Ready and completed all owned close barriers. A
separate 7,119,547-byte two-track input also passed the unchanged verifier with
the candidate. On Mac 9.0.2, the synthetic contract, the original remux/proxy and
completed-reuse contract, and the B-frame DTS contract passed. The final library
suite passed 24 tests with one existing ignored test, and all-targets strict
Clippy passed. The private diagnostic was removed from the published tests.

These local results retain their own source and tool receipts. They do not
establish NAS deployment, GUI playback or the cause of an uncorrelated GUI job.

## Invocation and owned-run progress

`DerivationRun::progress()` returns the current `DerivationProgress`;
`watch_progress()` returns a read-only `DerivationProgressStream` with `latest()`
and asynchronous `message()`. Each stream has one latest value, coalesces at
4 Hz, and returns EOF after the outer terminal value. Dropping or retaining a
slow observer has no cancellation effect. `cancel_and_wait()` continues to use
the original cancellation token and owned completion, exposing Draining first.

The projection retains the real `JobKey`, the original optional durable ingest
`ProgressSnapshot` in `ingest`, and the original optional Host `ProgressUpdate`
in `inspection` for image-facts calls. These values are consumed inside the
original run future, without a monitor task or another scheduler. The outer
`DerivationProgressOutcome` is Running, Draining, Succeeded, Interrupted or
Failed with the complete media `Error`. Durable ingest's nested Succeeded describes durable ingest;
the outer Succeeded additionally requires report/Ready validation,
`finish_worker`, permit release and the original JoinHandle completion. Both
`wait` and progress observers poll that same Shared completion. Completed reuse
sets `reused` without generating synthetic processing counters. Host
CallObservation, CallCleanup and Cleanup causes remain inside the typed error.

The provider clones the original `Call.progress` through its existing `Work`.
That owner now retains one last join per bounded active invocation so the SDK
`finish_call(Call)` hook drains just that call, including abandoned blocking
work. Repeated Read chunks replace the preceding joined handle. The original
single worker, two admitted callers, deadlines, scratch lock and sticky close
result remain. A finish does not cancel another invocation.

Private CAS copy reports Transfer bytes; probe, generation, verification and
candidate publication have distinct stages. Cache reuse emits Reused. Video
FFmpeg stdout is parsed incrementally using `weft-media-derive`'s `progress` parser, with
that module's line/batch/stream limits and typed errors, in the original child
and scoped pipe readers. FFprobe JSON and libvips capture paths retain their
existing limits. Video processing uses raw `out_time_us` with Unknown total
until the pinned copyts report baseline is proven; end is followed by the
original child/EOF, packet, decode, hash/size, durable ingest and owner-close checks.

The invocation progress source contracts add original-worker per-call joining, parser/child and
cleanup failure retention, actual long-input progress before completion,
observer drop, and durable reuse. The existing real cancellation contract also
checks the outer Interrupted state after its owned wait. Only static rustfmt
has run for this candidate. Central dependency wiring, compilation, strict and
real FFmpeg/UDS/durable ingest contracts remain required; historical results above do not
validate this new source.
