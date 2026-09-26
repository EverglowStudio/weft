# Weft Apple video adapter

`MPVVideoBackend` is the sole native video backend for iOS 16 and Mac Catalyst
16. It uses fixed mpv 0.41 / FFmpeg 8.1.2 through the public `stream_cb` and OpenGL
render APIs, with ANGLE Metal ES3 rendering into its `CAMetalLayer`. Products
implement `VideoBridge` using generated typed Rust media bindings; this package
imports no product binding or Rust namespace. Rust owns intent, generations,
source identity, budgets and close; mpv owns decoding and A/V timing.

The MPV-01 minimum loop passed on Catalyst and Simulator with real Rust reads,
H.264/High10, visible output, digital application audio, seek and complete close.
Its evidence and limits are recorded in the workspace
[MPV-01 acceptance](https://github.com/EverglowStudio/weft-workspace/blob/main/docs/implementations/weft-platform/2026-09-20-provider-fskit-library/MPV-01-acceptance.md).
The MPV-02 retirement and migrated contracts require their own central execution;
source preparation is not a new passing result. The original AVFoundation
backend and resource loader are removed. AVAssetWriter test input creation and
AVFoundation/AudioToolbox/VideoToolbox platform linkage remain required.

## Product API

```swift
@MainActor
let backend = MPVVideoBackend(bridge: bridge)
// Attach backend.layer and maintain its normal layer bounds/contentsScale.
backend.apply(authoritativeRustRequest)
// Wait after Rust's Close request has been delivered:
let receipt = await backend.waitUntilClosed()
```

`VideoBridge.drain(includeResident:) async -> VideoCloseResult` returns actual
scope drain plus ordered `firstError`, at most 16 `cleanupErrors`, and a saturating
`omittedCleanupErrors`. `VideoEvent.closed` carries that report.
`VideoBackendCloseResult` retains `result` and independent `acknowledgementError`;
`acknowledged` requires actual drain and successful report acceptance. A host
retains incomplete receipts/owners and must not await Rust source-close behind a
rejected backend ACK. An error and complete resource drain can coexist.
`VideoFailure.integrity` and `.worker` preserve the bridge's original error kinds.
`VideoCapabilities.backend` and `.output` identify the actual producer as
`libmpv` / `CAMetalLayer (ANGLE Metal)`. Container and codec capabilities come
from native demux/decoder observations, not the filename or a content-type hint.

Every product `VideoBytes` construction must supply the required thread-safe
`ensureCurrent: @Sendable () throws -> Void` closure checking its original
Sendable Rust buffer/lease. The existing deallocator still owns that buffer and
host reservation. There is no default always-current implementation. Swift's
bounded copy checks current before and after Objective-C copies into the live C
callback buffer. No raw pointer crosses an await. Concurrent Rust invalidation
is not claimed to be atomic with memcpy; the current checks and local cookie/
epoch gate determine whether the callback may return a positive byte count.

## Native ownership and limits

- `WeftMediaMPV` imports the actual mpv/EGL/GLES headers. The coordinator owns
  Package.swift and the fixed binary/header closure under ignored `Artifacts`.
  It directly needs `Libmpv`, `libEGL`, and `libGLESv2`; all transitive binary and
  Apple framework linkage belongs to the coordinator's closure. No vendor ABI,
  private `wid`, MoltenVK patch or alternate rendering backend is defined here.
- Four live cookies and four global pending slots cover accepted work, including
  cancelled waiters whose tasks/bytes are still owned. One read is at most
  256 KiB, clamped before integer narrowing and to the immutable pinned size.
  Only mpv's read thread waits on NSCondition. MainActor calls the original
  asynchronous `read/value/drain`; no detached task blocks a cooperative thread.
- `cancel_fn` only flips an atomic sticky flag and signals a coalescing dispatch
  source. Its handler broadcasts under the condition and asynchronously calls
  the original `VideoRead.cancel()`. A reader checking just before cancellation
  cannot miss this wake. Slots and cookies remain owned until late tasks drain.
- Generation replacement retires old cookies permanently. The sole control
  owner first submits the stop command for the exact old generation, then
  retires its cookies and joins reader/Rust work before reloading the same
  pinned source with a new opaque token. Track replacement without an explicit
  seek retains the position sampled before stop. It does not wait for demux to seek
  itself and never exposes a file path/URL. A command reply or byte seek cannot
  acknowledge a time seek: actual PLAYBACK_RESTART and position are required.
- Native control/events use one serial GCD queue; rendering uses another. Every
  render API invocation binds the same EGL context and unbinds before yielding
  its queue. Callbacks only signal coalescing sources. At most one latest native
  observation and one MainActor delivery are retained. Rust intent stays in one
  latest request plus the active operation; mpv supplies the audio/video clock.
- Visible rendering supplies the checked layer bounds times contents scale to
  mpv's default FBO. Fixed ANGLE Metal updates its cached window size while a
  real draw acquires the drawable. A cached zero from initial surface creation
  must not prevent that draw: neither an EGL size query nor a zero-area clear
  triggers the required resize. Unattached, hidden or invalid-size layers still
  use mpv's skipped-render path and never count as presented frames. This does
  not recreate the EGL surface/context or change render callbacks or close.
- Options disable user config/scripts, external file autoload and media-reference
  access; FFmpeg nested protocols are restricted too. Demux forward/back caches
  are 8 MiB/1 MiB with a 2-second target, decoder threads are two per decoder,
  and the layer allows three drawables. These are component limits, **not** an
  RSS/GPU/audio memory bound. Opaque native/decoder/GPU use is reported unknown.
- The backend requests `videotoolbox-copy`; unsupported profiles may use mpv's
  software decoder (including High10). It never automatically transcodes. The option does not establish
  hardware decoding, physical-device behavior, A/V synchronization or physical
  speaker output. MPV-01 digital audio observations have their own evidence scope.
- Close first submits stop for the current load, then stops admission,
  wakes/cancels reads, frees the render context under its
  EGL context, finishes submitted GL work, then calls `mpv_terminate_destroy` off
  MainActor. EGL teardown and dispatch-source cancellation handlers are joined;
  registration/provider, cookies, late tasks, observations and resident byte
  owners drain before the bridge report. ACK is attempted only after every
  required scope drained. Cleanup continues after errors and the bounded report
  preserves overflow. Accepted Failed and original Rust read errors are not
  copied into Closed. Actual source shutdown remains Rust's responsibility.
- If the EGL context cannot be made current for render-context free, mpv cannot
  safely be destroyed; the backend retains its registration and returns an
  incomplete receipt with no ACK. No budget-zero shortcut claims completion.

## Native errors and read cancellation

mpv's END_FILE error is an approximate native playback cause, not proof that a
particular stream callback failed or that Rust already retained the same cause.
A cancelled, stale, closed or failed read in the same generation cannot suppress
it. The adapter preserves an unreported native error independently and assembles
its final receipt after accepted read/classification tasks join. Known normal
read invalidation submits an exact-generation stop from the owned MainActor
reader before its blocking native read returns. A stale copy check also keeps
the callback and its borrowed buffer on the original C stack until that stop is
accepted or mpv cancels the cookie. No callback invokes an mpv API. This prevents
a normal invalidation from first becoming a native load error; it does not
reclassify or hide an ERROR that mpv actually emitted. Read cancellation does
not itself emit Failed or add a cleanup error; mpv's
STOP/QUIT reasons remain non-errors. An ambiguous actual native ERROR is retained.
After Rust accepts Failed, the adapter accepts only its authoritative Close;
the paused target emitted by Rust's terminal invalidation cannot reload the
failed media or produce a duplicate failure delivery.
No equality-based deduplication combines separate native, delivery or cleanup
occurrences. A native cause already sent as Failed or retained after rejected
delivery is not copied again from its final native receipt.

`MPVNativeFailureContracts` uses actual mpv/render initialization and bounded
in-memory invalid input, without changing the pinned media samples. It covers a
real native END_FILE error followed by a held same-generation companion callback's
late cancellation, pure close during a held actual mpv read, and a native cause
plus a real bridge delivery rejection with the same Backend enum. The companion
is a direct transport callback on a GCD thread, not a second mpv-owned media file;
its close classification uses the production receipt helper after task join.
The other two contracts exercise the public backend owner and its complete ACK.
The original native-failure results remain bound to their tested source. If a
new combination reports ERROR during pure cancellation, that strict failure is
evidence to resolve, not permission to infer shared causality or relax the case.

## Terminal position observations

The first accepted Opened report fixes the duration used by the bridge. Only
when mpv reports actual EOF does the adapter bound an overrun of its playback
cursor to that known duration, the inclusive endpoint of the accepted timeline.
An in-range EOF cursor, every non-EOF cursor, and EOF with unknown duration stay
unchanged. Rust position validation and error retention remain strict; no
epsilon, generic clamp, inferred EOF or replacement clock is introduced.

Playback, seek acknowledgement and frame-available observations carry that same
cursor. The frame notification still requires the existing native render count
to advance. Its position is a playback observation, not the last decoded frame's
PTS, a synthesized frame at duration, or proof of scan-out. A held final frame
and the inclusive terminal cursor need not have the same timestamp.

## Contracts and central verification

`MPVStreamContracts` covers finite copy/current and owner lifetime, opaque/cookie
admission, sticky cancel-before-wait, late A then B/C reads, EOF-to-seek, large
capacity clamping, all four cancelled slots remaining owned, bounded ordered
error overflow, strict ACK failure and incomplete drain suppression. Closing
before initialization exercises the actual native owner without a media file.

`MPVNativePlaybackContracts/testActualNativeABCAndEOFReload` needs an explicit
`WEFT_MPV_CONTRACT_FILE` fixture and a UI-capable XCTest host. It creates a window,
blocks a real B stream callback, submits C, and checks actual new seek/frame
observations, EOF, playback after EOF, and owned close. Its bounded file fixture
is **not** the product Rust bridge. Without a supplied fixture it skips and does
not count toward acceptance. Run H.264 and High10 separately on both targets.

The fixture bridge rejects playback, seek and frame positions outside the same
strict boundary as Rust. `testActualNativeNaturalEOFClosesWithoutRejection` uses
the pinned short fixture to play from the start to actual EOF without seeking,
then requires a fully drained and acknowledged close with no retained errors.
Both contracts retain the existing bounded wait helper; neither replaces the
normal product Close/Quit gates or guarantees an EOF overrun in every run.

`testActualNativeZeroSizeLayerAttachesRendersAndCloses` first waits for actual
Opened and Paused while the layer is still zero-size and unattached. It then
attaches the layer to a real window, resumes the same owner and generation, and
requires a real frame plus advancing playback before fully acknowledged,
error-free owned close. No renderer stub, settling delay or media reload supplies
the recovery. It uses the same fixture and unchanged 20-second wait helper; run
it in the real App-hosted test target on both platforms and both fixtures.

`RangeContracts` now exercises actual MPV stream callbacks: a one-byte read at
17 cannot truncate the remainder of a 9,000,000-byte pinned source; successive
bounded reads reach exactly EOF; finite tails clamp to EOF; invalid seek/zero
capacity/oversized source admission fail without inventing EOF. MPV callback
capacities are unsigned, so a signed negative length and AVFoundation's
all-data-to-end flag no longer exist.

The third former Range contract, byte-based container identification, is now
`AppleVideoContracts.testContainerObservationUsesBytesNotFilename` in Trove's
real Rust host. It opens the unchanged AVAssetWriter MP4 with an MKV name and a
central-supplied original Matroska sample with an MP4 name, requiring actual
MPV container capabilities. The corrupt-movie contract requires absent
capabilities and no frames. A missing `TROVE_MPV_EBML_CONTRACT_FILE` fails the
container test; the coordinator supplies the original pinned M02 `tracks.mkv`,
without generating or transcoding a replacement. This moves the assertion to
the real consumer rather than retaining a second signature parser.

Trove stages this package from `apple/WeftMedia` in the actual Cargo-resolved
Weft source. `Package.swift`, Sources and the fixed 30-XCFramework/header closure
are build inputs. `Artifacts/` is ignored, and no private worktree path or floating
binary version belongs in a production build. AVFoundation remains linked for
platform dependencies and genuine test writers, independently of player removal.
The [dependency entry](tools/DEPENDENCIES.md) records the fixed release archive,
SHA verification, local installation and exact source reconstruction boundary.

Run the migrated transport contracts in the package test target and the product
contracts in Trove's UI-capable test host, using centrally assigned destinations
and shared build locations. Trove's product test target also includes the package
`RangeContracts.swift`; select the appropriate target without counting the same
contract twice. The existing
15-second product predicate deadline, 10 ms polling interval and 100 ms seek
precision are unchanged. All waits, build/test commands and required native
inputs remain the central coordinator's responsibility.

The original six Apple video contracts now use MPV, and the three interleaving
contracts preserve actual Rust Stale/Cancelled outcomes, same-generation sequence
rejection, later seek/track/play recovery and error-free full close. Generation
changes retire MPV stream cookies and reload the same pinned source: tests assert
the same Rust session/source and backend/layer plus new-generation reads/frames,
not identities of removed AVPlayer objects. Independent native END_FILE errors
must remain observable; these strict migrated cases cannot pass by swallowing an
error or extending their deadlines.

MPV-03 owns the remaining original video matrix and performance differences.
Earlier AVFoundation results remain historical evidence, including its unsupported
original MKV. They do not establish MPV support or regressions. Window-pressure
cancellation/close, multiple owners, GL context loss, full decoder/GPU allocation
and NAS renewal/outage remain separate unverified boundaries. ANGLE may retry
`nextDrawable` without a timeout after initial failure; the backend avoids
acquiring drawables for unattached/zero-size layers, but does not promise bounded
shutdown under GPU/driver failure.
