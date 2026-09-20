# Weft Apple video adapter

`WeftMediaApple` is an independent Swift package for iOS 16 and Mac Catalyst 16.
It uses AVFoundation for the clock, decoding, media selection and native video
surface. It imports no product binding or Rust namespace. A product implements
the small `VideoBridge` protocol using its generated, typed media FFI. Requests
come from Rust's sole backend stream; observations echo the same sequence and
generation. Swift keeps platform handles and pending platform operations only.

The M06 candidate is source preparation. No build, tests, installation, playback
or hardware-decoding measurement was performed by its implementation worker.

## Data and lifetime

- One opaque `weft-media` URL and one AVURLAsset belong to a pinned session. No
  file path, remote URL or expiring credential reaches AVFoundation. Content type
  is a routing hint; container signatures, tracks and decoder readiness come from
  actual bytes/AVFoundation. No extension alone produces an Opened event.
- The resource loader handles both finite ranges and all-data-to-end requests,
  using currentOffset, pinned size and at most 256 KiB per read/response. It admits
  at most four loading requests. Busy byte admission waits within those bounded
  requests; it does not create an unbounded queue or buffer an entire file.
- On generation change the player pauses, pending seeks are cancelled, reads
  are cancelled, and the bridge waits for the actual Rust in-flight count. A
  detached waiter is not drain completion. Remaining requests resume against the
  same pinned source; no URL replacement or source repinning occurs.
- `VideoBytes` keeps immutable NSData on the Objective-C side of
  `respondWithData:`. Its deallocator owns the Rust buffer and host lease until
  AVFoundation releases those supplied bytes. Swift Data can inline 1–14 byte
  values and call its bytesNoCopy deallocator early; the tiny `WeftMediaBytes`
  target avoids that ownership hole without duplicating business logic.
- The product reserves for generated FFI copies before copying. Trove conservatively
  reserves four times the requested length for temporary/final host payloads,
  separately from Rust's read buffer. AVFoundation's private copies, decoder
  scratch and GPU storage remain unknown, not zero or a bounded RSS claim.
- Closing removes observers, periodic callbacks, the AVPlayerLayer's player,
  item/output/asset and loading delegate, drains metadata and byte work, and
  waits for resident supplied bytes before reporting Closed. Rust then closes
  the byte source. The product must retain its session/security scope until this
  process finishes. Calling waitUntilClosed without submitting Rust's Close is
  not a close operation.

## Actual observations

Opened follows AVPlayerItem readyToPlay and loaded video/track metadata. Playback
follows timeControlStatus/currentTime/rate, and Ended follows the actual end
notification. Exact seeks use zero tolerances and a completion callback; new Rust
targets cancel an old seek and only the current generation can acknowledge it.
Play/rate changes during the same seek retain its completion for that same target.
Track selection reports currentMediaSelection, including the default audio option
and disabled subtitles, rather than echoing the requested ID.

Every quarter second the adapter may sample a new AVPlayerItemVideoOutput buffer
while AVPlayerLayer is ready. The buffer stays native and is released within an
autorelease pool before its decoded reservation is released. A frame report proves
decoded availability with a ready layer, not scan-out, FPS, hardware acceleration
or physical-device performance. The coordinator must observe the actual surface.

Hardware decode, codec profile, decoder scratch, GPU bytes and seamless transport
renewal are unknown. The stable resource-loader URL is suitable for a source-owned
renewable channel, but real NAS renewal/outage tests require P14/M12. M06 does not
provide network credentials or silently restart playback after ticket expiry.

## Integration and central verification

Trove stages this package from `apple/WeftMedia` in the **actual Cargo-resolved
Weft checkout**, hashes Package.swift and Sources, and uses a local SwiftPM
reference. There is no alternate checkout, generated-code copy or product import
here. Publish Weft and pin Trove before central generation/build.

RangeContracts covers AVFoundation's all-data-to-end interpretation, EOF/range
rejection and byte-based container observation. Run centrally from this package
with the coordinator's simulator and shared build location:

```sh
xcodebuild -scheme WeftMediaApple \
  -destination "platform=iOS Simulator,id=$TROVE_SIMULATOR" \
  -derivedDataPath "$WEFT_APPLE_TEST_BUILD" -jobs 2 \
  CODE_SIGNING_ALLOWED=NO CODE_SIGNING_REQUIRED=NO test
```

Trove's `apps/apple/Tests` exercises the real generated FFI, Rust file sources,
AVFoundation H.264, cancellation/seek/close and retained native allocations. Its
test writer produces a small changing video in an isolated temporary directory.
This decoder/lifecycle fixture does not replace M02's original format matrix,
actual simulator UI, Catalyst runtime, track visibility/audibility or NAS tests.

The implementation follows [Apple's resource-data lifetime contract](https://developer.apple.com/documentation/avfoundation/avassetresourceloadingdatarequest/respond(with:)),
[all-data-to-end semantics](https://developer.apple.com/documentation/avfoundation/avassetresourceloadingdatarequest/requestsalldatatoendofresource),
and [seek completion guidance](https://developer.apple.com/library/archive/qa/qa1820/_index.html).
The workspace's pinned KSPlayer was consulted for AVPlayer item, seek and track
lifetimes; its broad-format backend was not copied or added speculatively.
