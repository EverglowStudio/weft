import { BufferTarget, EncodedAudioPacketSource, EncodedPacketSink, EncodedVideoPacketSource, Mp4OutputFormat, Output } from "mediabunny";
import type { EncodedPacket, InputAudioTrack, InputVideoTrack } from "mediabunny";
import { MAX_PACKET_BYTES, MAX_SEGMENT_BYTES, MAX_SEGMENT_PACKETS } from "./io.ts";
import type { VideoIO, VideoLease } from "./io.ts";

export interface Fragment {
  bytes: Uint8Array<ArrayBuffer> | null;
  start: number;
  end: number;
  audioId: string | null;
  release(): void;
}

async function countPackets(io: VideoIO, sink: EncodedPacketSink, first: EncodedPacket | null,
  end: number, stopAtKey: boolean): Promise<number> {
  let bytes = 0;
  let count = 0;
  for (let packet = first; packet; packet = await sink.getNextPacket(packet, { metadataOnly: true })) {
    if (count > 0 && (stopAtKey ? packet.type === "key" : packet.timestamp >= end)) break;
    if (++count > MAX_SEGMENT_PACKETS || packet.byteLength > MAX_PACKET_BYTES
      || packet.sideData.alphaByteLength || (bytes += packet.byteLength) > MAX_SEGMENT_BYTES) io.fail("Busy");
  }
  return bytes;
}

/** Remux one GOP only. Packet timestamps and codec payloads are not re-encoded. */
export async function remuxFragment(io: VideoIO, generation: bigint, video: InputVideoTrack,
  audio: InputAudioTrack | null, position: number, duration: number): Promise<Fragment> {
  io.current(generation);
  const videoSink = new EncodedPacketSink(video);
  const first = await videoSink.getKeyPacket(position, { metadataOnly: true })
    ?? await videoSink.getFirstKeyPacket({ metadataOnly: true });
  if (!first) io.fail("Unsupported");
  const next = await videoSink.getNextKeyPacket(first, { metadataOnly: true });
  const start = Math.max(0, first.timestamp);
  const end = Math.min(duration, next?.timestamp ?? duration);
  if (end <= start || end - start > 16) io.fail("Busy");
  const audioSink = audio ? new EncodedPacketSink(audio) : null;
  const firstAudio = audioSink ? await audioSink.getPacket(start, { metadataOnly: true })
    ?? await audioSink.getFirstPacket({ metadataOnly: true }) : null;
  const packetBytes = await countPackets(io, videoSink, first, end, true)
    + (audioSink ? await countPackets(io, audioSink, firstAudio, end, false) : 0);
  if (packetBytes > MAX_SEGMENT_BYTES) io.fail("Busy");
  // Input packets + BufferTarget growth, final copy, and bounded MP4 metadata.
  let scratch: VideoLease | null = io.reserve(generation, packetBytes * 4 + 524_288);
  const target = new BufferTarget();
  const output = new Output({ target, format: new Mp4OutputFormat({ fastStart: "fragmented", minimumFragmentDuration: 16 }) });
  let result: Uint8Array<ArrayBuffer> | null = null;
  try {
    const videoCodec = await video.getCodec();
    const videoConfig = await video.getDecoderConfig();
    if (!videoCodec || !videoConfig) io.fail("Unsupported");
    const videoSource = new EncodedVideoPacketSource(videoCodec);
    output.addVideoTrack(videoSource);
    let audioSource: EncodedAudioPacketSource | null = null;
    const audioConfig = audio ? await audio.getDecoderConfig() : null;
    if (audio) {
      const codec = await audio.getCodec();
      if (!codec || !audioConfig) io.fail("Unsupported");
      audioSource = new EncodedAudioPacketSource(codec);
      output.addAudioTrack(audioSource);
    }
    await output.start();
    let count = 0;
    for (let packet = await videoSink.getKeyPacket(first.timestamp) ?? await videoSink.getFirstKeyPacket(); packet;
      packet = await videoSink.getNextPacket(packet)) {
      if (count > 0 && packet.type === "key") break;
      io.current(generation);
      if (++count > MAX_SEGMENT_PACKETS) io.fail("Busy");
      await videoSource.add(packet, { decoderConfig: videoConfig });
    }
    videoSource.close();
    if (audioSink && audioSource && audioConfig) {
      count = 0;
      for (let packet = await audioSink.getPacket(start) ?? await audioSink.getFirstPacket(); packet;
        packet = await audioSink.getNextPacket(packet)) {
        if (packet.timestamp >= end) break;
        io.current(generation);
        if (++count > MAX_SEGMENT_PACKETS) io.fail("Busy");
        await audioSource.add(packet, { decoderConfig: audioConfig });
      }
      audioSource.close();
    }
    await output.finalize();
    io.current(generation);
    if (!target.buffer || target.buffer.byteLength > packetBytes + 524_288) io.fail("Busy");
    result = new Uint8Array(target.buffer);
    target.buffer = null;
    scratch.finish();
    const retained = scratch;
    scratch = null;
    const fragment: Fragment = { bytes: result, start, end, audioId: audio ? `audio:${audio.id}` : null,
      release() { fragment.bytes = null; retained.dispose(); } };
    result = null;
    return fragment;
  } finally {
    if (output.state !== "finalized" && output.state !== "canceled") await output.cancel();
    result = null;
    target.buffer = null;
    scratch?.dispose();
  }
}
