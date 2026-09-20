import { CustomSource, Input, InputDisposedError, MP4, MATROSKA, WEBM, OGG, QTFF } from "mediabunny";
import type { InputAudioTrack, InputVideoTrack } from "mediabunny";
import { INPUT_CACHE_BYTES, MAX_PACKET_BYTES } from "./io.ts";
import type { VideoIO, VideoLease, VideoMetadata } from "./io.ts";
import { admitVideoSource } from "./admission.ts";

/** A bounded cache over the Rust read-at contract; it never owns a URL or token. */
export class VideoInput {
  readonly input: Input;
  private lease: VideoLease;
  private clusterLease: VideoLease | null = null;
  private sliceBytes = MAX_PACKET_BYTES;
  private pending = new Set<Promise<unknown>>();
  private closed = false;
  private failure: unknown = null;
  private admission: Promise<void> | null = null;

  constructor(readonly io: VideoIO, readonly generation: bigint) {
    // Cache plus bounded parser byte slices. JS index objects are reported as
    // unmeasured overhead; this reservation is not a browser heap/RSS bound.
    this.lease = io.reserve(generation, INPUT_CACHE_BYTES * 3);
    this.lease.finish();
    this.input = new Input({ formats: [MP4, MATROSKA, WEBM, OGG, QTFF], source: new CustomSource({
      getSize: async () => {
        // The public size callback runs before the orchestrator can allocate a
        // parser-requested slice, unlike CustomSource's later read callback.
        await (this.admission ??= (async () => {
          let headerBytes = 0;
          const clusterBytes = await admitVideoSource(io, (start, length) => {
            if ((headerBytes += length) > INPUT_CACHE_BYTES) io.fail("Busy");
            return this.read(start, length);
          });
          if (clusterBytes) {
            // Metadata-only Matroska packets retain their whole cluster via
            // 1.58.1's packet lookup. Cover the serialized key/next/audio/loop
            // lookups and pending slice with six cluster-sized slots, in
            // addition to the cache/slice reservation and remux scratch.
            this.clusterLease = io.reserve(generation, clusterBytes * 6);
            this.clusterLease.finish();
            this.sliceBytes = Math.max(MAX_PACKET_BYTES, clusterBytes);
          }
        })());
        io.current(generation);
        if (this.closed) io.fail("Stale");
        return io.size;
      },
      maxCacheSize: INPUT_CACHE_BYTES,
      prefetchProfile: "none",
      read: (start, end) => {
        if (end - start > this.sliceBytes) io.fail("Busy");
        if (end - start <= MAX_PACKET_BYTES) return this.read(start, end - start);
        // The admitted cluster slice already has a lease. Use the library's
        // public streaming source API to keep individual Rust reads bounded.
        let position = start;
        let cancelled = false;
        let pulling: Promise<void> | null = null;
        return new ReadableStream<Uint8Array<ArrayBuffer>>({
          pull: controller => {
            const work = (async () => {
              const bytes = await this.read(position, Math.min(MAX_PACKET_BYTES, end - position));
              if (cancelled) return;
              position += bytes.byteLength;
              controller.enqueue(bytes);
              if (position === end) controller.close();
            })();
            pulling = work;
            this.pending.add(work);
            void work.finally(() => this.pending.delete(work)).catch(() => {});
            return work;
          },
          cancel: async () => { cancelled = true; await pulling; },
        }, { highWaterMark: 0 });
      },
      handleUnhandledError: error => {
        if (!(this.closed && error instanceof InputDisposedError)) this.failure ??= error;
      },
    }) });
  }

  private read(start: number, length: number): Promise<Uint8Array<ArrayBuffer>> {
    this.io.current(this.generation);
    if (this.failure) throw this.failure;
    if (this.closed) this.io.fail("Stale");
    if (length > MAX_PACKET_BYTES) this.io.fail("Busy");
    const work = this.io.read(this.generation, start, length);
    this.pending.add(work);
    void work.finally(() => this.pending.delete(work)).catch(() => {});
    return work;
  }

  async metadata(): Promise<{ metadata: VideoMetadata; video: InputVideoTrack; audio: InputAudioTrack[] }> {
    if (!(await this.input.canRead())) this.io.fail("Unsupported");
    const video = await this.input.getPrimaryVideoTrack();
    const audio = await this.input.getAudioTracks();
    // Matroska duration metadata also queries first packets and loads their
    // admitted clusters. Those bytes have a cluster lease, not a header budget.
    // Query tracks serially to avoid simultaneous full-cluster slice copies.
    let duration: number | null = null;
    for (const track of await this.input.getTracks()) {
      const value = await track.getDurationFromMetadata();
      if (value !== null) duration = Math.max(duration ?? 0, value);
    }
    if (!video || audio.length > 32 || duration === null || !Number.isFinite(duration) || duration <= 0) this.io.fail("Unsupported");
    const videoCodec = await video.getCodecParameterString();
    if (!videoCodec) this.io.fail("Unsupported");
    const tracks = [];
    for (const track of audio) {
      const codec = await track.getCodecParameterString();
      if (!codec) continue;
      tracks.push({ id: `audio:${track.id}`, label: `${await track.getLanguageCode()} · ${track.number}`, codec });
    }
    const metadata: VideoMetadata = {
      container: (await this.input.getFormat()).mimeType,
      videoCodec, audioTracks: tracks, duration,
      width: await video.getDisplayWidth(), height: await video.getDisplayHeight(),
    };
    this.io.current(this.generation);
    if (this.failure) throw this.failure;
    return { metadata, video, audio };
  }

  async close(): Promise<void> {
    this.closed = true;
    this.input.dispose();
    // getSize may still be awaiting an uninterruptible File/Rust read. Keep its
    // reservation until the complete admission walk has actually stopped.
    await this.admission?.catch(() => {});
    await Promise.allSettled([...this.pending]);
    this.clusterLease?.dispose();
    this.clusterLease = null;
    this.lease.dispose();
    if (this.failure) throw this.failure;
  }
}
