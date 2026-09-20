import type { InputAudioTrack, InputVideoTrack } from "mediabunny";
import { VideoInput } from "./input.ts";
import { MAX_BUFFER_BYTES, mediaEvent } from "./io.ts";
import type { VideoIO, VideoLease, VideoMetadata } from "./io.ts";
import { remuxFragment } from "./remux.ts";

interface ResidentFragment { start: number; end: number; bytes: number; lease: VideoLease }
interface BufferOperation { kind: "append" | "remove"; done: Promise<void> }

/** Native decode/clock with one serialized, bounded GOP remux/append operation. */
export class MseVideo {
  private readonly media = new MediaSource();
  readonly url = URL.createObjectURL(this.media);
  private buffer: SourceBuffer | null = null;
  private input: VideoInput | null = null;
  private video: InputVideoTrack | null = null;
  private audio: InputAudioTrack | null = null;
  private residents: ResidentFragment[] = [];
  private abort = new AbortController();
  private operation: Promise<void> = Promise.resolve();
  private bufferOperation: BufferOperation | null = null;
  private filling = false;
  private generation: bigint | null = null;
  private closed = false;
  private selected: string | null = null;
  private mime: string | null = null;
  private appended = 0;
  private evicted = 0;
  private urlLive = true;
  private attached = false;
  private failure: unknown = null;

  constructor(private readonly io: VideoIO, readonly element: HTMLVideoElement,
    readonly metadata: VideoMetadata, private readonly selection: (audio: string | null, start: number, end: number) => void) {}

  async open(signal: AbortSignal): Promise<void> {
    if (this.media.readyState !== "closed") return;
    const opened = mediaEvent(this.media, "sourceopen", signal);
    if (!this.attached) { this.element.src = this.url; this.attached = true; }
    await opened;
    this.media.duration = this.metadata.duration;
  }

  async configure(generation: bigint, audioId: string | null, signal: AbortSignal): Promise<void> {
    if (this.closed) this.io.fail("Stale");
    this.cancelOperation();
    await this.operation;
    await this.bufferOperation?.done;
    this.failure = null;
    await this.input?.close();
    this.input = null;
    this.video = null;
    this.audio = null;
    this.abort = new AbortController();
    const cancel = () => this.cancelOperation(signal.reason);
    if (signal.aborted) cancel();
    else signal.addEventListener("abort", cancel, { once: true, signal: this.abort.signal });
    this.io.current(generation);
    this.generation = generation;
    await this.clear();
    // Removal cannot be interrupted. Recheck after its real completion before
    // an obsolete configure can create another parser or submit new bytes.
    this.io.current(generation);
    if (signal.aborted) throw signal.reason;
    this.media.duration = this.metadata.duration;
    const input = new VideoInput(this.io, generation);
    this.input = input;
    const parsed = await input.metadata();
    this.video = parsed.video;
    this.audio = audioId === null ? parsed.audio[0] ?? null
      : parsed.audio.find(track => `audio:${track.id}` === audioId) ?? null;
    if (audioId !== null && !this.audio) this.io.fail("Unsupported");
    this.selected = this.audio ? `audio:${this.audio.id}` : null;
    const codec = this.audio ? await this.audio.getCodecParameterString() : null;
    const mime = `video/mp4; codecs="${[parsed.metadata.videoCodec, codec].filter(Boolean).join(", ")}"`;
    if (!MediaSource.isTypeSupported(mime)) this.io.fail("Unsupported");
    if (!this.buffer) this.buffer = this.media.addSourceBuffer(mime);
    else if (this.mime !== mime) this.buffer.changeType(mime);
    this.mime = mime;
  }

  fill(generation: bigint, position: number): Promise<void> {
    if (this.filling) return this.operation;
    this.io.current(generation);
    if (this.closed || generation !== this.generation || !this.video || !this.buffer) this.io.fail("Stale");
    this.filling = true;
    const work = (async () => {
      await this.evictBefore(Math.max(0, position - 0.5));
      // EOS can adjust native duration to the actual packet end. A retained
      // final GOP also covers that terminal clock position; do not append it again.
      const covering = this.residents.find(part => position >= part.start - 0.001
        && (position < part.end - 0.001 || part.end >= this.metadata.duration - 0.001));
      let end = covering?.end ?? position;
      for (const part of this.residents) {
        if (part.start <= end + 0.001 && part.end > end) end = part.end;
      }
      if (covering && end >= this.metadata.duration - 0.001) {
        // Removing old ranges reopens an ended MediaSource. Restore EOS only
        // after real removal has drained, with the terminal bytes still retained.
        this.endStream(generation);
        return;
      }
      if (covering && end - position > 1) return;
      await this.append(generation, end);
    })();
    // The public promise propagates failures; the drain promise cannot create an
    // unhandled rejection or prevent cleanup after a failed append.
    const signal = this.abort.signal;
    this.operation = work.catch(error => {
      if (error !== signal.reason && !this.io.cancelled(error)) this.failure ??= error;
    }).finally(() => { this.filling = false; });
    return work;
  }

  private async append(generation: bigint, start: number): Promise<void> {
    const fragment = await remuxFragment(this.io, generation, this.video!, this.audio, start, this.metadata.duration);
    let resident: VideoLease | null = null;
    try {
      this.io.current(generation);
      const bytes = fragment.bytes!;
      const retained = this.residents.reduce((sum, value) => sum + value.bytes, 0);
      if (retained + bytes.byteLength > MAX_BUFFER_BYTES) this.io.fail("Busy");
      resident = this.io.reserve(generation, bytes.byteLength);
      const buffer = this.buffer!;
      const appended = this.updateBuffer("append", () => buffer.appendBuffer(bytes));
      const retainedLease = resident;
      // Charge submitted bytes until real removal, including a generation
      // change after appendBuffer copied them but before updateend is consumed.
      this.residents.push({ start: fragment.start, end: fragment.end, bytes: bytes.byteLength, lease: retainedLease });
      resident = null;
      await appended;
      this.io.current(generation);
      retainedLease.finish();
      this.appended++;
      this.selection(fragment.audioId, fragment.start, fragment.end);
      if (fragment.end >= this.metadata.duration - 0.001) this.endStream(generation);
    } finally {
      // Real updateend (including append abort) or media detachment is required
      // before releasing these copies; cancelling a JS wait is insufficient.
      fragment.release();
      resident?.dispose();
    }
  }

  private endStream(generation: bigint): void {
    this.io.current(generation);
    if (this.closed || generation !== this.generation) this.io.fail("Stale");
    if (this.media.readyState !== "open") return;
    if (!this.buffer || this.bufferOperation || this.buffer.updating) this.io.fail("Backend");
    this.media.endOfStream();
  }

  private async remove(start: number, end: number): Promise<void> {
    const buffer = this.buffer;
    if (!buffer || this.media.readyState === "closed" || end <= start) return;
    await this.updateBuffer("remove", () => buffer.remove(start, end));
  }

  private cancelOperation(reason?: unknown): void {
    this.abort.abort(reason);
    // The MSE abort algorithm explicitly forbids aborting range removal. Keep
    // its wait and leases alive; configure/close must drain it instead.
    if (this.bufferOperation?.kind === "append" && this.buffer?.updating && this.media.readyState === "open") {
      try { this.buffer.abort(); } catch (error) { this.failure ??= error; }
    }
  }

  /** Settlement follows the native operation, never an AbortSignal shortcut. */
  private updateBuffer(kind: BufferOperation["kind"], action: () => void): Promise<void> {
    const buffer = this.buffer!;
    if (this.bufferOperation || buffer.updating) this.io.fail("Backend");
    let resolve!: () => void;
    let reject!: (error: unknown) => void;
    const done = new Promise<void>((yes, no) => { resolve = yes; reject = no; });
    const operation = { kind, done };
    this.bufferOperation = operation;
    let failure: unknown = null;
    const finish = () => {
      buffer.removeEventListener("updateend", finish);
      buffer.removeEventListener("error", failed);
      buffer.removeEventListener("abort", aborted);
      this.media.removeEventListener("sourceclose", detached);
      if (this.bufferOperation === operation) this.bufferOperation = null;
      if (failure) reject(failure); else resolve();
    };
    const failed = () => { failure ??= new Error(`SourceBuffer ${kind} failed`); };
    const aborted = () => { failure ??= this.abort.signal.reason ?? new Error(`SourceBuffer ${kind} aborted`); };
    const detached = () => {
      if (!this.closed && !this.abort.signal.aborted) failure ??= new Error("MediaSource detached during update");
      finish();
    };
    buffer.addEventListener("updateend", finish, { once: true });
    buffer.addEventListener("error", failed, { once: true });
    buffer.addEventListener("abort", aborted, { once: true });
    this.media.addEventListener("sourceclose", detached, { once: true });
    try { action(); }
    catch (error) { failure = error; finish(); }
    return done;
  }

  private async evictBefore(time: number): Promise<void> {
    const retired = this.residents.filter(part => part.end <= time);
    const end = Math.max(0, ...retired.map(part => part.end));
    if (!end) return;
    await this.remove(0, end);
    for (const part of retired) { part.lease.dispose(); this.evicted++; }
    this.residents = this.residents.filter(part => part.end > time);
  }

  private async clear(): Promise<void> {
    await this.remove(0, this.metadata.duration + 1);
    for (const part of this.residents) part.lease.dispose();
    this.residents = [];
  }

  /** Caller stops native playback and clears src before awaiting this drain. */
  async close(): Promise<void> {
    if (this.closed) { await this.operation; return; }
    this.closed = true;
    this.cancelOperation();
    await this.operation;
    await this.bufferOperation?.done.catch(error => { this.failure ??= error; });
    try { await this.input?.close(); }
    finally {
      this.input = null;
      this.video = null;
      this.audio = null;
      try {
        if (this.buffer && this.media.readyState === "open") this.media.removeSourceBuffer(this.buffer);
      } finally {
        this.buffer = null;
        for (const part of this.residents) part.lease.dispose();
        this.residents = [];
        URL.revokeObjectURL(this.url);
        this.urlLive = false;
      }
    }
    if (this.failure) throw this.failure;
  }

  inspect() {
    return { sourceBuffers: Number(this.buffer !== null), inputs: Number(this.input !== null), objectUrls: Number(this.urlLive),
      retainedBytes: this.residents.reduce((sum, part) => sum + part.bytes, 0),
      fragments: this.residents.length, appended: this.appended, evicted: this.evicted,
      activeAppends: Number(this.filling), bufferOperation: this.bufferOperation?.kind ?? null, selectedAudio: this.selected };
  }
}
