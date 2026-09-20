/** Platform I/O is admitted by the owning Rust media session. */
export interface VideoLease {
  ensureCurrent(): void;
  finish(): void;
  dispose(): void;
}

export interface VideoIO {
  readonly size: number;
  current(generation: bigint): void;
  cancelled(error: unknown): boolean;
  read(generation: bigint, start: number, length: number): Promise<Uint8Array<ArrayBuffer>>;
  reserve(generation: bigint, bytes: number): VideoLease;
  fail(kind: "Busy" | "Unsupported" | "Integrity" | "Stale" | "Backend"): never;
}

export interface VideoTrack {
  id: string;
  label: string;
  codec: string;
}

export interface VideoMetadata {
  container: string;
  videoCodec: string;
  audioTracks: VideoTrack[];
  duration: number;
  width: number;
  height: number;
}

export const INPUT_CACHE_BYTES = 1_048_576;
export const MAX_PACKET_BYTES = 1_048_576;
export const MAX_SEGMENT_BYTES = 5_242_880;
export const MAX_SEGMENT_PACKETS = 2048;
export const MAX_BUFFER_BYTES = 12_582_912;

/** Reject pending platform waits on close or generation replacement. */
export function mediaEvent(target: EventTarget, name: string, signal: AbortSignal): Promise<void> {
  return new Promise((resolve, reject) => {
    const done = () => { cleanup(); resolve(); };
    const failed = () => { cleanup(); reject(new Error(`Media ${name} failed`)); };
    const aborted = () => { cleanup(); reject(signal.reason); };
    const cleanup = () => {
      target.removeEventListener(name, done);
      target.removeEventListener("error", failed);
      signal.removeEventListener("abort", aborted);
    };
    if (signal.aborted) { reject(signal.reason); return; }
    target.addEventListener(name, done, { once: true });
    target.addEventListener("error", failed, { once: true });
    signal.addEventListener("abort", aborted, { once: true });
  });
}
