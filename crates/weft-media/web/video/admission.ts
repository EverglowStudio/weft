import { INPUT_CACHE_BYTES, MAX_PACKET_BYTES } from "./io.ts";
import type { VideoIO } from "./io.ts";

type ReadHeader = (start: number, length: number) => Promise<Uint8Array<ArrayBuffer>>;
const MAX_STRUCTURES = 4096;
const MAX_CLUSTER_BYTES = 2_097_152;
const word = (bytes: Uint8Array, start: number) => String.fromCharCode(...bytes.subarray(start, start + 4));

/** Size admission only; the mature library still parses all media/index data.
 * CustomSource 1.58.1 allocates a requested slice BEFORE its read callback.
 * Its public getSize gate must finish this bounded header walk first.
 */
export async function admitVideoSource(io: VideoIO, read: ReadHeader): Promise<number> {
  const first = await read(0, Math.min(16, io.size));
  if (first.length < 4) io.fail("Unsupported");
  if (word(first, 0) === "OggS") { await admitOgg(io, read); return 0; }
  if (new DataView(first.buffer, first.byteOffset, first.byteLength).getUint32(0) === 0x1a45dfa3) {
    return admitEbml(io, read);
  }
  // These are the existing MP4/QTFF entry boxes recognized by 1.58.1. Never
  // reinterpret a different container as ISO boxes to gain admission.
  if (!["ftyp", "styp", "moof", "sidx", "emsg", "prft", "free"].includes(word(first, 4))) io.fail("Unsupported");
  let metadata = 0;
  let count = 0;
  for (let position = 0; position < io.size;) {
    if (++count > MAX_STRUCTURES) io.fail("Busy");
    if (io.size - position < 8) io.fail("Integrity");
    const bytes = await read(position, Math.min(16, io.size - position));
    const view = new DataView(bytes.buffer, bytes.byteOffset, bytes.byteLength);
    let size = view.getUint32(0);
    const header = size === 1 ? 16 : 8;
    if (bytes.length < header) io.fail("Integrity");
    if (size === 1) size = Number(view.getBigUint64(8));
    else if (size === 0) size = io.size - position;
    if (!Number.isSafeInteger(size) || size < header || size > io.size - position) io.fail("Integrity");
    const name = word(bytes, 4);
    if (!["mdat", "free", "skip", "wide"].includes(name)) {
      // Includes moov, moof and mfra, even when they follow a large mdat. All
      // retained index slices together fit the reservation, before allocation.
      if (size > MAX_PACKET_BYTES || (metadata += size) > INPUT_CACHE_BYTES) io.fail("Busy");
    }
    position += size;
  }
  return 0;
}

async function admitEbml(io: VideoIO, read: ReadHeader): Promise<number> {
  let count = 0;
  let metadata = 0;
  let segments = 0;
  let clusterBytes = 0;
  const walk = async (start: number, end: number, inSegment: boolean): Promise<void> => {
    for (let position = start; position < end;) {
      if (++count > MAX_STRUCTURES) io.fail("Busy");
      const bytes = await read(position, Math.min(12, end - position));
      const vintLength = (offset: number, max: number): number => {
        const first = bytes[offset];
        if (!first) io.fail("Integrity");
        let length = 1;
        while (!(first & (0x80 >> (length - 1)))) length++;
        if (length > max || offset + length > bytes.length) io.fail("Integrity");
        return length;
      };
      const idLength = vintLength(0, 4);
      let id = 0;
      for (let index = 0; index < idLength; index++) id = id * 256 + bytes[index]!;
      const sizeLength = vintLength(idLength, 8);
      let size = BigInt(bytes[idLength]! & (0xff >> sizeLength));
      for (let index = 1; index < sizeLength; index++) size = size * 256n + BigInt(bytes[idLength + index]!);
      const unknown = size === (1n << BigInt(sizeLength * 7)) - 1n;
      const content = position + idLength + sizeLength;
      // Unknown-size segments can use this fixed source's end. Unknown-size
      // clusters would need an unbounded scan/resync; they are explicitly refused.
      if (unknown && id !== 0x18538067) io.fail("Busy");
      const length = unknown ? end - content : Number(size);
      if (!Number.isSafeInteger(length) || length > end - content) io.fail("Integrity");
      if (id === 0x18538067) {
        if (inSegment) io.fail("Integrity");
        if (++segments > 1) io.fail("Unsupported");
        await walk(content, content + length, true);
      } else if (id !== 0xec && id !== 0xbf) {
        // 1.58.1 loads entire clusters as well as metadata elements, including
        // during metadata-only packet queries. Reject them before CustomSource.
        if (id === 0x1f43b675) {
          if (length > MAX_CLUSTER_BYTES) io.fail("Busy");
          clusterBytes = Math.max(clusterBytes, length);
        } else if (length > MAX_PACKET_BYTES || (metadata += length) > INPUT_CACHE_BYTES) io.fail("Busy");
      }
      position = content + length;
    }
  };
  await walk(0, io.size, false);
  return clusterBytes;
}

async function admitOgg(io: VideoIO, read: ReadHeader): Promise<void> {
  const partial = new Map<number, number>();
  let count = 0;
  for (let position = 0; position < io.size;) {
    if (++count > MAX_STRUCTURES) io.fail("Busy");
    if (io.size - position < 27) io.fail("Integrity");
    const header = await read(position, 27);
    if (word(header, 0) !== "OggS" || header[4] !== 0) io.fail("Integrity");
    const serial = new DataView(header.buffer, header.byteOffset, header.byteLength).getUint32(14, true);
    const segments = header[26]!;
    if (segments > io.size - position - 27) io.fail("Integrity");
    const laces = segments ? await read(position + 27, segments) : [];
    let size = 0;
    let packet = partial.get(serial) ?? 0;
    for (const lace of laces) {
      size += lace;
      if ((packet += lace) > MAX_PACKET_BYTES) io.fail("Busy");
      if (lace < 255) packet = 0;
    }
    partial.set(serial, packet);
    if (partial.size > 32) io.fail("Busy");
    if ([...partial.values()].reduce((sum, bytes) => sum + bytes, 0) > MAX_PACKET_BYTES) io.fail("Busy");
    if (size > io.size - position - 27 - segments) io.fail("Integrity");
    position += 27 + segments + size;
  }
}
