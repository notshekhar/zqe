/**
 * Wire frame codec. Matches Zig src/frame.zig.
 *
 *   magic    u16 LE 0x5A51
 *   version  u8
 *   opcode   u8
 *   flags    u8
 *   length   u32 LE
 *   corr_id  u64 LE
 *   body[length]
 *   crc32c   u32 LE
 */

import { Crc32cHasher } from "./crc32c.js";
import { MAGIC, Opcode, WIRE_VERSION } from "./protocol.js";

export const HEADER_SIZE = 17;
export const TRAILER_SIZE = 4;

export interface Frame {
  opcode: Opcode;
  flags?: number;
  corrId: bigint;
  body?: Uint8Array;
}

export function encodeFrame(f: Frame): Uint8Array {
  const body = f.body ?? new Uint8Array(0);
  const total = HEADER_SIZE + body.length + TRAILER_SIZE;
  const out = new Uint8Array(total);
  const dv = new DataView(out.buffer);
  dv.setUint16(0, MAGIC, true);
  dv.setUint8(2, WIRE_VERSION);
  dv.setUint8(3, f.opcode);
  dv.setUint8(4, f.flags ?? 0);
  dv.setUint32(5, body.length, true);
  dv.setBigUint64(9, f.corrId, true);
  out.set(body, HEADER_SIZE);
  const crc = new Crc32cHasher()
    .update(out.subarray(0, HEADER_SIZE))
    .update(body)
    .final();
  dv.setUint32(HEADER_SIZE + body.length, crc, true);
  return out;
}

/**
 * Buffered frame parser. Feed raw socket bytes; pop complete frames.
 */
export class FrameParser {
  private buf = new Uint8Array(0);

  feed(chunk: Uint8Array) {
    if (this.buf.length === 0) {
      this.buf = new Uint8Array(chunk.length);
      this.buf.set(chunk);
    } else {
      const next = new Uint8Array(this.buf.length + chunk.length);
      next.set(this.buf, 0);
      next.set(chunk, this.buf.length);
      this.buf = next;
    }
  }

  pop(): Frame | null {
    if (this.buf.length < HEADER_SIZE) return null;
    const dv = new DataView(this.buf.buffer, this.buf.byteOffset, this.buf.byteLength);
    const magic = dv.getUint16(0, true);
    if (magic !== MAGIC) throw new Error(`bad magic 0x${magic.toString(16)}`);
    const version = dv.getUint8(2);
    if (version !== WIRE_VERSION) throw new Error(`bad version ${version}`);
    const opcode = dv.getUint8(3) as Opcode;
    const flags = dv.getUint8(4);
    const len = dv.getUint32(5, true);
    const corrId = dv.getBigUint64(9, true);
    const total = HEADER_SIZE + len + TRAILER_SIZE;
    if (this.buf.length < total) return null;

    const header = this.buf.subarray(0, HEADER_SIZE);
    const body = this.buf.subarray(HEADER_SIZE, HEADER_SIZE + len);
    const claimedCrc = dv.getUint32(HEADER_SIZE + len, true);
    const computed = new Crc32cHasher().update(header).update(body).final();
    if (computed !== claimedCrc) {
      throw new Error(`bad crc: got 0x${claimedCrc.toString(16)} want 0x${computed.toString(16)}`);
    }

    // Slice off this frame from the buffer
    this.buf = this.buf.slice(total);
    return { opcode, flags, corrId, body: new Uint8Array(body) };
  }
}
