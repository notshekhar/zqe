/**
 * TLV body codec. Matches Zig src/codec.zig.
 *
 * Layout:
 *   field_count u8
 *   per field: tag u8, len u32 LE, value bytes
 */

import { Tag } from "./protocol.js";

export class BodyWriter {
  private chunks: Uint8Array[] = [];
  private count = 0;

  private appendU8(v: number) {
    this.chunks.push(new Uint8Array([v & 0xff]));
  }
  private appendU16(v: number) {
    const b = new Uint8Array(2);
    new DataView(b.buffer).setUint16(0, v, true);
    this.chunks.push(b);
  }
  private appendU32(v: number) {
    const b = new Uint8Array(4);
    new DataView(b.buffer).setUint32(0, v, true);
    this.chunks.push(b);
  }
  private appendI32(v: number) {
    const b = new Uint8Array(4);
    new DataView(b.buffer).setInt32(0, v, true);
    this.chunks.push(b);
  }
  private appendU64(v: bigint) {
    const b = new Uint8Array(8);
    new DataView(b.buffer).setBigUint64(0, v, true);
    this.chunks.push(b);
  }
  private appendI64(v: bigint) {
    const b = new Uint8Array(8);
    new DataView(b.buffer).setBigInt64(0, v, true);
    this.chunks.push(b);
  }
  private appendBytes(v: Uint8Array) {
    this.chunks.push(v);
  }

  private header(tag: Tag, len: number) {
    this.appendU8(tag);
    this.appendU32(len);
    this.count++;
  }

  putBytes(tag: Tag, value: Uint8Array): this {
    this.header(tag, value.length);
    this.appendBytes(value);
    return this;
  }
  putString(tag: Tag, value: string): this {
    return this.putBytes(tag, new TextEncoder().encode(value));
  }
  putU8(tag: Tag, value: number): this {
    this.header(tag, 1);
    this.appendU8(value);
    return this;
  }
  putU16(tag: Tag, value: number): this {
    this.header(tag, 2);
    this.appendU16(value);
    return this;
  }
  putU32(tag: Tag, value: number): this {
    this.header(tag, 4);
    this.appendU32(value);
    return this;
  }
  putI32(tag: Tag, value: number): this {
    this.header(tag, 4);
    this.appendI32(value);
    return this;
  }
  putU64(tag: Tag, value: bigint): this {
    this.header(tag, 8);
    this.appendU64(value);
    return this;
  }
  putI64(tag: Tag, value: bigint): this {
    this.header(tag, 8);
    this.appendI64(value);
    return this;
  }
  putBool(tag: Tag, value: boolean): this {
    return this.putU8(tag, value ? 1 : 0);
  }

  build(): Uint8Array {
    let size = 1;
    for (const c of this.chunks) size += c.length;
    const out = new Uint8Array(size);
    out[0] = this.count & 0xff;
    let pos = 1;
    for (const c of this.chunks) {
      out.set(c, pos);
      pos += c.length;
    }
    return out;
  }
}

export interface Field {
  tag: number;
  value: Uint8Array;
}

export class BodyReader {
  private dv: DataView;
  private pos: number;
  private remaining: number;

  constructor(private buf: Uint8Array) {
    this.dv = new DataView(buf.buffer, buf.byteOffset, buf.byteLength);
    if (buf.length < 1) throw new Error("body truncated");
    this.remaining = buf[0]!;
    this.pos = 1;
  }

  next(): Field | null {
    if (this.remaining === 0) return null;
    if (this.pos + 5 > this.buf.length) throw new Error("body field header truncated");
    const tag = this.dv.getUint8(this.pos);
    const len = this.dv.getUint32(this.pos + 1, true);
    this.pos += 5;
    if (this.pos + len > this.buf.length) throw new Error("body field value truncated");
    const value = this.buf.subarray(this.pos, this.pos + len);
    this.pos += len;
    this.remaining--;
    return { tag, value };
  }

  asMap(): Map<number, Uint8Array> {
    const m = new Map<number, Uint8Array>();
    let f: Field | null;
    while ((f = this.next())) m.set(f.tag, f.value);
    return m;
  }
}

export function readU8(v: Uint8Array): number {
  if (v.length !== 1) throw new Error("bad u8");
  return v[0]!;
}
export function readU16(v: Uint8Array): number {
  if (v.length !== 2) throw new Error("bad u16");
  return new DataView(v.buffer, v.byteOffset, v.byteLength).getUint16(0, true);
}
export function readU32(v: Uint8Array): number {
  if (v.length !== 4) throw new Error("bad u32");
  return new DataView(v.buffer, v.byteOffset, v.byteLength).getUint32(0, true);
}
export function readI32(v: Uint8Array): number {
  if (v.length !== 4) throw new Error("bad i32");
  return new DataView(v.buffer, v.byteOffset, v.byteLength).getInt32(0, true);
}
export function readU64(v: Uint8Array): bigint {
  if (v.length !== 8) throw new Error("bad u64");
  return new DataView(v.buffer, v.byteOffset, v.byteLength).getBigUint64(0, true);
}
export function readI64(v: Uint8Array): bigint {
  if (v.length !== 8) throw new Error("bad i64");
  return new DataView(v.buffer, v.byteOffset, v.byteLength).getBigInt64(0, true);
}
export function readBool(v: Uint8Array): boolean {
  if (v.length !== 1) throw new Error("bad bool");
  return v[0] !== 0;
}
export function readString(v: Uint8Array): string {
  return new TextDecoder().decode(v);
}
