/**
 * CRC32C (Castagnoli / iSCSI polynomial 0x1EDC6F41) software implementation.
 * Matches std.hash.crc.Crc32Iscsi in Zig.
 */

const POLY = 0x82f63b78;

const TABLE = (() => {
  const t = new Uint32Array(256);
  for (let i = 0; i < 256; i++) {
    let c = i;
    for (let k = 0; k < 8; k++) c = c & 1 ? POLY ^ (c >>> 1) : c >>> 1;
    t[i] = c >>> 0;
  }
  return t;
})();

export function crc32c(bytes: Uint8Array, init = 0): number {
  let c = ~init >>> 0;
  for (let i = 0; i < bytes.length; i++) {
    c = (TABLE[(c ^ bytes[i]) & 0xff]! ^ (c >>> 8)) >>> 0;
  }
  return ~c >>> 0;
}

export class Crc32cHasher {
  private c = 0xffffffff;
  update(bytes: Uint8Array): this {
    let c = this.c;
    for (let i = 0; i < bytes.length; i++) {
      c = (TABLE[(c ^ bytes[i]) & 0xff]! ^ (c >>> 8)) >>> 0;
    }
    this.c = c;
    return this;
  }
  final(): number {
    return ~this.c >>> 0;
  }
}
