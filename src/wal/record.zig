const std = @import("std");
const crc = @import("../crc.zig");

pub const Lsn = u64;

pub const Type = enum(u8) {
    push = 1,
    claim = 2,
    ack = 3,
    fail = 4,
    promote = 5,
    extend = 6,
    purge = 7,
    pause_q = 8,
    resume_q = 9,
    snap_begin = 10,
    snap_end = 11,
    create_queue = 12,
    delete_queue = 13,

    pub fn fromU8(b: u8) ?Type {
        return switch (b) {
            1 => .push,
            2 => .claim,
            3 => .ack,
            4 => .fail,
            5 => .promote,
            6 => .extend,
            7 => .purge,
            8 => .pause_q,
            9 => .resume_q,
            10 => .snap_begin,
            11 => .snap_end,
            12 => .create_queue,
            13 => .delete_queue,
            else => null,
        };
    }
};

/// Header on disk:
///   len    u32 LE   body length (does NOT include header bytes)
///   crc    u32 LE   CRC32C over lsn || type || ts || body
///   lsn    u64 LE
///   type   u8
///   ts     i64 LE   wall-clock ms
pub const header_size: usize = 4 + 4 + 8 + 1 + 8;

pub const Record = struct {
    lsn: Lsn,
    typ: Type,
    ts_ms: i64,
    body: []const u8,
};

pub fn computeCrc(lsn: Lsn, typ: Type, ts_ms: i64, body: []const u8) u32 {
    var h: crc.Hasher = .{};
    var lsn_b: [8]u8 = undefined;
    std.mem.writeInt(u64, &lsn_b, lsn, .little);
    h.update(&lsn_b);
    h.update(&[_]u8{@intFromEnum(typ)});
    var ts_b: [8]u8 = undefined;
    std.mem.writeInt(i64, &ts_b, ts_ms, .little);
    h.update(&ts_b);
    h.update(body);
    return h.final();
}

/// Encode the header (no body) into `out`. Returns header bytes written.
pub fn encodeHeader(out: *[header_size]u8, rec: Record) void {
    const body_len: u32 = @intCast(rec.body.len);
    const c = computeCrc(rec.lsn, rec.typ, rec.ts_ms, rec.body);
    std.mem.writeInt(u32, out[0..4], body_len, .little);
    std.mem.writeInt(u32, out[4..8], c, .little);
    std.mem.writeInt(u64, out[8..16], rec.lsn, .little);
    out[16] = @intFromEnum(rec.typ);
    std.mem.writeInt(i64, out[17..25], rec.ts_ms, .little);
}

pub const ParsedHeader = struct {
    body_len: u32,
    crc: u32,
    lsn: Lsn,
    typ: Type,
    ts_ms: i64,
};

pub const DecodeError = error{
    UnknownType,
};

pub fn decodeHeader(buf: *const [header_size]u8) DecodeError!ParsedHeader {
    const body_len = std.mem.readInt(u32, buf[0..4], .little);
    const c = std.mem.readInt(u32, buf[4..8], .little);
    const lsn = std.mem.readInt(u64, buf[8..16], .little);
    const typ = Type.fromU8(buf[16]) orelse return error.UnknownType;
    const ts = std.mem.readInt(i64, buf[17..25], .little);
    return .{
        .body_len = body_len,
        .crc = c,
        .lsn = lsn,
        .typ = typ,
        .ts_ms = ts,
    };
}

pub fn verifyCrc(h: ParsedHeader, body: []const u8) bool {
    return computeCrc(h.lsn, h.typ, h.ts_ms, body) == h.crc;
}
