const std = @import("std");
const protocol = @import("protocol.zig");
const crc_mod = @import("crc.zig");

/// Frame layout (little-endian):
///   magic    u16   0x5A51
///   version  u8
///   opcode   u8
///   flags    u8
///   length   u32   body length
///   corr_id  u64
///   body[length]
///   crc32c   u32   over header + body
pub const header_size: usize = 2 + 1 + 1 + 1 + 4 + 8; // 17
pub const trailer_size: usize = 4;
pub const overhead: usize = header_size + trailer_size;

pub const max_frame_bytes_default: u32 = 16 * 1024 * 1024;

pub const Frame = struct {
    opcode: protocol.Opcode,
    flags: u8 = 0,
    corr_id: u64 = 0,
    body: []const u8 = "",
};

pub const DecodeError = error{
    BadMagic,
    BadVersion,
    UnknownOpcode,
    BadCrc,
    TooLarge,
    Truncated,
};

pub fn encodeHeader(out: *[header_size]u8, f: Frame) void {
    std.mem.writeInt(u16, out[0..2], protocol.magic, .little);
    out[2] = protocol.wire_version;
    out[3] = @intFromEnum(f.opcode);
    out[4] = f.flags;
    std.mem.writeInt(u32, out[5..9], @intCast(f.body.len), .little);
    std.mem.writeInt(u64, out[9..17], f.corr_id, .little);
}

/// Write a full frame (header + body + trailer crc) into `w`.
pub fn writeFrame(w: anytype, f: Frame) !void {
    var hdr: [header_size]u8 = undefined;
    encodeHeader(&hdr, f);
    var h: crc_mod.Hasher = .{};
    h.update(&hdr);
    h.update(f.body);
    const c = h.final();
    var trailer: [4]u8 = undefined;
    std.mem.writeInt(u32, &trailer, c, .little);
    try w.writeAll(&hdr);
    if (f.body.len > 0) try w.writeAll(f.body);
    try w.writeAll(&trailer);
}

pub const ParsedHeader = struct {
    opcode: protocol.Opcode,
    flags: u8,
    body_len: u32,
    corr_id: u64,
};

pub fn decodeHeader(buf: *const [header_size]u8) DecodeError!ParsedHeader {
    const m = std.mem.readInt(u16, buf[0..2], .little);
    if (m != protocol.magic) return error.BadMagic;
    if (buf[2] != protocol.wire_version) return error.BadVersion;
    const op = protocol.Opcode.fromU8(buf[3]) orelse return error.UnknownOpcode;
    const flags = buf[4];
    const body_len = std.mem.readInt(u32, buf[5..9], .little);
    const corr_id = std.mem.readInt(u64, buf[9..17], .little);
    return .{
        .opcode = op,
        .flags = flags,
        .body_len = body_len,
        .corr_id = corr_id,
    };
}

/// Streaming reader. Owns `body_buf` between calls.
pub const Reader = struct {
    alloc: std.mem.Allocator,
    stream: std.net.Stream,
    body_buf: std.ArrayList(u8) = .empty,
    max_frame_bytes: u32 = max_frame_bytes_default,

    pub fn deinit(self: *Reader) void {
        self.body_buf.deinit(self.alloc);
    }

    /// Reads one full frame, validates CRC, returns Frame with body pointing into `body_buf`.
    /// Body is valid until next call.
    pub fn next(self: *Reader) !Frame {
        var hdr: [header_size]u8 = undefined;
        try self.readAll(&hdr);
        const ph = try decodeHeader(&hdr);
        if (ph.body_len > self.max_frame_bytes) return error.TooLarge;

        try self.body_buf.resize(self.alloc, ph.body_len);
        if (ph.body_len > 0) try self.readAll(self.body_buf.items);

        var trailer: [4]u8 = undefined;
        try self.readAll(&trailer);
        const claimed_crc = std.mem.readInt(u32, &trailer, .little);

        var h: crc_mod.Hasher = .{};
        h.update(&hdr);
        h.update(self.body_buf.items);
        if (h.final() != claimed_crc) return error.BadCrc;

        return .{
            .opcode = ph.opcode,
            .flags = ph.flags,
            .corr_id = ph.corr_id,
            .body = self.body_buf.items,
        };
    }

    fn readAll(self: *Reader, buf: []u8) !void {
        var pos: usize = 0;
        while (pos < buf.len) {
            const n = try self.stream.read(buf[pos..]);
            if (n == 0) return error.EndOfStream;
            pos += n;
        }
    }
};
