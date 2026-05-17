const std = @import("std");

/// TLV body codec. Layout:
///   field_count u8
///   for each field:
///     tag u8
///     len u32 LE
///     bytes
///
/// Unknown tags are skipped on read.

pub const Tag = enum(u8) {
    job_id = 0x01,
    queue = 0x02,
    payload = 0x03,
    priority = 0x04,
    delay_ms = 0x05,
    max_attempts = 0x06,
    backoff_base = 0x07,
    backoff_cap = 0x08,
    lease_ms = 0x09,
    partition_key = 0x0A,
    ttl_ms = 0x0B,
    idempotency_key = 0x0C,
    attempt = 0x0D,
    retry = 0x0E,
    error_msg = 0x0F,
    enqueued_at = 0x10,
    deliver_count = 0x11,
    concurrency = 0x12,
    reason = 0x13,
    state_u8 = 0x17,
    client_name = 0x18,
    role = 0x19,
    auth_token = 0x1A,
    nonce = 0x1B,
    error_code = 0x1C,
    job_name = 0x1D,
    server_version = 0x1E,
    conn_id = 0x20,
    expires_at = 0x21,
    retry_at = 0x22,
    process_at = 0x23,
    backoff_type = 0x24,
    seq = 0x25,
    created_lsn = 0x26,

    pub fn fromU8(b: u8) ?Tag {
        return std.meta.intToEnum(Tag, b) catch null;
    }
};

pub const Writer = struct {
    buf: std.ArrayList(u8),
    count: u8 = 0,
    count_idx: usize = 0,
    alloc: std.mem.Allocator,

    pub fn init(alloc: std.mem.Allocator) Writer {
        return .{ .buf = .empty, .alloc = alloc };
    }

    pub fn deinit(self: *Writer) void {
        self.buf.deinit(self.alloc);
    }

    pub fn begin(self: *Writer) !void {
        self.count = 0;
        self.count_idx = self.buf.items.len;
        try self.buf.append(self.alloc, 0); // placeholder
    }

    pub fn finish(self: *Writer) []const u8 {
        self.buf.items[self.count_idx] = self.count;
        return self.buf.items;
    }

    fn putHeader(self: *Writer, tag: Tag, len: u32) !void {
        try self.buf.append(self.alloc, @intFromEnum(tag));
        var b: [4]u8 = undefined;
        std.mem.writeInt(u32, &b, len, .little);
        try self.buf.appendSlice(self.alloc, &b);
        self.count += 1;
    }

    pub fn putBytes(self: *Writer, tag: Tag, value: []const u8) !void {
        try self.putHeader(tag, @intCast(value.len));
        try self.buf.appendSlice(self.alloc, value);
    }

    pub fn putString(self: *Writer, tag: Tag, value: []const u8) !void {
        try self.putBytes(tag, value);
    }

    pub fn putU8(self: *Writer, tag: Tag, value: u8) !void {
        try self.putHeader(tag, 1);
        try self.buf.append(self.alloc, value);
    }

    pub fn putU16(self: *Writer, tag: Tag, value: u16) !void {
        try self.putHeader(tag, 2);
        var b: [2]u8 = undefined;
        std.mem.writeInt(u16, &b, value, .little);
        try self.buf.appendSlice(self.alloc, &b);
    }

    pub fn putU32(self: *Writer, tag: Tag, value: u32) !void {
        try self.putHeader(tag, 4);
        var b: [4]u8 = undefined;
        std.mem.writeInt(u32, &b, value, .little);
        try self.buf.appendSlice(self.alloc, &b);
    }

    pub fn putI32(self: *Writer, tag: Tag, value: i32) !void {
        try self.putHeader(tag, 4);
        var b: [4]u8 = undefined;
        std.mem.writeInt(i32, &b, value, .little);
        try self.buf.appendSlice(self.alloc, &b);
    }

    pub fn putU64(self: *Writer, tag: Tag, value: u64) !void {
        try self.putHeader(tag, 8);
        var b: [8]u8 = undefined;
        std.mem.writeInt(u64, &b, value, .little);
        try self.buf.appendSlice(self.alloc, &b);
    }

    pub fn putI64(self: *Writer, tag: Tag, value: i64) !void {
        try self.putHeader(tag, 8);
        var b: [8]u8 = undefined;
        std.mem.writeInt(i64, &b, value, .little);
        try self.buf.appendSlice(self.alloc, &b);
    }

    pub fn putBool(self: *Writer, tag: Tag, value: bool) !void {
        try self.putU8(tag, if (value) 1 else 0);
    }
};

pub const Reader = struct {
    buf: []const u8,
    pos: usize = 0,
    remaining: u8 = 0,

    pub fn init(buf: []const u8) !Reader {
        if (buf.len < 1) return error.Truncated;
        return .{ .buf = buf, .pos = 1, .remaining = buf[0] };
    }

    pub const Field = struct {
        tag: u8,
        value: []const u8,
    };

    pub fn next(self: *Reader) !?Field {
        if (self.remaining == 0) return null;
        if (self.pos + 5 > self.buf.len) return error.Truncated;
        const tag = self.buf[self.pos];
        const len = std.mem.readInt(u32, self.buf[self.pos + 1 ..][0..4], .little);
        self.pos += 5;
        if (self.pos + len > self.buf.len) return error.Truncated;
        const v = self.buf[self.pos .. self.pos + len];
        self.pos += len;
        self.remaining -= 1;
        return .{ .tag = tag, .value = v };
    }
};

pub fn readU8(v: []const u8) !u8 {
    if (v.len != 1) return error.BadField;
    return v[0];
}
pub fn readU16(v: []const u8) !u16 {
    if (v.len != 2) return error.BadField;
    return std.mem.readInt(u16, v[0..2], .little);
}
pub fn readU32(v: []const u8) !u32 {
    if (v.len != 4) return error.BadField;
    return std.mem.readInt(u32, v[0..4], .little);
}
pub fn readI32(v: []const u8) !i32 {
    if (v.len != 4) return error.BadField;
    return std.mem.readInt(i32, v[0..4], .little);
}
pub fn readU64(v: []const u8) !u64 {
    if (v.len != 8) return error.BadField;
    return std.mem.readInt(u64, v[0..8], .little);
}
pub fn readI64(v: []const u8) !i64 {
    if (v.len != 8) return error.BadField;
    return std.mem.readInt(i64, v[0..8], .little);
}
pub fn readBool(v: []const u8) !bool {
    if (v.len != 1) return error.BadField;
    return v[0] != 0;
}
