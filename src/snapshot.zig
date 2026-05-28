const std = @import("std");
const crc_mod = @import("crc.zig");
const codec = @import("codec.zig");
const job_mod = @import("job.zig");

const Job = job_mod.Job;
const Tag = codec.Tag;

/// File layout:
///   magic[8] = "ZQSNAP\0\1"
///   snapshot_lsn u64
///   job_count u64
///   created_at i64
///   header_crc u32 (over magic..created_at)
///   for each job:
///     entry_len u32
///     entry_crc u32 (over body)
///     body = TLV (same fields as PUSH + state + attempts + process_at + created_lsn)
///   end_magic[8] = "ZQSNPEND"
pub const magic: [8]u8 = .{ 'Z', 'Q', 'S', 'N', 'A', 'P', 0, 1 };
pub const end_magic: [8]u8 = .{ 'Z', 'Q', 'S', 'N', 'P', 'E', 'N', 'D' };

pub const Writer = struct {
    file: std.Io.File,
    io: std.Io,
    alloc: std.mem.Allocator,
    body_buf: std.ArrayList(u8) = .empty,
    written: u64 = 0,
    job_count: u64 = 0,

    pub fn create(alloc: std.mem.Allocator, io: std.Io, dir: std.Io.Dir, tmp_name: []const u8, snapshot_lsn: u64) !Writer {
        const f = try dir.createFile(io, tmp_name, .{ .truncate = true, .read = true });
        errdefer f.close(io);

        // Reserve header (write at end with finalize? — simpler: write all but job_count, fix later)
        // We'll seek back to patch job_count.
        var buf: [magic.len + 8 + 8 + 8 + 4]u8 = undefined;
        @memcpy(buf[0..magic.len], &magic);
        std.mem.writeInt(u64, buf[magic.len..][0..8], snapshot_lsn, .little);
        std.mem.writeInt(u64, buf[magic.len + 8 ..][0..8], 0, .little); // job_count placeholder
        std.mem.writeInt(i64, buf[magic.len + 16 ..][0..8], @import("clock.zig").nowMs(), .little);
        // header_crc placeholder; will rewrite header at end
        std.mem.writeInt(u32, buf[magic.len + 24 ..][0..4], 0, .little);
        try f.writePositionalAll(io, &buf, 0);

        return .{
            .file = f,
            .io = io,
            .alloc = alloc,
            .written = buf.len,
        };
    }

    pub fn deinit(self: *Writer) void {
        self.body_buf.deinit(self.alloc);
    }

    pub fn writeJob(self: *Writer, j: *const Job) !void {
        self.body_buf.clearRetainingCapacity();
        var w = codec.Writer{ .buf = self.body_buf, .alloc = self.alloc };
        try w.begin();
        try w.putU64(.job_id, j.id);
        try w.putString(.queue, j.queue);
        try w.putBytes(.payload, j.payload);
        try w.putI32(.priority, j.priority);
        try w.putU16(.max_attempts, j.max_attempts);
        try w.putU16(.attempt, j.attempts);
        try w.putU32(.backoff_base, j.backoff_base);
        try w.putU32(.backoff_cap, j.backoff_cap);
        try w.putU8(.backoff_type, @intFromEnum(j.backoff_type));
        try w.putU32(.lease_ms, j.lease_ms);
        try w.putU32(.ttl_ms, j.ttl_ms);
        try w.putU64(.seq, j.seq);
        try w.putI64(.enqueued_at, j.enqueued_at);
        try w.putI64(.process_at, j.process_at);
        try w.putU8(.state_u8, @intFromEnum(j.state));
        try w.putU64(.created_lsn, j.created_lsn);
        if (j.partition_key) |k| try w.putString(.partition_key, k);
        if (j.idempotency_key) |k| try w.putString(.idempotency_key, k);
        const body = w.finish();
        self.body_buf = w.buf;

        const c = crc_mod.crc32c(body);
        var hdr: [8]u8 = undefined;
        std.mem.writeInt(u32, hdr[0..4], @intCast(body.len), .little);
        std.mem.writeInt(u32, hdr[4..8], c, .little);
        try self.file.writePositionalAll(self.io, &hdr, self.written);
        try self.file.writePositionalAll(self.io, body, self.written + hdr.len);
        self.written += hdr.len + body.len;
        self.job_count += 1;
    }

    pub fn finalize(self: *Writer) !void {
        try self.file.writePositionalAll(self.io, &end_magic, self.written);
        self.written += end_magic.len;

        // Patch header job_count + header_crc
        var buf: [magic.len + 8 + 8 + 8 + 4]u8 = undefined;
        const got = try self.file.readPositionalAll(self.io, &buf, 0);
        if (got != buf.len) return error.Truncated;

        std.mem.writeInt(u64, buf[magic.len + 8 ..][0..8], self.job_count, .little);
        const header_no_crc = buf[0 .. magic.len + 24];
        const c = crc_mod.crc32c(header_no_crc);
        std.mem.writeInt(u32, buf[magic.len + 24 ..][0..4], c, .little);

        try self.file.writePositionalAll(self.io, &buf, 0);
        try self.file.sync(self.io);
        self.file.close(self.io);
    }
};

pub const Header = struct {
    snapshot_lsn: u64,
    job_count: u64,
    created_at: i64,
};

pub const Reader = struct {
    alloc: std.mem.Allocator,
    io: std.Io,
    file: std.Io.File,
    header: Header,
    remaining: u64,
    body_buf: std.ArrayList(u8) = .empty,
    pos: u64 = 0,
    end_offset: u64 = 0,

    pub fn open(alloc: std.mem.Allocator, io: std.Io, dir: std.Io.Dir, name: []const u8) !Reader {
        const f = try dir.openFile(io, name, .{});
        errdefer f.close(io);
        const size = try f.length(io);

        var buf: [magic.len + 8 + 8 + 8 + 4]u8 = undefined;
        const got = try f.readPositionalAll(io, &buf, 0);
        if (got != buf.len) return error.Truncated;
        if (!std.mem.eql(u8, buf[0..magic.len], &magic)) return error.BadMagic;
        const snapshot_lsn = std.mem.readInt(u64, buf[magic.len..][0..8], .little);
        const job_count = std.mem.readInt(u64, buf[magic.len + 8 ..][0..8], .little);
        const ts = std.mem.readInt(i64, buf[magic.len + 16 ..][0..8], .little);
        const claimed_crc = std.mem.readInt(u32, buf[magic.len + 24 ..][0..4], .little);
        const computed = crc_mod.crc32c(buf[0 .. magic.len + 24]);
        if (claimed_crc != computed) return error.BadCrc;

        // Verify end magic
        if (size < end_magic.len + buf.len) return error.Truncated;
        var em: [end_magic.len]u8 = undefined;
        _ = try f.readPositionalAll(io, &em, size - end_magic.len);
        if (!std.mem.eql(u8, &em, &end_magic)) return error.BadEnd;

        return .{
            .alloc = alloc,
            .io = io,
            .file = f,
            .header = .{
                .snapshot_lsn = snapshot_lsn,
                .job_count = job_count,
                .created_at = ts,
            },
            .remaining = job_count,
            .pos = buf.len,
            .end_offset = size - end_magic.len,
        };
    }

    pub fn close(self: *Reader) void {
        self.file.close(self.io);
        self.body_buf.deinit(self.alloc);
    }

    /// Returns next job body bytes (caller responsible for parsing TLV).
    /// Returned slice valid until next call.
    pub fn next(self: *Reader) !?[]const u8 {
        if (self.remaining == 0) return null;
        var hdr: [8]u8 = undefined;
        if (self.pos + hdr.len > self.end_offset) return null;
        const n = try self.file.readPositionalAll(self.io, &hdr, self.pos);
        if (n != hdr.len) return null;
        self.pos += hdr.len;
        const body_len = std.mem.readInt(u32, hdr[0..4], .little);
        const claimed_crc = std.mem.readInt(u32, hdr[4..8], .little);

        try self.body_buf.resize(self.alloc, body_len);
        const got = try self.file.readPositionalAll(self.io, self.body_buf.items, self.pos);
        if (got != body_len) return error.Truncated;
        self.pos += body_len;

        const computed = crc_mod.crc32c(self.body_buf.items);
        if (computed != claimed_crc) return error.BadCrc;

        self.remaining -= 1;
        return self.body_buf.items;
    }
};
