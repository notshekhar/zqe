const std = @import("std");
const crc_mod = @import("crc.zig");

/// Manifest binary format:
///   magic[8] = "ZQMANIFE"
///   version u32 = 1
///   snapshot_lsn u64
///   created_at i64
///   snap_name_len u16
///   snap_name bytes
///   crc32c u32 over preceding bytes
pub const magic: [8]u8 = .{ 'Z', 'Q', 'M', 'A', 'N', 'I', 'F', 'E' };
pub const version: u32 = 1;

pub const Manifest = struct {
    snapshot_lsn: u64 = 0,
    created_at: i64 = 0,
    snap_name: []const u8 = "",
};

pub const file_name: []const u8 = "manifest";
pub const tmp_name: []const u8 = "manifest.tmp";

pub fn write(alloc: std.mem.Allocator, io: std.Io, dir: std.Io.Dir, m: Manifest) !void {
    var buf: std.ArrayList(u8) = .empty;
    defer buf.deinit(alloc);

    try buf.appendSlice(alloc, &magic);
    var w4: [4]u8 = undefined;
    std.mem.writeInt(u32, &w4, version, .little);
    try buf.appendSlice(alloc, &w4);

    var w8: [8]u8 = undefined;
    std.mem.writeInt(u64, &w8, m.snapshot_lsn, .little);
    try buf.appendSlice(alloc, &w8);

    std.mem.writeInt(i64, &w8, m.created_at, .little);
    try buf.appendSlice(alloc, &w8);

    var w2: [2]u8 = undefined;
    std.mem.writeInt(u16, &w2, @intCast(m.snap_name.len), .little);
    try buf.appendSlice(alloc, &w2);
    try buf.appendSlice(alloc, m.snap_name);

    const c = crc_mod.crc32c(buf.items);
    std.mem.writeInt(u32, &w4, c, .little);
    try buf.appendSlice(alloc, &w4);

    const f = try dir.createFile(io, tmp_name, .{ .truncate = true });
    {
        defer f.close(io);
        try f.writePositionalAll(io, buf.items, 0);
        try f.sync(io);
    }
    try dir.rename(tmp_name, dir, file_name, io);

    // fsync directory (best-effort)
    if (dir.openFile(io, ".", .{})) |dh| {
        var h = dh;
        h.sync(io) catch {};
        h.close(io);
    } else |_| {}
}

pub const ReadError = error{
    NotFound,
    BadMagic,
    BadVersion,
    BadCrc,
    Truncated,
};

pub fn read(alloc: std.mem.Allocator, io: std.Io, dir: std.Io.Dir) !Manifest {
    var f = dir.openFile(io, file_name, .{}) catch |e| switch (e) {
        error.FileNotFound => return error.NotFound,
        else => return e,
    };
    defer f.close(io);
    const size = try f.length(io);
    const buf = try alloc.alloc(u8, size);
    defer alloc.free(buf);
    const got = try f.readPositionalAll(io, buf, 0);
    if (got != buf.len) return error.Truncated;

    if (buf.len < magic.len + 4 + 8 + 8 + 2 + 4) return error.Truncated;
    if (!std.mem.eql(u8, buf[0..magic.len], &magic)) return error.BadMagic;
    var p: usize = magic.len;
    const ver = std.mem.readInt(u32, buf[p..][0..4], .little);
    p += 4;
    if (ver != version) return error.BadVersion;
    const lsn = std.mem.readInt(u64, buf[p..][0..8], .little);
    p += 8;
    const ts = std.mem.readInt(i64, buf[p..][0..8], .little);
    p += 8;
    const name_len = std.mem.readInt(u16, buf[p..][0..2], .little);
    p += 2;
    if (p + name_len + 4 > buf.len) return error.Truncated;
    const name = buf[p .. p + name_len];
    p += name_len;
    const claimed = std.mem.readInt(u32, buf[p..][0..4], .little);
    const computed = crc_mod.crc32c(buf[0..p]);
    if (claimed != computed) return error.BadCrc;

    return .{
        .snapshot_lsn = lsn,
        .created_at = ts,
        .snap_name = try alloc.dupe(u8, name),
    };
}
