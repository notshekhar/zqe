const std = @import("std");

pub const file_magic: [8]u8 = .{ 'Z', 'Q', 'W', 'A', 'L', 0, 0, 1 };

pub const Segment = struct {
    alloc: std.mem.Allocator,
    io: std.Io,
    dir: std.Io.Dir,
    number: u32,
    file: std.Io.File,
    size: u64,
    path: []u8,

    pub fn create(alloc: std.mem.Allocator, io: std.Io, dir: std.Io.Dir, number: u32) !Segment {
        var name_buf: [32]u8 = undefined;
        const name = try std.fmt.bufPrint(&name_buf, "{d:0>8}.log", .{number});
        const path = try alloc.dupe(u8, name);
        errdefer alloc.free(path);
        const file = try dir.createFile(io, name, .{ .read = true, .truncate = true, .exclusive = false });
        errdefer file.close(io);
        try file.writePositionalAll(io, &file_magic, 0);
        return .{
            .alloc = alloc,
            .io = io,
            .dir = dir,
            .number = number,
            .file = file,
            .size = file_magic.len,
            .path = path,
        };
    }

    pub fn openRead(alloc: std.mem.Allocator, io: std.Io, dir: std.Io.Dir, number: u32) !Segment {
        var name_buf: [32]u8 = undefined;
        const name = try std.fmt.bufPrint(&name_buf, "{d:0>8}.log", .{number});
        const path = try alloc.dupe(u8, name);
        errdefer alloc.free(path);
        const file = try dir.openFile(io, name, .{ .mode = .read_write });
        errdefer file.close(io);
        const size = try file.length(io);
        return .{
            .alloc = alloc,
            .io = io,
            .dir = dir,
            .number = number,
            .file = file,
            .size = size,
            .path = path,
        };
    }

    pub fn close(self: *Segment) void {
        self.file.close(self.io);
        self.alloc.free(self.path);
    }

    pub fn appendRaw(self: *Segment, bytes: []const u8) !void {
        try self.file.writePositionalAll(self.io, bytes, self.size);
        self.size += bytes.len;
    }

    pub fn sync(self: *Segment) !void {
        try self.file.sync(self.io);
    }

    pub fn truncate(self: *Segment, new_size: u64) !void {
        try self.file.setLength(self.io, new_size);
        self.size = new_size;
    }
};

/// List segment numbers in `dir`, sorted ascending.
pub fn listSegments(alloc: std.mem.Allocator, io: std.Io, dir: std.Io.Dir) !std.ArrayList(u32) {
    var list: std.ArrayList(u32) = .empty;
    errdefer list.deinit(alloc);
    var it = dir.iterate();
    while (try it.next(io)) |entry| {
        if (entry.kind != .file) continue;
        if (!std.mem.endsWith(u8, entry.name, ".log")) continue;
        const stem = entry.name[0 .. entry.name.len - 4];
        const n = std.fmt.parseInt(u32, stem, 10) catch continue;
        try list.append(alloc, n);
    }
    std.mem.sort(u32, list.items, {}, std.sort.asc(u32));
    return list;
}
