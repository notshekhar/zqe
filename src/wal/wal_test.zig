const std = @import("std");
const testing = std.testing;
const wal = @import("wal.zig");
const record = @import("record.zig");
const segment = @import("segment.zig");

fn tmpDirPath(buf: []u8) ![]const u8 {
    const v = @import("../testutil.zig").uniqueId();
    return std.fmt.bufPrint(buf, "/tmp/zqe-test-{x:0>16}", .{v});
}

fn removeTree(path: []const u8) void {
    @import("../testutil.zig").rmTree(path);
}

test "wal append + replay round-trip" {
    const alloc = testing.allocator;
    var path_buf: [128]u8 = undefined;
    const dir = try tmpDirPath(&path_buf);
    defer removeTree(dir);

    var w = try wal.Wal.open(alloc, @import("../testutil.zig").io(), .{
        .dir_path = dir,
        .segment_max_size = 1024 * 1024,
        .fsync_mode = .always,
        .fsync_batch_window_us = 0,
    });

    const lsn1 = try w.append(.push, "hello");
    const lsn2 = try w.append(.ack, "world");
    const lsn3 = try w.append(.fail, "");
    try testing.expectEqual(@as(u64, 1), lsn1);
    try testing.expectEqual(@as(u64, 2), lsn2);
    try testing.expectEqual(@as(u64, 3), lsn3);

    w.close();

    // Replay
    const tio = @import("../testutil.zig").io();
    var data_dir = try std.Io.Dir.cwd().openDir(tio, dir, .{ .iterate = true });
    defer data_dir.close(tio);
    var segs = try segment.listSegments(alloc, tio, data_dir);
    defer segs.deinit(alloc);
    try testing.expectEqual(@as(usize, 1), segs.items.len);

    var it = try wal.Iterator.openSegment(alloc, tio, data_dir, segs.items[0]);
    defer it.close();

    const r1 = (try it.next()).?;
    try testing.expectEqual(@as(u64, 1), r1.lsn);
    try testing.expectEqual(record.Type.push, r1.typ);
    try testing.expectEqualStrings("hello", r1.body);

    const r2 = (try it.next()).?;
    try testing.expectEqual(@as(u64, 2), r2.lsn);
    try testing.expectEqual(record.Type.ack, r2.typ);
    try testing.expectEqualStrings("world", r2.body);

    const r3 = (try it.next()).?;
    try testing.expectEqual(@as(u64, 3), r3.lsn);
    try testing.expectEqualStrings("", r3.body);

    try testing.expectEqual(@as(?wal.Iterator.Item, null), try it.next());
}

test "wal lsn continues after reopen" {
    const alloc = testing.allocator;
    var path_buf: [128]u8 = undefined;
    const dir = try tmpDirPath(&path_buf);
    defer removeTree(dir);

    var w1 = try wal.Wal.open(alloc, @import("../testutil.zig").io(), .{ .dir_path = dir, .fsync_mode = .always, .fsync_batch_window_us = 0 });
    _ = try w1.append(.push, "a");
    _ = try w1.append(.push, "b");
    w1.close();

    var w2 = try wal.Wal.open(alloc, @import("../testutil.zig").io(), .{ .dir_path = dir, .fsync_mode = .always, .fsync_batch_window_us = 0 });
    const lsn = try w2.append(.push, "c");
    try testing.expectEqual(@as(u64, 3), lsn);
    w2.close();
}

test "wal torn-write detection on iterator" {
    const alloc = testing.allocator;
    var path_buf: [128]u8 = undefined;
    const dir = try tmpDirPath(&path_buf);
    defer removeTree(dir);

    var w = try wal.Wal.open(alloc, @import("../testutil.zig").io(), .{ .dir_path = dir, .fsync_mode = .always, .fsync_batch_window_us = 0 });
    _ = try w.append(.push, "first");
    _ = try w.append(.push, "second");
    w.close();

    // Corrupt last byte
    const tio = @import("../testutil.zig").io();
    var data_dir = try std.Io.Dir.cwd().openDir(tio, dir, .{ .iterate = true });
    defer data_dir.close(tio);
    var segs = try segment.listSegments(alloc, tio, data_dir);
    defer segs.deinit(alloc);

    var name_buf: [32]u8 = undefined;
    const name = try std.fmt.bufPrint(&name_buf, "{d:0>8}.log", .{segs.items[0]});
    const f = try data_dir.openFile(tio, name, .{ .mode = .read_write });
    defer f.close(tio);
    const end = try f.length(tio);
    try f.writePositionalAll(tio, &[_]u8{0xFF}, end - 1);

    var it = try wal.Iterator.openSegment(alloc, tio, data_dir, segs.items[0]);
    defer it.close();
    const r1 = (try it.next()).?;
    try testing.expectEqualStrings("first", r1.body);
    // Second is corrupted, iterator returns null
    try testing.expectEqual(@as(?wal.Iterator.Item, null), try it.next());
}

test "wal concurrent appends preserve all records" {
    const alloc = testing.allocator;
    var path_buf: [128]u8 = undefined;
    const dir = try tmpDirPath(&path_buf);
    defer removeTree(dir);

    var w = try wal.Wal.open(alloc, @import("../testutil.zig").io(), .{ .dir_path = dir, .fsync_mode = .interval, .fsync_batch_window_us = 100 });

    const Worker = struct {
        w: *wal.Wal,
        start: u32,
        count: u32,
        fn run(self: *@This()) void {
            var i: u32 = 0;
            while (i < self.count) : (i += 1) {
                var buf: [16]u8 = undefined;
                const body = std.fmt.bufPrint(&buf, "{d}", .{self.start + i}) catch unreachable;
                _ = self.w.append(.push, body) catch unreachable;
            }
        }
    };

    var threads: [4]std.Thread = undefined;
    var workers: [4]Worker = undefined;
    inline for (0..4) |i| {
        workers[i] = .{ .w = w, .start = @as(u32, @intCast(i)) * 100, .count = 100 };
        threads[i] = try std.Thread.spawn(.{}, Worker.run, .{&workers[i]});
    }
    for (&threads) |*t| t.join();

    w.close();

    // Replay, count records
    const tio = @import("../testutil.zig").io();
    var data_dir = try std.Io.Dir.cwd().openDir(tio, dir, .{ .iterate = true });
    defer data_dir.close(tio);
    var segs = try segment.listSegments(alloc, tio, data_dir);
    defer segs.deinit(alloc);

    var total: usize = 0;
    var lsn_set = std.AutoHashMap(u64, void).init(alloc);
    defer lsn_set.deinit();

    for (segs.items) |num| {
        var it = try wal.Iterator.openSegment(alloc, tio, data_dir, num);
        defer it.close();
        while (try it.next()) |rec| {
            try lsn_set.put(rec.lsn, {});
            total += 1;
        }
    }

    try testing.expectEqual(@as(usize, 400), total);
    try testing.expectEqual(@as(usize, 400), lsn_set.count());
}

test "wal segment rotation" {
    const alloc = testing.allocator;
    var path_buf: [128]u8 = undefined;
    const dir = try tmpDirPath(&path_buf);
    defer removeTree(dir);

    // tiny segment to force rotation
    var w = try wal.Wal.open(alloc, @import("../testutil.zig").io(), .{
        .dir_path = dir,
        .segment_max_size = 256,
        .fsync_mode = .always,
        .fsync_batch_window_us = 0,
    });

    const big = [_]u8{'x'} ** 100;
    _ = try w.append(.push, &big);
    _ = try w.append(.push, &big);
    _ = try w.append(.push, &big);

    w.close();

    const tio = @import("../testutil.zig").io();
    var data_dir = try std.Io.Dir.cwd().openDir(tio, dir, .{ .iterate = true });
    defer data_dir.close(tio);
    var segs = try segment.listSegments(alloc, tio, data_dir);
    defer segs.deinit(alloc);
    try testing.expect(segs.items.len >= 2);
}
