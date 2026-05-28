const std = @import("std");
const testing = std.testing;
const wal_mod = @import("wal/wal.zig");
const engine_mod = @import("engine.zig");
const manifest_mod = @import("manifest.zig");

fn tmpDirPath(buf: []u8) ![]const u8 {
    const v = @import("testutil.zig").uniqueId();
    return std.fmt.bufPrint(buf, "/tmp/zqe-test-{x:0>16}", .{v});
}

fn removeTree(path: []const u8) void {
    @import("testutil.zig").rmTree(path);
}

test "snapshot + restart recovers state" {
    const alloc = testing.allocator;
    var path_buf: [128]u8 = undefined;
    const dir = try tmpDirPath(&path_buf);
    defer removeTree(dir);

    var ids: [3]u64 = undefined;
    {
        var wal = try wal_mod.Wal.open(alloc, @import("testutil.zig").io(), .{ .dir_path = dir, .fsync_mode = .always, .fsync_batch_window_us = 0 });
        var eng = try engine_mod.Engine.open(alloc, wal);

        ids[0] = try eng.push(.{ .queue = "q", .payload = "a" });
        ids[1] = try eng.push(.{ .queue = "q", .payload = "b" });
        ids[2] = try eng.push(.{ .queue = "q", .payload = "c", .priority = 5 });

        // take snapshot mid-state
        _ = try eng.snapshot();

        // push another job AFTER snapshot — must be replayed from WAL
        const extra = try eng.push(.{ .queue = "q", .payload = "d" });
        try testing.expect(extra > ids[2]);

        eng.close();
        wal.close();
    }

    // Restart
    {
        var wal = try wal_mod.Wal.open(alloc, @import("testutil.zig").io(), .{ .dir_path = dir, .fsync_mode = .always, .fsync_batch_window_us = 0 });
        var eng = try engine_mod.Engine.open(alloc, wal);

        const d = eng.queueDepth("q");
        try testing.expectEqual(@as(usize, 3), d.waiting); // a, b, d (FIFO)
        try testing.expectEqual(@as(usize, 1), d.priority); // c
        try testing.expectEqual(@as(usize, 4), d.total);

        eng.close();
        wal.close();
    }
}

test "snapshot truncates old WAL segments" {
    const alloc = testing.allocator;
    var path_buf: [128]u8 = undefined;
    const dir = try tmpDirPath(&path_buf);
    defer removeTree(dir);

    var wal = try wal_mod.Wal.open(alloc, @import("testutil.zig").io(), .{
        .dir_path = dir,
        .segment_max_size = 512, // tiny → multiple segments
        .fsync_mode = .always,
        .fsync_batch_window_us = 0,
    });
    var eng = try engine_mod.Engine.open(alloc, wal);

    // Push enough to fill several segments
    var i: u32 = 0;
    while (i < 20) : (i += 1) {
        const body = [_]u8{'x'} ** 50;
        _ = try eng.push(.{ .queue = "q", .payload = &body });
    }

    // Count segments before snapshot
    const seg_mod = @import("wal/segment.zig");
    var segs_before = try seg_mod.listSegments(alloc, wal.io, wal.dir);
    defer segs_before.deinit(alloc);
    try testing.expect(segs_before.items.len > 1);

    _ = try eng.snapshot();

    var segs_after = try seg_mod.listSegments(alloc, wal.io, wal.dir);
    defer segs_after.deinit(alloc);
    try testing.expect(segs_after.items.len < segs_before.items.len);

    eng.close();
    wal.close();
}

test "snapshot with active leases: boot reclaims them" {
    const alloc = testing.allocator;
    var path_buf: [128]u8 = undefined;
    const dir = try tmpDirPath(&path_buf);
    defer removeTree(dir);

    {
        var wal = try wal_mod.Wal.open(alloc, @import("testutil.zig").io(), .{ .dir_path = dir, .fsync_mode = .always, .fsync_batch_window_us = 0 });
        var eng = try engine_mod.Engine.open(alloc, wal);

        _ = try eng.push(.{ .queue = "q", .payload = "x" });
        const claimed = (try eng.claimNext("q", 42)).?;
        _ = claimed;

        const d = eng.queueDepth("q");
        try testing.expectEqual(@as(usize, 1), d.active);

        _ = try eng.snapshot();
        eng.close();
        wal.close();
    }

    {
        var wal = try wal_mod.Wal.open(alloc, @import("testutil.zig").io(), .{ .dir_path = dir, .fsync_mode = .always, .fsync_batch_window_us = 0 });
        var eng = try engine_mod.Engine.open(alloc, wal);

        const d = eng.queueDepth("q");
        try testing.expectEqual(@as(usize, 0), d.active); // reclaimed
        try testing.expectEqual(@as(usize, 1), d.waiting); // back to ready

        const c = (try eng.claimNext("q", 1)).?;
        try eng.ack(c, 1);

        eng.close();
        wal.close();
    }
}

test "manifest round trip" {
    const alloc = testing.allocator;
    var path_buf: [128]u8 = undefined;
    const dir = try tmpDirPath(&path_buf);
    defer removeTree(dir);

    const io = @import("testutil.zig").io();
    try std.Io.Dir.cwd().createDirPath(io, dir);
    var d = try std.Io.Dir.cwd().openDir(io, dir, .{});
    defer d.close(io);

    try manifest_mod.write(alloc, io, d, .{
        .snapshot_lsn = 12345,
        .created_at = 67890,
        .snap_name = "snap-test.bin",
    });

    const m = try manifest_mod.read(alloc, io, d);
    defer alloc.free(m.snap_name);
    try testing.expectEqual(@as(u64, 12345), m.snapshot_lsn);
    try testing.expectEqual(@as(i64, 67890), m.created_at);
    try testing.expectEqualStrings("snap-test.bin", m.snap_name);
}
