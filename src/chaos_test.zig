const std = @import("std");
const testing = std.testing;
const wal_mod = @import("wal/wal.zig");
const engine_mod = @import("engine.zig");
const segment_mod = @import("wal/segment.zig");

fn tmpDirPath(buf: []u8) ![]const u8 {
    const v = @import("testutil.zig").uniqueId();
    return std.fmt.bufPrint(buf, "/tmp/zqe-test-{x:0>16}", .{v});
}
fn removeTree(p: []const u8) void {
    @import("testutil.zig").rmTree(p);
}

// Corrupt the last N bytes of the current WAL segment to simulate a torn write.
// Then verify recovery only loses the last record (or fewer).
test "chaos: torn last record does not corrupt prior records" {
    const alloc = testing.allocator;
    var pb: [128]u8 = undefined;
    const dir = try tmpDirPath(&pb);
    defer removeTree(dir);

    var pushed: [10]u64 = undefined;
    {
        var wal = try wal_mod.Wal.open(alloc, @import("testutil.zig").io(), .{ .dir_path = dir, .fsync_mode = .always, .fsync_batch_window_us = 0 });
        var eng = try engine_mod.Engine.open(alloc, wal);
        for (&pushed, 0..) |*p, i| {
            var buf: [16]u8 = undefined;
            const body = std.fmt.bufPrint(&buf, "j{d}", .{i}) catch unreachable;
            p.* = try eng.push(.{ .queue = "q", .payload = body });
        }
        eng.close();
        wal.close();
    }

    // Corrupt last 8 bytes of last segment (CRC trailer of last record)
    const io = @import("testutil.zig").io();
    var data_dir = try std.Io.Dir.cwd().openDir(io, dir, .{ .iterate = true });
    defer data_dir.close(io);
    var segs = try segment_mod.listSegments(alloc, io, data_dir);
    defer segs.deinit(alloc);
    const last = segs.items[segs.items.len - 1];
    var name_buf: [32]u8 = undefined;
    const name = try std.fmt.bufPrint(&name_buf, "{d:0>8}.log", .{last});
    const f = try data_dir.openFile(io, name, .{ .mode = .read_write });
    defer f.close(io);
    const end = try f.length(io);
    var noise: [4]u8 = .{ 0xFF, 0x55, 0x00, 0xAA };
    try f.writePositionalAll(io, &noise, end - 4);

    // Reopen — last record should be lost, prior 9 must survive
    var wal2 = try wal_mod.Wal.open(alloc, @import("testutil.zig").io(), .{ .dir_path = dir, .fsync_mode = .always, .fsync_batch_window_us = 0 });
    var eng2 = try engine_mod.Engine.open(alloc, wal2);
    const d = eng2.queueDepth("q");
    try testing.expect(d.waiting >= 9);
    try testing.expect(d.waiting <= 10);
    eng2.close();
    wal2.close();
}

test "chaos: snapshot survives partial wal tail" {
    const alloc = testing.allocator;
    var pb: [128]u8 = undefined;
    const dir = try tmpDirPath(&pb);
    defer removeTree(dir);

    // Phase 1: push 50, snapshot, push 50 more, then corrupt latest WAL tail.
    {
        var wal = try wal_mod.Wal.open(alloc, @import("testutil.zig").io(), .{ .dir_path = dir, .fsync_mode = .always, .fsync_batch_window_us = 0 });
        var eng = try engine_mod.Engine.open(alloc, wal);
        var i: u32 = 0;
        while (i < 50) : (i += 1) _ = try eng.push(.{ .queue = "q", .payload = "x" });
        _ = try eng.snapshot();
        i = 0;
        while (i < 50) : (i += 1) _ = try eng.push(.{ .queue = "q", .payload = "y" });
        eng.close();
        wal.close();
    }

    // Corrupt last 8 bytes of latest segment
    {
        const io = @import("testutil.zig").io();
        var data_dir = try std.Io.Dir.cwd().openDir(io, dir, .{ .iterate = true });
        defer data_dir.close(io);
        var segs = try segment_mod.listSegments(alloc, io, data_dir);
        defer segs.deinit(alloc);
        const last = segs.items[segs.items.len - 1];
        var name_buf: [32]u8 = undefined;
        const name = try std.fmt.bufPrint(&name_buf, "{d:0>8}.log", .{last});
        const f = try data_dir.openFile(io, name, .{ .mode = .read_write });
        defer f.close(io);
        const end = try f.length(io);
        if (end >= 8) {
            var noise: [4]u8 = .{ 0xDE, 0xAD, 0xBE, 0xEF };
            try f.writePositionalAll(io, &noise, end - 4);
        }
    }

    // Reopen — snapshot covers first 50, partial WAL replays as much as possible
    var wal2 = try wal_mod.Wal.open(alloc, @import("testutil.zig").io(), .{ .dir_path = dir, .fsync_mode = .always, .fsync_batch_window_us = 0 });
    var eng2 = try engine_mod.Engine.open(alloc, wal2);
    const d = eng2.queueDepth("q");
    try testing.expect(d.waiting >= 50); // at least snapshot survived
    try testing.expect(d.waiting <= 100);
    eng2.close();
    wal2.close();
}

test "chaos: many open/close cycles do not leak or corrupt" {
    const alloc = testing.allocator;
    var pb: [128]u8 = undefined;
    const dir = try tmpDirPath(&pb);
    defer removeTree(dir);

    var i: u32 = 0;
    while (i < 5) : (i += 1) {
        var wal = try wal_mod.Wal.open(alloc, @import("testutil.zig").io(), .{ .dir_path = dir, .fsync_mode = .always, .fsync_batch_window_us = 0 });
        var eng = try engine_mod.Engine.open(alloc, wal);
        _ = try eng.push(.{ .queue = "q", .payload = "x" });
        if (i % 2 == 0) {
            _ = try eng.snapshot();
        }
        eng.close();
        wal.close();
    }

    var wal = try wal_mod.Wal.open(alloc, @import("testutil.zig").io(), .{ .dir_path = dir, .fsync_mode = .always, .fsync_batch_window_us = 0 });
    var eng = try engine_mod.Engine.open(alloc, wal);
    const d = eng.queueDepth("q");
    try testing.expectEqual(@as(usize, 5), d.waiting);
    eng.close();
    wal.close();
}
