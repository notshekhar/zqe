const std = @import("std");
const testing = std.testing;
const wal_mod = @import("wal/wal.zig");
const engine_mod = @import("engine.zig");
const scheduler_mod = @import("scheduler.zig");

fn tmpDirPath(buf: []u8) ![]const u8 {
    const v = @import("testutil.zig").uniqueId();
    return std.fmt.bufPrint(buf, "/tmp/zqe-test-{x:0>16}", .{v});
}

fn removeTree(path: []const u8) void {
    @import("testutil.zig").rmTree(path);
}

test "scheduler promotes delayed jobs" {
    const alloc = testing.allocator;
    var path_buf: [128]u8 = undefined;
    const dir = try tmpDirPath(&path_buf);
    defer removeTree(dir);

    var wal = try wal_mod.Wal.open(alloc, @import("testutil.zig").io(), .{ .dir_path = dir, .fsync_mode = .always, .fsync_batch_window_us = 0 });
    var eng = try engine_mod.Engine.open(alloc, wal);
    var sch = try scheduler_mod.Scheduler.start(alloc, eng, 10);

    _ = try eng.push(.{ .queue = "q", .payload = "x", .delay_ms = 30 });
    var d = eng.queueDepth("q");
    try testing.expectEqual(@as(usize, 1), d.delayed);

    @import("testutil.zig").sleepMs(80);

    d = eng.queueDepth("q");
    try testing.expectEqual(@as(usize, 0), d.delayed);
    try testing.expectEqual(@as(usize, 1), d.waiting);

    // drain
    const cid = (try eng.claimNext("q", 1)).?;
    try eng.ack(cid, 1);

    sch.stop();
    eng.close();
    wal.close();
}

test "scheduler reclaims expired leases" {
    const alloc = testing.allocator;
    var path_buf: [128]u8 = undefined;
    const dir = try tmpDirPath(&path_buf);
    defer removeTree(dir);

    var wal = try wal_mod.Wal.open(alloc, @import("testutil.zig").io(), .{ .dir_path = dir, .fsync_mode = .always, .fsync_batch_window_us = 0 });
    var eng = try engine_mod.Engine.open(alloc, wal);
    var sch = try scheduler_mod.Scheduler.start(alloc, eng, 10);

    // Short lease + fast backoff
    _ = try eng.push(.{
        .queue = "q",
        .payload = "x",
        .max_attempts = 5,
        .lease_ms = 20,
        .backoff_base = 1,
        .backoff_cap = 5,
    });
    const id = (try eng.claimNext("q", 99)).?;
    _ = id;

    var d = eng.queueDepth("q");
    try testing.expectEqual(@as(usize, 1), d.active);

    // Wait for lease expiry + reclaim + backoff promote
    @import("testutil.zig").sleepMs(150);

    d = eng.queueDepth("q");
    try testing.expectEqual(@as(usize, 0), d.active);
    // After reclaim → delayed (retry_at backoff). After backoff → promoted.
    try testing.expect(d.waiting + d.delayed >= 1);

    // Drain anything left
    _ = try eng.promoteReady("q");
    if (try eng.claimNext("q", 1)) |cid| {
        try eng.ack(cid, 1);
    }

    sch.stop();
    eng.close();
    wal.close();
}

test "extend prevents reclaim" {
    const alloc = testing.allocator;
    var path_buf: [128]u8 = undefined;
    const dir = try tmpDirPath(&path_buf);
    defer removeTree(dir);

    var wal = try wal_mod.Wal.open(alloc, @import("testutil.zig").io(), .{ .dir_path = dir, .fsync_mode = .always, .fsync_batch_window_us = 0 });
    var eng = try engine_mod.Engine.open(alloc, wal);

    _ = try eng.push(.{ .queue = "q", .payload = "x", .lease_ms = 30 });
    const id = (try eng.claimNext("q", 7)).?;

    // Extend by 500ms
    const new_exp = try eng.extend(id, 7, 500);
    try testing.expect(new_exp > @import("clock.zig").nowMs() + 400);

    // Wait past original 30ms lease
    @import("testutil.zig").sleepMs(60);

    _ = try eng.reclaimExpired("q");
    const d = eng.queueDepth("q");
    try testing.expectEqual(@as(usize, 1), d.active); // still owned

    // ack
    try eng.ack(id, 7);

    eng.close();
    wal.close();
}

test "extend from wrong owner rejected" {
    const alloc = testing.allocator;
    var path_buf: [128]u8 = undefined;
    const dir = try tmpDirPath(&path_buf);
    defer removeTree(dir);

    var wal = try wal_mod.Wal.open(alloc, @import("testutil.zig").io(), .{ .dir_path = dir, .fsync_mode = .always, .fsync_batch_window_us = 0 });
    var eng = try engine_mod.Engine.open(alloc, wal);

    _ = try eng.push(.{ .queue = "q", .payload = "x", .lease_ms = 30_000 });
    const id = (try eng.claimNext("q", 1)).?;

    try testing.expectError(error.NotOwner, eng.extend(id, 999, 1000));
    try eng.ack(id, 1);

    eng.close();
    wal.close();
}
