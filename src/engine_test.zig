const std = @import("std");
const testing = std.testing;
const wal_mod = @import("wal/wal.zig");
const engine_mod = @import("engine.zig");

fn tmpDirPath(buf: []u8) ![]const u8 {
    const v = @import("testutil.zig").uniqueId();
    return std.fmt.bufPrint(buf, "/tmp/zqe-test-{x:0>16}", .{v});
}

fn removeTree(path: []const u8) void {
    @import("testutil.zig").rmTree(path);
}

test "engine push + claim + ack basic" {
    const alloc = testing.allocator;
    var path_buf: [128]u8 = undefined;
    const dir = try tmpDirPath(&path_buf);
    defer removeTree(dir);

    var wal = try wal_mod.Wal.open(alloc, @import("testutil.zig").io(), .{ .dir_path = dir, .fsync_mode = .always, .fsync_batch_window_us = 0 });
    var eng = try engine_mod.Engine.open(alloc, wal);

    const id = try eng.push(.{ .queue = "emails", .payload = "send" });
    try testing.expect(id > 0);

    var d = eng.queueDepth("emails");
    try testing.expectEqual(@as(usize, 1), d.waiting);

    const claimed = (try eng.claimNext("emails", 42)).?;
    try testing.expectEqual(id, claimed);

    d = eng.queueDepth("emails");
    try testing.expectEqual(@as(usize, 0), d.waiting);
    try testing.expectEqual(@as(usize, 1), d.active);

    try eng.ack(id, 42);
    d = eng.queueDepth("emails");
    try testing.expectEqual(@as(usize, 0), d.total);

    eng.close();
    wal.close();
}

test "engine ack wrong owner errors" {
    const alloc = testing.allocator;
    var path_buf: [128]u8 = undefined;
    const dir = try tmpDirPath(&path_buf);
    defer removeTree(dir);

    var wal = try wal_mod.Wal.open(alloc, @import("testutil.zig").io(), .{ .dir_path = dir, .fsync_mode = .always, .fsync_batch_window_us = 0 });
    var eng = try engine_mod.Engine.open(alloc, wal);

    const id = try eng.push(.{ .queue = "q", .payload = "x" });
    _ = try eng.claimNext("q", 1);
    try testing.expectError(error.NotOwner, eng.ack(id, 999));

    // Now ack with correct owner to clean up
    try eng.ack(id, 1);

    eng.close();
    wal.close();
}

test "engine delayed promote" {
    const alloc = testing.allocator;
    var path_buf: [128]u8 = undefined;
    const dir = try tmpDirPath(&path_buf);
    defer removeTree(dir);

    var wal = try wal_mod.Wal.open(alloc, @import("testutil.zig").io(), .{ .dir_path = dir, .fsync_mode = .always, .fsync_batch_window_us = 0 });
    var eng = try engine_mod.Engine.open(alloc, wal);

    _ = try eng.push(.{ .queue = "q", .payload = "x", .delay_ms = 1 });
    var d = eng.queueDepth("q");
    try testing.expectEqual(@as(usize, 1), d.delayed);

    @import("testutil.zig").sleepMs(20);

    const promoted = try eng.promoteReady("q");
    try testing.expectEqual(@as(usize, 1), promoted);

    d = eng.queueDepth("q");
    try testing.expectEqual(@as(usize, 1), d.waiting);
    try testing.expectEqual(@as(usize, 0), d.delayed);

    // Drain
    const cid = (try eng.claimNext("q", 1)).?;
    try eng.ack(cid, 1);

    eng.close();
    wal.close();
}

test "engine priority order" {
    const alloc = testing.allocator;
    var path_buf: [128]u8 = undefined;
    const dir = try tmpDirPath(&path_buf);
    defer removeTree(dir);

    var wal = try wal_mod.Wal.open(alloc, @import("testutil.zig").io(), .{ .dir_path = dir, .fsync_mode = .always, .fsync_batch_window_us = 0 });
    var eng = try engine_mod.Engine.open(alloc, wal);

    const low = try eng.push(.{ .queue = "q", .payload = "a", .priority = 10 });
    const high = try eng.push(.{ .queue = "q", .payload = "b", .priority = 1 });
    const mid = try eng.push(.{ .queue = "q", .payload = "c", .priority = 5 });

    const first = (try eng.claimNext("q", 1)).?;
    try testing.expectEqual(high, first);
    const second = (try eng.claimNext("q", 1)).?;
    try testing.expectEqual(mid, second);
    const third = (try eng.claimNext("q", 1)).?;
    try testing.expectEqual(low, third);

    try eng.ack(first, 1);
    try eng.ack(second, 1);
    try eng.ack(third, 1);

    eng.close();
    wal.close();
}

test "engine recovery from WAL after restart" {
    const alloc = testing.allocator;
    var path_buf: [128]u8 = undefined;
    const dir = try tmpDirPath(&path_buf);
    defer removeTree(dir);

    var ids: [3]u64 = undefined;
    {
        var wal = try wal_mod.Wal.open(alloc, @import("testutil.zig").io(), .{ .dir_path = dir, .fsync_mode = .always, .fsync_batch_window_us = 0 });
        var eng = try engine_mod.Engine.open(alloc, wal);

        ids[0] = try eng.push(.{ .queue = "q", .payload = "one" });
        ids[1] = try eng.push(.{ .queue = "q", .payload = "two" });
        ids[2] = try eng.push(.{ .queue = "q", .payload = "three" });

        // ack one
        const c = (try eng.claimNext("q", 1)).?;
        try testing.expectEqual(ids[0], c);
        try eng.ack(c, 1);

        eng.close();
        wal.close();
    }

    // Restart, verify state
    {
        var wal = try wal_mod.Wal.open(alloc, @import("testutil.zig").io(), .{ .dir_path = dir, .fsync_mode = .always, .fsync_batch_window_us = 0 });
        var eng = try engine_mod.Engine.open(alloc, wal);

        const d = eng.queueDepth("q");
        try testing.expectEqual(@as(usize, 2), d.waiting);
        try testing.expectEqual(@as(usize, 2), d.total);

        // Next claim must be ids[1] (FIFO)
        const c = (try eng.claimNext("q", 7)).?;
        try testing.expectEqual(ids[1], c);
        try eng.ack(c, 7);

        const c2 = (try eng.claimNext("q", 7)).?;
        try testing.expectEqual(ids[2], c2);
        try eng.ack(c2, 7);

        eng.close();
        wal.close();
    }
}

test "engine recovery with priority push+claim+ack then new priority push" {
    // Regression: previously cmpPriority segfaulted on restart because
    // applyClaim did not remove the job from the priority heap, and the
    // subsequent ack freed the Job — leaving a dangling *Job at heap root.
    const alloc = testing.allocator;
    var path_buf: [128]u8 = undefined;
    const dir = try tmpDirPath(&path_buf);
    defer removeTree(dir);

    {
        var wal = try wal_mod.Wal.open(alloc, @import("testutil.zig").io(), .{ .dir_path = dir, .fsync_mode = .always, .fsync_batch_window_us = 0 });
        var eng = try engine_mod.Engine.open(alloc, wal);

        const a = try eng.push(.{ .queue = "p", .payload = "a", .priority = 5 });
        const c = (try eng.claimNext("p", 1)).?;
        try testing.expectEqual(a, c);
        try eng.ack(c, 1);

        eng.close();
        wal.close();
    }

    {
        var wal = try wal_mod.Wal.open(alloc, @import("testutil.zig").io(), .{ .dir_path = dir, .fsync_mode = .always, .fsync_batch_window_us = 0 });
        var eng = try engine_mod.Engine.open(alloc, wal);

        // Post-replay: heap must be empty; pushing a new priority job
        // must not segfault inside cmpPriority.
        var d = eng.queueDepth("p");
        try testing.expectEqual(@as(usize, 0), d.total);

        const b = try eng.push(.{ .queue = "p", .payload = "b", .priority = 5 });
        d = eng.queueDepth("p");
        try testing.expectEqual(@as(usize, 1), d.priority);

        const c = (try eng.claimNext("p", 2)).?;
        try testing.expectEqual(b, c);
        try eng.ack(c, 2);

        eng.close();
        wal.close();
    }
}

test "engine recovery with multiple priority jobs interleaved" {
    const alloc = testing.allocator;
    var path_buf: [128]u8 = undefined;
    const dir = try tmpDirPath(&path_buf);
    defer removeTree(dir);

    var remaining: [2]u64 = undefined;
    {
        var wal = try wal_mod.Wal.open(alloc, @import("testutil.zig").io(), .{ .dir_path = dir, .fsync_mode = .always, .fsync_batch_window_us = 0 });
        var eng = try engine_mod.Engine.open(alloc, wal);

        const hi = try eng.push(.{ .queue = "p", .payload = "hi", .priority = 1 });
        const mid = try eng.push(.{ .queue = "p", .payload = "mid", .priority = 5 });
        const lo = try eng.push(.{ .queue = "p", .payload = "lo", .priority = 10 });

        // Claim+ack the highest, leave mid and lo in the heap.
        const c = (try eng.claimNext("p", 1)).?;
        try testing.expectEqual(hi, c);
        try eng.ack(c, 1);

        remaining[0] = mid;
        remaining[1] = lo;

        eng.close();
        wal.close();
    }

    {
        var wal = try wal_mod.Wal.open(alloc, @import("testutil.zig").io(), .{ .dir_path = dir, .fsync_mode = .always, .fsync_batch_window_us = 0 });
        var eng = try engine_mod.Engine.open(alloc, wal);

        const d = eng.queueDepth("p");
        try testing.expectEqual(@as(usize, 2), d.priority);

        // Order preserved: mid (5) before lo (10).
        const c1 = (try eng.claimNext("p", 1)).?;
        try testing.expectEqual(remaining[0], c1);
        const c2 = (try eng.claimNext("p", 1)).?;
        try testing.expectEqual(remaining[1], c2);

        try eng.ack(c1, 1);
        try eng.ack(c2, 1);

        eng.close();
        wal.close();
    }
}

test "engine recovery with priority fail then retry" {
    const alloc = testing.allocator;
    var path_buf: [128]u8 = undefined;
    const dir = try tmpDirPath(&path_buf);
    defer removeTree(dir);

    {
        var wal = try wal_mod.Wal.open(alloc, @import("testutil.zig").io(), .{ .dir_path = dir, .fsync_mode = .always, .fsync_batch_window_us = 0 });
        var eng = try engine_mod.Engine.open(alloc, wal);

        const id = try eng.push(.{
            .queue = "p",
            .payload = "x",
            .priority = 3,
            .max_attempts = 3,
            .backoff_base = 1,
            .backoff_cap = 5,
        });
        const c = (try eng.claimNext("p", 1)).?;
        try testing.expectEqual(id, c);
        try eng.fail(id, 1, true, "boom");

        // Push another priority job after — must not see dangling refs.
        _ = try eng.push(.{ .queue = "p", .payload = "y", .priority = 2 });

        eng.close();
        wal.close();
    }

    {
        var wal = try wal_mod.Wal.open(alloc, @import("testutil.zig").io(), .{ .dir_path = dir, .fsync_mode = .always, .fsync_batch_window_us = 0 });
        var eng = try engine_mod.Engine.open(alloc, wal);

        const d = eng.queueDepth("p");
        try testing.expectEqual(@as(usize, 1), d.delayed);
        try testing.expectEqual(@as(usize, 1), d.priority);

        // Drain priority side without segfault.
        const c = (try eng.claimNext("p", 1)).?;
        try eng.ack(c, 1);

        eng.close();
        wal.close();
    }
}

test "engine fail with retry creates delayed entry" {
    const alloc = testing.allocator;
    var path_buf: [128]u8 = undefined;
    const dir = try tmpDirPath(&path_buf);
    defer removeTree(dir);

    var wal = try wal_mod.Wal.open(alloc, @import("testutil.zig").io(), .{ .dir_path = dir, .fsync_mode = .always, .fsync_batch_window_us = 0 });
    var eng = try engine_mod.Engine.open(alloc, wal);

    const id = try eng.push(.{
        .queue = "q",
        .payload = "x",
        .max_attempts = 3,
        .backoff_base = 1,
        .backoff_cap = 10,
    });
    const c = (try eng.claimNext("q", 1)).?;
    try testing.expectEqual(id, c);

    try eng.fail(id, 1, true, "oops");

    const d = eng.queueDepth("q");
    try testing.expectEqual(@as(usize, 0), d.active);
    try testing.expectEqual(@as(usize, 1), d.delayed);

    // After enough time, promote, claim, ack
    @import("testutil.zig").sleepMs(50);
    _ = try eng.promoteReady("q");
    const c2 = (try eng.claimNext("q", 1)).?;
    try eng.ack(c2, 1);

    eng.close();
    wal.close();
}
