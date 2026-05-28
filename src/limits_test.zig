const std = @import("std");
const testing = std.testing;
const wal_mod = @import("wal/wal.zig");
const engine_mod = @import("engine.zig");
const queue_mod = @import("queue.zig");

fn tmpDirPath(buf: []u8) ![]const u8 {
    const v = @import("testutil.zig").uniqueId();
    return std.fmt.bufPrint(buf, "/tmp/zqe-test-{x:0>16}", .{v});
}
fn removeTree(p: []const u8) void {
    @import("testutil.zig").rmTree(p);
}

test "max_depth rejects push when full" {
    const alloc = testing.allocator;
    var pb: [128]u8 = undefined;
    const dir = try tmpDirPath(&pb);
    defer removeTree(dir);

    var wal = try wal_mod.Wal.open(alloc, @import("testutil.zig").io(), .{ .dir_path = dir, .fsync_mode = .always, .fsync_batch_window_us = 0 });
    var eng = try engine_mod.Engine.open(alloc, wal);

    _ = try eng.createQueue("q", .{ .max_depth = 2 });
    _ = try eng.push(.{ .queue = "q", .payload = "a" });
    _ = try eng.push(.{ .queue = "q", .payload = "b" });
    try testing.expectError(error.QueueFull, eng.push(.{ .queue = "q", .payload = "c" }));

    // Drain one, push again
    const id = (try eng.claimNext("q", 1)).?;
    try eng.ack(id, 1);
    _ = try eng.push(.{ .queue = "q", .payload = "c" });

    // Drain remaining
    while (try eng.claimNext("q", 1)) |jid| try eng.ack(jid, 1);

    eng.close();
    wal.close();
}

test "payload too large rejected" {
    const alloc = testing.allocator;
    var pb: [128]u8 = undefined;
    const dir = try tmpDirPath(&pb);
    defer removeTree(dir);

    var wal = try wal_mod.Wal.open(alloc, @import("testutil.zig").io(), .{ .dir_path = dir, .fsync_mode = .always, .fsync_batch_window_us = 0 });
    var eng = try engine_mod.Engine.open(alloc, wal);

    _ = try eng.createQueue("q", .{ .max_payload_bytes = 16 });
    try testing.expectError(error.PayloadTooLarge, eng.push(.{ .queue = "q", .payload = "this is more than sixteen bytes" }));

    // 16 bytes exactly OK
    _ = try eng.push(.{ .queue = "q", .payload = "0123456789abcdef" });
    const id = (try eng.claimNext("q", 1)).?;
    try eng.ack(id, 1);

    eng.close();
    wal.close();
}

test "idempotency dedupes within TTL" {
    const alloc = testing.allocator;
    var pb: [128]u8 = undefined;
    const dir = try tmpDirPath(&pb);
    defer removeTree(dir);

    var wal = try wal_mod.Wal.open(alloc, @import("testutil.zig").io(), .{ .dir_path = dir, .fsync_mode = .always, .fsync_batch_window_us = 0 });
    var eng = try engine_mod.Engine.open(alloc, wal);

    _ = try eng.createQueue("q", .{ .idempotency_ttl_ms = 60_000 });

    const id1 = try eng.push(.{ .queue = "q", .payload = "x", .idempotency_key = "k1" });
    const id2 = try eng.push(.{ .queue = "q", .payload = "x", .idempotency_key = "k1" });
    try testing.expectEqual(id1, id2);

    // Different key → new job
    const id3 = try eng.push(.{ .queue = "q", .payload = "y", .idempotency_key = "k2" });
    try testing.expect(id3 != id1);

    const d = eng.queueDepth("q");
    try testing.expectEqual(@as(usize, 2), d.total);

    while (try eng.claimNext("q", 1)) |jid| try eng.ack(jid, 1);

    eng.close();
    wal.close();
}

test "token bucket allows burst then throttles" {
    var b = queue_mod.TokenBucket.init(10, 3, 0); // 10/s, burst 3, t=0
    try testing.expect(b.allow(0));
    try testing.expect(b.allow(0));
    try testing.expect(b.allow(0));
    try testing.expect(!b.allow(0)); // burst exhausted at t=0

    // After 100ms → 1 token refilled (10/s * 0.1s)
    try testing.expect(b.allow(100));
    try testing.expect(!b.allow(100));

    // After full second from t=0, burst back to 3
    try testing.expect(b.allow(1000));
}

test "QueueDraining mapped to error" {
    const alloc = testing.allocator;
    var pb: [128]u8 = undefined;
    const dir = try tmpDirPath(&pb);
    defer removeTree(dir);

    var wal = try wal_mod.Wal.open(alloc, @import("testutil.zig").io(), .{ .dir_path = dir, .fsync_mode = .always, .fsync_batch_window_us = 0 });
    var eng = try engine_mod.Engine.open(alloc, wal);

    _ = try eng.push(.{ .queue = "q", .payload = "x" });
    try eng.drainQueue("q");
    try testing.expectError(error.QueueDraining, eng.push(.{ .queue = "q", .payload = "y" }));
    const id = (try eng.claimNext("q", 1)).?;
    try eng.ack(id, 1);

    eng.close();
    wal.close();
}
