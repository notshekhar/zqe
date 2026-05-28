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

test "dlq: max attempts → DLQ" {
    const alloc = testing.allocator;
    var path_buf: [128]u8 = undefined;
    const dir = try tmpDirPath(&path_buf);
    defer removeTree(dir);

    var wal = try wal_mod.Wal.open(alloc, @import("testutil.zig").io(), .{ .dir_path = dir, .fsync_mode = .always, .fsync_batch_window_us = 0 });
    var eng = try engine_mod.Engine.open(alloc, wal);

    const id = try eng.push(.{
        .queue = "q",
        .payload = "oops",
        .max_attempts = 2,
        .backoff_base = 1,
        .backoff_cap = 5,
    });

    // First attempt
    var cid = (try eng.claimNext("q", 1)).?;
    try testing.expectEqual(id, cid);
    try eng.fail(cid, 1, true, "boom");

    // promote (backoff = 1ms)
    @import("testutil.zig").sleepMs(15);
    _ = try eng.promoteReady("q");

    // Second attempt
    cid = (try eng.claimNext("q", 1)).?;
    try eng.fail(cid, 1, true, "boom2");

    // attempts now == max_attempts → DLQ
    const d = eng.queueDepth("q");
    try testing.expectEqual(@as(usize, 0), d.waiting);
    try testing.expectEqual(@as(usize, 0), d.delayed);
    try testing.expectEqual(@as(usize, 0), d.active);
    try testing.expectEqual(@as(usize, 1), d.dlq);

    const entry = eng.dlqGet("q", 0).?;
    try testing.expectEqual(id, entry.job_id);
    try testing.expectEqualStrings("oops", entry.payload);
    try testing.expectEqualStrings("boom2", entry.reason);
    try testing.expectEqual(@as(u16, 2), entry.attempts);

    eng.close();
    wal.close();
}

test "dlq: nack retry=false routes immediately" {
    const alloc = testing.allocator;
    var path_buf: [128]u8 = undefined;
    const dir = try tmpDirPath(&path_buf);
    defer removeTree(dir);

    var wal = try wal_mod.Wal.open(alloc, @import("testutil.zig").io(), .{ .dir_path = dir, .fsync_mode = .always, .fsync_batch_window_us = 0 });
    var eng = try engine_mod.Engine.open(alloc, wal);

    _ = try eng.push(.{ .queue = "q", .payload = "x", .max_attempts = 10 });
    const cid = (try eng.claimNext("q", 1)).?;
    try eng.fail(cid, 1, false, "poison"); // retry=false → DLQ even with attempts left

    try testing.expectEqual(@as(usize, 1), eng.dlqCount("q"));
    const e = eng.dlqGet("q", 0).?;
    try testing.expectEqualStrings("poison", e.reason);

    eng.close();
    wal.close();
}

test "dlq: ring overflow evicts oldest" {
    const alloc = testing.allocator;
    const queue_mod = @import("queue.zig");

    // Build a 3-cap ring directly (avoid pushing 10k jobs in test)
    var ring = try queue_mod.DlqRing.init(alloc, 3);
    defer ring.deinit();

    const e = struct {
        fn make(a: std.mem.Allocator, id: u64, msg: []const u8) !queue_mod.DlqEntry {
            return .{
                .job_id = id,
                .payload = try a.dupe(u8, msg),
                .attempts = 1,
                .failed_at = 0,
                .reason = try a.dupe(u8, "r"),
            };
        }
    };

    ring.push(try e.make(alloc, 1, "a"));
    ring.push(try e.make(alloc, 2, "b"));
    ring.push(try e.make(alloc, 3, "c"));
    try testing.expectEqual(@as(usize, 3), ring.count());

    ring.push(try e.make(alloc, 4, "d")); // evicts id=1
    try testing.expectEqual(@as(usize, 3), ring.count());
    try testing.expectEqual(@as(u64, 2), ring.get(0).?.job_id);
    try testing.expectEqual(@as(u64, 3), ring.get(1).?.job_id);
    try testing.expectEqual(@as(u64, 4), ring.get(2).?.job_id);
}

test "dlq: lease-expiry route" {
    const alloc = testing.allocator;
    var path_buf: [128]u8 = undefined;
    const dir = try tmpDirPath(&path_buf);
    defer removeTree(dir);

    var wal = try wal_mod.Wal.open(alloc, @import("testutil.zig").io(), .{ .dir_path = dir, .fsync_mode = .always, .fsync_batch_window_us = 0 });
    var eng = try engine_mod.Engine.open(alloc, wal);

    _ = try eng.push(.{
        .queue = "q",
        .payload = "x",
        .max_attempts = 1, // first lease expiry counts as attempt → DLQ
        .lease_ms = 10,
    });
    _ = (try eng.claimNext("q", 1)).?;
    @import("testutil.zig").sleepMs(30);
    _ = try eng.reclaimExpired("q");

    try testing.expectEqual(@as(usize, 1), eng.dlqCount("q"));
    const entry = eng.dlqGet("q", 0).?;
    try testing.expectEqualStrings("lease_expired", entry.reason);

    eng.close();
    wal.close();
}
