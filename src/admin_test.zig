const std = @import("std");
const testing = std.testing;
const wal_mod = @import("wal/wal.zig");
const engine_mod = @import("engine.zig");
const server_mod = @import("server.zig");

fn tmpDirPath(buf: []u8) ![]const u8 {
    const v = @import("testutil.zig").uniqueId();
    return std.fmt.bufPrint(buf, "/tmp/zqe-test-{x:0>16}", .{v});
}
fn removeTree(p: []const u8) void {
    @import("testutil.zig").rmTree(p);
}

test "pause stops dispatch; resume kicks" {
    const alloc = testing.allocator;
    var pb: [128]u8 = undefined;
    const dir = try tmpDirPath(&pb);
    defer removeTree(dir);

    var wal = try wal_mod.Wal.open(alloc, @import("testutil.zig").io(), .{ .dir_path = dir, .fsync_mode = .always, .fsync_batch_window_us = 0 });
    var eng = try engine_mod.Engine.open(alloc, wal);

    _ = try eng.push(.{ .queue = "q", .payload = "x" });
    try eng.pauseQueue("q");

    // Dispatcher won't pop; manual claimNext still works for testing
    const d1 = eng.queueDepth("q");
    try testing.expectEqual(@as(usize, 1), d1.waiting);

    try eng.resumeQueue("q");
    if (try eng.claimNext("q", 1)) |id| try eng.ack(id, 1);

    eng.close();
    wal.close();
}

test "drain blocks push, dispatch continues" {
    const alloc = testing.allocator;
    var pb: [128]u8 = undefined;
    const dir = try tmpDirPath(&pb);
    defer removeTree(dir);

    var wal = try wal_mod.Wal.open(alloc, @import("testutil.zig").io(), .{ .dir_path = dir, .fsync_mode = .always, .fsync_batch_window_us = 0 });
    var eng = try engine_mod.Engine.open(alloc, wal);

    _ = try eng.push(.{ .queue = "q", .payload = "x" });
    try eng.drainQueue("q");

    // PUSH now rejected
    try testing.expectError(error.QueueDraining, eng.push(.{ .queue = "q", .payload = "y" }));

    // Existing job still claimable
    const id = (try eng.claimNext("q", 1)).?;
    try eng.ack(id, 1);

    try eng.resumeQueue("q"); // clears drain
    _ = try eng.push(.{ .queue = "q", .payload = "ok" });
    const id2 = (try eng.claimNext("q", 1)).?;
    try eng.ack(id2, 1);

    eng.close();
    wal.close();
}

test "purge removes ready + delayed + priority, leaves active" {
    const alloc = testing.allocator;
    var pb: [128]u8 = undefined;
    const dir = try tmpDirPath(&pb);
    defer removeTree(dir);

    var wal = try wal_mod.Wal.open(alloc, @import("testutil.zig").io(), .{ .dir_path = dir, .fsync_mode = .always, .fsync_batch_window_us = 0 });
    var eng = try engine_mod.Engine.open(alloc, wal);

    _ = try eng.push(.{ .queue = "q", .payload = "a" });
    _ = try eng.push(.{ .queue = "q", .payload = "b", .priority = 1 });
    _ = try eng.push(.{ .queue = "q", .payload = "c", .delay_ms = 10_000 });
    const active_id = (try eng.claimNext("q", 1)).?; // pops priority "b"

    const n = try eng.purgeQueue("q");
    try testing.expectEqual(@as(usize, 2), n); // a + c

    const d = eng.queueDepth("q");
    try testing.expectEqual(@as(usize, 1), d.active);
    try testing.expectEqual(@as(usize, 0), d.waiting);
    try testing.expectEqual(@as(usize, 0), d.delayed);

    try eng.ack(active_id, 1);
    eng.close();
    wal.close();
}

test "metrics endpoint returns prometheus text" {
    const alloc = testing.allocator;
    var pb: [128]u8 = undefined;
    const dir = try tmpDirPath(&pb);
    defer removeTree(dir);

    var wal = try wal_mod.Wal.open(alloc, @import("testutil.zig").io(), .{ .dir_path = dir, .fsync_mode = .always, .fsync_batch_window_us = 0 });
    var eng = try engine_mod.Engine.open(alloc, wal);
    _ = try eng.push(.{ .queue = "q1", .payload = "x" });
    _ = try eng.push(.{ .queue = "q2", .payload = "y", .priority = 1 });

    var srv = try server_mod.Server.start(alloc, eng, .{
        .listen_port = 0,
        .enable_metrics = true,
        .metrics_port = 0,
    });
    defer srv.stop();
    defer eng.close();
    defer wal.close();

    const mport = srv.boundMetricsPort();
    try testing.expect(mport > 0);

    const io = @import("testutil.zig").io();
    const addr = try std.Io.net.IpAddress.parse("127.0.0.1", mport);
    var stream = try addr.connect(io, .{ .mode = .stream });
    defer stream.close(io);

    var wbuf: [1024]u8 = undefined;
    var sw = stream.writer(io, &wbuf);
    try sw.interface.writeAll("GET /metrics HTTP/1.1\r\nHost: x\r\n\r\n");
    try sw.interface.flush();

    var rbuf: [8192]u8 = undefined;
    var sr = stream.reader(io, &rbuf);
    var buf: [8192]u8 = undefined;
    var total: usize = 0;
    while (total < buf.len) {
        const n = sr.interface.readSliceShort(buf[total..]) catch break;
        if (n == 0) break;
        total += n;
        if (std.mem.indexOf(u8, buf[0..total], "\r\n\r\n")) |hdr_end| {
            // wait a tick to flush body
            if (total > hdr_end + 100) break;
        }
    }
    const body = buf[0..total];
    try testing.expect(std.mem.indexOf(u8, body, "HTTP/1.1 200 OK") != null);
    try testing.expect(std.mem.indexOf(u8, body, "zqe_queue_depth") != null);
    try testing.expect(std.mem.indexOf(u8, body, "queue=\"q1\"") != null);
    try testing.expect(std.mem.indexOf(u8, body, "queue=\"q2\"") != null);
}
