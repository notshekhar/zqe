const std = @import("std");
const clock = @import("clock.zig");

// Shared test helpers for the Zig 0.16 Io world: a process-wide Io, unique temp
// dir names (std.crypto.random was removed), tree removal and sleeps via Io.

var threaded: std.Io.Threaded = undefined;
var ready = false;

pub fn io() std.Io {
    if (!ready) {
        threaded = std.Io.Threaded.init(std.heap.page_allocator, .{});
        ready = true;
    }
    return threaded.io();
}

var seq: std.atomic.Value(u64) = .init(0);

pub fn uniqueId() u64 {
    const base: u64 = @intCast(clock.monotonicMs());
    return base *% 1_000_000 +% seq.fetchAdd(1, .monotonic);
}

pub fn uniqueDir(buf: []u8) ![]const u8 {
    return std.fmt.bufPrint(buf, "/tmp/zqe-test-{x:0>16}", .{uniqueId()});
}

pub fn rmTree(path: []const u8) void {
    std.Io.Dir.cwd().deleteTree(io(), path) catch {};
}

pub fn sleepMs(ms: u64) void {
    io().sleep(.{ .nanoseconds = @as(i96, @intCast(ms)) * std.time.ns_per_ms }, .awake) catch {};
}
