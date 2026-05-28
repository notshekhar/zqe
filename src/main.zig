const std = @import("std");
const log = @import("log.zig");
const config = @import("config.zig");
const wal_mod = @import("wal/wal.zig");
const engine_mod = @import("engine.zig");
const server_mod = @import("server.zig");

pub fn main() !void {
    log.setLevel(.info);
    log.info("zqe starting", .{});

    var gpa: std.heap.DebugAllocator(.{}) = .init;
    defer _ = gpa.deinit();
    const alloc = gpa.allocator();

    var threaded = std.Io.Threaded.init(alloc, .{});
    defer threaded.deinit();
    const io = threaded.io();

    var wal = try wal_mod.Wal.open(alloc, io, .{
        .dir_path = "data/wal",
        .fsync_mode = .always,
        .fsync_batch_window_us = 500,
    });
    defer wal.close();

    var eng = try engine_mod.Engine.open(alloc, wal);
    defer eng.close();

    var srv = try server_mod.Server.start(alloc, eng, .{
        .listen_addr = "127.0.0.1",
        .listen_port = 7777,
    });

    log.info("zqe ready", .{});

    // Wait for SIGINT/SIGTERM
    var mask: std.posix.sigset_t = std.mem.zeroes(std.posix.sigset_t);
    var sa = std.posix.Sigaction{
        .handler = .{ .handler = sigHandler },
        .mask = mask,
        .flags = 0,
    };
    _ = &mask;
    std.posix.sigaction(std.posix.SIG.INT, &sa, null);
    std.posix.sigaction(std.posix.SIG.TERM, &sa, null);

    while (!shutdown.load(.acquire)) {
        io.sleep(.{ .nanoseconds = 100 * std.time.ns_per_ms }, .awake) catch {};
    }

    log.info("shutting down", .{});
    srv.stop();
}

var shutdown: std.atomic.Value(bool) = .init(false);

fn sigHandler(_: std.posix.SIG) callconv(.c) void {
    shutdown.store(true, .release);
}
