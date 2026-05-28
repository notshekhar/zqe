const std = @import("std");
const wal_mod = @import("wal/wal.zig");
const engine_mod = @import("engine.zig");
const clock = @import("clock.zig");
const log = @import("log.zig");

const Args = struct {
    op: []const u8 = "push",
    n: u32 = 100_000,
    payload_size: u32 = 64,
    sync_mode: wal_mod.Options.FsyncMode = .interval,
    threads: u32 = 1,
    dir: []const u8 = "/tmp/zqe-bench",
};

pub fn main(init: std.process.Init) !void {
    log.setLevel(.warn); // quiet
    const alloc = init.gpa;
    const io = init.io;

    var args = Args{};
    var it = try std.process.Args.Iterator.initAllocator(init.minimal.args, alloc);
    defer it.deinit();
    _ = it.next();
    while (it.next()) |a| {
        if (std.mem.startsWith(u8, a, "--op=")) args.op = a[5..];
        if (std.mem.startsWith(u8, a, "--n=")) args.n = try std.fmt.parseInt(u32, a[4..], 10);
        if (std.mem.startsWith(u8, a, "--payload=")) args.payload_size = try std.fmt.parseInt(u32, a[10..], 10);
        if (std.mem.startsWith(u8, a, "--threads=")) args.threads = try std.fmt.parseInt(u32, a[10..], 10);
        if (std.mem.startsWith(u8, a, "--sync=")) {
            const s = a[7..];
            if (std.mem.eql(u8, s, "always")) args.sync_mode = .always;
            if (std.mem.eql(u8, s, "interval")) args.sync_mode = .interval;
            if (std.mem.eql(u8, s, "none")) args.sync_mode = .none;
        }
        if (std.mem.startsWith(u8, a, "--dir=")) args.dir = a[6..];
    }

    std.Io.Dir.cwd().deleteTree(io, args.dir) catch {};

    var wal = try wal_mod.Wal.open(alloc, io, .{
        .dir_path = args.dir,
        .fsync_mode = args.sync_mode,
        .fsync_batch_window_us = 500,
    });
    defer wal.close();

    var eng = try engine_mod.Engine.open(alloc, wal);
    defer eng.close();

    const payload = try alloc.alloc(u8, args.payload_size);
    defer alloc.free(payload);
    @memset(payload, 'x');

    std.debug.print("zqe bench op={s} n={d} payload={d}B sync={t} threads={d}\n", .{
        args.op, args.n, args.payload_size, args.sync_mode, args.threads,
    });

    if (std.mem.eql(u8, args.op, "push")) {
        try benchPush(alloc, eng, &args, payload);
    } else if (std.mem.eql(u8, args.op, "pushack")) {
        try benchPushAck(alloc, eng, &args, payload);
    } else {
        std.debug.print("unknown op '{s}'. try: push, pushack\n", .{args.op});
        return;
    }

    std.Io.Dir.cwd().deleteTree(io, args.dir) catch {};
}

const Worker = struct {
    eng: *engine_mod.Engine,
    payload: []const u8,
    count: u32,
    latencies_ns: []i64,
    done: std.atomic.Value(bool) = .init(false),

    fn run(self: *Worker) void {
        var i: u32 = 0;
        while (i < self.count) : (i += 1) {
            const t0 = clock.nowNs();
            _ = self.eng.push(.{ .queue = "bench", .payload = self.payload }) catch unreachable;
            const t1 = clock.nowNs();
            self.latencies_ns[i] = @intCast(t1 - t0);
        }
        self.done.store(true, .release);
    }
};

fn benchPush(alloc: std.mem.Allocator, eng: *engine_mod.Engine, args: *const Args, payload: []const u8) !void {
    const per_thread = args.n / args.threads;

    const workers = try alloc.alloc(Worker, args.threads);
    defer alloc.free(workers);
    const threads = try alloc.alloc(std.Thread, args.threads);
    defer alloc.free(threads);

    const all_lat = try alloc.alloc(i64, args.threads * per_thread);
    defer alloc.free(all_lat);

    const start = clock.nowNs();
    for (workers, 0..) |*w, i| {
        w.* = .{
            .eng = eng,
            .payload = payload,
            .count = per_thread,
            .latencies_ns = all_lat[i * per_thread .. (i + 1) * per_thread],
        };
        threads[i] = try std.Thread.spawn(.{}, Worker.run, .{w});
    }
    for (threads) |t| t.join();
    const end = clock.nowNs();

    reportLatency("push", all_lat, end - start);
}

fn benchPushAck(alloc: std.mem.Allocator, eng: *engine_mod.Engine, args: *const Args, payload: []const u8) !void {
    var lat = try alloc.alloc(i64, args.n);
    defer alloc.free(lat);

    const start = clock.nowNs();
    var i: u32 = 0;
    while (i < args.n) : (i += 1) {
        const t0 = clock.nowNs();
        const id = try eng.push(.{ .queue = "bench", .payload = payload });
        _ = (try eng.claimNext("bench", 1)).?;
        try eng.ack(id, 1);
        const t1 = clock.nowNs();
        lat[i] = @intCast(t1 - t0);
    }
    const end = clock.nowNs();
    reportLatency("pushack", lat, end - start);
}

fn reportLatency(label: []const u8, lat: []i64, total_ns: i128) void {
    std.mem.sort(i64, lat, {}, std.sort.asc(i64));
    const n: usize = lat.len;
    const p50 = lat[(n * 50) / 100];
    const p99 = lat[(n * 99) / 100];
    const p999 = lat[@min(n - 1, (n * 999) / 1000)];
    const max = lat[n - 1];

    const total_s: f64 = @as(f64, @floatFromInt(total_ns)) / 1e9;
    const ops_per_sec: f64 = @as(f64, @floatFromInt(n)) / total_s;

    std.debug.print(
        \\[{s}] n={d} elapsed={d:.3}s ops/sec={d:.0}
        \\  p50={d}ns ({d:.1}us)
        \\  p99={d}ns ({d:.1}us)
        \\  p99.9={d}ns ({d:.1}us)
        \\  max={d}ns ({d:.1}us)
        \\
    , .{
        label, n, total_s, ops_per_sec,
        p50, @as(f64, @floatFromInt(p50)) / 1000.0,
        p99, @as(f64, @floatFromInt(p99)) / 1000.0,
        p999, @as(f64, @floatFromInt(p999)) / 1000.0,
        max, @as(f64, @floatFromInt(max)) / 1000.0,
    });
}
