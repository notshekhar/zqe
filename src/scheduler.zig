const std = @import("std");
const log = @import("log.zig");
const Engine = @import("engine.zig").Engine;

/// Background scheduler. Every `tick_ms`:
///   - promotes delayed jobs whose process_at ≤ now
///   - reclaims active leases whose expires_at ≤ now (counts as attempt)
///
/// v1: dumb periodic tick. Smarter (sleep-until-next-deadline) deferred.
pub const Scheduler = struct {
    alloc: std.mem.Allocator,
    engine: *Engine,
    tick_ms: u32,
    thread: ?std.Thread = null,
    // Zig 0.16 dropped Condition.timedWait; use an Event for periodic-with-early-wake.
    wake: std.Io.Event = .unset,
    shutdown: std.atomic.Value(bool) = .init(false),

    pub fn start(alloc: std.mem.Allocator, engine: *Engine, tick_ms: u32) !*Scheduler {
        const self = try alloc.create(Scheduler);
        self.* = .{ .alloc = alloc, .engine = engine, .tick_ms = tick_ms };
        self.thread = try std.Thread.spawn(.{}, loop, .{self});
        return self;
    }

    pub fn stop(self: *Scheduler) void {
        self.shutdown.store(true, .release);
        self.wake.set(self.engine.wal.io);
        if (self.thread) |t| t.join();
        self.alloc.destroy(self);
    }

    fn loop(self: *Scheduler) void {
        const io = self.engine.wal.io;
        while (true) {
            self.wake.waitTimeout(io, .{ .duration = .{
                .raw = .{ .nanoseconds = @as(i96, self.tick_ms) * std.time.ns_per_ms },
                .clock = .awake,
            } }) catch {};

            if (self.shutdown.load(.acquire)) return;

            self.runOnce();
        }
    }

    /// One scan pass. Public for tests.
    pub fn runOnce(self: *Scheduler) void {
        // Collect queue names so we don't hold global_mu during inner calls
        var names: std.ArrayList([]const u8) = .empty;
        defer names.deinit(self.alloc);

        self.engine.global_mu.lockUncancelable(self.engine.wal.io);
        var it = self.engine.queues.valueIterator();
        while (it.next()) |qp| {
            names.append(self.alloc, qp.*.name) catch {};
        }
        self.engine.global_mu.unlock(self.engine.wal.io);

        for (names.items) |qname| {
            _ = self.engine.promoteReady(qname) catch |e| {
                log.warn("scheduler promote {s}: {s}", .{ qname, @errorName(e) });
            };
            _ = self.engine.reclaimExpired(qname) catch |e| {
                log.warn("scheduler reclaim {s}: {s}", .{ qname, @errorName(e) });
            };
        }
    }
};
