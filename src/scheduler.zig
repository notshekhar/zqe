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
    mu: std.Thread.Mutex = .{},
    cv: std.Thread.Condition = .{},
    shutdown: std.atomic.Value(bool) = .init(false),

    pub fn start(alloc: std.mem.Allocator, engine: *Engine, tick_ms: u32) !*Scheduler {
        const self = try alloc.create(Scheduler);
        self.* = .{ .alloc = alloc, .engine = engine, .tick_ms = tick_ms };
        self.thread = try std.Thread.spawn(.{}, loop, .{self});
        return self;
    }

    pub fn stop(self: *Scheduler) void {
        self.shutdown.store(true, .release);
        self.mu.lock();
        self.cv.signal();
        self.mu.unlock();
        if (self.thread) |t| t.join();
        self.alloc.destroy(self);
    }

    fn loop(self: *Scheduler) void {
        while (true) {
            self.mu.lock();
            const timeout_ns: u64 = @as(u64, self.tick_ms) * std.time.ns_per_ms;
            self.cv.timedWait(&self.mu, timeout_ns) catch {};
            self.mu.unlock();

            if (self.shutdown.load(.acquire)) return;

            self.runOnce();
        }
    }

    /// One scan pass. Public for tests.
    pub fn runOnce(self: *Scheduler) void {
        // Collect queue names so we don't hold global_mu during inner calls
        var names: std.ArrayList([]const u8) = .empty;
        defer names.deinit(self.alloc);

        self.engine.global_mu.lock();
        var it = self.engine.queues.valueIterator();
        while (it.next()) |qp| {
            names.append(self.alloc, qp.*.name) catch {};
        }
        self.engine.global_mu.unlock();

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
