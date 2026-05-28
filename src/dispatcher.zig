const std = @import("std");
const log = @import("log.zig");
const codec = @import("codec.zig");
const frame_mod = @import("frame.zig");
const protocol = @import("protocol.zig");
const job_mod = @import("job.zig");
const queue_mod = @import("queue.zig");

const Engine = @import("engine.zig").Engine;
const Queue = queue_mod.Queue;
const ConsumerHandle = queue_mod.ConsumerHandle;
const JobId = job_mod.JobId;

/// Dispatcher: pushes jobs to subscribed consumers. Single thread. Event-driven.
/// Engine "kicks" a queue when work or capacity may have changed; dispatcher
/// runs tryDispatch on each kicked queue.
pub const Dispatcher = struct {
    alloc: std.mem.Allocator,
    engine: *Engine,
    pending: std.StringHashMap(void), // set of queue names needing work
    mu: std.Io.Mutex = .init,
    cv: std.Io.Condition = .init,
    thread: ?std.Thread = null,
    shutdown: std.atomic.Value(bool) = .init(false),

    pub fn start(alloc: std.mem.Allocator, engine: *Engine) !*Dispatcher {
        const self = try alloc.create(Dispatcher);
        self.* = .{
            .alloc = alloc,
            .engine = engine,
            .pending = std.StringHashMap(void).init(alloc),
        };
        self.thread = try std.Thread.spawn(.{}, loop, .{self});
        return self;
    }

    pub fn stop(self: *Dispatcher) void {
        const io = self.engine.wal.io;
        self.shutdown.store(true, .release);
        self.mu.lockUncancelable(io);
        self.cv.signal(io);
        self.mu.unlock(io);
        if (self.thread) |t| t.join();
        self.pending.deinit();
        self.alloc.destroy(self);
    }

    pub fn kick(self: *Dispatcher, queue_name: []const u8) void {
        const io = self.engine.wal.io;
        self.mu.lockUncancelable(io);
        defer self.mu.unlock(io);
        // Caller's storage lifetime: queue_name slice must outlive entry. We use
        // the Queue's own .name slice as the key (stable).
        _ = self.pending.put(queue_name, {}) catch return;
        self.cv.signal(io);
    }

    fn loop(self: *Dispatcher) void {
        const io = self.engine.wal.io;
        var batch: std.ArrayList([]const u8) = .empty;
        defer batch.deinit(self.alloc);
        while (true) {
            self.mu.lockUncancelable(io);
            while (self.pending.count() == 0 and !self.shutdown.load(.acquire)) {
                self.cv.waitUncancelable(io, &self.mu);
            }
            if (self.shutdown.load(.acquire) and self.pending.count() == 0) {
                self.mu.unlock(io);
                return;
            }
            // Drain
            batch.clearRetainingCapacity();
            var it = self.pending.keyIterator();
            while (it.next()) |k| batch.append(self.alloc, k.*) catch {};
            self.pending.clearRetainingCapacity();
            self.mu.unlock(io);

            for (batch.items) |qname| {
                self.tryDispatch(qname) catch |e| {
                    log.warn("dispatch {s} error: {s}", .{ qname, @errorName(e) });
                };
            }
        }
    }

    fn tryDispatch(self: *Dispatcher, queue_name: []const u8) !void {
        const q = self.engine.queues.get(queue_name) orelse return;
        if (q.paused) return;
        // draining still dispatches existing work; only push is blocked

        // Bound iterations per call to keep fair across queues
        var iters: u32 = 0;
        const cap: u32 = 64;

        while (iters < cap) : (iters += 1) {
            // Rate limiter check
            if (q.cfg.rate_per_sec > 0) {
                if (!q.bucket.allow(@import("clock.zig").nowMs())) {
                    // re-kick later
                    self.kick(q.name);
                    return;
                }
            }
            // Step 1: pick a consumer with capacity (under engine lock so subscribers list stable)
            self.engine.global_mu.lockUncancelable(self.engine.wal.io);
            const subs = q.subscribers.items;
            if (subs.len == 0) {
                self.engine.global_mu.unlock(self.engine.wal.io);
                return;
            }

            var picked: ?*ConsumerHandle = null;
            var i: usize = 0;
            while (i < subs.len) : (i += 1) {
                const idx = (q.rr_cursor + i) % subs.len;
                const h = subs[idx];
                if (h.canTake()) {
                    picked = h;
                    q.rr_cursor = (idx + 1) % subs.len;
                    break;
                }
            }
            if (picked == null) {
                self.engine.global_mu.unlock(self.engine.wal.io);
                return;
            }
            const handle = picked.?;
            // Optimistically reserve a slot before releasing lock
            _ = handle.in_flight.fetchAdd(1, .acq_rel);
            self.engine.global_mu.unlock(self.engine.wal.io);

            // Step 2: claim next job
            const job_id_opt = self.engine.claimNext(queue_name, handle.conn_id) catch |e| {
                _ = handle.in_flight.fetchSub(1, .acq_rel);
                return e;
            };
            if (job_id_opt == null) {
                _ = handle.in_flight.fetchSub(1, .acq_rel);
                return; // no work
            }
            const job_id = job_id_opt.?;

            // Step 3: build DELIVER frame
            const job = self.engine.jobs.get(job_id) orelse {
                _ = handle.in_flight.fetchSub(1, .acq_rel);
                continue;
            };

            var bw = codec.Writer.init(self.alloc);
            defer bw.deinit();
            try bw.begin();
            try bw.putU64(.job_id, job_id);
            try bw.putString(.queue, job.queue);
            try bw.putBytes(.payload, job.payload);
            try bw.putU16(.attempt, job.attempts);
            try bw.putU16(.max_attempts, job.max_attempts);
            try bw.putU32(.lease_ms, job.lease_ms);
            try bw.putI64(.enqueued_at, job.enqueued_at);

            // Step 4: encode + send under conn's write context
            var frame_buf: std.ArrayList(u8) = .empty;
            defer frame_buf.deinit(self.alloc);
            try writeFrameToBuf(&frame_buf, self.alloc, .deliver, 0, bw.finish());

            handle.send_fn(handle.ctx, frame_buf.items) catch |e| {
                log.warn("deliver to conn {d} failed: {s}", .{ handle.conn_id, @errorName(e) });
                _ = handle.in_flight.fetchSub(1, .acq_rel);
                // Reclaim immediately — conn is likely dead
                self.engine.reclaimJob(job_id) catch {};
                return;
            };
        }
        if (iters == cap) {
            // More work left — re-kick
            self.kick(q.name);
        }
    }
};

fn writeFrameToBuf(
    out: *std.ArrayList(u8),
    alloc: std.mem.Allocator,
    op: protocol.Opcode,
    corr_id: u64,
    body: []const u8,
) !void {
    var hdr: [frame_mod.header_size]u8 = undefined;
    frame_mod.encodeHeader(&hdr, .{
        .opcode = op,
        .corr_id = corr_id,
        .body = body,
    });
    try out.appendSlice(alloc, &hdr);
    try out.appendSlice(alloc, body);
    var h: @import("crc.zig").Hasher = .{};
    h.update(&hdr);
    h.update(body);
    var trailer: [4]u8 = undefined;
    std.mem.writeInt(u32, &trailer, h.final(), .little);
    try out.appendSlice(alloc, &trailer);
}
