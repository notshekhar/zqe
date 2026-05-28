const std = @import("std");
const wal_mod = @import("wal/wal.zig");
const record = @import("wal/record.zig");
const codec = @import("codec.zig");
const job_mod = @import("job.zig");
const queue_mod = @import("queue.zig");
const clock = @import("clock.zig");
const log = @import("log.zig");
const manifest_mod = @import("manifest.zig");
const snapshot_mod = @import("snapshot.zig");
const consumer_mod = @import("consumer.zig");

pub const ConsumerHandle = consumer_mod.ConsumerHandle;

const Job = job_mod.Job;
const JobId = job_mod.JobId;
const ConnId = job_mod.ConnId;
const State = job_mod.State;
const BackoffType = job_mod.BackoffType;
const ActiveLease = job_mod.ActiveLease;
const Queue = queue_mod.Queue;
const Tag = codec.Tag;

pub const PushOpts = struct {
    queue: []const u8,
    payload: []const u8,
    priority: i32 = 0,
    delay_ms: u32 = 0,
    max_attempts: u16 = 3,
    backoff_base: u32 = 1000,
    backoff_cap: u32 = 300_000,
    backoff_type: BackoffType = .exponential,
    lease_ms: u32 = 30_000,
    partition_key: ?[]const u8 = null,
    idempotency_key: ?[]const u8 = null,
    ttl_ms: u32 = 0,
};

pub const EngineError = error{
    QueueNotFound,
    JobNotFound,
    NotOwner,
    LeaseExpired,
    DuplicateIdempotency,
    QueueDraining,
    QueueFull,
    PayloadTooLarge,
} || std.mem.Allocator.Error || error{Truncated};

pub const PushResult = struct {
    job_id: JobId,
    duplicate: bool = false,
};

pub const KickFn = *const fn (ctx: *anyopaque, queue_name: []const u8) void;

pub const Engine = struct {
    alloc: std.mem.Allocator,
    wal: *wal_mod.Wal,
    jobs: std.AutoHashMap(JobId, *Job),
    queues: std.StringHashMap(*Queue),
    next_id: std.atomic.Value(u64),
    next_seq: std.atomic.Value(u64),
    global_mu: std.Io.Mutex = .init,
    kick_ctx: ?*anyopaque = null,
    kick_fn: ?KickFn = null,

    pub fn open(alloc: std.mem.Allocator, wal: *wal_mod.Wal) !*Engine {
        const self = try alloc.create(Engine);
        self.* = .{
            .alloc = alloc,
            .wal = wal,
            .jobs = std.AutoHashMap(JobId, *Job).init(alloc),
            .queues = std.StringHashMap(*Queue).init(alloc),
            .next_id = .init(1),
            .next_seq = .init(1),
        };
        try self.recover();
        return self;
    }

    pub fn close(self: *Engine) void {
        // Free all jobs
        var jit = self.jobs.valueIterator();
        while (jit.next()) |jp| {
            const j = jp.*;
            j.deinit();
            self.alloc.destroy(j);
        }
        self.jobs.deinit();

        // Free all queues
        var qit = self.queues.valueIterator();
        while (qit.next()) |qp| qp.*.deinit();
        self.queues.deinit();
        self.alloc.destroy(self);
    }

    fn getOrCreateQueue(self: *Engine, name: []const u8) !*Queue {
        if (self.queues.get(name)) |q| return q;
        const q = try Queue.init(self.alloc, name);
        try self.queues.put(q.name, q);
        return q;
    }

    pub fn setKick(self: *Engine, ctx: *anyopaque, kf: KickFn) void {
        self.kick_ctx = ctx;
        self.kick_fn = kf;
    }

    fn kickQueue(self: *Engine, queue_name: []const u8) void {
        if (self.kick_fn) |kf| kf(self.kick_ctx.?, queue_name);
    }

    /// Add a subscriber to a queue. Owner of handle keeps responsibility for
    /// freeing it after `unsubscribe` (engine never frees).
    pub fn subscribe(self: *Engine, queue_name: []const u8, handle: *ConsumerHandle) !void {
        self.global_mu.lockUncancelable(self.wal.io);
        defer self.global_mu.unlock(self.wal.io);
        const q = try self.getOrCreateQueue(queue_name);
        try q.addSubscriber(handle);
        self.kickQueue(q.name);
    }

    /// Remove a subscriber. Returns the handle (caller frees).
    pub fn unsubscribe(self: *Engine, queue_name: []const u8, conn_id: ConnId) ?*ConsumerHandle {
        self.global_mu.lockUncancelable(self.wal.io);
        defer self.global_mu.unlock(self.wal.io);
        const q = self.queues.get(queue_name) orelse return null;
        return q.removeSubscriberByConn(conn_id);
    }

    /// Reclaim a single active job (e.g., delivery failed). Re-queues it.
    pub fn reclaimJob(self: *Engine, job_id: JobId) !void {
        self.global_mu.lockUncancelable(self.wal.io);
        defer self.global_mu.unlock(self.wal.io);
        const job = self.jobs.get(job_id) orelse return;
        const q = self.queues.get(job.queue) orelse return;
        _ = q.active.remove(job_id);
        var w = codec.Writer.init(self.alloc);
        defer w.deinit();
        try w.begin();
        try w.putU64(.job_id, job_id);
        try w.putU16(.attempt, job.attempts);
        try w.putI64(.retry_at, clock.nowMs());
        try w.putString(.error_msg, "deliver_failed");
        _ = try self.wal.append(.fail, w.finish());
        if (job.priority != 0) {
            job.state = .priority;
            try q.priority.push(self.alloc, job);
        } else {
            job.state = .waiting;
            try q.indexWaiting(job);
        }
        self.kickQueue(q.name);
    }

    /// Reclaim all active leases owned by a conn (e.g., disconnect).
    pub fn reclaimConn(self: *Engine, conn_id: ConnId) !void {
        self.global_mu.lockUncancelable(self.wal.io);
        defer self.global_mu.unlock(self.wal.io);
        var qit = self.queues.valueIterator();
        while (qit.next()) |qp| {
            const q = qp.*;
            var to_requeue: std.ArrayList(JobId) = .empty;
            defer to_requeue.deinit(self.alloc);
            var ait = q.active.iterator();
            while (ait.next()) |entry| {
                if (entry.value_ptr.conn_id == conn_id) try to_requeue.append(self.alloc, entry.key_ptr.*);
            }
            for (to_requeue.items) |jid| {
                const job = self.jobs.get(jid) orelse continue;
                _ = q.active.remove(jid);
                var w = codec.Writer.init(self.alloc);
                defer w.deinit();
                try w.begin();
                try w.putU64(.job_id, jid);
                try w.putU16(.attempt, job.attempts);
                try w.putI64(.retry_at, clock.nowMs());
                try w.putString(.error_msg, "conn_lost");
                _ = try self.wal.append(.fail, w.finish());
                if (job.priority != 0) {
                    job.state = .priority;
                    try q.priority.push(self.alloc, job);
                } else {
                    job.state = .waiting;
                    try q.indexWaiting(job);
                }
            }
            // Also drop any subscribers for this conn
            while (q.removeSubscriberByConn(conn_id)) |_| {}
            if (to_requeue.items.len > 0) self.kickQueue(q.name);
        }
    }

    /// Create a queue with custom config. Idempotent on existing queues (no overwrite).
    pub fn createQueue(self: *Engine, name: []const u8, cfg: queue_mod.QueueConfig) !*Queue {
        self.global_mu.lockUncancelable(self.wal.io);
        defer self.global_mu.unlock(self.wal.io);
        if (self.queues.get(name)) |q| return q;
        const q = try Queue.initWithConfig(self.alloc, name, cfg);
        try self.queues.put(q.name, q);
        return q;
    }

    /// Push a new job. Writes WAL, then applies to memory. Honors queue limits.
    pub fn push(self: *Engine, opts: PushOpts) !JobId {
        // Pre-flight checks under lock
        self.global_mu.lockUncancelable(self.wal.io);
        const existing_q = self.queues.get(opts.queue);
        if (existing_q) |q| {
            if (q.draining) {
                self.global_mu.unlock(self.wal.io);
                return error.QueueDraining;
            }
            if (q.cfg.max_payload_bytes > 0 and opts.payload.len > q.cfg.max_payload_bytes) {
                self.global_mu.unlock(self.wal.io);
                return error.PayloadTooLarge;
            }
            if (q.cfg.max_depth > 0 and q.pendingDepth() >= q.cfg.max_depth) {
                self.global_mu.unlock(self.wal.io);
                return error.QueueFull;
            }
            // Idempotency: dedupe within TTL
            if (opts.idempotency_key) |key| {
                purgeExpiredIdempo(q);
                if (q.idempo.get(key)) |entry| {
                    self.global_mu.unlock(self.wal.io);
                    return entry.job_id;
                }
            }
        }
        self.global_mu.unlock(self.wal.io);

        const id = self.next_id.fetchAdd(1, .monotonic);
        const seq = self.next_seq.fetchAdd(1, .monotonic);
        const ts = clock.nowMs();

        // Build WAL body
        var w = codec.Writer.init(self.alloc);
        defer w.deinit();
        try w.begin();
        try w.putU64(.job_id, id);
        try w.putString(.queue, opts.queue);
        try w.putBytes(.payload, opts.payload);
        try w.putI32(.priority, opts.priority);
        try w.putU32(.delay_ms, opts.delay_ms);
        try w.putU16(.max_attempts, opts.max_attempts);
        try w.putU32(.backoff_base, opts.backoff_base);
        try w.putU32(.backoff_cap, opts.backoff_cap);
        try w.putU8(.backoff_type, @intFromEnum(opts.backoff_type));
        try w.putU32(.lease_ms, opts.lease_ms);
        try w.putU32(.ttl_ms, opts.ttl_ms);
        try w.putU64(.seq, seq);
        try w.putI64(.enqueued_at, ts);
        if (opts.partition_key) |k| try w.putString(.partition_key, k);
        if (opts.idempotency_key) |k| try w.putString(.idempotency_key, k);

        const lsn = try self.wal.append(.push, w.finish());

        try self.applyPush(lsn, w.finish(), ts);

        // Record idempotency key (under lock — getQueue is already created in applyPush)
        if (opts.idempotency_key) |key| {
            self.global_mu.lockUncancelable(self.wal.io);
            defer self.global_mu.unlock(self.wal.io);
            if (self.queues.get(opts.queue)) |q| {
                const dup = self.alloc.dupe(u8, key) catch null;
                if (dup) |k| {
                    q.idempo.put(k, .{ .job_id = id, .inserted_at = ts }) catch self.alloc.free(k);
                }
            }
        }

        self.kickQueue(opts.queue);
        return id;
    }

    fn purgeExpiredIdempo(q: *Queue) void {
        if (q.cfg.idempotency_ttl_ms == 0) return;
        const cutoff = clock.nowMs() - @as(i64, @intCast(q.cfg.idempotency_ttl_ms));
        var to_drop: std.ArrayList([]const u8) = .empty;
        defer to_drop.deinit(q.alloc);
        var it = q.idempo.iterator();
        while (it.next()) |e| {
            if (e.value_ptr.inserted_at < cutoff) {
                to_drop.append(q.alloc, e.key_ptr.*) catch return;
            }
        }
        for (to_drop.items) |k| {
            _ = q.idempo.remove(k);
            q.alloc.free(k);
        }
    }

    /// Claim a waiting/priority job for a consumer. Used by dispatcher.
    /// Returns the job ID claimed, or null if no work available.
    pub fn claimNext(self: *Engine, queue_name: []const u8, conn_id: ConnId) !?JobId {
        const q = self.queues.get(queue_name) orelse return error.QueueNotFound;
        self.global_mu.lockUncancelable(self.wal.io);
        defer self.global_mu.unlock(self.wal.io);

        // Priority heap first
        var j: ?*Job = null;
        if (q.priority.pop()) |top| {
            j = top;
        } else if (q.popWaiting()) |waiting_j| {
            j = waiting_j;
        }
        const job = j orelse return null;

        const now = clock.nowMs();
        const lease_ms_i: i64 = @intCast(job.lease_ms);
        const expires_at = now + lease_ms_i;

        var w = codec.Writer.init(self.alloc);
        defer w.deinit();
        try w.begin();
        try w.putU64(.job_id, job.id);
        try w.putU64(.conn_id, conn_id);
        try w.putI64(.expires_at, expires_at);

        _ = try self.wal.append(.claim, w.finish());

        job.state = .active;
        try q.active.put(job.id, .{
            .job_id = job.id,
            .conn_id = conn_id,
            .expires_at = expires_at,
            .attempts = job.attempts,
        });
        return job.id;
    }

    pub fn ack(self: *Engine, job_id: JobId, conn_id: ConnId) !void {
        self.global_mu.lockUncancelable(self.wal.io);
        defer self.global_mu.unlock(self.wal.io);

        const job = self.jobs.get(job_id) orelse return error.JobNotFound;
        const q = self.queues.get(job.queue) orelse return error.QueueNotFound;
        const lease = q.active.get(job_id) orelse return error.JobNotFound;
        if (lease.conn_id != conn_id) return error.NotOwner;

        var w = codec.Writer.init(self.alloc);
        defer w.deinit();
        try w.begin();
        try w.putU64(.job_id, job_id);

        _ = try self.wal.append(.ack, w.finish());

        _ = q.active.remove(job_id);
        _ = self.jobs.remove(job_id);
        job.deinit();
        self.alloc.destroy(job);

        for (q.subscribers.items) |h| {
            if (h.conn_id == conn_id) {
                _ = h.in_flight.fetchSub(1, .acq_rel);
                break;
            }
        }
        self.kickQueue(q.name);
    }

    /// Fail a job. If retry=true and attempts < max → re-queue as delayed with backoff.
    /// Else move to DLQ (final).
    pub fn fail(self: *Engine, job_id: JobId, conn_id: ConnId, retry: bool, err_msg: []const u8) !void {
        self.global_mu.lockUncancelable(self.wal.io);
        defer self.global_mu.unlock(self.wal.io);

        const job = self.jobs.get(job_id) orelse return error.JobNotFound;
        const q = self.queues.get(job.queue) orelse return error.QueueNotFound;
        const lease = q.active.get(job_id) orelse return error.JobNotFound;
        if (lease.conn_id != conn_id) return error.NotOwner;

        job.attempts += 1;

        var retry_at: ?i64 = null;
        if (retry and job.attempts < job.max_attempts) {
            retry_at = clock.nowMs() + job_mod.computeBackoff(job);
        }

        var w = codec.Writer.init(self.alloc);
        defer w.deinit();
        try w.begin();
        try w.putU64(.job_id, job_id);
        try w.putU16(.attempt, job.attempts);
        if (retry_at) |ra| try w.putI64(.retry_at, ra);
        try w.putString(.error_msg, err_msg);

        _ = try self.wal.append(.fail, w.finish());

        _ = q.active.remove(job_id);

        if (retry_at) |ra| {
            job.state = .delayed;
            job.process_at = ra;
            try q.delayed.push(self.alloc, job);
        } else {
            try self.moveToDlqLocked(q, job, err_msg);
        }

        for (q.subscribers.items) |h| {
            if (h.conn_id == conn_id) {
                _ = h.in_flight.fetchSub(1, .acq_rel);
                break;
            }
        }
        self.kickQueue(q.name);
    }

    /// Move a job from in-mem to the queue's DLQ ring. Frees the Job.
    /// Caller must hold global_mu and have already removed the job from active.
    fn moveToDlqLocked(self: *Engine, q: *Queue, job: *Job, reason: []const u8) !void {
        const payload_dup = try self.alloc.dupe(u8, job.payload);
        errdefer self.alloc.free(payload_dup);
        const reason_dup = try self.alloc.dupe(u8, reason);
        errdefer self.alloc.free(reason_dup);
        q.dlq.push(.{
            .job_id = job.id,
            .payload = payload_dup,
            .attempts = job.attempts,
            .failed_at = clock.nowMs(),
            .reason = reason_dup,
        });
        _ = self.jobs.remove(job.id);
        job.deinit();
        self.alloc.destroy(job);
    }

    /// Promote any delayed jobs whose process_at ≤ now to ready (waiting or priority).
    pub fn promoteReady(self: *Engine, queue_name: []const u8) !usize {
        const q = self.queues.get(queue_name) orelse return error.QueueNotFound;
        self.global_mu.lockUncancelable(self.wal.io);
        defer self.global_mu.unlock(self.wal.io);
        return try self.promoteReadyLocked(q);
    }

    fn promoteReadyLocked(self: *Engine, q: *Queue) !usize {
        const now = clock.nowMs();
        var n: usize = 0;
        while (q.delayed.peek()) |top| {
            if (top.process_at > now) break;
            const j = q.delayed.pop().?;

            var w = codec.Writer.init(self.alloc);
            defer w.deinit();
            try w.begin();
            try w.putU64(.job_id, j.id);
            _ = try self.wal.append(.promote, w.finish());

            if (j.priority != 0) {
                j.state = .priority;
                try q.priority.push(self.alloc, j);
            } else {
                j.state = .waiting;
                try q.indexWaiting(j);
            }
            n += 1;
        }
        if (n > 0) self.kickQueue(q.name);
        return n;
    }

    pub fn extend(self: *Engine, job_id: JobId, conn_id: ConnId, additional_ms: u32) !i64 {
        self.global_mu.lockUncancelable(self.wal.io);
        defer self.global_mu.unlock(self.wal.io);

        const q_name = (self.jobs.get(job_id) orelse return error.JobNotFound).queue;
        const q = self.queues.get(q_name) orelse return error.QueueNotFound;
        var lease = q.active.get(job_id) orelse return error.JobNotFound;
        if (lease.conn_id != conn_id) return error.NotOwner;
        if (lease.expires_at < clock.nowMs()) return error.LeaseExpired;

        const add: i64 = @intCast(additional_ms);
        lease.expires_at += add;

        var w = codec.Writer.init(self.alloc);
        defer w.deinit();
        try w.begin();
        try w.putU64(.job_id, job_id);
        try w.putI64(.expires_at, lease.expires_at);
        _ = try self.wal.append(.extend, w.finish());

        try q.active.put(job_id, lease);
        return lease.expires_at;
    }

    /// Reclaim any active leases whose expiry passed. Returns count reclaimed.
    pub fn reclaimExpired(self: *Engine, queue_name: []const u8) !usize {
        const q = self.queues.get(queue_name) orelse return error.QueueNotFound;
        self.global_mu.lockUncancelable(self.wal.io);
        defer self.global_mu.unlock(self.wal.io);

        const now = clock.nowMs();
        var expired = std.ArrayList(JobId).empty;
        defer expired.deinit(self.alloc);
        var it = q.active.iterator();
        while (it.next()) |e| {
            if (e.value_ptr.expires_at <= now) try expired.append(self.alloc, e.key_ptr.*);
        }

        for (expired.items) |jid| {
            const job = self.jobs.get(jid) orelse continue;
            const lease = q.active.get(jid) orelse continue;
            job.attempts += 1;

            var retry_at: ?i64 = null;
            if (job.attempts < job.max_attempts) {
                retry_at = now + job_mod.computeBackoff(job);
            }

            var w = codec.Writer.init(self.alloc);
            defer w.deinit();
            try w.begin();
            try w.putU64(.job_id, jid);
            try w.putU16(.attempt, job.attempts);
            if (retry_at) |ra| try w.putI64(.retry_at, ra);
            try w.putString(.error_msg, "lease_expired");
            _ = try self.wal.append(.fail, w.finish());

            _ = q.active.remove(jid);
            // Decrement in_flight for the original conn
            for (q.subscribers.items) |h| {
                if (h.conn_id == lease.conn_id) {
                    _ = h.in_flight.fetchSub(1, .acq_rel);
                    break;
                }
            }
            if (retry_at) |ra| {
                job.state = .delayed;
                job.process_at = ra;
                try q.delayed.push(self.alloc, job);
            } else {
                try self.moveToDlqLocked(q, job, "lease_expired");
            }
        }
        if (expired.items.len > 0) self.kickQueue(q.name);
        return expired.items.len;
    }

    // ── Apply functions: shared between live ops and replay ──────────────────

    fn applyPush(self: *Engine, lsn: u64, body: []const u8, ts: i64) !void {
        var r = try codec.Reader.init(body);

        var id: JobId = 0;
        var queue_name: []const u8 = "";
        var payload: []const u8 = "";
        var priority: i32 = 0;
        var delay_ms: u32 = 0;
        var max_attempts: u16 = 3;
        var backoff_base: u32 = 1000;
        var backoff_cap: u32 = 300_000;
        var backoff_type: BackoffType = .exponential;
        var lease_ms: u32 = 30_000;
        var ttl_ms: u32 = 0;
        var seq: u64 = 0;
        var enqueued_at: i64 = ts;
        var partition_key: ?[]const u8 = null;
        var idempotency_key: ?[]const u8 = null;

        while (try r.next()) |f| {
            switch (Tag.fromU8(f.tag) orelse continue) {
                .job_id => id = try codec.readU64(f.value),
                .queue => queue_name = f.value,
                .payload => payload = f.value,
                .priority => priority = try codec.readI32(f.value),
                .delay_ms => delay_ms = try codec.readU32(f.value),
                .max_attempts => max_attempts = try codec.readU16(f.value),
                .backoff_base => backoff_base = try codec.readU32(f.value),
                .backoff_cap => backoff_cap = try codec.readU32(f.value),
                .backoff_type => backoff_type = @enumFromInt(try codec.readU8(f.value)),
                .lease_ms => lease_ms = try codec.readU32(f.value),
                .ttl_ms => ttl_ms = try codec.readU32(f.value),
                .seq => seq = try codec.readU64(f.value),
                .enqueued_at => enqueued_at = try codec.readI64(f.value),
                .partition_key => partition_key = f.value,
                .idempotency_key => idempotency_key = f.value,
                else => {},
            }
        }

        if (self.jobs.contains(id)) return; // replay safety

        const job_arena = std.heap.ArenaAllocator.init(self.alloc);
        const job = try self.alloc.create(Job);
        job.* = .{
            .id = id,
            .queue = undefined,
            .payload = undefined,
            .state = if (delay_ms > 0) .delayed else if (priority != 0) .priority else .waiting,
            .priority = priority,
            .process_at = if (delay_ms > 0) enqueued_at + @as(i64, @intCast(delay_ms)) else 0,
            .seq = seq,
            .attempts = 0,
            .max_attempts = max_attempts,
            .backoff_base = backoff_base,
            .backoff_cap = backoff_cap,
            .backoff_type = backoff_type,
            .lease_ms = lease_ms,
            .partition_key = null,
            .idempotency_key = null,
            .ttl_ms = ttl_ms,
            .created_lsn = lsn,
            .enqueued_at = enqueued_at,
            .arena = job_arena,
        };
        const aa = job.arena.allocator();
        job.queue = try aa.dupe(u8, queue_name);
        job.payload = try aa.dupe(u8, payload);
        if (partition_key) |k| job.partition_key = try aa.dupe(u8, k);
        if (idempotency_key) |k| job.idempotency_key = try aa.dupe(u8, k);

        try self.jobs.put(id, job);
        const q = try self.getOrCreateQueue(job.queue);
        switch (job.state) {
            .waiting => try q.indexWaiting(job),
            .priority => try q.priority.push(self.alloc, job),
            .delayed => try q.delayed.push(self.alloc, job),
            else => {},
        }

        // bump next_id / next_seq monotonically
        while (true) {
            const cur = self.next_id.load(.monotonic);
            if (cur > id) break;
            if (self.next_id.cmpxchgWeak(cur, id + 1, .monotonic, .monotonic) == null) break;
        }
        while (true) {
            const cur = self.next_seq.load(.monotonic);
            if (cur > seq) break;
            if (self.next_seq.cmpxchgWeak(cur, seq + 1, .monotonic, .monotonic) == null) break;
        }
    }

    fn removeFromPriority(self: *Engine, q: *Queue, id: JobId) !void {
        var rebuild: queue_mod.PriorityHeap = .empty;
        while (q.priority.pop()) |x| {
            if (x.id == id) continue;
            try rebuild.push(self.alloc, x);
        }
        q.priority.deinit(self.alloc);
        q.priority = rebuild;
    }

    fn removeFromDelayed(self: *Engine, q: *Queue, id: JobId) !void {
        var rebuild: queue_mod.DelayedHeap = .empty;
        while (q.delayed.pop()) |x| {
            if (x.id == id) continue;
            try rebuild.push(self.alloc, x);
        }
        q.delayed.deinit(self.alloc);
        q.delayed = rebuild;
    }

    fn applyClaim(self: *Engine, body: []const u8) !void {
        var r = try codec.Reader.init(body);
        var id: JobId = 0;
        var conn_id: ConnId = 0;
        var expires_at: i64 = 0;
        while (try r.next()) |f| {
            switch (Tag.fromU8(f.tag) orelse continue) {
                .job_id => id = try codec.readU64(f.value),
                .conn_id => conn_id = try codec.readU64(f.value),
                .expires_at => expires_at = try codec.readI64(f.value),
                else => {},
            }
        }
        const job = self.jobs.get(id) orelse return;
        const q = self.queues.get(job.queue) orelse return;
        if (q.removeWaiting(id)) |_| {}
        switch (job.state) {
            .priority => try self.removeFromPriority(q, id),
            .delayed => try self.removeFromDelayed(q, id),
            else => {},
        }
        job.state = .active;
        try q.active.put(id, .{
            .job_id = id,
            .conn_id = conn_id,
            .expires_at = expires_at,
            .attempts = job.attempts,
        });
    }

    fn applyAck(self: *Engine, body: []const u8) !void {
        var r = try codec.Reader.init(body);
        var id: JobId = 0;
        while (try r.next()) |f| {
            if ((Tag.fromU8(f.tag) orelse continue) == .job_id) id = try codec.readU64(f.value);
        }
        const job = self.jobs.get(id) orelse return;
        const q = self.queues.get(job.queue) orelse return;
        _ = q.active.remove(id);
        // Defensive: drop dangling refs if ack arrives without preceding claim
        // during replay (or for any non-active state).
        switch (job.state) {
            .priority => try self.removeFromPriority(q, id),
            .delayed => try self.removeFromDelayed(q, id),
            .waiting => {
                if (q.removeWaiting(id)) |_| {}
            },
            else => {},
        }
        _ = self.jobs.remove(id);
        job.deinit();
        self.alloc.destroy(job);
    }

    fn applyFail(self: *Engine, body: []const u8) !void {
        var r = try codec.Reader.init(body);
        var id: JobId = 0;
        var attempt: u16 = 0;
        var retry_at: ?i64 = null;
        while (try r.next()) |f| {
            switch (Tag.fromU8(f.tag) orelse continue) {
                .job_id => id = try codec.readU64(f.value),
                .attempt => attempt = try codec.readU16(f.value),
                .retry_at => retry_at = try codec.readI64(f.value),
                else => {},
            }
        }
        const job = self.jobs.get(id) orelse return;
        const q = self.queues.get(job.queue) orelse return;
        job.attempts = attempt;
        _ = q.active.remove(id);
        // Defensive: ensure no stale refs in ready heaps (replay safety if
        // fail arrived without matching claim).
        switch (job.state) {
            .priority => try self.removeFromPriority(q, id),
            .delayed => try self.removeFromDelayed(q, id),
            .waiting => {
                if (q.removeWaiting(id)) |_| {}
            },
            else => {},
        }
        if (retry_at) |ra| {
            job.state = .delayed;
            job.process_at = ra;
            try q.delayed.push(self.alloc, job);
        } else {
            job.state = .failed;
        }
    }

    fn applyPromote(self: *Engine, body: []const u8) !void {
        var r = try codec.Reader.init(body);
        var id: JobId = 0;
        while (try r.next()) |f| {
            if ((Tag.fromU8(f.tag) orelse continue) == .job_id) id = try codec.readU64(f.value);
        }
        const job = self.jobs.get(id) orelse return;
        const q = self.queues.get(job.queue) orelse return;
        try self.removeFromDelayed(q, id);

        if (job.priority != 0) {
            job.state = .priority;
            try q.priority.push(self.alloc, job);
        } else {
            job.state = .waiting;
            try q.indexWaiting(job);
        }
    }

    fn applyExtend(self: *Engine, body: []const u8) !void {
        var r = try codec.Reader.init(body);
        var id: JobId = 0;
        var expires_at: i64 = 0;
        while (try r.next()) |f| {
            switch (Tag.fromU8(f.tag) orelse continue) {
                .job_id => id = try codec.readU64(f.value),
                .expires_at => expires_at = try codec.readI64(f.value),
                else => {},
            }
        }
        const job = self.jobs.get(id) orelse return;
        const q = self.queues.get(job.queue) orelse return;
        if (q.active.getPtr(id)) |lease| lease.expires_at = expires_at;
    }

    // ── Recovery ──────────────────────────────────────────────────────────────

    fn recover(self: *Engine) !void {
        var snapshot_lsn: u64 = 0;

        // 1. Try to load snapshot via manifest
        if (manifest_mod.read(self.alloc, self.wal.io, self.wal.dir)) |m| {
            defer self.alloc.free(m.snap_name);
            snapshot_lsn = m.snapshot_lsn;
            try self.loadSnapshot(m.snap_name);
            log.info("engine loaded snapshot @lsn={d}", .{snapshot_lsn});
        } else |e| switch (e) {
            error.NotFound => {},
            else => {
                log.warn("manifest read failed: {s}; falling back to WAL-only", .{@errorName(e)});
            },
        }

        // 2. Replay WAL records with lsn > snapshot_lsn
        var segs = try @import("wal/segment.zig").listSegments(self.alloc, self.wal.io, self.wal.dir);
        defer segs.deinit(self.alloc);

        var applied: usize = 0;
        for (segs.items) |num| {
            var it = try wal_mod.Iterator.openSegment(self.alloc, self.wal.io, self.wal.dir, num);
            defer it.close();
            while (try it.next()) |item| {
                if (item.lsn <= snapshot_lsn) continue;
                try self.applyOne(item.lsn, item.typ, item.ts_ms, item.body);
                applied += 1;
            }
        }
        if (applied > 0) log.info("engine replayed {d} wal records", .{applied});

        // 3. Reclaim all active leases (consumers gone after restart)
        var qit = self.queues.valueIterator();
        while (qit.next()) |qp| {
            const q = qp.*;
            var ait = q.active.iterator();
            var to_requeue: std.ArrayList(u64) = .empty;
            defer to_requeue.deinit(self.alloc);
            while (ait.next()) |entry| try to_requeue.append(self.alloc, entry.key_ptr.*);
            for (to_requeue.items) |jid| {
                const j = self.jobs.get(jid) orelse continue;
                _ = q.active.remove(jid);
                // re-index to original ready state
                if (j.priority != 0) {
                    j.state = .priority;
                    try q.priority.push(self.alloc, j);
                } else {
                    j.state = .waiting;
                    try q.indexWaiting(j);
                }
            }
        }
    }

    fn loadSnapshot(self: *Engine, name: []const u8) !void {
        var r = try snapshot_mod.Reader.open(self.alloc, self.wal.io, self.wal.dir, name);
        defer r.close();

        while (try r.next()) |body| {
            try self.applySnapshotJob(body);
        }
    }

    fn applySnapshotJob(self: *Engine, body: []const u8) !void {
        var r = try codec.Reader.init(body);
        var id: JobId = 0;
        var queue_name: []const u8 = "";
        var payload: []const u8 = "";
        var priority: i32 = 0;
        var max_attempts: u16 = 3;
        var attempts: u16 = 0;
        var backoff_base: u32 = 1000;
        var backoff_cap: u32 = 300_000;
        var backoff_type: BackoffType = .exponential;
        var lease_ms: u32 = 30_000;
        var ttl_ms: u32 = 0;
        var seq: u64 = 0;
        var enqueued_at: i64 = clock.nowMs();
        var process_at: i64 = 0;
        var state: State = .waiting;
        var created_lsn: u64 = 0;
        var partition_key: ?[]const u8 = null;
        var idempotency_key: ?[]const u8 = null;

        while (try r.next()) |f| {
            switch (codec.Tag.fromU8(f.tag) orelse continue) {
                .job_id => id = try codec.readU64(f.value),
                .queue => queue_name = f.value,
                .payload => payload = f.value,
                .priority => priority = try codec.readI32(f.value),
                .max_attempts => max_attempts = try codec.readU16(f.value),
                .attempt => attempts = try codec.readU16(f.value),
                .backoff_base => backoff_base = try codec.readU32(f.value),
                .backoff_cap => backoff_cap = try codec.readU32(f.value),
                .backoff_type => backoff_type = @enumFromInt(try codec.readU8(f.value)),
                .lease_ms => lease_ms = try codec.readU32(f.value),
                .ttl_ms => ttl_ms = try codec.readU32(f.value),
                .seq => seq = try codec.readU64(f.value),
                .enqueued_at => enqueued_at = try codec.readI64(f.value),
                .process_at => process_at = try codec.readI64(f.value),
                .state_u8 => state = @enumFromInt(try codec.readU8(f.value)),
                .created_lsn => created_lsn = try codec.readU64(f.value),
                .partition_key => partition_key = f.value,
                .idempotency_key => idempotency_key = f.value,
                else => {},
            }
        }

        if (self.jobs.contains(id)) return;

        const job_arena = std.heap.ArenaAllocator.init(self.alloc);
        const job = try self.alloc.create(Job);
        job.* = .{
            .id = id,
            .queue = undefined,
            .payload = undefined,
            .state = state,
            .priority = priority,
            .process_at = process_at,
            .seq = seq,
            .attempts = attempts,
            .max_attempts = max_attempts,
            .backoff_base = backoff_base,
            .backoff_cap = backoff_cap,
            .backoff_type = backoff_type,
            .lease_ms = lease_ms,
            .partition_key = null,
            .idempotency_key = null,
            .ttl_ms = ttl_ms,
            .created_lsn = created_lsn,
            .enqueued_at = enqueued_at,
            .arena = job_arena,
        };
        const aa = job.arena.allocator();
        job.queue = try aa.dupe(u8, queue_name);
        job.payload = try aa.dupe(u8, payload);
        if (partition_key) |k| job.partition_key = try aa.dupe(u8, k);
        if (idempotency_key) |k| job.idempotency_key = try aa.dupe(u8, k);

        try self.jobs.put(id, job);
        const q = try self.getOrCreateQueue(job.queue);
        switch (state) {
            .waiting => try q.indexWaiting(job),
            .priority => try q.priority.push(self.alloc, job),
            .delayed => try q.delayed.push(self.alloc, job),
            .active => try q.indexWaiting(job), // reclaim on boot
            .failed => {},
        }

        while (true) {
            const cur = self.next_id.load(.monotonic);
            if (cur > id) break;
            if (self.next_id.cmpxchgWeak(cur, id + 1, .monotonic, .monotonic) == null) break;
        }
        while (true) {
            const cur = self.next_seq.load(.monotonic);
            if (cur > seq) break;
            if (self.next_seq.cmpxchgWeak(cur, seq + 1, .monotonic, .monotonic) == null) break;
        }
    }

    /// Take a snapshot of current state. Atomic:
    /// 1. WAL SNAP_BEGIN with cutoff lsn
    /// 2. Write snap file under lock (point-in-time consistent)
    /// 3. fsync + rename to final name
    /// 4. Update manifest atomically
    /// 5. WAL SNAP_END
    /// 6. Truncate WAL segments wholly ≤ snapshot_lsn
    pub fn snapshot(self: *Engine) !u64 {
        // Brief WAL marker (advisory)
        var w = codec.Writer.init(self.alloc);
        defer w.deinit();
        try w.begin();
        const cutoff = self.wal.pendingLsn();
        try w.putU64(.job_id, cutoff);
        _ = try self.wal.append(.snap_begin, w.finish());

        self.global_mu.lockUncancelable(self.wal.io);
        // Pick snapshot_lsn = latest committed at this moment
        const snap_lsn = self.wal.committedLsn();

        var name_buf: [64]u8 = undefined;
        const tmp_name = try std.fmt.bufPrint(&name_buf, "snap-{d:0>16}.tmp", .{snap_lsn});

        var sw = try snapshot_mod.Writer.create(self.alloc, self.wal.io, self.wal.dir, tmp_name, snap_lsn);
        errdefer sw.deinit();

        var jit = self.jobs.valueIterator();
        while (jit.next()) |jp| {
            const j = jp.*;
            try sw.writeJob(j);
        }
        try sw.finalize();
        sw.deinit();

        var final_buf: [64]u8 = undefined;
        const final_name = try std.fmt.bufPrint(&final_buf, "snap-{d:0>16}.bin", .{snap_lsn});

        // Re-derive tmp_name (separate buf since name_buf was used)
        var tmp_buf: [64]u8 = undefined;
        const tmp_final = try std.fmt.bufPrint(&tmp_buf, "snap-{d:0>16}.tmp", .{snap_lsn});
        try self.wal.dir.rename(tmp_final, self.wal.dir, final_name, self.wal.io);

        try manifest_mod.write(self.alloc, self.wal.io, self.wal.dir, .{
            .snapshot_lsn = snap_lsn,
            .created_at = clock.nowMs(),
            .snap_name = final_name,
        });
        self.global_mu.unlock(self.wal.io);

        // SNAP_END marker
        var w2 = codec.Writer.init(self.alloc);
        defer w2.deinit();
        try w2.begin();
        try w2.putU64(.job_id, snap_lsn);
        _ = try self.wal.append(.snap_end, w2.finish());

        // Truncate WAL segments fully covered
        _ = try self.wal.truncateBefore(snap_lsn);

        log.info("snapshot done @lsn={d}", .{snap_lsn});
        return snap_lsn;
    }

    fn applyOne(self: *Engine, lsn: u64, typ: record.Type, ts: i64, body: []const u8) !void {
        switch (typ) {
            .push => try self.applyPush(lsn, body, ts),
            .claim => try self.applyClaim(body),
            .ack => try self.applyAck(body),
            .fail => try self.applyFail(body),
            .promote => try self.applyPromote(body),
            .extend => try self.applyExtend(body),
            else => {},
        }
    }

    // ── Stats helpers ─────────────────────────────────────────────────────────

    pub fn pauseQueue(self: *Engine, name: []const u8) !void {
        self.global_mu.lockUncancelable(self.wal.io);
        defer self.global_mu.unlock(self.wal.io);
        const q = self.queues.get(name) orelse return error.QueueNotFound;
        q.paused = true;
        var w = codec.Writer.init(self.alloc);
        defer w.deinit();
        try w.begin();
        try w.putString(.queue, name);
        _ = try self.wal.append(.pause_q, w.finish());
        log.info("queue {s} paused", .{name});
    }

    pub fn resumeQueue(self: *Engine, name: []const u8) !void {
        self.global_mu.lockUncancelable(self.wal.io);
        defer self.global_mu.unlock(self.wal.io);
        const q = self.queues.get(name) orelse return error.QueueNotFound;
        q.paused = false;
        q.draining = false;
        var w = codec.Writer.init(self.alloc);
        defer w.deinit();
        try w.begin();
        try w.putString(.queue, name);
        _ = try self.wal.append(.resume_q, w.finish());
        self.kickQueue(q.name);
        log.info("queue {s} resumed", .{name});
    }

    /// Drain: stop accepting PUSH, but keep dispatching until empty.
    pub fn drainQueue(self: *Engine, name: []const u8) !void {
        self.global_mu.lockUncancelable(self.wal.io);
        defer self.global_mu.unlock(self.wal.io);
        const q = self.queues.get(name) orelse return error.QueueNotFound;
        q.draining = true;
        log.info("queue {s} draining", .{name});
    }

    /// Purge waiting/delayed/priority (NOT active). Returns count removed.
    pub fn purgeQueue(self: *Engine, name: []const u8) !usize {
        self.global_mu.lockUncancelable(self.wal.io);
        defer self.global_mu.unlock(self.wal.io);
        const q = self.queues.get(name) orelse return error.QueueNotFound;

        var w = codec.Writer.init(self.alloc);
        defer w.deinit();
        try w.begin();
        try w.putString(.queue, name);
        _ = try self.wal.append(.purge, w.finish());

        var removed: usize = 0;
        // drain waiting
        while (q.popWaiting()) |job| {
            removed += 1;
            _ = self.jobs.remove(job.id);
            job.deinit();
            self.alloc.destroy(job);
        }
        // drain priority heap
        while (q.priority.pop()) |job| {
            removed += 1;
            _ = self.jobs.remove(job.id);
            job.deinit();
            self.alloc.destroy(job);
        }
        // drain delayed heap
        while (q.delayed.pop()) |job| {
            removed += 1;
            _ = self.jobs.remove(job.id);
            job.deinit();
            self.alloc.destroy(job);
        }
        log.info("queue {s} purged {d} jobs", .{ name, removed });
        return removed;
    }

    pub const QueueStats = struct {
        name: []const u8,
        paused: bool,
        draining: bool,
        waiting: usize,
        delayed: usize,
        priority_count: usize,
        active: usize,
        dlq: usize,
        subscribers: usize,
    };

    /// Caller must NOT hold global_mu. Returns snapshot of stats per queue.
    pub fn collectStats(self: *Engine, out: *std.ArrayList(QueueStats)) !void {
        self.global_mu.lockUncancelable(self.wal.io);
        defer self.global_mu.unlock(self.wal.io);
        var it = self.queues.valueIterator();
        while (it.next()) |qp| {
            const q = qp.*;
            try out.append(self.alloc, .{
                .name = q.name,
                .paused = q.paused,
                .draining = q.draining,
                .waiting = q.waiting.len,
                .delayed = q.delayed.items.len,
                .priority_count = q.priority.items.len,
                .active = q.active.count(),
                .dlq = q.dlq.count(),
                .subscribers = q.subscribers.items.len,
            });
        }
    }

    pub fn queueDepth(self: *Engine, name: []const u8) struct { waiting: usize, delayed: usize, priority: usize, active: usize, dlq: usize, total: usize } {
        const q = self.queues.get(name) orelse return .{ .waiting = 0, .delayed = 0, .priority = 0, .active = 0, .dlq = 0, .total = 0 };
        const w = q.waiting.len;
        const d = q.delayed.items.len;
        const p = q.priority.items.len;
        const a = q.active.count();
        const dl = q.dlq.count();
        return .{ .waiting = w, .delayed = d, .priority = p, .active = a, .dlq = dl, .total = w + d + p + a };
    }

    pub fn dlqCount(self: *Engine, name: []const u8) usize {
        const q = self.queues.get(name) orelse return 0;
        return q.dlq.count();
    }

    pub fn dlqGet(self: *Engine, name: []const u8, i: usize) ?queue_mod.DlqEntry {
        const q = self.queues.get(name) orelse return null;
        return q.dlq.get(i);
    }
};
