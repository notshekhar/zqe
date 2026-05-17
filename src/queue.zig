const std = @import("std");
const job_mod = @import("job.zig");
const consumer_mod = @import("consumer.zig");
const Job = job_mod.Job;
const JobId = job_mod.JobId;
const ActiveLease = job_mod.ActiveLease;
pub const ConsumerHandle = consumer_mod.ConsumerHandle;

/// Min-heap order for delayed: earliest process_at first.
fn cmpDelayed(_: void, a: *Job, b: *Job) std.math.Order {
    if (a.process_at < b.process_at) return .lt;
    if (a.process_at > b.process_at) return .gt;
    if (a.seq < b.seq) return .lt;
    if (a.seq > b.seq) return .gt;
    return .eq;
}

/// Priority heap order: highest priority (lowest value) first, then FIFO seq.
fn cmpPriority(_: void, a: *Job, b: *Job) std.math.Order {
    if (a.priority < b.priority) return .lt;
    if (a.priority > b.priority) return .gt;
    if (a.seq < b.seq) return .lt;
    if (a.seq > b.seq) return .gt;
    return .eq;
}

pub const DelayedHeap = std.PriorityQueue(*Job, void, cmpDelayed);
pub const PriorityHeap = std.PriorityQueue(*Job, void, cmpPriority);

pub const DlqEntry = struct {
    job_id: JobId,
    payload: []u8, // owned
    attempts: u16,
    failed_at: i64,
    reason: []u8, // owned
};

pub const DlqRing = struct {
    alloc: std.mem.Allocator,
    items: []DlqEntry,
    head: usize = 0, // oldest
    len: usize = 0,
    cap: usize,

    pub fn init(alloc: std.mem.Allocator, cap: usize) !DlqRing {
        const items = try alloc.alloc(DlqEntry, cap);
        return .{ .alloc = alloc, .items = items, .cap = cap };
    }

    pub fn deinit(self: *DlqRing) void {
        var i: usize = 0;
        while (i < self.len) : (i += 1) {
            const idx = (self.head + i) % self.cap;
            self.alloc.free(self.items[idx].payload);
            self.alloc.free(self.items[idx].reason);
        }
        self.alloc.free(self.items);
    }

    /// Push entry. Evicts oldest if at cap.
    pub fn push(self: *DlqRing, e: DlqEntry) void {
        if (self.len == self.cap) {
            // evict oldest
            const old = self.items[self.head];
            self.alloc.free(old.payload);
            self.alloc.free(old.reason);
            self.head = (self.head + 1) % self.cap;
            self.len -= 1;
        }
        const idx = (self.head + self.len) % self.cap;
        self.items[idx] = e;
        self.len += 1;
    }

    pub fn count(self: *const DlqRing) usize {
        return self.len;
    }

    pub fn get(self: *const DlqRing, i: usize) ?DlqEntry {
        if (i >= self.len) return null;
        const idx = (self.head + i) % self.cap;
        return self.items[idx];
    }
};

pub const default_dlq_cap: usize = 10_000;

pub const QueueConfig = struct {
    max_depth: u32 = 0, // 0 = unlimited
    rate_per_sec: u32 = 0, // 0 = unlimited
    rate_burst: u32 = 0,
    max_payload_bytes: u32 = 1 * 1024 * 1024, // 1 MB
    idempotency_ttl_ms: u32 = 5 * 60 * 1000,
    dlq_cap: u32 = 10_000,
};

/// Token bucket rate limiter (millisecond resolution).
pub const TokenBucket = struct {
    rate_per_sec: u32,
    burst: u32,
    tokens: f64,
    last_refill_ms: i64,

    pub fn init(rate_per_sec: u32, burst: u32, now_ms: i64) TokenBucket {
        return .{
            .rate_per_sec = rate_per_sec,
            .burst = burst,
            .tokens = @floatFromInt(burst),
            .last_refill_ms = now_ms,
        };
    }

    pub fn allow(self: *TokenBucket, now_ms: i64) bool {
        if (self.rate_per_sec == 0) return true;
        const elapsed_ms = now_ms - self.last_refill_ms;
        if (elapsed_ms > 0) {
            const add: f64 = @as(f64, @floatFromInt(self.rate_per_sec)) * @as(f64, @floatFromInt(elapsed_ms)) / 1000.0;
            self.tokens = @min(@as(f64, @floatFromInt(self.burst)), self.tokens + add);
            self.last_refill_ms = now_ms;
        }
        if (self.tokens >= 1.0) {
            self.tokens -= 1.0;
            return true;
        }
        return false;
    }
};

pub const IdempotencyEntry = struct {
    job_id: JobId,
    inserted_at: i64,
};

/// Intrusive doubly-linked list node owned by Queue's waiting list.
pub const WaitNode = struct {
    prev: ?*WaitNode = null,
    next: ?*WaitNode = null,
    job: *Job,
};

pub const WaitList = struct {
    head: ?*WaitNode = null,
    tail: ?*WaitNode = null,
    len: usize = 0,

    pub fn pushBack(self: *WaitList, n: *WaitNode) void {
        n.prev = self.tail;
        n.next = null;
        if (self.tail) |t| t.next = n else self.head = n;
        self.tail = n;
        self.len += 1;
    }

    pub fn popFront(self: *WaitList) ?*WaitNode {
        const h = self.head orelse return null;
        self.head = h.next;
        if (self.head) |new_h| new_h.prev = null else self.tail = null;
        h.next = null;
        h.prev = null;
        self.len -= 1;
        return h;
    }

    pub fn remove(self: *WaitList, n: *WaitNode) void {
        if (n.prev) |p| p.next = n.next else self.head = n.next;
        if (n.next) |nx| nx.prev = n.prev else self.tail = n.prev;
        n.prev = null;
        n.next = null;
        self.len -= 1;
    }
};

pub const Queue = struct {
    alloc: std.mem.Allocator,
    name: []u8,
    waiting: WaitList = .{},
    /// Map JobId → WaitNode so we can remove out-of-order (rare, but for purge / cancel).
    wait_nodes: std.AutoHashMap(JobId, *WaitNode),
    delayed: DelayedHeap,
    priority: PriorityHeap,
    active: std.AutoHashMap(JobId, ActiveLease),
    subscribers: std.ArrayList(*ConsumerHandle) = .empty,
    rr_cursor: usize = 0,
    paused: bool = false,
    draining: bool = false,
    mu: std.Thread.Mutex = .{},
    dlq: DlqRing,
    cfg: QueueConfig = .{},
    bucket: TokenBucket = .{ .rate_per_sec = 0, .burst = 0, .tokens = 0, .last_refill_ms = 0 },
    /// Map idempotency_key (owned by queue alloc) → entry.
    idempo: std.StringHashMap(IdempotencyEntry),

    pub fn init(alloc: std.mem.Allocator, name: []const u8) !*Queue {
        return initWithConfig(alloc, name, .{});
    }

    pub fn initWithConfig(alloc: std.mem.Allocator, name: []const u8, cfg: QueueConfig) !*Queue {
        const self = try alloc.create(Queue);
        const owned_name = try alloc.dupe(u8, name);
        self.* = .{
            .alloc = alloc,
            .name = owned_name,
            .wait_nodes = std.AutoHashMap(JobId, *WaitNode).init(alloc),
            .delayed = DelayedHeap.init(alloc, {}),
            .priority = PriorityHeap.init(alloc, {}),
            .active = std.AutoHashMap(JobId, ActiveLease).init(alloc),
            .dlq = try DlqRing.init(alloc, @intCast(if (cfg.dlq_cap == 0) default_dlq_cap else cfg.dlq_cap)),
            .cfg = cfg,
            .bucket = TokenBucket.init(cfg.rate_per_sec, cfg.rate_burst, std.time.milliTimestamp()),
            .idempo = std.StringHashMap(IdempotencyEntry).init(alloc),
        };
        return self;
    }

    pub fn deinit(self: *Queue) void {
        // Free remaining wait nodes
        var it = self.wait_nodes.valueIterator();
        while (it.next()) |node_ptr| self.alloc.destroy(node_ptr.*);
        self.wait_nodes.deinit();
        self.delayed.deinit();
        self.priority.deinit();
        self.active.deinit();
        self.subscribers.deinit(self.alloc);
        self.dlq.deinit();
        // Free idempo keys
        var kit = self.idempo.keyIterator();
        while (kit.next()) |k| self.alloc.free(k.*);
        self.idempo.deinit();
        self.alloc.free(self.name);
        self.alloc.destroy(self);
    }

    pub fn pendingDepth(self: *Queue) usize {
        return self.waiting.len + self.delayed.items.len + self.priority.items.len + self.active.count();
    }

    pub fn addSubscriber(self: *Queue, h: *ConsumerHandle) !void {
        try self.subscribers.append(self.alloc, h);
    }

    /// Remove subscriber by conn_id. Returns the handle if found.
    pub fn removeSubscriberByConn(self: *Queue, conn_id: u64) ?*ConsumerHandle {
        var i: usize = 0;
        while (i < self.subscribers.items.len) : (i += 1) {
            if (self.subscribers.items[i].conn_id == conn_id) {
                const h = self.subscribers.items[i];
                _ = self.subscribers.orderedRemove(i);
                if (self.rr_cursor >= self.subscribers.items.len and self.subscribers.items.len > 0) {
                    self.rr_cursor = 0;
                }
                return h;
            }
        }
        return null;
    }

    pub fn indexWaiting(self: *Queue, j: *Job) !void {
        const n = try self.alloc.create(WaitNode);
        n.* = .{ .job = j };
        self.waiting.pushBack(n);
        try self.wait_nodes.put(j.id, n);
    }

    pub fn popWaiting(self: *Queue) ?*Job {
        const n = self.waiting.popFront() orelse return null;
        const j = n.job;
        _ = self.wait_nodes.remove(j.id);
        self.alloc.destroy(n);
        return j;
    }

    pub fn removeWaiting(self: *Queue, id: JobId) ?*Job {
        const n = self.wait_nodes.get(id) orelse return null;
        self.waiting.remove(n);
        _ = self.wait_nodes.remove(id);
        const j = n.job;
        self.alloc.destroy(n);
        return j;
    }
};
