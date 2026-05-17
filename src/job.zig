const std = @import("std");

pub const JobId = u64;
pub const ConnId = u64;

pub const State = enum(u8) {
    waiting = 0,
    delayed = 1,
    priority = 2,
    active = 3,
    failed = 4,
};

pub const BackoffType = enum(u8) {
    exponential = 0,
    fixed = 1,
    linear = 2,
};

pub const Job = struct {
    id: JobId,
    queue: []u8, // owned by arena
    payload: []u8, // owned by arena
    state: State,
    priority: i32,
    process_at: i64, // ms epoch; for delayed
    seq: u64, // FIFO order tie-breaker
    attempts: u16,
    max_attempts: u16,
    backoff_base: u32,
    backoff_cap: u32,
    backoff_type: BackoffType,
    lease_ms: u32,
    partition_key: ?[]u8, // arena
    idempotency_key: ?[]u8, // arena
    ttl_ms: u32, // 0 = unlimited
    created_lsn: u64,
    enqueued_at: i64,

    arena: std.heap.ArenaAllocator,

    pub fn deinit(self: *Job) void {
        self.arena.deinit();
    }
};

pub const ActiveLease = struct {
    job_id: JobId,
    conn_id: ConnId,
    expires_at: i64, // ms wall (lease checks use wall for simplicity v1)
    attempts: u16,
};

pub fn computeBackoff(j: *const Job) i64 {
    const att: u64 = @intCast(j.attempts);
    const base: u64 = @intCast(j.backoff_base);
    const cap: u64 = @intCast(j.backoff_cap);
    var delay: u64 = switch (j.backoff_type) {
        .fixed => base,
        .linear => base *| att,
        .exponential => blk: {
            const shift: u6 = @intCast(@min(att, 30));
            const exp = base *| (@as(u64, 1) << shift);
            break :blk exp;
        },
    };
    delay = @min(delay, cap);
    // jitter (deterministic-ish via id) — keep small
    const jitter: u64 = @as(u64, j.id) % (@max(delay / 4, 1));
    delay += jitter;
    return @intCast(delay);
}
