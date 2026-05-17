const std = @import("std");
const job_mod = @import("job.zig");

pub const ConnId = job_mod.ConnId;

pub const SendFn = *const fn (ctx: *anyopaque, bytes: []const u8) anyerror!void;

/// Per-(conn, queue) subscription handle. Owned by the queue's subscribers list.
/// Engine reads it from the dispatcher; the server creates + destroys it on
/// SUBSCRIBE / UNSUBSCRIBE / disconnect.
pub const ConsumerHandle = struct {
    conn_id: ConnId,
    in_flight: std.atomic.Value(u32) = .init(0),
    max: u32,
    paused: std.atomic.Value(bool) = .init(false),
    ctx: *anyopaque,
    send_fn: SendFn,

    pub fn canTake(self: *const ConsumerHandle) bool {
        if (self.paused.load(.acquire)) return false;
        return self.in_flight.load(.acquire) < self.max;
    }
};
