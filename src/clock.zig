const std = @import("std");

pub fn nowMs() i64 {
    return std.time.milliTimestamp();
}

pub fn nowNs() i128 {
    return std.time.nanoTimestamp();
}

/// Monotonic milliseconds since some fixed point. Use for lease + heartbeat.
pub fn monotonicMs() u64 {
    return @intCast(@divFloor(std.time.nanoTimestamp(), std.time.ns_per_ms));
}
