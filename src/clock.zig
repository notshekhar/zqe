const std = @import("std");

// Zig 0.16 removed std.time.milliTimestamp / nanoTimestamp (time now flows
// through the Io interface). We keep a self-contained clock via libc so the
// rest of the codebase can read time without threading an `Io` everywhere.
// macOS always links libSystem, so std.c.* is available.

pub fn nowMs() i64 {
    var ts: std.c.timespec = undefined;
    _ = std.c.clock_gettime(.REALTIME, &ts);
    return @as(i64, @intCast(ts.sec)) * std.time.ms_per_s +
        @divTrunc(@as(i64, @intCast(ts.nsec)), std.time.ns_per_ms);
}

pub fn nowNs() i128 {
    var ts: std.c.timespec = undefined;
    _ = std.c.clock_gettime(.REALTIME, &ts);
    return @as(i128, @intCast(ts.sec)) * std.time.ns_per_s + @as(i128, ts.nsec);
}

/// Monotonic milliseconds since some fixed point. Use for lease + heartbeat.
pub fn monotonicMs() u64 {
    var ts: std.c.timespec = undefined;
    _ = std.c.clock_gettime(.MONOTONIC, &ts);
    return @as(u64, @intCast(ts.sec)) * std.time.ms_per_s +
        @as(u64, @intCast(ts.nsec)) / std.time.ns_per_ms;
}
