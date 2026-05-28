const std = @import("std");
const clock = @import("clock.zig");

pub const Level = enum(u8) {
    trace = 0,
    debug = 1,
    info = 2,
    warn = 3,
    err = 4,
    fatal = 5,

    pub fn str(self: Level) []const u8 {
        return switch (self) {
            .trace => "trace",
            .debug => "debug",
            .info => "info",
            .warn => "warn",
            .err => "error",
            .fatal => "fatal",
        };
    }
};

var min_level: Level = .info;

pub fn setLevel(l: Level) void {
    min_level = l;
}

pub fn log(comptime level: Level, comptime fmt: []const u8, args: anytype) void {
    if (@intFromEnum(level) < @intFromEnum(min_level)) return;
    // std.debug.print locks stderr internally; no io handle required (Zig 0.16).
    std.debug.print("{{\"ts\":{d},\"level\":\"{s}\",\"msg\":\"", .{ clock.nowMs(), level.str() });
    std.debug.print(fmt, args);
    std.debug.print("\"}}\n", .{});
}

pub inline fn trace(comptime fmt: []const u8, args: anytype) void {
    log(.trace, fmt, args);
}
pub inline fn debug(comptime fmt: []const u8, args: anytype) void {
    log(.debug, fmt, args);
}
pub inline fn info(comptime fmt: []const u8, args: anytype) void {
    log(.info, fmt, args);
}
pub inline fn warn(comptime fmt: []const u8, args: anytype) void {
    log(.warn, fmt, args);
}
pub inline fn err(comptime fmt: []const u8, args: anytype) void {
    log(.err, fmt, args);
}
pub inline fn fatal(comptime fmt: []const u8, args: anytype) void {
    log(.fatal, fmt, args);
}
