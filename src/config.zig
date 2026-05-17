const std = @import("std");

pub const Config = struct {
    wal_dir: []const u8 = "data/wal",
    wal_segment_size: u64 = 64 * 1024 * 1024,
    fsync_mode: FsyncMode = .always,
    fsync_batch_window_us: u32 = 500,

    pub const FsyncMode = enum { always, interval, none };
};

pub const default: Config = .{};
