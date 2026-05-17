const std = @import("std");
const record = @import("record.zig");
const segment = @import("segment.zig");
const clock = @import("../clock.zig");
const log = @import("../log.zig");

pub const Lsn = record.Lsn;
pub const Type = record.Type;

pub const Options = struct {
    dir_path: []const u8,
    segment_max_size: u64 = 64 * 1024 * 1024,
    fsync_mode: FsyncMode = .always,
    fsync_batch_window_us: u32 = 500,

    pub const FsyncMode = enum { always, interval, none };
};

pub const AppendError = error{
    Closed,
    WriteFailed,
    SyncFailed,
} || std.mem.Allocator.Error || std.fs.File.WriteError || std.fs.File.OpenError;

pub const Wal = struct {
    alloc: std.mem.Allocator,
    opts: Options,
    dir: std.fs.Dir,

    active: segment.Segment,
    next_lsn: u64,

    // Append serialization
    append_mu: std.Thread.Mutex = .{},

    // Group commit
    flush_mu: std.Thread.Mutex = .{},
    flush_cv: std.Thread.Condition = .{},
    pending_lsn: u64 = 0, // highest lsn appended but not yet fsynced
    committed_lsn: u64 = 0, // highest lsn fsynced
    flusher: ?std.Thread = null,
    shutdown: std.atomic.Value(bool) = .init(false),
    waiters_cv: std.Thread.Condition = .{},

    pub fn open(alloc: std.mem.Allocator, opts: Options) !*Wal {
        try std.fs.cwd().makePath(opts.dir_path);
        var dir = try std.fs.cwd().openDir(opts.dir_path, .{ .iterate = true });
        errdefer dir.close();

        // Determine which segment to use
        var segs = try segment.listSegments(alloc, dir);
        defer segs.deinit(alloc);

        var active_num: u32 = 1;
        var active_seg: segment.Segment = undefined;
        if (segs.items.len == 0) {
            active_seg = try segment.Segment.create(alloc, dir, 1);
        } else {
            active_num = segs.items[segs.items.len - 1];
            active_seg = try segment.Segment.openRead(alloc, dir, active_num);
            // Seek to end for appends
            try active_seg.file.seekFromEnd(0);
        }

        const self = try alloc.create(Wal);
        self.* = .{
            .alloc = alloc,
            .opts = opts,
            .dir = dir,
            .active = active_seg,
            .next_lsn = 1,
        };

        // Determine next_lsn by scanning active segment for max lsn (cheap on small segments;
        // callers needing recovery use Iterator instead — this is conservative init).
        self.next_lsn = try self.recoverNextLsn();

        self.flusher = try std.Thread.spawn(.{}, flusherLoop, .{self});
        return self;
    }

    pub fn close(self: *Wal) void {
        self.shutdown.store(true, .release);
        self.flush_mu.lock();
        self.flush_cv.signal();
        self.flush_mu.unlock();
        if (self.flusher) |t| t.join();
        // Final sync best-effort
        self.active.sync() catch {};
        self.active.close();
        self.dir.close();
        self.alloc.destroy(self);
    }

    fn recoverNextLsn(self: *Wal) !u64 {
        // Scan all segments, find max lsn (full scan; OK for boot, cold path).
        var segs = try segment.listSegments(self.alloc, self.dir);
        defer segs.deinit(self.alloc);

        var max_lsn: u64 = 0;
        for (segs.items) |num| {
            var it = try Iterator.openSegment(self.alloc, self.dir, num);
            defer it.close();
            while (try it.next()) |rec| {
                if (rec.lsn > max_lsn) max_lsn = rec.lsn;
            }
        }
        return max_lsn + 1;
    }

    /// Append a single record. Returns assigned LSN. Blocks until durable per fsync_mode.
    pub fn append(self: *Wal, typ: Type, body: []const u8) !Lsn {
        if (self.shutdown.load(.acquire)) return error.Closed;

        // Build header + body buffer
        var hdr: [record.header_size]u8 = undefined;
        const ts = clock.nowMs();

        self.append_mu.lock();
        const lsn = self.next_lsn;
        self.next_lsn += 1;

        const rec = record.Record{
            .lsn = lsn,
            .typ = typ,
            .ts_ms = ts,
            .body = body,
        };
        record.encodeHeader(&hdr, rec);

        // Rotate if needed before write
        if (self.active.size + hdr.len + body.len > self.opts.segment_max_size) {
            try self.rotateLocked();
        }

        try self.active.appendRaw(&hdr);
        try self.active.appendRaw(body);

        self.append_mu.unlock();

        // Update pending lsn + wake flusher
        self.flush_mu.lock();
        if (lsn > self.pending_lsn) self.pending_lsn = lsn;
        self.flush_cv.signal();

        // Wait based on mode
        switch (self.opts.fsync_mode) {
            .always => {
                while (self.committed_lsn < lsn and !self.shutdown.load(.acquire)) {
                    self.waiters_cv.wait(&self.flush_mu);
                }
            },
            .interval, .none => {},
        }
        self.flush_mu.unlock();

        return lsn;
    }

    fn rotateLocked(self: *Wal) !void {
        // Caller holds append_mu
        try self.active.sync();
        const old_num = self.active.number;
        self.active.close();
        const new_seg = try segment.Segment.create(self.alloc, self.dir, old_num + 1);
        self.active = new_seg;
        log.info("wal rotated to segment {d}", .{new_seg.number});
    }

    fn flusherLoop(self: *Wal) void {
        while (true) {
            self.flush_mu.lock();
            while (self.pending_lsn <= self.committed_lsn and !self.shutdown.load(.acquire)) {
                self.flush_cv.wait(&self.flush_mu);
            }
            if (self.shutdown.load(.acquire) and self.pending_lsn <= self.committed_lsn) {
                self.flush_mu.unlock();
                return;
            }
            const to_commit = self.pending_lsn;
            self.flush_mu.unlock();

            // Brief batching window — collect more appends
            if (self.opts.fsync_batch_window_us > 0) {
                std.Thread.sleep(@as(u64, self.opts.fsync_batch_window_us) * std.time.ns_per_us);
            }

            // Pull updated pending
            self.flush_mu.lock();
            const final_target = self.pending_lsn;
            self.flush_mu.unlock();

            // Sync
            self.active.sync() catch |e| {
                log.err("wal fsync failed: {s}", .{@errorName(e)});
                std.Thread.sleep(10 * std.time.ns_per_ms);
                continue;
            };

            // Mark committed
            self.flush_mu.lock();
            self.committed_lsn = @max(to_commit, final_target);
            self.waiters_cv.broadcast();
            self.flush_mu.unlock();
        }
    }

    pub fn committedLsn(self: *Wal) Lsn {
        self.flush_mu.lock();
        defer self.flush_mu.unlock();
        return self.committed_lsn;
    }

    pub fn pendingLsn(self: *Wal) Lsn {
        self.flush_mu.lock();
        defer self.flush_mu.unlock();
        return self.pending_lsn;
    }

    /// Returns the max LSN in segment `num`. Returns 0 if segment empty or unreadable.
    pub fn segmentMaxLsn(self: *Wal, num: u32) !u64 {
        var it = Iterator.openSegment(self.alloc, self.dir, num) catch return 0;
        defer it.close();
        var max: u64 = 0;
        while (try it.next()) |item| {
            if (item.lsn > max) max = item.lsn;
        }
        return max;
    }

    /// Delete all segments whose entire LSN range is ≤ snapshot_lsn.
    /// Never deletes the currently-active segment.
    pub fn truncateBefore(self: *Wal, snapshot_lsn: u64) !usize {
        var segs = try segment.listSegments(self.alloc, self.dir);
        defer segs.deinit(self.alloc);

        var deleted: usize = 0;
        for (segs.items) |num| {
            if (num == self.active.number) continue;
            const max = try self.segmentMaxLsn(num);
            if (max == 0 or max <= snapshot_lsn) {
                var name_buf: [32]u8 = undefined;
                const name = try std.fmt.bufPrint(&name_buf, "{d:0>8}.log", .{num});
                self.dir.deleteFile(name) catch |e| {
                    log.warn("wal truncate: delete {s} failed: {s}", .{ name, @errorName(e) });
                    continue;
                };
                deleted += 1;
                log.info("wal truncated segment {d}", .{num});
            }
        }
        return deleted;
    }
};

/// Iterates records in segment files. Stops at torn write / CRC mismatch / unknown type.
pub const Iterator = struct {
    alloc: std.mem.Allocator,
    file: std.fs.File,
    pos: u64,
    end: u64,
    body_buf: std.ArrayList(u8),
    owns_file: bool,

    pub const Item = struct {
        lsn: Lsn,
        typ: Type,
        ts_ms: i64,
        body: []const u8,
    };

    pub fn openSegment(alloc: std.mem.Allocator, dir: std.fs.Dir, number: u32) !Iterator {
        var name_buf: [32]u8 = undefined;
        const name = try std.fmt.bufPrint(&name_buf, "{d:0>8}.log", .{number});
        const file = try dir.openFile(name, .{ .mode = .read_only });
        errdefer file.close();
        const stat = try file.stat();
        try file.seekTo(0);

        var magic: [segment.file_magic.len]u8 = undefined;
        const n = try file.readAll(&magic);
        if (n != magic.len or !std.mem.eql(u8, &magic, &segment.file_magic)) {
            return error.BadMagic;
        }

        return .{
            .alloc = alloc,
            .file = file,
            .pos = magic.len,
            .end = stat.size,
            .body_buf = .empty,
            .owns_file = true,
        };
    }

    pub fn close(self: *Iterator) void {
        if (self.owns_file) self.file.close();
        self.body_buf.deinit(self.alloc);
    }

    pub fn next(self: *Iterator) !?Item {
        if (self.pos + record.header_size > self.end) return null;

        var hdr_buf: [record.header_size]u8 = undefined;
        try self.file.seekTo(self.pos);
        const got = try self.file.readAll(&hdr_buf);
        if (got != record.header_size) return null;

        const parsed = record.decodeHeader(&hdr_buf) catch return null;

        const body_start = self.pos + record.header_size;
        if (body_start + parsed.body_len > self.end) return null;

        try self.body_buf.resize(self.alloc, parsed.body_len);
        const body_got = try self.file.readAll(self.body_buf.items);
        if (body_got != parsed.body_len) return null;

        if (!record.verifyCrc(parsed, self.body_buf.items)) return null;

        self.pos = body_start + parsed.body_len;

        return Item{
            .lsn = parsed.lsn,
            .typ = parsed.typ,
            .ts_ms = parsed.ts_ms,
            .body = self.body_buf.items,
        };
    }

    /// Last successfully-read offset (good truncate point on corruption).
    pub fn goodEnd(self: *Iterator) u64 {
        return self.pos;
    }
};
