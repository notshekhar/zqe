const std = @import("std");
const log = @import("log.zig");
const Engine = @import("engine.zig").Engine;

/// Minimal Prometheus HTTP/1.1 endpoint. Single GET /metrics.
/// One thread accepts; each request handled inline (small, fast).
pub const Metrics = struct {
    alloc: std.mem.Allocator,
    engine: *Engine,
    server: ?std.Io.net.Server = null,
    thread: ?std.Thread = null,
    shutdown: std.atomic.Value(bool) = .init(false),

    fn io(self: *Metrics) std.Io {
        return self.engine.wal.io;
    }

    pub fn start(alloc: std.mem.Allocator, eng: *Engine, addr: []const u8, port: u16) !*Metrics {
        const self = try alloc.create(Metrics);
        self.* = .{ .alloc = alloc, .engine = eng };
        const a = try std.Io.net.IpAddress.parse(addr, port);
        self.server = try a.listen(eng.wal.io, .{ .reuse_address = true });
        log.info("metrics listening on {s}:{d}", .{ addr, self.server.?.socket.address.getPort() });
        self.thread = try std.Thread.spawn(.{}, acceptLoop, .{self});
        return self;
    }

    pub fn boundPort(self: *Metrics) u16 {
        return if (self.server) |s| s.socket.address.getPort() else 0;
    }

    pub fn stop(self: *Metrics) void {
        self.shutdown.store(true, .release);
        if (self.server) |*s| s.deinit(self.io());
        if (self.thread) |t| t.join();
        self.alloc.destroy(self);
    }

    fn acceptLoop(self: *Metrics) void {
        const m_io = self.io();
        while (!self.shutdown.load(.acquire)) {
            var stream = self.server.?.accept(m_io) catch |e| switch (e) {
                error.SocketNotListening => return,
                else => {
                    log.warn("metrics accept: {s}", .{@errorName(e)});
                    return;
                },
            };
            self.handle(&stream) catch |e| {
                log.warn("metrics handle: {s}", .{@errorName(e)});
            };
            stream.close(m_io);
        }
    }

    fn handle(self: *Metrics, stream: *std.Io.net.Stream) !void {
        const m_io = self.io();
        // Read request line + headers (we ignore content; just need URL line).
        var rbuf: [4096]u8 = undefined;
        var sr = stream.reader(m_io, &rbuf);
        var buf: [4096]u8 = undefined;
        const n = try sr.interface.readSliceShort(&buf);
        if (n == 0) return;
        const req = buf[0..n];

        const space1 = std.mem.indexOfScalar(u8, req, ' ') orelse return;
        const after = req[space1 + 1 ..];
        const space2 = std.mem.indexOfScalar(u8, after, ' ') orelse return;
        const path = after[0..space2];

        var wbuf: [4096]u8 = undefined;
        var sw = stream.writer(m_io, &wbuf);
        const w = &sw.interface;

        if (std.mem.eql(u8, path, "/metrics")) {
            try self.writeMetrics(w);
        } else if (std.mem.eql(u8, path, "/healthz")) {
            try w.writeAll("HTTP/1.1 200 OK\r\nContent-Type: text/plain\r\nContent-Length: 2\r\n\r\nOK");
        } else {
            try w.writeAll("HTTP/1.1 404 Not Found\r\nContent-Length: 0\r\n\r\n");
        }
        try w.flush();
    }

    fn writeMetrics(self: *Metrics, stream: *std.Io.Writer) !void {
        var body: std.ArrayList(u8) = .empty;
        defer body.deinit(self.alloc);

        try body.appendSlice(self.alloc, "# HELP zqe_uptime_seconds Engine uptime (currently always 0; v2)\n");
        try body.appendSlice(self.alloc, "# TYPE zqe_uptime_seconds gauge\n");
        try body.appendSlice(self.alloc, "zqe_uptime_seconds 0\n");

        try body.appendSlice(self.alloc, "# HELP zqe_wal_committed_lsn Highest committed WAL LSN\n");
        try body.appendSlice(self.alloc, "# TYPE zqe_wal_committed_lsn gauge\n");
        var tmp: [128]u8 = undefined;
        const wal_line = try std.fmt.bufPrint(&tmp, "zqe_wal_committed_lsn {d}\n", .{self.engine.wal.committedLsn()});
        try body.appendSlice(self.alloc, wal_line);

        var stats: std.ArrayList(Engine.QueueStats) = .empty;
        defer stats.deinit(self.alloc);
        try self.engine.collectStats(&stats);

        try body.appendSlice(self.alloc, "# HELP zqe_queue_depth Number of jobs in queue, by state\n");
        try body.appendSlice(self.alloc, "# TYPE zqe_queue_depth gauge\n");
        for (stats.items) |s| {
            try writeQueueLine(&body, self.alloc, "zqe_queue_depth", s.name, "waiting", s.waiting);
            try writeQueueLine(&body, self.alloc, "zqe_queue_depth", s.name, "delayed", s.delayed);
            try writeQueueLine(&body, self.alloc, "zqe_queue_depth", s.name, "priority", s.priority_count);
            try writeQueueLine(&body, self.alloc, "zqe_queue_depth", s.name, "active", s.active);
            try writeQueueLine(&body, self.alloc, "zqe_queue_depth", s.name, "dlq", s.dlq);
        }

        try body.appendSlice(self.alloc, "# HELP zqe_queue_subscribers Number of subscribed consumers\n");
        try body.appendSlice(self.alloc, "# TYPE zqe_queue_subscribers gauge\n");
        for (stats.items) |s| {
            var line_buf: [256]u8 = undefined;
            const l = try std.fmt.bufPrint(&line_buf, "zqe_queue_subscribers{{queue=\"{s}\"}} {d}\n", .{ s.name, s.subscribers });
            try body.appendSlice(self.alloc, l);
        }

        try body.appendSlice(self.alloc, "# HELP zqe_queue_paused 1 if queue is paused\n");
        try body.appendSlice(self.alloc, "# TYPE zqe_queue_paused gauge\n");
        for (stats.items) |s| {
            var line_buf: [256]u8 = undefined;
            const v: u8 = if (s.paused) 1 else 0;
            const l = try std.fmt.bufPrint(&line_buf, "zqe_queue_paused{{queue=\"{s}\"}} {d}\n", .{ s.name, v });
            try body.appendSlice(self.alloc, l);
        }

        var hdr_buf: [256]u8 = undefined;
        const header = try std.fmt.bufPrint(&hdr_buf, "HTTP/1.1 200 OK\r\nContent-Type: text/plain; version=0.0.4\r\nContent-Length: {d}\r\n\r\n", .{body.items.len});
        try stream.writeAll(header);
        try stream.writeAll(body.items);
    }
};

fn writeQueueLine(body: *std.ArrayList(u8), alloc: std.mem.Allocator, metric: []const u8, queue: []const u8, state: []const u8, value: usize) !void {
    var buf: [256]u8 = undefined;
    const l = try std.fmt.bufPrint(&buf, "{s}{{queue=\"{s}\",state=\"{s}\"}} {d}\n", .{ metric, queue, state, value });
    try body.appendSlice(alloc, l);
}
