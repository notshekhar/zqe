const std = @import("std");
const log = @import("log.zig");
const frame_mod = @import("frame.zig");
const protocol = @import("protocol.zig");
const codec = @import("codec.zig");
const engine_mod = @import("engine.zig");
const dispatcher_mod = @import("dispatcher.zig");
const consumer_mod = @import("consumer.zig");
const scheduler_mod = @import("scheduler.zig");
const metrics_mod = @import("metrics.zig");

pub const ServerOptions = struct {
    listen_addr: []const u8 = "127.0.0.1",
    listen_port: u16 = 7777,
    producer_token: []const u8 = "",
    consumer_token: []const u8 = "",
    admin_token: []const u8 = "",
    hello_timeout_ms: u32 = 5_000,
    scheduler_tick_ms: u32 = 100,
    enable_metrics: bool = false,
    metrics_addr: []const u8 = "127.0.0.1",
    metrics_port: u16 = 0, // 0 = ephemeral when enabled
};

pub const ConnState = enum { open, authed, active, closing, dead };

pub const Server = struct {
    alloc: std.mem.Allocator,
    opts: ServerOptions,
    engine: *engine_mod.Engine,
    dispatcher: *dispatcher_mod.Dispatcher,
    scheduler: *scheduler_mod.Scheduler,
    metrics: ?*metrics_mod.Metrics = null,
    server: ?std.Io.net.Server = null,
    accept_thread: ?std.Thread = null,
    shutdown: std.atomic.Value(bool) = .init(false),
    next_conn_id: std.atomic.Value(u64) = .init(1),

    pub fn start(alloc: std.mem.Allocator, eng: *engine_mod.Engine, opts: ServerOptions) !*Server {
        const self = try alloc.create(Server);
        self.* = .{
            .alloc = alloc,
            .opts = opts,
            .engine = eng,
            .dispatcher = undefined,
            .scheduler = undefined,
        };
        self.dispatcher = try dispatcher_mod.Dispatcher.start(alloc, eng);
        eng.setKick(self.dispatcher, dispatcherKick);
        self.scheduler = try scheduler_mod.Scheduler.start(alloc, eng, opts.scheduler_tick_ms);
        if (opts.enable_metrics) {
            self.metrics = try metrics_mod.Metrics.start(alloc, eng, opts.metrics_addr, opts.metrics_port);
        }

        const io = eng.wal.io;
        const addr = try std.Io.net.IpAddress.parse(opts.listen_addr, opts.listen_port);
        self.server = try addr.listen(io, .{ .reuse_address = true });
        log.info("server listening on {s}:{d}", .{ opts.listen_addr, self.server.?.socket.address.getPort() });

        self.accept_thread = try std.Thread.spawn(.{}, acceptLoop, .{self});
        return self;
    }

    pub fn boundPort(self: *Server) u16 {
        return if (self.server) |s| s.socket.address.getPort() else 0;
    }

    pub fn stop(self: *Server) void {
        self.shutdown.store(true, .release);
        if (self.server) |*s| s.deinit(self.engine.wal.io);
        if (self.accept_thread) |t| t.join();
        if (self.metrics) |m| m.stop();
        self.scheduler.stop();
        self.dispatcher.stop();
        self.alloc.destroy(self);
    }

    pub fn boundMetricsPort(self: *Server) u16 {
        return if (self.metrics) |m| m.boundPort() else 0;
    }

    fn acceptLoop(self: *Server) void {
        const io = self.engine.wal.io;
        while (!self.shutdown.load(.acquire)) {
            const stream = (self.server.?.accept(io)) catch |e| switch (e) {
                error.SocketNotListening => return,
                else => {
                    log.warn("accept failed: {s}", .{@errorName(e)});
                    return;
                },
            };
            const conn_id = self.next_conn_id.fetchAdd(1, .monotonic);
            const handler = self.alloc.create(ConnHandler) catch {
                stream.close(io);
                continue;
            };
            handler.* = .{
                .server = self,
                .conn_id = conn_id,
                .stream = stream,
                .addr = stream.socket.address,
            };
            const t = std.Thread.spawn(.{}, ConnHandler.run, .{handler}) catch {
                stream.close(io);
                self.alloc.destroy(handler);
                continue;
            };
            t.detach();
        }
    }
};

fn readQueueField(body: []const u8) !?[]const u8 {
    var r = try codec.Reader.init(body);
    while (try r.next()) |field| {
        if ((codec.Tag.fromU8(field.tag) orelse continue) == .queue) return field.value;
    }
    return null;
}

fn dispatcherKick(ctx: *anyopaque, queue_name: []const u8) void {
    const d: *dispatcher_mod.Dispatcher = @ptrCast(@alignCast(ctx));
    d.kick(queue_name);
}

fn consumerSend(ctx: *anyopaque, bytes: []const u8) anyerror!void {
    const h: *ConnHandler = @ptrCast(@alignCast(ctx));
    const conn_io = h.io();
    h.write_mu.lockUncancelable(conn_io);
    defer h.write_mu.unlock(conn_io);
    try h.writer.interface.writeAll(bytes);
    try h.writer.interface.flush();
}

const Subscription = struct {
    queue_name: []u8, // owned (dup of queue name)
    handle: *consumer_mod.ConsumerHandle, // owned by ConnHandler
};

const ConnHandler = struct {
    server: *Server,
    conn_id: u64,
    stream: std.Io.net.Stream,
    addr: std.Io.net.IpAddress,
    state: ConnState = .open,
    role: protocol.Role = .producer,
    client_name: [64]u8 = [_]u8{0} ** 64,
    client_name_len: usize = 0,
    write_mu: std.Io.Mutex = .init,
    subscriptions: std.ArrayList(Subscription) = .empty,
    // Write side (guarded by write_mu); initialized in run().
    writer: std.Io.net.Stream.Writer = undefined,
    write_buf: [64 * 1024]u8 = undefined,

    fn io(self: *ConnHandler) std.Io {
        return self.server.engine.wal.io;
    }

    fn run(self: *ConnHandler) void {
        defer self.teardown();
        const conn_io = self.io();

        self.writer = self.stream.writer(conn_io, &self.write_buf);

        var read_buf: [64 * 1024]u8 = undefined;
        var stream_reader = self.stream.reader(conn_io, &read_buf);
        var reader = frame_mod.Reader{ .alloc = self.server.alloc, .r = &stream_reader.interface };
        defer reader.deinit();

        log.info("conn {d} accepted", .{self.conn_id});

        while (true) {
            const f = reader.next() catch |e| switch (e) {
                error.EndOfStream => return,
                else => {
                    log.warn("conn {d} read error: {s}", .{ self.conn_id, @errorName(e) });
                    self.sendError(0, .bad_frame, "frame parse failed") catch {};
                    return;
                },
            };
            self.handleFrame(f) catch |e| {
                log.warn("conn {d} handler error: {s}", .{ self.conn_id, @errorName(e) });
                self.sendError(f.corr_id, .internal, @errorName(e)) catch {};
            };
            if (self.state == .closing or self.state == .dead) return;
        }
    }

    fn teardown(self: *ConnHandler) void {
        self.server.engine.reclaimConn(self.conn_id) catch {};
        for (self.subscriptions.items) |sub| {
            // ConsumerHandle may already be removed by reclaimConn; ignore
            _ = self.server.engine.unsubscribe(sub.queue_name, self.conn_id);
            self.server.alloc.destroy(sub.handle);
            self.server.alloc.free(sub.queue_name);
        }
        self.subscriptions.deinit(self.server.alloc);
        self.stream.close(self.io());
        self.server.alloc.destroy(self);
    }

    fn handleFrame(self: *ConnHandler, f: frame_mod.Frame) !void {
        switch (f.opcode) {
            .hello => try self.handleHello(f),
            .ping => try self.handlePing(f),
            .quit => {
                try self.sendOk(f.corr_id, .ok);
                self.state = .closing;
            },
            .push => try self.requireAuthThen(f, handlePush),
            .ack => try self.requireAuthThen(f, handleAck),
            .nack => try self.requireAuthThen(f, handleNack),
            .extend => try self.requireAuthThen(f, handleExtend),
            .subscribe => try self.requireAuthThen(f, handleSubscribe),
            .unsubscribe => try self.requireAuthThen(f, handleUnsubscribe),
            .pause_q => try self.requireAdminThen(f, handlePause),
            .resume_q => try self.requireAdminThen(f, handleResume),
            .drain => try self.requireAdminThen(f, handleDrain),
            .purge => try self.requireAdminThen(f, handlePurge),
            .stats => try self.requireAuthThen(f, handleStats),
            else => {
                if (self.state != .authed and self.state != .active) {
                    try self.sendError(f.corr_id, .auth_fail, "hello first");
                    self.state = .closing;
                    return;
                }
                try self.sendError(f.corr_id, .unknown_op, "not implemented");
            },
        }
    }

    fn requireAuthThen(self: *ConnHandler, f: frame_mod.Frame, h: *const fn (*ConnHandler, frame_mod.Frame) anyerror!void) !void {
        if (self.state != .authed and self.state != .active) {
            try self.sendError(f.corr_id, .auth_fail, "hello first");
            self.state = .closing;
            return;
        }
        try h(self, f);
    }

    fn requireAdminThen(self: *ConnHandler, f: frame_mod.Frame, h: *const fn (*ConnHandler, frame_mod.Frame) anyerror!void) !void {
        if (self.state != .authed and self.state != .active) {
            try self.sendError(f.corr_id, .auth_fail, "hello first");
            self.state = .closing;
            return;
        }
        if (self.role != .admin) {
            try self.sendError(f.corr_id, .auth_fail, "admin only");
            return;
        }
        try h(self, f);
    }

    fn handleHello(self: *ConnHandler, f: frame_mod.Frame) !void {
        var r = try codec.Reader.init(f.body);
        var client_name: []const u8 = "";
        var role: protocol.Role = .producer;
        var token: []const u8 = "";
        while (try r.next()) |field| {
            switch (codec.Tag.fromU8(field.tag) orelse continue) {
                .client_name => client_name = field.value,
                .role => role = std.enums.fromInt(protocol.Role, try codec.readU8(field.value)) orelse protocol.Role.producer,
                .auth_token => token = field.value,
                else => {},
            }
        }

        const expected = switch (role) {
            .producer => self.server.opts.producer_token,
            .consumer => self.server.opts.consumer_token,
            .admin => self.server.opts.admin_token,
            .both => self.server.opts.producer_token,
        };

        if (expected.len > 0 and !std.mem.eql(u8, token, expected)) {
            try self.sendError(f.corr_id, .auth_fail, "bad token");
            self.state = .closing;
            return;
        }

        self.role = role;
        const cn_len = @min(client_name.len, self.client_name.len);
        @memcpy(self.client_name[0..cn_len], client_name[0..cn_len]);
        self.client_name_len = cn_len;
        self.state = .authed;

        var w = codec.Writer.init(self.server.alloc);
        defer w.deinit();
        try w.begin();
        try w.putU64(.conn_id, self.conn_id);
        try w.putU8(.server_version, protocol.wire_version);
        try self.sendFrame(.{
            .opcode = .hello_ok,
            .corr_id = f.corr_id,
            .body = w.finish(),
        });
        log.info("conn {d} authed role={t}", .{ self.conn_id, role });
    }

    fn handlePush(self: *ConnHandler, f: frame_mod.Frame) !void {
        var r = try codec.Reader.init(f.body);
        var queue_name: []const u8 = "";
        var payload: []const u8 = "";
        var priority: i32 = 0;
        var delay_ms: u32 = 0;
        var max_attempts: u16 = 3;
        var backoff_base: u32 = 1000;
        var backoff_cap: u32 = 300_000;
        var lease_ms: u32 = 30_000;
        var ttl_ms: u32 = 0;
        var partition_key: ?[]const u8 = null;
        var idempotency_key: ?[]const u8 = null;

        while (try r.next()) |field| {
            switch (codec.Tag.fromU8(field.tag) orelse continue) {
                .queue => queue_name = field.value,
                .payload => payload = field.value,
                .priority => priority = try codec.readI32(field.value),
                .delay_ms => delay_ms = try codec.readU32(field.value),
                .max_attempts => max_attempts = try codec.readU16(field.value),
                .backoff_base => backoff_base = try codec.readU32(field.value),
                .backoff_cap => backoff_cap = try codec.readU32(field.value),
                .lease_ms => lease_ms = try codec.readU32(field.value),
                .ttl_ms => ttl_ms = try codec.readU32(field.value),
                .partition_key => partition_key = field.value,
                .idempotency_key => idempotency_key = field.value,
                else => {},
            }
        }

        if (queue_name.len == 0) {
            try self.sendError(f.corr_id, .bad_frame, "missing queue");
            return;
        }

        const id = self.server.engine.push(.{
            .queue = queue_name,
            .payload = payload,
            .priority = priority,
            .delay_ms = delay_ms,
            .max_attempts = max_attempts,
            .backoff_base = backoff_base,
            .backoff_cap = backoff_cap,
            .lease_ms = lease_ms,
            .ttl_ms = ttl_ms,
            .partition_key = partition_key,
            .idempotency_key = idempotency_key,
        }) catch |e| switch (e) {
            error.QueueDraining => return self.sendError(f.corr_id, .shutting_down, "queue draining"),
            error.QueueFull => return self.sendError(f.corr_id, .queue_full, "queue full"),
            error.PayloadTooLarge => return self.sendError(f.corr_id, .too_large, "payload too large"),
            else => return self.sendError(f.corr_id, .internal, @errorName(e)),
        };

        var w = codec.Writer.init(self.server.alloc);
        defer w.deinit();
        try w.begin();
        try w.putU64(.job_id, id);
        try self.sendFrame(.{ .opcode = .push_ok, .corr_id = f.corr_id, .body = w.finish() });
    }

    fn handleAck(self: *ConnHandler, f: frame_mod.Frame) !void {
        var r = try codec.Reader.init(f.body);
        var job_id: u64 = 0;
        while (try r.next()) |field| {
            if ((codec.Tag.fromU8(field.tag) orelse continue) == .job_id) {
                job_id = try codec.readU64(field.value);
            }
        }
        self.server.engine.ack(job_id, self.conn_id) catch |e| switch (e) {
            error.JobNotFound => return self.sendError(f.corr_id, .job_not_found, "no such job"),
            error.NotOwner => return self.sendError(f.corr_id, .not_owner, "not owner"),
            else => return self.sendError(f.corr_id, .internal, @errorName(e)),
        };
        var w = codec.Writer.init(self.server.alloc);
        defer w.deinit();
        try w.begin();
        try w.putU64(.job_id, job_id);
        try self.sendFrame(.{ .opcode = .ack_ok, .corr_id = f.corr_id, .body = w.finish() });
    }

    fn handleNack(self: *ConnHandler, f: frame_mod.Frame) !void {
        var r = try codec.Reader.init(f.body);
        var job_id: u64 = 0;
        var retry: bool = true;
        var err_msg: []const u8 = "";
        while (try r.next()) |field| {
            switch (codec.Tag.fromU8(field.tag) orelse continue) {
                .job_id => job_id = try codec.readU64(field.value),
                .retry => retry = try codec.readBool(field.value),
                .error_msg => err_msg = field.value,
                else => {},
            }
        }
        self.server.engine.fail(job_id, self.conn_id, retry, err_msg) catch |e| switch (e) {
            error.JobNotFound => return self.sendError(f.corr_id, .job_not_found, "no such job"),
            error.NotOwner => return self.sendError(f.corr_id, .not_owner, "not owner"),
            else => return self.sendError(f.corr_id, .internal, @errorName(e)),
        };
        var w = codec.Writer.init(self.server.alloc);
        defer w.deinit();
        try w.begin();
        try w.putU64(.job_id, job_id);
        try self.sendFrame(.{ .opcode = .nack_ok, .corr_id = f.corr_id, .body = w.finish() });
    }

    fn handlePause(self: *ConnHandler, f: frame_mod.Frame) !void {
        const qname = try readQueueField(f.body) orelse return self.sendError(f.corr_id, .bad_frame, "missing queue");
        self.server.engine.pauseQueue(qname) catch |e| switch (e) {
            error.QueueNotFound => return self.sendError(f.corr_id, .queue_not_found, "no queue"),
            else => return self.sendError(f.corr_id, .internal, @errorName(e)),
        };
        try self.sendOk(f.corr_id, .ok);
    }

    fn handleResume(self: *ConnHandler, f: frame_mod.Frame) !void {
        const qname = try readQueueField(f.body) orelse return self.sendError(f.corr_id, .bad_frame, "missing queue");
        self.server.engine.resumeQueue(qname) catch |e| switch (e) {
            error.QueueNotFound => return self.sendError(f.corr_id, .queue_not_found, "no queue"),
            else => return self.sendError(f.corr_id, .internal, @errorName(e)),
        };
        try self.sendOk(f.corr_id, .ok);
    }

    fn handleDrain(self: *ConnHandler, f: frame_mod.Frame) !void {
        const qname = try readQueueField(f.body) orelse return self.sendError(f.corr_id, .bad_frame, "missing queue");
        self.server.engine.drainQueue(qname) catch |e| switch (e) {
            error.QueueNotFound => return self.sendError(f.corr_id, .queue_not_found, "no queue"),
        };
        try self.sendOk(f.corr_id, .ok);
    }

    fn handlePurge(self: *ConnHandler, f: frame_mod.Frame) !void {
        const qname = try readQueueField(f.body) orelse return self.sendError(f.corr_id, .bad_frame, "missing queue");
        const n = self.server.engine.purgeQueue(qname) catch |e| switch (e) {
            error.QueueNotFound => return self.sendError(f.corr_id, .queue_not_found, "no queue"),
            else => return self.sendError(f.corr_id, .internal, @errorName(e)),
        };
        var w = codec.Writer.init(self.server.alloc);
        defer w.deinit();
        try w.begin();
        try w.putU64(.deliver_count, @intCast(n));
        try self.sendFrame(.{ .opcode = .ok, .corr_id = f.corr_id, .body = w.finish() });
    }

    fn handleStats(self: *ConnHandler, f: frame_mod.Frame) !void {
        // Reply with JSON-ish stats in payload (simpler than TLV nested arrays).
        var stats: std.ArrayList(@import("engine.zig").Engine.QueueStats) = .empty;
        defer stats.deinit(self.server.alloc);
        try self.server.engine.collectStats(&stats);

        var json: std.ArrayList(u8) = .empty;
        defer json.deinit(self.server.alloc);
        try json.appendSlice(self.server.alloc, "[");
        for (stats.items, 0..) |s, i| {
            if (i > 0) try json.append(self.server.alloc, ',');
            var buf: [512]u8 = undefined;
            const seg = try std.fmt.bufPrint(&buf, "{{\"name\":\"{s}\",\"paused\":{},\"draining\":{},\"waiting\":{d},\"delayed\":{d},\"priority\":{d},\"active\":{d},\"dlq\":{d},\"subscribers\":{d}}}", .{
                s.name, s.paused, s.draining, s.waiting, s.delayed, s.priority_count, s.active, s.dlq, s.subscribers,
            });
            try json.appendSlice(self.server.alloc, seg);
        }
        try json.append(self.server.alloc, ']');

        var w = codec.Writer.init(self.server.alloc);
        defer w.deinit();
        try w.begin();
        try w.putBytes(.payload, json.items);
        try self.sendFrame(.{ .opcode = .stats_reply, .corr_id = f.corr_id, .body = w.finish() });
    }

    fn handleExtend(self: *ConnHandler, f: frame_mod.Frame) !void {
        var r = try codec.Reader.init(f.body);
        var job_id: u64 = 0;
        var additional_ms: u32 = 30_000;
        while (try r.next()) |field| {
            switch (codec.Tag.fromU8(field.tag) orelse continue) {
                .job_id => job_id = try codec.readU64(field.value),
                // Reuse delay_ms tag from client EXTEND (matches TS SDK)
                .delay_ms => additional_ms = try codec.readU32(field.value),
                else => {},
            }
        }
        const new_expires = self.server.engine.extend(job_id, self.conn_id, additional_ms) catch |e| switch (e) {
            error.JobNotFound => return self.sendError(f.corr_id, .job_not_found, "no such job"),
            error.NotOwner => return self.sendError(f.corr_id, .not_owner, "not owner"),
            error.LeaseExpired => return self.sendError(f.corr_id, .lease_expired, "lease expired"),
            else => return self.sendError(f.corr_id, .internal, @errorName(e)),
        };
        var w = codec.Writer.init(self.server.alloc);
        defer w.deinit();
        try w.begin();
        try w.putU64(.job_id, job_id);
        try w.putI64(.expires_at, new_expires);
        try self.sendFrame(.{ .opcode = .extend_ok, .corr_id = f.corr_id, .body = w.finish() });
    }

    fn handlePing(self: *ConnHandler, f: frame_mod.Frame) !void {
        // Echo body (which carries nonce) back as PONG
        try self.sendFrame(.{
            .opcode = .pong,
            .corr_id = f.corr_id,
            .body = f.body,
        });
    }

    fn sendFrame(self: *ConnHandler, f: frame_mod.Frame) !void {
        const conn_io = self.io();
        self.write_mu.lockUncancelable(conn_io);
        defer self.write_mu.unlock(conn_io);
        try frame_mod.writeFrame(&self.writer.interface, f);
        try self.writer.interface.flush();
    }

    fn handleSubscribe(self: *ConnHandler, f: frame_mod.Frame) !void {
        var r = try codec.Reader.init(f.body);
        var queue_name: []const u8 = "";
        var concurrency: u16 = 10;
        while (try r.next()) |field| {
            switch (codec.Tag.fromU8(field.tag) orelse continue) {
                .queue => queue_name = field.value,
                .concurrency => concurrency = try codec.readU16(field.value),
                else => {},
            }
        }
        if (queue_name.len == 0) {
            try self.sendError(f.corr_id, .bad_frame, "missing queue");
            return;
        }
        // Reject duplicate
        for (self.subscriptions.items) |sub| {
            if (std.mem.eql(u8, sub.queue_name, queue_name)) {
                try self.sendError(f.corr_id, .bad_frame, "already subscribed");
                return;
            }
        }

        const handle = try self.server.alloc.create(consumer_mod.ConsumerHandle);
        handle.* = .{
            .conn_id = self.conn_id,
            .max = concurrency,
            .ctx = self,
            .send_fn = consumerSend,
        };
        const qname_dup = try self.server.alloc.dupe(u8, queue_name);
        errdefer self.server.alloc.free(qname_dup);
        errdefer self.server.alloc.destroy(handle);

        try self.server.engine.subscribe(queue_name, handle);
        try self.subscriptions.append(self.server.alloc, .{
            .queue_name = qname_dup,
            .handle = handle,
        });
        self.state = .active;

        var w = codec.Writer.init(self.server.alloc);
        defer w.deinit();
        try w.begin();
        try w.putString(.queue, queue_name);
        try self.sendFrame(.{ .opcode = .subscribe_ok, .corr_id = f.corr_id, .body = w.finish() });
        log.info("conn {d} subscribed to {s} (concurrency={d})", .{ self.conn_id, queue_name, concurrency });
    }

    fn handleUnsubscribe(self: *ConnHandler, f: frame_mod.Frame) !void {
        var r = try codec.Reader.init(f.body);
        var queue_name: []const u8 = "";
        while (try r.next()) |field| {
            if ((codec.Tag.fromU8(field.tag) orelse continue) == .queue) {
                queue_name = field.value;
            }
        }
        var i: usize = 0;
        while (i < self.subscriptions.items.len) : (i += 1) {
            if (std.mem.eql(u8, self.subscriptions.items[i].queue_name, queue_name)) {
                const sub = self.subscriptions.orderedRemove(i);
                _ = self.server.engine.unsubscribe(sub.queue_name, self.conn_id);
                self.server.alloc.destroy(sub.handle);
                self.server.alloc.free(sub.queue_name);
                try self.sendOk(f.corr_id, .ok);
                return;
            }
        }
        try self.sendError(f.corr_id, .not_subscribed, "not subscribed");
    }

    fn sendOk(self: *ConnHandler, corr_id: u64, op: protocol.Opcode) !void {
        try self.sendFrame(.{ .opcode = op, .corr_id = corr_id });
    }

    fn sendError(self: *ConnHandler, corr_id: u64, code: protocol.ErrorCode, msg: []const u8) !void {
        var w = codec.Writer.init(self.server.alloc);
        defer w.deinit();
        try w.begin();
        try w.putU16(.error_code, @intFromEnum(code));
        try w.putString(.error_msg, msg);
        try self.sendFrame(.{
            .opcode = .err,
            .corr_id = corr_id,
            .body = w.finish(),
        });
    }
};
