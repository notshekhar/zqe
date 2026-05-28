const std = @import("std");
const testing = std.testing;
const tu = @import("testutil.zig");
const wal_mod = @import("wal/wal.zig");
const engine_mod = @import("engine.zig");
const server_mod = @import("server.zig");
const frame_mod = @import("frame.zig");
const protocol = @import("protocol.zig");
const codec = @import("codec.zig");

/// Client connection wrapper holding a persistent buffered reader/writer over a
/// net Stream (Zig 0.16 net I/O). Heap-allocated so its buffers stay put.
const TestConn = struct {
    stream: std.Io.net.Stream,
    reader: std.Io.net.Stream.Reader = undefined,
    writer: std.Io.net.Stream.Writer = undefined,
    rbuf: [64 * 1024]u8 = undefined,
    wbuf: [64 * 1024]u8 = undefined,

    fn connect(addr: std.Io.net.IpAddress) !*TestConn {
        const io = tu.io();
        const self = try testing.allocator.create(TestConn);
        self.* = .{ .stream = try addr.connect(io, .{ .mode = .stream }) };
        self.reader = self.stream.reader(io, &self.rbuf);
        self.writer = self.stream.writer(io, &self.wbuf);
        return self;
    }

    fn close(self: *TestConn) void {
        self.stream.close(tu.io());
        testing.allocator.destroy(self);
    }
};

fn sendFrame(tc: *TestConn, f: frame_mod.Frame) !void {
    try frame_mod.writeFrame(&tc.writer.interface, f);
    try tc.writer.interface.flush();
}

fn tmpDirPath(buf: []u8) ![]const u8 {
    const v = @import("testutil.zig").uniqueId();
    return std.fmt.bufPrint(buf, "/tmp/zqe-test-{x:0>16}", .{v});
}

fn removeTree(path: []const u8) void {
    @import("testutil.zig").rmTree(path);
}

const TestEnv = struct {
    alloc: std.mem.Allocator,
    dir: []const u8,
    wal: *wal_mod.Wal,
    eng: *engine_mod.Engine,
    server: *server_mod.Server,
    port: u16,

    fn start(alloc: std.mem.Allocator, dir: []const u8, opts: server_mod.ServerOptions) !TestEnv {
        const wal = try wal_mod.Wal.open(alloc, @import("testutil.zig").io(), .{ .dir_path = dir, .fsync_mode = .always, .fsync_batch_window_us = 0 });
        const eng = try engine_mod.Engine.open(alloc, wal);
        var srv_opts = opts;
        srv_opts.listen_port = 0; // ephemeral
        const srv = try server_mod.Server.start(alloc, eng, srv_opts);
        return .{
            .alloc = alloc,
            .dir = dir,
            .wal = wal,
            .eng = eng,
            .server = srv,
            .port = srv.boundPort(),
        };
    }

    fn stop(self: *TestEnv) void {
        self.server.stop();
        self.eng.close();
        self.wal.close();
    }
};

fn sendHello(stream: *TestConn, alloc: std.mem.Allocator, role: protocol.Role, token: []const u8, corr_id: u64) !void {
    var w = codec.Writer.init(alloc);
    defer w.deinit();
    try w.begin();
    try w.putString(.client_name, "test-client");
    try w.putU8(.role, @intFromEnum(role));
    try w.putString(.auth_token, token);
    try sendFrame(stream, .{
        .opcode = .hello,
        .corr_id = corr_id,
        .body = w.finish(),
    });
}

fn readFrame(stream: *TestConn, alloc: std.mem.Allocator) !struct { f: frame_mod.Frame, body_owned: []u8 } {
    var r = frame_mod.Reader{ .alloc = alloc, .r = &stream.reader.interface };
    const f = try r.next();
    const owned = try alloc.dupe(u8, f.body);
    r.deinit();
    return .{ .f = .{
        .opcode = f.opcode,
        .flags = f.flags,
        .corr_id = f.corr_id,
        .body = owned,
    }, .body_owned = owned };
}

test "server: hello + pong roundtrip" {
    const alloc = testing.allocator;
    var path_buf: [128]u8 = undefined;
    const dir = try tmpDirPath(&path_buf);
    defer removeTree(dir);

    var env = try TestEnv.start(alloc, dir, .{});
    defer env.stop();

    const addr = try std.Io.net.IpAddress.parse("127.0.0.1", env.port);
    var stream = try TestConn.connect(addr);
    defer stream.close();

    try sendHello(stream, alloc, .producer, "", 42);

    const r1 = try readFrame(stream, alloc);
    defer alloc.free(r1.body_owned);
    try testing.expectEqual(protocol.Opcode.hello_ok, r1.f.opcode);
    try testing.expectEqual(@as(u64, 42), r1.f.corr_id);

    // Ping
    var nonce_buf: [8]u8 = undefined;
    std.mem.writeInt(u64, &nonce_buf, 0xDEADBEEF, .little);
    try sendFrame(stream, .{ .opcode = .ping, .corr_id = 7, .body = &nonce_buf });

    const r2 = try readFrame(stream, alloc);
    defer alloc.free(r2.body_owned);
    try testing.expectEqual(protocol.Opcode.pong, r2.f.opcode);
    try testing.expectEqual(@as(u64, 7), r2.f.corr_id);
    try testing.expectEqualSlices(u8, &nonce_buf, r2.body_owned);
}

test "server: bad auth token closes conn" {
    const alloc = testing.allocator;
    var path_buf: [128]u8 = undefined;
    const dir = try tmpDirPath(&path_buf);
    defer removeTree(dir);

    var env = try TestEnv.start(alloc, dir, .{ .producer_token = "secret" });
    defer env.stop();

    const addr = try std.Io.net.IpAddress.parse("127.0.0.1", env.port);
    var stream = try TestConn.connect(addr);
    defer stream.close();

    try sendHello(stream, alloc, .producer, "wrong", 1);

    const r = try readFrame(stream, alloc);
    defer alloc.free(r.body_owned);
    try testing.expectEqual(protocol.Opcode.err, r.f.opcode);
}

test "server: e2e push" {
    const alloc = testing.allocator;
    var path_buf: [128]u8 = undefined;
    const dir = try tmpDirPath(&path_buf);
    defer removeTree(dir);

    var env = try TestEnv.start(alloc, dir, .{});
    defer env.stop();

    const addr = try std.Io.net.IpAddress.parse("127.0.0.1", env.port);
    var stream = try TestConn.connect(addr);
    defer stream.close();

    try sendHello(stream, alloc, .producer, "", 1);
    const hello_resp = try readFrame(stream, alloc);
    defer alloc.free(hello_resp.body_owned);
    try testing.expectEqual(protocol.Opcode.hello_ok, hello_resp.f.opcode);

    // PUSH
    var pw = codec.Writer.init(alloc);
    defer pw.deinit();
    try pw.begin();
    try pw.putString(.queue, "emails");
    try pw.putBytes(.payload, "hello world");
    try sendFrame(stream, .{ .opcode = .push, .corr_id = 5, .body = pw.finish() });

    const push_resp = try readFrame(stream, alloc);
    defer alloc.free(push_resp.body_owned);
    try testing.expectEqual(protocol.Opcode.push_ok, push_resp.f.opcode);
    try testing.expectEqual(@as(u64, 5), push_resp.f.corr_id);

    // Decode job_id
    var rr = try codec.Reader.init(push_resp.body_owned);
    var job_id: u64 = 0;
    while (try rr.next()) |field| {
        if ((codec.Tag.fromU8(field.tag) orelse continue) == .job_id) {
            job_id = try codec.readU64(field.value);
        }
    }
    try testing.expect(job_id > 0);

    // Verify engine state
    const d = env.eng.queueDepth("emails");
    try testing.expectEqual(@as(usize, 1), d.waiting);
}

test "server: subscribe + push delivers to consumer" {
    const alloc = testing.allocator;
    var path_buf: [128]u8 = undefined;
    const dir = try tmpDirPath(&path_buf);
    defer removeTree(dir);

    var env = try TestEnv.start(alloc, dir, .{});
    defer env.stop();

    const addr = try std.Io.net.IpAddress.parse("127.0.0.1", env.port);

    // Consumer
    var consumer = try TestConn.connect(addr);
    defer consumer.close();
    try sendHello(consumer, alloc, .consumer, "", 1);
    const c_hello = try readFrame(consumer, alloc);
    defer alloc.free(c_hello.body_owned);
    try testing.expectEqual(protocol.Opcode.hello_ok, c_hello.f.opcode);

    // Subscribe
    var sw = codec.Writer.init(alloc);
    defer sw.deinit();
    try sw.begin();
    try sw.putString(.queue, "q");
    try sw.putU16(.concurrency, 10);
    try sendFrame(consumer, .{ .opcode = .subscribe, .corr_id = 2, .body = sw.finish() });
    const sub_ok = try readFrame(consumer, alloc);
    defer alloc.free(sub_ok.body_owned);
    try testing.expectEqual(protocol.Opcode.subscribe_ok, sub_ok.f.opcode);

    // Producer (separate conn)
    var producer = try TestConn.connect(addr);
    defer producer.close();
    try sendHello(producer, alloc, .producer, "", 1);
    const p_hello = try readFrame(producer, alloc);
    defer alloc.free(p_hello.body_owned);

    var pw = codec.Writer.init(alloc);
    defer pw.deinit();
    try pw.begin();
    try pw.putString(.queue, "q");
    try pw.putBytes(.payload, "ping");
    try sendFrame(producer, .{ .opcode = .push, .corr_id = 9, .body = pw.finish() });
    const push_resp = try readFrame(producer, alloc);
    defer alloc.free(push_resp.body_owned);
    try testing.expectEqual(protocol.Opcode.push_ok, push_resp.f.opcode);

    // Consumer should receive DELIVER (give dispatcher a moment)
    const deliv = try readFrame(consumer, alloc);
    defer alloc.free(deliv.body_owned);
    try testing.expectEqual(protocol.Opcode.deliver, deliv.f.opcode);

    // Parse job_id + payload
    var rr = try codec.Reader.init(deliv.body_owned);
    var job_id: u64 = 0;
    var payload: []const u8 = "";
    while (try rr.next()) |field| {
        switch (codec.Tag.fromU8(field.tag) orelse continue) {
            .job_id => job_id = try codec.readU64(field.value),
            .payload => payload = field.value,
            else => {},
        }
    }
    try testing.expect(job_id > 0);
    try testing.expectEqualStrings("ping", payload);

    // ACK
    var aw = codec.Writer.init(alloc);
    defer aw.deinit();
    try aw.begin();
    try aw.putU64(.job_id, job_id);
    try sendFrame(consumer, .{ .opcode = .ack, .corr_id = 3, .body = aw.finish() });
    const ack_resp = try readFrame(consumer, alloc);
    defer alloc.free(ack_resp.body_owned);
    try testing.expectEqual(protocol.Opcode.ack_ok, ack_resp.f.opcode);

    // Engine should be empty
    const d = env.eng.queueDepth("q");
    try testing.expectEqual(@as(usize, 0), d.total);
}

test "server: disconnect reclaims in-flight job" {
    const alloc = testing.allocator;
    var path_buf: [128]u8 = undefined;
    const dir = try tmpDirPath(&path_buf);
    defer removeTree(dir);

    var env = try TestEnv.start(alloc, dir, .{});
    defer env.stop();

    const addr = try std.Io.net.IpAddress.parse("127.0.0.1", env.port);

    // Push first (no consumer yet)
    var producer = try TestConn.connect(addr);
    defer producer.close();
    try sendHello(producer, alloc, .producer, "", 1);
    const ph = try readFrame(producer, alloc);
    defer alloc.free(ph.body_owned);
    var pw = codec.Writer.init(alloc);
    defer pw.deinit();
    try pw.begin();
    try pw.putString(.queue, "q2");
    try pw.putBytes(.payload, "x");
    try sendFrame(producer, .{ .opcode = .push, .corr_id = 1, .body = pw.finish() });
    const push_resp = try readFrame(producer, alloc);
    defer alloc.free(push_resp.body_owned);

    // Consumer 1 subscribes, gets DELIVER, then disconnects without ACK
    {
        var c1 = try TestConn.connect(addr);
        try sendHello(c1, alloc, .consumer, "", 1);
        const ch = try readFrame(c1, alloc);
        defer alloc.free(ch.body_owned);

        var sw = codec.Writer.init(alloc);
        defer sw.deinit();
        try sw.begin();
        try sw.putString(.queue, "q2");
        try sw.putU16(.concurrency, 1);
        try sendFrame(c1, .{ .opcode = .subscribe, .corr_id = 2, .body = sw.finish() });
        const sub_ok = try readFrame(c1, alloc);
        defer alloc.free(sub_ok.body_owned);

        const deliv = try readFrame(c1, alloc);
        defer alloc.free(deliv.body_owned);
        try testing.expectEqual(protocol.Opcode.deliver, deliv.f.opcode);
        // Close without ack → forced reclaim
        c1.close();
    }
    // Give server thread time to detect close + reclaim
    @import("testutil.zig").sleepMs(50);

    // Consumer 2 subscribes, gets same job re-delivered
    var c2 = try TestConn.connect(addr);
    defer c2.close();
    try sendHello(c2, alloc, .consumer, "", 1);
    const ch2 = try readFrame(c2, alloc);
    defer alloc.free(ch2.body_owned);

    var sw2 = codec.Writer.init(alloc);
    defer sw2.deinit();
    try sw2.begin();
    try sw2.putString(.queue, "q2");
    try sw2.putU16(.concurrency, 1);
    try sendFrame(c2, .{ .opcode = .subscribe, .corr_id = 2, .body = sw2.finish() });
    const sub_ok2 = try readFrame(c2, alloc);
    defer alloc.free(sub_ok2.body_owned);

    const deliv2 = try readFrame(c2, alloc);
    defer alloc.free(deliv2.body_owned);
    try testing.expectEqual(protocol.Opcode.deliver, deliv2.f.opcode);

    // Parse + ack
    var rr = try codec.Reader.init(deliv2.body_owned);
    var jid: u64 = 0;
    while (try rr.next()) |field| {
        if ((codec.Tag.fromU8(field.tag) orelse continue) == .job_id) {
            jid = try codec.readU64(field.value);
        }
    }
    var aw = codec.Writer.init(alloc);
    defer aw.deinit();
    try aw.begin();
    try aw.putU64(.job_id, jid);
    try sendFrame(c2, .{ .opcode = .ack, .corr_id = 3, .body = aw.finish() });
    const ack_resp = try readFrame(c2, alloc);
    defer alloc.free(ack_resp.body_owned);
    try testing.expectEqual(protocol.Opcode.ack_ok, ack_resp.f.opcode);
}

test "server: op before hello rejected" {
    const alloc = testing.allocator;
    var path_buf: [128]u8 = undefined;
    const dir = try tmpDirPath(&path_buf);
    defer removeTree(dir);

    var env = try TestEnv.start(alloc, dir, .{});
    defer env.stop();

    const addr = try std.Io.net.IpAddress.parse("127.0.0.1", env.port);
    var stream = try TestConn.connect(addr);
    defer stream.close();

    // Send subscribe before HELLO
    try sendFrame(stream, .{ .opcode = .subscribe, .corr_id = 99 });

    const r = try readFrame(stream, alloc);
    defer alloc.free(r.body_owned);
    try testing.expectEqual(protocol.Opcode.err, r.f.opcode);
}
