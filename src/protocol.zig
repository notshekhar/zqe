const std = @import("std");

pub const wire_version: u8 = 1;
pub const magic: u16 = 0x5A51; // "ZQ"

pub const Opcode = enum(u8) {
    // Client → Server
    hello = 0x01,
    ping = 0x02,
    subscribe = 0x03,
    unsubscribe = 0x04,
    push = 0x05,
    ack = 0x06,
    nack = 0x07,
    extend = 0x08,
    quit = 0x09,
    get_job = 0x0A,
    list = 0x0B,
    pause_q = 0x0C,
    resume_q = 0x0D,
    drain = 0x0E,
    purge = 0x0F,
    stats = 0x10,
    create_queue = 0x11,
    delete_queue = 0x12,

    // Server → Client
    hello_ok = 0x80,
    pong = 0x81,
    subscribe_ok = 0x82,
    push_ok = 0x83,
    ack_ok = 0x84,
    nack_ok = 0x85,
    extend_ok = 0x86,
    deliver = 0x87,
    revoke = 0x88,
    stats_reply = 0x89,
    list_reply = 0x8A,
    get_job_reply = 0x8B,
    ok = 0x8C,
    event = 0x8D,
    err = 0xC8,

    pub fn fromU8(b: u8) ?Opcode {
        return std.meta.intToEnum(Opcode, b) catch null;
    }
};

pub const ErrorCode = enum(u16) {
    bad_frame = 1,
    auth_fail = 2,
    unknown_op = 3,
    queue_not_found = 4,
    queue_full = 5,
    not_subscribed = 6,
    job_not_found = 7,
    not_owner = 8,
    internal = 9,
    rate_limited = 10,
    too_large = 11,
    duplicate = 12,
    shutting_down = 13,
    lease_expired = 14,
};

pub const Role = enum(u8) {
    producer = 1,
    consumer = 2,
    admin = 3,
    both = 4,
};

pub const Flags = packed struct(u8) {
    compressed: bool = false,
    fire_and_forget: bool = false,
    more_frames: bool = false,
    _pad: u5 = 0,
};
