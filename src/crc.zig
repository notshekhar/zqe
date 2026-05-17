const std = @import("std");

pub fn crc32c(bytes: []const u8) u32 {
    return std.hash.crc.Crc32Iscsi.hash(bytes);
}

pub const Hasher = struct {
    inner: std.hash.crc.Crc32Iscsi = std.hash.crc.Crc32Iscsi.init(),

    pub fn update(self: *Hasher, bytes: []const u8) void {
        self.inner.update(bytes);
    }

    pub fn final(self: *Hasher) u32 {
        return self.inner.final();
    }
};
