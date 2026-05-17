test {
    _ = @import("wal/wal_test.zig");
    _ = @import("engine_test.zig");
    _ = @import("snapshot_test.zig");
    _ = @import("server_test.zig");
    _ = @import("scheduler_test.zig");
    _ = @import("dlq_test.zig");
    _ = @import("admin_test.zig");
    _ = @import("limits_test.zig");
    _ = @import("chaos_test.zig");
}
