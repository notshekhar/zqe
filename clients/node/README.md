# zqe — Node SDK

BullMQ-style client for the ZQE queue engine. Framed TCP, JSON payload, auto-reconnect, push-based delivery.

## Install

```bash
npm install zqe
```

## Producer (`Queue`)

```ts
import { Queue } from "zqe";

const queue = new Queue("emails", {
  connection: { host: "127.0.0.1", port: 7777 },
});

await queue.add("send", { to: "foo@bar.com" }, {
  priority: 0,            // lower = higher priority; default 0 (FIFO)
  delay: 1000,            // ms before becoming ready
  attempts: 5,            // max retries
  backoff: { type: "exponential", delay: 1000, cap: 60_000 },
  lease: 30_000,          // ms before lease expires (visibility timeout)
  jobId: "stable-key-1",  // idempotency: same key within TTL → existing job_id
  partitionKey: "user:42", // for sticky routing (v2)
  ttl: 3_600_000,         // drop if not started in 1h
});

await queue.addBulk([
  { name: "send", data: { to: "a@x.com" } },
  { name: "send", data: { to: "b@x.com" }, opts: { priority: 1 } },
]);

await queue.close();
```

## Worker (`Worker`)

```ts
import { Worker } from "zqe";

const worker = new Worker(
  "emails",
  async (job) => {
    console.log(job.id, job.name, job.data);
    if (job.data.slow) await job.extend(60_000); // manually bump lease
  },
  {
    connection: { host: "127.0.0.1", port: 7777 },
    concurrency: 10,
    autoExtendIntervalMs: 10_000, // auto-extend lease every 10s (default leaseMs/2)
    autoExtendByMs: 30_000,        // by 30s each time (default leaseMs)
  },
);

worker.on("ready",     ()            => console.log("subscribed"));
worker.on("completed", (job, result) => console.log("done", job.id));
worker.on("failed",    (job, err)    => console.error("failed", job.id, err));

process.on("SIGINT", async () => {
  await worker.close();
  process.exit(0);
});
```

The worker handler can throw — the SDK sends `NACK` with `retry=true` and the engine
applies exponential backoff (or routes to the DLQ when `max_attempts` is reached).

## Auto-reconnect

The underlying `Connection` reconnects on disconnect with exponential backoff (200ms → 10s).
Subscriptions are re-issued on every successful (re)connect, so workers resume automatically.

```ts
const conn = new Connection({
  host, port,
  reconnect: true,                 // default
  reconnectMinDelayMs: 200,
  reconnectMaxDelayMs: 10_000,
});

conn.on("connect", () => console.log("connected"));
conn.on("close",   (err) => console.warn("closed:", err.message));
```

## Admin

Engine ops (pause / resume / drain / purge / stats). Requires admin role; supply
matching `authToken` if the engine is configured with one.

```ts
import { AdminClient } from "zqe";

const admin = new AdminClient({ connection: { host, port } });

await admin.pause("emails");
await admin.resume("emails");
await admin.drain("emails");        // stop accepting PUSH, keep dispatching
const removed = await admin.purge("emails");
const stats = await admin.stats();  // [{ name, waiting, delayed, active, dlq, ... }]

await admin.close();
```

## Errors

```ts
import { ZqeError, ErrorCode } from "zqe";

try {
  await queue.add(...);
} catch (e) {
  if (e instanceof ZqeError && e.code === ErrorCode.QUEUE_FULL) { ... }
}
```

Error codes: `BAD_FRAME`, `AUTH_FAIL`, `UNKNOWN_OP`, `QUEUE_NOT_FOUND`, `QUEUE_FULL`,
`NOT_SUBSCRIBED`, `JOB_NOT_FOUND`, `NOT_OWNER`, `INTERNAL`, `RATE_LIMITED`,
`TOO_LARGE`, `DUPLICATE`, `SHUTTING_DOWN`, `LEASE_EXPIRED`.

## Wire protocol

Length-prefixed binary frames over TCP. See `trd/04-tcp-protocol.md` in the repo for the spec.
The SDK matches it byte-for-byte (CRC32C / iSCSI poly).

## Status

| Feature | API | Server |
|---|---|---|
| Queue.add / addBulk | ✅ | ✅ |
| Worker subscribe + deliver | ✅ | ✅ |
| ack / nack / extend | ✅ | ✅ |
| Auto-reconnect + resume | ✅ | n/a |
| Auto-extend lease | ✅ | ✅ |
| AdminClient (pause/resume/drain/purge/stats) | ✅ | ✅ |
| Heartbeat (client PING) | ✅ | ✅ |
| Idempotency keys | ✅ | ✅ |
| Rate limit + max depth + payload size | (engine-side) | ✅ |
| Repeatable / cron jobs | ⏳ | ⏳ v2 |
| Job dependencies | ⏳ | ⏳ v2 |
