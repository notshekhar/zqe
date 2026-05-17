import { EventEmitter } from "node:events";
import { BodyReader, BodyWriter, readU16, readU32, readU64 } from "./codec.js";
import { Connection, ConnectionOptions } from "./connection.js";
import { decodePayload } from "./queue.js";
import { Frame } from "./frame.js";
import { Opcode, Role, Tag } from "./protocol.js";

export interface WorkerOptions {
  connection: ConnectionOptions | Connection;
  concurrency?: number;
  /** Automatically extend the lease at this interval (ms) while handler is running. Default: leaseMs/2. */
  autoExtendIntervalMs?: number;
  /** Each auto-extend adds this much time. Default: leaseMs. */
  autoExtendByMs?: number;
}

/**
 * Job handed to the worker processor.
 */
export interface Job<T = unknown> {
  id: bigint;
  name: string;
  data: T;
  attempt: number;
  maxAttempts: number;
  leaseMs: number;
  /** Manually extend the lease. */
  extend(additionalMs: number): Promise<void>;
}

export type Processor<T = unknown, R = unknown> = (job: Job<T>) => Promise<R> | R;

/**
 * BullMQ-style Worker. Subscribes to a queue and processes pushed jobs.
 *
 * Auto-reconnects (via the underlying Connection) and re-subscribes.
 * While a handler runs, the lease is auto-extended so long handlers don't get reclaimed.
 *
 * ```ts
 * const worker = new Worker('emails', async (job) => {
 *   await sendEmail(job.data);
 * }, { connection: { host, port }, concurrency: 10 });
 * ```
 */
export class Worker<T = unknown, R = unknown> extends EventEmitter {
  readonly name: string;
  readonly connection: Connection;
  private ownsConnection: boolean;
  private concurrency: number;
  private processor: Processor<T, R>;
  private inflight = 0;
  private running = false;
  private closed = false;
  private autoExtendIntervalMs?: number;
  private autoExtendByMs?: number;

  constructor(name: string, processor: Processor<T, R>, opts: WorkerOptions) {
    super();
    this.name = name;
    this.processor = processor;
    this.concurrency = Math.max(1, opts.concurrency ?? 10);
    this.autoExtendIntervalMs = opts.autoExtendIntervalMs;
    this.autoExtendByMs = opts.autoExtendByMs;
    if (opts.connection instanceof Connection) {
      this.connection = opts.connection;
      this.ownsConnection = false;
    } else {
      this.connection = new Connection({ ...opts.connection, role: Role.CONSUMER });
      this.ownsConnection = true;
    }
    this.connection.on("deliver", (f: Frame) => this.handleDeliver(f));
    // Re-subscribe on every (re)connect
    this.connection.registerResumer(async () => {
      const w = new BodyWriter()
        .putString(Tag.QUEUE, this.name)
        .putU16(Tag.CONCURRENCY, this.concurrency);
      await this.connection.sendAndAwait(Opcode.SUBSCRIBE, w.build());
      this.running = true;
      this.emit("ready");
    });
    // Trigger first connect
    void this.connection.ensureConnected().catch((e) => this.emit("error", e));
  }

  private async handleDeliver(f: Frame): Promise<void> {
    if (!f.body) return;
    const map = new BodyReader(f.body).asMap();
    const id = readU64(map.get(Tag.JOB_ID)!);
    const payload = map.get(Tag.PAYLOAD) ?? new Uint8Array(0);
    const decoded = decodePayload(payload);
    const attempt = map.has(Tag.ATTEMPT) ? readU16(map.get(Tag.ATTEMPT)!) : 0;
    const maxAttempts = map.has(Tag.MAX_ATTEMPTS) ? readU16(map.get(Tag.MAX_ATTEMPTS)!) : 0;
    const leaseMs = map.has(Tag.LEASE_MS) ? readU32(map.get(Tag.LEASE_MS)!) : 30_000;

    this.inflight++;

    const extendBy = this.autoExtendByMs ?? leaseMs;
    const extendInterval = this.autoExtendIntervalMs ?? Math.max(1000, Math.floor(leaseMs / 2));

    const extendOnce = async (additionalMs: number) => {
      const ew = new BodyWriter()
        .putU64(Tag.JOB_ID, id)
        .putU32(Tag.DELAY_MS, additionalMs);
      await this.connection.sendAndAwait(Opcode.EXTEND, ew.build());
    };

    const job: Job<T> = {
      id,
      name: decoded.name,
      data: decoded.data as T,
      attempt,
      maxAttempts,
      leaseMs,
      extend: extendOnce,
    };

    let extendTimer: NodeJS.Timeout | null = null;
    if (extendInterval > 0 && extendBy > 0) {
      extendTimer = setInterval(() => {
        extendOnce(extendBy).catch(() => {});
      }, extendInterval);
    }

    try {
      const result = await this.processor(job);
      const aw = new BodyWriter().putU64(Tag.JOB_ID, id);
      await this.connection.sendAndAwait(Opcode.ACK, aw.build());
      this.emit("completed", job, result);
    } catch (err: unknown) {
      const msg = err instanceof Error ? err.message : String(err);
      const nw = new BodyWriter()
        .putU64(Tag.JOB_ID, id)
        .putBool(Tag.RETRY, true)
        .putString(Tag.ERROR_MSG, msg);
      try {
        await this.connection.sendAndAwait(Opcode.NACK, nw.build());
      } catch {
        // ignore
      }
      this.emit("failed", job, err);
    } finally {
      if (extendTimer) clearInterval(extendTimer);
      this.inflight--;
    }
  }

  async close(): Promise<void> {
    if (this.closed) return;
    this.closed = true;
    while (this.inflight > 0) await new Promise((r) => setTimeout(r, 10));
    if (this.ownsConnection) await this.connection.quit();
  }

  get isRunning(): boolean {
    return this.running && !this.closed;
  }
}
