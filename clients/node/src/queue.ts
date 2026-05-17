import { BodyReader, BodyWriter, readU64 } from "./codec.js";
import { Connection, ConnectionOptions } from "./connection.js";
import { Opcode, Role, Tag } from "./protocol.js";

export interface ConnectionConfig extends ConnectionOptions {}

export interface QueueOptions {
  connection: ConnectionConfig | Connection;
}

export interface JobsOptions {
  /** Higher priority dispatched first. Lower numeric value = higher priority. Default 0 (FIFO). */
  priority?: number;
  /** Delay before becoming ready, in milliseconds. */
  delay?: number;
  /** Max attempts before DLQ. */
  attempts?: number;
  /** Backoff config. */
  backoff?: { type?: "exponential" | "fixed" | "linear"; delay?: number; cap?: number };
  /** Lease (visibility timeout) in ms. */
  lease?: number;
  /** TTL — drop if not started in this window. */
  ttl?: number;
  /** Idempotency key (dedupe within TTL). */
  jobId?: string;
  /** Partition key for sticky routing (v2). */
  partitionKey?: string;
}

/**
 * BullMQ-style Queue. Producer-side API.
 *
 * ```ts
 * const queue = new Queue('emails', { connection: { host, port } });
 * await queue.add('send', { to: 'foo@bar.com' });
 * ```
 */
export class Queue {
  readonly name: string;
  readonly connection: Connection;
  private ownsConnection: boolean;

  constructor(name: string, opts: QueueOptions) {
    this.name = name;
    if (opts.connection instanceof Connection) {
      this.connection = opts.connection;
      this.ownsConnection = false;
    } else {
      this.connection = new Connection({ ...opts.connection, role: Role.PRODUCER });
      this.ownsConnection = true;
    }
  }

  /**
   * Enqueue a job. Returns the job id (bigint).
   *
   * @param name  Job name. Available to workers via `job.name` (for routing/handler selection).
   * @param data  Arbitrary payload, serialized as JSON.
   * @param opts  Job options (priority, delay, attempts, etc.)
   */
  async add(name: string, data: unknown, opts: JobsOptions = {}): Promise<bigint> {
    const payload = encodePayload(name, data);
    const w = new BodyWriter()
      .putString(Tag.QUEUE, this.name)
      .putBytes(Tag.PAYLOAD, payload);

    if (opts.priority !== undefined) w.putI32(Tag.PRIORITY, opts.priority);
    if (opts.delay !== undefined) w.putU32(Tag.DELAY_MS, opts.delay);
    if (opts.attempts !== undefined) w.putU16(Tag.MAX_ATTEMPTS, opts.attempts);
    if (opts.backoff?.delay !== undefined) w.putU32(Tag.BACKOFF_BASE, opts.backoff.delay);
    if (opts.backoff?.cap !== undefined) w.putU32(Tag.BACKOFF_CAP, opts.backoff.cap);
    if (opts.lease !== undefined) w.putU32(Tag.LEASE_MS, opts.lease);
    if (opts.ttl !== undefined) w.putU32(Tag.TTL_MS, opts.ttl);
    if (opts.jobId !== undefined) w.putString(Tag.IDEMPOTENCY_KEY, opts.jobId);
    if (opts.partitionKey !== undefined) w.putString(Tag.PARTITION_KEY, opts.partitionKey);

    const reply = await this.connection.sendAndAwait(Opcode.PUSH, w.build());
    if (reply.opcode !== Opcode.PUSH_OK || !reply.body) {
      throw new Error("unexpected push reply");
    }
    const map = new BodyReader(reply.body).asMap();
    const idBytes = map.get(Tag.JOB_ID);
    if (!idBytes) throw new Error("push reply missing job_id");
    return readU64(idBytes);
  }

  /** Enqueue many in parallel. Returns the resulting job ids. */
  async addBulk(
    items: { name: string; data: unknown; opts?: JobsOptions }[],
  ): Promise<bigint[]> {
    return Promise.all(items.map((it) => this.add(it.name, it.data, it.opts)));
  }

  async close(): Promise<void> {
    if (this.ownsConnection) await this.connection.quit();
  }
}

/** Encodes `{ name, data }` as JSON UTF-8. Workers will decode the same way. */
export function encodePayload(name: string, data: unknown): Uint8Array {
  const obj = { name, data };
  return new TextEncoder().encode(JSON.stringify(obj));
}

export function decodePayload(bytes: Uint8Array): { name: string; data: unknown } {
  const obj = JSON.parse(new TextDecoder().decode(bytes)) as { name: string; data: unknown };
  return obj;
}
