import { BodyReader, BodyWriter, readString } from "./codec.js";
import { Connection, ConnectionOptions } from "./connection.js";
import { Opcode, Role, Tag } from "./protocol.js";

export interface QueueStats {
  name: string;
  paused: boolean;
  draining: boolean;
  waiting: number;
  delayed: number;
  priority: number;
  active: number;
  dlq: number;
  subscribers: number;
}

export interface AdminOptions {
  connection: ConnectionOptions | Connection;
}

/**
 * Admin client. Requires the engine to have `admin_token` configured and the
 * caller to supply the matching `authToken` in connection options.
 *
 * ```ts
 * const admin = new AdminClient({ connection: { host, port, authToken: 'secret' }});
 * await admin.pause('emails');
 * const stats = await admin.stats();
 * await admin.close();
 * ```
 */
export class AdminClient {
  private connection: Connection;
  private ownsConnection: boolean;

  constructor(opts: AdminOptions) {
    if (opts.connection instanceof Connection) {
      this.connection = opts.connection;
      this.ownsConnection = false;
    } else {
      this.connection = new Connection({ ...opts.connection, role: Role.ADMIN });
      this.ownsConnection = true;
    }
  }

  async pause(queue: string): Promise<void> {
    const w = new BodyWriter().putString(Tag.QUEUE, queue);
    await this.connection.sendAndAwait(Opcode.PAUSE_Q, w.build());
  }

  async resume(queue: string): Promise<void> {
    const w = new BodyWriter().putString(Tag.QUEUE, queue);
    await this.connection.sendAndAwait(Opcode.RESUME_Q, w.build());
  }

  async drain(queue: string): Promise<void> {
    const w = new BodyWriter().putString(Tag.QUEUE, queue);
    await this.connection.sendAndAwait(Opcode.DRAIN, w.build());
  }

  /** Purge ready+delayed+priority jobs. Returns count removed. */
  async purge(queue: string): Promise<number> {
    const w = new BodyWriter().putString(Tag.QUEUE, queue);
    const reply = await this.connection.sendAndAwait(Opcode.PURGE, w.build());
    if (!reply.body) return 0;
    const map = new BodyReader(reply.body).asMap();
    const v = map.get(Tag.DELIVER_COUNT);
    if (!v) return 0;
    const dv = new DataView(v.buffer, v.byteOffset, v.byteLength);
    return Number(dv.getBigUint64(0, true));
  }

  /** Snapshot of per-queue stats. */
  async stats(): Promise<QueueStats[]> {
    const reply = await this.connection.sendAndAwait(Opcode.STATS);
    if (!reply.body) return [];
    const map = new BodyReader(reply.body).asMap();
    const payload = map.get(Tag.PAYLOAD);
    if (!payload) return [];
    const json = readString(payload);
    return JSON.parse(json) as QueueStats[];
  }

  async close(): Promise<void> {
    if (this.ownsConnection) await this.connection.quit();
  }
}
