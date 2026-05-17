import { EventEmitter } from "node:events";
import { Socket, connect as netConnect } from "node:net";
import { BodyReader, BodyWriter, readString, readU16 } from "./codec.js";
import { encodeFrame, Frame, FrameParser } from "./frame.js";
import { ErrorCode, Opcode, Role, Tag, ZqeError } from "./protocol.js";

export interface ConnectionOptions {
  host?: string;
  port?: number;
  authToken?: string;
  role?: Role;
  clientName?: string;
  connectTimeoutMs?: number;
  pingIntervalMs?: number;
  /** Auto-reconnect on disconnect. Default true. */
  reconnect?: boolean;
  /** Initial backoff delay before first reconnect attempt, ms. */
  reconnectMinDelayMs?: number;
  /** Cap on backoff delay between attempts, ms. */
  reconnectMaxDelayMs?: number;
}

interface Pending {
  resolve: (f: Frame) => void;
  reject: (e: Error) => void;
  opcode: Opcode;
  body?: Uint8Array;
}

type Resumer = () => Promise<void>;

/**
 * Persistent framed TCP connection to ZQE engine.
 * Auto HELLO on connect. Handles correlation id ↔ reply matching.
 *
 * Emits:
 *   - `connect`  — successful connect (initial or after reconnect)
 *   - `deliver`  — server-initiated DELIVER frame
 *   - `revoke`   — server-initiated REVOKE frame
 *   - `event`    — server-initiated EVENT frame
 *   - `close`    — socket closed (may still reconnect)
 *   - `error`    — non-fatal protocol error
 */
export class Connection extends EventEmitter {
  private socket: Socket | null = null;
  private parser = new FrameParser();
  private nextCorr = 1n;
  private pending = new Map<bigint, Pending>();
  private connectedP: Promise<void> | null = null;
  private closed = false;
  private pingTimer: NodeJS.Timeout | null = null;
  private reconnectTimer: NodeJS.Timeout | null = null;
  private resumers: Resumer[] = [];
  private attempt = 0;

  readonly opts: Required<ConnectionOptions>;

  constructor(opts: ConnectionOptions = {}) {
    super();
    this.opts = {
      host: opts.host ?? "127.0.0.1",
      port: opts.port ?? 7777,
      authToken: opts.authToken ?? "",
      role: opts.role ?? Role.BOTH,
      clientName: opts.clientName ?? "zqe-node",
      connectTimeoutMs: opts.connectTimeoutMs ?? 5000,
      pingIntervalMs: opts.pingIntervalMs ?? 15_000,
      reconnect: opts.reconnect ?? true,
      reconnectMinDelayMs: opts.reconnectMinDelayMs ?? 200,
      reconnectMaxDelayMs: opts.reconnectMaxDelayMs ?? 10_000,
    };
  }

  /** Register a resumer that runs after a successful (re)connect. Used by Worker for SUBSCRIBE. */
  registerResumer(r: Resumer): void {
    this.resumers.push(r);
  }

  /** Lazy connect on first use. */
  async ensureConnected(): Promise<void> {
    if (this.socket && !this.closed) return;
    if (this.connectedP) return this.connectedP;
    this.connectedP = this.doConnect();
    try {
      await this.connectedP;
    } finally {
      this.connectedP = null;
    }
  }

  private async doConnect(): Promise<void> {
    if (this.closed) throw new Error("connection closed");
    const socket = netConnect({ host: this.opts.host, port: this.opts.port });
    socket.setNoDelay(true);
    socket.setKeepAlive(true, 60_000);
    this.socket = socket;
    this.parser = new FrameParser();

    await new Promise<void>((resolve, reject) => {
      const t = setTimeout(() => {
        socket.destroy(new Error("connect timeout"));
        reject(new Error("connect timeout"));
      }, this.opts.connectTimeoutMs);
      socket.once("connect", () => {
        clearTimeout(t);
        resolve();
      });
      socket.once("error", (e) => {
        clearTimeout(t);
        reject(e);
      });
    });

    socket.on("data", (b) => this.onData(b));
    socket.on("close", () => this.onSocketClose(new Error("socket closed")));
    socket.on("error", (e) => this.onSocketClose(e));

    // HELLO
    const w = new BodyWriter()
      .putString(Tag.CLIENT_NAME, this.opts.clientName)
      .putU8(Tag.ROLE, this.opts.role)
      .putString(Tag.AUTH_TOKEN, this.opts.authToken);
    const reply = await this.sendAndAwaitRaw(Opcode.HELLO, w.build());
    if (reply.opcode !== Opcode.HELLO_OK) {
      throw new Error(`unexpected hello reply opcode 0x${reply.opcode.toString(16)}`);
    }

    if (this.opts.pingIntervalMs > 0) {
      this.pingTimer = setInterval(() => {
        this.ping().catch(() => {});
      }, this.opts.pingIntervalMs);
    }

    this.attempt = 0;
    this.emit("connect");

    // Run resumers (re-SUBSCRIBE, etc)
    for (const r of this.resumers) {
      try {
        await r();
      } catch (e) {
        this.emit("error", e);
      }
    }
  }

  private onData(chunk: Uint8Array) {
    this.parser.feed(chunk);
    try {
      let f: Frame | null;
      while ((f = this.parser.pop())) {
        this.onFrame(f);
      }
    } catch (e) {
      this.onSocketClose(e instanceof Error ? e : new Error(String(e)));
    }
  }

  private onFrame(f: Frame) {
    if (f.opcode === Opcode.DELIVER) {
      this.emit("deliver", f);
      return;
    }
    if (f.opcode === Opcode.REVOKE) {
      this.emit("revoke", f);
      return;
    }
    if (f.opcode === Opcode.EVENT) {
      this.emit("event", f);
      return;
    }
    const p = this.pending.get(f.corrId);
    if (!p) return; // unsolicited; ignore
    this.pending.delete(f.corrId);
    if (f.opcode === Opcode.ERROR) {
      const map = f.body ? new BodyReader(f.body).asMap() : new Map();
      const code = map.has(Tag.ERROR_CODE)
        ? (readU16(map.get(Tag.ERROR_CODE)!) as ErrorCode)
        : ErrorCode.INTERNAL;
      const msg = map.has(Tag.ERROR_MSG) ? readString(map.get(Tag.ERROR_MSG)!) : "error";
      p.reject(new ZqeError(code, msg));
    } else {
      p.resolve(f);
    }
  }

  private onSocketClose(err: Error) {
    if (this.pingTimer) clearInterval(this.pingTimer);
    this.pingTimer = null;
    for (const [, p] of this.pending) p.reject(err);
    this.pending.clear();
    this.socket?.destroy();
    this.socket = null;
    this.emit("close", err);

    if (this.closed || !this.opts.reconnect) return;
    this.scheduleReconnect();
  }

  private scheduleReconnect() {
    if (this.reconnectTimer || this.closed) return;
    const base = this.opts.reconnectMinDelayMs;
    const cap = this.opts.reconnectMaxDelayMs;
    const delay = Math.min(cap, base * Math.pow(2, this.attempt));
    this.attempt++;
    const jitter = Math.floor(Math.random() * Math.floor(delay / 4));
    this.reconnectTimer = setTimeout(() => {
      this.reconnectTimer = null;
      this.doConnect().catch(() => {
        // Will re-schedule via onSocketClose path
        this.scheduleReconnect();
      });
    }, delay + jitter);
  }

  /** Send a frame, await reply. Auto-connects if not yet connected. */
  async sendAndAwait(opcode: Opcode, body?: Uint8Array): Promise<Frame> {
    await this.ensureConnected();
    return this.sendAndAwaitRaw(opcode, body);
  }

  private async sendAndAwaitRaw(opcode: Opcode, body?: Uint8Array): Promise<Frame> {
    const corrId = this.nextCorr++;
    const frame = encodeFrame({ opcode, corrId, body });
    return new Promise<Frame>((resolve, reject) => {
      this.pending.set(corrId, { resolve, reject, opcode, body });
      if (!this.socket) {
        this.pending.delete(corrId);
        reject(new Error("not connected"));
        return;
      }
      this.socket.write(frame, (err) => {
        if (err) {
          this.pending.delete(corrId);
          reject(err);
        }
      });
    });
  }

  /** Fire and forget. */
  async send(opcode: Opcode, body?: Uint8Array): Promise<void> {
    await this.ensureConnected();
    const corrId = this.nextCorr++;
    const frame = encodeFrame({ opcode, corrId, body });
    await new Promise<void>((resolve, reject) =>
      this.socket!.write(frame, (e) => (e ? reject(e) : resolve())),
    );
  }

  async ping(): Promise<void> {
    const nonce = new Uint8Array(8);
    new DataView(nonce.buffer).setBigUint64(0, BigInt(Date.now()), true);
    await this.sendAndAwait(Opcode.PING, nonce);
  }

  async quit(): Promise<void> {
    this.closed = true;
    if (this.reconnectTimer) {
      clearTimeout(this.reconnectTimer);
      this.reconnectTimer = null;
    }
    if (this.socket) {
      try {
        await this.sendAndAwaitRaw(Opcode.QUIT).catch(() => {});
      } catch {
        // ignore
      }
    }
    this.close();
  }

  close(): void {
    this.closed = true;
    if (this.reconnectTimer) {
      clearTimeout(this.reconnectTimer);
      this.reconnectTimer = null;
    }
    if (this.pingTimer) {
      clearInterval(this.pingTimer);
      this.pingTimer = null;
    }
    for (const [, p] of this.pending) p.reject(new Error("closed"));
    this.pending.clear();
    this.socket?.destroy();
    this.socket = null;
  }
}
