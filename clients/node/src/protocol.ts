/**
 * Wire protocol constants. Matches Zig src/protocol.zig + src/codec.zig.
 */

export const MAGIC = 0x5a51;
export const WIRE_VERSION = 1;

export enum Opcode {
  HELLO = 0x01,
  PING = 0x02,
  SUBSCRIBE = 0x03,
  UNSUBSCRIBE = 0x04,
  PUSH = 0x05,
  ACK = 0x06,
  NACK = 0x07,
  EXTEND = 0x08,
  QUIT = 0x09,
  GET_JOB = 0x0a,
  LIST = 0x0b,
  PAUSE_Q = 0x0c,
  RESUME_Q = 0x0d,
  DRAIN = 0x0e,
  PURGE = 0x0f,
  STATS = 0x10,
  CREATE_QUEUE = 0x11,
  DELETE_QUEUE = 0x12,

  HELLO_OK = 0x80,
  PONG = 0x81,
  SUBSCRIBE_OK = 0x82,
  PUSH_OK = 0x83,
  ACK_OK = 0x84,
  NACK_OK = 0x85,
  EXTEND_OK = 0x86,
  DELIVER = 0x87,
  REVOKE = 0x88,
  STATS_REPLY = 0x89,
  LIST_REPLY = 0x8a,
  GET_JOB_REPLY = 0x8b,
  OK = 0x8c,
  EVENT = 0x8d,
  ERROR = 0xc8,
}

export enum ErrorCode {
  BAD_FRAME = 1,
  AUTH_FAIL = 2,
  UNKNOWN_OP = 3,
  QUEUE_NOT_FOUND = 4,
  QUEUE_FULL = 5,
  NOT_SUBSCRIBED = 6,
  JOB_NOT_FOUND = 7,
  NOT_OWNER = 8,
  INTERNAL = 9,
  RATE_LIMITED = 10,
  TOO_LARGE = 11,
  DUPLICATE = 12,
  SHUTTING_DOWN = 13,
  LEASE_EXPIRED = 14,
}

export enum Role {
  PRODUCER = 1,
  CONSUMER = 2,
  ADMIN = 3,
  BOTH = 4,
}

export enum Tag {
  JOB_ID = 0x01,
  QUEUE = 0x02,
  PAYLOAD = 0x03,
  PRIORITY = 0x04,
  DELAY_MS = 0x05,
  MAX_ATTEMPTS = 0x06,
  BACKOFF_BASE = 0x07,
  BACKOFF_CAP = 0x08,
  LEASE_MS = 0x09,
  PARTITION_KEY = 0x0a,
  TTL_MS = 0x0b,
  IDEMPOTENCY_KEY = 0x0c,
  ATTEMPT = 0x0d,
  RETRY = 0x0e,
  ERROR_MSG = 0x0f,
  ENQUEUED_AT = 0x10,
  DELIVER_COUNT = 0x11,
  CONCURRENCY = 0x12,
  REASON = 0x13,
  STATE_U8 = 0x17,
  CLIENT_NAME = 0x18,
  ROLE = 0x19,
  AUTH_TOKEN = 0x1a,
  NONCE = 0x1b,
  ERROR_CODE = 0x1c,
  JOB_NAME = 0x1d,
  SERVER_VERSION = 0x1e,
  CONN_ID = 0x20,
  EXPIRES_AT = 0x21,
  RETRY_AT = 0x22,
  PROCESS_AT = 0x23,
  BACKOFF_TYPE = 0x24,
  SEQ = 0x25,
  CREATED_LSN = 0x26,
}

export class ZqeError extends Error {
  constructor(public code: ErrorCode, message: string, public retryable = false) {
    super(`ZQE[${ErrorCode[code]}]: ${message}`);
  }
}
