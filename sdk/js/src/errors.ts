export const ErrorCode = {
  InvalidInput: "InvalidInput",
  Unauthenticated: "Unauthenticated",
  Forbidden: "Forbidden",
  NotFound: "NotFound",
  Conflict: "Conflict",
  Incompatible: "Incompatible",
  Exhausted: "Exhausted",
  Unavailable: "Unavailable",
  OutcomeUnknown: "OutcomeUnknown",
  Internal: "Internal",
} as const;

export type ErrorCode = (typeof ErrorCode)[keyof typeof ErrorCode];

export const RecoveryClass = {
  Retryable: "Retryable",
  NonRetryable: "NonRetryable",
  OutcomeUnknown: "OutcomeUnknown",
} as const;

export type RecoveryClass = (typeof RecoveryClass)[keyof typeof RecoveryClass];

export const GuestErrorCode = {
  Invalid: "invalid",
  NotFound: "not_found",
  Conflict: "conflict",
  ResourceExhausted: "resource_exhausted",
  Quiesced: "quiesced",
  Unauthorized: "unauthorized",
  Internal: "internal",
} as const;

export type GuestErrorCode = (typeof GuestErrorCode)[keyof typeof GuestErrorCode];

export interface APIErrorPayload {
  code: ErrorCode;
  recovery: RecoveryClass;
  message: string;
  target_id?: string;
  request_id?: string;
  retry_after_ms?: number;
}

export class SiloError extends Error {
  constructor(message: string, options?: ErrorOptions) {
    super(message, options);
    this.name = new.target.name;
  }
}

export class SiloAPIError extends SiloError {
  readonly code: ErrorCode;
  readonly recovery: RecoveryClass;
  readonly statusCode: number;
  readonly targetId?: string;
  readonly requestId?: string;
  readonly retryAfterMs?: number;

  constructor(payload: APIErrorPayload, statusCode: number) {
    super(`${payload.code}: ${payload.message}`);
    this.code = payload.code;
    this.recovery = payload.recovery;
    this.statusCode = statusCode;
    this.targetId = payload.target_id;
    this.requestId = payload.request_id;
    this.retryAfterMs = payload.retry_after_ms;
  }
}

export class SiloTransportError extends SiloError {}

/**
 * Raised by openPort when the server completes HTTP 101 upgrade with
 * X-Silo-Port-Status: refused because no guest process is listening on the
 * target loopback port. Strictly distinct from engine SiloAPIError values.
 */
export class WorkloadPortRefusedError extends SiloError {
  readonly port: number;

  constructor(port: number, message = `guest workload port ${port} refused`) {
    super(message);
    this.port = port;
  }
}

export class GuestRPCError extends SiloError {
  readonly code: GuestErrorCode;
  readonly params?: Record<string, unknown>;

  constructor(code: GuestErrorCode, message: string, params?: Record<string, unknown>) {
    super(`${code}: ${message}`);
    this.code = code;
    this.params = params;
  }
}

export class StreamOverflowError extends SiloError {}

export function isAPIError(err: unknown, code?: ErrorCode): err is SiloAPIError {
  throw new Error("unimplemented");
}

export function isRetryable(err: unknown): boolean {
  throw new Error("unimplemented");
}

export function isOutcomeUnknown(err: unknown): boolean {
  throw new Error("unimplemented");
}

export interface RetryPolicyOptions {
  maxAttempts?: number;
  baseDelayMs?: number;
  maxDelayMs?: number;
}

/**
 * RetryPolicy permits bounded backoff retries only when a request fails with
 * RecoveryClass.Retryable (Exhausted/Unavailable) and is either read-only or
 * carries an explicit Idempotency-Key. RecoveryClass.OutcomeUnknown is never
 * retried automatically.
 */
export class RetryPolicy {
  readonly maxAttempts: number;
  readonly baseDelayMs: number;
  readonly maxDelayMs: number;

  constructor(options: RetryPolicyOptions = {}) {
    this.maxAttempts = options.maxAttempts ?? 3;
    this.baseDelayMs = options.baseDelayMs ?? 100;
    this.maxDelayMs = options.maxDelayMs ?? 2000;
  }

  canRetry(err: unknown, attempt: number, hasIdempotencyKey: boolean, isReadOnly: boolean): boolean {
    throw new Error("unimplemented");
  }

  delayMs(err: unknown, attempt: number): number {
    throw new Error("unimplemented");
  }
}
