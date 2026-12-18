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

const summaries: Record<ErrorCode, string> = {
  InvalidInput: "invalid input",
  Unauthenticated: "authentication required",
  Forbidden: "permission denied",
  NotFound: "resource not found",
  Conflict: "request conflicts with current state",
  Incompatible: "incompatible resource",
  Exhausted: "capacity exhausted",
  Unavailable: "temporarily unavailable",
  OutcomeUnknown: "operation outcome unknown",
  Internal: "internal error",
};

function safeId(value: unknown): string | undefined {
  return typeof value === "string" && /^[A-Za-z0-9_-]{1,128}$/.test(value) ? value : undefined;
}

// Project only public fields. A proxy's error text can contain credentials.
export function responseError(status: number, body: Partial<APIErrorPayload>): SiloAPIError {
  const { code, recovery, retry_after_ms: delay } = body;
  if (status < 400 || typeof code !== "string" || !Object.hasOwn(summaries, code)) {
    throw new SiloTransportError("Invalid Silo error response");
  }
  const retryable = code === ErrorCode.Exhausted || code === ErrorCode.Unavailable;
  const unknown = code === ErrorCode.OutcomeUnknown;
  const expected = retryable ? RecoveryClass.Retryable :
    unknown ? RecoveryClass.OutcomeUnknown : RecoveryClass.NonRetryable;
  if (recovery !== expected) throw new SiloTransportError("Invalid recovery class");
  return new SiloAPIError({
    code, recovery, message: summaries[code],
    request_id: safeId(body.request_id),
    target_id: unknown ? safeId(body.target_id) : undefined,
    retry_after_ms: retryable && typeof delay === "number" && Number.isSafeInteger(delay) && delay >= 0 ? delay : undefined,
  }, status);
}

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
  return err instanceof SiloAPIError && (code === undefined || err.code === code);
}

export function isRetryable(err: unknown): boolean {
  return isAPIError(err) && err.recovery === RecoveryClass.Retryable &&
    (err.code === ErrorCode.Exhausted || err.code === ErrorCode.Unavailable);
}

export function isOutcomeUnknown(err: unknown): boolean {
  return isAPIError(err) && (err.code === ErrorCode.OutcomeUnknown || err.recovery === RecoveryClass.OutcomeUnknown);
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
    if (!Number.isSafeInteger(this.maxAttempts) || this.maxAttempts < 1 ||
        !Number.isFinite(this.baseDelayMs) || this.baseDelayMs < 0 ||
        !Number.isFinite(this.maxDelayMs) || this.maxDelayMs < 0 || this.maxDelayMs > 2147483647) {
      throw new RangeError("Invalid retry policy");
    }
  }

  canRetry(err: unknown, attempt: number, hasIdempotencyKey: boolean, isReadOnly: boolean): boolean {
    return attempt >= 0 && attempt + 1 < this.maxAttempts && (isReadOnly || hasIdempotencyKey) && isRetryable(err);
  }

  delayMs(err: unknown, attempt: number): number {
    const hint = isAPIError(err) ? err.retryAfterMs ?? 0 : 0;
    return Math.min(this.maxDelayMs, Math.max(hint, this.baseDelayMs * 2 ** attempt));
  }
}
