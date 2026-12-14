export class SiloError extends Error {
  constructor(message: string) {
    super(message);
    this.name = new.target.name;
  }
}

export class SiloAPIError extends SiloError {
  readonly statusCode: number;
  readonly code: string;
  readonly apiMessage: string;
  readonly shouldRetry: boolean | null;
  readonly retryAfter: number | null;

  constructor(opts: {
    statusCode: number;
    code?: string;
    message?: string;
    shouldRetry?: boolean | null;
    retryAfter?: number | null;
  }) {
    const code = opts.code ?? "";
    const msg = opts.message ?? "";
    super(code ? `${code}: ${msg}` : `silo HTTP ${opts.statusCode}`);
    this.statusCode = opts.statusCode;
    this.code = code;
    this.apiMessage = msg;
    this.shouldRetry = opts.shouldRetry ?? null;
    this.retryAfter = opts.retryAfter ?? null;
  }
}

export class GuestRPCError extends SiloError {
  readonly errorCode: string;
  readonly params: Record<string, unknown>;

  constructor(errorCode: string, message: string, params: Record<string, unknown> = {}) {
    super(`${errorCode || "internal"}: ${message}`);
    this.errorCode = errorCode || "internal";
    this.params = { ...params };
  }
}

export class SiloTransportError extends SiloError {}

export class StreamOverflowError extends SiloError {}

export interface RetryPolicyOptions {
  maxAttempts?: number;
  baseDelayMs?: number;
  maxDelayMs?: number;
}

export class RetryPolicy {
  readonly maxAttempts: number;
  readonly baseDelayMs: number;
  readonly maxDelayMs: number;

  constructor(opts: RetryPolicyOptions = {}) {
    this.maxAttempts = opts.maxAttempts ?? 3;
    this.baseDelayMs = opts.baseDelayMs ?? 250;
    this.maxDelayMs = opts.maxDelayMs ?? 5000;
  }

  canRetry(err: SiloAPIError, method: string, idempotencyKey?: string): boolean {
    if (err.shouldRetry !== true || err.code === "result_unknown") {
      return false;
    }
    const upper = method.toUpperCase();
    if (upper === "GET" || upper === "HEAD") {
      return true;
    }
    return Boolean(idempotencyKey);
  }

  delayMs(attempt: number, retryAfterSec: number | null): number {
    if (retryAfterSec !== null && retryAfterSec >= 0) {
      return Math.min(retryAfterSec * 1000, this.maxDelayMs);
    }
    return Math.min(this.baseDelayMs * Math.pow(2, Math.max(0, attempt - 1)), this.maxDelayMs);
  }
}
