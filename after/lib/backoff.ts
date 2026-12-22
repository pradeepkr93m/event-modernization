export interface RetryPolicy {
  /** Total attempts including the first delivery. */
  maxAttempts: number;
  baseMs: number;
  maxMs: number;
}

/**
 * Delay before attempt `n` (n >= 2): exponential, capped, with "equal jitter"
 * (half fixed, half random) so a burst of failures does not retry in lockstep.
 */
export function backoffMs(attempt: number, p: Pick<RetryPolicy, 'baseMs' | 'maxMs'>, rand: () => number = Math.random): number {
  const exp = Math.min(p.maxMs, p.baseMs * 2 ** Math.max(0, attempt - 2));
  return Math.round(exp / 2 + rand() * (exp / 2));
}

/** Errors that will never succeed on retry (bad payload, business rule violation) go straight to the DLQ. */
export class PermanentError extends Error {
  readonly permanent = true;
}

export function isPermanent(err: unknown): boolean {
  return Boolean(err && typeof err === 'object' && 'permanent' in err && (err as { permanent: unknown }).permanent === true);
}
