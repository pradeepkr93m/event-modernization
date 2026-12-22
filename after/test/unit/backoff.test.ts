import { describe, expect, it } from 'vitest';
import { backoffMs, isPermanent, PermanentError } from '../../lib/backoff.js';

describe('backoffMs', () => {
  const p = { baseMs: 1000, maxMs: 15_000 };
  it('doubles per attempt with equal jitter', () => {
    expect(backoffMs(2, p, () => 0)).toBe(500);
    expect(backoffMs(2, p, () => 1)).toBe(1000);
    expect(backoffMs(3, p, () => 1)).toBe(2000);
    expect(backoffMs(4, p, () => 1)).toBe(4000);
    expect(backoffMs(5, p, () => 0)).toBe(4000);
  });
  it('is capped at maxMs', () => {
    expect(backoffMs(20, p, () => 1)).toBe(15_000);
    expect(backoffMs(20, p, () => 0)).toBe(7_500);
  });
  it('never goes below half the exponential step', () => {
    for (let i = 0; i < 200; i++) {
      const d = backoffMs(3, p);
      expect(d).toBeGreaterThanOrEqual(1000);
      expect(d).toBeLessThanOrEqual(2000);
    }
  });
});

describe('isPermanent', () => {
  it('recognises PermanentError only', () => {
    expect(isPermanent(new PermanentError('x'))).toBe(true);
    expect(isPermanent(new Error('x'))).toBe(false);
    expect(isPermanent(undefined)).toBe(false);
  });
});
