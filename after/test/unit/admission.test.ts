import { describe, expect, it } from 'vitest';
import { AdmissionController } from '../../lib/admission.js';
import { Semaphore } from '../../lib/semaphore.js';

describe('AdmissionController', () => {
  it('starts shedding at the high watermark and stops only below the low one', () => {
    const a = new AdmissionController(1000, 200);
    a.update(999);
    expect(a.isShedding).toBe(false);
    a.update(1000);
    expect(a.isShedding).toBe(true);
    a.update(500); // between watermarks: stay shedding (no flapping)
    expect(a.isShedding).toBe(true);
    a.update(200);
    expect(a.isShedding).toBe(false);
    a.update(500); // between watermarks again: stay open
    expect(a.isShedding).toBe(false);
  });
  it('rejects inverted watermarks', () => {
    expect(() => new AdmissionController(10, 20)).toThrow();
  });
});

describe('Semaphore', () => {
  it('never runs more than the limit at once', async () => {
    const sem = new Semaphore(3);
    let active = 0;
    let peak = 0;
    await Promise.all(
      Array.from({ length: 20 }, () =>
        sem.run(async () => {
          active++;
          peak = Math.max(peak, active);
          await new Promise((r) => setTimeout(r, 5));
          active--;
        }),
      ),
    );
    expect(peak).toBe(3);
    expect(sem.inUse).toBe(0);
  });
  it('releases the slot when the task throws', async () => {
    const sem = new Semaphore(1);
    await expect(sem.run(async () => Promise.reject(new Error('boom')))).rejects.toThrow('boom');
    await expect(sem.run(async () => 'ok')).resolves.toBe('ok');
  });
});
