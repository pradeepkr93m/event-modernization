import { sleep } from './env.js';

/**
 * In-process fault switch, driven over HTTP by tools/fault.ts. Lets the load tests
 * make a dependency slow or failing without restarting anything. A hard outage
 * ("service down for 60s") is done by stopping the container instead.
 */
export interface FaultConfig {
  latencyMs: number;
  errorRate: number; // 0..1
  until: number; // epoch ms; 0 = no expiry
}

export class FaultInjector {
  private cfg: FaultConfig = { latencyMs: 0, errorRate: 0, until: 0 };

  set(partial: Partial<FaultConfig> & { durationMs?: number }): FaultConfig {
    const { durationMs, ...rest } = partial;
    this.cfg = { ...this.cfg, ...rest, until: durationMs ? Date.now() + durationMs : 0 };
    return this.get();
  }

  clear(): void {
    this.cfg = { latencyMs: 0, errorRate: 0, until: 0 };
  }

  get(): FaultConfig {
    if (this.cfg.until && Date.now() > this.cfg.until) this.clear();
    return { ...this.cfg };
  }

  /** Call at the point where the simulated dependency would be hit. */
  async apply(where: string): Promise<void> {
    const c = this.get();
    if (c.latencyMs > 0) await sleep(c.latencyMs);
    if (c.errorRate > 0 && Math.random() < c.errorRate) {
      throw new InjectedFault(`injected fault in ${where}`);
    }
  }
}

export class InjectedFault extends Error {
  readonly transient = true;
}
