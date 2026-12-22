/**
 * Lag-based load shedding with hysteresis. When downstream consumers fall more than
 * `high` messages behind, the order API answers 429 (with Retry-After) instead of
 * accepting work it cannot finish in a reasonable time; it opens again only once lag
 * drops below `low`, so it does not flap around one threshold.
 */
export class AdmissionController {
  private shedding = false;

  constructor(
    private readonly high: number,
    private readonly low: number,
  ) {
    if (low > high) throw new Error('low watermark must be <= high watermark');
  }

  update(backlog: number): void {
    if (!this.shedding && backlog >= this.high) this.shedding = true;
    else if (this.shedding && backlog <= this.low) this.shedding = false;
  }

  get isShedding(): boolean {
    return this.shedding;
  }
}
