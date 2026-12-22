import type pg from 'pg';
import type { App } from '../../common/http.js';
import type { Handler } from '../lib/consumer.js';

export interface ServiceDeps {
  pool: pg.Pool;
  app: App;
  schema: string;
  /** Admission control: throws a 429 HttpError while the system is shedding load. */
  admit?: () => void;
}

export interface ServiceDef {
  name: string;
  /** Postgres schema holding this service's tables, outbox and inbox. */
  schema: string;
  /** Business tables (outbox/inbox are added by the runtime). */
  sql: string;
  groupId: string;
  consumes: string[];
  produces: string[];
  handlers: (deps: ServiceDeps) => Record<string, Handler>;
  routes?: (deps: ServiceDeps) => void;
}
