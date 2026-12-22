/**
 * BEFORE: a synchronous HTTP chain.
 *
 *   client → order → payment → fulfilment → notification
 *
 * Every hop waits for the next one. One process (selected with SERVICE=) per container.
 * The faults are not bugs in this code; they are the shape of the design:
 *  - latency is the sum of every hop, so one slow service slows every order;
 *  - availability is the product of every hop, so one service down fails every order;
 *  - each service commits its own row before calling the next, so a failure further
 *    down leaves a captured payment (or a shipment) behind an order reported as FAILED.
 */
import { initTelemetry } from '../common/telemetry.js';

const service = process.env.SERVICE ?? 'order';
initTelemetry(`before-${service}`);

void import('./services.js').then((m) => m.start(service));
