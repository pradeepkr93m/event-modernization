import { fulfilmentService } from './fulfilment.js';
import { notificationService } from './notification.js';
import { orderService } from './order.js';
import { paymentService } from './payment.js';
import type { ServiceDef } from './types.js';

export const services: Record<string, ServiceDef> = {
  order: orderService,
  payment: paymentService,
  fulfilment: fulfilmentService,
  notification: notificationService,
};
