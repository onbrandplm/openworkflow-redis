import { defineWorkflow } from "openworkflow";

import {
  chargeCard,
  createShipment,
  loadOrder,
  reserveInventory,
} from "../mocks.js";
import { invoicePdf } from "./invoice-pdf.js";
import { sendEmail } from "./send-email.js";

/** Orders above this total wait for a person to approve them. */
const APPROVAL_THRESHOLD = 300;

/** The signal a reviewer sends to approve or reject an order. */
export const approvalSignal = (orderId: string): string =>
  `order-approval:${orderId}`;

export interface OrderInput {
  orderId: string;
  customer: { name: string; email: string };
  items?: number;
}

type OrderResult =
  | { status: "shipped"; tracking: string; charge: string }
  | { status: "rejected"; reason: string };

/**
 * An order from payment to shipping:
 * - a flaky payment call retried with backoff (the mock fails the first two
 *   calls per worker)
 * - a wait for a human approval signal on large orders
 * - two child workflows (invoice PDF, shipping email)
 */
export const orderFulfillment = defineWorkflow<OrderInput, OrderResult>(
  { name: "order-fulfillment" },
  async ({ input, step }) => {
    const order = await step.run({ name: "load-order" }, () =>
      loadOrder(input.orderId, input.customer, input.items ?? 3),
    );

    if (order.total > APPROVAL_THRESHOLD) {
      // approve with: npm run trigger -- approve <orderId>
      const decision = await step.waitForSignal<{ approved: boolean }>({
        name: "wait-for-approval",
        signal: approvalSignal(order.id),
        timeout: "10m",
      });
      if (!decision?.data.approved) {
        return {
          status: "rejected",
          reason: decision ? "Rejected by reviewer" : "Approval timed out",
        };
      }
    }

    await step.run({ name: "reserve-inventory" }, () =>
      reserveInventory(order),
    );

    const charge = await step.run(
      {
        name: "charge-card",
        retryPolicy: {
          maximumAttempts: 6,
          initialInterval: "1s",
          backoffCoefficient: 2,
        },
      },
      () => chargeCard(order),
    );

    await step.runWorkflow(invoicePdf.spec, {
      orderId: order.id,
      customer: order.customer,
      items: order.lines.length,
    });

    const tracking = await step.run({ name: "create-shipment" }, () =>
      createShipment(order),
    );

    await step.runWorkflow(
      sendEmail.spec,
      {
        to: order.customer.email,
        template: "shipped",
        props: { name: order.customer.name, orderId: order.id, tracking },
      },
      { name: "send-shipped-email" },
    );

    return { status: "shipped", tracking, charge };
  },
);
