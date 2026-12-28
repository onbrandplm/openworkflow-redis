import type { OpenWorkflow } from "openworkflow";

import { dailyDigest } from "./daily-digest.js";
import { invoicePdf } from "./invoice-pdf.js";
import { onboarding } from "./onboarding.js";
import { orderFulfillment } from "./order-fulfillment.js";
import { sendEmail } from "./send-email.js";

/**
 * Register every workflow of this example with a client, so its workers can
 * run them.
 * @returns The registered workflow names
 */
export function registerWorkflows(ow: OpenWorkflow): Array<string> {
  ow.implementWorkflow(dailyDigest.spec, dailyDigest.fn);
  ow.implementWorkflow(invoicePdf.spec, invoicePdf.fn);
  ow.implementWorkflow(onboarding.spec, onboarding.fn);
  ow.implementWorkflow(orderFulfillment.spec, orderFulfillment.fn);
  ow.implementWorkflow(sendEmail.spec, sendEmail.fn);
  return [dailyDigest, invoicePdf, onboarding, orderFulfillment, sendEmail].map(
    (workflow) => workflow.spec.name,
  );
}
