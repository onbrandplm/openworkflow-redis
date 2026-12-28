import { defineWorkflow } from "openworkflow";

import { sendEmail } from "./send-email.js";

/**
 * A drip sequence: welcome email now, a follow-up later. The sleep is
 * durable: it holds no worker, and survives worker restarts. It is 30 seconds
 * here so the example finishes while you watch; a real one would say "3d".
 */
export const onboarding = defineWorkflow<
  { name: string; email: string },
  { emails: number }
>({ name: "onboarding" }, async ({ input, step }) => {
  await step.runWorkflow(
    sendEmail.spec,
    { to: input.email, template: "welcome", props: { name: input.name } },
    { name: "send-welcome" },
  );

  await step.sleep("wait-before-tips", "30s");

  await step.runWorkflow(
    sendEmail.spec,
    { to: input.email, template: "tips", props: { name: input.name } },
    { name: "send-tips" },
  );

  return { emails: 2 };
});
