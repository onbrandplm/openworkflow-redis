import { defineWorkflow } from "openworkflow";

import { queryMetric } from "../mocks.js";
import { sendEmail } from "./send-email.js";

/**
 * A cron job: every minute, collect a few numbers in separate steps and mail
 * a digest. Each step is recorded, so a worker that dies after "count-orders"
 * resumes at "sum-revenue" instead of starting over.
 *
 * The schedule is stored in Redis when a worker starts; any one worker fires
 * it, however many are running.
 */
export const dailyDigest = defineWorkflow<{ to: string }, { sent: string }>(
  {
    name: "daily-digest",
    schedules: [
      // every minute, so there is something to watch; a real digest would
      // use something like "0 7 * * *" with a timezone
      { cron: "* * * * *", input: { to: "team@example.com" } },
    ],
  },
  async ({ input, step }) => {
    const signups = await step.run({ name: "count-signups" }, () =>
      queryMetric("signups"),
    );
    const orders = await step.run({ name: "count-orders" }, () =>
      queryMetric("orders"),
    );
    const revenue = await step.run({ name: "sum-revenue" }, () =>
      queryMetric("revenue"),
    );
    const date = await step.run({ name: "stamp-date" }, () =>
      new Date().toISOString().slice(0, 16).replace("T", " "),
    );

    const { messageId } = await step.runWorkflow(sendEmail.spec, {
      to: input.to,
      template: "digest",
      props: { date, signups, orders, revenue },
    });
    return { sent: messageId };
  },
);
