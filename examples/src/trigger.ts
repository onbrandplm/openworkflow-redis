// Start workflow runs, or approve an order, from the command line.
//
//   npm run trigger                          list jobs
//   npm run trigger -- invoice               start one, print its run id
//   npm run trigger -- order --wait          start one and wait for the result
//   npm run trigger -- onboarding '{"name":"Ada","email":"ada@example.com"}'
//   npm run trigger -- approve <orderId> [--reject]
import { randomUUID } from "node:crypto";

import { ow, shutdown } from "./backend.js";
import { dailyDigest } from "./workflows/daily-digest.js";
import { invoicePdf } from "./workflows/invoice-pdf.js";
import { onboarding } from "./workflows/onboarding.js";
import {
  approvalSignal,
  orderFulfillment,
} from "./workflows/order-fulfillment.js";
import { sendEmail } from "./workflows/send-email.js";

const customer = { name: "Ada Lovelace", email: "ada@example.com" };
const orderId = (): string => `ord-${randomUUID().slice(0, 8)}`;

interface Job {
  describe: string;
  /** Default input, merged with JSON given on the command line. */
  input: () => Record<string, unknown>;
  // jobs have different input types
  spec: any;
}

const jobs: Record<string, Job> = {
  digest: {
    describe: "the cron job's workflow, run now instead of on schedule",
    input: () => ({ to: "team@example.com" }),
    spec: dailyDigest.spec,
  },
  email: {
    describe: "one welcome email through Mailpit",
    input: () => ({
      to: customer.email,
      template: "welcome",
      props: { name: customer.name },
    }),
    spec: sendEmail.spec,
  },
  invoice: {
    describe: "build an invoice PDF in out/ and email it",
    input: () => ({ orderId: orderId(), customer, items: 4 }),
    spec: invoicePdf.spec,
  },
  onboarding: {
    describe: "welcome email, a 30 s durable sleep, then a follow-up",
    input: () => customer,
    spec: onboarding.spec,
  },
  order: {
    describe: "small order: flaky payment with retries, invoice, shipping",
    input: () => ({ orderId: orderId(), customer, items: 2 }),
    spec: orderFulfillment.spec,
  },
  "big-order": {
    describe: "large order: waits for `approve <orderId>` before charging",
    input: () => ({ orderId: orderId(), customer, items: 8 }),
    spec: orderFulfillment.spec,
  },
};

function usage(): void {
  console.log("Usage: npm run trigger -- <job> [json input] [--wait]\n");
  for (const [name, job] of Object.entries(jobs)) {
    console.log(`  ${name.padEnd(11)} ${job.describe}`);
  }
  console.log(
    "  approve     npm run trigger -- approve <orderId> [--reject]\n",
  );
}

const args = process.argv.slice(2);
const flags = new Set(args.filter((arg) => arg.startsWith("--")));
const [command, argument] = args.filter((arg) => !arg.startsWith("--"));

try {
  if (command === "approve" && argument) {
    const approved = !flags.has("--reject");
    const { workflowRunIds } = await ow.sendSignal({
      signal: approvalSignal(argument),
      data: { approved },
    });
    console.log(
      workflowRunIds.length > 0
        ? `${approved ? "Approved" : "Rejected"} order ${argument} (run ${workflowRunIds.join(", ")})`
        : `No run is waiting for approval of order ${argument}`,
    );
  } else if (command && jobs[command]) {
    const job = jobs[command];
    const input = {
      ...job.input(),
      ...(argument ? (JSON.parse(argument) as Record<string, unknown>) : {}),
    };
    const handle = await ow.runWorkflow(job.spec, input);
    console.log(`Started ${command}: run ${handle.workflowRun.id}`);
    console.log(`Input: ${JSON.stringify(input)}`);
    if (command === "big-order") {
      console.log(
        `Approve it with: npm run trigger -- approve ${String(input["orderId"])}`,
      );
    }
    if (flags.has("--wait")) {
      console.log("Waiting for the result...");
      console.log(JSON.stringify(await handle.result(), null, 2));
    }
  } else {
    usage();
    process.exitCode = command ? 1 : 0;
  }
} finally {
  await shutdown();
}
