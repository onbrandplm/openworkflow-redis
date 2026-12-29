import { mkdir, writeFile } from "node:fs/promises";
import path from "node:path";

import { defineWorkflow } from "openworkflow";
import { PDFDocument, StandardFonts, rgb } from "pdf-lib";

import { loadOrder } from "../mocks.js";
import type { Order } from "../mocks.js";
import { sendEmail } from "./send-email.js";

const OUT_DIR = path.resolve(import.meta.dirname, "../../out");

const money = (value: number): string => `$${value.toFixed(2)}`;

/** Draw a one-page invoice with pdf-lib (pure JavaScript, no browser). */
async function renderInvoice(order: Order): Promise<Uint8Array> {
  const pdf = await PDFDocument.create();
  const page = pdf.addPage([595, 842]); // A4 in points
  const regular = await pdf.embedFont(StandardFonts.Helvetica);
  const bold = await pdf.embedFont(StandardFonts.HelveticaBold);
  let y = 780;
  const line = (
    text: string,
    x: number,
    options: { font?: typeof regular; size?: number } = {},
  ): void => {
    page.drawText(text, {
      x,
      y,
      font: options.font ?? regular,
      size: options.size ?? 11,
    });
  };

  line("INVOICE", 50, { font: bold, size: 24 });
  y -= 30;
  line(`Order ${order.id}`, 50);
  line(new Date().toISOString().slice(0, 10), 460);
  y -= 16;
  line(`${order.customer.name} <${order.customer.email}>`, 50);
  y -= 36;

  line("Item", 50, { font: bold });
  line("Qty", 340, { font: bold });
  line("Price", 400, { font: bold });
  line("Amount", 480, { font: bold });
  y -= 8;
  page.drawLine({
    start: { x: 50, y },
    end: { x: 545, y },
    color: rgb(0.7, 0.7, 0.7),
  });
  y -= 18;

  for (const item of order.lines) {
    line(`${item.description} (${item.sku})`, 50);
    line(String(item.quantity), 340);
    line(money(item.unitPrice), 400);
    line(money(item.quantity * item.unitPrice), 480);
    y -= 18;
  }

  y -= 10;
  line("Total", 400, { font: bold, size: 13 });
  line(money(order.total), 480, { font: bold, size: 13 });
  return await pdf.save();
}

export interface InvoiceInput {
  orderId: string;
  customer: { name: string; email: string };
  /** Number of line items to invent. */
  items?: number;
}

/**
 * Build an invoice PDF and email it.
 *
 * The PDF is written to disk inside the step, and the step returns only its
 * path: workflow state lives in Redis memory, so files belong in file or
 * object storage, with a reference in the step output.
 */
export const invoicePdf = defineWorkflow<
  InvoiceInput,
  { file: string; bytes: number; messageId: string }
>({ name: "invoice-pdf" }, async ({ input, step }) => {
  const order = await step.run({ name: "load-order" }, () =>
    loadOrder(input.orderId, input.customer, input.items ?? 4),
  );

  const pdf = await step.run({ name: "render-pdf" }, async () => {
    const bytes = await renderInvoice(order);
    await mkdir(OUT_DIR, { recursive: true });
    const file = path.join(OUT_DIR, `invoice-${order.id}.pdf`);
    await writeFile(file, bytes);
    return { file, bytes: bytes.length };
  });

  const { messageId } = await step.runWorkflow(sendEmail.spec, {
    to: order.customer.email,
    template: "invoice",
    props: {
      name: order.customer.name,
      orderId: order.id,
      total: order.total,
    },
    attachment: { filename: path.basename(pdf.file), path: pdf.file },
  });

  return { ...pdf, messageId };
});
