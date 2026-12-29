import { createTransport } from "nodemailer";

/** Mailpit from the repository's compose file; read mail at http://localhost:8025 */
const transport = createTransport({
  host: process.env["SMTP_HOST"] ?? "127.0.0.1",
  port: Number(process.env["SMTP_PORT"] ?? 1025),
  secure: false,
});

export interface Mail {
  to: string;
  subject: string;
  html: string;
  text: string;
  attachments?: Array<{ filename: string; path: string }>;
}

/**
 * Send one email.
 * @returns The SMTP message id
 */
export async function sendMail(mail: Mail): Promise<string> {
  const info = await transport.sendMail({
    from: "Acme Store <store@example.com>",
    ...mail,
  });
  return info.messageId;
}
