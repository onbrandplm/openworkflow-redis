import { render } from "@react-email/render";
import { defineWorkflow } from "openworkflow";

import { templates } from "../emails/templates.js";
import type { TemplateName, TemplateProps } from "../emails/templates.js";
import { sendMail } from "../mailer.js";

export type SendEmailInput = {
  [Name in TemplateName]: {
    to: string;
    template: Name;
    props: TemplateProps[Name];
    attachment?: { filename: string; path: string };
  };
}[TemplateName];

/**
 * Render a react-email template and send it over SMTP (Mailpit locally).
 * Other workflows call this as a child workflow, so every email is its own
 * run with its own retries and history.
 */
export const sendEmail = defineWorkflow<SendEmailInput, { messageId: string }>(
  {
    name: "send-email",
    retryPolicy: { maximumAttempts: 5, initialInterval: "2s" },
  },
  async ({ input, step }) => {
    const message = await step.run({ name: "render-template" }, async () => {
      // safety: SendEmailInput pairs each template name with its own props.
      const template = templates[input.template] as {
        subject: (props: unknown) => string;
        render: (props: unknown) => React.ReactElement;
      };
      const element = template.render(input.props);
      return {
        subject: template.subject(input.props),
        html: await render(element),
        text: await render(element, { plainText: true }),
      };
    });

    const messageId = await step.run({ name: "send-smtp" }, () =>
      sendMail({
        to: input.to,
        ...message,
        ...(input.attachment ? { attachments: [input.attachment] } : {}),
      }),
    );

    return { messageId };
  },
);
