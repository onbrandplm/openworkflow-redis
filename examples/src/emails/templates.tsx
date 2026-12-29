import { Button, Hr, Text } from "@react-email/components";
import type { ReactElement } from "react";

import { Layout } from "./layout.js";

/** Props of each template, by template name. */
export interface TemplateProps {
  welcome: { name: string };
  tips: { name: string };
  invoice: { name: string; orderId: string; total: number };
  shipped: { name: string; orderId: string; tracking: string };
  digest: { date: string; signups: number; orders: number; revenue: number };
}

export type TemplateName = keyof TemplateProps;

type Templates = {
  [Name in TemplateName]: {
    subject: (props: TemplateProps[Name]) => string;
    render: (props: TemplateProps[Name]) => ReactElement;
  };
};

export const templates: Templates = {
  welcome: {
    subject: ({ name }) => `Welcome, ${name}`,
    render: ({ name }) => (
      <Layout preview="Your account is ready" title={`Welcome, ${name}`}>
        <Text>Your account is ready. Here is where to start.</Text>
        <Button
          href="https://example.com/start"
          style={{ backgroundColor: "#18181b", color: "#fff", padding: 12 }}
        >
          Open your dashboard
        </Button>
      </Layout>
    ),
  },
  tips: {
    subject: () => "Three things to try next",
    render: ({ name }) => (
      <Layout preview="Three things to try" title="Getting more out of Acme">
        <Text>Hi {name}, a few things people find useful in week one:</Text>
        <Text>1. Invite a teammate</Text>
        <Text>2. Connect your store</Text>
        <Text>3. Set up a weekly digest</Text>
      </Layout>
    ),
  },
  invoice: {
    subject: ({ orderId }) => `Invoice for order ${orderId}`,
    render: ({ name, orderId, total }) => (
      <Layout preview={`Invoice ${orderId}`} title={`Invoice ${orderId}`}>
        <Text>Hi {name}, thanks for your order.</Text>
        <Text>
          Total: <strong>${total.toFixed(2)}</strong>
        </Text>
        <Text>The invoice is attached as a PDF.</Text>
      </Layout>
    ),
  },
  shipped: {
    subject: ({ orderId }) => `Order ${orderId} is on its way`,
    render: ({ name, orderId, tracking }) => (
      <Layout preview="Your order shipped" title="Your order shipped">
        <Text>
          Hi {name}, order {orderId} has left the warehouse.
        </Text>
        <Text>Tracking number: {tracking}</Text>
      </Layout>
    ),
  },
  digest: {
    subject: ({ date }) => `Daily digest for ${date}`,
    render: ({ date, signups, orders, revenue }) => (
      <Layout preview={`Numbers for ${date}`} title={`Digest for ${date}`}>
        <Text>Signups: {signups}</Text>
        <Text>Orders: {orders}</Text>
        <Hr />
        <Text>
          Revenue: <strong>${revenue.toLocaleString("en-US")}</strong>
        </Text>
      </Layout>
    ),
  },
};
