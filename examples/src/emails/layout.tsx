import {
  Body,
  Container,
  Head,
  Heading,
  Html,
  Preview,
} from "@react-email/components";
import type { ReactNode } from "react";

/** Shared frame for every email. */
export function Layout(props: {
  preview: string;
  title: string;
  children: ReactNode;
}) {
  return (
    <Html>
      <Head />
      <Preview>{props.preview}</Preview>
      <Body style={{ backgroundColor: "#f4f4f5", fontFamily: "sans-serif" }}>
        <Container
          style={{ backgroundColor: "#ffffff", padding: 32, borderRadius: 8 }}
        >
          <Heading as="h2">{props.title}</Heading>
          {props.children}
        </Container>
      </Body>
    </Html>
  );
}
