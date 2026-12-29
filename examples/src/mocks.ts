// Stand-ins for the systems a real application would call.

export interface OrderLine {
  sku: string;
  description: string;
  quantity: number;
  unitPrice: number;
}

export interface Order {
  id: string;
  customer: { name: string; email: string };
  lines: Array<OrderLine>;
  total: number;
}

const CATALOG: Array<Omit<OrderLine, "quantity">> = [
  { sku: "TEE-001", description: "Organic cotton tee", unitPrice: 28 },
  { sku: "HOOD-014", description: "Heavyweight hoodie", unitPrice: 84 },
  { sku: "CAP-003", description: "Canvas cap", unitPrice: 22 },
  { sku: "TOTE-007", description: "Market tote", unitPrice: 18 },
];

const pause = (ms: number): Promise<void> =>
  new Promise((resolve) => setTimeout(resolve, ms));

/** Pretend to read an order from a database. */
export async function loadOrder(
  orderId: string,
  customer: Order["customer"],
  items: number,
): Promise<Order> {
  await pause(150);
  const lines = Array.from({ length: items }, (_, index) => ({
    // safety: the index is always within the catalog.
    ...(CATALOG[index % CATALOG.length] as Omit<OrderLine, "quantity">),
    quantity: 1 + (index % 3),
  }));
  const total = lines.reduce(
    (sum, line) => sum + line.quantity * line.unitPrice,
    0,
  );
  return { id: orderId, customer, lines, total };
}

/** Pretend to reserve stock. */
export async function reserveInventory(order: Order): Promise<string> {
  await pause(200);
  return `resv_${order.id}`;
}

const chargeCalls = new Map<string, number>();

/**
 * Pretend to charge a card through a flaky gateway: in each worker process,
 * the first two calls for an order time out.
 */
export async function chargeCard(order: Order): Promise<string> {
  await pause(300);
  const calls = (chargeCalls.get(order.id) ?? 0) + 1;
  chargeCalls.set(order.id, calls);
  if (calls <= 2) throw new Error("Payment gateway timed out");
  return `ch_${order.id}_${String(order.total * 100)}`;
}

/** Pretend to book a courier. */
export async function createShipment(order: Order): Promise<string> {
  await pause(200);
  return `1Z${order.id.replaceAll(/\W/g, "").toUpperCase()}`;
}

/** Pretend to query yesterday's numbers. */
export async function queryMetric(
  metric: "signups" | "orders" | "revenue",
): Promise<number> {
  await pause(100);
  const base = { signups: 40, orders: 120, revenue: 9000 }[metric];
  return Math.round(base * (0.8 + Math.random() * 0.4));
}
