import { createBackend, createRedis } from "./support.js";
import { testBackend } from "openworkflow/testing";
import { afterAll } from "vitest";

const redis = createRedis();

afterAll(async () => {
  await redis.quit();
});

testBackend({
  setup: async () => createBackend({ redis }),
  teardown: async (backend) => {
    await backend.stop();
  },
});
