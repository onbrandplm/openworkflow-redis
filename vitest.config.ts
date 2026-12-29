import { defineConfig } from "vitest/config";

export default defineConfig({
  test: {
    include: ["test/**/*.test.ts"],
    // every file talks to the same Redis and several assert on timing;
    // running files one at a time keeps a loaded machine from skewing them
    fileParallelism: false,
    testTimeout: 30_000,
    hookTimeout: 30_000,
  },
});
