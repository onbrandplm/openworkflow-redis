import { defineConfig } from "@openworkflow/cli";

import { backend } from "./src/backend.js";

// Used by `openworkflow dashboard`. Workers are started by src/worker.ts.
export default defineConfig({ backend });
