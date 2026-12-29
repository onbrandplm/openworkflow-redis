import { LEASE_SCRIPTS } from "./lease.js";
import { LIB } from "./lib.js";
import { RUN_SCRIPTS } from "./runs.js";
import { SCHEDULE_SCRIPTS } from "./schedules.js";
import { SIGNAL_SCRIPTS } from "./signals.js";
import { STEP_SCRIPTS } from "./steps.js";

/** A Lua script and the number of KEYS it takes. */
export interface ScriptDefinition {
  lua: string;
  numberOfKeys: number;
}

const sources: Record<string, string> = {
  owNow: `return cjson.encode(now_ms())`,
  ...RUN_SCRIPTS,
  ...LEASE_SCRIPTS,
  ...STEP_SCRIPTS,
  ...SIGNAL_SCRIPTS,
  ...SCHEDULE_SCRIPTS,
};

/** Every script by name, with the shared library prepended. */
export const SCRIPTS: Record<string, ScriptDefinition> = Object.fromEntries(
  Object.entries(sources).map(([name, lua]) => [
    name,
    { lua: `${LIB}\n${lua}`, numberOfKeys: 1 },
  ]),
);
