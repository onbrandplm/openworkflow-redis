import { LIB } from "./lib.js";

/** A Lua script and the number of KEYS it takes. */
export interface ScriptDefinition {
  lua: string;
  numberOfKeys: number;
}

const sources: Record<string, string> = {
  owNow: `return cjson.encode(now_ms())`,
};

/** Every script by name, with the shared library prepended. */
export const SCRIPTS: Record<string, ScriptDefinition> = Object.fromEntries(
  Object.entries(sources).map(([name, lua]) => [
    name,
    { lua: `${LIB}\n${lua}`, numberOfKeys: 1 },
  ]),
);
