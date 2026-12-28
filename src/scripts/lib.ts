/**
 * Lua helpers prepended to every script. KEYS[1] is the namespace hash tag
 * (`Keys.p`); all other keys are built from it, so every key a script
 * touches is in the same slot.
 */
export const LIB = String.raw`
local P = KEYS[1]

local function now_ms()
  local t = redis.call('TIME')
  return tonumber(t[1]) * 1000 + math.floor(tonumber(t[2]) / 1000)
end

local function ms(n)
  return string.format('%.0f', n)
end
`;
