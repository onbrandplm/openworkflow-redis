/** Scripts that create and read workflow runs. ARGV[1] is a JSON object. */
export const RUN_SCRIPTS: Record<string, string> = {
  // { run: fields, dedupe: bool, idemPeriodMs, idemCutoff }
  owCreateRun: String.raw`
local a = cjson.decode(ARGV[1])
local made = made_run(a.run.id)
if made then return cjson.encode(made) end
if not uploads_ready(a.run) then return redis.error_reply(UPLOAD_INCOMPLETE) end
return cjson.encode(insert_run(a.run, now_ms(), a.dedupe, a.idemPeriodMs, a.idemCutoff))
`,

  // { id }
  owGetRun: String.raw`
local a = cjson.decode(ARGV[1])
local run = get_run(a.id)
if not run then return false end
return cjson.encode(run)
`,

  // { index, status?, desc, cursorScore?, cursorId?, limit }
  owListRuns: String.raw`
local a = cjson.decode(ARGV[1])
local accept = nil
if a.status then
  accept = function(id)
    return redis.call('HGET', rkey(id), 'status') == a.status
  end
end
local ids = list_members(P .. ':' .. a.index, a.desc, a.cursorScore, a.cursorId, a.limit, accept)
local rows = {}
for _, id in ipairs(ids) do
  local run = get_run(id)
  if run then rows[#rows + 1] = run end
end
return rows_reply(rows)
`,

  owCountRuns: String.raw`
local counts = {}
for _, status in ipairs({ 'pending', 'running', 'sleeping', 'succeeded', 'completed', 'failed', 'canceled' }) do
  counts[status] = redis.call('ZCARD', P .. ':runs:status:' .. status)
end
return cjson.encode(counts)
`,
};
