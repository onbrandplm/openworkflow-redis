/** Scripts for step attempts. ARGV[1] is a JSON object. */
export const STEP_SCRIPTS: Record<string, string> = {
  // { runId, workerId, step: fields, signal? }
  owCreateStep: String.raw`
local a = cjson.decode(ARGV[1])
local now = now_ms()
-- sent again after its reply was lost: the step attempt as it is now
local made = get_step(a.step.id)
if made and made.workflowRunId == a.runId then return cjson.encode(made) end
local run = get_run(a.runId)
if not run_owned(run, a.workerId) then return false end
if not uploads_ready(a.step) then return redis.error_reply(UPLOAD_INCOMPLETE) end
local fields = a.step
fields.workflowRunId = a.runId
fields.status = 'running'
fields.startedAt = ms(now)
fields.createdAt = ms(now)
fields.updatedAt = ms(now)
if a.signal then fields.signal = a.signal end
local step = {}
apply(skey(fields.id), step, fields)
redis.call('ZADD', P .. ':steps:' .. a.runId, step.createdAt, step_member(step))
redis.call('SADD', P .. ':run:' .. a.runId .. ':rsteps', step.id)
if a.signal then redis.call('SADD', P .. ':sigwait:' .. a.signal, step.id) end
return cjson.encode(step)
`,

  // { id }
  owGetStep: String.raw`
local a = cjson.decode(ARGV[1])
local step = get_step(a.id)
if not step then return false end
return cjson.encode(step)
`,

  // { runId, desc, cursorScore?, cursorMember?, limit }
  owListSteps: String.raw`
local a = cjson.decode(ARGV[1])
local members = list_members(P .. ':steps:' .. a.runId, a.desc, a.cursorScore, a.cursorMember, a.limit, nil)
local rows = {}
for _, member in ipairs(members) do
  local step = get_step(string.sub(member, 12))
  if step then
    if a.slim then
      step.output = nil
      step.error = nil
      step.context = nil
      step.config = nil
    end
    rows[#rows + 1] = step
  end
end
return rows_reply(rows)
`,

  // { runId, stepId, workerId, childNamespaceId, childId }
  owSetStepChild: String.raw`
local a = cjson.decode(ARGV[1])
local now = now_ms()
local step = get_step(a.stepId)
if not step or step.workflowRunId ~= a.runId or step.status ~= 'running' then return false end
if not run_owned(get_run(a.runId), a.workerId) then return false end
apply(skey(a.stepId), step, {
  childWorkflowRunNamespaceId = a.childNamespaceId,
  childWorkflowRunId = a.childId,
  updatedAt = ms(now),
})
return cjson.encode(step)
`,

  // { runId, stepId, workerId, output?, replay? }
  owCompleteStep: String.raw`
local a = cjson.decode(ARGV[1])
local now = now_ms()
local step = get_step(a.stepId)
if not step or step.workflowRunId ~= a.runId then return false end
if step.status ~= 'running' and step.status ~= 'completed' then return false end
if not run_owned(get_run(a.runId), a.workerId) then return false end
-- a completed step keeps its output, so its upload is not looked at again
if step.status == 'running' and not uploads_ready({ a.output }) then
  return redis.error_reply(UPLOAD_INCOMPLETE)
end
if a.replay and step.status == 'running' and step.kind ~= 'function' then
  -- only a function step can be run again to recompute its output
  return cjson.encode({ refused = 'replay' })
end
local changes = { status = 'completed', error = false }
if step.status == 'running' then
  changes.output = a.output or false
  changes.updatedAt = ms(now)
  if a.replay then
    -- the output was too large to store: hide the attempt from the history
    -- the worker replays from, so the step runs again on resume
    changes.output = '@replay'
    redis.call('ZREM', P .. ':steps:' .. a.runId, step_member(step))
    redis.call('SADD', P .. ':steps:' .. a.runId .. ':replayed', step.id)
  end
end
if not step.finishedAt then changes.finishedAt = ms(now) end
apply(skey(a.stepId), step, changes)
redis.call('SREM', P .. ':run:' .. a.runId .. ':rsteps', step.id)
if step.signal then redis.call('SREM', P .. ':sigwait:' .. step.signal, step.id) end
return cjson.encode(step)
`,

  // { runId, stepId, workerId, error }
  owFailStep: String.raw`
local a = cjson.decode(ARGV[1])
local now = now_ms()
local step = get_step(a.stepId)
if not step or step.workflowRunId ~= a.runId then return false end
if step.status ~= 'running' and step.status ~= 'failed' then return false end
if not run_owned(get_run(a.runId), a.workerId) then return false end
local changes = { status = 'failed', output = false }
if step.status == 'running' then
  changes.error = a.error
  changes.updatedAt = ms(now)
end
if not step.finishedAt then changes.finishedAt = ms(now) end
apply(skey(a.stepId), step, changes)
redis.call('SREM', P .. ':run:' .. a.runId .. ':rsteps', step.id)
if step.signal then redis.call('SREM', P .. ':sigwait:' .. step.signal, step.id) end
return cjson.encode(step)
`,
};
