/**
 * Retention helpers, spliced into the shared library. ARGV[2] carries the
 * backend's retention options: { complete?: { age?, count? }, fail?: {...} },
 * age in seconds.
 */
export const RETENTION_LIB = String.raw`
local RET = {}
if ARGV[2] then RET = cjson.decode(ARGV[2]) end

local function remove_step(step_id)
  local step = get_step(step_id)
  if step and step.signal then redis.call('SREM', P .. ':sigwait:' .. step.signal, step_id) end
  local dkey = P .. ':sigdel:' .. step_id
  delete_record(dkey, hgetall(dkey))
  delete_record(skey(step_id), step)
end

-- Remove a run with its finished children, step attempts, signal deliveries, chunks
-- and index entries.
local function remove_run(id)
  local run = get_run(id)
  for _, child in ipairs(redis.call('SMEMBERS', P .. ':run:' .. id .. ':children')) do
    local status = redis.call('HGET', rkey(child), 'status')
    if status and not TERMINAL[status] then
      -- still executing: it carries on as a top-level run
      redis.call('HDEL', rkey(child), 'parentRunId')
    else
      remove_run(child)
    end
  end
  for _, member in ipairs(redis.call('ZRANGE', P .. ':steps:' .. id, 0, -1)) do
    remove_step(string.sub(member, 12))
  end
  for _, step_id in ipairs(redis.call('SMEMBERS', P .. ':steps:' .. id .. ':replayed')) do
    remove_step(step_id)
  end
  redis.call('DEL', P .. ':steps:' .. id, P .. ':steps:' .. id .. ':replayed',
    P .. ':run:' .. id .. ':rsteps', P .. ':run:' .. id .. ':children')
  redis.call('ZREM', P .. ':runs:all', id)
  unqueue(id, NORMAL)
  if run then
    unqueue(id, level_of(run))
    if run.priority then unqueue(id, tonumber(run.priority)) end
  end
  redis.call('ZREM', P .. ':runs:deadline', id)
  redis.call('ZREM', P .. ':runs:done:completed', id)
  redis.call('ZREM', P .. ':runs:done:failed', id)
  if run then
    redis.call('ZREM', P .. ':runs:status:' .. run.status, id)
    redis.call('ZREM', P .. ':runs:wf:' .. run.workflowName, id)
    if run.parentRunId then redis.call('SREM', P .. ':run:' .. run.parentRunId .. ':children', id) end
  end
  if run then
    -- how long a create may still ask for this run: a repeat of the create
    -- that made it, or another create with its idempotency key
    local keep_ms = 0
    if now_ms() - tonumber(run.createdAt) < RESEND_WINDOW_MS then keep_ms = RESEND_WINDOW_MS end
    if run.idempotencyKey then
      local ik = idem_key(run.workflowName, run.idempotencyKey)
      if redis.call('GET', ik) == id then
        local left = redis.call('PTTL', ik)
        if run.parentStepAttemptId or not run.idemTtlMs or left <= 0 then
          -- a child's key is only ever used by its parent's step, and holds
          -- for as long as the child exists; without idempotency rules the
          -- key goes with the run, as before them
          redis.call('DEL', ik)
        elseif left > keep_ms then
          keep_ms = left
        end
      end
    end
    if keep_ms > 0 then remember_made(id, run, keep_ms) end
  end
  delete_record(rkey(id), run)
end

local DONE = { complete = P .. ':runs:done:completed', fail = P .. ':runs:done:failed' }

-- Remove finished runs past the age or count bound, at most 100 per bound.
local function trim_done(kind, now)
  local keep = RET[kind]
  if not keep then return end
  local zkey = DONE[kind]
  if keep.age then
    local cutoff = '(' .. ms(now - keep.age * 1000)
    for _, id in ipairs(redis.call('ZRANGEBYSCORE', zkey, '-inf', cutoff, 'LIMIT', 0, 100)) do
      remove_run(id)
    end
  end
  if keep.count then
    local extra = redis.call('ZCARD', zkey) - keep.count
    if extra > 0 then
      for _, id in ipairs(redis.call('ZRANGE', zkey, 0, math.min(extra, 100) - 1)) do
        remove_run(id)
      end
    end
  end
end

-- Run once when a run reaches a final status.
local function after_finish(id, run, now)
  -- a child goes with its parent, which still has to read the child's result
  if run.parentRunId and redis.call('EXISTS', rkey(run.parentRunId)) == 1 then return end
  local kind = (run.status == 'completed' or run.status == 'succeeded') and 'complete' or 'fail'
  if not RET[kind] then return end
  redis.call('ZADD', DONE[kind], now, id)
  trim_done(kind, now)
end

-- Run on every claim, so an age bound holds on an idle queue.
local function after_claim(now)
  trim_done('complete', now)
  trim_done('fail', now)
end
`;
