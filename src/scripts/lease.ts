/** Scripts that move a run through its lifecycle. ARGV[1] is a JSON object. */
export const LEASE_SCRIPTS: Record<string, string> = {
  // { workerIds: [...], leaseMs, opId? } -> { runs: [{ workerId, run }], nextAvailableAt? }
  owClaimRuns: String.raw`
local a = cjson.decode(ARGV[1])
local now = now_ms()

local function fail_expired(id, run)
  update_run(id, run, {
    status = 'failed',
    error = '{"message":"Workflow run deadline exceeded"}',
    workerId = false,
    availableAt = false,
    finishedAt = ms(now),
  }, now)
end

-- fail runs whose deadline has passed, a bounded number per claim
for _ = 1, 10 do
  local expired = redis.call('ZRANGEBYSCORE', P .. ':runs:deadline', '-inf', now, 'LIMIT', 0, 100)
  if #expired == 0 then break end
  for _, id in ipairs(expired) do
    local run = get_run(id)
    if run and ACTIVE[run.status] then
      fail_expired(id, run)
    else
      redis.call('ZREM', P .. ':runs:deadline', id)
    end
  end
end

-- how many more expired runs this claim may fail while looking for work
local expired_budget = 1000

-- the next run to claim: pending before running, then by availableAt, then createdAt
local function next_claimable()
  for _, queue in ipairs({ P .. ':claim:pending', P .. ':claim:running' }) do
    while true do
      local first = redis.call('ZRANGEBYSCORE', queue, '-inf', now, 'LIMIT', 0, 1, 'WITHSCORES')
      if #first == 0 then break end
      local ties = redis.call('ZRANGEBYSCORE', queue, first[2], first[2], 'LIMIT', 0, 64)
      local best, best_run, stale = nil, nil, false
      for _, id in ipairs(ties) do
        local run = get_run(id)
        if not run or not ACTIVE[run.status] then
          redis.call('ZREM', queue, id)
          stale = true
        elseif run.deadlineAt and tonumber(run.deadlineAt) <= now then
          -- Past its deadline and beyond what the sweep above got to: fail
          -- it instead of claiming it, a bounded number per claim. Past that
          -- the claim stops, and the next poll carries on.
          if expired_budget <= 0 then return nil, nil end
          expired_budget = expired_budget - 1
          fail_expired(id, run)
          stale = true
        elseif not best_run or tonumber(run.createdAt) < tonumber(best_run.createdAt) then
          best, best_run = id, run
        end
      end
      if best then return best, best_run end
      if not stale then break end
    end
  end
  return nil, nil
end

-- A client that lost the reply to a claim sends the same claim again. Its
-- operation id finds what the first execution leased, so the repeat hands
-- those runs out again instead of leasing more that nobody would hold.
local op_key = a.opId and (P .. ':op:' .. a.opId)
local earlier = op_key and redis.call('GET', op_key)
local claimed = {}
if earlier then
  for _, lease in ipairs(cjson.decode(earlier)) do
    local run = get_run(lease[2])
    -- only while the lease is still the one that execution took
    if run and run.status == 'running' and run.workerId == lease[1] and run.attempts == lease[3] then
      claimed[#claimed + 1] = { workerId = lease[1], run = run }
    end
  end
else
  local leases = {}
  for _, worker_id in ipairs(a.workerIds) do
    local id, run = next_claimable()
    if not id then break end
    update_run(id, run, {
      status = 'running',
      attempts = ms(tonumber(run.attempts) + 1),
      workerId = worker_id,
      availableAt = ms(now + a.leaseMs),
      startedAt = run.startedAt or ms(now),
    }, now)
    claimed[#claimed + 1] = { workerId = worker_id, run = run }
    leases[#leases + 1] = { worker_id, id, run.attempts }
  end
  if op_key and #leases > 0 then
    redis.call('SET', op_key, cjson.encode(leases), 'PX', RESEND_WINDOW_MS)
  end
end

after_claim(now)

local reply = { runs = claimed, n = #claimed, now = now }
-- the next moment a claim could find work, or a deadline has to be enforced
for _, queue in ipairs({ P .. ':claim:pending', P .. ':claim:running', P .. ':runs:deadline' }) do
  local head = redis.call('ZRANGE', queue, 0, 0, 'WITHSCORES')
  if #head > 0 then
    local score = tonumber(head[2])
    if not reply.nextAvailableAt or score < reply.nextAvailableAt then
      reply.nextAvailableAt = score
    end
  end
end
return cjson.encode(reply)
`,

  // { id, workerId, leaseMs }
  owExtendLease: String.raw`
local a = cjson.decode(ARGV[1])
local now = now_ms()
-- sent again after it already extended: leave a lease taken since as it is
if op_seen(a) then
  local current = get_run(a.id)
  return current and cjson.encode(current) or false
end
local run = get_run(a.id)
if not run_owned(run, a.workerId) then return false end
update_run(a.id, run, { availableAt = ms(now + a.leaseMs) }, now)
op_done(a)
return cjson.encode(run)
`,

  // { id, workerId, availableAt }
  owSleepRun: String.raw`
local a = cjson.decode(ARGV[1])
local now = now_ms()
-- sent again after it already took effect: the run as it is now
if op_seen(a) then
  local current = made_run(a.id)
  return current and cjson.encode(current) or false
end
local run = get_run(a.id)
if not run or TERMINAL[run.status] or run.workerId ~= a.workerId then return false end

-- a child that already finished or a signal that already arrived would be
-- missed while asleep: wake at once instead
local ready = false
for _, step_id in ipairs(redis.call('SMEMBERS', P .. ':run:' .. a.id .. ':rsteps')) do
  local step = redis.call('HMGET', skey(step_id), 'kind', 'childWorkflowRunNamespaceId', 'childWorkflowRunId')
  if step[1] == 'workflow' and step[3] and step[2] == run.namespaceId then
    local child_status = redis.call('HGET', rkey(step[3]), 'status')
    if child_status and TERMINAL[child_status] then ready = true end
  elseif step[1] == 'signal-wait' and redis.call('EXISTS', P .. ':sigdel:' .. step_id) == 1 then
    ready = true
  end
  if ready then break end
end

local available_at = a.availableAt
if ready and tonumber(a.availableAt) > now then available_at = ms(now) end
update_run(a.id, run, { status = 'running', availableAt = available_at, workerId = false }, now)
op_done(a)
return cjson.encode(run)
`,

  // { id, workerId, output? }
  owCompleteRun: String.raw`
local a = cjson.decode(ARGV[1])
local now = now_ms()
-- sent again after it already took effect: the run as it is now
if op_seen(a) then
  local current = made_run(a.id)
  return current and cjson.encode(current) or false
end
local run = get_run(a.id)
if not run_owned(run, a.workerId) then return false end
if not uploads_ready({ a.output }) then return redis.error_reply(UPLOAD_INCOMPLETE) end
update_run(a.id, run, {
  status = 'completed',
  output = a.output or false,
  error = false,
  availableAt = false,
  finishedAt = ms(now),
}, now)
op_done(a)
return cjson.encode(run)
`,

  // { id, workerId, status, availableAt?, finishedAt?, error, now }
  owFailRun: String.raw`
local a = cjson.decode(ARGV[1])
local now = now_ms()
-- sent again after it already took effect: the run as it is now
if op_seen(a) then
  local current = made_run(a.id)
  return current and cjson.encode(current) or false
end
local run = get_run(a.id)
if not run_owned(run, a.workerId) then return false end
update_run(a.id, run, {
  status = a.status,
  availableAt = a.availableAt or false,
  finishedAt = a.finishedAt or false,
  error = a.error,
  workerId = false,
  startedAt = false,
}, now)
op_done(a)
return cjson.encode(run)
`,

  // { id, workerId, availableAt, error }
  owRescheduleRun: String.raw`
local a = cjson.decode(ARGV[1])
local now = now_ms()
-- sent again after it already took effect: the run as it is now
if op_seen(a) then
  local current = made_run(a.id)
  return current and cjson.encode(current) or false
end
local run = get_run(a.id)
if not run_owned(run, a.workerId) then return false end
update_run(a.id, run, {
  status = 'pending',
  availableAt = a.availableAt,
  finishedAt = false,
  error = a.error,
  workerId = false,
  startedAt = false,
}, now)
op_done(a)
return cjson.encode(run)
`,

  // { id } -> { changed, run? }
  owCancelRun: String.raw`
local a = cjson.decode(ARGV[1])
local now = now_ms()
local run = get_run(a.id)
if not run then return cjson.encode({ changed = false }) end
if not ACTIVE[run.status] then return cjson.encode({ changed = false, run = run }) end
update_run(a.id, run, {
  status = 'canceled',
  workerId = false,
  availableAt = false,
  finishedAt = ms(now),
}, now)
return cjson.encode({ changed = true, run = run })
`,

  // A child in another namespace finished: wake its parent here.
  // { stepAttemptId, childNamespaceId, childId }
  owWakeParent: String.raw`
local a = cjson.decode(ARGV[1])
wake_parent_step(a.stepAttemptId, a.childNamespaceId, a.childId, now_ms())
return false
`,
};
