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

-- aging, as the claiming backend is configured: points gained per second of
-- waiting, and the level aging or maxAge raises a run to at most
local aging = RET.aging or {}
local rate = tonumber(aging.rate) or 0
local cap = tonumber(aging.max) or 300

-- raise runs that have waited their maxAge before any work is chosen, so a
-- raised run is never passed over; a bounded number per claim
for _ = 1, 10 do
  local due = redis.call('ZRANGEBYSCORE', P .. ':claim:boost', '-inf', now, 'LIMIT', 0, 100)
  if #due == 0 then break end
  for _, id in ipairs(due) do
    redis.call('ZREM', P .. ':claim:boost', id)
    local run = get_run(id)
    if run and ACTIVE[run.status] and run.availableAt and not run.boostedTo then
      local level = level_of(run)
      if level < cap then
        apply(rkey(id), run, { boostedTo = ms(cap) })
        index_run(id, run.status, run, level)
      end
    end
  end
end

-- the levels in use, highest first, Normal among them
local levels = {}
local seen_normal = false
for _, member in ipairs(redis.call('ZREVRANGE', P .. ':claim:levels', 0, -1)) do
  local level = tonumber(member)
  if level < NORMAL and not seen_normal then
    levels[#levels + 1] = NORMAL
    seen_normal = true
  end
  levels[#levels + 1] = level
end
if not seen_normal then levels[#levels + 1] = NORMAL end

-- set when the budget for failing expired runs ran out: the claim stops
local exhausted = false

-- the first claimable run of one queue: by availableAt, then createdAt
local function head_of(queue)
  while true do
    local first = redis.call('ZRANGEBYSCORE', queue, '-inf', now, 'LIMIT', 0, 1, 'WITHSCORES')
    if #first == 0 then return nil, nil end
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
        if expired_budget <= 0 then
          exhausted = true
          return nil, nil
        end
        expired_budget = expired_budget - 1
        fail_expired(id, run)
        stale = true
      elseif not best_run or tonumber(run.createdAt) < tonumber(best_run.createdAt) then
        best, best_run = id, run
      end
    end
    if best then return best, best_run end
    if not stale then return nil, nil end
  end
end

-- What head_of found, by queue, kept for the claims of this batch: a queue
-- is read again only after a run was claimed from it. false = nothing due.
local heads = {}
-- the levels that may still have due work, highest first
local live = levels

local function cached_head(queue)
  local head = heads[queue]
  if head == nil then
    local budget = expired_budget
    local id, run = head_of(queue)
    if expired_budget ~= budget then
      -- failing a run can wake its parent in another queue: read all again
      heads = {}
      live = levels
    end
    head = id and { id, run } or false
    heads[queue] = head
  end
  return head
end

-- The next run to claim: highest effective priority; at equal priority a
-- run never claimed before a resumed one, then by availableAt, then
-- createdAt. A level's effective priority grows with how long its head has
-- waited, up to the cap; the head of a queue has waited longest.
local function next_claimable()
  local best, best_run, best_rank, best_queue = nil, nil, nil, nil
  local idle = false
  for _, level in ipairs(live) do
    -- levels come highest first: nothing lower can reach a level above the cap
    if best and (rate == 0 or best_rank[1] > cap) then break end
    local found = false
    for order, name in ipairs({ 'pending', 'running' }) do
      local queue = claim_queue(name, level)
      local head = cached_head(queue)
      if exhausted then return nil, nil end
      if head then
        found = true
        local id, run = head[1], head[2]
        local effective = level
        if rate > 0 and level < cap then
          effective = math.min(cap, level + rate * (now - tonumber(run.availableAt)) / 1000)
        end
        local rank = { effective, -order, -tonumber(run.availableAt), -tonumber(run.createdAt) }
        local better = best == nil
        if not better then
          for i = 1, 4 do
            if rank[i] ~= best_rank[i] then
              better = rank[i] > best_rank[i]
              break
            end
          end
        end
        if better then best, best_run, best_rank, best_queue = id, run, rank, queue end
        -- without aging the first run found at the highest level is the one
        if rate == 0 then break end
      end
    end
    if not found then idle = true end
  end
  if idle then
    -- leave out the levels with nothing due for the rest of this batch
    local still = {}
    for _, level in ipairs(live) do
      if heads[claim_queue('pending', level)] ~= false or heads[claim_queue('running', level)] ~= false then
        still[#still + 1] = level
      end
    end
    live = still
  end
  if best_queue then heads[best_queue] = nil end
  return best, best_run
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
      -- a rise from maxAge is used up by this claim
      boostedTo = false,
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
local function earliest(queue)
  local head = redis.call('ZRANGE', queue, 0, 0, 'WITHSCORES')
  if #head == 0 then return false end
  local score = tonumber(head[2])
  if not reply.nextAvailableAt or score < reply.nextAvailableAt then
    reply.nextAvailableAt = score
  end
  return true
end
earliest(P .. ':runs:deadline')
for _, level in ipairs(levels) do
  local pending = earliest(claim_queue('pending', level))
  local running = earliest(claim_queue('running', level))
  -- a level with nothing queued is no longer in use
  if level ~= NORMAL and not pending and not running then
    redis.call('ZREM', P .. ':claim:levels', ms(level))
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
