/** Scripts for recurring schedules and reruns. ARGV[1] is a JSON object. */
export const SCHEDULE_SCRIPTS: Record<string, string> = {
  // { schedule: { id, namespaceId, workflowName, input?, cron, timezone }, nextRunAt }
  owUpsertSchedule: String.raw`
local a = cjson.decode(ARGV[1])
local now = now_ms()
local s = a.schedule
local key = P .. ':sched:' .. s.id
-- sent again after it already took effect: the schedule as it is now
if op_seen(a) then
  local current = hgetall(key)
  return current and cjson.encode(current) or false
end
if not uploads_ready(s) then return redis.error_reply(UPLOAD_INCOMPLETE) end
local existing = hgetall(key)
if existing then
  local changes = {
    workflowName = s.workflowName,
    input = s.input or false,
    cron = s.cron,
    timezone = s.timezone,
    updatedAt = ms(now),
  }
  -- a new cron or timezone restarts an active schedule; a paused one stays paused
  if existing.nextRunAt and (existing.cron ~= s.cron or existing.timezone ~= s.timezone) then
    changes.nextRunAt = a.nextRunAt
  end
  apply(key, existing, changes)
  if existing.nextRunAt then redis.call('ZADD', P .. ':scheds:due', existing.nextRunAt, s.id) end
  op_done(a)
  return cjson.encode(existing)
end
local created = {}
s.nextRunAt = a.nextRunAt
s.createdAt = ms(now)
s.updatedAt = ms(now)
apply(key, created, s)
redis.call('ZADD', P .. ':scheds:all', created.createdAt, s.id)
redis.call('ZADD', P .. ':scheds:due', created.nextRunAt, s.id)
op_done(a)
return cjson.encode(created)
`,

  // { id }
  owGetSchedule: String.raw`
local a = cjson.decode(ARGV[1])
local schedule = hgetall(P .. ':sched:' .. a.id)
if not schedule then return false end
return cjson.encode(schedule)
`,

  // { desc, cursorScore?, cursorId?, limit }
  owListSchedules: String.raw`
local a = cjson.decode(ARGV[1])
local ids = list_members(P .. ':scheds:all', a.desc, a.cursorScore, a.cursorId, a.limit, nil)
local rows = {}
for _, id in ipairs(ids) do
  local schedule = hgetall(P .. ':sched:' .. id)
  if schedule then rows[#rows + 1] = schedule end
end
return rows_reply(rows)
`,

  // Set or clear the next run time, only if the schedule is still what the
  // caller saw: nextRunAt was computed from that cron and timezone.
  // { id, wasPaused, cron, timezone, nextRunAt? } -> schedule, or { conflict }
  owSetScheduleNext: String.raw`
local a = cjson.decode(ARGV[1])
local now = now_ms()
local key = P .. ':sched:' .. a.id
-- sent again after it already took effect: the schedule as it is now
if op_seen(a) then
  local current = hgetall(key)
  return current and cjson.encode(current) or false
end
local schedule = hgetall(key)
if not schedule then return false end
if schedule.cron ~= a.cron or schedule.timezone ~= a.timezone then
  return cjson.encode({ conflict = true })
end
if (schedule.nextRunAt == nil) == a.wasPaused then
  apply(key, schedule, { nextRunAt = a.nextRunAt or false, updatedAt = ms(now) })
  if schedule.nextRunAt then
    redis.call('ZADD', P .. ':scheds:due', schedule.nextRunAt, a.id)
  else
    redis.call('ZREM', P .. ':scheds:due', a.id)
  end
end
op_done(a)
return cjson.encode(schedule)
`,

  // { id }
  owDeleteSchedule: String.raw`
local a = cjson.decode(ARGV[1])
local key = P .. ':sched:' .. a.id
-- sent again after it already deleted: leave a schedule registered since
if op_seen(a) then return false end
delete_record(key, hgetall(key))
redis.call('ZREM', P .. ':scheds:all', a.id)
redis.call('ZREM', P .. ':scheds:due', a.id)
op_done(a)
return false
`,

  // { before, limit } -> schedules due at or before "before", soonest first
  owDueSchedules: String.raw`
local a = cjson.decode(ARGV[1])
local ids = redis.call('ZRANGEBYSCORE', P .. ':scheds:due', '-inf', a.before, 'LIMIT', 0, a.limit)
local rows = {}
for _, id in ipairs(ids) do
  local schedule = hgetall(P .. ':sched:' .. id)
  if schedule then
    rows[#rows + 1] = { id = id, workflowName = schedule.workflowName, cron = schedule.cron, timezone = schedule.timezone, nextRunAt = schedule.nextRunAt }
  else
    redis.call('ZREM', P .. ':scheds:due', id)
  end
end
return rows_reply(rows)
`,

  // Enqueue one run per due schedule and advance it, skipping schedules
  // another dispatcher already advanced or whose definition changed since
  // "next" was computed from it.
  // { before, namespaceId, items: [{ id, expectNext, cron, timezone, workflowName, next, runId, priority?, maxAgeMs? }] } -> count
  owEnqueueScheduled: String.raw`
local a = cjson.decode(ARGV[1])
local now = now_ms()
-- sent again after it already enqueued: the count it reported then
local seen = op_seen(a)
if seen then return seen end
local count = 0
for _, item in ipairs(a.items) do
  local key = P .. ':sched:' .. item.id
  local schedule = hgetall(key)
  if schedule and schedule.nextRunAt == item.expectNext
    and schedule.cron == item.cron and schedule.timezone == item.timezone
    -- the priority sent with the item belongs to the workflow it was read with
    and (item.workflowName == nil or schedule.workflowName == item.workflowName) then
    redis.call('HSET', key, 'nextRunAt', item.next, 'updatedAt', a.before)
    redis.call('ZADD', P .. ':scheds:due', item.next, item.id)
    local run = {
      id = item.runId,
      namespaceId = a.namespaceId,
      workflowName = schedule.workflowName,
      config = '{}',
      workflowScheduleId = item.id,
      availableAt = a.before,
      priority = item.priority,
      maxAgeMs = item.maxAgeMs,
    }
    insert_run(run, now, nil)
    -- the input may be chunked: copy it as stored
    if schedule.input then
      redis.call('HSET', rkey(item.runId), 'input', schedule.input)
      if is_chunked(schedule.input) then
        redis.call('COPY', ckey(key, 'input'), ckey(rkey(item.runId), 'input'))
      end
    end
    count = count + 1
  end
end
op_done(a, cjson.encode(count))
return cjson.encode(count)
`,

  // Insert a rerun and copy the source's completed steps before stepIndex.
  // { run: fields, sourceId, stepIndex?, newIds: [...] }
  owRerun: String.raw`
local a = cjson.decode(ARGV[1])
local now = now_ms()
local made = made_run(a.run.id)
if made then return cjson.encode(made) end
if not uploads_ready(a.run) then return redis.error_reply(UPLOAD_INCOMPLETE) end
local run = insert_run(a.run, now, nil)
if a.stepIndex then
  local next_id = 1
  for _, member in ipairs(redis.call('ZRANGE', P .. ':steps:' .. a.sourceId, 0, -1)) do
    local step = get_step(string.sub(member, 12))
    if step and (step.status == 'completed' or step.status == 'succeeded')
      and step.stepIndex and tonumber(step.stepIndex) < a.stepIndex and a.newIds[next_id] then
      local source_key = skey(step.id)
      local new_id = a.newIds[next_id]
      next_id = next_id + 1
      local copy = {}
      for field, v in pairs(step) do copy[#copy + 1] = field; copy[#copy + 1] = v end
      redis.call('HSET', skey(new_id), unpack(copy))
      redis.call('HSET', skey(new_id), 'id', new_id, 'workflowRunId', run.id)
      for field, v in pairs(step) do
        if is_chunked(v) then
          redis.call('COPY', ckey(source_key, field), ckey(skey(new_id), field))
        end
      end
      step.id = new_id
      redis.call('ZADD', P .. ':steps:' .. run.id, step.createdAt, step_member(step))
    end
  end
end
return cjson.encode(run)
`,
};
