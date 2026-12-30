import { RETENTION_LIB } from "./retention.js";

/**
 * Lua helpers prepended to every script. KEYS[1] is the namespace hash tag
 * (`Keys.p`); every other key is built from it, so all keys a script touches
 * are in the same slot. Key names here mirror `keys.ts`.
 *
 * Records are hashes whose values are all strings: timestamps are epoch
 * milliseconds, payloads are JSON text, an absent field is null.
 *
 * Scripts are not rolled back on error, so every check happens before the
 * first write.
 */
const SHARED = String.raw`
local P = KEYS[1]
local TERMINAL = { completed = true, succeeded = true, failed = true, canceled = true }
local ACTIVE = { pending = true, running = true, sleeping = true }
local PAYLOAD = { config = true, context = true, input = true, output = true, error = true }
-- How long a command sent again by the client is recognised as a repeat.
local RESEND_WINDOW_MS = 60000

local function now_ms()
  local t = redis.call('TIME')
  return tonumber(t[1]) * 1000 + math.floor(tonumber(t[2]) / 1000)
end

local function ms(n)
  return string.format('%.0f', n)
end

local function hgetall(key)
  local flat = redis.call('HGETALL', key)
  if #flat == 0 then return nil end
  local t = {}
  for i = 1, #flat, 2 do t[flat[i]] = flat[i + 1] end
  return t
end

local function rkey(id) return P .. ':run:' .. id end
local function skey(id) return P .. ':step:' .. id end
local function get_run(id) return hgetall(rkey(id)) end
local function get_step(id) return hgetall(skey(id)) end

-- Key of the hash holding a record field's chunk parts, by index. Chunks live in their
-- own key space, so no record id can spell another record's chunk key.
local function ckey(key, field)
  return P .. ':chunk:' .. string.sub(key, #P + 2) .. ':' .. field
end

local function is_chunked(v)
  return type(v) == 'string' and string.sub(v, 1, 8) == '@chunks:'
end

-- A field value is a string (stored inline), false (removed), or a table
-- { upload = id, count = n } naming chunk parts staged by the client.
-- Returns false when a staged upload is missing or incomplete.
local function uploads_ready(fields)
  for _, v in pairs(fields) do
    if type(v) == 'table' then
      if redis.call('HLEN', P .. ':stage:' .. v.upload) ~= tonumber(v.count) then
        return false
      end
    end
  end
  return true
end

local UPLOAD_INCOMPLETE = 'OWR_UPLOAD_INCOMPLETE chunk upload incomplete'

-- Apply field changes to a record hash and to the in-memory copy, moving
-- staged chunk parts into place and dropping the parts they replace.
local function apply(key, rec, changes)
  local set, del = {}, {}
  for field, v in pairs(changes) do
    if is_chunked(rec[field]) then
      redis.call('DEL', ckey(key, field))
    end
    if v == false then
      if rec[field] ~= nil then del[#del + 1] = field end
      rec[field] = nil
    else
      if type(v) == 'table' then
        local chunk_key = ckey(key, field)
        redis.call('RENAME', P .. ':stage:' .. v.upload, chunk_key)
        redis.call('PERSIST', chunk_key)
        -- names this upload: a reader that sees it change while fetching the
        -- parts knows the value was replaced under it
        redis.call('HSET', chunk_key, 'id', v.upload)
        v = '@chunks:' .. ms(tonumber(v.count))
      end
      rec[field] = v
      set[#set + 1] = field
      set[#set + 1] = v
    end
  end
  if #set > 0 then redis.call('HSET', key, unpack(set)) end
  if #del > 0 then redis.call('HDEL', key, unpack(del)) end
end

-- Delete a record hash together with the chunk parts of its fields.
local function delete_record(key, rec)
  if rec then
    for field, v in pairs(rec) do
      if is_chunked(v) then redis.call('DEL', ckey(key, field)) end
    end
  end
  redis.call('DEL', key)
end

local function wake()
  redis.call('PUBLISH', P .. ':wake', '1')
end

-- Claim queues are per priority level. Normal uses the keys 1.0.0 used, so
-- runs stored before priorities existed need no migration.
local NORMAL = 100

-- The level a run queues at: its priority, or what maxAge raised it to.
local function level_of(run)
  return tonumber(run.boostedTo or run.priority) or NORMAL
end

local function claim_queue(queue, level)
  if level == NORMAL then return P .. ':claim:' .. queue end
  return P .. ':claim:' .. queue .. ':' .. ms(level)
end

local function unqueue(id, level)
  redis.call('ZREM', claim_queue('pending', level), id)
  redis.call('ZREM', claim_queue('running', level), id)
  redis.call('ZREM', P .. ':claim:boost', id)
end

-- Keep the status, claim and deadline indexes in step with a run. old_level
-- is the level the run queued at before the change, when that changed.
local function index_run(id, old_status, run, old_level)
  if old_status ~= run.status then
    if old_status then redis.call('ZREM', P .. ':runs:status:' .. old_status, id) end
    redis.call('ZADD', P .. ':runs:status:' .. run.status, run.createdAt, id)
  end
  local level = level_of(run)
  unqueue(id, level)
  if old_level and old_level ~= level then unqueue(id, old_level) end
  if TERMINAL[run.status] then
    redis.call('ZREM', P .. ':runs:deadline', id)
  else
    if run.availableAt then
      local queue = (run.status == 'pending') and 'pending' or 'running'
      redis.call('ZADD', claim_queue(queue, level), run.availableAt, id)
      if level ~= NORMAL then redis.call('ZADD', P .. ':claim:levels', level, ms(level)) end
      if run.maxAgeMs and not run.boostedTo then
        -- when this run will have waited its maxAge
        redis.call('ZADD', P .. ':claim:boost', tonumber(run.availableAt) + tonumber(run.maxAgeMs), id)
      end
    end
    if run.deadlineAt then
      redis.call('ZADD', P .. ':runs:deadline', run.deadlineAt, id)
    else
      redis.call('ZREM', P .. ':runs:deadline', id)
    end
  end
end

local on_finish

-- Change a run. The run argument is the table from get_run and is updated in place.
local function update_run(id, run, changes, now)
  local old_status = run.status
  local old_level = level_of(run)
  if changes.updatedAt == nil then changes.updatedAt = ms(now) end
  apply(rkey(id), run, changes)
  index_run(id, old_status, run, old_level)
  if TERMINAL[run.status] then
    if not TERMINAL[old_status] then on_finish(id, run, now) end
  elseif run.availableAt and not run.workerId then
    -- also for a later due time: waiting claims recompute how long to wait
    wake()
  end
end

-- Make a waiting run claimable now, unless it already is.
local function wake_run_now(id, run, now)
  if (not run.availableAt) or tonumber(run.availableAt) > now then
    update_run(id, run, { availableAt = ms(now) }, now)
  else
    update_run(id, run, {}, now)
  end
end

-- A child run finished: wake the parent run waiting on it in this namespace.
local function wake_parent_step(step_id, child_ns, child_id, now)
  local step = get_step(step_id)
  if not step or step.kind ~= 'workflow' or step.status ~= 'running' then return false end
  if step.childWorkflowRunNamespaceId ~= child_ns or step.childWorkflowRunId ~= child_id then
    return false
  end
  local parent = get_run(step.workflowRunId)
  if not parent then return false end
  if parent.status == 'sleeping' or (parent.status == 'running' and not parent.workerId) then
    wake_run_now(step.workflowRunId, parent, now)
    return true
  end
  return false
end

local function idem_key(workflow_name, key)
  return P .. ':idem:' .. string.len(workflow_name) .. ':' .. workflow_name .. ':' .. key
end

-- Every call carries an operation id. A script whose repeat could act on
-- state that changed since (a run claimed again, a new signal waiter) records
-- the id once it has written, and answers a repeat without writing.
local function op_seen(a)
  return a.opId and redis.call('GET', P .. ':op:' .. a.opId)
end

local function op_done(a, value)
  if a.opId then redis.call('SET', P .. ':op:' .. a.opId, value or '1', 'PX', RESEND_WINDOW_MS) end
end

-- Record, for a short while and without payloads, the run a create with this
-- request id resulted in.
local function remember_made(request_id, run, px)
  local kept = {}
  for field, v in pairs(run) do
    if not PAYLOAD[field] then kept[field] = v end
  end
  redis.call('SET', P .. ':gone:' .. request_id, cjson.encode(kept), 'PX', px or RESEND_WINDOW_MS)
end

--RETENTION--

-- Which existing runs count as a duplicate, by scope and by how far the
-- existing run has got.
local IDEM_SCOPE = {
  pending = { pending = true },
  active = { pending = true, running = true },
  completed = { pending = true, running = true, completed = true },
  all = { pending = true, running = true, completed = true, failed = true, canceled = true },
}

-- What happens to a duplicate that counts; anything not listed is returned.
local IDEM_ACTION = {
  updatePending = { pending = 'update' },
  cancelAndReplace = { pending = 'replace', running = 'replace' },
  supersede = { pending = 'update', running = 'replace' },
}

-- How far a run has got: pending until first claimed, running until it
-- finishes (a run waiting for a retry has started), then how it ended.
local function phase_of(run)
  if run.status == 'succeeded' then return 'completed' end
  if TERMINAL[run.status] then return run.status end
  if run.status == 'pending' and run.attempts == '0' then return 'pending' end
  return 'running'
end

on_finish = function(id, run, now)
  -- the idempotency lifetime starts now, if a finished run counts at all
  -- a child's key has no lifetime of its own: it goes when the child does
  if run.idempotencyKey and run.idemTtlMs and not run.parentStepAttemptId then
    local ik = idem_key(run.workflowName, run.idempotencyKey)
    if redis.call('GET', ik) == id then
      local scope = IDEM_SCOPE[run.idemScope or 'all'] or IDEM_SCOPE.all
      if scope[phase_of(run)] then
        redis.call('PEXPIRE', ik, run.idemTtlMs)
      else
        redis.call('DEL', ik)
      end
    end
  end
  if run.parentStepAttemptId and run.parentStepAttemptNamespaceId == run.namespaceId then
    wake_parent_step(run.parentStepAttemptId, run.namespaceId, id, now)
  end
  after_finish(id, run, now)
end

-- A run this id was already given to: the run itself, or what was kept of it
-- if retention has removed it since. A client that lost the reply to a
-- create sends the create again; it must get that run, not a second one.
local function made_run(id)
  local run = get_run(id)
  if run then return run end
  local gone = redis.call('GET', P .. ':gone:' .. id)
  if not gone then return nil end
  local kept = cjson.decode(gone)
  -- a create answered with an earlier run (same idempotency key) is recorded
  -- under its own id: prefer that run as it is now, if it is still there
  if kept.id ~= id then return get_run(kept.id) or kept end
  return kept
end

-- Insert a pending run from a table of fields.
-- idem is { ttlMs, scope, strategy } for a create that deduplicates on the
-- run's idempotency key by the configured rules, { legacy, periodMs, cutoff }
-- for one that does it OpenWorkflow's way, and absent otherwise.
local function insert_run(r, now, idem)
  local ik = r.idempotencyKey and idem_key(r.workflowName, r.idempotencyKey)
  if ik and idem and idem.legacy then
    -- no idempotency option applies: a run with this key created at or after
    -- the cutoff is returned, as OpenWorkflow's SQL backends do. The window
    -- is measured on the caller's clock, like theirs.
    local existing_id = redis.call('GET', ik)
    if existing_id then
      local existing = get_run(existing_id)
      if existing and tonumber(existing.createdAt) >= tonumber(idem.cutoff) then
        if existing_id ~= r.id then remember_made(r.id, existing) end
        return existing
      end
    end
    redis.call('SET', ik, r.id, 'PX', idem.periodMs)
    idem = nil
  elseif ik and idem then
    local existing_id = redis.call('GET', ik)
    -- the run, or what was kept of it if retention removed it
    local existing = existing_id and made_run(existing_id)
    if existing and not existing.idemScope and redis.call('EXISTS', rkey(existing.id)) == 1 then
      -- created before these rules covered its workflow, with a key that
      -- runs out a day after creation: bring it under the rules
      local changes = { idemScope = idem.scope }
      if idem.ttlMs then changes.idemTtlMs = ms(idem.ttlMs) end
      apply(rkey(existing.id), existing, changes)
      if not TERMINAL[existing.status] then
        redis.call('PERSIST', ik)
      else
        local left = idem.ttlMs and
          (tonumber(existing.finishedAt or existing.updatedAt) + tonumber(idem.ttlMs) - now)
        if not left then
          redis.call('PERSIST', ik)
        elseif left > 0 then
          redis.call('PEXPIRE', ik, left)
        else
          redis.call('DEL', ik)
          existing = nil
        end
      end
    end
    local phase = existing and phase_of(existing)
    if existing and (IDEM_SCOPE[idem.scope] or IDEM_SCOPE.all)[phase] then
      local action = (IDEM_ACTION[idem.strategy] or {})[phase]
      if action == 'update' then
        update_run(existing.id, existing, {
          input = r.input or false,
          availableAt = r.availableAt or ms(now),
          deadlineAt = r.deadlineAt or false,
          -- its wait starts over, so a rise from maxAge does too
          boostedTo = false,
        }, now)
      end
      if action ~= 'replace' then
        -- this request made no run of its own; sent again, it must still
        -- not make one, nor update twice
        if existing.id ~= r.id then remember_made(r.id, existing) end
        return existing
      end
      -- the key is the new run's before the old one finishes, so finishing
      -- and retention treat the old run as one that no longer holds it
      redis.call('SET', ik, r.id)
      update_run(existing.id, existing, {
        status = 'canceled',
        workerId = false,
        availableAt = false,
        finishedAt = ms(now),
      }, now)
    end
    -- no expiry while the run is going: on_finish starts the lifetime
    redis.call('SET', ik, r.id)
  elseif ik then
    redis.call('SET', ik, r.id, 'NX')
  end
  -- a child takes its parent's priority when that is higher
  local parent_run_id = nil
  if r.parentStepAttemptId and r.parentStepAttemptNamespaceId == r.namespaceId then
    parent_run_id = redis.call('HGET', skey(r.parentStepAttemptId), 'workflowRunId')
    if parent_run_id then
      local inherited = tonumber(redis.call('HGET', rkey(parent_run_id), 'priority')) or NORMAL
      if inherited > (tonumber(r.priority) or NORMAL) then r.priority = ms(inherited) end
    end
  end
  local run = {}
  local fields = {}
  for k, v in pairs(r) do fields[k] = v end
  fields.status = 'pending'
  fields.attempts = '0'
  fields.createdAt = ms(now)
  fields.updatedAt = ms(now)
  if not fields.availableAt then fields.availableAt = ms(now) end
  if ik and idem then
    if idem.ttlMs then fields.idemTtlMs = ms(idem.ttlMs) end
    fields.idemScope = idem.scope
  end
  apply(rkey(r.id), run, fields)
  redis.call('ZADD', P .. ':runs:all', run.createdAt, r.id)
  redis.call('ZADD', P .. ':runs:wf:' .. run.workflowName, run.createdAt, r.id)
  index_run(r.id, nil, run)
  if parent_run_id then
    redis.call('SADD', P .. ':run:' .. parent_run_id .. ':children', r.id)
    redis.call('HSET', rkey(r.id), 'parentRunId', parent_run_id)
    run.parentRunId = parent_run_id
  end
  wake()
  return run
end

-- Members of a sorted set in (score, member) order from a cursor, at most n.
-- accept(member) filters; the cursor itself is excluded.
local function list_members(zkey, desc, cscore, cmember, n, accept)
  local out = {}
  local function take(members)
    for _, m in ipairs(members) do
      if #out >= n then return end
      if (not accept) or accept(m) then out[#out + 1] = m end
    end
  end
  if cscore then
    local same
    if desc then
      same = redis.call('ZREVRANGEBYSCORE', zkey, cscore, cscore)
    else
      same = redis.call('ZRANGEBYSCORE', zkey, cscore, cscore)
    end
    local beyond = {}
    for _, m in ipairs(same) do
      if (desc and m < cmember) or ((not desc) and m > cmember) then
        beyond[#beyond + 1] = m
      end
    end
    take(beyond)
  end
  local offset = 0
  local page = math.max(n, 100)
  while #out < n do
    local batch
    if desc then
      batch = redis.call('ZREVRANGEBYSCORE', zkey, cscore and ('(' .. cscore) or '+inf', '-inf', 'LIMIT', offset, page)
    else
      batch = redis.call('ZRANGEBYSCORE', zkey, cscore and ('(' .. cscore) or '-inf', '+inf', 'LIMIT', offset, page)
    end
    if #batch == 0 then break end
    take(batch)
    offset = offset + #batch
  end
  return out
end

-- cjson encodes an empty Lua table as an object; the client treats a
-- missing or non-array "rows" as empty.
local function rows_reply(rows)
  return cjson.encode({ rows = rows, n = #rows })
end

local function run_owned(run, worker_id)
  return run and run.status == 'running' and run.workerId == worker_id
end

-- Sorted-set member of a step attempt: orders by step index, then id.
local function step_member(step)
  local index = step.stepIndex and (tonumber(step.stepIndex) + 1) or 0
  return string.format('%010d', index) .. ':' .. step.id
end
`;

/** The shared library with the retention helpers spliced in. */
export const LIB = SHARED.replace("--RETENTION--", RETENTION_LIB);
