/** Scripts for signals. ARGV[1] is a JSON object. */
export const SIGNAL_SCRIPTS: Record<string, string> = {
  // Deliver a signal to every step attempt waiting for it, at most once per
  // step attempt, and wake the runs. Chunked data is staged once by the
  // client (dataUpload) and copied to each delivery.
  // { signal, data?, dataUpload?, idempotencyKey?, idemPeriodMs } -> { workflowRunIds: [...] }
  owSendSignal: String.raw`
local a = cjson.decode(ARGV[1])
local now = now_ms()
-- sent again after it already delivered: the same answer, and no delivery
-- to a waiter that registered since
local seen = op_seen(a)
if seen then return seen end
local idem = a.idempotencyKey and (P .. ':sigidem:' .. string.len(a.signal) .. ':' .. a.signal .. ':' .. a.idempotencyKey)
if idem then
  local earlier = redis.call('SMEMBERS', idem)
  if #earlier > 0 then return cjson.encode({ workflowRunIds = earlier, n = #earlier }) end
end
if a.dataUpload and redis.call('HLEN', P .. ':stage:' .. a.dataUpload.upload) ~= tonumber(a.dataUpload.count) then
  return redis.error_reply(UPLOAD_INCOMPLETE)
end

local delivered, seen = {}, {}
for _, step_id in ipairs(redis.call('SMEMBERS', P .. ':sigwait:' .. a.signal)) do
  local step = redis.call('HMGET', skey(step_id), 'status', 'kind', 'workflowRunId')
  if step[1] == 'running' and step[2] == 'signal-wait' and step[3] then
    local run_status = redis.call('HGET', rkey(step[3]), 'status')
    local dkey = P .. ':sigdel:' .. step_id
    if run_status and ACTIVE[run_status] and redis.call('EXISTS', dkey) == 0 then
      redis.call('HSET', dkey, 'signal', a.signal, 'workflowRunId', step[3], 'createdAt', ms(now))
      if a.data then
        redis.call('HSET', dkey, 'data', a.data)
      elseif a.dataUpload then
        redis.call('COPY', P .. ':stage:' .. a.dataUpload.upload, ckey(dkey, 'data'))
        redis.call('PERSIST', ckey(dkey, 'data'))
        redis.call('HSET', dkey, 'data', '@chunks:' .. ms(tonumber(a.dataUpload.count)))
      end
      if not seen[step[3]] then
        seen[step[3]] = true
        delivered[#delivered + 1] = step[3]
      end
    end
  end
end
if a.dataUpload then redis.call('DEL', P .. ':stage:' .. a.dataUpload.upload) end

for _, run_id in ipairs(delivered) do
  local run = get_run(run_id)
  if run and ACTIVE[run.status] and not run.workerId then
    wake_run_now(run_id, run, now)
  end
  if idem then redis.call('SADD', idem, run_id) end
end
-- the key is remembered as long as a run's idempotency key is: one day
if idem and #delivered > 0 then redis.call('PEXPIRE', idem, a.idemPeriodMs) end
local reply = cjson.encode({ workflowRunIds = delivered, n = #delivered })
op_done(a, reply)
return reply
`,

  // { stepId } -> { data? } or nil
  owGetSignalDelivery: String.raw`
local a = cjson.decode(ARGV[1])
local delivery = hgetall(P .. ':sigdel:' .. a.stepId)
if not delivery then return false end
return cjson.encode(delivery)
`,
};
