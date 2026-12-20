package redis

import goredis "github.com/redis/go-redis/v9"

// Lua scripts for atomic task lifecycle transitions.
// All timestamps use Redis server TIME in integer microseconds, which fits cleanly
// within IEEE-754 float64's 53-bit exact integer range (~9e15, valid past year 2255).

var (
	// KEYS[1]: taskKey(id)
	// KEYS[2]: pendingKey()
	// KEYS[3]: pendingCustomKey()
	// KEYS[4]: idemKey(idempotencyKey) (unused if ARGV[5] == "")
	// ARGV[1]: id
	// ARGV[2]: type
	// ARGV[3]: payload
	// ARGV[4]: availableAtUs ("0" means use Redis server TIME)
	// ARGV[5]: idempotencyKey (empty string if none)
	// ARGV[6]: idemHash
	// ARGV[7]: keyPrefix
	// Returns:
	//   {1, availableAtUsStr, createdAtUsStr} when created
	//   {0, field, val, ...} when idempotent match found
	//   {"ERR_IDEMPOTENCY_CONFLICT"} when idempotency key conflicts
	//   {"ERR_TASK_EXISTS"} when task ID already exists (when Create is called with strict=1 in ARGV[8])
	//   {"ERR_IDEM_EXISTS"} when idempotency key already exists in strict Create mode
	// ARGV[8]: "1" for strict Create (fail on duplicate ID or idempotency key), "0" for CreateOrGet
	createTaskScript = goredis.NewScript(`
local function nowMicros()
	local t = redis.call('TIME')
	return tonumber(t[1]) * 1000000 + tonumber(t[2])
end

local taskKey = KEYS[1]
local pendingKey = KEYS[2]
local pendingCustomKey = KEYS[3]
local idemKey = KEYS[4]

local id = ARGV[1]
local taskType = ARGV[2]
local payload = ARGV[3]
local availArg = tonumber(ARGV[4])
local idempotencyKey = ARGV[5]
local idemHash = ARGV[6]
local prefix = ARGV[7]
local strict = ARGV[8] == '1'

if idempotencyKey ~= '' then
	local existingID = redis.call('GET', idemKey)
	if existingID then
		if strict then
			return {'ERR_IDEM_EXISTS'}
		end
		local existingKey = prefix .. 'task:' .. existingID
		local existingHash = redis.call('HGET', existingKey, 'idem_hash')
		if existingHash ~= idemHash then
			return {'ERR_IDEMPOTENCY_CONFLICT'}
		end
		local fields = redis.call('HGETALL', existingKey)
		local res = {0}
		for i = 1, #fields do
			res[#res + 1] = fields[i]
		end
		return res
	end
end

if strict and redis.call('EXISTS', taskKey) == 1 then
	return {'ERR_TASK_EXISTS'}
end

local nowUs = nowMicros()
local createdUs = nowUs
local availUs = availArg
local isCustomAvail = false
if availUs == nil or availUs <= 0 then
	availUs = nowUs
else
	isCustomAvail = true
end

redis.call('HSET', taskKey,
	'id', id,
	'type', taskType,
	'payload', payload,
	'idempotency_key', idempotencyKey,
	'idem_hash', idemHash,
	'status', 'pending',
	'attempts', '0',
	'available_at_us', string.format('%.0f', availUs),
	'fencing_token', '0',
	'created_at_us', string.format('%.0f', createdUs)
)

redis.call('ZADD', pendingKey, availUs, id)
if isCustomAvail then
	redis.call('ZADD', pendingCustomKey, createdUs, id)
end
if idempotencyKey ~= '' then
	redis.call('SET', idemKey, id)
end

return {1, string.format('%.0f', availUs), string.format('%.0f', createdUs)}
`)

	// KEYS[1]: pendingKey()
	// KEYS[2]: pendingCustomKey()
	// KEYS[3]: retryWaitKey()
	// KEYS[4]: processingKey()
	// KEYS[5]: dlqKey()
	// ARGV[1]: workerID
	// ARGV[2]: leaseUs
	// ARGV[3]: maxAttempts
	// ARGV[4]: keyPrefix
	// Returns:
	//   { exhaustedFlatArray, claimedFlag (0|1), leaseRecoveredFlag (0|1), id, type, payload, idempotency_key, status, attempts, available_at_us, last_error, last_attempt_at_us, worker_id, lease_expires_at_us, fencing_token, created_at_us }
	//   where exhaustedFlatArray is { id1, type1, attempts1, lastError1, id2, ... }
	claimNextScript = goredis.NewScript(`
local function nowMicros()
	local t = redis.call('TIME')
	return tonumber(t[1]) * 1000000 + tonumber(t[2])
end

local function dlqScore(lastAttemptUs, createdUs)
	if lastAttemptUs and lastAttemptUs > 0 then
		return lastAttemptUs
	end
	if createdUs and createdUs > 0 then
		return createdUs / 1000000
	end
	return 0
end

local function lessCandidate(aScore, aCreated, aID, bScore, bCreated, bID)
	if aScore ~= bScore then
		return aScore < bScore
	end
	if aCreated ~= bCreated then
		return aCreated < bCreated
	end
	return aID < bID
end

local pendingKey = KEYS[1]
local pendingCustomKey = KEYS[2]
local retryWaitKey = KEYS[3]
local processingKey = KEYS[4]
local dlqKey = KEYS[5]

local workerID = ARGV[1]
local leaseUs = tonumber(ARGV[2])
local maxAttempts = tonumber(ARGV[3])
local prefix = ARGV[4]

local nowUs = nowMicros()
local exhausted = {}

local bestID = nil
local bestSource = nil
local bestScore = nil
local bestCreated = nil

-- 1. Reap bounded batch of expired processing tasks: fail exhausted ones, pick earliest recoverable one.
local expired = redis.call('ZRANGEBYSCORE', processingKey, '-inf', nowUs, 'WITHSCORES', 'LIMIT', 0, 32)
for i = 1, #expired, 2 do
	local id = expired[i]
	local expScore = tonumber(expired[i + 1])
	local tk = prefix .. 'task:' .. id
	local vals = redis.call('HMGET', tk, 'status', 'attempts', 'type', 'last_error', 'last_attempt_at_us', 'created_at_us')
	local status = vals[1]
	if status == 'processing' then
		local attempts = tonumber(vals[2]) or 0
		local taskType = vals[3] or ''
		local lastErr = vals[4]
		local lastAttemptUs = tonumber(vals[5]) or 0
		local createdUs = tonumber(vals[6]) or 0

		if attempts >= maxAttempts then
			local errMsg = lastErr
			if not errMsg or errMsg == '' then
				errMsg = 'max attempts exhausted: lease expired'
			end
			redis.call('HSET', tk,
				'status', 'failed',
				'completed_at_us', string.format('%.0f', nowUs),
				'last_error', errMsg
			)
			redis.call('HDEL', tk, 'worker_id', 'lease_expires_at_us')
			redis.call('ZREM', processingKey, id)
			redis.call('ZADD', dlqKey, dlqScore(lastAttemptUs, createdUs), id)

			exhausted[#exhausted + 1] = id
			exhausted[#exhausted + 1] = taskType
			exhausted[#exhausted + 1] = tostring(attempts)
			exhausted[#exhausted + 1] = errMsg
		else
			if not bestID or lessCandidate(expScore, createdUs, id, bestScore, bestCreated, bestID) then
				bestID = id
				bestSource = 'processing'
				bestScore = expScore
				bestCreated = createdUs
			end
		end
	else
		redis.call('ZREM', processingKey, id)
	end
end

local customCount = nil
local function getCustomCount()
	if customCount == nil then
		customCount = redis.call('ZCARD', pendingCustomKey)
	end
	return customCount
end

-- 2. Inspect earliest eligible task without scanning ties unless scores actually collide.
local function checkReadyQueue(zkey, sourceName)
	local top = redis.call('ZRANGEBYSCORE', zkey, '-inf', nowUs, 'WITHSCORES', 'LIMIT', 0, 2)
	if #top == 0 then
		return
	end
	local firstID = top[1]
	local minScore = tonumber(top[2])
	local hasInternalTie = (#top >= 4 and tonumber(top[4]) == minScore)

	if not hasInternalTie or (sourceName == 'pending' and getCustomCount() == 0) then
		if not bestID or minScore < bestScore then
			bestID = firstID
			bestSource = sourceName
			bestScore = minScore
			bestCreated = nil
			return
		end
		if minScore == bestScore then
			if bestCreated == nil then
				bestCreated = tonumber(redis.call('HGET', prefix .. 'task:' .. bestID, 'created_at_us')) or 0
			end
			local createdUs = tonumber(redis.call('HGET', prefix .. 'task:' .. firstID, 'created_at_us')) or 0
			if lessCandidate(minScore, createdUs, firstID, bestScore, bestCreated, bestID) then
				bestID = firstID
				bestSource = sourceName
				bestScore = minScore
				bestCreated = createdUs
			end
		end
		return
	end

	if bestID and minScore > bestScore then
		return
	end

	local tied = redis.call('ZRANGEBYSCORE', zkey, minScore, minScore, 'LIMIT', 0, 32)
	for _, id in ipairs(tied) do
		local createdUs = tonumber(redis.call('HGET', prefix .. 'task:' .. id, 'created_at_us')) or 0
		if bestID and minScore == bestScore and bestCreated == nil then
			bestCreated = tonumber(redis.call('HGET', prefix .. 'task:' .. bestID, 'created_at_us')) or 0
		end
		if not bestID or lessCandidate(minScore, createdUs, id, bestScore, bestCreated, bestID) then
			bestID = id
			bestSource = sourceName
			bestScore = minScore
			bestCreated = createdUs
		end
	end
end

checkReadyQueue(pendingKey, 'pending')
checkReadyQueue(retryWaitKey, 'retry_wait')

if not bestID then
	return {exhausted, 0, 0}
end

-- 3. Atomically claim bestID.
local tk = prefix .. 'task:' .. bestID
if bestSource == 'pending' then
	redis.call('ZREM', pendingKey, bestID)
	if getCustomCount() > 0 then
		redis.call('ZREM', pendingCustomKey, bestID)
	end
elseif bestSource == 'retry_wait' then
	redis.call('ZREM', retryWaitKey, bestID)
else
	redis.call('ZREM', processingKey, bestID)
end

local newAttempts = redis.call('HINCRBY', tk, 'attempts', 1)
local newToken = redis.call('HINCRBY', tk, 'fencing_token', 1)
local leaseExpUs = nowUs + leaseUs

redis.call('HSET', tk,
	'status', 'processing',
	'last_attempt_at_us', string.format('%.0f', nowUs),
	'worker_id', workerID,
	'lease_expires_at_us', string.format('%.0f', leaseExpUs)
)
redis.call('ZADD', processingKey, leaseExpUs, bestID)

local leaseRecovered = 0
if bestSource == 'processing' then
	leaseRecovered = 1
end

local meta = redis.call('HMGET', tk, 'type', 'payload', 'idempotency_key', 'available_at_us', 'last_error', 'created_at_us')
return {
	exhausted,
	1,
	leaseRecovered,
	bestID,
	meta[1] or '',
	meta[2] or '',
	meta[3] or '',
	'processing',
	tostring(newAttempts),
	meta[4] or '',
	meta[5] or '',
	string.format('%.0f', nowUs),
	workerID,
	string.format('%.0f', leaseExpUs),
	tostring(newToken),
	meta[6] or ''
}
`)

	// KEYS[1]: taskKey(id)
	// KEYS[2]: processingKey()
	// ARGV[1]: id
	// ARGV[2]: workerID
	// ARGV[3]: fencingToken
	// ARGV[4]: leaseUs
	// Returns: 1 on success, 0 on lease lost
	renewLeaseScript = goredis.NewScript(`
local function nowMicros()
	local t = redis.call('TIME')
	return tonumber(t[1]) * 1000000 + tonumber(t[2])
end

local tk = KEYS[1]
local processingKey = KEYS[2]
local id = ARGV[1]
local workerID = ARGV[2]
local fencingToken = ARGV[3]
local leaseUs = tonumber(ARGV[4])

local vals = redis.call('HMGET', tk, 'status', 'worker_id', 'fencing_token', 'lease_expires_at_us')
local status = vals[1]
local curWorker = vals[2]
local curToken = vals[3]
local curExp = tonumber(vals[4])

local nowUs = nowMicros()
if status ~= 'processing' or curWorker ~= workerID or curToken ~= fencingToken or not curExp or curExp <= nowUs then
	return 0
end

local newExp = nowUs + leaseUs
redis.call('HSET', tk, 'lease_expires_at_us', string.format('%.0f', newExp))
redis.call('ZADD', processingKey, newExp, id)
return 1
`)

	// KEYS[1]: taskKey(id)
	// KEYS[2]: processingKey()
	// ARGV[1]: id
	// ARGV[2]: workerID
	// ARGV[3]: fencingToken
	// Returns: 1 on success, 0 on lease lost
	completeScript = goredis.NewScript(`
local function nowMicros()
	local t = redis.call('TIME')
	return tonumber(t[1]) * 1000000 + tonumber(t[2])
end

local tk = KEYS[1]
local processingKey = KEYS[2]
local id = ARGV[1]
local workerID = ARGV[2]
local fencingToken = ARGV[3]

local vals = redis.call('HMGET', tk, 'status', 'worker_id', 'fencing_token')
if vals[1] ~= 'processing' or vals[2] ~= workerID or vals[3] ~= fencingToken then
	return 0
end

local nowUs = nowMicros()
redis.call('HSET', tk,
	'status', 'completed',
	'completed_at_us', string.format('%.0f', nowUs)
)
redis.call('HDEL', tk, 'last_error', 'worker_id', 'lease_expires_at_us')
redis.call('ZREM', processingKey, id)
return 1
`)

	// KEYS[1]: taskKey(id)
	// KEYS[2]: processingKey()
	// KEYS[3]: dlqKey()
	// ARGV[1]: id
	// ARGV[2]: workerID
	// ARGV[3]: fencingToken
	// ARGV[4]: lastError (empty string means keep existing)
	// Returns: 1 on success, 0 on lease lost
	failScript = goredis.NewScript(`
local function nowMicros()
	local t = redis.call('TIME')
	return tonumber(t[1]) * 1000000 + tonumber(t[2])
end

local function dlqScore(lastAttemptUs, createdUs)
	if lastAttemptUs and lastAttemptUs > 0 then
		return lastAttemptUs
	end
	if createdUs and createdUs > 0 then
		return createdUs / 1000000
	end
	return 0
end

local tk = KEYS[1]
local processingKey = KEYS[2]
local dlqKey = KEYS[3]
local id = ARGV[1]
local workerID = ARGV[2]
local fencingToken = ARGV[3]
local lastError = ARGV[4]

local vals = redis.call('HMGET', tk, 'status', 'worker_id', 'fencing_token', 'last_attempt_at_us', 'created_at_us')
if vals[1] ~= 'processing' or vals[2] ~= workerID or vals[3] ~= fencingToken then
	return 0
end

local nowUs = nowMicros()
redis.call('HSET', tk,
	'status', 'failed',
	'completed_at_us', string.format('%.0f', nowUs)
)
if lastError ~= '' then
	redis.call('HSET', tk, 'last_error', lastError)
end
redis.call('HDEL', tk, 'worker_id', 'lease_expires_at_us')
redis.call('ZREM', processingKey, id)

local lastAttemptUs = tonumber(vals[4]) or 0
local createdUs = tonumber(vals[5]) or 0
redis.call('ZADD', dlqKey, dlqScore(lastAttemptUs, createdUs), id)
return 1
`)

	// KEYS[1]: taskKey(id)
	// KEYS[2]: processingKey()
	// KEYS[3]: retryWaitKey()
	// ARGV[1]: id
	// ARGV[2]: workerID
	// ARGV[3]: fencingToken
	// ARGV[4]: availableAtUs
	// ARGV[5]: lastError
	// Returns: 1 on success, 0 on lease lost
	scheduleRetryScript = goredis.NewScript(`
local tk = KEYS[1]
local processingKey = KEYS[2]
local retryWaitKey = KEYS[3]
local id = ARGV[1]
local workerID = ARGV[2]
local fencingToken = ARGV[3]
local availUs = tonumber(ARGV[4])
local lastError = ARGV[5]

local vals = redis.call('HMGET', tk, 'status', 'worker_id', 'fencing_token')
if vals[1] ~= 'processing' or vals[2] ~= workerID or vals[3] ~= fencingToken then
	return 0
end

redis.call('HSET', tk,
	'status', 'retry_wait',
	'available_at_us', string.format('%.0f', availUs)
)
if lastError ~= '' then
	redis.call('HSET', tk, 'last_error', lastError)
else
	redis.call('HDEL', tk, 'last_error')
end
redis.call('HDEL', tk, 'worker_id', 'lease_expires_at_us')
redis.call('ZREM', processingKey, id)
redis.call('ZADD', retryWaitKey, availUs, id)
return 1
`)

	// KEYS[1]: taskKey(id)
	// KEYS[2]: dlqKey()
	// KEYS[3]: pendingKey()
	// KEYS[4]: pendingCustomKey()
	// ARGV[1]: id
	// Returns:
	//   {1, field, val, ...} on success
	//   {0, status} when task exists but is not failed
	//   {-1} when task not found
	retryFailedScript = goredis.NewScript(`
local function nowMicros()
	local t = redis.call('TIME')
	return tonumber(t[1]) * 1000000 + tonumber(t[2])
end

local tk = KEYS[1]
local dlqKey = KEYS[2]
local pendingKey = KEYS[3]
local pendingCustomKey = KEYS[4]
local id = ARGV[1]

local status = redis.call('HGET', tk, 'status')
if not status then
	return {-1}
end
if status ~= 'failed' then
	return {0, status}
end

local nowUs = nowMicros()
local createdUs = tonumber(redis.call('HGET', tk, 'created_at_us')) or nowUs

redis.call('HSET', tk,
	'status', 'pending',
	'attempts', '0',
	'available_at_us', string.format('%.0f', nowUs)
)
redis.call('HDEL', tk, 'worker_id', 'lease_expires_at_us', 'completed_at_us')
redis.call('ZREM', dlqKey, id)
redis.call('ZADD', pendingKey, nowUs, id)
if createdUs ~= nowUs then
	redis.call('ZADD', pendingCustomKey, createdUs, id)
end

local fields = redis.call('HGETALL', tk)
local res = {1}
for i = 1, #fields do
	res[#res + 1] = fields[i]
end
return res
`)

	// KEYS[1]: pendingKey()
	// KEYS[2]: pendingCustomKey()
	// KEYS[3]: processingKey()
	// KEYS[4]: retryWaitKey()
	// ARGV[1]: keyPrefix
	// Returns: { pendingCount, processingCount, retryWaitCount, oldestPendingAgeSecondsStr }
	queueStatsScript = goredis.NewScript(`
local function nowMicros()
	local t = redis.call('TIME')
	return tonumber(t[1]) * 1000000 + tonumber(t[2])
end

local pendingKey = KEYS[1]
local pendingCustomKey = KEYS[2]
local processingKey = KEYS[3]
local retryWaitKey = KEYS[4]
local prefix = ARGV[1]

local nowUs = nowMicros()
local pendingCount = redis.call('ZCOUNT', pendingKey, '-inf', nowUs)
local processingCount = redis.call('ZCARD', processingKey)
local retryWaitCount = redis.call('ZCARD', retryWaitKey)

local oldestCreatedUs = nil
if pendingCount > 0 then
	local customCount = redis.call('ZCARD', pendingCustomKey)
	if customCount > 0 then
		local customIDs = redis.call('ZRANGE', pendingCustomKey, 0, -1)
		for _, id in ipairs(customIDs) do
			local tk = prefix .. 'task:' .. id
			local vals = redis.call('HMGET', tk, 'status', 'available_at_us', 'created_at_us')
			if vals[1] == 'pending' then
				local availUs = tonumber(vals[2]) or 0
				local createdUs = tonumber(vals[3]) or 0
				if availUs <= nowUs then
					if not oldestCreatedUs or createdUs < oldestCreatedUs then
						oldestCreatedUs = createdUs
					end
				end
			end
		end
	end

	-- Inspect up to (customCount + 1) ready pending tasks to locate the earliest normal pending task.
	local sample = redis.call('ZRANGEBYSCORE', pendingKey, '-inf', nowUs, 'LIMIT', 0, customCount + 1)
	for _, id in ipairs(sample) do
		local tk = prefix .. 'task:' .. id
		local createdUs = tonumber(redis.call('HGET', tk, 'created_at_us'))
		if createdUs then
			if not oldestCreatedUs or createdUs < oldestCreatedUs then
				oldestCreatedUs = createdUs
			end
		end
	end
end

local oldestAgeSec = 0
if oldestCreatedUs and nowUs > oldestCreatedUs then
	oldestAgeSec = (nowUs - oldestCreatedUs) / 1000000
end

return {pendingCount, processingCount, retryWaitCount, string.format('%.6f', oldestAgeSec)}
`)
)
