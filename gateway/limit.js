export const script = `
local time = redis.call('TIME')
local now = tonumber(time[1]) + (tonumber(time[2]) / 1000000)
local capacity = tonumber(ARGV[1])
local rate = tonumber(ARGV[2])

local data = redis.call('HMGET', KEYS[1], 'tokens', 'last')
local tokens = tonumber(data[1])
local last = tonumber(data[2])

if not tokens then
  tokens = capacity
  last = now
else
  -- redis time is used instead of client clock so multi-node skew cannot corrupt bucket state
  local delta = math.max(0, now - last)
  tokens = math.min(capacity, tokens + delta * rate)
  last = now
end

if tokens >= 1 then
  tokens = tokens - 1
  redis.call('HSET', KEYS[1], 'tokens', tokens, 'last', last)
  redis.call('EXPIRE', KEYS[1], math.ceil(capacity / rate) + 60)
  return { 1, 0 }
end

local missing = 1 - tokens
local retry_after = math.ceil(missing / rate)
if retry_after < 1 then
  retry_after = 1
end
return { 0, retry_after }
`;

/**
 * Checks and consumes one token from a tenant's Redis-backed token bucket.
 *
 * @param {import('ioredis').default} redis
 * @param {string} tenantId
 * @param {number} [capacity=100]
 * @param {number} [rate=50]
 * @returns {Promise<{ allowed: boolean, retryAfter: number }>}
 */
export async function allowRequest(redis, tenantId, capacity = 100, rate = 50) {
  if (!Number.isFinite(capacity) || capacity <= 0) {
    throw new RangeError('capacity must be a finite positive number');
  }
  if (!Number.isFinite(rate) || rate <= 0) {
    throw new RangeError('rate must be a finite positive number');
  }
  if (typeof redis.tokenBucket !== 'function') {
    redis.defineCommand('tokenBucket', {
      numberOfKeys: 1,
      lua: script
    });
  }
  const key = `limit:${encodeURIComponent(tenantId)}`;
  const [allowed, retryAfter] = await redis.tokenBucket(key, capacity, rate);
  return {
    allowed: Number(allowed) === 1,
    retryAfter: Number(retryAfter)
  };
}
