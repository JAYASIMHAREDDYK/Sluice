const DEFAULT_TTL = Number(process.env.IDEMPOTENCY_TTL_SECONDS || 86400);
const IN_FLIGHT_TTL = Number(process.env.IN_FLIGHT_TTL_SECONDS || 30);

export const checkSeenScript = `
local key = KEYS[1]
local sha = ARGV[1]
local in_flight_ttl = tonumber(ARGV[2])
local initial_response = ARGV[3]

local exists = redis.call('EXISTS', key)
if exists == 0 then
  -- reserve key with short ttl so crash before kafka publish unblocks retries
  redis.call('HSET', key, 'sha', sha, 'status', 'in_flight', 'response', initial_response)
  redis.call('EXPIRE', key, in_flight_ttl)
  return { 0, '' }
end

local stored_sha = redis.call('HGET', key, 'sha')
local stored_status = redis.call('HGET', key, 'status')
local stored_response = redis.call('HGET', key, 'response')

if not stored_sha or stored_sha ~= sha then
  return { 3, '' }
end

if stored_status == 'in_flight' then
  return { 1, '' }
end

return { 2, stored_response or initial_response }
`;

export const markDoneScript = `
local key = KEYS[1]
local sha = ARGV[1]
local response = ARGV[2]
local ttl = tonumber(ARGV[3])

-- write sha alongside response so an expired in-flight key never leaves a sha-less hash
redis.call('HSET', key, 'sha', sha, 'status', 'done', 'response', response)
redis.call('EXPIRE', key, ttl)
return 1
`;

export const forgetKeyScript = `
local key = KEYS[1]
local sha = ARGV[1]

if redis.call('HGET', key, 'status') == 'in_flight' and redis.call('HGET', key, 'sha') == sha then
  return redis.call('DEL', key)
end
return 0
`;

function buildKey(tenantId, idempotencyKey) {
  return `seen:${encodeURIComponent(tenantId)}:${encodeURIComponent(idempotencyKey)}`;
}

function ensurePositiveInt(value, name) {
  if (!Number.isInteger(value) || value <= 0) {
    throw new RangeError(`${name} must be a positive integer`);
  }
}

/**
 * Checks or reserves an idempotency key in Redis using a short in-flight lease.
 *
 * @param {import('ioredis').default} redis
 * @param {string} tenantId
 * @param {string} idempotencyKey
 * @param {string} bodySha
 * @param {object} [initialResponse={}]
 * @param {number} [inFlightTtl=IN_FLIGHT_TTL]
 * @returns {Promise<{ seen: boolean, match?: boolean, inFlight?: boolean, response?: object }>}
 */
export async function alreadySeen(
  redis,
  tenantId,
  idempotencyKey,
  bodySha,
  initialResponse = {},
  inFlightTtl = IN_FLIGHT_TTL
) {
  ensurePositiveInt(inFlightTtl, 'inFlightTtl');
  if (typeof redis.checkSeen !== 'function') {
    redis.defineCommand('checkSeen', {
      numberOfKeys: 1,
      lua: checkSeenScript
    });
  }

  const key = buildKey(tenantId, idempotencyKey);
  const responsePayload = JSON.stringify(initialResponse);
  const [rawCode, stored] = await redis.checkSeen(key, bodySha, inFlightTtl, responsePayload);
  const code = Number(rawCode);

  if (code === 0) {
    return { seen: false };
  }
  if (code === 1) {
    return { seen: true, match: true, inFlight: true };
  }
  if (code === 2) {
    const parsed = JSON.parse(stored);
    return { seen: true, match: true, inFlight: false, response: parsed };
  }
  return { seen: true, match: false };
}

/**
 * Atomically marks an idempotency key as completed and extends its TTL.
 *
 * @param {import('ioredis').default} redis
 * @param {string} tenantId
 * @param {string} idempotencyKey
 * @param {string} bodySha
 * @param {object} response
 * @param {number} [ttl=DEFAULT_TTL]
 */
export async function markDone(
  redis,
  tenantId,
  idempotencyKey,
  bodySha,
  response,
  ttl = DEFAULT_TTL
) {
  ensurePositiveInt(ttl, 'ttl');
  if (typeof redis.markSeenDone !== 'function') {
    redis.defineCommand('markSeenDone', {
      numberOfKeys: 1,
      lua: markDoneScript
    });
  }
  const key = buildKey(tenantId, idempotencyKey);
  await redis.markSeenDone(key, bodySha, JSON.stringify(response), ttl);
}

/**
 * Releases an in-flight idempotency reservation if it still belongs to the same request.
 *
 * @param {import('ioredis').default} redis
 * @param {string} tenantId
 * @param {string} idempotencyKey
 * @param {string} bodySha
 */
export async function forgetKey(redis, tenantId, idempotencyKey, bodySha) {
  if (typeof redis.forgetSeenKey !== 'function') {
    redis.defineCommand('forgetSeenKey', {
      numberOfKeys: 1,
      lua: forgetKeyScript
    });
  }
  const key = buildKey(tenantId, idempotencyKey);
  await redis.forgetSeenKey(key, bodySha);
}
