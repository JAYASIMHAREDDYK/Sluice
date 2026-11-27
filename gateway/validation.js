import crypto from 'node:crypto';

const MAX_IDENTIFIER_LENGTH = 128;

/**
 * Parses a positive integer configuration value, returning fallback when unset.
 *
 * @param {string | undefined} raw
 * @param {number} fallback
 * @param {string} name
 * @returns {number}
 */
export function parsePositiveInt(raw, fallback, name) {
  if (raw === undefined || raw === '') {
    return fallback;
  }
  const value = Number(raw);
  if (!Number.isSafeInteger(value) || value <= 0) {
    throw new RangeError(`${name} must be a positive safe integer (received "${raw}")`);
  }
  return value;
}

/**
 * Recursively sorts object keys for deterministic JSON canonicalization.
 *
 * @param {unknown} value
 * @returns {unknown}
 */
export function canonicalize(value) {
  if (Array.isArray(value)) {
    return value.map(canonicalize);
  }
  if (value !== null && typeof value === 'object') {
    const sorted = {};
    for (const key of Object.keys(value).sort()) {
      sorted[key] = canonicalize(value[key]);
    }
    return sorted;
  }
  return value;
}

/**
 * Computes a deterministic SHA-256 hex digest of a transaction payload.
 *
 * @param {unknown} payload
 * @returns {string}
 */
export function hashPayload(payload) {
  return crypto.createHash('sha256').update(JSON.stringify(canonicalize(payload))).digest('hex');
}

function validateIdentifier(value, fieldName) {
  if (typeof value !== 'string') {
    return `${fieldName} must be a non-empty string`;
  }
  const trimmed = value.trim();
  if (trimmed.length === 0 || trimmed.length > MAX_IDENTIFIER_LENGTH) {
    return `${fieldName} must be between 1 and ${MAX_IDENTIFIER_LENGTH} characters`;
  }
  return null;
}

/**
 * Validates and normalizes an incoming POST /transactions request.
 *
 * @param {{ headers?: Record<string, unknown>, body?: unknown }} req
 * @returns {{ ok: true, data: { tenantId: string, idempotencyKey: string, accountId: string, amount: number, rawBody: Record<string, unknown> } } | { ok: false, error: string }}
 */
export function validateTransactionRequest(req) {
  const body = req.body;
  if (body === null || typeof body !== 'object' || Array.isArray(body)) {
    return { ok: false, error: 'request body must be a JSON object' };
  }

  const headers = req.headers || {};
  const headerTenant = headers['x-tenant-id'];
  const bodyTenant = body.tenant_id;
  if (headerTenant !== undefined && bodyTenant !== undefined && headerTenant !== bodyTenant) {
    return { ok: false, error: 'x-tenant-id header and tenant_id body field do not match' };
  }
  const tenantId = headerTenant ?? bodyTenant;

  const headerKey = headers['x-idempotency-key'];
  const bodyKey = body.idempotency_key;
  if (headerKey !== undefined && bodyKey !== undefined && headerKey !== bodyKey) {
    return { ok: false, error: 'x-idempotency-key header and idempotency_key body field do not match' };
  }
  const idempotencyKey = headerKey ?? bodyKey;

  if (tenantId === undefined || idempotencyKey === undefined || body.account_id === undefined || body.amount === undefined) {
    return { ok: false, error: 'missing required fields' };
  }

  for (const [val, name] of [
    [tenantId, 'tenant_id'],
    [idempotencyKey, 'idempotency_key'],
    [body.account_id, 'account_id']
  ]) {
    const err = validateIdentifier(val, name);
    if (err) {
      return { ok: false, error: err };
    }
  }

  if (typeof body.amount !== 'number' || !Number.isSafeInteger(body.amount) || body.amount <= 0) {
    return { ok: false, error: 'amount must be a positive safe integer' };
  }

  return {
    ok: true,
    data: {
      tenantId: tenantId.trim(),
      idempotencyKey: idempotencyKey.trim(),
      accountId: body.account_id.trim(),
      amount: body.amount,
      rawBody: body
    }
  };
}
