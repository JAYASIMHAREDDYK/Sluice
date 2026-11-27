import test from 'node:test';
import assert from 'node:assert/strict';
import {
  parsePositiveInt,
  canonicalize,
  hashPayload,
  validateTransactionRequest
} from './gateway/validation.js';
import { allowRequest } from './gateway/limit.js';
import { alreadySeen, markDone, forgetKey } from './gateway/seen.js';
import { publish } from './gateway/publish.js';
import { createGateway } from './gateway/main.js';
import {
  isValidTransaction,
  isTransientDbError,
  sortAccounts,
  saveTransactions,
  sendToDeadLetters,
  processBatch
} from './worker/main.js';

function createMockRedis() {
  const store = new Map();
  let bucketResult = [1, 0];
  let failCommand = null;

  return {
    calls: [],
    setBucketResult(res) {
      bucketResult = res;
    },
    setFailCommand(name) {
      failCommand = name;
    },
    async ping() {
      if (failCommand === 'ping') throw new Error('redis down');
      return 'PONG';
    },
    async tokenBucket(key, capacity, rate) {
      if (failCommand === 'tokenBucket') throw new Error('redis timeout');
      this.calls.push({ op: 'tokenBucket', key, capacity, rate });
      return bucketResult;
    },
    async checkSeen(key, sha, ttl, initialResponse) {
      if (failCommand === 'checkSeen') throw new Error('redis error');
      this.calls.push({ op: 'checkSeen', key, sha, ttl, initialResponse });
      const entry = store.get(key);
      if (!entry) {
        store.set(key, { sha, status: 'in_flight', response: initialResponse });
        return [0, ''];
      }
      if (!entry.sha || entry.sha !== sha) {
        return [3, ''];
      }
      if (entry.status === 'in_flight') {
        return [1, ''];
      }
      return [2, entry.response];
    },
    async markSeenDone(key, sha, response, ttl) {
      if (failCommand === 'markSeenDone') throw new Error('redis write failed');
      this.calls.push({ op: 'markSeenDone', key, sha, response, ttl });
      store.set(key, { sha, status: 'done', response });
      return 1;
    },
    async forgetSeenKey(key, sha) {
      if (failCommand === 'forgetSeenKey') throw new Error('redis del failed');
      this.calls.push({ op: 'forgetSeenKey', key, sha });
      const entry = store.get(key);
      if (entry && entry.status === 'in_flight' && entry.sha === sha) {
        store.delete(key);
        return 1;
      }
      return 0;
    },
    _store: store
  };
}

test('validation helpers parse config and canonicalize JSON hashes', () => {
  assert.equal(parsePositiveInt(undefined, 42, 'PORT'), 42);
  assert.equal(parsePositiveInt('', 42, 'PORT'), 42);
  assert.equal(parsePositiveInt('8080', 42, 'PORT'), 8080);
  assert.throws(() => parsePositiveInt('0', 42, 'RATE_PER_SECOND'), RangeError);
  assert.throws(() => parsePositiveInt('-5', 42, 'PORT'), RangeError);
  assert.throws(() => parsePositiveInt('abc', 42, 'PORT'), RangeError);

  const a = canonicalize({ b: 2, a: { d: 4, c: 3 } });
  const b = canonicalize({ a: { c: 3, d: 4 }, b: 2 });
  assert.deepEqual(a, b);
  assert.equal(hashPayload(a), hashPayload(b));
});

test('validateTransactionRequest enforces types, positive integers, and matching headers', () => {
  const valid = validateTransactionRequest({
    headers: { 'x-tenant-id': 't1', 'x-idempotency-key': 'k1' },
    body: { account_id: 'acc1', amount: 150 }
  });
  assert.equal(valid.ok, true);
  assert.deepEqual(valid.data, {
    tenantId: 't1',
    idempotencyKey: 'k1',
    accountId: 'acc1',
    amount: 150,
    rawBody: { account_id: 'acc1', amount: 150 }
  });

  const invalidCases = [
    { body: null },
    { body: [] },
    { body: { account_id: 'acc1', amount: 10 } },
    { headers: { 'x-tenant-id': 't1', 'x-idempotency-key': 'k1' }, body: { account_id: 'acc1', amount: '10' } },
    { headers: { 'x-tenant-id': 't1', 'x-idempotency-key': 'k1' }, body: { account_id: 'acc1', amount: null } },
    { headers: { 'x-tenant-id': 't1', 'x-idempotency-key': 'k1' }, body: { account_id: 'acc1', amount: 12.5 } },
    { headers: { 'x-tenant-id': 't1', 'x-idempotency-key': 'k1' }, body: { account_id: 'acc1', amount: 0 } },
    { headers: { 'x-tenant-id': 't1', 'x-idempotency-key': 'k1' }, body: { account_id: 'acc1', amount: -5 } },
    {
      headers: { 'x-tenant-id': 't1', 'x-idempotency-key': 'k1' },
      body: { tenant_id: 't2', account_id: 'acc1', amount: 10 }
    }
  ];

  for (const reqCase of invalidCases) {
    const res = validateTransactionRequest(reqCase);
    assert.equal(res.ok, false);
  }
});

test('limit.js validates rate inputs and encodes tenant keys safely', async () => {
  const redis = createMockRedis();
  await assert.rejects(() => allowRequest(redis, 't1', 0, 10), RangeError);
  await assert.rejects(() => allowRequest(redis, 't1', 10, 0), RangeError);
  await assert.rejects(() => allowRequest(redis, 't1', 10, Number.NaN), RangeError);

  const ok = await allowRequest(redis, 'tenant:a', 100, 50);
  assert.deepEqual(ok, { allowed: true, retryAfter: 0 });
  assert.equal(redis.calls[0].key, 'limit:tenant%3Aa');

  redis.setBucketResult([0, 3]);
  const denied = await allowRequest(redis, 'tenant:a', 100, 50);
  assert.deepEqual(denied, { allowed: false, retryAfter: 3 });
});

test('seen.js distinguishes in-flight, done, mismatch, and atomic cleanup', async () => {
  const redis = createMockRedis();
  const sha1 = 'a'.repeat(64);
  const sha2 = 'b'.repeat(64);
  const res1 = { status: 'queued', id: 'tx-1' };

  assert.deepEqual(await alreadySeen(redis, 't1', 'k1', sha1, res1), { seen: false });
  assert.deepEqual(await alreadySeen(redis, 't1', 'k1', sha1, res1), {
    seen: true,
    match: true,
    inFlight: true
  });
  assert.deepEqual(await alreadySeen(redis, 't1', 'k1', sha2, res1), {
    seen: true,
    match: false
  });

  await markDone(redis, 't1', 'k1', sha1, res1, 120);
  assert.deepEqual(await alreadySeen(redis, 't1', 'k1', sha1, { status: 'queued', id: 'tx-other' }), {
    seen: true,
    match: true,
    inFlight: false,
    response: res1
  });

  // forgetKey must NOT delete a completed ('done') reservation
  await forgetKey(redis, 't1', 'k1', sha1);
  assert.equal(redis._store.has('seen:t1:k1'), true);

  // Simulate expired key before markDone -> markDone still restores sha atomically
  redis._store.clear();
  await markDone(redis, 't1', 'k2', sha1, res1, 120);
  const afterExpired = await alreadySeen(redis, 't1', 'k2', sha1, res1);
  assert.equal(afterExpired.match, true);
  assert.equal(afterExpired.inFlight, false);
});

test('publish.js sends keyed Kafka message with acks -1', async () => {
  const sent = [];
  const producer = {
    async send(payload) {
      sent.push(payload);
    }
  };
  await publish(producer, 'transactions', {
    id: '1',
    tenant_id: 't:1',
    account_id: 'a:1',
    amount: 50
  });
  assert.equal(sent.length, 1);
  assert.equal(sent[0].topic, 'transactions');
  assert.equal(sent[0].acks, -1);
  assert.equal(sent[0].messages[0].key, 't%3A1:a%3A1');
});

test('gateway routes handle static UI, health, validation, 409, 422, 429, 503, and markDone failure', async () => {
  const redis = createMockRedis();
  let failPublish = false;
  const published = [];
  const producer = {
    async send(payload) {
      if (failPublish) throw new Error('kafka broker unavailable');
      published.push(payload);
    }
  };
  let failPg = false;
  const pool = {
    async query(sql) {
      if (failPg) throw new Error('pg down');
      if (sql.includes('FROM accounts')) return { rows: [{ tenant_id: 't1', account_id: 'a1', balance: '200' }] };
      if (sql.includes('FROM transactions')) return { rows: [{ id: 'tx1', tenant_id: 't1', account_id: 'a1', amount: '200', idempotency_key: 'k1', created_at: '2026-10-10T00:00:00Z' }] };
      if (sql.includes('COUNT(*)')) return { rows: [{ count: 1, total_balance: '200', total_volume: '200' }] };
      return { rows: [{ ok: 1 }] };
    }
  };
  const admin = {
    async describeCluster() {
      return { brokers: [{ nodeId: 1 }] };
    },
    async fetchTopicOffsets() {
      return [{ partition: 0, offset: '5' }];
    },
    async fetchOffsets() {
      return [{ topic: 'transactions', partitions: [{ partition: 0, offset: '3' }] }];
    }
  };

  const app = createGateway({
    redis,
    producer,
    pool,
    admin,
    config: {
      port: 3000,
      topic: 'transactions',
      dlqTopic: 'transactions.dlq',
      groupId: 'sluice-worker-group',
      rateCapacity: 100,
      ratePerSecond: 50
    }
  });

  // Frontend static assets
  const home = await app.inject({ method: 'GET', url: '/' });
  assert.equal(home.statusCode, 200);
  assert.match(home.headers['content-type'], /text\/html/);
  assert.match(home.body, /<h1 id="labTitle">Transaction testing<\/h1>/);

  // Health OK vs degraded vs unhealthy
  const healthOk = await app.inject({ method: 'GET', url: '/health' });
  assert.equal(healthOk.statusCode, 200);
  assert.equal(healthOk.json().status, 'ok');

  failPg = true;
  const healthDegraded = await app.inject({ method: 'GET', url: '/health' });
  assert.equal(healthDegraded.statusCode, 200);
  assert.equal(healthDegraded.json().status, 'degraded');
  failPg = false;

  redis.setFailCommand('ping');
  const healthUnhealthy = await app.inject({ method: 'GET', url: '/health' });
  assert.equal(healthUnhealthy.statusCode, 503);
  redis.setFailCommand(null);

  // Validation 400
  const badAmount = await app.inject({
    method: 'POST',
    url: '/transactions',
    headers: { 'x-tenant-id': 't1', 'x-idempotency-key': 'k-bad' },
    payload: { account_id: 'a1', amount: 'not-a-number' }
  });
  assert.equal(badAmount.statusCode, 400);

  // Rate limit 429
  redis.setBucketResult([0, 4]);
  const limited = await app.inject({
    method: 'POST',
    url: '/transactions',
    headers: { 'x-tenant-id': 't1', 'x-idempotency-key': 'k-limit' },
    payload: { account_id: 'a1', amount: 100 }
  });
  assert.equal(limited.statusCode, 429);
  assert.equal(limited.headers['retry-after'], '4');
  redis.setBucketResult([1, 0]);

  // Publish success + canonical JSON key ordering replay -> same tx ID
  const first = await app.inject({
    method: 'POST',
    url: '/transactions',
    headers: { 'x-tenant-id': 't1', 'x-idempotency-key': 'k-ok' },
    payload: { account_id: 'a1', amount: 100 }
  });
  assert.equal(first.statusCode, 202);
  const firstBody = first.json();

  const replayReordered = await app.inject({
    method: 'POST',
    url: '/transactions',
    headers: { 'x-tenant-id': 't1', 'x-idempotency-key': 'k-ok' },
    payload: { amount: 100, account_id: 'a1' }
  });
  assert.equal(replayReordered.statusCode, 202);
  assert.deepEqual(replayReordered.json(), firstBody);

  // Mismatched body -> 422
  const mismatch = await app.inject({
    method: 'POST',
    url: '/transactions',
    headers: { 'x-tenant-id': 't1', 'x-idempotency-key': 'k-ok' },
    payload: { account_id: 'a1', amount: 999 }
  });
  assert.equal(mismatch.statusCode, 422);

  // In-flight duplicate -> 409
  redis._store.set('seen:t1:k-inflight', {
    sha: hashPayload({ tenant_id: 't1', account_id: 'a1', amount: 50, idempotency_key: 'k-inflight' }),
    status: 'in_flight',
    response: '{}'
  });
  const conflict = await app.inject({
    method: 'POST',
    url: '/transactions',
    headers: { 'x-tenant-id': 't1', 'x-idempotency-key': 'k-inflight' },
    payload: { account_id: 'a1', amount: 50 }
  });
  assert.equal(conflict.statusCode, 409);

  // Kafka publish failure -> 503 and deletes reservation
  failPublish = true;
  const pubFail = await app.inject({
    method: 'POST',
    url: '/transactions',
    headers: { 'x-tenant-id': 't1', 'x-idempotency-key': 'k-kafka-down' },
    payload: { account_id: 'a1', amount: 50 }
  });
  assert.equal(pubFail.statusCode, 503);
  assert.equal(redis._store.has('seen:t1:k-kafka-down'), false);
  failPublish = false;

  // Kafka publish succeeds, markDone fails -> still returns 202 and keeps reservation
  redis.setFailCommand('markSeenDone');
  const markDoneFail = await app.inject({
    method: 'POST',
    url: '/transactions',
    headers: { 'x-tenant-id': 't1', 'x-idempotency-key': 'k-mark-fail' },
    payload: { account_id: 'a1', amount: 50 }
  });
  assert.equal(markDoneFail.statusCode, 202);
  assert.equal(redis._store.has('seen:t1:k-mark-fail'), true);
  redis.setFailCommand(null);

  // Ledger & metrics APIs
  const accountsRes = await app.inject({ method: 'GET', url: '/api/accounts?tenant_id=t1' });
  assert.equal(accountsRes.statusCode, 200);
  assert.equal(accountsRes.json().accounts[0].balance, '200');

  const metricsRes = await app.inject({ method: 'GET', url: '/api/metrics' });
  assert.equal(metricsRes.statusCode, 200);
  assert.equal(metricsRes.json().kafka.consumerLag, 2);

  await app.close();
});

test('worker helpers validate payloads, detect transient errors, and sort (tenant_id, account_id)', () => {
  assert.equal(isValidTransaction({ id: '1', tenant_id: 't1', account_id: 'a1', amount: 10, idempotency_key: 'k1' }), true);
  assert.equal(isValidTransaction({ id: '1', tenant_id: 't1', account_id: 'a1', amount: 0, idempotency_key: 'k1' }), false);
  assert.equal(isValidTransaction({ id: '1', tenant_id: 't1', account_id: 'a1', amount: '10', idempotency_key: 'k1' }), false);

  assert.equal(isTransientDbError({ code: 'ECONNREFUSED', message: 'refused' }), true);
  assert.equal(isTransientDbError({ code: '57P01', message: 'admin shutdown' }), true);
  assert.equal(isTransientDbError({ code: '22P02', message: 'invalid input syntax' }), false);

  const sorted = sortAccounts([
    { tenant_id: 't2', account_id: 'acc_1' },
    { tenant_id: 't1', account_id: 'acc_2' },
    { tenant_id: 't1', account_id: 'acc_1' }
  ]);
  assert.deepEqual(sorted, [
    { tenant_id: 't1', account_id: 'acc_1' },
    { tenant_id: 't1', account_id: 'acc_2' },
    { tenant_id: 't2', account_id: 'acc_1' }
  ]);
});

test('worker saveTransactions batches queries, aggregates deltas, and preserves error on rollback failure', async () => {
  const queries = [];
  let releasedWith;
  const mockPool = {
    async connect() {
      return {
        async query(sql, params) {
          queries.push({ sql, params });
          if (sql.includes('RETURNING tenant_id, idempotency_key')) {
            return { rows: [{ tenant_id: 't1', idempotency_key: 'k1' }, { tenant_id: 't1', idempotency_key: 'k2' }] };
          }
          return { rows: [] };
        },
        release(err) {
          releasedWith = err;
        }
      };
    }
  };

  await saveTransactions(mockPool, [
    { id: '1', tenant_id: 't1', account_id: 'a1', amount: 40, idempotency_key: 'k1' },
    { id: '1-dup', tenant_id: 't1', account_id: 'a1', amount: 40, idempotency_key: 'k1' },
    { id: '2', tenant_id: 't1', account_id: 'a1', amount: 60, idempotency_key: 'k2' }
  ]);

  assert.equal(releasedWith, undefined);
  const updateQuery = queries.find(q => q.sql.includes('UPDATE accounts'));
  assert.deepEqual(updateQuery.params, [['t1'], ['a1'], [100]]);

  // Error handling: broken socket during ROLLBACK must not mask original error
  let failErrArg;
  const brokenPool = {
    async connect() {
      return {
        async query(sql) {
          if (sql === 'BEGIN') return { rows: [] };
          if (sql === 'ROLLBACK') throw new Error('socket closed during rollback');
          throw new Error('original insert error');
        },
        release(err) {
          failErrArg = err;
        }
      };
    }
  };
  await assert.rejects(
    () => saveTransactions(brokenPool, [{ id: '1', tenant_id: 't1', account_id: 'a1', amount: 10, idempotency_key: 'k1' }]),
    /original insert error/
  );
  assert.match(failErrArg.message, /original insert error/);
});

test('worker processBatch isolates retry counts per partition, spares transient errors, and DLQs poison messages', async () => {
  const dlqSent = [];
  const producer = {
    async send(payload) {
      dlqSent.push(payload);
    }
  };

  const validMsg = (offset, key = `k-${offset}`) => ({
    offset: String(offset),
    value: Buffer.from(JSON.stringify({
      id: `id-${offset}`,
      tenant_id: 't1',
      account_id: 'a1',
      amount: 100,
      idempotency_key: key
    }))
  });

  // 1. Invalid JSON and invalid schema are routed to DLQ immediately and resolved
  const resolved = [];
  const attemptCounts = new Map();
  const okPool = {
    async connect() {
      return {
        async query(sql) {
          if (sql.includes('RETURNING')) return { rows: [] };
          return { rows: [] };
        },
        release() {}
      };
    }
  };

  await processBatch({
    batch: {
      topic: 'transactions',
      partition: 0,
      messages: [
        { offset: '0', value: null },
        { offset: '1', value: Buffer.from('{not-json') },
        { offset: '2', value: Buffer.from(JSON.stringify({ tenant_id: 't1', amount: -5 })) }
      ]
    },
    resolveOffset: (o) => resolved.push(o),
    heartbeat: async () => {},
    commitOffsetsIfNecessary: async () => {},
    pool: okPool,
    producer,
    dlqTopic: 'transactions.dlq',
    attemptCounts
  });
  assert.deepEqual(resolved, ['0', '1', '2']);
  assert.equal(dlqSent.length, 3);

  // 2. Transient DB error never increments attemptCounts or sends to DLQ
  const transientPool = {
    async connect() {
      const err = new Error('connect ECONNREFUSED');
      err.code = 'ECONNREFUSED';
      throw err;
    }
  };
  for (let i = 0; i < 6; i++) {
    await assert.rejects(() =>
      processBatch({
        batch: { topic: 'transactions', partition: 0, messages: [validMsg(5)] },
        resolveOffset: () => {},
        heartbeat: async () => {},
        commitOffsetsIfNecessary: async () => {},
        pool: transientPool,
        producer,
        dlqTopic: 'transactions.dlq',
        attemptCounts,
        transientDelayMs: 0
      })
    );
  }
  assert.equal(attemptCounts.size, 0);
  assert.equal(dlqSent.length, 3);

  // 3. Permanent DB error tracks retries per partition (partition 0 vs partition 1 do not collide)
  const permanentPool = {
    async connect() {
      return {
        async query(sql) {
          if (sql === 'BEGIN' || sql === 'ROLLBACK') return { rows: [] };
          const err = new Error('invalid syntax');
          err.code = '22P02';
          throw err;
        },
        release() {}
      };
    }
  };

  for (let i = 0; i < 4; i++) {
    await assert.rejects(() =>
      processBatch({
        batch: { topic: 'transactions', partition: 0, messages: [validMsg(5)] },
        resolveOffset: () => {},
        heartbeat: async () => {},
        commitOffsetsIfNecessary: async () => {},
        pool: permanentPool,
        producer,
        dlqTopic: 'transactions.dlq',
        attemptCounts,
        maxAttempts: 5,
        transientDelayMs: 0
      })
    );
  }
  // Failure on partition 1 offset 5 must NOT trigger DLQ from partition 0's 4 attempts
  await assert.rejects(() =>
    processBatch({
      batch: { topic: 'transactions', partition: 1, messages: [validMsg(5)] },
      resolveOffset: () => {},
      heartbeat: async () => {},
      commitOffsetsIfNecessary: async () => {},
      pool: permanentPool,
      producer,
      dlqTopic: 'transactions.dlq',
      attemptCounts,
      maxAttempts: 5,
      transientDelayMs: 0
    })
  );
  assert.equal(dlqSent.length, 3);
  assert.equal(attemptCounts.get('transactions:0:5'), 4);
  assert.equal(attemptCounts.get('transactions:1:5'), 1);

  // 5th attempt on partition 0 offset 5 routes to DLQ and clears attemptCounts entry
  const resolvedPoison = [];
  await processBatch({
    batch: { topic: 'transactions', partition: 0, messages: [validMsg(5)] },
    resolveOffset: (o) => resolvedPoison.push(o),
    heartbeat: async () => {},
    commitOffsetsIfNecessary: async () => {},
    pool: permanentPool,
    producer,
    dlqTopic: 'transactions.dlq',
    attemptCounts,
    maxAttempts: 5,
    transientDelayMs: 0
  });
  assert.deepEqual(resolvedPoison, ['5']);
  assert.equal(dlqSent.length, 4);
  assert.equal(attemptCounts.has('transactions:0:5'), false);

  await sendToDeadLetters(producer, 'transactions.dlq', {}, 'missing metadata');
  assert.equal(dlqSent[4].messages[0].key, 'unknown:unknown');
});
