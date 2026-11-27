import path from 'node:path';
import { pathToFileURL } from 'node:url';
import pg from 'pg';
import { Kafka, Partitioners } from 'kafkajs';

const TRANSIENT_PG_CODES = new Set([
  'ECONNREFUSED',
  'ECONNRESET',
  'ETIMEDOUT',
  'EPIPE',
  'ENOTFOUND',
  '57P01', // admin_shutdown
  '57P02', // crash_shutdown
  '57P03', // cannot_connect_now
  '53300', // too_many_connections
  '08000',
  '08001',
  '08003',
  '08004',
  '08006',
  '08007',
  '40001', // serialization_failure
  '40P01'  // deadlock_detected
]);

export function loadWorkerConfig(env = process.env) {
  return {
    databaseUrl: env.DATABASE_URL || 'postgresql://postgres:postgres@localhost:5432/sluice',
    kafkaBrokers: (env.KAFKA_BROKERS || 'localhost:9092')
      .split(',')
      .map(s => s.trim())
      .filter(Boolean),
    topic: env.TOPIC || 'transactions',
    dlqTopic: env.DLQ_TOPIC || 'transactions.dlq',
    groupId: env.GROUP_ID || 'sluice-worker-group',
    fromBeginning: env.FROM_BEGINNING === 'true',
    maxAttempts: Number(env.MAX_DLQ_ATTEMPTS || 5)
  };
}

/**
 * Validates that a consumed Kafka message payload has required transaction fields.
 *
 * @param {unknown} data
 * @returns {boolean}
 */
export function isValidTransaction(data) {
  if (!data || typeof data !== 'object' || Array.isArray(data)) {
    return false;
  }
  if (typeof data.id !== 'string' || data.id.trim().length === 0) return false;
  if (typeof data.tenant_id !== 'string' || data.tenant_id.trim().length === 0) return false;
  if (typeof data.account_id !== 'string' || data.account_id.trim().length === 0) return false;
  if (typeof data.idempotency_key !== 'string' || data.idempotency_key.trim().length === 0) return false;
  if (typeof data.amount !== 'number' || !Number.isSafeInteger(data.amount) || data.amount <= 0) return false;
  return true;
}

/**
 * Identifies transient Postgres/network connectivity errors that should be retried without DLQ.
 *
 * @param {unknown} err
 * @returns {boolean}
 */
export function isTransientDbError(err) {
  if (!err || typeof err !== 'object') return false;
  if (err.code && TRANSIENT_PG_CODES.has(String(err.code))) return true;
  if (Array.isArray(err.errors)) {
    return err.errors.some(inner => isTransientDbError(inner));
  }
  const msg = String(err.message || '');
  return /Connection terminated|timeout expired|ECONNREFUSED|ECONNRESET|Client has encountered a connection error|server closed the connection/i.test(msg);
}

function compareStrings(a, b) {
  return a < b ? -1 : a > b ? 1 : 0;
}

/**
 * Sorts distinct account pairs deterministically by (tenant_id, account_id).
 *
 * @param {Array<{ tenant_id: string, account_id: string }>} rows
 * @returns {Array<{ tenant_id: string, account_id: string }>}
 */
export function sortAccounts(rows) {
  return [...rows].sort((a, b) => {
    const byTenant = compareStrings(a.tenant_id, b.tenant_id);
    return byTenant !== 0 ? byTenant : compareStrings(a.account_id, b.account_id);
  });
}

/**
 * Persists a batch of transactions atomically with deterministic account locking and deduplication.
 *
 * @param {import('pg').Pool} pool
 * @param {Array<{ id: string, tenant_id: string, account_id: string, amount: number, idempotency_key: string, created_at?: string }>} transactions
 */
export async function saveTransactions(pool, transactions) {
  if (transactions.length === 0) return;

  // Deduplicate duplicate idempotency keys within the same batch first
  const dedupedMap = new Map();
  for (const t of transactions) {
    const key = `${t.tenant_id}\0${t.idempotency_key}`;
    if (!dedupedMap.has(key)) {
      dedupedMap.set(key, t);
    }
  }
  const deduped = Array.from(dedupedMap.values());

  const accountMap = new Map();
  for (const t of deduped) {
    const key = `${t.tenant_id}\0${t.account_id}`;
    if (!accountMap.has(key)) {
      accountMap.set(key, { tenant_id: t.tenant_id, account_id: t.account_id });
    }
  }
  const sortedAccounts = sortAccounts(accountMap.values());
  const accountTenants = sortedAccounts.map(a => a.tenant_id);
  const accountIds = sortedAccounts.map(a => a.account_id);

  const client = await pool.connect();
  let txErr;
  try {
    await client.query('BEGIN');

    await client.query(
      `INSERT INTO accounts (tenant_id, account_id, balance)
       SELECT u.t, u.a, 0
       FROM UNNEST($1::text[], $2::text[]) AS u(t, a)
       ON CONFLICT (tenant_id, account_id) DO NOTHING`,
      [accountTenants, accountIds]
    );

    // Lock rows in the exact deterministic ordinal order of sortedAccounts
    await client.query(
      `SELECT accounts.balance
       FROM accounts
       JOIN UNNEST($1::text[], $2::text[]) WITH ORDINALITY AS u(t, a, ord)
         ON accounts.tenant_id = u.t AND accounts.account_id = u.a
       ORDER BY u.ord
       FOR UPDATE OF accounts`,
      [accountTenants, accountIds]
    );

    const keyTenants = deduped.map(t => t.tenant_id);
    const keyValues = deduped.map(t => t.idempotency_key);
    const claimed = await client.query(
      `INSERT INTO idempotency_keys (tenant_id, idempotency_key)
       SELECT u.t, u.k
       FROM UNNEST($1::text[], $2::text[]) AS u(t, k)
       ON CONFLICT (tenant_id, idempotency_key) DO NOTHING
       RETURNING tenant_id, idempotency_key`,
      [keyTenants, keyValues]
    );

    const claimedSet = new Set(claimed.rows.map(r => `${r.tenant_id}\0${r.idempotency_key}`));
    const accepted = deduped.filter(t => claimedSet.has(`${t.tenant_id}\0${t.idempotency_key}`));

    if (accepted.length > 0) {
      const nowIso = new Date().toISOString();
      await client.query(
        `INSERT INTO transactions (id, tenant_id, account_id, amount, idempotency_key, created_at)
         SELECT * FROM UNNEST($1::text[], $2::text[], $3::text[], $4::bigint[], $5::text[], $6::timestamptz[])`,
        [
          accepted.map(t => t.id),
          accepted.map(t => t.tenant_id),
          accepted.map(t => t.account_id),
          accepted.map(t => t.amount),
          accepted.map(t => t.idempotency_key),
          accepted.map(t => t.created_at || nowIso)
        ]
      );

      // Aggregate per-account deltas so each account row is updated at most once
      const deltas = new Map();
      for (const t of accepted) {
        const key = `${t.tenant_id}\0${t.account_id}`;
        const existing = deltas.get(key);
        if (existing) {
          existing.delta += t.amount;
        } else {
          deltas.set(key, { tenant_id: t.tenant_id, account_id: t.account_id, delta: t.amount });
        }
      }
      const deltaRows = sortAccounts(deltas.values());
      await client.query(
        `UPDATE accounts
         SET balance = accounts.balance + u.delta
         FROM UNNEST($1::text[], $2::text[], $3::bigint[]) AS u(t, a, delta)
         WHERE accounts.tenant_id = u.t AND accounts.account_id = u.a`,
        [
          deltaRows.map(d => d.tenant_id),
          deltaRows.map(d => d.account_id),
          deltaRows.map(d => d.delta)
        ]
      );
    }

    await client.query('COMMIT');
  } catch (err) {
    txErr = err;
    try {
      await client.query('ROLLBACK');
    } catch (rollbackErr) {
      console.error('rollback failed:', rollbackErr.message);
    }
    throw err;
  } finally {
    client.release(txErr);
  }
}

/**
 * Publishes an unrecoverable message payload to the dead-letter Kafka topic.
 *
 * @param {import('kafkajs').Producer} producer
 * @param {string} dlqTopic
 * @param {unknown} message
 * @param {string} errorText
 */
export async function sendToDeadLetters(producer, dlqTopic, message, errorText) {
  const tenant = message && typeof message === 'object' && message.tenant_id ? String(message.tenant_id) : 'unknown';
  const account = message && typeof message === 'object' && message.account_id ? String(message.account_id) : 'unknown';
  const key = `${encodeURIComponent(tenant)}:${encodeURIComponent(account)}`;
  await producer.send({
    topic: dlqTopic,
    acks: -1,
    messages: [
      {
        key,
        value: JSON.stringify({
          payload: message,
          error: errorText,
          failed_at: new Date().toISOString()
        })
      }
    ]
  });
}

function sleep(ms) {
  return new Promise(resolve => setTimeout(resolve, ms));
}

/**
 * Processes a single Kafka batch with poison-message isolation and partition-safe retry tracking.
 */
export async function processBatch({
  batch,
  resolveOffset,
  heartbeat,
  commitOffsetsIfNecessary,
  isRunning = () => true,
  isStale = () => false,
  pool,
  producer,
  dlqTopic,
  attemptCounts,
  maxAttempts = 5,
  transientDelayMs = 500
}) {
  const items = [];
  for (const msg of batch.messages) {
    if (!isRunning() || isStale()) break;
    if (!msg.value) {
      await sendToDeadLetters(
        producer,
        dlqTopic,
        { partition: batch.partition, offset: msg.offset, raw: null },
        'empty or tombstone message'
      );
      resolveOffset(msg.offset);
      continue;
    }

    let parsed;
    try {
      parsed = JSON.parse(msg.value.toString('utf8'));
    } catch (err) {
      console.error('unparseable message routed to dlq:', err.message);
      await sendToDeadLetters(
        producer,
        dlqTopic,
        { partition: batch.partition, offset: msg.offset, raw: msg.value.toString('utf8') },
        `invalid json: ${err.message}`
      );
      resolveOffset(msg.offset);
      continue;
    }

    if (!isValidTransaction(parsed)) {
      console.error('invalid transaction schema routed to dlq at offset', msg.offset);
      await sendToDeadLetters(producer, dlqTopic, parsed, 'invalid transaction payload schema');
      resolveOffset(msg.offset);
      continue;
    }

    items.push({ message: msg, transaction: parsed });
  }

  if (items.length === 0) {
    await commitOffsetsIfNecessary();
    await heartbeat();
    return;
  }

  const retryKeyFor = (offset) => `${batch.topic}:${batch.partition}:${offset}`;

  try {
    await saveTransactions(pool, items.map(item => item.transaction));
    for (const item of items) {
      attemptCounts.delete(retryKeyFor(item.message.offset));
      resolveOffset(item.message.offset);
    }
  } catch (err) {
    console.error('batch processing failed:', err.message);
    if (isTransientDbError(err)) {
      // Never burn DLQ retries during transient Postgres restarts or connectivity drops
      if (transientDelayMs > 0) {
        await sleep(transientDelayMs);
      }
      throw err;
    }

    // Isolate poisoned messages one by one on permanent batch failure
    for (const item of items) {
      if (!isRunning() || isStale()) break;
      const retryKey = retryKeyFor(item.message.offset);
      try {
        await saveTransactions(pool, [item.transaction]);
        attemptCounts.delete(retryKey);
        resolveOffset(item.message.offset);
      } catch (itemErr) {
        if (isTransientDbError(itemErr)) {
          if (transientDelayMs > 0) {
            await sleep(transientDelayMs);
          }
          throw itemErr;
        }
        const attempts = (attemptCounts.get(retryKey) || 0) + 1;
        if (attempts >= maxAttempts) {
          // Dead-letter after repeated permanent failures so healthy messages keep flowing
          await sendToDeadLetters(producer, dlqTopic, item.transaction, itemErr.message);
          attemptCounts.delete(retryKey);
          resolveOffset(item.message.offset);
        } else {
          attemptCounts.set(retryKey, attempts);
          throw itemErr;
        }
      }
      await heartbeat();
    }
  }

  await commitOffsetsIfNecessary();
  await heartbeat();
}

export async function startWorker(config = loadWorkerConfig()) {
  const pool = new pg.Pool({ connectionString: config.databaseUrl });
  pool.on('error', (err) => console.error('database pool error:', err.message));

  const kafka = new Kafka({ clientId: 'worker', brokers: config.kafkaBrokers });
  const consumer = kafka.consumer({ groupId: config.groupId });
  const producer = kafka.producer({
    idempotent: true,
    createPartitioner: Partitioners.DefaultPartitioner
  });
  const attemptCounts = new Map();

  let shuttingDown = false;
  async function shutdown(signal) {
    if (shuttingDown) return;
    shuttingDown = true;
    console.log(`worker shutting down (${signal})...`);
    await Promise.allSettled([
      consumer.disconnect(),
      producer.disconnect(),
      pool.end()
    ]);
    process.exit(0);
  }

  process.on('SIGINT', () => shutdown('SIGINT'));
  process.on('SIGTERM', () => shutdown('SIGTERM'));

  await producer.connect();
  await consumer.connect();
  await consumer.subscribe({ topic: config.topic, fromBeginning: config.fromBeginning });
  console.log(`worker listening to topic ${config.topic}`);

  await consumer.run({
    eachBatchAutoResolve: false,
    eachBatch: async (payload) => {
      await processBatch({
        ...payload,
        pool,
        producer,
        dlqTopic: config.dlqTopic,
        attemptCounts,
        maxAttempts: config.maxAttempts
      });
    }
  });

  return { pool, consumer, producer };
}

function isMainModule() {
  if (!process.argv[1]) return false;
  return import.meta.url === pathToFileURL(path.resolve(process.argv[1])).href;
}

if (isMainModule()) {
  startWorker().catch(err => {
    console.error('worker crashed:', err.message);
    process.exit(1);
  });
}
