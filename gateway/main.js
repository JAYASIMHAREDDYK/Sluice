import crypto from 'node:crypto';
import fs from 'node:fs/promises';
import path from 'node:path';
import { fileURLToPath, pathToFileURL } from 'node:url';
import Fastify from 'fastify';
import Redis from 'ioredis';
import pg from 'pg';
import { Kafka, Partitioners } from 'kafkajs';
import { allowRequest } from './limit.js';
import { alreadySeen, markDone, forgetKey } from './seen.js';
import { publish } from './publish.js';
import { parsePositiveInt, hashPayload, validateTransactionRequest } from './validation.js';

const __dirname = path.dirname(fileURLToPath(import.meta.url));
const PUBLIC_DIR = path.join(__dirname, 'public');

const STATIC_ASSETS = new Map([
  ['/', { file: 'index.html', contentType: 'text/html; charset=utf-8' }],
  ['/index.html', { file: 'index.html', contentType: 'text/html; charset=utf-8' }],
  ['/styles.css', { file: 'styles.css', contentType: 'text/css; charset=utf-8' }],
  ['/app.js', { file: 'app.js', contentType: 'application/javascript; charset=utf-8' }]
]);

export function loadConfig(env = process.env) {
  return {
    port: parsePositiveInt(env.PORT, 3000, 'PORT'),
    redisUrl: env.REDIS_URL || 'redis://localhost:6379',
    databaseUrl: env.DATABASE_URL || 'postgresql://postgres:postgres@localhost:5432/sluice',
    kafkaBrokers: (env.KAFKA_BROKERS || 'localhost:9092')
      .split(',')
      .map(s => s.trim())
      .filter(Boolean),
    topic: env.TOPIC || 'transactions',
    dlqTopic: env.DLQ_TOPIC || 'transactions.dlq',
    groupId: env.GROUP_ID || 'sluice-worker-group',
    rateCapacity: parsePositiveInt(env.RATE_CAPACITY, 100, 'RATE_CAPACITY'),
    ratePerSecond: parsePositiveInt(env.RATE_PER_SECOND, 50, 'RATE_PER_SECOND')
  };
}

function parseLimit(raw, fallback = 50, max = 200) {
  if (raw === undefined) return fallback;
  const n = Number(raw);
  if (!Number.isInteger(n) || n <= 0) return fallback;
  return Math.min(n, max);
}

/**
 * Creates a configured Fastify gateway application without binding a port.
 */
export function createGateway({ redis, producer, pool = null, admin = null, config = loadConfig() } = {}) {
  const app = Fastify();

  for (const [routePath, meta] of STATIC_ASSETS.entries()) {
    app.get(routePath, async (_req, reply) => {
      const target = path.join(PUBLIC_DIR, meta.file);
      const body = await fs.readFile(target);
      reply.header('Content-Type', meta.contentType);
      reply.header('Cache-Control', 'no-cache');
      return reply.send(body);
    });
  }

  app.get('/health', async (_req, reply) => {
    const components = {
      redis: 'unknown',
      kafka: 'unknown',
      postgres: pool ? 'unknown' : 'unconfigured'
    };

    try {
      await redis.ping();
      components.redis = 'ok';
    } catch (err) {
      components.redis = `error: ${err.message}`;
    }

    if (admin) {
      try {
        await admin.describeCluster();
        components.kafka = 'ok';
      } catch (err) {
        components.kafka = `error: ${err.message}`;
      }
    } else {
      components.kafka = producer ? 'ok' : 'unconfigured';
    }

    if (pool) {
      try {
        await pool.query('SELECT 1');
        components.postgres = 'ok';
      } catch (err) {
        components.postgres = `error: ${err.message}`;
      }
    }

    const ingestionHealthy = components.redis === 'ok' && components.kafka === 'ok';
    const allHealthy = ingestionHealthy && (components.postgres === 'ok' || components.postgres === 'unconfigured');
    const status = !ingestionHealthy ? 'unhealthy' : allHealthy ? 'ok' : 'degraded';

    return reply.status(ingestionHealthy ? 200 : 503).send({ status, components });
  });

  app.post('/transactions', async (req, reply) => {
    const validation = validateTransactionRequest(req);
    if (!validation.ok) {
      return reply.status(400).send({ error: validation.error });
    }

    const { tenantId, idempotencyKey, accountId, amount, rawBody } = validation.data;

    let limit;
    try {
      limit = await allowRequest(redis, tenantId, config.rateCapacity, config.ratePerSecond);
    } catch (err) {
      console.error('rate limit check failed:', err.message);
      return reply.status(503).send({ error: 'rate limiter unavailable' });
    }

    if (!limit.allowed) {
      reply.header('Retry-After', limit.retryAfter);
      return reply.status(429).send({ error: 'rate limit exceeded' });
    }

    const bodySha = hashPayload({
      ...rawBody,
      tenant_id: tenantId,
      account_id: accountId,
      amount,
      idempotency_key: idempotencyKey
    });
    const transactionId = crypto.randomUUID();
    const initialResponse = { status: 'queued', id: transactionId };

    let seen;
    try {
      seen = await alreadySeen(redis, tenantId, idempotencyKey, bodySha, initialResponse);
    } catch (err) {
      console.error('idempotency check failed:', err.message);
      return reply.status(503).send({ error: 'idempotency store unavailable' });
    }

    if (seen.seen && !seen.match) {
      return reply.status(422).send({ error: 'idempotency key reused with different body' });
    }
    if (seen.seen && seen.inFlight) {
      reply.header('Retry-After', 1);
      return reply.status(409).send({ error: 'request with this idempotency key is already in progress' });
    }
    if (seen.seen) {
      return reply.status(202).send(seen.response);
    }

    const message = {
      id: transactionId,
      tenant_id: tenantId,
      account_id: accountId,
      amount,
      idempotency_key: idempotencyKey,
      created_at: new Date().toISOString()
    };

    try {
      await publish(producer, config.topic, message);
    } catch (err) {
      console.error('publish failed:', err.message);
      // remove in-flight reservation from redis so client can safely retry
      try {
        await forgetKey(redis, tenantId, idempotencyKey, bodySha);
      } catch (forgetErr) {
        console.error('forgetKey failed:', forgetErr.message);
      }
      return reply.status(503).send({ error: 'service temporarily unavailable' });
    }

    try {
      await markDone(redis, tenantId, idempotencyKey, bodySha, initialResponse);
    } catch (err) {
      // message is already queued in Kafka; keep lease and let DB deduplicate retries
      console.error('markDone failed:', err.message);
    }

    return reply.status(202).send(initialResponse);
  });

  app.get('/api/accounts', async (req, reply) => {
    if (!pool) {
      return reply.status(503).send({ error: 'database pool not configured' });
    }
    const { tenant_id: tenantId, account_id: accountId, limit } = req.query || {};
    const conditions = [];
    const params = [];
    if (tenantId) {
      params.push(String(tenantId));
      conditions.push(`tenant_id = $${params.length}`);
    }
    if (accountId) {
      params.push(String(accountId));
      conditions.push(`account_id = $${params.length}`);
    }
    params.push(parseLimit(limit, 50));
    const whereClause = conditions.length > 0 ? `WHERE ${conditions.join(' AND ')}` : '';

    try {
      const res = await pool.query(
        `SELECT tenant_id, account_id, balance::text AS balance
         FROM accounts ${whereClause}
         ORDER BY tenant_id, account_id
         LIMIT $${params.length}`,
        params
      );
      return { accounts: res.rows };
    } catch (err) {
      console.error('failed to query accounts:', err.message);
      return reply.status(503).send({ error: 'database unavailable' });
    }
  });

  app.get('/api/transactions', async (req, reply) => {
    if (!pool) {
      return reply.status(503).send({ error: 'database pool not configured' });
    }
    const { tenant_id: tenantId, account_id: accountId, limit } = req.query || {};
    const conditions = [];
    const params = [];
    if (tenantId) {
      params.push(String(tenantId));
      conditions.push(`tenant_id = $${params.length}`);
    }
    if (accountId) {
      params.push(String(accountId));
      conditions.push(`account_id = $${params.length}`);
    }
    params.push(parseLimit(limit, 50));
    const whereClause = conditions.length > 0 ? `WHERE ${conditions.join(' AND ')}` : '';

    try {
      const res = await pool.query(
        `SELECT id, tenant_id, account_id, amount::text AS amount, idempotency_key, created_at
         FROM transactions ${whereClause}
         ORDER BY created_at DESC
         LIMIT $${params.length}`,
        params
      );
      return { transactions: res.rows };
    } catch (err) {
      console.error('failed to query transactions:', err.message);
      return reply.status(503).send({ error: 'database unavailable' });
    }
  });

  app.get('/api/metrics', async (_req, reply) => {
    const metrics = {
      postgres: null,
      kafka: null
    };

    if (pool) {
      try {
        const [accRes, txRes, keyRes] = await Promise.all([
          pool.query('SELECT COUNT(*)::int AS count, COALESCE(SUM(balance), 0)::text AS total_balance FROM accounts'),
          pool.query('SELECT COUNT(*)::int AS count, COALESCE(SUM(amount), 0)::text AS total_volume FROM transactions'),
          pool.query('SELECT COUNT(*)::int AS count FROM idempotency_keys')
        ]);
        metrics.postgres = {
          accountsCount: accRes.rows[0].count,
          totalBalance: accRes.rows[0].total_balance,
          transactionsCount: txRes.rows[0].count,
          totalVolume: txRes.rows[0].total_volume,
          idempotencyKeysCount: keyRes.rows[0].count
        };
      } catch (err) {
        metrics.postgres = { error: err.message };
      }
    }

    if (admin) {
      try {
        const [mainOffsets, dlqOffsets, groupOffsets] = await Promise.all([
          admin.fetchTopicOffsets(config.topic),
          admin.fetchTopicOffsets(config.dlqTopic).catch(() => []),
          admin.fetchOffsets({ groupId: config.groupId, topics: [config.topic] }).catch(() => [])
        ]);

        const topicEnd = mainOffsets.reduce((sum, p) => sum + Number(p.offset || 0), 0);
        const dlqMessages = dlqOffsets.reduce((sum, p) => sum + Number(p.offset || 0), 0);
        const committedMap = new Map();
        for (const t of groupOffsets) {
          for (const p of t.partitions || []) {
            const committed = Number(p.offset);
            committedMap.set(p.partition, committed >= 0 ? committed : 0);
          }
        }
        const lag = mainOffsets.reduce((sum, p) => {
          const end = Number(p.offset || 0);
          const committed = committedMap.get(p.partition) ?? 0;
          return sum + Math.max(0, end - committed);
        }, 0);

        metrics.kafka = {
          topic: config.topic,
          publishedMessages: topicEnd,
          consumerLag: lag,
          dlqTopic: config.dlqTopic,
          dlqMessages
        };
      } catch (err) {
        metrics.kafka = { error: err.message };
      }
    }

    return reply.status(200).send(metrics);
  });

  return app;
}

export async function startGateway(config = loadConfig()) {
  const redis = new Redis(config.redisUrl);
  redis.on('error', (err) => console.error('redis error:', err.message));

  const pool = new pg.Pool({ connectionString: config.databaseUrl });
  pool.on('error', (err) => console.error('database pool error:', err.message));

  const kafka = new Kafka({ clientId: 'gateway', brokers: config.kafkaBrokers });
  const producer = kafka.producer({
    idempotent: true,
    createPartitioner: Partitioners.DefaultPartitioner
  });
  const admin = kafka.admin();

  const app = createGateway({ redis, producer, pool, admin, config });

  let shuttingDown = false;
  async function shutdown(signal) {
    if (shuttingDown) return;
    shuttingDown = true;
    console.log(`gateway shutting down (${signal})...`);
    await Promise.allSettled([
      app.close(),
      producer.disconnect(),
      admin.disconnect(),
      redis.quit(),
      pool.end()
    ]);
    process.exit(0);
  }

  process.on('SIGINT', () => shutdown('SIGINT'));
  process.on('SIGTERM', () => shutdown('SIGTERM'));

  try {
    await producer.connect();
    await admin.connect().catch((err) => {
      console.error('kafka admin connect warning:', err.message);
    });
    await app.listen({ port: config.port, host: '0.0.0.0' });
    console.log(`gateway listening on ${config.port}`);
    return { app, redis, producer, pool, admin };
  } catch (err) {
    console.error('gateway startup failed:', err.message);
    await Promise.allSettled([
      producer.disconnect(),
      admin.disconnect(),
      redis.quit(),
      pool.end()
    ]);
    process.exit(1);
  }
}

function isMainModule() {
  if (!process.argv[1]) return false;
  return import.meta.url === pathToFileURL(path.resolve(process.argv[1])).href;
}

if (isMainModule()) {
  startGateway();
}
