import test from 'node:test';
import assert from 'node:assert/strict';
import crypto from 'node:crypto';
import { spawn } from 'node:child_process';
import pg from 'pg';
import { Kafka } from 'kafkajs';

const PG_URL = process.env.DATABASE_URL || 'postgresql://postgres:postgres@localhost:5432/sluice';
const KAFKA_BROKERS = (process.env.KAFKA_BROKERS || 'localhost:9092').split(',');
const TOPIC = process.env.TOPIC || 'transactions';
const PORT = Number(process.env.TEST_GATEWAY_PORT || 3001);

function stopProcess(proc) {
  if (!proc || !proc.pid || proc.exitCode !== null) {
    return Promise.resolve();
  }
  return new Promise((resolve) => {
    const timer = setTimeout(resolve, 3000);
    proc.once('exit', () => {
      clearTimeout(timer);
      resolve();
    });
    try {
      if (process.platform === 'win32') {
        const killer = spawn('taskkill', ['/pid', String(proc.pid), '/f', '/t']);
        killer.on('error', () => resolve());
      } else {
        proc.kill('SIGTERM');
      }
    } catch {
      clearTimeout(timer);
      resolve();
    }
  });
}

test('10,000 concurrent requests with one key produce 1 kafka message and 1 postgres row', async () => {
  const pool = new pg.Pool({ connectionString: PG_URL });

  const gateway = spawn('node', ['gateway/main.js'], {
    env: {
      ...process.env,
      PORT: String(PORT),
      TOPIC,
      RATE_CAPACITY: '25000',
      RATE_PER_SECOND: '25000'
    },
    stdio: ['ignore', 'pipe', 'pipe']
  });

  const worker = spawn('node', ['worker/main.js'], {
    env: {
      ...process.env,
      TOPIC,
      FROM_BEGINNING: 'true',
      GROUP_ID: `test-worker-${Date.now()}`
    },
    stdio: ['ignore', 'pipe', 'pipe']
  });

  gateway.stdout.on('data', d => console.log('gateway stdout:', d.toString().trim()));
  gateway.stderr.on('data', d => console.error('gateway stderr:', d.toString().trim()));
  worker.stdout.on('data', d => console.log('worker stdout:', d.toString().trim()));
  worker.stderr.on('data', d => console.error('worker stderr:', d.toString().trim()));

  const kafka = new Kafka({ clientId: 'test-inspector', brokers: KAFKA_BROKERS });
  const consumer = kafka.consumer({ groupId: `inspector-${Date.now()}` });

  const tenantId = `tenant_${Date.now()}`;
  const accountId = `acc_${Date.now()}`;
  const idempotencyKey = `key_${crypto.randomUUID()}`;

  try {
    let gatewayReady = false;
    for (let i = 0; i < 30; i++) {
      try {
        const res = await fetch(`http://127.0.0.1:${PORT}/health`);
        if (res.status === 200) {
          gatewayReady = true;
          break;
        }
      } catch {
        // retry until listening
      }
      await new Promise(r => setTimeout(r, 400));
    }
    assert.ok(gatewayReady, 'gateway failed to start or become healthy');

    const body = {
      tenant_id: tenantId,
      account_id: accountId,
      amount: 100,
      idempotency_key: idempotencyKey
    };

    await consumer.connect();
    await consumer.subscribe({ topic: TOPIC, fromBeginning: true });

    const kafkaMessages = [];
    const joined = new Promise((resolve) => {
      consumer.on(consumer.events.GROUP_JOIN, () => resolve());
    });

    await consumer.run({
      eachMessage: async ({ message }) => {
        try {
          const val = JSON.parse(message.value.toString());
          if (val.tenant_id === tenantId && val.idempotency_key === idempotencyKey) {
            kafkaMessages.push(val);
          }
        } catch {
          // ignore unrelated malformed historical messages
        }
      }
    });

    await joined;

    console.log('sending 10,000 concurrent requests...');
    const promises = [];
    for (let i = 0; i < 10000; i++) {
      promises.push(
        fetch(`http://127.0.0.1:${PORT}/transactions`, {
          method: 'POST',
          headers: {
            'content-type': 'application/json',
            'x-tenant-id': tenantId,
            'x-idempotency-key': idempotencyKey
          },
          body: JSON.stringify(body)
        })
      );
    }

    const responses = await Promise.all(promises);
    const statuses = await Promise.all(
      responses.map(async (r) => ({ status: r.status, body: await r.json().catch(() => ({})) }))
    );

    const status202 = statuses.filter(r => r.status === 202);
    const status409 = statuses.filter(r => r.status === 409);
    assert.equal(
      status202.length + status409.length,
      10000,
      `expected only 202 or 409 responses, saw ${statuses.filter(r => r.status !== 202 && r.status !== 409).map(r => r.status).slice(0, 10)}`
    );
    assert.ok(status202.length >= 1, 'at least one request must succeed with 202');

    // Follow-up replay must return 202 with identical transaction ID
    const replayRes = await fetch(`http://127.0.0.1:${PORT}/transactions`, {
      method: 'POST',
      headers: {
        'content-type': 'application/json',
        'x-tenant-id': tenantId,
        'x-idempotency-key': idempotencyKey
      },
      body: JSON.stringify({ amount: 100, idempotency_key: idempotencyKey, account_id: accountId, tenant_id: tenantId })
    });
    assert.equal(replayRes.status, 202);
    const replayJson = await replayRes.json();
    assert.equal(replayJson.id, status202[0].body.id);

    // Same key with different body must be rejected with 422
    const mismatchRes = await fetch(`http://127.0.0.1:${PORT}/transactions`, {
      method: 'POST',
      headers: {
        'content-type': 'application/json',
        'x-tenant-id': tenantId,
        'x-idempotency-key': idempotencyKey
      },
      body: JSON.stringify({ ...body, amount: 999 })
    });
    assert.equal(mismatchRes.status, 422);

    // Invalid amount must return 400
    const invalidRes = await fetch(`http://127.0.0.1:${PORT}/transactions`, {
      method: 'POST',
      headers: {
        'content-type': 'application/json',
        'x-tenant-id': tenantId,
        'x-idempotency-key': `bad_${crypto.randomUUID()}`
      },
      body: JSON.stringify({ account_id: accountId, amount: 'invalid' })
    });
    assert.equal(invalidRes.status, 400);

    // Wait for both Postgres write and Kafka inspector consumer
    let txCount = 0;
    for (let i = 0; i < 40; i++) {
      const txRes = await pool.query(
        'SELECT count(*)::int as count FROM transactions WHERE tenant_id = $1 AND idempotency_key = $2',
        [tenantId, idempotencyKey]
      );
      txCount = txRes.rows[0].count;
      if (txCount > 0 && kafkaMessages.length > 0) break;
      await new Promise(r => setTimeout(r, 500));
    }

    assert.equal(kafkaMessages.length, 1, `expected exactly 1 kafka message, received ${kafkaMessages.length}`);
    assert.equal(txCount, 1, `expected exactly 1 transaction in postgres, found ${txCount}`);

    const keyRes = await pool.query(
      'SELECT count(*)::int as count FROM idempotency_keys WHERE tenant_id = $1 AND idempotency_key = $2',
      [tenantId, idempotencyKey]
    );
    assert.equal(keyRes.rows[0].count, 1, `expected exactly 1 idempotency key in postgres, found ${keyRes.rows[0].count}`);

    const accRes = await pool.query(
      'SELECT balance::int as balance FROM accounts WHERE tenant_id = $1 AND account_id = $2',
      [tenantId, accountId]
    );
    assert.equal(accRes.rows[0].balance, 100, `expected account balance to be 100, found ${accRes.rows[0].balance}`);

    console.log('all integration assertions passed successfully');
  } finally {
    try {
      await consumer.disconnect();
    } catch (err) {
      console.error('consumer disconnect warning:', err.message);
    }
    try {
      await pool.query('DELETE FROM transactions WHERE tenant_id = $1', [tenantId]);
      await pool.query('DELETE FROM idempotency_keys WHERE tenant_id = $1', [tenantId]);
      await pool.query('DELETE FROM accounts WHERE tenant_id = $1', [tenantId]);
    } catch (err) {
      console.error('db cleanup warning:', err.message);
    }
    try {
      await pool.end();
    } catch (err) {
      console.error('pool end warning:', err.message);
    }
    await Promise.all([stopProcess(gateway), stopProcess(worker)]);
  }
});
