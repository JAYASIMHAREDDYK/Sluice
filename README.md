# Sluice

Sluice accepts transaction requests over HTTP, queues them in Kafka, and saves them to PostgreSQL in the background. The gateway handles rate limits and retries. The worker records each transaction and updates the account balance in one database transaction.

The operations console shows saved transactions, account balances, queue backlog, and service health. Its transaction testing page lets you send a request and see what happens when you resend it.

![Sluice overview with the getting-started guide, recent transactions, queue backlog, and service health](docs/screenshots/overview.jpg)

The console screenshots use sample data.

## Run locally

Use Node.js 20.19 or newer and Docker Compose. From the repository root:

```bash
npm ci
docker compose up -d --wait postgres redis kafka
docker compose up --exit-code-from kafka-init kafka-init
```

Start the gateway and worker in separate terminals:

```bash
npm run gateway
```

```bash
npm run worker
```

Open [the console](http://localhost:3000/). The defaults connect to the services started by Compose. To override them, copy [.env.example](.env.example) to `.env`, then use `node --env-file=.env gateway/main.js` and `node --env-file=.env worker/main.js` to start the processes.

## Use the console

1. Open **Transaction testing** and enter an organization ID, account ID, and positive whole-number amount. The console generates a request key.
2. Submit the transaction. **Accepted** means Kafka acknowledged the request. Open **Ledger** and filter by organization and account to see when the worker has saved it.
3. Use **Resend last request** to retry with the same request key and details. While the completed response is cached, a successful retry returns the original transaction ID.
4. Return to **Overview** to check service health and see how far the worker is behind the queue.

<details>
<summary>Ledger screenshots</summary>

![Ledger showing saved transactions and filters](docs/screenshots/ledger-transactions.jpg)

![Ledger showing account balances](docs/screenshots/ledger-accounts.jpg)

</details>

<details>
<summary>Transaction testing screenshot</summary>

![Transaction testing form with an accepted request and its response](docs/screenshots/transaction-testing.jpg)

</details>

## Architecture

```mermaid
flowchart LR
    Client["HTTP client / operations console"]
    Gateway["Fastify gateway"]
    Redis[("Redis<br/>Rate limits and request keys")]
    Kafka[("Kafka<br/>transactions")]
    Worker["Worker<br/>Partition batches"]
    Postgres[("PostgreSQL<br/>Ledger, balances, deduplication keys")]
    DLQ[("Kafka<br/>transactions.dlq")]

    Client -->|"POST /transactions"| Gateway
    Gateway <-->|"Check rate limit and request key"| Redis
    Gateway -->|"Publish by organization and account"| Kafka
    Kafka -.->|"Broker acknowledgement"| Gateway
    Gateway -.->|"202 with transaction ID"| Client
    Kafka -->|"Deliver batch"| Worker
    Worker -->|"Lock accounts and commit ledger writes"| Postgres
    Worker -.->|"Commit processed offsets"| Kafka
    Worker -->|"Send failed records with error details"| DLQ
    Client -->|"Read ledger and service status"| Gateway
    Gateway -.->|"Read transactions and balances"| Postgres
```

The gateway uses an atomic Redis Lua token bucket with Redis server time. An eligible request reserves its organization and request key for 30 seconds by default. The reservation stores a SHA-256 hash of the normalized body. The gateway sends the event with `acks: -1`, then caches the accepted response for 24 hours by default. If Kafka publishing fails, the gateway attempts to remove the matching in-flight reservation and returns `503`.

The worker locks account rows in a consistent order and claims each organization and request key through a PostgreSQL unique constraint. Successful claims, ledger entries, and balance updates commit together. A replay can reach the worker after the Redis entry expires. The database claim prevents a second balance update.

## HTTP API

| Endpoint | Purpose |
| --- | --- |
| `GET /` | Open the operations console. |
| `GET /health` | Check Redis, Kafka, and PostgreSQL. A database-only failure returns `200` with status `degraded`. |
| `POST /transactions` | Queue a transaction. Send `x-tenant-id` and `x-idempotency-key`, or the equivalent body fields. |
| `GET /api/transactions` | List saved transactions. Supports `tenant_id`, `account_id`, and `limit`. |
| `GET /api/accounts` | List account balances. Supports the same filters. |
| `GET /api/metrics` | Read ledger totals, topic offsets, and worker lag. |

```bash
curl -i http://localhost:3000/transactions \
  -H 'Content-Type: application/json' \
  -H 'x-tenant-id: demo_north' \
  -H 'x-idempotency-key: demo-request-001' \
  --data '{"account_id":"settlement_01","amount":450}'
```

An accepted response has this shape. The gateway generates the transaction ID.

```json
{"status":"queued","id":"<transaction-id>"}
```

| Status | Meaning |
| --- | --- |
| `202 Accepted` | Kafka acknowledged the request or the gateway returned an earlier accepted response. |
| `400 Bad Request` | A field is missing or invalid. |
| `409 Conflict` | The same request is in progress. Follow `Retry-After`. |
| `422 Unprocessable Entity` | The request key is already associated with a different body. |
| `429 Too Many Requests` | The organization exceeded its rate limit. Follow `Retry-After`. |
| `503 Service Unavailable` | The gateway could not complete a Redis check or publish to Kafka. |

Use a fresh request key for a new transaction. If the result of a previous attempt is uncertain, retry with the original key and the same details.

## Delivery and failure behavior

- Kafka delivery can replay records. The database unique constraint protects the balance effect from repeat delivery.
- The worker normally resolves valid records after PostgreSQL commits. In a mixed batch, it can resolve a later malformed record before an earlier valid record is saved. If the write then fails, KafkaJS can commit past that earlier record. See the [worker walkthrough](docs/CODE_WALKTHROUGH.md#workermainjs).
- Malformed records go to the dead-letter topic immediately. Permanent database failures go there after five isolated attempts by default. Transient database failures leave that retry budget alone. Moving a record to the dead-letter topic breaks end-to-end ordering for that account.
- The local setup has one Kafka broker. With replication factor and minimum in-sync replicas both set to one, `acks: -1` adds no replica durability over `acks: 1`.

## Tests and results

```bash
npm run lint
npm run test:unit
npm test
```

The unit tests run without infrastructure. The full suite requires Kafka, Redis, and PostgreSQL.

The full suite passed 10 tests, including an integration case that sends 10,000 concurrent requests with the same key. It checks for one Kafka event, one saved transaction, one database deduplication key, and a single balance update. It also checks that a replay returns the original transaction ID.

## Load test

Start the gateway with higher limits and run k6 against it:

```bash
RATE_CAPACITY=5000 RATE_PER_SECOND=5000 npm run gateway
```

```bash
k6 run -e TARGET_URL=http://localhost:3000/transactions load_test.js
```

### Historical benchmark

These measurements come from the earlier implementation, before the gateway and worker hardening. The run used one gateway and one worker, PostgreSQL 15, Redis 7, Kafka 3.7, and k6 on a Windows 11 / WSL2 machine with an Intel Core i5-12450H and 16 GB of RAM. It ran for 40 seconds with a peak of 100 virtual users and elevated rate limits.

| Metric | Result |
| --- | ---: |
| HTTP ingestion throughput | 2,565 requests/s |
| HTTP requests | 102,617 |
| HTTP success rate | 100% |
| HTTP latency p50 | 21.91 ms |
| HTTP latency p90 | 29.30 ms |
| HTTP latency p95 | 32.83 ms |
| Maximum HTTP latency | 90.58 ms |
| Worker write throughput | ~625 transactions/s |

HTTP timings measure queue acceptance. Worker throughput measures database writes.

## Further reading

- [Code walkthrough](docs/CODE_WALKTHROUGH.md)
- [Interview questions](docs/INTERVIEW_QA.md)
